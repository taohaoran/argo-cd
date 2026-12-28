package diff

// 【文件导读】
// 1）定位：本文件属于学习阶段 3A（Argo CD 业务层 Diff 预处理与规范化），位于主链路 A 上，
//    是 Argo CD 应用状态比对（Controller/API/CLI 计算 desired vs live 差异）与底层 gitops-engine diff 之间的业务层入口。
//    它负责把 Application 级 IgnoreDifferences、系统级 ResourceOverride、资源注解中的 ignore-differences、
//    resource tracking 标签/注解归一化、ManagedFields 字段归属归一化等 Argo CD 特有规则组装成 DiffConfig，
//    再委托给 gitops-engine 完成真正的结构化 diff（含 Server-Side Diff 适配）。
// 2）核心结构体/接口/入口速览：
//    - DiffConfigBuilder / DiffConfig（diffConfig 实现）：流式构建并校验一次 diff 所需的全部只读配置；
//    - StateDiff / StateDiffs：对外主入口，先归一化再计算 diff，支持单资源与批量（按索引配对）；
//    - preDiffNormalize / NormalizationResult：diff 前深拷贝、tracking 归一化、ManagedFields 归一化；
//    - diffArrayCached / DiffFromCache：基于 appstate 缓存与 ResourceVersion 的 diff 结果复用；
//    - safeDeepCopy：nil 安全的深拷贝工具。
// 3）上下游调用关系：
//    上游：Controller 状态比对、server/API、CLI 等构造 DiffConfig 并传入 live/target 的 Unstructured 资源；
//    下游：gitops-engine 的 diff.DiffArray / diff.Diff / diff.Option（Normalizer、ServerSideDryRunner、Manager 等），
//          util/argo 的 ResourceTracking.Normalize、util/argo/managedfields.Normalize、
//          util/argo/normalizers（IgnoreNormalizer、KnownTypesNormalizer）、util/cache/appstate 应用状态缓存；
//    同包协作：ignore.go（NewIgnoreDiffConfig、resolvedIgnores 解析注解级忽略规则）、
//             normalize.go（Normalize、newDiffNormalizer 构造组合 Normalizer）。
// 4）建议阅读顺序：先看 DiffConfig 接口与 DiffConfigBuilder 了解配置来源与不变量，
//    再从 StateDiffs 主流程进入 preDiffNormalize → newDiffNormalizer → diffArrayCached / DiffFromCache，
//    最后对照 ignore.go 与 normalize.go 理解忽略规则和 Normalizer 的细节。
import (
	"context"
	"errors"
	"fmt"

	"github.com/go-logr/logr"
	log "github.com/sirupsen/logrus"

	"github.com/argoproj/argo-cd/v3/pkg/apis/application/v1alpha1"
	"github.com/argoproj/argo-cd/v3/util/argo"
	"github.com/argoproj/argo-cd/v3/util/argo/managedfields"
	"github.com/argoproj/argo-cd/v3/util/argo/normalizers"
	appstatecache "github.com/argoproj/argo-cd/v3/util/cache/appstate"

	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/diff"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/utils/kube"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/utils/kube/scheme"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// 【核心结构】DiffConfigBuilder：DiffConfig 的流式（Fluent）构建器。
// 通过一组 With* 方法逐步填充内部 *diffConfig，最后 Build 时统一调用 Validate，
// 校验通过后以只读的 DiffConfig 接口返回。默认 ignoreMutationWebhook=true、noCache=false
// （因此未调用 WithNoCache 时，Build 要求同时提供 appName 与 stateCache）。
// [学习思考] Builder 复用与并发安全：所有 With* 都是原地修改同一个 builder 指针，Build 返回的也是内部 *diffConfig 本身。
// 若把同一个 Builder 跨 goroutine 或多个 Application 复用并继续调用 With*，会出现什么问题？
// 为什么这里选择“构建期可变 + 构建后共享只读视图”，而不是 Build 时拷贝一份配置？
// 提示：考虑 data race、配置串味（不同 Application 的 ignore 规则互相覆盖），以及 Validate 只能保证构建时刻的不变量。
// DiffConfigBuilder is used as a safe way to create valid DiffConfigs.
type DiffConfigBuilder struct {
	diffConfig *diffConfig
}

// NewDiffConfigBuilder create a new DiffConfigBuilder instance.
func NewDiffConfigBuilder() *DiffConfigBuilder {
	return &DiffConfigBuilder{
		diffConfig: &diffConfig{
			ignoreMutationWebhook: true,
		},
	}
}

// WithDiffSettings will set the diff settings in the builder.
func (b *DiffConfigBuilder) WithDiffSettings(id []v1alpha1.ResourceIgnoreDifferences, o map[string]v1alpha1.ResourceOverride, ignoreAggregatedRoles bool, ignoreNormalizerOpts normalizers.IgnoreNormalizerOpts) *DiffConfigBuilder {
	ignores := id
	if ignores == nil {
		ignores = []v1alpha1.ResourceIgnoreDifferences{}
	}
	b.diffConfig.ignores = ignores

	overrides := o
	if overrides == nil {
		overrides = make(map[string]v1alpha1.ResourceOverride)
	}
	b.diffConfig.overrides = overrides
	b.diffConfig.ignoreAggregatedRoles = ignoreAggregatedRoles
	b.diffConfig.ignoreNormalizerOpts = ignoreNormalizerOpts
	return b
}

// WithTrackingMethod sets the tracking in the diff config.
func (b *DiffConfigBuilder) WithTracking(appLabelKey, trackingMethod string) *DiffConfigBuilder {
	b.diffConfig.appLabelKey = appLabelKey
	b.diffConfig.trackingMethod = trackingMethod
	return b
}

// WithNoCache sets the nocache in the diff config.
func (b *DiffConfigBuilder) WithNoCache() *DiffConfigBuilder {
	b.diffConfig.noCache = true
	return b
}

// WithCache sets the appstatecache.Cache and the appName in the diff config. Those the
// are two objects necessary to retrieve a cached diff.
func (b *DiffConfigBuilder) WithCache(s *appstatecache.Cache, appName string) *DiffConfigBuilder {
	b.diffConfig.stateCache = s
	b.diffConfig.appName = appName
	return b
}

// WithCachedDiff sets a cached diff that the caller already loaded, so DiffFromCache
// does not decode it from the cache again.
func (b *DiffConfigBuilder) WithCachedDiff(cachedDiff []*v1alpha1.ResourceDiff) *DiffConfigBuilder {
	b.diffConfig.cachedDiff = cachedDiff
	return b
}

// WithLogger sets the logger in the diff config.
func (b *DiffConfigBuilder) WithLogger(l logr.Logger) *DiffConfigBuilder {
	b.diffConfig.logger = &l
	return b
}

// WithOpenAPISchemaResolver sets the resolver used to look up resource schemas.
func (b *DiffConfigBuilder) WithOpenAPISchemaResolver(resolver kube.OpenAPISchemaResolver) *DiffConfigBuilder {
	b.diffConfig.schemaResolver = resolver
	return b
}

// WithManager defines the manager that should be using during structured
// merge diffs.
func (b *DiffConfigBuilder) WithManager(manager string) *DiffConfigBuilder {
	b.diffConfig.manager = manager
	return b
}

// 以下两个方法用于配置 Server-Side Diff（SSD）路径：开启后 gitops-engine 会借助
// ServerSideDryRunner 在集群侧执行 dry-run 来推导期望状态，Manager 则指定冲突字段归属的 field manager。
func (b *DiffConfigBuilder) WithServerSideDryRunner(ssdr diff.ServerSideDryRunner) *DiffConfigBuilder {
	b.diffConfig.serverSideDryRunner = ssdr
	return b
}

func (b *DiffConfigBuilder) WithServerSideDiff(ssd bool) *DiffConfigBuilder {
	b.diffConfig.serverSideDiff = ssd
	return b
}

func (b *DiffConfigBuilder) WithIgnoreMutationWebhook(m bool) *DiffConfigBuilder {
	b.diffConfig.ignoreMutationWebhook = m
	return b
}

// Build will first validate the current state of the diff config and return the
// DiffConfig implementation if no errors are found. Will return nil and the error
// details otherwise.
func (b *DiffConfigBuilder) Build() (DiffConfig, error) {
	err := b.diffConfig.Validate()
	if err != nil {
		return nil, err
	}
	return b.diffConfig, nil
}

// 【核心接口】DiffConfig：一次 diff 所需的全部只读配置视图，由 DiffConfigBuilder.Build 产出。
// 实现类 diffConfig 的字段全部私有、仅暴露 getter，保证配置一旦构建完成，调用方无法通过接口篡改。
// 配置可分为四组：
//   - 忽略规则：Ignores / Overrides / IgnoreAggregatedRoles / IgnoreNormalizerOpts；
//   - 资源追踪：AppLabelKey / TrackingMethod；
//   - 缓存：AppName / NoCache / StateCache（以及未暴露在接口上的预置 cachedDiff）；
//   - Server-Side Diff：ServerSideDiff / ServerSideDryRunner / Manager / OpenAPISchemaResolver / IgnoreMutationWebhook。
// 下游的 StateDiffs、preDiffNormalize、newDiffNormalizer 以及 gitops-engine 的 diff.Option 都从此接口读取配置。
// [学习思考] 为什么把配置设计成“接口 + 私有实现 + Builder 校验”三件套，而不是直接导出一个字段公开的配置结构体？
// 提示：关注不变量集中校验（如 ServerSideDiff 必须搭配 ServerSideDryRunner、走缓存必须提供 AppName 与 StateCache）、
// 默认值统一收敛，以及未来新增配置项时对调用方的兼容成本。
// DiffConfig defines methods to retrieve the configurations used while applying diffs
// and normalizing resources.
type DiffConfig interface {
	// Validate will check if the current configurations are set properly.
	Validate() error
	// DiffFromCache will verify if it should retrieve the cached ResourceDiff based on this
	// DiffConfig.
	DiffFromCache(appName string) (bool, []*v1alpha1.ResourceDiff)
	// Ignores Application level ignore difference configurations.
	Ignores() []v1alpha1.ResourceIgnoreDifferences
	// Overrides is map of system configurations to override the Application ones.
	// The key should follow the "group/kind" format.
	Overrides() map[string]v1alpha1.ResourceOverride
	AppLabelKey() string
	TrackingMethod() string
	// AppName the Application name. Used to retrieve the cached diff.
	AppName() string
	// NoCache defines if should retrieve the diff from cache.
	NoCache() bool
	// StateCache is used when retrieving the diff from the cache.
	StateCache() *appstatecache.Cache
	IgnoreAggregatedRoles() bool
	// Logger used during the diff.
	Logger() *logr.Logger
	// OpenAPISchemaResolver returns the resolver used to look up resource
	// schemas for server-side diffs and managed fields normalization.
	OpenAPISchemaResolver() kube.OpenAPISchemaResolver
	// Manager returns the manager that should be used by the diff while
	// calculating the server-side diff.
	Manager() string

	ServerSideDiff() bool
	ServerSideDryRunner() diff.ServerSideDryRunner
	IgnoreMutationWebhook() bool

	IgnoreNormalizerOpts() normalizers.IgnoreNormalizerOpts
}

// diffConfig 是 DiffConfig 的唯一实现，字段与方法一一对应。
// 其中 cachedDiff 不在接口中暴露，仅当调用方已从缓存加载好 ResourceDiff 时通过 WithCachedDiff 注入，
// 用于避免 DiffFromCache 再次解码/读取缓存。
// diffConfig defines the configurations used while applying diffs.
type diffConfig struct {
	ignores               []v1alpha1.ResourceIgnoreDifferences
	overrides             map[string]v1alpha1.ResourceOverride
	appLabelKey           string
	trackingMethod        string
	appName               string
	noCache               bool
	stateCache            *appstatecache.Cache
	cachedDiff            []*v1alpha1.ResourceDiff
	ignoreAggregatedRoles bool
	logger                *logr.Logger
	schemaResolver        kube.OpenAPISchemaResolver
	manager               string
	serverSideDiff        bool
	serverSideDryRunner   diff.ServerSideDryRunner
	ignoreMutationWebhook bool
	ignoreNormalizerOpts  normalizers.IgnoreNormalizerOpts
}

func (c *diffConfig) Ignores() []v1alpha1.ResourceIgnoreDifferences {
	return c.ignores
}

func (c *diffConfig) Overrides() map[string]v1alpha1.ResourceOverride {
	return c.overrides
}

func (c *diffConfig) AppLabelKey() string {
	return c.appLabelKey
}

func (c *diffConfig) TrackingMethod() string {
	return c.trackingMethod
}

func (c *diffConfig) AppName() string {
	return c.appName
}

func (c *diffConfig) NoCache() bool {
	return c.noCache
}

func (c *diffConfig) StateCache() *appstatecache.Cache {
	return c.stateCache
}

func (c *diffConfig) IgnoreAggregatedRoles() bool {
	return c.ignoreAggregatedRoles
}

func (c *diffConfig) Logger() *logr.Logger {
	return c.logger
}

func (c *diffConfig) OpenAPISchemaResolver() kube.OpenAPISchemaResolver {
	return c.schemaResolver
}

func (c *diffConfig) Manager() string {
	return c.manager
}

func (c *diffConfig) ServerSideDryRunner() diff.ServerSideDryRunner {
	return c.serverSideDryRunner
}

func (c *diffConfig) ServerSideDiff() bool {
	return c.serverSideDiff
}

func (c *diffConfig) IgnoreMutationWebhook() bool {
	return c.ignoreMutationWebhook
}

func (c *diffConfig) IgnoreNormalizerOpts() normalizers.IgnoreNormalizerOpts {
	return c.ignoreNormalizerOpts
}

// Validate 集中校验构建期不变量：ignores/overrides 不可为 nil（Builder 会自动补空容器）、
// 除非 noCache，否则必须同时设置 appName 与 stateCache、开启 ServerSideDiff 时必须提供 serverSideDryRunner。
// 在 preDiffNormalize 中还会被再次调用，以兜底绕过 Builder 手工构造的 DiffConfig 实现。
// Validate will check the current state of this diffConfig and return
// error if it finds any required configuration missing.
func (c *diffConfig) Validate() error {
	msg := "diffConfig validation error"
	if c.ignores == nil {
		return fmt.Errorf("%s: ResourceIgnoreDifferences can not be nil", msg)
	}
	if c.overrides == nil {
		return fmt.Errorf("%s: ResourceOverride can not be nil", msg)
	}
	if !c.noCache {
		if c.appName == "" {
			return fmt.Errorf("%s: AppName must be set when retrieving from cache", msg)
		}
		if c.stateCache == nil {
			return fmt.Errorf("%s: StateCache must be set when retrieving from cache", msg)
		}
	}
	if c.serverSideDiff && c.serverSideDryRunner == nil {
		return fmt.Errorf("%s: serverSideDryRunner must be set when using server side diff", msg)
	}
	return nil
}

// NormalizationResult 保存 preDiffNormalize 产出的 live 与 target 资源切片，二者长度相同、按下标一一对应。
// 切片内元素均为深拷贝后的新对象，调用方传入的原始 Unstructured 不会被修改。
// NormalizationResult holds the normalized lives and target resources.
type NormalizationResult struct {
	Lives   []*unstructured.Unstructured
	Targets []*unstructured.Unstructured
}

// StateDiff 是单资源便捷入口：把 live/config 各封装成长度为 1 的切片委托给 StateDiffs，
// 并校验返回结果恰好只有 1 条 DiffResult，供单资源比对场景（如 CLI diff、单测、局部校验）使用。
// 批量场景应直接调用 StateDiffs，避免重复的切片封装与结果校验。
// StateDiff will apply all required normalizations and calculate the diffs between
// the live and the config/desired states.
func StateDiff(ctx context.Context, live, config *unstructured.Unstructured, diffConfig DiffConfig) (diff.DiffResult, error) {
	results, err := StateDiffs(ctx, []*unstructured.Unstructured{live}, []*unstructured.Unstructured{config}, diffConfig)
	if err != nil {
		return diff.DiffResult{}, err
	}
	if len(results.Diffs) != 1 {
		return diff.DiffResult{}, fmt.Errorf("StateDiff error: unexpected diff results: expected 1 got %d", len(results.Diffs))
	}
	return results.Diffs[0], nil
}

// 【核心流程】StateDiffs：批量计算 live 与 desired/target 之间的 diff，是阶段 3A 的主入口。
// 处理顺序固定为：
//  1) 校验 diffConfig 非空；
//  2) resolvedIgnores 在归一化之前先从 configs 的注解中抽取资源级 ignoreDifferences 并与应用级规则合并；
//  3) preDiffNormalize 对每对 live/target 深拷贝后做 tracking 归一化与可选的 ManagedFields 归一化；
//  4) newDiffNormalizer 组合 IgnoreNormalizer（JSONPath/JQ 忽略规则）与 KnownTypesNormalizer；
//  5) 组装 gitops-engine 的 diff.Option（聚合角色、OpenAPI resolver、Manager、SSD、webhook 忽略、日志等）；
//  6) 若 DiffFromCache 命中缓存则走 diffArrayCached（按 ResourceKey+ResourceVersion 复用），否则调用 diff.DiffArray。
// 注意：传给 diffArray 的参数顺序是 Targets 在前、Lives 在后（期望状态 vs 实际状态），与函数入参顺序相反；
// 函数本身不持有可变状态，并发安全依赖于传入的 diffConfig 在调用期间不被修改。
// [学习思考] 输入数组按下标配对（Targets[i] 对 Lives[i]），而不是按 ResourceKey 匹配；若调用方两侧顺序不一致会产生什么后果？
// 另外，为什么注解级 ignoreDifferences 必须在 preDiffNormalize 之前解析，而不能在归一化之后？
// 提示：思考并排切片契约由谁保证，以及归一化可能改写或裁剪 metadata.annotations 导致规则丢失的风险。
// StateDiffs will apply all required normalizations and calculate the diffs between
// the live and the config/desired states.
func StateDiffs(ctx context.Context, lives, configs []*unstructured.Unstructured, diffConfig DiffConfig) (*diff.DiffResultList, error) {
	if diffConfig == nil {
		return nil, errors.New("StateDiffs error: diffConfig can not be nil")
	}

	// Extract annotation-based ignores from configs BEFORE normalization
	mergedIgnores := resolvedIgnores(configs, diffConfig.Ignores())

	normResults, err := preDiffNormalize(lives, configs, diffConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to perform pre-diff normalization: %w", err)
	}

	diffNormalizer, err := newDiffNormalizer(mergedIgnores, diffConfig.Overrides(), diffConfig.IgnoreNormalizerOpts())
	if err != nil {
		return nil, fmt.Errorf("failed to create diff normalizer: %w", err)
	}

	diffOpts := []diff.Option{
		diff.WithNormalizer(diffNormalizer),
		diff.IgnoreAggregatedRoles(diffConfig.IgnoreAggregatedRoles()),
		diff.WithTypeResolver(diffConfig.OpenAPISchemaResolver()),
		diff.WithManager(diffConfig.Manager()),
		diff.WithServerSideDiff(diffConfig.ServerSideDiff()),
		diff.WithServerSideDryRunner(diffConfig.ServerSideDryRunner()),
		diff.WithIgnoreMutationWebhook(diffConfig.IgnoreMutationWebhook()),
	}

	if diffConfig.Logger() != nil {
		diffOpts = append(diffOpts, diff.WithLogr(*diffConfig.Logger()))
	}

	useCache, cachedDiff := diffConfig.DiffFromCache(diffConfig.AppName())
	if useCache && cachedDiff != nil {
		cached, err := diffArrayCached(ctx, normResults.Targets, normResults.Lives, cachedDiff, diffOpts...)
		if err != nil {
			return nil, fmt.Errorf("failed to calculate diff from cache: %w", err)
		}
		return cached, nil
	}
	array, err := diff.DiffArray(ctx, normResults.Targets, normResults.Lives, diffOpts...)
	if err != nil {
		return nil, fmt.Errorf("failed to calculate diff: %w", err)
	}
	return array, nil
}

// 【缓存加速路径】diffArrayCached：用已缓存的 []*v1alpha1.ResourceDiff 尽量减少实时 diff 计算。
// 先把缓存条目按 ResourceKey(group/kind/namespace/name) 建立索引，然后逐项处理（两侧切片长度必须一致）：
//   - live 非 nil 时以 live 的 ResourceKey 为准并取它的 ResourceVersion；live 为 nil（纯新增资源）时退用 config 的 ResourceKey，
//     且 resourceVersion 视为空串；
//   - 仅当缓存中存在同 key 条目且其 ResourceVersion 与当前 live 的 ResourceVersion 完全相等时，
//     直接复用 NormalizedLiveState / PredictedLiveState / Modified；
//   - 否则只对该条目降级调用 diff.Diff 重新计算（允许部分命中，不要求整表命中）；
//   - 任意一条 Modified=true 时，整体 DiffResultList.Modified 置为 true。
// [学习思考] 缓存键只包含 ResourceKey + ResourceVersion，而 DiffConfig 中的 IgnoreDifferences、ResourceOverride、Manager、
// ServerSideDiff 等设置都没有进入键。如果用户修改了 Application 的 ignoreDifferences，但资源的 ResourceVersion 未变化，
// 这里会返回什么结果？你会如何在“缓存命中率”与“配置一致性 / 缓存失效”之间取舍？
// 提示：考虑缓存条目记录配置指纹（hash）、应用 spec 变更时的缓存清理、TTL，以及 Controller 重启后的冷启动行为。
func diffArrayCached(ctx context.Context, configArray []*unstructured.Unstructured, liveArray []*unstructured.Unstructured, cachedDiff []*v1alpha1.ResourceDiff, opts ...diff.Option) (*diff.DiffResultList, error) {
	numItems := len(configArray)
	if len(liveArray) != numItems {
		return nil, errors.New("left and right arrays have mismatched lengths")
	}

	diffByKey := map[kube.ResourceKey]*v1alpha1.ResourceDiff{}
	for _, res := range cachedDiff {
		diffByKey[kube.NewResourceKey(res.Group, res.Kind, res.Namespace, res.Name)] = res
	}

	diffResultList := diff.DiffResultList{
		Diffs: make([]diff.DiffResult, numItems),
	}

	for i := range numItems {
		config := configArray[i]
		live := liveArray[i]
		resourceVersion := ""
		var key kube.ResourceKey
		if live != nil {
			key = kube.GetResourceKey(live)
			resourceVersion = live.GetResourceVersion()
		} else {
			key = kube.GetResourceKey(config)
		}
		var dr *diff.DiffResult
		if cachedDiff, ok := diffByKey[key]; ok && cachedDiff.ResourceVersion == resourceVersion {
			dr = &diff.DiffResult{
				NormalizedLive: []byte(cachedDiff.NormalizedLiveState),
				PredictedLive:  []byte(cachedDiff.PredictedLiveState),
				Modified:       cachedDiff.Modified,
			}
		} else {
			res, err := diff.Diff(ctx, configArray[i], liveArray[i], opts...)
			if err != nil {
				return nil, err
			}
			dr = res
		}
		if dr != nil {
			diffResultList.Diffs[i] = *dr
			if dr.Modified {
				diffResultList.Modified = true
			}
		}
	}

	return &diffResultList, nil
}

// DiffFromCache 判断本次 diff 是否应走缓存路径：
//   - noCache 为 true、stateCache 为 nil 或 appName 为空时直接返回 (false, nil)，表示走实时 diff；
//   - 若调用方已通过 WithCachedDiff 预置了 cachedDiff，则直接返回 (true, cachedDiff)，省去一次缓存解码；
//   - 否则从 appstate 缓存读取该 Application 的 ManagedResources；读取失败时记录日志（ErrCacheMiss 用 Warn，其余用 Error）
//     并降级返回 (false, nil)，让上层回退到实时计算，而不是让整个 diff 失败。
// DiffFromCache will verify if it should retrieve the cached ResourceDiff based on this
// DiffConfig. Returns true and the cached ResourceDiff if configured to use the cache.
// Returns false and nil otherwise.
func (c *diffConfig) DiffFromCache(appName string) (bool, []*v1alpha1.ResourceDiff) {
	if c.noCache || c.stateCache == nil || appName == "" {
		return false, nil
	}
	if c.cachedDiff != nil {
		return true, c.cachedDiff
	}
	cachedDiff := make([]*v1alpha1.ResourceDiff, 0)
	err := c.stateCache.GetAppManagedResources(appName, &cachedDiff)
	if err != nil {
		if errors.Is(err, appstatecache.ErrCacheMiss) {
			log.Warnf("DiffFromCache: cannot get managed resources for app %s: %s", appName, err)
		} else {
			log.Errorf("DiffFromCache: cannot get managed resources for app %s: %s", appName, err)
		}
		return false, nil
	}
	return true, cachedDiff
}

// 【预处理核心】preDiffNormalize：在进入 gitops-engine diff 之前，对每对 live/target 做业务层归一化。
// 关键不变量：不修改调用方传入的任何对象——每个目标先 safeDeepCopy 成独立副本再处理，避免污染 Controller
// informer/state cache 中共享的 Unstructured。
// 每对资源依次执行：
//  1) argo.NewResourceTracking().Normalize：按 appLabelKey 与 trackingMethod 校正/注入资源跟踪标签或注解（错误被忽略，尽力而为）；
//  2) 仅当 live 与 target 均非 nil 时，用 NewIgnoreDiffConfig 查询该 GVK+name+namespace 是否配置了 ManagedFieldsManagers：
//     若有，则通过 scheme.ResolveParseableType（依赖 OpenAPISchemaResolver）解析类型，再调用 managedfields.Normalize
//     剔除这些 field manager 管理的字段，消除 Server-Side Apply 字段归属差异导致的误报。
// 返回的 Lives/Targets 与输入等长、按下标一一对应。
// [学习思考] 如果去掉这里的 DeepCopy，直接原地做 tracking 与 ManagedFields 归一化，会对 Controller 的共享缓存造成什么后果？
// 另外，为什么 ManagedFields 归一化只在 live 与 target 均非 nil 时才执行？
// 提示：思考 informer 缓存对象被多处并发读取的不可变约定，以及只有两侧都存在时才会产生“字段归属冲突”的前提。
// preDiffNormalize applies the normalization of live and target resources before invoking
// the diff. None of the attributes in the lives and targets params will be modified.
func preDiffNormalize(lives, targets []*unstructured.Unstructured, diffConfig DiffConfig) (*NormalizationResult, error) {
	if diffConfig == nil {
		return nil, errors.New("preDiffNormalize error: diffConfig can not be nil")
	}
	err := diffConfig.Validate()
	if err != nil {
		return nil, fmt.Errorf("preDiffNormalize error: %w", err)
	}

	results := &NormalizationResult{
		Lives:   make([]*unstructured.Unstructured, 0, len(targets)),
		Targets: make([]*unstructured.Unstructured, 0, len(targets)),
	}
	for i := range targets {
		target := safeDeepCopy(targets[i])
		live := safeDeepCopy(lives[i])
		resourceTracking := argo.NewResourceTracking()
		_ = resourceTracking.Normalize(target, live, diffConfig.AppLabelKey(), diffConfig.TrackingMethod())
		// just normalize on managed fields if live and target aren't nil as we just care
		// about conflicting fields
		if live != nil && target != nil {
			gvk := target.GetObjectKind().GroupVersionKind()
			idc := NewIgnoreDiffConfig(diffConfig.Ignores(), diffConfig.Overrides())
			ok, ignoreDiff := idc.HasIgnoreDifference(gvk.Group, gvk.Kind, target.GetName(), target.GetNamespace())
			if ok && len(ignoreDiff.ManagedFieldsManagers) > 0 {
				pt, err := scheme.ResolveParseableType(gvk, diffConfig.OpenAPISchemaResolver())
				if err != nil {
					return nil, fmt.Errorf("error resolving schema of %s/%s: %w", target.GetKind(), target.GetName(), err)
				}
				live, target, err = managedfields.Normalize(live, target, ignoreDiff.ManagedFieldsManagers, pt)
				if err != nil {
					return nil, err
				}
			}
		}
		results.Lives = append(results.Lives, live)
		results.Targets = append(results.Targets, target)
	}
	return results, nil
}

// safeDeepCopy 对 nil 安全的深拷贝：obj 为 nil 时返回 nil，否则返回 DeepCopy 副本。
// 用于隔离预处理对共享对象的修改。
// safeDeepCopy will return nil if given obj is nil.
func safeDeepCopy(obj *unstructured.Unstructured) *unstructured.Unstructured {
	if obj == nil {
		return nil
	}
	return obj.DeepCopy()
}
