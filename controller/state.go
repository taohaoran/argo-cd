package controller

// 【文件导读】
//
// 1) 定位：本文件属于学习阶段 3B（Application 状态比对核心：Live vs Target 匹配与 Diff），
//    是主链路 A 的核心实现：从 RepoServer 取目标清单（GetRepoObjs）与从 ClusterCache
//    取实时资源（liveStateCache.GetManagedLiveObjs），经 规范化/去重 -> 协调(Reconcile) ->
//    健康评估与 Diff（argodiff.StateDiffs）-> 汇总为 comparisonResult，最终由上层写回
//    Application.status（syncStatus / healthStatus / resources / conditions）。
//
// 2) 核心结构体/接口/入口速览：
//    - AppStateManager 接口：对外暴露 CompareAppState、SyncAppState、EvaluateAppRevisionsChanges、
//      GetRepoObjs 四个能力，便于上层与测试隔离实现。
//    - appStateManager 结构体：持有 db、settingsMgr、liveStateCache、cache、repoClientset、
//      resourceTracking 等依赖，并带有 repoErrorCache（按 app 记录 repo 错误首次出现时间）等运行态。
//    - comparisonResult：一次比对的完整产物（同步状态、健康状态、逐资源摘要、managedResources、
//      reconciliationResult、diffConfig/diffResultList、钩子标记与各阶段耗时 timings）。
//    - managedResource：协调后的单个资源视图（Target/Live/Diff/Group/Kind/Namespace/Name/Hook 等）。
//    - CompareAppState：比对总编排入口（本文件主干，约 500 行）。
//    - GetRepoObjs / EvaluateAppRevisionsChanges / evaluateRevisionChanges：向 RepoServer 要清单，
//      以及「不生成清单、只看 revision 是否变化」的廉价预检。
//    - NormalizeTargetObjects：目标清单的命名空间归一、去重与重复资源告警（deduplicate 逻辑在此）。
//    - partitionTargetObjsForSync：把 PreDelete/PostDelete 钩子从传给 gitops-engine 的清单中分流。
//    - shouldUseServerSideDiff / targetsMatchCachedDiff / useDiffCache：服务端 Diff 判定与 Diff 缓存复用。
//    - isSelfReferencedObj：基于资源追踪（label/annotation）判定 live 对象是否确属本 Application。
//
// 3) 上下游调用关系：
//    - 上游：controller 的 Application 刷新/对比调谐逻辑（appcontroller），由它准备 sources、
//      revisions、project、localManifests 等入参并调用 CompareAppState / EvaluateAppRevisionsChanges；
//      SyncAppState 的同步前比对也复用同一套结果。
//    - 下游：repoClientset（RepoServer GenerateManifest/UpdateRevisionForPaths 等 RPC）、
//      db（仓库/集群/项目配置）、settingsMgr（trackingMethod、resourceOverrides、compareOptions 等）、
//      liveStateCache（ClusterCache + 受管 live 对象集合）、resourceTracking（app instance label/annotation）、
//      gitops-engine 的 sync.Reconcile / syncwaves.Wave / hookutil / ignore、util/argo/diff（StateDiffs / DiffConfig）、
//      setApplicationHealth（健康评估）、appstatecache（managed resources 与 diff 缓存）、metricsServer。
//    - 跨模块契约：进入 gitops-engine 前会过滤钩子/跳过对象并归一命名空间与追踪标签；失败时通过
//      ApplicationCondition + 资源状态 Unknown 而非直接返回 error 表达（除 ErrCompareStateRepo 短路外）。
//
// 4) 建议阅读顺序：先读 appStateManager 与 comparisonResult 建立全局数据模型，再通读
//    CompareAppState 的五个阶段（取目标清单 -> 归一/去重/排除 -> 取 live 并做项目权限与共享资源校验 ->
//    Reconcile + Diff（含 SSD/缓存） -> 逐资源 SyncStatus 与 Health 汇总），随后按需回看
//    GetRepoObjs、NormalizeTargetObjects、targetsMatchCachedDiff/useDiffCache、isSelfReferencedObj。
import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	goSync "sync"
	"time"

	synccommon "github.com/argoproj/argo-cd/gitops-engine/v3/pkg/sync/common"
	corev1 "k8s.io/api/core/v1"

	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/diff"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/health"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/sync"
	hookutil "github.com/argoproj/argo-cd/gitops-engine/v3/pkg/sync/hook"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/sync/ignore"
	resourceutil "github.com/argoproj/argo-cd/gitops-engine/v3/pkg/sync/resource"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/sync/syncwaves"
	kubeutil "github.com/argoproj/argo-cd/gitops-engine/v3/pkg/utils/kube"

	"github.com/argoproj/argo-cd/v3/util/sourceintegrity"

	log "github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	oteltrace "go.opentelemetry.io/otel/trace"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	"github.com/argoproj/argo-cd/v3/common"
	statecache "github.com/argoproj/argo-cd/v3/controller/cache"
	"github.com/argoproj/argo-cd/v3/controller/metrics"
	"github.com/argoproj/argo-cd/v3/pkg/apis/application/v1alpha1"
	appclientset "github.com/argoproj/argo-cd/v3/pkg/client/clientset/versioned"
	"github.com/argoproj/argo-cd/v3/reposerver/apiclient"
	applog "github.com/argoproj/argo-cd/v3/util/app/log"
	"github.com/argoproj/argo-cd/v3/util/app/path"
	"github.com/argoproj/argo-cd/v3/util/argo"
	argodiff "github.com/argoproj/argo-cd/v3/util/argo/diff"
	"github.com/argoproj/argo-cd/v3/util/argo/normalizers"
	appstatecache "github.com/argoproj/argo-cd/v3/util/cache/appstate"
	"github.com/argoproj/argo-cd/v3/util/db"
	"github.com/argoproj/argo-cd/v3/util/git"
	utilio "github.com/argoproj/argo-cd/v3/util/io"
	"github.com/argoproj/argo-cd/v3/util/rand"
	"github.com/argoproj/argo-cd/v3/util/settings"
	"github.com/argoproj/argo-cd/v3/util/stats"
	traceutil "github.com/argoproj/argo-cd/v3/util/trace"
)

var ErrCompareStateRepo = errors.New("failed to get repo objects")

const autoSyncResumeCodeCharset = "abcdefghijklmnopqrstuvwxyz0123456789"

var tracer = otel.Tracer("github.com/argoproj/argo-cd/v3/controller")

// setAppTraceAttrs sets the standard argocd.app.* span attributes (plus any extra attributes)
// on span. It is a no-op when the span is not recording, so callers on hot reconcile paths do
// not allocate attribute slices when tracing is disabled.
func setAppTraceAttrs(span oteltrace.Span, app *v1alpha1.Application, extra ...attribute.KeyValue) {
	if !span.IsRecording() {
		return
	}
	span.SetAttributes(append([]attribute.KeyValue{
		attribute.String("argocd.app.name", app.Name),
		attribute.String("argocd.app.namespace", app.Namespace),
		attribute.String("argocd.app.project", app.Spec.GetProject()),
	}, extra...)...)
}

type resourceInfoProviderStub struct{}

func (r *resourceInfoProviderStub) IsNamespaced(_ schema.GroupKind) (bool, error) {
	return false, nil
}

// managedResource 是协调（Reconcile）后「一对 Target/Live」的单资源完整视图，
// 供健康评估 setApplicationHealth、diff 结果关联与缓存（managed resources 序列化）使用。
// Target/Live 任一可为 nil（纯 live=需清理/孤儿，纯 target=待创建）；Diff 由 diffResults 按索引对齐填入。
type managedResource struct {
	Target          *unstructured.Unstructured
	Live            *unstructured.Unstructured
	Diff            diff.DiffResult
	Group           string
	Version         string
	Kind            string
	Namespace       string
	Name            string
	Hook            bool
	ResourceVersion string
}

// AppStateManager 是 Controller 比对/同步层的能力接口：
//   - CompareAppState：对比目标清单与实时集群状态，产出 comparisonResult（只读计算，不直接改 status）；
//   - SyncAppState：以 OperationState 驱动实际同步/终止（见 sync.go）；
//   - EvaluateAppRevisionsChanges：不生成清单，仅判断各 source 的 revision 是否变化（廉价预检）；
//   - GetRepoObjs：向 RepoServer 请求生成清单并返回 unstructured 对象与 ManifestResponse。
//
// 抽象出接口便于上层与单测替换实现；注意 CompareAppState 与 GetRepoObjs 都是无副作用（除缓存/Diff 缓存与
// repoErrorCache 外）的查询语义。
// AppStateManager defines methods which allow to compare application spec and actual application state.
type AppStateManager interface {
	CompareAppState(ctx context.Context, app *v1alpha1.Application, project *v1alpha1.AppProject, revisions []string, sources []v1alpha1.ApplicationSource, noCache bool, noRevisionCache bool, localObjects []string, hasMultipleSources bool) (*comparisonResult, error)
	SyncAppState(ctx context.Context, app *v1alpha1.Application, project *v1alpha1.AppProject, state *v1alpha1.OperationState)
	EvaluateAppRevisionsChanges(ctx context.Context, app *v1alpha1.Application, sources []v1alpha1.ApplicationSource, revisions []string, proj *v1alpha1.AppProject, sendRuntimeState bool, noRevisionCache bool) (bool, []string, error)
	GetRepoObjs(ctx context.Context, app *v1alpha1.Application, sources []v1alpha1.ApplicationSource, appLabelKey string, revisions []string, noCache, noRevisionCache bool, sourceIntegrity *v1alpha1.SourceIntegrity, proj *v1alpha1.AppProject, sendRuntimeState bool) ([]*unstructured.Unstructured, []*apiclient.ManifestResponse, bool, error)
}

// comparisonResult 是一次 CompareAppState 的完整产物，上层据此写回 Application.status：
//   - syncStatus：整体同步状态（Synced/OutOfSync/Unknown）与 ComparedTo/Revisions；
//   - healthStatus / healthMessage：由 setApplicationHealth 汇总的健康结论；
//   - resources：逐资源摘要（含 SyncWave、RequiresPruning、RequiresDeletionConfirmation、Status）；
//   - managedResources：与 resources 同索引的 Target/Live/Diff 明细，用于后续缓存与健康评估；
//   - reconciliationResult：gitops-engine 协调结果（Target/Live/Hooks 三组切片，索引一一对应）；
//   - diffConfig / diffResultList：本次 Diff 的配置与逐资源结果（供同步时 RespectIgnoreDifferences 等复用）；
//   - timings：各阶段（git/dedup/live/diff/health 等）耗时，用于日志与性能观测。
//
// comparisonResult holds the state of an application after the reconciliation
type comparisonResult struct {
	syncStatus           *v1alpha1.SyncStatus
	healthStatus         health.HealthStatusCode
	healthMessage        string
	resources            []v1alpha1.ResourceStatus
	managedResources     []managedResource
	reconciliationResult sync.ReconciliationResult
	diffConfig           argodiff.DiffConfig
	appSourceType        v1alpha1.ApplicationSourceType
	// appSourceTypes stores the SourceType for each application source under sources field
	appSourceTypes []v1alpha1.ApplicationSourceType
	// timings maps phases of comparison to the duration it took to complete (for statistical purposes)
	timings            map[string]time.Duration
	diffResultList     *diff.DiffResultList
	hasPostDeleteHooks bool
	hasPreDeleteHooks  bool
	// revisionsMayHaveChanges indicates if there are any possibilities that the revisions contain changes
	revisionsMayHaveChanges bool
}

func (res *comparisonResult) GetSyncStatus() *v1alpha1.SyncStatus {
	return res.syncStatus
}

func (res *comparisonResult) GetHealthStatus() health.HealthStatusCode {
	return res.healthStatus
}

// appStateManager 聚合比对所需的全部依赖与运行态，本身没有显式锁（依赖上层按 app 维度串行调谐来避免竞态，
// 因此其中唯一的可变共享字段 repoErrorCache 使用 sync.Map 兜底）：
//   - 配置/元数据来源：db、settingsMgr（trackingMethod/overrides/compareOptions）、project；
//   - 清单来源：repoClientset（RepoServer）；实时状态来源：liveStateCache（ClusterCache）；
//   - 缓存：cache（appstatecache，存 managed resources 与 diff 缓存）、repoErrorCache（app -> 首次 repo 错误时间）；
//   - 开关：statusRefreshTimeout（比较结果过期判定）、serverSideDiff（服务端 diff）、
//     persistResourceHealth（是否持久化逐资源健康）、ignoreNormalizerOpts、resourceTracking。
//
// repoErrorGracePeriod 配合 repoErrorCache 实现「repo 错误宽限期内短路返回 ErrCompareStateRepo」。
//
// [学习思考] repoErrorCache 以 app.Name 为键记录 repo 错误首次出现时间，并配合 repoErrorGracePeriod
// 决定是否短路返回 ErrCompareStateRepo。若同一应用短时间内被并发 reconcile、或错误与成功交替出现、
// 或 noRevisionCache（Level 3 全量比对）被触发，这套「宽限期」状态机可能产生哪些边界行为？
// 提示：error 分支只有 !noRevisionCache 才会写入或短路；成功分支会 Delete；注意并发读写与结果一致性。
// appStateManager allows to compare applications to git
type appStateManager struct {
	metricsServer         *metrics.MetricsServer
	db                    db.ArgoDB
	settingsMgr           *settings.SettingsManager
	appclientset          appclientset.Interface
	kubectl               kubeutil.Kubectl
	onKubectlRun          kubeutil.OnKubectlRunFunc
	repoClientset         apiclient.Clientset
	liveStateCache        statecache.LiveStateCache
	cache                 *appstatecache.Cache
	namespace             string
	statusRefreshTimeout  time.Duration
	resourceTracking      argo.ResourceTracking
	persistResourceHealth bool
	repoErrorCache        goSync.Map
	repoErrorGracePeriod  time.Duration
	serverSideDiff        bool
	ignoreNormalizerOpts  normalizers.IgnoreNormalizerOpts
}

// EvaluateAppRevisionsChanges 是「廉价预检」：不调用 GenerateManifest，只逐 source 走 evaluateRevisionChanges，
// 判断 revision 是否变化（同一 source 可直接命中 revision 相等短路，ref source 恒返回无变化）。
// 若所有 source 均无变化，则把缓存的 manifests 更新到当前 revision；返回是否有任一 source 变化、
// 以及各 source 解析后的 revision（顺序与 sources 一致）。
// 与 CompareAppState 对比：本函数避免高成本的清单生成，但可能因 ref source / SourceHydrator / 多源索引
// 对齐等原因走慢路径（见 evaluateRevisionChanges）。
//
// [学习思考] EvaluateAppRevisionsChanges 会针对多源、ref source、SourceHydrator(dry source) 等分支调整
// 用于比对的 syncedRevision/sourceIndex。哪些场景下「revision 未变」但目标清单实际已变（或反之），
// 只靠 revision 相等短路会带来漏比/误判？这对缓存失效策略意味着什么？
// 提示：关注 ref source 的「变更归因到引用它的 source」、manifest-generate-paths 注解、LastComparedDryRevision。
// EvaluateAppRevisionsChanges checks if any source revisions have changes without generating manifests.
// If it does not, then the cached manifests are updated to the current revisions.
// Returns whether any changes were detected across all sources and the resolved revision per source (same order as sources).
func (m *appStateManager) EvaluateAppRevisionsChanges(ctx context.Context, app *v1alpha1.Application, sources []v1alpha1.ApplicationSource, revisions []string, proj *v1alpha1.AppProject, sendRuntimeState bool, noRevisionCache bool) (bool, []string, error) {
	hasChanges := false

	appLabelKey, err := m.settingsMgr.GetAppInstanceLabelKey()
	if err != nil {
		return false, nil, fmt.Errorf("failed to get app instance label key: %w", err)
	}

	trackingMethod, err := m.settingsMgr.GetTrackingMethod()
	if err != nil {
		return false, nil, fmt.Errorf("failed to get trackingMethod: %w", err)
	}

	installationID, err := m.settingsMgr.GetInstallationID()
	if err != nil {
		return false, nil, fmt.Errorf("failed to get installation ID: %w", err)
	}

	destCluster, err := argo.GetDestinationCluster(ctx, app.Spec.Destination, m.db)
	if err != nil {
		return false, nil, fmt.Errorf("failed to get destination cluster: %w", err)
	}

	var serverVersion string
	var apiVersions []string
	if sendRuntimeState {
		var apiResources []kubeutil.APIResourceInfo
		serverVersion, apiResources, err = m.liveStateCache.GetVersionsInfo(destCluster)
		if err != nil {
			return false, nil, fmt.Errorf("failed to get cluster version for cluster %q: %w", destCluster.Server, err)
		}
		apiVersions = argo.APIResourcesToStrings(apiResources, true)
	}

	conn, repoClient, err := m.repoClientset.NewRepoServerClient()
	if err != nil {
		return false, nil, fmt.Errorf("failed to connect to repo server: %w", err)
	}
	defer utilio.Close(conn)

	refSources, err := argo.GetRefSources(ctx, sources, app.Spec.Project, m.db.GetRepository, revisions)
	if err != nil {
		return false, nil, fmt.Errorf("failed to get ref sources: %w", err)
	}

	var syncedRefSources v1alpha1.RefTargetRevisionMapping
	if app.Spec.HasMultipleSources() {
		syncedRefSources = argo.GetSyncedRefSources(refSources, sources, app.Status.Sync.Revisions)
	}

	resolvedRevisions := make([]string, 0, len(sources))
	for i, source := range sources {
		if len(revisions) < len(sources) || revisions[i] == "" {
			revisions[i] = source.TargetRevision
		}
		resolvedRev, revisionsMayHaveChanges, err := m.evaluateRevisionChanges(ctx, app, source, i, revisions[i], refSources, syncedRefSources, noRevisionCache, trackingMethod, appLabelKey, installationID, serverVersion, apiVersions, proj, repoClient, proj.EffectiveSourceIntegrity())
		if err != nil {
			return false, nil, fmt.Errorf("failed to evaluate revision changes for source %d of %d: %w", i+1, len(sources), err)
		}
		resolvedRevisions = append(resolvedRevisions, resolvedRev)

		if revisionsMayHaveChanges {
			hasChanges = true
		}
	}

	return hasChanges, resolvedRevisions, nil
}

// GetRepoObjs 向 RepoServer 请求为给定 sources 生成目标清单，并解析为 unstructured 对象返回。
// 返回值：(targetObjs, manifestInfos, revisionsMayHaveChanges, err)：
//   - manifestInfos 保留每个 source 的 ManifestResponse（Revision、SourceType、SourceIntegrityResult 等），
//     供 CompareAppState 填充 appSourceTypes、Revision(s)、完整性校验与 diff 缓存判定；
//   - revisionsMayHaveChanges 表示是否存在「疑似有变化」的 source（用于上层缓存/同步判断）；
//   - 内部先做 Helm/OCI 仓库的项目权限过滤，再按单源/多源并发向 repo-server 取清单，最后解码并记录阶段耗时。
//
// 注意：本函数只负责「取清单」，不做命名空间归一/去重/排除（那些在 NormalizeTargetObjects 与 CompareAppState 中）。
//
// [学习思考] GetRepoObjs 为每个 source 生成清单时同时串联了缓存/Revision 检查（noCache、noRevisionCache）、
// 项目级 Helm/OCI 仓库许可、以及 source integrity。多源场景下「部分 source 成功、部分失败」时错误如何聚合？
// 这些参数（noCache vs noRevisionCache）分别影响哪些层级的缓存，误用会导致什么「该刷新不刷新」的故障？
// 提示：noCache 偏 RepoServer 清单缓存，noRevisionCache 偏 revision 解析/比对缓存；留意权限过滤发生在调用前。
// GetRepoObjs will generate the manifests for the given application delegating the
// task to the repo-server. It returns the list of generated manifests as unstructured
// objects. It also returns the full response from all calls to the repo server as the
// second argument.
func (m *appStateManager) GetRepoObjs(ctx context.Context, app *v1alpha1.Application, sources []v1alpha1.ApplicationSource, appLabelKey string, revisions []string, noCache, noRevisionCache bool, sourceIntegrity *v1alpha1.SourceIntegrity, proj *v1alpha1.AppProject, sendRuntimeState bool) (_ []*unstructured.Unstructured, _ []*apiclient.ManifestResponse, _ bool, retErr error) {
	// This span is the parent the otelgrpc client handler propagates onto the repo-server
	// GenerateManifest RPCs below, joining the repo-server trace to this reconcile.
	ctx, span := tracer.Start(ctx, "controller.GetRepoObjs")
	setAppTraceAttrs(span, app)
	defer func() { traceutil.EndSpan(span, retErr) }()
	ts := stats.NewTimingStats()
	helmRepos, err := m.db.ListHelmRepositories(ctx)
	if err != nil {
		return nil, nil, false, fmt.Errorf("failed to list Helm repositories: %w", err)
	}
	permittedHelmRepos, err := argo.GetPermittedRepos(proj, helmRepos)
	if err != nil {
		return nil, nil, false, fmt.Errorf("failed to get permitted Helm repositories for project %q: %w", proj.Name, err)
	}

	ociRepos, err := m.db.ListOCIRepositories(ctx)
	if err != nil {
		return nil, nil, false, fmt.Errorf("failed to list OCI repositories: %w", err)
	}
	permittedOCIRepos, err := argo.GetPermittedRepos(proj, ociRepos)
	if err != nil {
		return nil, nil, false, fmt.Errorf("failed to get permitted OCI repositories for project %q: %w", proj.Name, err)
	}

	ts.AddCheckpoint("repo_ms")
	helmRepositoryCredentials, err := m.db.GetAllHelmRepositoryCredentials(ctx)
	if err != nil {
		return nil, nil, false, fmt.Errorf("failed to get Helm credentials: %w", err)
	}
	permittedHelmCredentials, err := argo.GetPermittedReposCredentials(proj, helmRepositoryCredentials)
	if err != nil {
		return nil, nil, false, fmt.Errorf("failed to get permitted Helm credentials for project %q: %w", proj.Name, err)
	}

	ociRepositoryCredentials, err := m.db.GetAllOCIRepositoryCredentials(ctx)
	if err != nil {
		return nil, nil, false, fmt.Errorf("failed to get OCI credentials: %w", err)
	}
	permittedOCICredentials, err := argo.GetPermittedReposCredentials(proj, ociRepositoryCredentials)
	if err != nil {
		return nil, nil, false, fmt.Errorf("failed to get permitted OCI credentials for project %q: %w", proj.Name, err)
	}

	enabledSourceTypes, err := m.settingsMgr.GetEnabledSourceTypes()
	if err != nil {
		return nil, nil, false, fmt.Errorf("failed to get enabled source types: %w", err)
	}
	ts.AddCheckpoint("plugins_ms")

	kustomizeSettings, err := m.settingsMgr.GetKustomizeSettings()
	if err != nil {
		return nil, nil, false, fmt.Errorf("failed to get Kustomize settings: %w", err)
	}

	helmOptions, err := m.settingsMgr.GetHelmSettings()
	if err != nil {
		return nil, nil, false, fmt.Errorf("failed to get Helm settings: %w", err)
	}

	trackingMethod, err := m.settingsMgr.GetTrackingMethod()
	if err != nil {
		return nil, nil, false, fmt.Errorf("failed to get trackingMethod: %w", err)
	}

	installationID, err := m.settingsMgr.GetInstallationID()
	if err != nil {
		return nil, nil, false, fmt.Errorf("failed to get installation ID: %w", err)
	}

	destCluster, err := argo.GetDestinationCluster(ctx, app.Spec.Destination, m.db)
	if err != nil {
		return nil, nil, false, fmt.Errorf("failed to get destination cluster: %w", err)
	}

	ts.AddCheckpoint("build_options_ms")
	var serverVersion string
	var apiVersions []string
	if sendRuntimeState {
		var apiResources []kubeutil.APIResourceInfo
		serverVersion, apiResources, err = m.liveStateCache.GetVersionsInfo(destCluster)
		if err != nil {
			return nil, nil, false, fmt.Errorf("failed to get cluster version for cluster %q: %w", destCluster.Server, err)
		}
		apiVersions = argo.APIResourcesToStrings(apiResources, true)
	}
	conn, repoClient, err := m.repoClientset.NewRepoServerClient()
	if err != nil {
		return nil, nil, false, fmt.Errorf("failed to connect to repo server: %w", err)
	}
	defer utilio.Close(conn)

	manifestInfos := make([]*apiclient.ManifestResponse, 0)
	targetObjs := make([]*unstructured.Unstructured, 0)

	// Store the map of all sources having ref field into a map for applications with sources field
	// If it's for a rollback process, the refSources[*].targetRevision fields are the desired
	// revisions for the rollback
	refSources, err := argo.GetRefSources(ctx, sources, app.Spec.Project, m.db.GetRepository, revisions)
	if err != nil {
		return nil, nil, false, fmt.Errorf("failed to get ref sources: %w", err)
	}

	var syncedRefSources v1alpha1.RefTargetRevisionMapping
	if app.Spec.HasMultipleSources() {
		syncedRefSources = argo.GetSyncedRefSources(refSources, sources, app.Status.Sync.Revisions)
	}

	revisionsMayHaveChanges := false
	for i, source := range sources {
		if len(revisions) < len(sources) || revisions[i] == "" {
			revisions[i] = source.TargetRevision
		}
		revision := revisions[i]

		// Per-source span so the repo-server hop is attributed: a multi-source app otherwise
		// produces one parent span plus N anonymous GenerateManifest RPC spans with nothing
		// indicating which source each belongs to. The closure scopes srcCtx (the parent the
		// otelgrpc client handler propagates onto the RPC) and ends the span per iteration.
		srcCtx, srcSpan := tracer.Start(ctx, "controller.GetRepoObjs.source")
		if srcSpan.IsRecording() {
			srcSpan.SetAttributes(
				attribute.Int("argocd.source.index", i),
				attribute.String("argocd.source.name", source.Name),
				attribute.String("argocd.source.repo_url", git.SanitizeRepoURL(source.RepoURL)),
				attribute.String("argocd.revision", revision),
			)
		}
		if err := func() (retErr error) {
			defer func() { traceutil.EndSpan(srcSpan, retErr) }()

			// Use evaluateRevisionChanges to check for changes and get resolved revision
			resolvedRevision, hasChanges, err := m.evaluateRevisionChanges(srcCtx, app, source, i, revision, refSources, syncedRefSources, noRevisionCache, trackingMethod, appLabelKey, installationID, serverVersion, apiVersions, proj, repoClient, sourceIntegrity)
			if err != nil {
				return fmt.Errorf("failed to evaluate revision changes for source %d of %d: %w", i+1, len(sources), err)
			}

			if hasChanges {
				revisionsMayHaveChanges = true
			}

			// Use the resolved revision from evaluateRevisionChanges
			revision = resolvedRevision
			revisions[i] = resolvedRevision
			srcSpan.SetAttributes(attribute.String("argocd.resolved_revision", revision))

			appNamespace := app.Spec.Destination.Namespace

			repos := permittedHelmRepos
			helmRepoCreds := permittedHelmCredentials
			// If the source is OCI, there is a potential for an OCI image to be a Helm chart and that said chart in
			// turn would have OCI dependencies. To ensure that those dependencies can be resolved, add them to the repos
			// list.
			if source.IsOCI() {
				repos = slices.Clone(permittedHelmRepos)
				helmRepoCreds = slices.Clone(permittedHelmCredentials)
				repos = append(repos, permittedOCIRepos...)
				helmRepoCreds = append(helmRepoCreds, permittedOCICredentials...)
			}

			repo, err := m.db.GetRepository(srcCtx, source.RepoURL, proj.Name)
			if err != nil {
				return fmt.Errorf("failed to get repo %q: %w", git.SanitizeRepoURL(source.RepoURL), err)
			}

			log.Debugf("Generating Manifest for source %s revision %s", source, revision)
			manifestInfo, err := repoClient.GenerateManifest(srcCtx, &apiclient.ManifestRequest{
				Repo:                            repo,
				Repos:                           repos,
				Revision:                        revision,
				NoCache:                         noCache,
				NoRevisionCache:                 noRevisionCache,
				AppLabelKey:                     appLabelKey,
				AppName:                         app.InstanceName(m.namespace),
				Namespace:                       appNamespace,
				ApplicationSource:               &source,
				KustomizeOptions:                kustomizeSettings,
				KubeVersion:                     serverVersion,
				ApiVersions:                     apiVersions,
				SourceIntegrity:                 sourceIntegrity,
				VerifySignature:                 sourceIntegrity != nil, // nolint:staticcheck
				HelmRepoCreds:                   helmRepoCreds,
				TrackingMethod:                  trackingMethod,
				EnabledSourceTypes:              enabledSourceTypes,
				HelmOptions:                     helmOptions,
				HasMultipleSources:              app.Spec.HasMultipleSources(),
				RefSources:                      refSources,
				ProjectName:                     proj.Name,
				ProjectSourceRepos:              proj.Spec.SourceRepos,
				AnnotationManifestGeneratePaths: app.GetAnnotation(v1alpha1.AnnotationKeyManifestGeneratePaths),
				InstallationID:                  installationID,
			})
			if err != nil {
				genErr := fmt.Errorf("failed to generate manifest for source %d of %d: %w", i+1, len(sources), err)
				if app.Spec.SourceHydrator != nil && app.Spec.SourceHydrator.HydrateTo != nil && strings.Contains(err.Error(), path.ErrMessageAppPathDoesNotExist) {
					genErr = fmt.Errorf("%w - waiting for an external process to update %s from %s", genErr, app.Spec.SourceHydrator.SyncSource.TargetBranch, app.Spec.SourceHydrator.HydrateTo.TargetBranch)
				}
				return genErr
			}

			targetObj, err := unmarshalManifests(manifestInfo.Manifests)
			if err != nil {
				return fmt.Errorf("failed to unmarshal manifests for source %d of %d: %w", i+1, len(sources), err)
			}
			targetObjs = append(targetObjs, targetObj...)
			manifestInfos = append(manifestInfos, manifestInfo)

			// Update eventual check problems with the ID of the current source. This is so users can attribute problems to correct sources
			if len(sources) > 1 {
				var sourceId string
				if source.Name != "" {
					sourceId = "source " + source.Name
				} else {
					sourceId = fmt.Sprintf("source %d of %d", i+1, len(sources))
				}
				manifestInfo.SourceIntegrityResult.InjectSourceName(sourceId)
			}
			return nil
		}(); err != nil {
			return nil, nil, false, err
		}
	}

	ts.AddCheckpoint("manifests_ms")
	logCtx := log.WithFields(applog.GetAppLogFields(app))
	for k, v := range ts.Timings() {
		logCtx = logCtx.WithField(k, v.Milliseconds())
	}
	logCtx = logCtx.WithField("time_ms", time.Since(ts.StartTime).Milliseconds())
	logCtx.Info("GetRepoObjs stats")

	return targetObjs, manifestInfos, revisionsMayHaveChanges, nil
}

// evaluateRevisionChanges checks if a single source revision has changes without generating manifests.
// Returns the resolved revision and whether changes were detected.
func (m *appStateManager) evaluateRevisionChanges(ctx context.Context, app *v1alpha1.Application, source v1alpha1.ApplicationSource, sourceIndex int, revision string, refSources v1alpha1.RefTargetRevisionMapping, syncedRefSources v1alpha1.RefTargetRevisionMapping, noRevisionCache bool, trackingMethod string, appLabelKey string, installationID string, serverVersion string, apiVersions []string, proj *v1alpha1.AppProject, repoClient apiclient.RepoServerServiceClient, sourceIntegrity *v1alpha1.SourceIntegrity) (string, bool, error) {
	alwaysResolveRevision := false
	if revision == "" {
		revision = source.TargetRevision
	}

	// Determine the synced revision and source type for comparison
	syncedRevision := app.Status.Sync.Revision
	if app.Spec.SourceHydrator != nil {
		if drySource := app.Spec.SourceHydrator.GetDrySource(); source.Equals(&drySource) {
			// Always resolve the revision even if UpdateRevisionForPaths is not called so we can
			// correctly compare it with the syncedRevision
			alwaysResolveRevision = true
			sourceIndex = -1 // Special case allowing GetSourcePtrByIndex() to return the dry source
			// Use LastComparedDryRevision as the synced revision for cache lookups
			syncedRevision = app.Status.SourceHydrator.LastComparedDryRevision
		}
	} else if app.Spec.HasMultipleSources() {
		if sourceIndex < len(app.Status.Sync.Revisions) {
			syncedRevision = app.Status.Sync.Revisions[sourceIndex]
		} else {
			syncedRevision = ""
		}
	}

	if source.IsRef() {
		// For ref source specifically, we always return false since their change are evaluated as part of the source
		// referencing them.
		return revision, false, nil
	}

	if syncedRevision == revision && revision != "" && len(refSources) == 0 {
		// if revisions are the same (and we are not using reference sources), we know there is no changes
		// TODO: Could be optimized to not call the repo server at all if we know this specific source does not use reference.
		return revision, false, nil
	}
	repo, err := m.db.GetRepository(ctx, source.RepoURL, proj.Name)
	if err != nil {
		return "", false, fmt.Errorf("failed to get repo %q: %w", git.SanitizeRepoURL(source.RepoURL), err)
	}

	keyManifestGenerateAnnotationVal := app.Annotations[v1alpha1.AnnotationKeyManifestGeneratePaths]

	if syncedRevision != "" && keyManifestGenerateAnnotationVal != "" {
		updateRevisionResult, err := repoClient.UpdateRevisionForPaths(ctx, &apiclient.UpdateRevisionForPathsRequest{
			Repo:               repo,
			Revision:           revision,
			SyncedRevision:     syncedRevision,
			NoRevisionCache:    noRevisionCache,
			Paths:              path.GetSourceRefreshPaths(app, source),
			AppLabelKey:        appLabelKey,
			AppName:            app.InstanceName(m.namespace),
			Namespace:          app.Spec.Destination.Namespace,
			ApplicationSource:  &source,
			KubeVersion:        serverVersion,
			ApiVersions:        apiVersions,
			TrackingMethod:     trackingMethod,
			RefSources:         refSources,
			SyncedRefSources:   syncedRefSources,
			HasMultipleSources: app.Spec.HasMultipleSources(),
			InstallationID:     installationID,
			SourceIntegrity:    sourceIntegrity,
		})
		if err != nil {
			return "", false, fmt.Errorf("failed to update revision for paths: %w", err)
		}

		resolvedRevision := revision
		if updateRevisionResult.Revision != "" {
			resolvedRevision = updateRevisionResult.Revision
		}

		return resolvedRevision, updateRevisionResult.Changes, nil
	} else if alwaysResolveRevision {
		resp, err := repoClient.ResolveRevision(ctx, &apiclient.ResolveRevisionRequest{
			Repo:              repo,
			App:               app,
			AmbiguousRevision: revision,
			SourceIndex:       int64(sourceIndex),
			NoRevisionCache:   noRevisionCache,
		})
		if err != nil {
			return "", false, fmt.Errorf("failed to resolve revision: %w", err)
		}
		revision = resp.Revision

		if syncedRevision == revision && revision != "" && len(refSources) == 0 {
			// if revisions are the same (and we are not using reference sources), we know there is no changes
			return revision, false, nil
		}
		return revision, true, nil
	}

	// For any types of sources where we cannot know if revision has changed, we return true as we cannot make assumptions.
	return revision, true, nil
}

func unmarshalManifests(manifests []string) ([]*unstructured.Unstructured, error) {
	targetObjs := make([]*unstructured.Unstructured, 0)
	for _, manifest := range manifests {
		obj, err := v1alpha1.UnmarshalToUnstructured(manifest)
		if err != nil {
			return nil, err
		}
		targetObjs = append(targetObjs, obj)
	}
	return targetObjs, nil
}

// NormalizeTargetObjects 对目标清单做「归一 + 去重」预处理，是进入 Reconcile 前的第一道清洗：
//   - 命名空间归一：cluster-scoped 资源强制清空 namespace；namespaced 资源缺省 namespace 时补为 app 目标 namespace；
//     一旦 namespace 被改写，就调用 setAppInstance 重新写入应用追踪标识（label/annotation），避免追踪信息与对象不一致；
//   - 去重（deduplicate）：以 Group/Kind/Namespace/Name 组成 ResourceKey 分组（generateName 对象用 generateName+序号
//     兜底出唯一 key），同 key 出现多次时保留「最后一个」定义，并为重复资源追加 RepeatedResourceWarning 条件。
//
// 注意：本函数会原地修改传入对象（SetNamespace），返回值不保证保持输入顺序（按 map 遍历）。
// 返回值：去重后的对象列表、重复资源告警条件、错误（仅 setAppInstance 失败时）。
//
// [学习思考] 去重采用「保留最后一个」并只发警告，而非报错拒绝；同时 map 遍历会打乱原有顺序。
// 在「多源/多环境 overlay 同名资源被覆盖」与「依赖清单顺序或 SyncWave 排序」的场景下，这种行为会带来
// 哪些确定性/可预期性问题？为何追踪标签要在 namespace 改写后重算，而不是只做一次？
// 提示：ResourceKey 的构成；键/值 map 遍历非确定性；namespace 变化会影响基于 namespace 的追踪标识计算。
func NormalizeTargetObjects(namespace string, objs []*unstructured.Unstructured, infoProvider kubeutil.ResourceInfoProvider, setAppInstance func(*unstructured.Unstructured) error) ([]*unstructured.Unstructured, []v1alpha1.ApplicationCondition, error) {
	targetByKey := make(map[kubeutil.ResourceKey][]*unstructured.Unstructured, len(objs))
	for i := range objs {
		obj := objs[i]
		if obj == nil {
			continue
		}

		namespaceModified := false
		isNamespaced := kubeutil.IsNamespacedOrUnknown(infoProvider, obj.GroupVersionKind().GroupKind())
		if !isNamespaced && obj.GetNamespace() != "" {
			// If a resource is cluster scoped, set the namespace to empty.
			obj.SetNamespace("")
			namespaceModified = true
		} else if isNamespaced && obj.GetNamespace() == "" {
			// If the object does not have a namespace specified, set it to the namespace of the application.
			obj.SetNamespace(namespace)
			namespaceModified = true
		}

		if namespaceModified {
			err := setAppInstance(obj)
			if err != nil {
				return nil, nil, fmt.Errorf("failed to set app instance label on resource %s/%s: %w", obj.GetKind(), obj.GetName(), err)
			}
		}

		key := kubeutil.GetResourceKey(obj)
		if key.Name == "" && obj.GetGenerateName() != "" {
			key.Name = fmt.Sprintf("%s%d", obj.GetGenerateName(), i)
		}
		targetByKey[key] = append(targetByKey[key], obj)
	}

	conditions := make([]v1alpha1.ApplicationCondition, 0)
	result := make([]*unstructured.Unstructured, 0, len(targetByKey))
	for key, targets := range targetByKey {
		if len(targets) > 1 {
			// If an object is duplicated in the target, we add a condition to the application.
			now := metav1.Now()
			conditions = append(conditions, v1alpha1.ApplicationCondition{
				Type:               v1alpha1.ApplicationConditionRepeatedResourceWarning,
				Message:            fmt.Sprintf("Resource %s appeared %d times among application resources.", key.String(), len(targets)),
				LastTransitionTime: &now,
			})
		}
		// Only keep the last target object to avoid duplicate resources.
		result = append(result, targets[len(targets)-1])
	}

	return result, conditions, nil
}

// getComparisonSettings will return the system level settings related to the
// diff/normalization process.
func (m *appStateManager) getComparisonSettings() (string, map[string]v1alpha1.ResourceOverride, *settings.ResourcesFilter, string, string, error) {
	resourceOverrides, err := m.settingsMgr.GetResourceOverrides()
	if err != nil {
		return "", nil, nil, "", "", err
	}
	appLabelKey, err := m.settingsMgr.GetAppInstanceLabelKey()
	if err != nil {
		return "", nil, nil, "", "", err
	}
	resFilter, err := m.settingsMgr.GetResourcesFilter()
	if err != nil {
		return "", nil, nil, "", "", err
	}
	installationID, err := m.settingsMgr.GetInstallationID()
	if err != nil {
		return "", nil, nil, "", "", err
	}
	trackingMethod, err := m.settingsMgr.GetTrackingMethod()
	if err != nil {
		return "", nil, nil, "", "", err
	}
	return appLabelKey, resourceOverrides, resFilter, installationID, trackingMethod, nil
}

func isManagedNamespace(ns *unstructured.Unstructured, app *v1alpha1.Application) bool {
	return ns != nil && ns.GetKind() == kubeutil.NamespaceKind && ns.GetName() == app.Spec.Destination.Namespace && app.Spec.SyncPolicy != nil && app.Spec.SyncPolicy.ManagedNamespaceMetadata != nil
}

// partitionTargetObjsForSync 将目标清单拆分成「交给 gitops-engine sync 的部分」与 PreDelete/PostDelete 钩子标记：
//   - PreDelete / PostDelete 钩子如果声明了 gitops-engine 可识别的同步阶段标记，仍保留在 syncObjs 中由引擎处理；
//   - 否则将其从传给引擎的清单里剔除，仅通过 hasPreDeleteHooks/hasPostDeleteHooks 告知上层（用于 finalizer 管控）。
//
// 该分流避免同一删除钩子既被 gitops-engine 处理又被控制器的 finalizer 逻辑重复处理，导致重复执行。
// partitionTargetObjsForSync returns the manifest subset passed to gitops-engine sync, and whether
// the full manifest set declared PreDelete and/or PostDelete hooks (for finalizer handling).
// Uses isPreDeleteHook / isPostDeleteHook / hasGitOpsEngineSyncPhaseHook from hook.go.
func partitionTargetObjsForSync(targetObjs []*unstructured.Unstructured) (syncObjs []*unstructured.Unstructured, hasPreDeleteHooks, hasPostDeleteHooks bool) {
	for _, obj := range targetObjs {
		if isPreDeleteHook(obj) {
			hasPreDeleteHooks = true
			if !hasGitOpsEngineSyncPhaseHook(obj) {
				continue
			}
		}
		if isPostDeleteHook(obj) {
			hasPostDeleteHooks = true
			if !hasGitOpsEngineSyncPhaseHook(obj) {
				continue
			}
		}
		syncObjs = append(syncObjs, obj)
	}
	return syncObjs, hasPreDeleteHooks, hasPostDeleteHooks
}

// CompareAppState 是 Application 状态比对的编排主干，按阶段顺序执行（每阶段写入 ts checkpoint）：
//  1. 取目标清单：本地 localManifests 或 GetRepoObjs；失败时记录 Condition 并受 repoErrorGracePeriod 宽限短路；
//  2. 归一/去重/过滤：NormalizeTargetObjects（命名空间归一 + 去重）→ 按 ResourcesFilter 剔除 excluded 资源与
//     不匹配 label selector 的目标（selector 排除同时从 live 集合删除，避免变成孤儿被 prune）；
//  3. 取实时状态并校验：liveStateCache.GetManagedLiveObjs → 项目权限检查（非同项目/不许可即剔除）→
//     共享资源告警（app instance label 指向其他应用）→ managedNamespaceMetadata 场景的「虚拟 namespace 补齐」；
//  4. 协调与 Diff：partitionTargetObjsForSync → sync.Reconcile(target, live) → 构建 DiffConfig
//     （忽略规则、overrides、tracking、OpenAPI resolver、SSD dry-run applier、diff 缓存复用）→ argodiff.StateDiffs；
//  5. 汇总：逐资源计算 SyncStatus（OutOfSync/Unknown/Synced，考虑 hook/skip/ignore/IgnoreExtraneous 与
//     isSelfReferencedObj）→ 总体 syncCode → setApplicationHealth 计算健康 → 组装 comparisonResult 与 conditions。
//
// 不变量/并发要点：reconciliation.Target/Live、managedResources、resourceSummaries、diffResults.Diffs 按索引一一对应；
// 任何加载失败都把 failedToLoadObjs 置真并将资源/整体状态降级为 Unknown，而不是直接返回错误；
// 函数本身不写 Application CR（写回由上层完成），仅可能更新缓存（diff 缓存）与 repoErrorCache。
//
// [学习思考] CompareAppState 把「加载失败」统一降级为 Unknown 并通过 conditions 上报，同时仍尽量返回结果；
// 这条策略对「避免误自动同步/误 prune」有什么价值？反过来，在多阶段中某些失败（如 live 加载失败、diff 失败、
// 权限查询失败）被吞掉后，可能让上层做出错误决策吗？请结合 failedToLoadObjs 的赋值点与 syncCode 的最终判定分析。
// 提示：关注 Unknown 状态如何抑制 auto-sync；关注 selectorExcludedKeys 同步删 live、managedNamespace 补齐等副作用。
// CompareAppState compares application git state to the live app state, using the specified
// revision and supplied source. If revision or overrides are empty, then compares against
// revision and overrides in the app spec.
func (m *appStateManager) CompareAppState(ctx context.Context, app *v1alpha1.Application, project *v1alpha1.AppProject, revisions []string, sources []v1alpha1.ApplicationSource, noCache bool, noRevisionCache bool, localManifests []string, hasMultipleSources bool) (_ *comparisonResult, retErr error) {
	ctx, span := tracer.Start(ctx, "controller.CompareAppState")
	setAppTraceAttrs(span, app)
	defer func() { traceutil.EndSpan(span, retErr) }()
	ts := stats.NewTimingStats()
	logCtx := log.WithFields(applog.GetAppLogFields(app))

	// Build initial sync status
	syncStatus := &v1alpha1.SyncStatus{
		ComparedTo: v1alpha1.ComparedTo{
			Destination:       app.Spec.Destination,
			IgnoreDifferences: app.Spec.IgnoreDifferences,
		},
		Status: v1alpha1.SyncStatusCodeUnknown,
	}
	if hasMultipleSources {
		syncStatus.ComparedTo.Sources = sources
		syncStatus.Revisions = revisions
	} else {
		if len(sources) > 0 {
			syncStatus.ComparedTo.Source = sources[0]
		} else {
			logCtx.Warn("CompareAppState: sources should not be empty")
		}
		if len(revisions) > 0 {
			syncStatus.Revision = revisions[0]
		}
	}

	appLabelKey, resourceOverrides, resFilter, installationID, trackingMethod, err := m.getComparisonSettings()
	ts.AddCheckpoint("settings_ms")
	if err != nil {
		log.Infof("Basic comparison settings cannot be loaded, using unknown comparison: %s", err.Error())
		return &comparisonResult{syncStatus: syncStatus, healthStatus: health.HealthStatusUnknown}, nil
	}

	// do best effort loading live and target state to present as much information about app state as possible
	failedToLoadObjs := false
	conditions := make([]v1alpha1.ApplicationCondition, 0)

	destCluster, err := argo.GetDestinationCluster(ctx, app.Spec.Destination, m.db)
	if err != nil {
		return nil, err
	}

	logCtx.Infof("Comparing app state (cluster: %s, namespace: %s)", app.Spec.Destination.Server, app.Spec.Destination.Namespace)

	var targetObjs []*unstructured.Unstructured
	now := metav1.Now()

	var manifestInfos []*apiclient.ManifestResponse
	targetNsExists := false

	var revisionsMayHaveChanges bool

	if len(localManifests) == 0 {
		// If the length of revisions is not same as the length of sources,
		// we take the revisions from the sources directly for all the sources.
		if len(revisions) != len(sources) {
			revisions = make([]string, 0)
			for _, source := range sources {
				revisions = append(revisions, source.TargetRevision)
			}
		}

		targetObjs, manifestInfos, revisionsMayHaveChanges, err = m.GetRepoObjs(ctx, app, sources, appLabelKey, revisions, noCache, noRevisionCache, project.EffectiveSourceIntegrity(), project, true)
		if err != nil {
			targetObjs = make([]*unstructured.Unstructured, 0)
			msg := "Failed to load target state: " + err.Error()
			conditions = append(conditions, v1alpha1.ApplicationCondition{Type: v1alpha1.ApplicationConditionComparisonError, Message: msg, LastTransitionTime: &now})
			if firstSeen, ok := m.repoErrorCache.Load(app.Name); ok {
				if time.Since(firstSeen.(time.Time)) <= m.repoErrorGracePeriod && !noRevisionCache {
					// if first seen is less than grace period and it's not a Level 3 comparison,
					// ignore error and short circuit
					logCtx.Debugf("Ignoring repo error %v, already encountered error in grace period", err.Error())
					return nil, ErrCompareStateRepo
				}
			} else if !noRevisionCache {
				logCtx.Debugf("Ignoring repo error %v, new occurrence", err.Error())
				m.repoErrorCache.Store(app.Name, time.Now())
				return nil, ErrCompareStateRepo
			}
			failedToLoadObjs = true
		} else {
			m.repoErrorCache.Delete(app.Name)
		}
	} else {
		// Prevent applying local manifests for now when source integrity is enforced
		// This is also enforced on API level, but as a last resort, we also enforce it here
		if sourceintegrity.HasCriteria(project.EffectiveSourceIntegrity(), sources...) {
			msg := "Cannot use local manifests when source integrity is enforced"
			targetObjs = make([]*unstructured.Unstructured, 0)
			conditions = append(conditions, v1alpha1.ApplicationCondition{Type: v1alpha1.ApplicationConditionComparisonError, Message: msg, LastTransitionTime: &now})
			failedToLoadObjs = true
		} else {
			targetObjs, err = unmarshalManifests(localManifests)
			if err != nil {
				targetObjs = make([]*unstructured.Unstructured, 0)
				msg := "Failed to load local manifests: " + err.Error()
				conditions = append(conditions, v1alpha1.ApplicationCondition{Type: v1alpha1.ApplicationConditionComparisonError, Message: msg, LastTransitionTime: &now})
				failedToLoadObjs = true
			}
		}
		// empty out manifestInfoMap
		manifestInfos = make([]*apiclient.ManifestResponse, 0)
	}
	ts.AddCheckpoint("git_ms")

	var infoProvider kubeutil.ResourceInfoProvider
	infoProvider, err = m.liveStateCache.GetClusterCache(destCluster)
	if err != nil {
		infoProvider = &resourceInfoProviderStub{}
	}

	targetObjs, dedupConditions, err := NormalizeTargetObjects(app.Spec.Destination.Namespace, targetObjs, infoProvider, func(u *unstructured.Unstructured) error {
		return m.resourceTracking.SetAppInstance(u, appLabelKey, app.InstanceName(m.namespace), app.Spec.Destination.Namespace, v1alpha1.TrackingMethod(trackingMethod), installationID)
	})
	if err != nil {
		msg := "Failed to normalize target state: " + err.Error()
		conditions = append(conditions, v1alpha1.ApplicationCondition{Type: v1alpha1.ApplicationConditionComparisonError, Message: msg, LastTransitionTime: &now})
	}
	conditions = append(conditions, dedupConditions...)

	var selectorExcludedKeys []kubeutil.ResourceKey
	for i, v := range slices.Backward(targetObjs) {
		targetObj := v
		gvk := targetObj.GroupVersionKind()
		if resFilter.IsExcludedResource(gvk.Group, gvk.Kind, destCluster.Server) {
			targetObjs = append(targetObjs[:i], targetObjs[i+1:]...)
			conditions = append(conditions, v1alpha1.ApplicationCondition{
				Type:               v1alpha1.ApplicationConditionExcludedResourceWarning,
				Message:            fmt.Sprintf("Resource %s/%s %s is excluded in the settings", gvk.Group, gvk.Kind, targetObj.GetName()),
				LastTransitionTime: &now,
			})
		} else if selectorStr := resFilter.GetLabelSelector(gvk.Group, gvk.Kind, destCluster.Server); selectorStr != "" {
			// the selector is validated when the settings are loaded, so it is expected to parse
			if selector, err := labels.Parse(selectorStr); err == nil && !selector.Matches(labels.Set(targetObj.GetLabels())) {
				// Argo CD never observes the live object, so treat it like an exclusion: an unwatched
				// target can never be Synced, and self-heal would re-apply it forever (#31038)
				targetObjs = append(targetObjs[:i], targetObjs[i+1:]...)
				selectorExcludedKeys = append(selectorExcludedKeys, kubeutil.GetResourceKey(targetObj))
				conditions = append(conditions, v1alpha1.ApplicationCondition{
					Type:               v1alpha1.ApplicationConditionExcludedResourceWarning,
					Message:            fmt.Sprintf("Resource %s/%s %s does not match the resource selector %q in the settings and is excluded", gvk.Group, gvk.Kind, targetObj.GetName(), selectorStr),
					LastTransitionTime: &now,
				})
			}
		}

		// If we reach this path, this means that a namespace has been both defined in Git, as well in the
		// application's managedNamespaceMetadata. We want to ensure that this manifest is the one being used instead
		// of what is present in managedNamespaceMetadata.
		if isManagedNamespace(targetObj, app) {
			targetNsExists = true
		}
	}
	ts.AddCheckpoint("dedup_ms")

	liveObjByKey, err := m.liveStateCache.GetManagedLiveObjs(destCluster, app, targetObjs)
	if err != nil {
		liveObjByKey = make(map[kubeutil.ResourceKey]*unstructured.Unstructured)
		msg := "Failed to load live state: " + err.Error()
		conditions = append(conditions, v1alpha1.ApplicationCondition{Type: v1alpha1.ApplicationConditionComparisonError, Message: msg, LastTransitionTime: &now})
		failedToLoadObjs = true
	}
	// The live object can still match the selector (e.g. its labels changed only in Git), so it is
	// still watched; drop it as well, or it would show up as an orphan and get pruned.
	for _, key := range selectorExcludedKeys {
		delete(liveObjByKey, key)
	}

	logCtx.Debugf("Retrieved live manifests")
	// filter out all resources which are not permitted in the application project
	for k, v := range liveObjByKey {
		permitted, err := project.IsLiveResourcePermitted(v, destCluster, func(project string) ([]*v1alpha1.Cluster, error) {
			clusters, err := m.db.GetProjectClusters(ctx, project)
			if err != nil {
				return nil, fmt.Errorf("failed to get clusters for project %q: %w", project, err)
			}
			return clusters, nil
		})
		if err != nil {
			msg := fmt.Sprintf("Failed to check if live resource %q is permitted in project %q: %s", k.String(), app.Spec.Project, err.Error())
			conditions = append(conditions, v1alpha1.ApplicationCondition{Type: v1alpha1.ApplicationConditionComparisonError, Message: msg, LastTransitionTime: &now})
			failedToLoadObjs = true
			continue
		}

		if !permitted {
			delete(liveObjByKey, k)
		}
	}

	for _, liveObj := range liveObjByKey {
		if liveObj != nil {
			appInstanceName := m.resourceTracking.GetAppName(liveObj, appLabelKey, v1alpha1.TrackingMethod(trackingMethod), installationID)
			if appInstanceName != "" && appInstanceName != app.InstanceName(m.namespace) {
				fqInstanceName := strings.ReplaceAll(appInstanceName, "_", "/")
				conditions = append(conditions, v1alpha1.ApplicationCondition{
					Type:               v1alpha1.ApplicationConditionSharedResourceWarning,
					Message:            fmt.Sprintf("%s/%s is part of applications %s and %s", liveObj.GetKind(), liveObj.GetName(), app.QualifiedName(), fqInstanceName),
					LastTransitionTime: &now,
				})
			}

			// For the case when a namespace is managed with `managedNamespaceMetadata` AND it has resource tracking
			// enabled (e.g. someone manually adds resource tracking labels or annotations), we need to do some
			// bookkeeping in order to prevent the managed namespace from being pruned.
			//
			// Live namespaces which are managed namespaces (i.e. application namespaces which are managed with
			// CreateNamespace=true and has non-nil managedNamespaceMetadata) will (usually) not have a corresponding
			// entry in source control. In order for the namespace not to risk being pruned, we'll need to generate a
			// namespace which we can compare the live namespace with. For that, we'll do the same as is done in
			// gitops-engine, the difference here being that we create a managed namespace which is only used for comparison.
			//
			// targetNsExists == true implies that it already exists as a target, so no need to add the namespace to the
			// targetObjs array.
			if isManagedNamespace(liveObj, app) && !targetNsExists {
				nsSpec := &corev1.Namespace{APIVersion: "v1", Kind: kubeutil.NamespaceKind, Name: liveObj.GetName()}
				managedNs, err := kubeutil.ToUnstructured(nsSpec)
				if err != nil {
					conditions = append(conditions, v1alpha1.ApplicationCondition{Type: v1alpha1.ApplicationConditionComparisonError, Message: err.Error(), LastTransitionTime: &now})
					failedToLoadObjs = true
					continue
				}

				// No need to care about the return value here, we just want the modified managedNs
				_, err = syncNamespace(app.Spec.SyncPolicy)(managedNs, liveObj)
				if err != nil {
					conditions = append(conditions, v1alpha1.ApplicationCondition{Type: v1alpha1.ApplicationConditionComparisonError, Message: err.Error(), LastTransitionTime: &now})
					failedToLoadObjs = true
				} else {
					targetObjs = append(targetObjs, managedNs)
				}
			}
		}
	}
	targetObjsForSync, hasPreDeleteHooks, hasPostDeleteHooks := partitionTargetObjsForSync(targetObjs)

	reconciliation := sync.Reconcile(targetObjsForSync, liveObjByKey, app.Spec.Destination.Namespace, infoProvider)
	ts.AddCheckpoint("live_ms")

	compareOptions, err := m.settingsMgr.GetResourceCompareOptions()
	if err != nil {
		log.Warnf("Could not get compare options from ConfigMap (assuming defaults): %v", err)
		compareOptions = settings.GetDefaultDiffOptions()
	}
	manifestRevisions := make([]string, 0)

	for _, manifestInfo := range manifestInfos {
		manifestRevisions = append(manifestRevisions, manifestInfo.Revision)
	}

	serverSideDiff := shouldUseServerSideDiff(app, m.serverSideDiff)

	// With server-side diff, a new revision keeps the cached diff when every target is identical to
	// the one it was computed from. This also covers the auto-sync that starts before the reconcile
	// persisted the new revision. useDiffCache only calls this after its cheaper checks pass, and
	// the loaded diff is handed to the diff config.
	var cachedDiff []*v1alpha1.ResourceDiff
	targetsMatchCache := func() bool {
		if m.cache == nil || m.cache.GetAppManagedResources(app.InstanceName(m.namespace), &cachedDiff) != nil {
			cachedDiff = nil
			return false
		}
		return targetsMatchCachedDiff(cachedDiff, reconciliation.Target, reconciliation.Live)
	}
	useDiffCache := useDiffCache(noCache, manifestInfos, sources, app, manifestRevisions, targetsMatchCache, m.statusRefreshTimeout, serverSideDiff, logCtx)

	diffConfigBuilder := argodiff.NewDiffConfigBuilder().
		WithDiffSettings(app.Spec.IgnoreDifferences, resourceOverrides, compareOptions.IgnoreAggregatedRoles, m.ignoreNormalizerOpts).
		WithTracking(appLabelKey, trackingMethod)

	if useDiffCache {
		diffConfigBuilder.WithCache(m.cache, app.InstanceName(m.namespace))
		if cachedDiff != nil {
			diffConfigBuilder.WithCachedDiff(cachedDiff)
		}
	} else {
		diffConfigBuilder.WithNoCache()
	}

	if resourceutil.HasAnnotationOption(app, common.AnnotationCompareOptions, "IncludeMutationWebhook=true") {
		diffConfigBuilder.WithIgnoreMutationWebhook(false)
	}

	schemaResolver, err := m.getOpenAPISchemaResolver(destCluster)
	if err != nil {
		conditions = append(conditions, v1alpha1.ApplicationCondition{Type: v1alpha1.ApplicationConditionUnknownError, Message: err.Error(), LastTransitionTime: &now})
	}
	diffConfigBuilder.WithOpenAPISchemaResolver(schemaResolver)
	diffConfigBuilder.WithManager(common.ArgoCDSSAManager)

	diffConfigBuilder.WithServerSideDiff(serverSideDiff)

	if serverSideDiff {
		applier, cleanup, err := m.getServerSideDiffDryRunApplier(destCluster, project, app)
		if err != nil {
			log.Errorf("CompareAppState error getting server side diff dry run applier: %s", err)
			conditions = append(conditions, v1alpha1.ApplicationCondition{Type: v1alpha1.ApplicationConditionUnknownError, Message: err.Error(), LastTransitionTime: &now})
		} else {
			defer cleanup()
			diffConfigBuilder.WithServerSideDryRunner(diff.NewK8sServerSideDryRunner(applier))
		}
	}

	// it is necessary to ignore the error at this point to avoid creating duplicated
	// application conditions as argo.StateDiffs will validate this diffConfig again.
	diffConfig, _ := diffConfigBuilder.Build()

	// Scope the diff span with a closure so it ends even if StateDiffs panics, while keeping
	// it attributed to just the diff rather than the rest of CompareAppState.
	var diffResults *diff.DiffResultList
	err = func() (retErr error) {
		_, diffSpan := tracer.Start(ctx, "controller.diff")
		defer func() { traceutil.EndSpan(diffSpan, retErr) }()
		diffResults, retErr = argodiff.StateDiffs(ctx, reconciliation.Live, reconciliation.Target, diffConfig)
		return retErr
	}()
	if err != nil {
		diffResults = &diff.DiffResultList{}
		failedToLoadObjs = true
		msg := "Failed to compare desired state to live state: " + err.Error()
		conditions = append(conditions, v1alpha1.ApplicationCondition{Type: v1alpha1.ApplicationConditionComparisonError, Message: msg, LastTransitionTime: &now})
	}
	ts.AddCheckpoint("diff_ms")

	syncCode := v1alpha1.SyncStatusCodeSynced
	managedResources := make([]managedResource, len(reconciliation.Target))
	resourceSummaries := make([]v1alpha1.ResourceStatus, len(reconciliation.Target))
	for i, targetObj := range reconciliation.Target {
		liveObj := reconciliation.Live[i]
		obj := liveObj
		if obj == nil {
			obj = targetObj
		}
		if obj == nil {
			continue
		}
		gvk := obj.GroupVersionKind()

		isSelfReferencedObj := m.isSelfReferencedObj(liveObj, targetObj, app.GetName(), v1alpha1.TrackingMethod(trackingMethod), installationID)

		resState := v1alpha1.ResourceStatus{
			Namespace:                    obj.GetNamespace(),
			Name:                         obj.GetName(),
			Kind:                         gvk.Kind,
			Version:                      gvk.Version,
			Group:                        gvk.Group,
			Hook:                         isHook(obj),
			RequiresPruning:              targetObj == nil && liveObj != nil && isSelfReferencedObj,
			RequiresDeletionConfirmation: isObjRequiresDeletionConfirmation(targetObj, app) || isObjRequiresDeletionConfirmation(liveObj, app),
		}
		if targetObj != nil {
			resState.SyncWave = int64(syncwaves.Wave(targetObj))
		} else if resState.Hook {
			for _, hookObj := range reconciliation.Hooks {
				if hookObj.GetName() == liveObj.GetName() && hookObj.GetKind() == liveObj.GetKind() && hookObj.GetNamespace() == liveObj.GetNamespace() {
					resState.SyncWave = int64(syncwaves.Wave(hookObj))
					break
				}
			}
		}

		var diffResult diff.DiffResult
		if i < len(diffResults.Diffs) {
			diffResult = diffResults.Diffs[i]
		} else {
			diffResult = diff.DiffResult{Modified: false, NormalizedLive: []byte("{}"), PredictedLive: []byte("{}")}
		}

		// For the case when a namespace is managed with `managedNamespaceMetadata` AND it has resource tracking
		// enabled (e.g. someone manually adds resource tracking labels or annotations), we need to do some
		// bookkeeping in order to ensure that it's not considered `OutOfSync` (since it does not exist in source
		// control).
		//
		// This is in addition to the bookkeeping we do (see `isManagedNamespace` and its references) to prevent said
		// namespace from being pruned.
		isManagedNs := isManagedNamespace(targetObj, app) && liveObj == nil

		switch {
		case resState.Hook || ignore.Ignore(obj) || (targetObj != nil && hookutil.Skip(targetObj)) || !isSelfReferencedObj:
			// For resource hooks, skipped resources or objects that may have
			// been created by another controller with annotations copied from
			// the source object, don't store sync status, and do not affect
			// overall sync status
		case !isManagedNs && (diffResult.Modified || targetObj == nil || liveObj == nil):
			// Set resource state to OutOfSync since one of the following is true:
			// * target and live resource are different
			// * target resource not defined and live resource is extra
			// * target resource present but live resource is missing
			resState.Status = v1alpha1.SyncStatusCodeOutOfSync
			// we ignore the status if the obj needs pruning AND we have the annotation
			needsPruning := targetObj == nil && liveObj != nil
			if !needsPruning || !resourceutil.HasAnnotationOption(obj, common.AnnotationCompareOptions, "IgnoreExtraneous") {
				syncCode = v1alpha1.SyncStatusCodeOutOfSync
			}
		default:
			resState.Status = v1alpha1.SyncStatusCodeSynced
		}
		// set unknown status to all resource that are not permitted in the app project
		isNamespaced, err := m.liveStateCache.IsNamespaced(destCluster, gvk.GroupKind())
		if !project.IsGroupKindNamePermitted(gvk.GroupKind(), obj.GetName(), isNamespaced && err == nil) {
			resState.Status = v1alpha1.SyncStatusCodeUnknown
		}

		if isNamespaced && obj.GetNamespace() == "" {
			conditions = append(conditions, v1alpha1.ApplicationCondition{Type: v1alpha1.ApplicationConditionInvalidSpecError, Message: fmt.Sprintf("Namespace for %s %s is missing.", obj.GetName(), gvk.String()), LastTransitionTime: &now})
		}

		// we can't say anything about the status if we were unable to get the target objects
		if failedToLoadObjs {
			resState.Status = v1alpha1.SyncStatusCodeUnknown
		}

		resourceVersion := ""
		if liveObj != nil {
			resourceVersion = liveObj.GetResourceVersion()
		}
		managedResources[i] = managedResource{
			Name:            resState.Name,
			Namespace:       resState.Namespace,
			Group:           resState.Group,
			Kind:            resState.Kind,
			Version:         resState.Version,
			Live:            liveObj,
			Target:          targetObj,
			Diff:            diffResult,
			Hook:            resState.Hook,
			ResourceVersion: resourceVersion,
		}
		resourceSummaries[i] = resState
	}

	if failedToLoadObjs {
		syncCode = v1alpha1.SyncStatusCodeUnknown
	} else if app.HasChangedManagedNamespaceMetadata() {
		syncCode = v1alpha1.SyncStatusCodeOutOfSync
	}

	syncStatus.Status = syncCode

	// Update the initial revision to the resolved manifest SHA
	if hasMultipleSources {
		syncStatus.Revisions = manifestRevisions
	} else if len(manifestRevisions) > 0 {
		syncStatus.Revision = manifestRevisions[0]
	}

	ts.AddCheckpoint("sync_ms")

	healthStatus, healthMessage, err := setApplicationHealth(managedResources, resourceSummaries, resourceOverrides, app, m.persistResourceHealth)
	if err != nil {
		conditions = append(conditions, v1alpha1.ApplicationCondition{Type: v1alpha1.ApplicationConditionComparisonError, Message: "error setting app health: " + err.Error(), LastTransitionTime: &now})
	}

	for _, manifestInfo := range manifestInfos {
		if manifestInfo != nil {
			if err = manifestInfo.SourceIntegrityResult.AsError(); err != nil {
				conditions = append(conditions, v1alpha1.ApplicationCondition{
					Type:               v1alpha1.ApplicationConditionComparisonError,
					Message:            err.Error(),
					LastTransitionTime: &now,
				})
			}

			// Can happen during migration when the legacy SignatureKeys are used AND the repo-server have not yet been
			// upgraded to version using Source Integrity. So the manifests comes in with verifyResult only, that we have to interpret anyway.
			if manifestInfo.SourceIntegrityResult == nil && manifestInfo.VerifyResult != "" { // nolint:staticcheck
				legacyVerifySignature := len(project.Spec.SignatureKeys) > 0 && sourceintegrity.IsGPGEnabled() // nolint:staticcheck
				if legacyVerifySignature {
					var keys []string
					for _, key := range project.Spec.SignatureKeys { // nolint:staticcheck
						keys = append(keys, key.KeyID)
					}
					condition := sourceintegrity.VerifyGnuPGSignature(manifestInfo.Revision, keys, manifestInfo.VerifyResult) // nolint:staticcheck
					if condition != nil {
						conditions = append(conditions, *condition)
					}
				}
			}
		}
	}

	compRes := comparisonResult{
		syncStatus:              syncStatus,
		healthStatus:            healthStatus,
		healthMessage:           healthMessage,
		resources:               resourceSummaries,
		managedResources:        managedResources,
		reconciliationResult:    reconciliation,
		diffConfig:              diffConfig,
		diffResultList:          diffResults,
		hasPostDeleteHooks:      hasPostDeleteHooks,
		hasPreDeleteHooks:       hasPreDeleteHooks,
		revisionsMayHaveChanges: revisionsMayHaveChanges,
	}

	if hasMultipleSources {
		for _, manifestInfo := range manifestInfos {
			compRes.appSourceTypes = append(compRes.appSourceTypes, v1alpha1.ApplicationSourceType(manifestInfo.SourceType))
		}
	} else {
		for _, manifestInfo := range manifestInfos {
			compRes.appSourceType = v1alpha1.ApplicationSourceType(manifestInfo.SourceType)
			break
		}
	}

	if cond := syncWarningCondition(app.Status.OperationState, now); cond != nil {
		conditions = append(conditions, *cond)
	}

	app.Status.SetConditions(conditions, map[v1alpha1.ApplicationConditionType]bool{
		v1alpha1.ApplicationConditionComparisonError:         true,
		v1alpha1.ApplicationConditionSharedResourceWarning:   true,
		v1alpha1.ApplicationConditionRepeatedResourceWarning: true,
		v1alpha1.ApplicationConditionExcludedResourceWarning: true,
		v1alpha1.ApplicationConditionSyncWarning:             true,
	})
	ts.AddCheckpoint("health_ms")
	compRes.timings = ts.Timings()
	return &compRes, nil
}

// shouldUseServerSideDiff 决定是否启用服务端 Diff（SSD），优先级：
// 显式注解 ServerSideDiff=false 永远关闭 > 控制器级开关 controllerLevelSSD / 注解 ServerSideDiff=true /
// 同步选项 ServerSideApply=true（其语义已取代废弃的 Structured-Merge Diff）。
// shouldUseServerSideDiff returns whether Server-Side Diff should be used for
// the given application. It is enabled by the controller-level flag, the
// `ServerSideDiff=true` compare-option annotation, or the `ServerSideApply=true`
// sync option (which supersedes the discontinued Structured-Merge Diff strategy).
// An explicit `ServerSideDiff=false` annotation always disables it.
func shouldUseServerSideDiff(app *v1alpha1.Application, controllerLevelSSD bool) bool {
	if resourceutil.HasAnnotationOption(app, common.AnnotationCompareOptions, "ServerSideDiff=false") {
		return false
	}
	return controllerLevelSSD ||
		resourceutil.HasAnnotationOption(app, common.AnnotationCompareOptions, "ServerSideDiff=true") ||
		(app.Spec.SyncPolicy != nil && app.Spec.SyncPolicy.SyncOptions.HasOption("ServerSideApply=true"))
}

// targetsMatchCachedDiff 用于「revision 变了但目标内容可能没变」时，判断能否复用已缓存的服务端 Diff：
// 仅当 targets 与 lives 数量一致、每个目标序列化后的 JSON 与缓存条目中的 TargetState 完全相等（target 为 nil 时
// 以 live 兜底并用 "null" 比对）时才返回 true。安全边界：涉及 Secret（且群组为空的核心 Secret）时直接返回 false，
// 因为缓存的 Secret 内容经过脱敏（masked），无法据此确认目标未变。
//
// [学习思考] 服务端 Diff 缓存以「目标对象 JSON 完全相等」为复用条件，并把带 target 的 Secret 一律判为不匹配。
// 这种基于内容哈希式比对的复用策略，在「目标未变但集群 OpenAPI schema/默认值/准入 webhook 变化」「revision 变化但
// 目标一致」「缓存的 TargetState 被脱敏或截断」等场景下，可能引入陈旧 diff 吗？为何只对 Secret 设硬性 false？
// 提示：缓存来自 appstatecache（ResultTargetState 掩码）；SSD 结果依赖集群侧 dry-run 语义；思考无法在缓存键中表达的因素。
// targetsMatchCachedDiff reports whether every target is identical to the target stored with its
// cached diff. Secrets are stored masked, so an app with a target Secret never matches.
func targetsMatchCachedDiff(cachedDiff []*v1alpha1.ResourceDiff, targets, lives []*unstructured.Unstructured) bool {
	if len(targets) != len(lives) {
		return false
	}
	cachedTargets := make(map[kubeutil.ResourceKey]string, len(cachedDiff))
	for _, res := range cachedDiff {
		cachedTargets[kubeutil.NewResourceKey(res.Group, res.Kind, res.Namespace, res.Name)] = res.TargetState
	}
	for i, target := range targets {
		obj := target
		if obj == nil {
			obj = lives[i]
		}
		if obj == nil {
			continue
		}
		key := kubeutil.GetResourceKey(obj)
		if key.Group == "" && key.Kind == kubeutil.SecretKind && target != nil {
			return false
		}
		cachedTarget, ok := cachedTargets[key]
		if !ok {
			return false
		}
		targetState := "null"
		if target != nil {
			data, err := json.Marshal(target)
			if err != nil {
				return false
			}
			targetState = string(data)
		}
		if targetState != cachedTarget {
			return false
		}
	}
	return true
}

// syncWarningPrefix identifies warnings returned by the Kubernetes API server.
const syncWarningPrefix = "Warning: "

// maxSyncWarningResourcesShown bounds how many warnings are rendered in application conditions to keep them readable.
const maxSyncWarningResourcesShown = 10

// syncWarningCondition returns a SyncWarning condition when the last successful sync reported
// warnings for one or more resources.
func syncWarningCondition(state *v1alpha1.OperationState, now metav1.Time) *v1alpha1.ApplicationCondition {
	// Report warnings only for successful syncs.
	if state == nil || state.SyncResult == nil || !state.Phase.Successful() {
		return nil
	}

	warned := make([]*v1alpha1.ResourceResult, 0, len(state.SyncResult.Resources))
	for _, res := range state.SyncResult.Resources {
		if res != nil && strings.Contains(res.Message, syncWarningPrefix) {
			warned = append(warned, res)
		}
	}
	if len(warned) == 0 {
		return nil
	}

	return &v1alpha1.ApplicationCondition{
		Type: v1alpha1.ApplicationConditionSyncWarning,
		Message: fmt.Sprintf("The last sync completed successfully but reported warnings for %s. "+
			"See each resource's message in the sync result for details.", formatSyncWarningResources(warned)),
		LastTransitionTime: &now,
	}
}

// formatSyncWarningResources summarizes the warned resources as a count followed by their
// group/kind:namespace/name identifiers, listing at most maxSyncWarningResourcesShown of them.
func formatSyncWarningResources(warned []*v1alpha1.ResourceResult) string {
	resources := "resources"
	if len(warned) == 1 {
		resources = "resource"
	}

	listed := make([]string, 0, maxSyncWarningResourcesShown)
	for i, res := range warned {
		if i >= maxSyncWarningResourcesShown {
			break
		}
		gk := res.Kind
		if res.Group != "" {
			gk = res.Group + "/" + res.Kind
		}
		name := res.Name
		if res.Namespace != "" {
			name = res.Namespace + "/" + res.Name
		}
		listed = append(listed, gk+":"+name)
	}

	summary := fmt.Sprintf("%d %s: %s", len(warned), resources, strings.Join(listed, ", "))
	if remaining := len(warned) - len(listed); remaining > 0 {
		summary += fmt.Sprintf(" and %d more", remaining)
	}
	return summary
}

// useDiffCache 决定本次 Diff 是否可以复用缓存，按「由廉价到昂贵」顺序短路判定：
// noCache、sync 状态 Unknown、用户显式请求 refresh、状态过期（SSD 例外，允许软过期仍用缓存以降低 API 压力）、
// manifestInfos 与 sources 数量不一致、revision 变化（SSD 例外，此时再调用 targetsMatchCache 二次确认）、
// spec/ComparedTo 不一致（specEqualsCompareTo）。
// 该顺序保证 targetsMatchCache（序列化比对，较贵）只在其它条件都通过后才执行。
// useDiffCache will determine if the diff should be calculated based
// on the existing live state cache or not. When the revision changed with server-side diff,
// it calls targetsMatchCache last, after the cheaper checks.
func useDiffCache(noCache bool, manifestInfos []*apiclient.ManifestResponse, sources []v1alpha1.ApplicationSource, app *v1alpha1.Application, manifestRevisions []string, targetsMatchCache func() bool, statusRefreshTimeout time.Duration, serverSideDiff bool, log *log.Entry) bool {
	if noCache {
		log.WithField("useDiffCache", "false").Debug("noCache is true")
		return false
	}
	if app.Status.Sync.Status == v1alpha1.SyncStatusCodeUnknown {
		log.WithField("useDiffCache", "false").Debug("sync status is Unknown")
		return false
	}
	refreshType, refreshRequested := app.IsRefreshRequested()
	if refreshRequested {
		log.WithField("useDiffCache", "false").Debugf("refresh type %s requested", string(refreshType))
		return false
	}
	// serverSideDiff should still use cache even if status is expired.
	// This is an attempt to avoid hitting k8s API server too frequently during
	// app refresh with serverSideDiff is enabled. If there are negative side
	// effects identified with this approach, the serverSideDiff should be removed
	// from this condition.
	softExpired, _ := comparisonExpiry(app.Status, statusRefreshTimeout, 0)
	if softExpired && !serverSideDiff {
		log.WithField("useDiffCache", "false").Debug("app.status.expired")
		return false
	}

	if len(manifestInfos) != len(sources) {
		log.WithField("useDiffCache", "false").Debug("manifestInfos len != sources len")
		return false
	}

	revisionChanged := !reflect.DeepEqual(app.Status.GetRevisions(), manifestRevisions)
	if revisionChanged && !serverSideDiff {
		log.WithField("useDiffCache", "false").Debug("revisionChanged")
		return false
	}

	if !specEqualsCompareTo(app.Spec, sources, app.Status.Sync.ComparedTo) {
		log.WithField("useDiffCache", "false").Debug("specChanged")
		return false
	}

	if revisionChanged {
		if !targetsMatchCache() {
			log.WithField("useDiffCache", "false").Debug("revisionChanged: targets differ from the cached diff")
			return false
		}
		log.Debug("revision changed but the targets match the cached diff")
	}

	log.WithField("useDiffCache", "true").Debug("using diff cache")
	return true
}

// specEqualsCompareTo compares the application spec to the comparedTo status. It normalizes the destination to match
// the comparedTo destination before comparing. It does not mutate the original spec or comparedTo.
func specEqualsCompareTo(spec v1alpha1.ApplicationSpec, sources []v1alpha1.ApplicationSource, comparedTo v1alpha1.ComparedTo) bool {
	// spec is passed by value and BuildComparedToStatus only reads it, so the original is not mutated.
	compareToSpec := spec.BuildComparedToStatus(sources)
	return reflect.DeepEqual(comparedTo, compareToSpec)
}

func isObjRequiresDeletionConfirmation(obj *unstructured.Unstructured, app *v1alpha1.Application) bool {
	if obj == nil {
		return false
	}
	deleteOption := resourceutil.GetAnnotationOptionValue(obj, synccommon.AnnotationSyncOptions, synccommon.SyncOptionDelete)
	if deleteOption == nil && app.Spec.SyncPolicy != nil {
		deleteOption = app.Spec.SyncPolicy.SyncOptions.GetOptionValue(synccommon.SyncOptionDelete)
	}
	if deleteOption != nil && *deleteOption == synccommon.SyncValueConfirm {
		return true
	}

	pruneOption := resourceutil.GetAnnotationOptionValue(obj, synccommon.AnnotationSyncOptions, synccommon.SyncOptionPrune)
	if pruneOption == nil && app.Spec.SyncPolicy != nil {
		pruneOption = app.Spec.SyncPolicy.SyncOptions.GetOptionValue(synccommon.SyncOptionPrune)
	}
	if pruneOption != nil && *pruneOption == synccommon.SyncValueConfirm {
		return true
	}

	return false
}

func (m *appStateManager) persistRevisionHistory(
	app *v1alpha1.Application,
	revision string,
	source v1alpha1.ApplicationSource,
	revisions []string,
	sources []v1alpha1.ApplicationSource,
	hasMultipleSources bool,
	state *v1alpha1.OperationState,
) error {
	startedAt := state.StartedAt
	initiatedBy := state.Operation.InitiatedBy
	var nextID int64
	if len(app.Status.History) > 0 {
		nextID = app.Status.History.LastRevisionHistory().ID + 1
	}

	if hasMultipleSources {
		app.Status.History = append(app.Status.History, v1alpha1.RevisionHistory{
			DeployedAt:      metav1.NewTime(time.Now().UTC()),
			DeployStartedAt: &startedAt,
			ID:              nextID,
			Sources:         sources,
			Revisions:       revisions,
			InitiatedBy:     initiatedBy,
		})
	} else {
		app.Status.History = append(app.Status.History, v1alpha1.RevisionHistory{
			Revision:        revision,
			DeployedAt:      metav1.NewTime(time.Now().UTC()),
			DeployStartedAt: &startedAt,
			ID:              nextID,
			Source:          source,
			InitiatedBy:     initiatedBy,
		})
	}

	app.Status.History = app.Status.History.Trunc(app.Spec.GetRevisionHistoryLimit())

	statusPatch := map[string]any{
		"history": app.Status.History,
	}
	if state.Operation.Sync.IsRollback() {
		app.Status.RolledBackRevision = state.Operation.Sync.RolledBackFromRevision
		app.Status.RolledBackRevisions = state.Operation.Sync.RolledBackFromRevisions
		code, err := autoSyncResumeCode(app)
		if err != nil {
			return err
		}
		app.Status.AutoSyncResumeCode = code
	} else {
		app.Status.RolledBackRevision = ""
		app.Status.RolledBackRevisions = nil
		app.Status.AutoSyncResumeCode = ""
	}
	statusPatch["rolledBackRevision"] = nilIfEmpty(app.Status.RolledBackRevision)
	statusPatch["rolledBackRevisions"] = nilIfEmpty(app.Status.RolledBackRevisions)
	statusPatch["autoSyncResumeCode"] = nilIfEmpty(app.Status.AutoSyncResumeCode)

	patch, err := json.Marshal(map[string]any{"status": statusPatch})
	if err != nil {
		return fmt.Errorf("error marshaling revision history patch: %w", err)
	}
	_, err = m.appclientset.ArgoprojV1alpha1().Applications(app.Namespace).Patch(context.Background(), app.Name, types.MergePatchType, patch, metav1.PatchOptions{})
	return err
}

func autoSyncResumeCode(app *v1alpha1.Application) (string, error) {
	if !app.Spec.AutoSyncResumesWithTrailer() {
		return "", nil
	}
	if app.Status.AutoSyncResumeCode != "" {
		return app.Status.AutoSyncResumeCode, nil
	}
	code, err := rand.StringFromCharset(v1alpha1.AutoSyncResumeCodeLength, autoSyncResumeCodeCharset)
	if err != nil {
		return "", fmt.Errorf("error generating the auto-sync resume code: %w", err)
	}
	return code, nil
}

func nilIfEmpty[T string | []string](v T) any {
	if len(v) == 0 {
		return nil
	}
	return v
}

// NewAppStateManager 构造 AppStateManager 实现，把 controller 启动时装配好的依赖与运行参数注入 appStateManager。
// 返回接口类型；其中 repoErrorCache 零值可用（sync.Map），无需在此显式初始化。
// NewAppStateManager creates new instance of AppStateManager
func NewAppStateManager(
	db db.ArgoDB,
	appclientset appclientset.Interface,
	repoClientset apiclient.Clientset,
	namespace string,
	kubectl kubeutil.Kubectl,
	onKubectlRun kubeutil.OnKubectlRunFunc,
	settingsMgr *settings.SettingsManager,
	liveStateCache statecache.LiveStateCache,
	metricsServer *metrics.MetricsServer,
	cache *appstatecache.Cache,
	statusRefreshTimeout time.Duration,
	resourceTracking argo.ResourceTracking,
	persistResourceHealth bool,
	repoErrorGracePeriod time.Duration,
	serverSideDiff bool,
	ignoreNormalizerOpts normalizers.IgnoreNormalizerOpts,
) AppStateManager {
	return &appStateManager{
		liveStateCache:        liveStateCache,
		cache:                 cache,
		db:                    db,
		appclientset:          appclientset,
		kubectl:               kubectl,
		onKubectlRun:          onKubectlRun,
		repoClientset:         repoClientset,
		namespace:             namespace,
		settingsMgr:           settingsMgr,
		metricsServer:         metricsServer,
		statusRefreshTimeout:  statusRefreshTimeout,
		resourceTracking:      resourceTracking,
		persistResourceHealth: persistResourceHealth,
		repoErrorGracePeriod:  repoErrorGracePeriod,
		serverSideDiff:        serverSideDiff,
		ignoreNormalizerOpts:  ignoreNormalizerOpts,
	}
}

// isSelfReferencedObj（方法版）判定 live 对象是否确实由本 Application 管理，用于阻止「追踪标签/注解被误复制到
// 其他对象」导致的误 prune 或误统计：
//   - live 为 nil 直接返回 true；trackingMethod 为 label（信息不足）时也返回 true（无法判定即保守认为受管）；
//   - 有 target(config) 时，优先用「期望态」构造 AppInstanceValue 再与 live 比对——这样 API Group 升级时
//     （如 extensions/Ingress -> networking.k8s.io/Ingress）仍能以新 Group 匹配；
//   - 无 target 时，反向解析 live 上的追踪标识（GetAppInstance）再自比对；解析失败也保守返回 true。
//
// [学习思考] 该函数在「追踪方法为 label」或「无法解析 live 追踪信息」时选择保守返回 true（视作受管对象）。
// 这种「保守放行」在误 prune 与漏 prune（孤儿残留）之间偏向哪一侧？若有人把某应用的追踪注解误贴到别的资源上，
// 两个分支（有/无 config）分别如何判定？namespace 为空的特例在 isSelfReferencedObj(obj, aiv) 中为何被放行？
// 提示：list 中的 RequiresPruning = targetObj == nil && liveObj != nil && isSelfReferencedObj；集群级对象无 namespace。
// isSelfReferencedObj returns whether the given obj is managed by the application
// according to the values of the tracking id (aka app instance value) annotation.
// It returns true when all of the properties of the tracking id (app name, namespace,
// group and kind) match the properties of the live object, or if the tracking method
// used does not provide the required properties for matching.
// Reference: https://github.com/argoproj/argo-cd/issues/8683
func (m *appStateManager) isSelfReferencedObj(live, config *unstructured.Unstructured, appName string, trackingMethod v1alpha1.TrackingMethod, installationID string) bool {
	if live == nil {
		return true
	}

	// If tracking method doesn't contain required metadata for this check,
	// we are not able to determine and just assume the object to be managed.
	if trackingMethod == v1alpha1.TrackingMethodLabel {
		return true
	}

	// config != nil is the best-case scenario for constructing an accurate
	// Tracking ID. `config` is the "desired state" (from git/helm/etc.).
	// Using the desired state is important when there is an ApiGroup upgrade.
	// When upgrading, the comparison must be made with the new tracking ID.
	// Example:
	//     live resource annotation will be:
	//        ingress-app:extensions/Ingress:default/some-ingress
	//     when it should be:
	//        ingress-app:networking.k8s.io/Ingress:default/some-ingress
	// More details in: https://github.com/argoproj/argo-cd/pull/11012
	var aiv argo.AppInstanceValue
	if config != nil {
		aiv = argo.UnstructuredToAppInstanceValue(config, appName, "")
		return isSelfReferencedObj(live, aiv)
	}

	// If config is nil then compare the live resource with the value
	// of the annotation. In this case, in order to validate if obj is
	// managed by this application, the values from the annotation have
	// to match the properties from the live object. Cluster scoped objects
	// carry the app's destination namespace in the tracking annotation,
	// but are unique in GVK + name combination.
	appInstance := m.resourceTracking.GetAppInstance(live, trackingMethod, installationID)
	if appInstance != nil {
		return isSelfReferencedObj(live, *appInstance)
	}
	return true
}

// isSelfReferencedObj returns true if the given Tracking ID (`aiv`) matches
// the given object. It returns false when the ID doesn't match. This sometimes
// happens when a tracking label or annotation gets accidentally copied to a
// different resource.
func isSelfReferencedObj(obj *unstructured.Unstructured, aiv argo.AppInstanceValue) bool {
	return (obj.GetNamespace() == aiv.Namespace || obj.GetNamespace() == "") &&
		obj.GetName() == aiv.Name &&
		obj.GetObjectKind().GroupVersionKind().Group == aiv.Group &&
		obj.GetObjectKind().GroupVersionKind().Kind == aiv.Kind
}
