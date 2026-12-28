package cache

// 【文件导读】
// 1）架构定位：本文件属于 Argo CD 3.8.0 学习阶段 3A（RepoServer 清单与 Revision 缓存层），服务主链路 A：
// 在 reposerver 与底层通用缓存（util/cache 封装的 Redis 或进程内存）之间提供按业务语义划分的键规则、
// TTL 策略与完整性校验，覆盖 manifest 生成结果、app details、revision 元数据、Helm/OCI 索引、git refs、
// 仓库文件/目录列表以及 trailer 提交查询等缓存。
// 2）核心结构/入口速览：
//   - Cache：缓存门面，持有底层 cache 与三类过期/锁超时配置；
//   - CachedManifestResponse：带内容哈希与连续失败计数的清单缓存条目；
//   - manifestKey / NewManifestKey / manifestKey.String：清单缓存键的全部维度与拼接规则；
//   - GetManifests / SetManifests / DeleteManifests / SetNewRevisionManifests：清单缓存读写、失效与复用；
//   - GetAppDetails/SetAppDetails、GetRevisionMetadata/SetRevisionMetadata、GetRevisionChartDetails、
//     GetOCIMetadata、GetHelmIndex/SetHelmIndex、GetOCITags/SetOCITags、GetGitFiles/GetGitDirectories 等；
//   - GetOrLockGitReferences / TryLockGitRefCache / UnlockGitReferences：git refs 的分布式单飞锁；
//   - ResolvedRevisions、appSourceKey、clusterRuntimeInfoKey 等辅助键构造。
// 3）上下游关系：上游为 reposerver/repository 的清单生成与 app details 服务、util/webhook 的缓存刷新等；
// 下游委托 cacheutil.Cache.GetItem/SetItem/RenameItem 完成序列化存取。键前缀（mfst|、appdetails|、
// revisionmetadata|、helm-index|、oci-tags|、git-refs| 等）是跨版本兼容与命中隔离的关键契约。
// 4）阅读建议：从 Cache 结构体开始，再看 CachedManifestResponse 与 manifestKey.String，
// 最后顺着 GetManifests/SetManifests 理解校验与失效，并对照 appDetailsCacheKey、git refs 锁机制。

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/utils/text"
	"github.com/go-git/go-git/v5/plumbing"
	log "github.com/sirupsen/logrus"
	"github.com/spf13/cobra"

	appv1 "github.com/argoproj/argo-cd/v3/pkg/apis/application/v1alpha1"
	"github.com/argoproj/argo-cd/v3/reposerver/apiclient"
	cacheutil "github.com/argoproj/argo-cd/v3/util/cache"
	"github.com/argoproj/argo-cd/v3/util/env"
	"github.com/argoproj/argo-cd/v3/util/git"
	"github.com/argoproj/argo-cd/v3/util/hash"
)

var (
	ErrCacheMiss      = cacheutil.ErrCacheMiss
	ErrCacheKeyLocked = cacheutil.ErrCacheKeyLocked
)

// Cache 是 RepoServer 缓存层的统一门面：内嵌 cacheutil.Cache 作为存储后端（Redis 或内存），
// 并持有三类时间配置：repoCacheExpiration（清单/元数据/文件列表等长缓存，默认 24h）、
// revisionCacheExpiration（git refs、Helm 索引、OCI tags 等短缓存，默认 3m）、
// revisionCacheLockTimeout（防重复请求的锁 TTL，默认 10s，为 0 表示关闭锁机制）。
// 本身不持锁；并发安全与跨实例互斥依赖底层缓存实现及键设计，跨键一致性由键中的 revision/SHA 保证。
type Cache struct {
	cache                    *cacheutil.Cache
	repoCacheExpiration      time.Duration
	revisionCacheExpiration  time.Duration
	revisionCacheLockTimeout time.Duration
}

// GetRepoCacheExpiration returns the repository cache expiration duration.
func (c *Cache) GetRepoCacheExpiration() time.Duration {
	return c.repoCacheExpiration
}

// ClusterRuntimeInfo holds cluster runtime information
type ClusterRuntimeInfo interface {
	// GetApiVersions returns supported api versions
	GetApiVersions() []string
	// GetKubeVersion returns cluster API version
	GetKubeVersion() string
}

// CachedManifestResponse 是 manifest 生成结果的缓存包装：即使生成失败也会缓存错误上下文，
// 用 MostRecentError / FirstFailureTimestamp / NumberOfConsecutiveFailures 支撑失败退避与观测。
// 不变量：CacheEntryHash 为除自身外全部字段 JSON 的 FNV-64a（base64 URL 编码），用于探测存储层数据损坏或结构变更；
// 新增字段必须同步更新 shallowCopy()，否则写入与校验哈希会丢失该字段。该哈希仅做损坏检测，不提供防篡改安全性。
// CachedManifestResponse represents a cached result of a previous manifest generation operation, including the caching
// of a manifest generation error, plus additional information on previous failures
type CachedManifestResponse struct {
	// NOTE: When adding fields to this struct, you MUST also update shallowCopy()

	CacheEntryHash                  string                      `json:"cacheEntryHash"`
	ManifestResponse                *apiclient.ManifestResponse `json:"manifestResponse"`
	MostRecentError                 string                      `json:"mostRecentError"`
	FirstFailureTimestamp           int64                       `json:"firstFailureTimestamp"`
	NumberOfConsecutiveFailures     int                         `json:"numberOfConsecutiveFailures"`
	NumberOfCachedResponsesReturned int                         `json:"numberOfCachedResponsesReturned"`
}

func NewCache(cache *cacheutil.Cache, repoCacheExpiration time.Duration, revisionCacheExpiration time.Duration, revisionCacheLockTimeout time.Duration) *Cache {
	return &Cache{cache, repoCacheExpiration, revisionCacheExpiration, revisionCacheLockTimeout}
}

func AddCacheFlagsToCmd(cmd *cobra.Command, opts ...cacheutil.Options) func() (*Cache, error) {
	var repoCacheExpiration time.Duration
	var revisionCacheExpiration time.Duration
	var revisionCacheLockTimeout time.Duration

	cmd.Flags().DurationVar(&repoCacheExpiration, "repo-cache-expiration", env.ParseDurationFromEnv("ARGOCD_REPO_CACHE_EXPIRATION", 24*time.Hour, 0, math.MaxInt64), "Cache expiration for repo state, incl. app lists, app details, manifest generation, revision meta-data")
	cmd.Flags().DurationVar(&revisionCacheExpiration, "revision-cache-expiration", env.ParseDurationFromEnv("ARGOCD_RECONCILIATION_TIMEOUT", 3*time.Minute, 0, math.MaxInt64), "Cache expiration for cached revision")
	cmd.Flags().DurationVar(&revisionCacheLockTimeout, "revision-cache-lock-timeout", env.ParseDurationFromEnv("ARGOCD_REVISION_CACHE_LOCK_TIMEOUT", 10*time.Second, 0, math.MaxInt64), "Cache TTL for locks to prevent duplicate requests on revisions, set to 0 to disable")

	repoFactory := cacheutil.AddCacheFlagsToCmd(cmd, opts...)

	return func() (*Cache, error) {
		cache, err := repoFactory()
		if err != nil {
			return nil, fmt.Errorf("error adding cache flags to cmd: %w", err)
		}
		return NewCache(cache, repoCacheExpiration, revisionCacheExpiration, revisionCacheLockTimeout), nil
	}
}

type refTargetForCacheKey struct {
	RepoURL        string `json:"repoURL"`
	Project        string `json:"project"`
	TargetRevision string `json:"targetRevision"`
	Chart          string `json:"chart"`
	// omitempty keeps keys of non-sparse ref sources unchanged.
	SparsePathsHash string `json:"sparsePathsHash,omitempty"`
}

func refTargetForCacheKeyFromRefTarget(refTarget *appv1.RefTarget) refTargetForCacheKey {
	return refTargetForCacheKey{
		RepoURL:         refTarget.Repo.Repo,
		Project:         refTarget.Repo.Project,
		TargetRevision:  refTarget.TargetRevision,
		Chart:           refTarget.Chart,
		SparsePathsHash: git.ComputePathHash(refTarget.Repo.SparsePaths),
	}
}

type refTargetRevisionMappingForCacheKey map[string]refTargetForCacheKey

// getRefTargetRevisionMappingForCacheKey 把被引用源的 TargetRevision 替换为已解析 SHA 后序列化进缓存键。
// 必须先在副本上改写而不能原地修改：映射中的指针与调用方请求共享，原地改写会让后续引用源解析
//（例如不传已解析 revision 的 GetAppDetails）读到空值或已解析值，而非用户配置的 revision。
// [学习思考] 为什么缓存键要写入解析后的 SHA 而不是用户配置的分支名/标签？若原地改写指针，会在同一请求链路上引发什么隐蔽 bug？
// 提示：分支推进后的缓存失效正确性，以及共享指针导致的别名污染与重复解析不一致。
func getRefTargetRevisionMappingForCacheKey(refTargetRevisionMapping appv1.RefTargetRevisionMapping, refSourceCommitSHAs ResolvedRevisions) refTargetRevisionMappingForCacheKey {
	res := make(refTargetRevisionMappingForCacheKey)

	for k, v := range refTargetRevisionMapping {
		// Use the resolved revision from refSourceCommitSHAs so that the resolved revision is always stored in the
		// cache key. NormalizeRepoURL (OCI-aware) must match how refSourceCommitSHAs is keyed when populated.
		//
		// Work on a copy: the mapping holds pointers shared with the caller's request, and overwriting
		// TargetRevision in place would make later ref resolution (e.g. GetAppDetails, which passes no resolved
		// revisions) operate on a blank or already-resolved revision instead of the one the user configured.
		target := *v
		target.TargetRevision = refSourceCommitSHAs[v.Repo.NormalizeRepoURL()]
		res[k] = refTargetForCacheKeyFromRefTarget(&target)
	}
	return res
}

func appSourceKey(appSrc *appv1.ApplicationSource, srcRefs appv1.RefTargetRevisionMapping, refSourceCommitSHAs ResolvedRevisions) uint32 {
	return hash.FNVa(appSourceKeyJSON(appSrc, srcRefs, refSourceCommitSHAs))
}

// ResolvedRevisions is a map of "normalized repository URL" -> "resolved revision" (a Git commit SHA, or an OCI
// digest for OCI referenced sources; see Repository.NormalizeRepoURL). When one source references another source,
// the referenced source revision may change, for example, when someone pushes a commit to the referenced branch. This
// map lets us keep track of the current revision for each referenced source.
type ResolvedRevisions map[string]string

type appSourceKeyStruct struct {
	AppSrc            *appv1.ApplicationSource            `json:"appSrc"`
	SrcRefs           refTargetRevisionMappingForCacheKey `json:"srcRefs"`
	ResolvedRevisions ResolvedRevisions                   `json:"resolvedRevisions,omitempty"`
}

// appSourceKeyJSON 生成决定 ApplicationSource 缓存隔离的序列化指纹：先深拷贝再处理，
// 非 Helm 源会清空 RepoURL 与 TargetRevision（已由 commitSHA 取代，避免同内容不同分支产生重复条目），
// 同时并入 ref sources 的解析 SHA 与 ResolvedRevisions，使被引用源更新后主源键随之变化。
func appSourceKeyJSON(appSrc *appv1.ApplicationSource, srcRefs appv1.RefTargetRevisionMapping, refSourceCommitSHAs ResolvedRevisions) string {
	appSrc = appSrc.DeepCopy()
	if !appSrc.IsHelm() {
		appSrc.RepoURL = ""        // superseded by commitSHA
		appSrc.TargetRevision = "" // superseded by commitSHA
	}
	appSrcStr, _ := json.Marshal(appSourceKeyStruct{
		AppSrc:            appSrc,
		SrcRefs:           getRefTargetRevisionMappingForCacheKey(srcRefs, refSourceCommitSHAs),
		ResolvedRevisions: refSourceCommitSHAs,
	})
	return string(appSrcStr)
}

func clusterRuntimeInfoKey(info ClusterRuntimeInfo) uint32 {
	if info == nil {
		return 0
	}
	key := clusterRuntimeInfoKeyUnhashed(info)
	return hash.FNVa(key)
}

// clusterRuntimeInfoKeyUnhashed gets the cluster runtime info for a cache key, but does not hash the info. Does not
// check if info is nil, the caller must do that.
func clusterRuntimeInfoKeyUnhashed(info ClusterRuntimeInfo) string {
	apiVersions := info.GetApiVersions()
	slices.Sort(apiVersions)
	return info.GetKubeVersion() + "|" + strings.Join(apiVersions, ",")
}

func listApps(repoURL, revision, pathsSHA string) string {
	// Preserve the legacy key shape when no sparse paths are configured so that
	// existing cache entries (and mixed-version deployments) keep hitting.
	if pathsSHA == "" {
		return fmt.Sprintf("ldir|%s|%s", repoURL, revision)
	}
	return fmt.Sprintf("ldir|%s|%s|%s", repoURL, revision, pathsSHA)
}

func (c *Cache) ListApps(repoURL, revision, pathsSHA string) (map[string]string, error) {
	res := make(map[string]string)
	err := c.cache.GetItem(listApps(repoURL, revision, pathsSHA), &res)
	return res, err
}

func (c *Cache) SetApps(repoURL, revision, pathsSHA string, apps map[string]string) error {
	return c.cache.SetItem(
		listApps(repoURL, revision, pathsSHA),
		apps,
		&cacheutil.CacheActionOpts{
			Expiration: c.repoCacheExpiration,
			Delete:     apps == nil,
		})
}

func helmIndexRefsKey(repo string) string {
	return "helm-index|" + repo
}

func ociTagsKey(repo string) string {
	return "oci-tags|" + repo
}

// SetHelmIndex stores helm repository index.yaml content to cache
func (c *Cache) SetHelmIndex(repo string, indexData []byte) error {
	if indexData == nil {
		// Logged as warning upstream
		return errors.New("helm index data is nil, skipping cache")
	}
	return c.cache.SetItem(
		helmIndexRefsKey(repo),
		indexData,
		&cacheutil.CacheActionOpts{Expiration: c.revisionCacheExpiration})
}

// GetHelmIndex retrieves helm repository index.yaml content from cache
func (c *Cache) GetHelmIndex(repo string, indexData *[]byte) error {
	return c.cache.GetItem(helmIndexRefsKey(repo), indexData)
}

// SetOCITags stores oci image tags to cache
func (c *Cache) SetOCITags(repo string, indexData []byte) error {
	if indexData == nil {
		// Logged as warning upstream
		return errors.New("oci index data is nil, skipping cache")
	}
	return c.cache.SetItem(
		ociTagsKey(repo),
		indexData,
		&cacheutil.CacheActionOpts{Expiration: c.revisionCacheExpiration})
}

// GetOCITags retrieves oci image tags from cache
func (c *Cache) GetOCITags(repo string, indexData *[]byte) error {
	return c.cache.GetItem(ociTagsKey(repo), indexData)
}

func gitRefsKey(repo string) string {
	return "git-refs|" + repo
}

// SetGitReferences saves resolved Git repository references to cache
func (c *Cache) SetGitReferences(repo string, references []*plumbing.Reference) error {
	var input [][2]string
	for i := range references {
		input = append(input, references[i].Strings())
	}
	return c.cache.SetItem(gitRefsKey(repo), input, &cacheutil.CacheActionOpts{Expiration: c.revisionCacheExpiration})
}

// Converts raw cache items to plumbing.Reference objects
func GitRefCacheItemToReferences(cacheItem [][2]string) *[]*plumbing.Reference {
	var res []*plumbing.Reference
	for i := range cacheItem {
		// Skip empty data
		if cacheItem[i][0] != "" || cacheItem[i][1] != "" {
			res = append(res, plumbing.NewReferenceFromStrings(cacheItem[i][0], cacheItem[i][1]))
		}
	}
	return &res
}

// TryLockGitRefCache attempts to lock the key for the Git repository references if the key doesn't exist, returns the value of
// GetGitReferences after calling the SET
func (c *Cache) TryLockGitRefCache(repo string, lockId string, references *[]*plumbing.Reference) (string, error) {
	// This try set with DisableOverwrite is important for making sure that only one process is able to claim ownership
	// A normal get + set, or just set would cause ownership to go to whoever the last writer was, and during race conditions
	// leads to duplicate requests
	err := c.cache.SetItem(gitRefsKey(repo), [][2]string{{cacheutil.CacheLockedValue, lockId}}, &cacheutil.CacheActionOpts{
		Expiration:       c.revisionCacheLockTimeout,
		DisableOverwrite: true,
	})
	if err != nil {
		// Log but ignore this error since we'll want to retry, failing to obtain the lock should not throw an error
		log.Errorf("Error attempting to acquire git references cache lock: %v", err)
	}
	return c.GetGitReferences(repo, references)
}

// Retrieves the cache item for git repo references. Returns foundLockId, error
func (c *Cache) GetGitReferences(repo string, references *[]*plumbing.Reference) (string, error) {
	var input [][2]string
	err := c.cache.GetItem(gitRefsKey(repo), &input)
	valueExists := len(input) > 0 && len(input[0]) > 0
	switch {
	// Unexpected Error
	case err != nil && !errors.Is(err, ErrCacheMiss):
		log.Errorf("Error attempting to retrieve git references from cache: %v", err)
		return "", err
	// Value is set
	case valueExists && input[0][0] != cacheutil.CacheLockedValue:
		*references = *GitRefCacheItemToReferences(input)
		return "", nil
	// Key is locked
	case valueExists:
		return input[0][1], nil
	// No key or empty key
	default:
		return "", nil
	}
}

// GetOrLockGitReferences retrieves the git references if they exist, otherwise creates a lock and returns so the caller can populate the cache
// Returns isLockOwner, localLockId, error
// GetOrLockGitReferences 实现 git refs 的分布式"单飞"：先读取已有值或锁状态，未命中则尝试用 SetItem+DisableOverwrite
// 抢占带 TTL 的锁，抢到锁或发现已有引用数据的进程立即返回；其余进程在 revisionCacheLockTimeout 内每秒轮询，
// 超时后返回自身 lockId 当作 owner 继续执行（revisionCacheLockTimeout 为 0 时跳过等待直接视为 owner，即关闭锁）。
// 返回值 foundLockId 由调用方与自身 lockId 比较以判断是否负责回源填充缓存。
// [学习思考] 为什么抢占锁依赖单次 SET NX（DisableOverwrite）而不是 Get 再 Set？超时后返回自身 lockId 是否可能出现双 owner 并发写入？
// UnlockGitReferences 中校验 lockId 在竞态里起什么保护作用？提示：最后写入者问题、锁 TTL 过期与重复请求的吞吐取舍。
func (c *Cache) GetOrLockGitReferences(repo string, lockId string, references *[]*plumbing.Reference) (string, error) {
	// Value matches the ttl on the lock in TryLockGitRefCache
	waitUntil := time.Now().Add(c.revisionCacheLockTimeout)
	// Wait only the maximum amount of time configured for the lock
	// if the configured time is zero then the for loop will never run and instead act as the owner immediately
	for time.Now().Before(waitUntil) {
		// Get current cache state
		if foundLockId, err := c.GetGitReferences(repo, references); foundLockId == lockId || err != nil || (references != nil && len(*references) > 0) {
			return foundLockId, err
		}
		if foundLockId, err := c.TryLockGitRefCache(repo, lockId, references); foundLockId == lockId || err != nil || (references != nil && len(*references) > 0) {
			return foundLockId, err
		}
		time.Sleep(1 * time.Second)
	}
	// If configured time is 0 then this is expected
	if c.revisionCacheLockTimeout > 0 {
		log.Debug("Repository cache was unable to acquire lock or valid data within timeout")
	}
	// Timeout waiting for lock
	return lockId, nil
}

// UnlockGitReferences unlocks the key for the Git repository references if needed
func (c *Cache) UnlockGitReferences(repo string, lockId string) error {
	var input [][2]string
	var err error
	if err = c.cache.GetItem(gitRefsKey(repo), &input); err == nil &&
		input != nil &&
		len(input) > 0 &&
		len(input[0]) > 1 &&
		input[0][0] == cacheutil.CacheLockedValue &&
		input[0][1] == lockId {
		// We have the lock, so remove it
		return c.cache.SetItem(gitRefsKey(repo), input, &cacheutil.CacheActionOpts{Delete: true})
	}
	return err
}

// manifestKey 汇总构造清单缓存键的全部维度：应用标识（trackingKey/appName）、目标 revision、namespace、
// ApplicationSource 与 ref sources 解析结果、集群运行时信息（Kube 版本 + 排序后的 API 版本集合）、
// InstallationID、SourceIntegrity 以及仓库稀疏路径 SparsePaths。任一维度变化都会产生不同键，
// 实现同一 revision 下多应用、多集群、多 source、多稀疏视图之间的缓存隔离。
// 注意：NewManifestKey 不包含 SparsePaths 参数，调用方在需要时需显式赋值。
// manifestKey carries all fields required to build a manifests cache key.
type manifestKey struct {
	Revision       string
	AppSource      *appv1.ApplicationSource
	RefSources     appv1.RefTargetRevisionMapping
	ClusterInfo    ClusterRuntimeInfo
	Namespace      string
	TrackingMethod string
	AppLabelKey    string
	AppName        string
	// RefSourceCommitSHAs is a list of resolved revisions for each ref source. This allows us to invalidate the cache
	// when someone pushes a commit to a source which is referenced from the main source (the one referred to by `revision`).
	RefSourceCommitSHAs ResolvedRevisions
	InstallationID      string
	SourceIntegrity     *appv1.SourceIntegrity
	// SparsePaths is the Repository.SparsePaths slice. Its hash is included in
	// the key suffix so a change to a repo's sparse cone invalidates manifests
	// cached at the same revision (since they were rendered against a different
	// working-tree subset). Empty for non-sparse repos preserves the legacy key
	// shape (no suffix) so post-upgrade caches remain readable.
	SparsePaths []string
}

func NewManifestKey(
	revision string,
	appSource *appv1.ApplicationSource,
	refSources map[string]*appv1.RefTarget,
	namespace string,
	trackingMethod string,
	appLabelKey string,
	appName string,
	installationID string,
	sourceIntegrity *appv1.SourceIntegrity,
	clusterInfo ClusterRuntimeInfo,
	refSourceCommitSHAs ResolvedRevisions,
) manifestKey {
	return manifestKey{
		Revision:            revision,
		AppSource:           appSource,
		RefSources:          refSources,
		ClusterInfo:         clusterInfo,
		Namespace:           namespace,
		TrackingMethod:      trackingMethod,
		AppLabelKey:         appLabelKey,
		AppName:             appName,
		RefSourceCommitSHAs: refSourceCommitSHAs,
		InstallationID:      installationID,
		SourceIntegrity:     sourceIntegrity,
	}
}

// String 拼接最终缓存键：
// mfst|<trackingKey>|<appName>|<revision>|<namespace>|<appSourceKey+clusterRuntimeInfoKey>|<sourceIntegrity> [|<installationID>] [|sparse:<hash>]。
// 可选段仅在非空时追加，以保持升级前及混合版本部署中旧键形状仍可命中（滚动升级期间的缓存兼容）。
// [学习思考] 为什么 InstallationID 与 sparse 路径用可选后缀而不是固定位置字段？若未来新增"渲染参数"维度，
// 怎样设计键演进才能既避免误命中旧条目、又不造成全量缓存失效？提示：键前缀/后缀兼容、旧条目自然 TTL 淘汰与重命名复用。
func (d manifestKey) String() string {
	trackingKey := trackingKey(d.AppLabelKey, d.TrackingMethod)
	key := fmt.Sprintf("mfst|%s|%s|%s|%s|%d|%s", trackingKey, d.AppName, d.Revision, d.Namespace, appSourceKey(d.AppSource, d.RefSources, d.RefSourceCommitSHAs)+clusterRuntimeInfoKey(d.ClusterInfo), d.SourceIntegrity.CacheKey())
	if d.InstallationID != "" {
		key = fmt.Sprintf("%s|%s", key, d.InstallationID)
	}
	if pathsSHA := git.ComputePathHash(d.SparsePaths); pathsSHA != "" {
		key = fmt.Sprintf("%s|sparse:%s", key, pathsSHA)
	}
	return key
}

func trackingKey(appLabelKey string, trackingMethod string) string {
	trackingKey := appLabelKey
	if text.FirstNonEmpty(trackingMethod, string(appv1.TrackingMethodLabel)) != string(appv1.TrackingMethodLabel) {
		trackingKey = trackingMethod + ":" + trackingKey
	}
	return trackingKey
}

func (c *Cache) SetNewRevisionManifests(oldKey, newKey manifestKey) error {
	return c.cache.RenameItem(oldKey.String(), newKey.String(), c.repoCacheExpiration)
}

// GetManifests 读取清单缓存并做完整性校验：重新计算条目哈希，若与 CacheEntryHash 不符，或 ManifestResponse 与
// MostRecentError 同时为空（条目为空/结构过期），则删除该键并返回 ErrCacheMiss，让调用方回源重新生成。
// 命中时清空 CacheEntryHash（不回传内部校验值），并把 ManifestResponse.Revision 改写为本次查询 revision
//（条目可能通过 SetNewRevisionManifests 从旧 revision 重命名复用）。
// [学习思考] 这里用非密码学哈希 FNV-64a 且校验失败即删键：如果缓存后端可被不可信方写入，它能构成安全边界吗？
// 请区分"数据损坏检测"与"防篡改/防投毒"，并思考 RenameItem 复用条目前提下 revision 改写的风险。
// 提示：信任边界在缓存后端内部，哈希只防意外损坏；安全依赖 Redis 鉴权与网络隔离。
func (c *Cache) GetManifests(manifestKey manifestKey, res *CachedManifestResponse) error {
	logCtx := log.WithField("cacheKey", manifestKey.String())
	err := c.cache.GetItem(manifestKey.String(), res)
	if err != nil {
		return err
	}

	hash, err := res.generateCacheEntryHash()
	if err != nil {
		return fmt.Errorf("unable to generate hash value: %w", err)
	}

	// If cached result does not have manifests or the expected hash of the cache entry does not match the actual hash value...
	if hash != res.CacheEntryHash || res.ManifestResponse == nil && res.MostRecentError == "" {
		logCtx.Warnf("Manifest hash did not match expected value or cached manifests response is empty, treating as a cache miss: %s", manifestKey.AppName)
		logCtx.Debug("deleting manifests cache: manifest hash did not match or cached response is empty")

		err = c.DeleteManifests(manifestKey)
		if err != nil {
			return fmt.Errorf("unable to delete manifest after hash mismatch: %w", err)
		}

		// Treat hash mismatches as cache misses, so that the underlying resource is reacquired
		return ErrCacheMiss
	}

	// The expected hash matches the actual hash, so remove the hash from the returned value
	res.CacheEntryHash = ""

	if res.ManifestResponse != nil {
		// cached manifest response might be reused across different revisions, so we need to assume that the revision is the one we are looking for
		res.ManifestResponse.Revision = manifestKey.Revision
	}

	return nil
}

// SetManifests 写入清单缓存：先对入参做浅拷贝再填充 CacheEntryHash，避免污染调用方对象；
// res 为 nil 时语义变为删除该键（显式失效）。过期时间使用 repoCacheExpiration。
func (c *Cache) SetManifests(manifestKey manifestKey, res *CachedManifestResponse) error {
	// Generate and apply the cache entry hash, before writing
	if res != nil {
		res = res.shallowCopy()
		hash, err := res.generateCacheEntryHash()
		if err != nil {
			return fmt.Errorf("unable to generate hash value: %w", err)
		}
		res.CacheEntryHash = hash
	}

	return c.cache.SetItem(
		manifestKey.String(),
		res,
		&cacheutil.CacheActionOpts{
			Expiration: c.repoCacheExpiration,
			Delete:     res == nil,
		})
}

func (c *Cache) DeleteManifests(manifestKey manifestKey) error {
	return c.cache.SetItem(
		manifestKey.String(),
		"",
		&cacheutil.CacheActionOpts{Delete: true})
}

// appDetailsCacheKey 构造 app details 缓存键：revision + appSourceKey + trackingMethod[ + sparse 后缀]，
// trackingMethod 为空时归一到 TrackingMethodLabel。该键不包含集群信息与应用标识，
// 因为 app details 只取决于仓库内容与 source/引用源解析方式，不随目标集群或应用名变化。
// [学习思考] 对比 manifestKey 与 appDetailsCacheKey 的维度差异（后者缺 cluster/namespace/appName/sourceIntegrity），
// 这些维度分别对应哪些渲染依赖与隔离需求？若 app details 也依赖集群 API 版本会发生什么？提示：Helm 能力探测与 CRD/API 版本相关渲染。
func appDetailsCacheKey(revision string, appSrc *appv1.ApplicationSource, srcRefs appv1.RefTargetRevisionMapping, trackingMethod appv1.TrackingMethod, refSourceCommitSHAs ResolvedRevisions, sparsePaths []string) string {
	if trackingMethod == "" {
		trackingMethod = appv1.TrackingMethodLabel
	}
	key := fmt.Sprintf("appdetails|%s|%d|%s", revision, appSourceKey(appSrc, srcRefs, refSourceCommitSHAs), trackingMethod)
	if pathsSHA := git.ComputePathHash(sparsePaths); pathsSHA != "" {
		key = fmt.Sprintf("%s|sparse:%s", key, pathsSHA)
	}
	return key
}

func (c *Cache) GetAppDetails(revision string, appSrc *appv1.ApplicationSource, srcRefs appv1.RefTargetRevisionMapping, res *apiclient.RepoAppDetailsResponse, trackingMethod appv1.TrackingMethod, refSourceCommitSHAs ResolvedRevisions, sparsePaths []string) error {
	return c.cache.GetItem(appDetailsCacheKey(revision, appSrc, srcRefs, trackingMethod, refSourceCommitSHAs, sparsePaths), res)
}

func (c *Cache) SetAppDetails(revision string, appSrc *appv1.ApplicationSource, srcRefs appv1.RefTargetRevisionMapping, res *apiclient.RepoAppDetailsResponse, trackingMethod appv1.TrackingMethod, refSourceCommitSHAs ResolvedRevisions, sparsePaths []string) error {
	return c.cache.SetItem(
		appDetailsCacheKey(revision, appSrc, srcRefs, trackingMethod, refSourceCommitSHAs, sparsePaths),
		res,
		&cacheutil.CacheActionOpts{
			Expiration: c.repoCacheExpiration,
			Delete:     res == nil,
		})
}

func revisionMetadataKey(repoURL, revision string) string {
	return fmt.Sprintf("revisionmetadata|%s|%s", repoURL, revision)
}

// GetRevisionMetadata / SetRevisionMetadata 以 repoURL + revision 为键缓存 commit 元数据（作者、时间、消息等）。
// revision 为不可变 commit SHA，因此条目内容不会过期失效，可安全长期复用；repoURL 需由调用方先归一化。
func (c *Cache) GetRevisionMetadata(repoURL, revision string) (*appv1.RevisionMetadata, error) {
	item := &appv1.RevisionMetadata{}
	return item, c.cache.GetItem(revisionMetadataKey(repoURL, revision), item)
}

func (c *Cache) SetRevisionMetadata(repoURL, revision string, item *appv1.RevisionMetadata) error {
	return c.cache.SetItem(
		revisionMetadataKey(repoURL, revision),
		item,
		&cacheutil.CacheActionOpts{Expiration: c.repoCacheExpiration})
}

func revisionChartDetailsKey(repoURL, chart, revision string) string {
	return fmt.Sprintf("chartdetails|%s|%s|%s", repoURL, chart, revision)
}

func (c *Cache) GetRevisionChartDetails(repoURL, chart, revision string) (*appv1.ChartDetails, error) {
	item := &appv1.ChartDetails{}
	return item, c.cache.GetItem(revisionChartDetailsKey(repoURL, chart, revision), item)
}

func (c *Cache) SetRevisionChartDetails(repoURL, chart, revision string, item *appv1.ChartDetails) error {
	return c.cache.SetItem(
		revisionChartDetailsKey(repoURL, chart, revision),
		item,
		&cacheutil.CacheActionOpts{Expiration: c.repoCacheExpiration})
}

func ociMetadataKey(repoURL, revision string) string {
	return fmt.Sprintf("ocimetadata|%s|%s", repoURL, revision)
}

func (c *Cache) GetOCIMetadata(repoURL, revision string) (*appv1.OCIMetadata, error) {
	item := &appv1.OCIMetadata{}
	return item, c.cache.GetItem(ociMetadataKey(repoURL, revision), item)
}

func (c *Cache) SetOCIMetadata(repoURL, revision string, item *appv1.OCIMetadata) error {
	return c.cache.SetItem(
		ociMetadataKey(repoURL, revision),
		item,
		&cacheutil.CacheActionOpts{Expiration: c.repoCacheExpiration})
}

func gitFilesKey(repoURL, revision, pathsSHA, pattern string) string {
	if pathsSHA == "" {
		return fmt.Sprintf("gitfiles|%s|%s|%s", repoURL, revision, pattern)
	}
	return fmt.Sprintf("gitfiles|%s|%s|%s|%s", repoURL, revision, pattern, pathsSHA)
}

func (c *Cache) SetGitFiles(repoURL, revision, pathsSHA, pattern string, files map[string][]byte) error {
	return c.cache.SetItem(
		gitFilesKey(repoURL, revision, pathsSHA, pattern),
		&files,
		&cacheutil.CacheActionOpts{Expiration: c.repoCacheExpiration})
}

func (c *Cache) GetGitFiles(repoURL, revision, pathsSHA, pattern string) (map[string][]byte, error) {
	var item map[string][]byte
	err := c.cache.GetItem(gitFilesKey(repoURL, revision, pathsSHA, pattern), &item)
	return item, err
}

func gitDirectoriesKey(repoURL, revision, pathsSHA string) string {
	// Preserve the legacy key shape when no sparse paths are configured so that
	// existing cache entries (and mixed-version deployments) keep hitting.
	if pathsSHA == "" {
		return fmt.Sprintf("gitdirs|%s|%s", repoURL, revision)
	}
	return fmt.Sprintf("gitdirs|%s|%s|%s", repoURL, revision, pathsSHA)
}

func (c *Cache) SetGitDirectories(repoURL, revision, pathsSHA string, directories []string) error {
	return c.cache.SetItem(
		gitDirectoriesKey(repoURL, revision, pathsSHA),
		&directories,
		&cacheutil.CacheActionOpts{Expiration: c.repoCacheExpiration})
}

func (c *Cache) GetGitDirectories(repoURL, revision, pathsSHA string) ([]string, error) {
	var item []string
	err := c.cache.GetItem(gitDirectoriesKey(repoURL, revision, pathsSHA), &item)
	return item, err
}

func getGitFilesChangesKey(repoURL, revision, targetRevision string) string {
	return fmt.Sprintf("gitFilesChanges|%s|%s|%s", repoURL, revision, targetRevision)
}

func (c *Cache) SetGitFilesChanges(repoURL, revision, targetRevision string, files []string) error {
	return c.cache.SetItem(
		getGitFilesChangesKey(repoURL, revision, targetRevision),
		&files,
		&cacheutil.CacheActionOpts{Expiration: c.repoCacheExpiration})
}

func (c *Cache) GetGitFilesChanges(repoURL, revision, targetRevision string) ([]string, error) {
	var files []string
	err := c.cache.GetItem(getGitFilesChangesKey(repoURL, revision, targetRevision), &files)
	return files, err
}

func commitWithTrailerKey(repoURL, sinceRevision, revision, key, value string) string {
	return fmt.Sprintf("commitWithTrailer|%s|%s|%s|%s|%s", repoURL, sinceRevision, revision, strings.ToLower(key), value)
}

// SetCommitWithTrailer caches the commit found by searching the commits between two revisions for a trailer
func (c *Cache) SetCommitWithTrailer(repoURL, sinceRevision, revision, key, value, commit string) error {
	return c.cache.SetItem(
		commitWithTrailerKey(repoURL, sinceRevision, revision, key, value),
		&commit,
		&cacheutil.CacheActionOpts{Expiration: c.repoCacheExpiration})
}

// GetCommitWithTrailer returns the cached result of searching the commits between two revisions for a trailer
func (c *Cache) GetCommitWithTrailer(repoURL, sinceRevision, revision, key, value string) (string, error) {
	var commit string
	err := c.cache.GetItem(commitWithTrailerKey(repoURL, sinceRevision, revision, key, value), &commit)
	return commit, err
}

func ociFilesKey(repoURL, revision, pattern string) string {
	return fmt.Sprintf("ocifiles|%s|%s|%s", repoURL, revision, pattern)
}

func (c *Cache) SetOciFiles(repoURL, revision, pattern string, files map[string][]byte) error {
	return c.cache.SetItem(
		ociFilesKey(repoURL, revision, pattern),
		&files,
		&cacheutil.CacheActionOpts{Expiration: c.repoCacheExpiration})
}

func (c *Cache) GetOciFiles(repoURL, revision, pattern string) (map[string][]byte, error) {
	var item map[string][]byte
	err := c.cache.GetItem(ociFilesKey(repoURL, revision, pattern), &item)
	return item, err
}

func ociDirectoriesKey(repoURL, revision string) string {
	return fmt.Sprintf("ocidirs|%s|%s", repoURL, revision)
}

func (c *Cache) SetOciDirectories(repoURL, revision string, directories []string) error {
	return c.cache.SetItem(
		ociDirectoriesKey(repoURL, revision),
		&directories,
		&cacheutil.CacheActionOpts{Expiration: c.repoCacheExpiration})
}

func (c *Cache) GetOciDirectories(repoURL, revision string) ([]string, error) {
	var item []string
	err := c.cache.GetItem(ociDirectoriesKey(repoURL, revision), &item)
	return item, err
}

func (cmr *CachedManifestResponse) shallowCopy() *CachedManifestResponse {
	if cmr == nil {
		return nil
	}

	return &CachedManifestResponse{
		CacheEntryHash:                  cmr.CacheEntryHash,
		FirstFailureTimestamp:           cmr.FirstFailureTimestamp,
		ManifestResponse:                cmr.ManifestResponse,
		MostRecentError:                 cmr.MostRecentError,
		NumberOfCachedResponsesReturned: cmr.NumberOfCachedResponsesReturned,
		NumberOfConsecutiveFailures:     cmr.NumberOfConsecutiveFailures,
	}
}

func (cmr *CachedManifestResponse) generateCacheEntryHash() (string, error) {
	// Copy, then remove the old hash
	shallowCopy := cmr.shallowCopy()
	shallowCopy.CacheEntryHash = ""

	// Hash the JSON representation into a base-64-encoded FNV 64a (we don't need a cryptographic hash algorithm, since this is only for detecting data corruption)
	bytes, err := json.Marshal(shallowCopy)
	if err != nil {
		return "", err
	}
	h := fnv.New64a()
	_, err = h.Write(bytes)
	if err != nil {
		return "", err
	}
	fnvHash := h.Sum(nil)
	return base64.URLEncoding.EncodeToString(fnvHash), nil
}
