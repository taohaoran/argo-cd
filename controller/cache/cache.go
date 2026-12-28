package cache

// 【文件导读】
// 1）架构定位：本文件属于 Argo CD 3.8.0 应用控制器（controller）的“阶段 3B：Controller 多集群实时状态缓存管理”，
//    对应主链路 A/B：为每个受管目标集群维护一个 gitops-engine 的 ClusterCache 实例，负责按分片过滤集群、按需建立连接与预热、
//    把 Argo CD 的全局配置（资源健康覆盖、tracking 方式、ignoreResourceUpdates、manifest 压缩、默认 CA bundle 等）下发给集群缓存，
//    并把集群侧的资源变更事件转换为 Application 的重新入队通知。
// 2）核心结构体/接口/入口速览：
//    - LiveStateCache：controller 访问实时集群状态的统一接口（GetClusterCache、GetManagedLiveObjs、IterateHierarchyV2、GetVersionsInfo 等）。
//    - liveStateCache：接口默认实现，持有 clusters（server → ClusterCache）、cacheSettings 与读写锁 lock；hosts 为节点/Pod 索引缓存。
//    - getCluster / getSyncedCluster：按 server 懒创建并登记 ClusterCache（双检锁 + 分片校验），再通过 EnsureSynced 等待首次同步完成。
//    - invalidate / applyCacheSettings / invalidateClustersUsingDefaultCABundle / dropClusterCache：配置、默认 CA 或集群定义变化时让受影响缓存失效重连。
//    - handleResourceUpdated / appsToNotify / appsManagingCRD：集群缓存的资源事件 → 计算需通知的 Application → 回调 onObjectUpdated 触发重新入队。
//    - Run / handleAddEvent / handleModEvent / handleDeleteEvent：监听集群配置，维护本分片内集群缓存的生命周期。
// 3）上下游关系：上游由 controller/appcontroller.go 通过 NewLiveStateCache 注入 db.ArgoDB、Application informer、SettingsManager、
//    集群分片 clusterSharding 与 onObjectUpdated 回调；下游调用 gitops-engine clustercache（NewClusterCache / Invalidate / EnsureSynced /
//    GetManagedLiveObjs / IterateHierarchyV2）、controller/sharding 分片判定、util/settings 读取配置，以及 controller/cache/hosts.go 维护节点索引。
// 4）阅读建议：先读 LiveStateCache 接口与 liveStateCache 结构体，再读 getCluster → getSyncedCluster（建连与同步），
//    然后读 GetManagedLiveObjs / IterateHierarchyV2（查询路径），最后读 handleResourceUpdated 与 handleModEvent / Run（失效与生命周期）。

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"net"
	"net/url"
	"os/exec"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	clustercache "github.com/argoproj/argo-cd/gitops-engine/v3/pkg/cache"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/diff"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/health"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/utils/kube"
	log "github.com/sirupsen/logrus"
	"golang.org/x/sync/semaphore"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"

	"github.com/argoproj/argo-cd/v3/controller/metrics"
	"github.com/argoproj/argo-cd/v3/controller/sharding"
	"github.com/argoproj/argo-cd/v3/pkg/apis/application"
	appv1 "github.com/argoproj/argo-cd/v3/pkg/apis/application/v1alpha1"
	"github.com/argoproj/argo-cd/v3/util/argo"
	"github.com/argoproj/argo-cd/v3/util/argo/normalizers"
	"github.com/argoproj/argo-cd/v3/util/db"
	"github.com/argoproj/argo-cd/v3/util/env"
	logutils "github.com/argoproj/argo-cd/v3/util/log"
	"github.com/argoproj/argo-cd/v3/util/lua"
	"github.com/argoproj/argo-cd/v3/util/settings"
)

const (
	// EnvClusterCacheResyncDuration is the env variable that holds cluster cache re-sync duration
	EnvClusterCacheResyncDuration = "ARGOCD_CLUSTER_CACHE_RESYNC_DURATION"

	// EnvClusterCacheWatchResyncDuration is the env variable that holds cluster cache watch re-sync duration
	EnvClusterCacheWatchResyncDuration = "ARGOCD_CLUSTER_CACHE_WATCH_RESYNC_DURATION"

	// EnvClusterSyncRetryTimeoutDuration is the env variable that holds cluster retry duration when sync error happens
	EnvClusterSyncRetryTimeoutDuration = "ARGOCD_CLUSTER_SYNC_RETRY_TIMEOUT_DURATION"

	// EnvClusterCacheListPageSize is the env variable to control size of the list page size when making K8s queries
	EnvClusterCacheListPageSize = "ARGOCD_CLUSTER_CACHE_LIST_PAGE_SIZE"

	// EnvClusterCacheListPageBufferSize is the env variable to control the number of pages to buffer when making a K8s query to list resources
	EnvClusterCacheListPageBufferSize = "ARGOCD_CLUSTER_CACHE_LIST_PAGE_BUFFER_SIZE"

	// EnvClusterCacheListSemaphore is the env variable to control size of the list semaphore
	// This is used to limit the number of concurrent memory consuming operations on the
	// k8s list queries results of each cluster to avoid memory spikes during cache initialization.
	EnvClusterCacheListSemaphore = "ARGOCD_CLUSTER_CACHE_LIST_SEMAPHORE"

	// EnvClusterCacheAttemptLimit is the env variable to control the retry limit for listing resources during cluster cache sync
	EnvClusterCacheAttemptLimit = "ARGOCD_CLUSTER_CACHE_ATTEMPT_LIMIT"

	// EnvClusterCacheRetryUseBackoff is the env variable to control whether to use a backoff strategy with the retry during cluster cache sync
	EnvClusterCacheRetryUseBackoff = "ARGOCD_CLUSTER_CACHE_RETRY_USE_BACKOFF"

	// EnvClusterCacheBatchEventsProcessing is the env variable to control whether to enable batch events processing
	EnvClusterCacheBatchEventsProcessing = "ARGOCD_CLUSTER_CACHE_BATCH_EVENTS_PROCESSING"

	// EnvClusterCacheEventsProcessingInterval is the env variable to control the interval between processing events when BatchEventsProcessing is enabled
	EnvClusterCacheEventsProcessingInterval = "ARGOCD_CLUSTER_CACHE_EVENTS_PROCESSING_INTERVAL"

	// AnnotationIgnoreResourceUpdates when set to true on an untracked resource,
	// argo will apply `ignoreResourceUpdates` configuration on it.
	AnnotationIgnoreResourceUpdates = "argocd.argoproj.io/ignore-resource-updates"
)

const (
	defaultClusterCacheResyncDuration           = 12 * time.Hour
	defaultClusterCacheWatchResyncDuration      = 10 * time.Minute
	defaultClusterSyncRetryTimeoutDuration      = 10 * time.Second
	defaultClusterCacheListSemaphoreSize        = 50
	defaultClusterCacheListPageSize             = 500
	defaultClusterCacheListPageBufferSize       = 1
	defaultClusterCacheAttemptLimit             = 1
	defaultClusterCacheRetryUseBackoff          = false
	defaultClusterCacheBatchEventsProcessing    = true
	defaultClusterCacheEventsProcessingInterval = 100 * time.Millisecond
)

// ClusterCacheConfig holds the GitOps engine cluster cache tuning options that the controller applies to every
// cluster cache it creates.
type ClusterCacheConfig struct {
	// ResyncDuration controls the duration of cluster cache refresh.
	// NOTE: the default differs from gitops-engine default of 24h
	ResyncDuration time.Duration
	// WatchResyncDuration controls the maximum duration that group/kind watches are allowed to run
	// for before relisting & restarting the watch
	WatchResyncDuration time.Duration
	// SyncRetryTimeout controls the sync retry duration when cluster sync error happens
	SyncRetryTimeout time.Duration
	// ListPageSize is the page size when performing K8s list requests. The default of 500 is equal to kubectl's size.
	ListPageSize int64
	// ListPageBufferSize is the number of pages to buffer when performing K8s list requests
	ListPageBufferSize int32
	// ListSemaphoreSize limits the number of concurrent memory consuming operations on the k8s list queries results
	// to avoid memory spikes during cache initialization. The default of 50 is chosen based on experiments.
	ListSemaphoreSize int64
	// AttemptLimit sets a retry limit for failed requests during cluster cache sync.
	// If set to 1, retries are disabled.
	AttemptLimit int32
	// RetryUseBackoff specifies whether to use a backoff strategy on cluster cache sync, if retry is enabled
	RetryUseBackoff bool
	// BatchEventsProcessing specifies whether to enable batch events processing
	BatchEventsProcessing bool
	// EventsProcessingInterval specifies the interval between processing events when BatchEventsProcessing is enabled
	EventsProcessingInterval time.Duration
}

// ClusterCacheConfigFromEnv returns the cluster cache configuration read from the Env* environment variables above,
// falling back to the defaults for unset or out-of-range values. The result always passes Validate.
func ClusterCacheConfigFromEnv() ClusterCacheConfig {
	return ClusterCacheConfig{
		ResyncDuration:           env.ParseDurationFromEnv(EnvClusterCacheResyncDuration, defaultClusterCacheResyncDuration, 0, math.MaxInt64),
		WatchResyncDuration:      env.ParseDurationFromEnv(EnvClusterCacheWatchResyncDuration, defaultClusterCacheWatchResyncDuration, 0, math.MaxInt64),
		SyncRetryTimeout:         env.ParseDurationFromEnv(EnvClusterSyncRetryTimeoutDuration, defaultClusterSyncRetryTimeoutDuration, 0, math.MaxInt64),
		ListPageSize:             env.ParseInt64FromEnv(EnvClusterCacheListPageSize, defaultClusterCacheListPageSize, 0, math.MaxInt64),
		ListPageBufferSize:       parseInt32FromEnv(EnvClusterCacheListPageBufferSize, defaultClusterCacheListPageBufferSize, 1),
		ListSemaphoreSize:        env.ParseInt64FromEnv(EnvClusterCacheListSemaphore, defaultClusterCacheListSemaphoreSize, 1, math.MaxInt64),
		AttemptLimit:             parseInt32FromEnv(EnvClusterCacheAttemptLimit, defaultClusterCacheAttemptLimit, 1),
		RetryUseBackoff:          env.ParseBoolFromEnv(EnvClusterCacheRetryUseBackoff, defaultClusterCacheRetryUseBackoff),
		BatchEventsProcessing:    env.ParseBoolFromEnv(EnvClusterCacheBatchEventsProcessing, defaultClusterCacheBatchEventsProcessing),
		EventsProcessingInterval: env.ParseDurationFromEnv(EnvClusterCacheEventsProcessingInterval, defaultClusterCacheEventsProcessingInterval, time.Nanosecond, math.MaxInt64),
	}
}

func parseInt32FromEnv(name string, defaultValue, minimum int32) int32 {
	v := env.ParseNumFromEnv(name, int(defaultValue), int(minimum), math.MaxInt32)
	if v < math.MinInt32 || v > math.MaxInt32 {
		return defaultValue
	}
	return int32(v)
}

// Validate returns an error if any value would make the cluster cache fail: a negative duration or size, a list
// semaphore or attempt limit below 1, or a zero events processing interval while batch events processing is enabled.
func (c ClusterCacheConfig) Validate() error {
	var errs []error
	for _, d := range []struct {
		name  string
		value time.Duration
	}{
		{"resync duration", c.ResyncDuration},
		{"watch resync duration", c.WatchResyncDuration},
		{"sync retry timeout", c.SyncRetryTimeout},
		{"events processing interval", c.EventsProcessingInterval},
	} {
		if d.value < 0 {
			errs = append(errs, fmt.Errorf("cluster cache %s must not be negative, got %s", d.name, d.value))
		}
	}
	if c.ListPageSize < 0 {
		errs = append(errs, fmt.Errorf("cluster cache list page size must not be negative, got %d", c.ListPageSize))
	}
	if c.ListPageBufferSize < 1 {
		errs = append(errs, fmt.Errorf("cluster cache list page buffer size must be at least 1, got %d", c.ListPageBufferSize))
	}
	if c.ListSemaphoreSize < 1 {
		errs = append(errs, fmt.Errorf("cluster cache list semaphore size must be at least 1, got %d", c.ListSemaphoreSize))
	}
	if c.AttemptLimit < 1 {
		errs = append(errs, fmt.Errorf("cluster cache attempt limit must be at least 1, got %d", c.AttemptLimit))
	}
	if c.BatchEventsProcessing && c.EventsProcessingInterval == 0 {
		errs = append(errs, errors.New("cluster cache events processing interval must be greater than 0 when batch events processing is enabled"))
	}
	return errors.Join(errs...)
}

// 核心接口：LiveStateCache
// 职责：controller 层访问“各目标集群实时状态”的门面，隔离 gitops-engine clustercache 的实现细节与 controller 的配置、分片、缓存策略。
// 约定：
//   - 读方法大多接收 *appv1.Cluster（而非仅 server 字符串），因为按需建连时需要集群的 REST 配置、Namespaces、ClusterResources 等字段；
//   - 除 GetClustersInfo / UpdateShard / Run / Init 外，读操作通常经由 getSyncedCluster 保证缓存至少完成一次同步后才返回。
//
// 实现见下方 liveStateCache；测试中可使用 controller/cache/mocks 下的 MockLiveStateCache。
// [学习思考] ① 接口读方法普遍接收 *appv1.Cluster 并隐式触发首次同步（EnsureSynced）：集群不可达时调用方会被阻塞或直接报错。
// 这种“读操作带建连副作用”的设计，对上层超时控制、重试策略和并发读有什么影响？提示：对比把“建连/同步”与“查询”拆成两个显式阶段。
type LiveStateCache interface {
	// Returns k8s server version
	GetVersionsInfo(server *appv1.Cluster) (string, []kube.APIResourceInfo, error)
	// Returns true of given group kind is a namespaced resource
	IsNamespaced(server *appv1.Cluster, gk schema.GroupKind) (bool, error)
	// Returns synced cluster cache
	GetClusterCache(server *appv1.Cluster) (clustercache.ClusterCache, error)
	// Executes give callback against resources specified by the keys and all its children
	IterateHierarchyV2(server *appv1.Cluster, keys []kube.ResourceKey, action func(child appv1.ResourceNode, appName string) bool) error
	// Returns state of live nodes which correspond for target nodes of specified application.
	GetManagedLiveObjs(destCluster *appv1.Cluster, a *appv1.Application, targetObjs []*unstructured.Unstructured) (map[kube.ResourceKey]*unstructured.Unstructured, error)
	// Returns the live PodInfo of pods and, if any is scheduled, the cluster's Node/Pod index
	GetClusterHosts(server *appv1.Cluster, pods []kube.ResourceKey) (map[kube.ResourceKey]PodInfo, *ClusterHosts, error)
	// Returns all top level resources (resources without owner references) of a specified namespace
	GetNamespaceTopLevelResources(server *appv1.Cluster, namespace string) (map[kube.ResourceKey]appv1.ResourceNode, error)
	// Starts watching resources of each controlled cluster.
	Run(ctx context.Context) error
	// Returns information about monitored clusters
	GetClustersInfo() []clustercache.ClusterInfo
	// Init must be executed before cache can be used
	Init() error
	// UpdateShard will update the shard of ClusterSharding when the shard has changed.
	UpdateShard(shard int) bool
}

type ObjectUpdatedHandler = func(managedByApp map[string]bool, ref corev1.ObjectReference)

// ManagedCRDIndex is the name of the application informer index that maps a CustomResourceDefinition name to the
// applications that list it among their managed resources.
const ManagedCRDIndex = "managedCRD"

// ManagedCRDIndexFunc indexes an application by the names of the CustomResourceDefinitions among its managed resources.
// When an update to a CustomResourceDefinition resolves to no application, the cache uses this index to find the
// applications to refresh.
func ManagedCRDIndexFunc(obj any) ([]string, error) {
	app, ok := obj.(*appv1.Application)
	if !ok {
		return nil, nil
	}
	var crds []string
	for _, res := range app.Status.Resources {
		if kube.IsCRDGroupVersionKind(schema.GroupVersionKind{Group: res.Group, Kind: res.Kind}) {
			crds = append(crds, res.Name)
		}
	}
	return crds, nil
}

type PodInfo struct {
	NodeName         string
	ResourceRequests corev1.ResourceList
	Phase            corev1.PodPhase
}

type NodeInfo struct {
	Name       string
	Capacity   corev1.ResourceList
	SystemInfo corev1.NodeSystemInfo
	Labels     map[string]string
}

type ResourceInfo struct {
	Info    []appv1.InfoItem
	AppName string
	Images  []string
	Health  *health.HealthStatus
	// NetworkingInfo are available only for known types involved into networking: Ingress, Service, Pod
	NetworkingInfo *appv1.ResourceNetworkingInfo
	// PodInfo is available for pods only
	PodInfo *PodInfo
	// NodeInfo is available for nodes only
	NodeInfo *NodeInfo

	manifestHash string
}

func NewLiveStateCache(
	db db.ArgoDB,
	appInformer cache.SharedIndexInformer,
	settingsMgr *settings.SettingsManager,
	metricsServer *metrics.MetricsServer,
	onObjectUpdated ObjectUpdatedHandler,
	clusterSharding sharding.ClusterShardingCache,
	resourceTracking argo.ResourceTracking,
	clusterCacheConfig ClusterCacheConfig,
	ignoreNormalizerOpts normalizers.IgnoreNormalizerOpts,
) LiveStateCache {
	return &liveStateCache{
		appInformer:          appInformer,
		db:                   db,
		clusters:             make(map[string]clustercache.ClusterCache),
		hosts:                make(map[string]*clusterHostsEntry),
		onObjectUpdated:      onObjectUpdated,
		settingsMgr:          settingsMgr,
		metricsServer:        metricsServer,
		clusterSharding:      clusterSharding,
		resourceTracking:     resourceTracking,
		clusterCacheConfig:   clusterCacheConfig,
		ignoreNormalizerOpts: ignoreNormalizerOpts,
	}
}

type cacheSettings struct {
	clusterSettings     clustercache.Settings
	appInstanceLabelKey string
	trackingMethod      appv1.TrackingMethod
	installationID      string
	// resourceOverrides provides a list of ignored differences to ignore watched resource updates
	resourceOverrides map[string]appv1.ResourceOverride
	// resourceUpdatesNormalizer applies resourceOverrides. Building it compiles every ignore rule, so
	// it is built once with the settings rather than for each resource event. It is nil if it could
	// not be built, in which case no resource update is ignored.
	resourceUpdatesNormalizer diff.Normalizer

	// ignoreResourceUpdates is a flag to enable resource-ignore rules.
	ignoreResourceUpdatesEnabled bool
	// manifestCompressionEnabled controls whether resource manifests are stored gzip-compressed in memory.
	manifestCompressionEnabled bool
	manifestStorageType        clustercache.ManifestStorageType
	manifestCompressionType    clustercache.ManifestCompressionType
	// clusterCABundle is the default CA bundle from argocd-default-cluster-ca-cm. Tracking it here makes a change to the
	// bundle invalidate the cache and refresh the REST config of clusters that rely on it.
	clusterCABundle []byte
}

// 核心结构体：liveStateCache
// 职责：LiveStateCache 的默认实现，按集群 server 维度管理 ClusterCache 实例及其失效/重建。
// 关键字段与并发不变量：
//   - clusters：server → clustercache.ClusterCache。lock 只保护“map 本身的读写与增删”，单个 ClusterCache 内部的资源索引与同步
//     由 gitops-engine 自己的锁保护；因此持 lock 时不应做网络请求或等待同步等重操作。
//   - cacheSettings：最近一次加载的全局缓存配置（tracking 方式、健康覆盖、ignoreResourceUpdates、manifest 存储/压缩、默认 CA bundle 等），
//     由 Init 初始化、watchSettings 监听热更新；读取方需持 RLock 拷贝后再使用，避免读到正在被替换的结构。
//   - hosts：与 clusters 一一对应的节点/Pod 索引（见 hosts.go），集群缓存被失效、重建或删除时必须同步清空，否则会返回脏的调度信息。
//
// 约定：对外回调（如 onObjectUpdated）和 ClusterCache 方法调用都在释放 c.lock 之后执行，避免锁顺序反转与长时间持锁。
// [学习思考] ② 锁粒度：lock 只保护 clusters/hosts 两个 map，单个集群内部状态由各 ClusterCache 自行加锁。
// 这种“外层薄锁 + 内层按集群加锁”的分层相比一把全局大锁有什么收益与风险？提示：思考 GetClustersInfo 为何要先拷贝 map 再逐个查询。
type liveStateCache struct {
	db                   db.ArgoDB
	appInformer          cache.SharedIndexInformer
	onObjectUpdated      ObjectUpdatedHandler
	settingsMgr          *settings.SettingsManager
	metricsServer        *metrics.MetricsServer
	clusterSharding      sharding.ClusterShardingCache
	resourceTracking     argo.ResourceTracking
	ignoreNormalizerOpts normalizers.IgnoreNormalizerOpts
	clusterCacheConfig   ClusterCacheConfig

	clusters      map[string]clustercache.ClusterCache
	cacheSettings cacheSettings
	lock          sync.RWMutex

	// hosts holds each cluster's index for GetClusterHosts, alongside clusters.
	hosts map[string]*clusterHostsEntry
}

func (c *liveStateCache) loadCacheSettings() (*cacheSettings, error) {
	appInstanceLabelKey, err := c.settingsMgr.GetAppInstanceLabelKey()
	if err != nil {
		return nil, err
	}
	trackingMethod, err := c.settingsMgr.GetTrackingMethod()
	if err != nil {
		return nil, err
	}
	installationID, err := c.settingsMgr.GetInstallationID()
	if err != nil {
		return nil, err
	}
	resourceUpdatesOverrides, err := c.settingsMgr.GetIgnoreResourceUpdatesOverrides()
	if err != nil {
		return nil, err
	}
	ignoreResourceUpdatesEnabled, err := c.settingsMgr.GetIsIgnoreResourceUpdatesEnabled()
	if err != nil {
		return nil, err
	}
	manifestCompressionEnabled, err := c.settingsMgr.GetIsManifestCompressionEnabled()
	if err != nil {
		return nil, err
	}
	manifestStorage, err := c.settingsMgr.GetManifestStorage()
	if err != nil {
		return nil, err
	}
	manifestCompression, err := c.settingsMgr.GetManifestCompression()
	if err != nil {
		return nil, err
	}
	resourcesFilter, err := c.settingsMgr.GetResourcesFilter()
	if err != nil {
		return nil, err
	}
	resourceOverrides, err := c.settingsMgr.GetResourceOverrides()
	if err != nil {
		return nil, err
	}
	clusterCABundle, err := c.settingsMgr.GetClusterCABundle()
	if err != nil {
		return nil, err
	}
	clusterSettings := clustercache.Settings{
		ResourceHealthOverride: lua.ResourceHealthOverrides(resourceOverrides),
		ResourcesFilter:        resourcesFilter,
	}
	resourceUpdatesNormalizer, err := normalizers.NewIgnoreNormalizer(nil, resourceUpdatesOverrides, c.ignoreNormalizerOpts)
	if err != nil {
		// Not fatal: without manifest hashes, no resource update is ignored.
		log.Errorf("Failed to create the normalizer for ignoring resource updates: %v", err)
		resourceUpdatesNormalizer = nil
	}

	return &cacheSettings{
		clusterSettings:              clusterSettings,
		appInstanceLabelKey:          appInstanceLabelKey,
		trackingMethod:               appv1.TrackingMethod(trackingMethod),
		installationID:               installationID,
		resourceOverrides:            resourceUpdatesOverrides,
		resourceUpdatesNormalizer:    resourceUpdatesNormalizer,
		ignoreResourceUpdatesEnabled: ignoreResourceUpdatesEnabled,
		manifestCompressionEnabled:   manifestCompressionEnabled,
		manifestStorageType:          clustercache.ManifestStorageType(manifestStorage),
		manifestCompressionType:      clustercache.ManifestCompressionType(manifestCompression),
		clusterCABundle:              clusterCABundle,
	}, nil
}

func asResourceNode(r *clustercache.Resource, namespaceResources map[kube.ResourceKey]*clustercache.Resource) appv1.ResourceNode {
	gv, err := schema.ParseGroupVersion(r.Ref.APIVersion)
	if err != nil {
		gv = schema.GroupVersion{}
	}
	parentRefs := make([]appv1.ResourceRef, len(r.OwnerRefs))
	for i, ownerRef := range r.OwnerRefs {
		ownerGvk := schema.FromAPIVersionAndKind(ownerRef.APIVersion, ownerRef.Kind)
		parentRef := appv1.ResourceRef{
			Group:   ownerGvk.Group,
			Kind:    ownerGvk.Kind,
			Version: ownerGvk.Version,
			Name:    ownerRef.Name,
			UID:     string(ownerRef.UID),
		}

		// Look up the parent in namespace resources
		// If found, it's namespaced and we use its namespace
		// If not found, it must be cluster-scoped (namespace = "")
		parentKey := kube.NewResourceKey(ownerGvk.Group, ownerGvk.Kind, r.Ref.Namespace, ownerRef.Name)
		if parent, ok := namespaceResources[parentKey]; ok {
			parentRef.Namespace = parent.Ref.Namespace
		} else {
			// Not in namespace => must be cluster-scoped
			parentRef.Namespace = ""
			// Debug logging for cross-namespace relationships
			if r.Ref.Namespace != "" {
				log.Debugf("Cross-namespace ref: %s/%s in namespace %s has parent %s/%s (cluster-scoped)",
					r.Ref.Kind, r.Ref.Name, r.Ref.Namespace, ownerGvk.Kind, ownerRef.Name)
			}
		}
		parentRefs[i] = parentRef
	}
	var resHealth *appv1.HealthStatus
	resourceInfo := resInfo(r)
	if resourceInfo.Health != nil {
		resHealth = &appv1.HealthStatus{Status: resourceInfo.Health.Status, Message: resourceInfo.Health.Message}
	}
	return appv1.ResourceNode{
		UID:             string(r.Ref.UID),
		Name:            r.Ref.Name,
		Group:           gv.Group,
		Version:         gv.Version,
		Kind:            r.Ref.Kind,
		Namespace:       r.Ref.Namespace,
		ParentRefs:      parentRefs,
		Info:            resourceInfo.Info,
		ResourceVersion: r.ResourceVersion,
		NetworkingInfo:  resourceInfo.NetworkingInfo,
		Images:          resourceInfo.Images,
		Health:          resHealth,
		CreatedAt:       r.CreationTimestamp,
	}
}

func resInfo(r *clustercache.Resource) *ResourceInfo {
	info, ok := r.Info.(*ResourceInfo)
	if !ok || info == nil {
		info = &ResourceInfo{}
	}
	return info
}

func isRootAppNode(r *clustercache.Resource) bool {
	return resInfo(r).AppName != "" && len(r.OwnerRefs) == 0
}

func getApp(r *clustercache.Resource, ns map[kube.ResourceKey]*clustercache.Resource) string {
	name, _ := getAppRecursive(r, ns, map[kube.ResourceKey]bool{})
	return name
}

func ownerRefGV(ownerRef metav1.OwnerReference) schema.GroupVersion {
	gv, err := schema.ParseGroupVersion(ownerRef.APIVersion)
	if err != nil {
		gv = schema.GroupVersion{}
	}
	return gv
}

// getAppRecursive returns the app of r or of its closest ancestor that has one. onPath holds the
// resources between the starting resource and r, to detect ownership cycles; the returned bool is
// false if one was found.
func getAppRecursive(r *clustercache.Resource, ns map[kube.ResourceKey]*clustercache.Resource, onPath map[kube.ResourceKey]bool) (string, bool) {
	key := r.ResourceKey()
	appName := resInfo(r).AppName
	if onPath[key] {
		// Don't log onPath itself: handing the map to the logger would make every call allocate it.
		log.Warnf("Circular dependency detected: %s is its own ancestor.", key.String())
		return appName, false
	}
	if appName != "" || len(r.OwnerRefs) == 0 {
		return appName, true
	}
	onPath[key] = true
	defer delete(onPath, key)
	for _, ownerRef := range r.OwnerRefs {
		gv := ownerRefGV(ownerRef)
		if parent, ok := ns[kube.NewResourceKey(gv.Group, ownerRef.Kind, r.Ref.Namespace, ownerRef.Name)]; ok {
			app, ok := getAppRecursive(parent, ns, onPath)
			if app != "" || !ok {
				return app, ok
			}
		}
	}
	return "", true
}

// skipAppRequeuing checks if the object is an API type which we want to skip requeuing against.
// We ignore API types which have a high churn rate, and/or whose updates are irrelevant to the app
func skipAppRequeuing(key kube.ResourceKey) bool {
	return key.Group == "" && key.Kind == kube.EndpointsKind
}

func skipResourceUpdate(oldInfo, newInfo *ResourceInfo) bool {
	if oldInfo == nil || newInfo == nil {
		return false
	}
	isSameHealthStatus := (oldInfo.Health == nil && newInfo.Health == nil) || oldInfo.Health != nil && newInfo.Health != nil && oldInfo.Health.Status == newInfo.Health.Status
	isSameManifest := oldInfo.manifestHash != "" && newInfo.manifestHash != "" && oldInfo.manifestHash == newInfo.manifestHash
	return isSameHealthStatus && isSameManifest
}

// shouldHashManifest validates if the API resource needs to be hashed.
// If there's an app name from resource tracking, or if this is itself an app, we should generate a hash.
// Otherwise, the hashing should be skipped to save CPU time.
func shouldHashManifest(appName string, gvk schema.GroupVersionKind, un *unstructured.Unstructured) bool {
	// Only hash if the resource belongs to an app OR argocd.argoproj.io/ignore-resource-updates is present and set to true
	// Best      - Only hash for resources that are part of an app or their dependencies
	// (current) - Only hash for resources that are part of an app + all apps that might be from an ApplicationSet
	// Orphan    - If orphan is enabled, hash should be made on all resource of that namespace and a config to disable it
	// Worst     - Hash all resources watched by Argo
	isTrackedResource := appName != "" || (gvk.Group == application.Group && gvk.Kind == application.ApplicationKind)

	// If the resource is not a tracked resource, we will look up argocd.argoproj.io/ignore-resource-updates and decide
	// whether we generate hash or not.
	// If argocd.argoproj.io/ignore-resource-updates is presented and is true, return true
	// Else return false
	if !isTrackedResource {
		if val, ok := un.GetAnnotations()[AnnotationIgnoreResourceUpdates]; ok {
			applyResourcesUpdate, err := strconv.ParseBool(val)
			if err != nil {
				applyResourcesUpdate = false
			}
			return applyResourcesUpdate
		}
		return false
	}

	return isTrackedResource
}

// isRetryableError is a helper method to see whether an error
// returned from the dynamic client is potentially retryable.
func isRetryableError(err error) bool {
	if err == nil {
		return false
	}
	return apierrors.IsInternalError(err) ||
		apierrors.IsInvalid(err) ||
		apierrors.IsTooManyRequests(err) ||
		apierrors.IsServerTimeout(err) ||
		apierrors.IsServiceUnavailable(err) ||
		apierrors.IsTimeout(err) ||
		apierrors.IsUnexpectedObjectError(err) ||
		apierrors.IsUnexpectedServerError(err) ||
		isResourceQuotaConflictErr(err) ||
		isTransientNetworkErr(err) ||
		isExceededQuotaErr(err) ||
		isHTTP2GoawayErr(err) ||
		errors.Is(err, syscall.ECONNRESET)
}

func isHTTP2GoawayErr(err error) bool {
	return strings.Contains(err.Error(), "http2: server sent GOAWAY and closed the connection")
}

func isExceededQuotaErr(err error) bool {
	return apierrors.IsForbidden(err) && strings.Contains(err.Error(), "exceeded quota")
}

func isResourceQuotaConflictErr(err error) bool {
	return apierrors.IsConflict(err) && strings.Contains(err.Error(), "Operation cannot be fulfilled on resourcequota")
}

func isTransientNetworkErr(err error) bool {
	if _, ok := errors.AsType[net.Error](err); ok {
		var dnsErr *net.DNSError
		var opErr *net.OpError
		var unknownNetworkErr net.UnknownNetworkError
		var urlErr *url.Error
		switch {
		case errors.As(err, &dnsErr), errors.As(err, &opErr), errors.As(err, &unknownNetworkErr):
			return true
		case errors.As(err, &urlErr):
			// For a URL error, where it replies "connection closed"
			// retry again.
			return strings.Contains(err.Error(), "Connection closed by foreign host")
		}
	}

	errorString := err.Error()
	if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
		errorString = fmt.Sprintf("%s %s", errorString, exitErr.Stderr)
	}
	if strings.Contains(errorString, "net/http: TLS handshake timeout") ||
		strings.Contains(errorString, "i/o timeout") ||
		strings.Contains(errorString, "connection timed out") ||
		strings.Contains(errorString, "connection reset by peer") {
		return true
	}
	return false
}

// 核心方法：getCluster / getSyncedCluster
// 职责：按 cluster.Server 查找已有 ClusterCache；不存在时在写锁内完成：分片校验（canHandleCluster）→ 读取 settings
// （resourceCustomLabels、RespectRBAC）→ 用默认 CA bundle 修正集群定义并构建 rest.Config → 把 ClusterCacheConfig 中的
// 分页大小/页缓冲/列表信号量/重试/批量事件处理参数以及资源信息填充回调组装为 clustercache.UpdateSettingsFunc，
// 调用 clustercache.NewClusterCache 创建实例，并注册 OnResourceUpdated / OnEvent / OnProcessEventsHandler / OnRelistDrift 回调，
// 最后登记到 clusters 与 hosts。
// 并发与状态：
//   - 双检锁：先 RLock 快速命中，未命中再 Lock 复查，减少常规查询的写锁竞争；代价是多个集群的首次建连被串行化在同一把写锁内。
//   - 非本分片集群直接返回错误；任何建连失败都不会写入 clusters（失败不缓存），下次调用会重新完整建连。
//   - populateResourceInfoHandler 在建连之后由集群缓存内部调用，会重新 RLock 读取最新的 cacheSettings，
//     因此资源元信息（健康、AppName、manifestHash）始终按当前配置计算，而非建连时刻的旧配置。
//
// getSyncedCluster 在 getCluster 之后调用 EnsureSynced 等待首次 list/watch 同步完成，并把错误包装后返回给调用方。
// [学习思考] ③ 双检锁把所有集群的冷启动都串行在同一把写锁内；若几十个集群同时冷启动，这里会不会成为瓶颈？
// 同时“建连失败不落缓存”在集群持续不可达时会让每次查询都重复建连，你会如何在“缓存失败结果”和“重试退避”之间权衡？
func (c *liveStateCache) getCluster(cluster *appv1.Cluster) (clustercache.ClusterCache, error) {
	c.lock.RLock()
	clusterCache, ok := c.clusters[cluster.Server]
	c.lock.RUnlock()

	if ok {
		return clusterCache, nil
	}

	c.lock.Lock()
	defer c.lock.Unlock()

	clusterCache, ok = c.clusters[cluster.Server]
	if ok {
		return clusterCache, nil
	}
	cacheSettings := c.cacheSettings

	if c.clusterSharding == nil {
		return nil, fmt.Errorf("unable to handle cluster %s: cluster sharding is not configured", cluster.Server)
	}

	if !c.canHandleCluster(cluster) {
		return nil, fmt.Errorf("controller is configured to ignore cluster %s", cluster.Server)
	}

	resourceCustomLabels, err := c.settingsMgr.GetResourceCustomLabels()
	if err != nil {
		return nil, fmt.Errorf("error getting custom label: %w", err)
	}

	respectRBAC, err := c.settingsMgr.RespectRBAC()
	if err != nil {
		return nil, fmt.Errorf("error getting value for %v: %w", settings.RespectRBAC, err)
	}

	clusterCacheConfig, err := clusterCacheRESTConfig(clusterWithCABundle(cluster, cacheSettings.clusterCABundle))
	if err != nil {
		return nil, fmt.Errorf("error getting cluster RESTConfig: %w", err)
	}

	clusterCacheOpts := []clustercache.UpdateSettingsFunc{
		clustercache.SetListSemaphore(semaphore.NewWeighted(c.clusterCacheConfig.ListSemaphoreSize)),
		clustercache.SetListPageSize(c.clusterCacheConfig.ListPageSize),
		clustercache.SetListPageBufferSize(c.clusterCacheConfig.ListPageBufferSize),
		clustercache.SetWatchResyncTimeout(c.clusterCacheConfig.WatchResyncDuration),
		clustercache.SetClusterSyncRetryTimeout(c.clusterCacheConfig.SyncRetryTimeout),
		clustercache.SetResyncTimeout(c.clusterCacheConfig.ResyncDuration),
		clustercache.SetSettings(cacheSettings.clusterSettings),
		clustercache.SetNamespaces(cluster.Namespaces),
		clustercache.SetClusterResources(cluster.ClusterResources),
		clustercache.SetPopulateResourceInfoHandler(func(un *unstructured.Unstructured, isRoot bool) (any, bool) {
			res := &ResourceInfo{}
			populateNodeInfo(un, res, resourceCustomLabels)
			c.lock.RLock()
			cacheSettings := c.cacheSettings
			c.lock.RUnlock()

			res.Health, _ = health.GetResourceHealth(un, cacheSettings.clusterSettings.ResourceHealthOverride)

			appName := c.resourceTracking.GetAppName(un, cacheSettings.appInstanceLabelKey, cacheSettings.trackingMethod, cacheSettings.installationID)
			if isRoot && appName != "" {
				res.AppName = appName
			}

			gvk := un.GroupVersionKind()

			if cacheSettings.ignoreResourceUpdatesEnabled && cacheSettings.resourceUpdatesNormalizer != nil && shouldHashManifest(appName, gvk, un) {
				hash, err := generateManifestHash(un, cacheSettings.resourceUpdatesNormalizer)
				if err != nil {
					log.Errorf("Failed to generate manifest hash: %v", err)
				} else {
					res.manifestHash = hash
				}
			}

			// edge case. we do not label CRDs, so they miss the tracking label we inject. But we still
			// want the full resource to be available in our cache (to diff), so we store all CRDs
			shouldCacheManifest := res.AppName != "" || gvk.Kind == kube.CustomResourceDefinitionKind
			return res, shouldCacheManifest
		}),
		clustercache.SetLogr(logutils.NewLogrusLogger(log.WithField("server", cluster.Server))),
		clustercache.SetRetryOptions(c.clusterCacheConfig.AttemptLimit, c.clusterCacheConfig.RetryUseBackoff, isRetryableError),
		clustercache.SetRespectRBAC(respectRBAC),
		clustercache.SetBatchEventsProcessing(c.clusterCacheConfig.BatchEventsProcessing),
		clustercache.SetEventProcessingInterval(c.clusterCacheConfig.EventsProcessingInterval),
		clustercache.SetManifestCompressionEnabled(cacheSettings.manifestCompressionEnabled),
		clustercache.SetManifestStorageType(cacheSettings.manifestStorageType),
		clustercache.SetManifestCompressionType(cacheSettings.manifestCompressionType),
	}

	clusterCache = clustercache.NewClusterCache(clusterCacheConfig, clusterCacheOpts...)

	_ = clusterCache.OnResourceUpdated(func(newRes *clustercache.Resource, oldRes *clustercache.Resource, namespaceResources map[kube.ResourceKey]*clustercache.Resource) {
		c.dropHostsOnNodeAdded(cluster.Server, newRes, oldRes)
		c.handleResourceUpdated(cluster.Server, newRes, oldRes, namespaceResources)
	})

	_ = clusterCache.OnEvent(func(_ watch.EventType, un *unstructured.Unstructured) {
		gvk := un.GroupVersionKind()
		c.metricsServer.IncClusterEventsCount(cluster.Server, gvk.Group, gvk.Kind)
	})

	_ = clusterCache.OnProcessEventsHandler(func(duration time.Duration, processedEventsNumber int) {
		c.metricsServer.ObserveResourceEventsProcessingDuration(cluster.Server, duration, processedEventsNumber)
	})

	_ = clusterCache.OnRelistDrift(func(gk schema.GroupKind, missing, stale, newerMissing, newerStale int) {
		c.metricsServer.AddRelistDrift(cluster.Server, gk.Group, gk.Kind, missing, stale, newerMissing, newerStale)
	})

	c.clusters[cluster.Server] = clusterCache
	c.hosts[cluster.Server] = &clusterHostsEntry{}

	return clusterCache, nil
}

func (c *liveStateCache) getSyncedCluster(server *appv1.Cluster) (clustercache.ClusterCache, error) {
	clusterCache, err := c.getCluster(server)
	if err != nil {
		return nil, fmt.Errorf("error getting cluster: %w", err)
	}
	err = clusterCache.EnsureSynced()
	if err != nil {
		return nil, fmt.Errorf("error synchronizing cache state : %w", err)
	}
	return clusterCache, nil
}

// 核心方法：invalidate / invalidateClustersUsingDefaultCABundle / dropClusterCache
// 职责：全局配置变化时同步失效各集群缓存。
//   - invalidate：先加锁更新 c.cacheSettings 并克隆 clusters 快照，解锁后逐个调用 ClusterCache.Invalidate(settings...)；
//     refreshRESTConfigs 为 true 时，会从 db 重新读取依赖默认 CA bundle 的集群并重建 rest.Config（附带 SetConfig），失败则 dropClusterCache；
//     最后对所有 hosts 条目重置为空索引。
//   - invalidateClustersUsingDefaultCABundle：只处理依赖默认 CA bundle 的集群，逐个重建 rest.Config 并仅失效这些集群。
//   - dropClusterCache：先 Invalidate 释放 watch，再在写锁内以“指针相等”为条件删除 clusters/hosts 中的同一实例。
//
// 注意：先快照再解锁遍历，避免持锁期间调用外部组件；dropClusterCache 的指针比较用于防止误删并发期间已被替换的新缓存实例。
// [学习思考] ④ 如果去掉 dropClusterCache 中 `c.clusters[server] == cluster` 的判断，在并发场景下会误删什么？
// 提示：考虑失效或 CA bundle 刷新期间，handleModEvent / getCluster 已为同一 server 创建了新实例的情况。
func (c *liveStateCache) invalidate(cacheSettings cacheSettings, refreshRESTConfigs bool) {
	log.Info("invalidating live state cache")
	c.lock.Lock()
	c.cacheSettings = cacheSettings
	clusters := maps.Clone(c.clusters)
	c.lock.Unlock()

	for server, clust := range clusters {
		var extraUpdates []clustercache.UpdateSettingsFunc
		if refreshRESTConfigs {
			restConfig, err := c.restConfigUsingDefaultCABundle(server, cacheSettings.clusterCABundle)
			if err != nil {
				c.dropClusterCache(server, clust, err)
				continue
			}
			if restConfig != nil {
				extraUpdates = append(extraUpdates, clustercache.SetConfig(restConfig))
			}
		}
		clust.Invalidate(cacheSettingsUpdates(cacheSettings, extraUpdates...)...)
	}
	c.lock.Lock()
	for server := range c.hosts {
		c.hosts[server] = &clusterHostsEntry{}
	}
	c.lock.Unlock()
	log.Info("live state cache invalidated")
}

func (c *liveStateCache) invalidateClustersUsingDefaultCABundle(cacheSettings cacheSettings) {
	c.lock.Lock()
	c.cacheSettings = cacheSettings
	clusters := maps.Clone(c.clusters)
	c.lock.Unlock()

	for server, cluster := range clusters {
		restConfig, err := c.restConfigUsingDefaultCABundle(server, cacheSettings.clusterCABundle)
		if err != nil {
			c.dropClusterCache(server, cluster, err)
			continue
		}
		if restConfig == nil {
			continue
		}
		log.Infof("Default cluster CA bundle changed, invalidating cluster %s", server)
		cluster.Invalidate(cacheSettingsUpdates(cacheSettings, clustercache.SetConfig(restConfig))...)
		c.lock.Lock()
		if _, ok := c.hosts[server]; ok {
			c.hosts[server] = &clusterHostsEntry{}
		}
		c.lock.Unlock()
	}
}

func cacheSettingsUpdates(cacheSettings cacheSettings, extraUpdates ...clustercache.UpdateSettingsFunc) []clustercache.UpdateSettingsFunc {
	return append([]clustercache.UpdateSettingsFunc{
		clustercache.SetSettings(cacheSettings.clusterSettings),
		clustercache.SetManifestCompressionEnabled(cacheSettings.manifestCompressionEnabled),
		clustercache.SetManifestStorageType(cacheSettings.manifestStorageType),
		clustercache.SetManifestCompressionType(cacheSettings.manifestCompressionType),
	}, extraUpdates...)
}

func (c *liveStateCache) applyCacheSettings(nextCacheSettings cacheSettings) {
	c.lock.Lock()
	otherSettingsChanged, caBundleChanged := compareCacheSettings(c.cacheSettings, nextCacheSettings)
	if otherSettingsChanged || caBundleChanged {
		c.cacheSettings = nextCacheSettings
	}
	c.lock.Unlock()
	switch {
	case otherSettingsChanged:
		c.invalidate(nextCacheSettings, caBundleChanged)
	case caBundleChanged:
		c.invalidateClustersUsingDefaultCABundle(nextCacheSettings)
	}
}

func compareCacheSettings(prev, next cacheSettings) (otherSettingsChanged, caBundleChanged bool) {
	caBundleChanged = !bytes.Equal(prev.clusterCABundle, next.clusterCABundle)
	prev.clusterCABundle, next.clusterCABundle = nil, nil
	// The normalizer is derived from resourceOverrides, which is compared, and holds compiled rules that never compare equal.
	prev.resourceUpdatesNormalizer, next.resourceUpdatesNormalizer = nil, nil
	return !reflect.DeepEqual(prev, next), caBundleChanged
}

func (c *liveStateCache) restConfigUsingDefaultCABundle(server string, caBundle []byte) (*rest.Config, error) {
	cluster, err := c.db.GetCluster(context.Background(), server)
	if err != nil {
		return nil, fmt.Errorf("failed to get cluster: %w", err)
	}
	if !cluster.DependsOnDefaultCABundle() {
		return nil, nil
	}
	return clusterCacheRESTConfig(clusterWithCABundle(cluster, caBundle))
}

func (c *liveStateCache) dropClusterCache(server string, cluster clustercache.ClusterCache, err error) {
	log.Warnf("Failed to refresh REST config of cluster %s, dropping its cache: %v", server, err)
	cluster.Invalidate()
	c.lock.Lock()
	if c.clusters[server] == cluster {
		delete(c.clusters, server)
		delete(c.hosts, server)
	}
	c.lock.Unlock()
}

func clusterWithCABundle(cluster *appv1.Cluster, caBundle []byte) *appv1.Cluster {
	if !cluster.DependsOnDefaultCABundle() || bytes.Equal(cluster.DefaultCABundle, caBundle) {
		return cluster
	}
	cluster = cluster.DeepCopy()
	cluster.DefaultCABundle = caBundle
	return cluster
}

func clusterCacheRESTConfig(cluster *appv1.Cluster) (*rest.Config, error) {
	restConfig, err := cluster.RESTConfig()
	if err != nil {
		return nil, err
	}
	if log.GetLevel() < log.DebugLevel {
		restConfig.WarningHandler = rest.NoWarnings{}
	}
	return restConfig, nil
}

func (c *liveStateCache) IsNamespaced(server *appv1.Cluster, gk schema.GroupKind) (bool, error) {
	clusterInfo, err := c.getSyncedCluster(server)
	if err != nil {
		return false, err
	}
	return clusterInfo.IsNamespaced(gk)
}

// 核心方法：IterateHierarchyV2
// 职责：从给定的一组资源 key 出发，遍历这些资源自身及其所有子孙资源（基于 ownerReferences 层级），
// 把每个资源转换为 appv1.ResourceNode 并附带所属应用名，交给回调 action；action 返回 false 时中止该分支的继续遍历。
// 细节：asResourceNode 依赖 namespaceResources 解析父节点引用并构造信息；getApp 沿 owner 链递归（带环检测）结合资源上的
// tracking 标签/注解推断所属应用。调用前同样经由 getSyncedCluster 确保缓存已同步。
func (c *liveStateCache) IterateHierarchyV2(server *appv1.Cluster, keys []kube.ResourceKey, action func(child appv1.ResourceNode, appName string) bool) error {
	clusterInfo, err := c.getSyncedCluster(server)
	if err != nil {
		return err
	}
	clusterInfo.IterateHierarchyV2(keys, func(resource *clustercache.Resource, namespaceResources map[kube.ResourceKey]*clustercache.Resource) bool {
		return action(asResourceNode(resource, namespaceResources), getApp(resource, namespaceResources))
	})
	return nil
}

func (c *liveStateCache) GetNamespaceTopLevelResources(server *appv1.Cluster, namespace string) (map[kube.ResourceKey]appv1.ResourceNode, error) {
	clusterInfo, err := c.getSyncedCluster(server)
	if err != nil {
		return nil, err
	}
	resources := clusterInfo.FindResources(namespace, clustercache.TopLevelResource)

	// Top-level resources have no owners, so asResourceNode has no parents to look up.
	res := make(map[kube.ResourceKey]appv1.ResourceNode, len(resources))
	for k, r := range resources {
		res[k] = asResourceNode(r, nil)
	}
	return res, nil
}

// 核心方法：GetManagedLiveObjs
// 职责：在目标集群缓存中查找与 targetObjs（应用期望清单）对应的 live 资源对象，是 diff/同步计算“期望 vs 实际”差异的入口。
// 关键点：isManaged 回调会在 ClusterCache 持有其缓存锁期间对每个候选资源执行，所以只做轻量比较：
// 用 a.InstanceName(controller 命名空间) 与资源预计算好的 ResourceInfo.AppName 比较，判断该 live 资源是否归属当前应用实例
// （同名 Application 在不同命名空间中的实例名不同）。
// [学习思考] ⑤ 归属判断依赖 populateResourceInfoHandler 在建连/更新时按 tracking 方式预先算好的 AppName，且回调运行在缓存锁内。
// 如果用户修改了 tracking 方式或 application instance label，已有缓存里的 AppName 何时才会更新？这期间 GetManagedLiveObjs 会不会误判？
// 提示：追踪 cacheSettings.trackingMethod / appInstanceLabelKey 的变化如何经 applyCacheSettings → invalidate 生效。
func (c *liveStateCache) GetManagedLiveObjs(destCluster *appv1.Cluster, a *appv1.Application, targetObjs []*unstructured.Unstructured) (map[kube.ResourceKey]*unstructured.Unstructured, error) {
	clusterInfo, err := c.getSyncedCluster(destCluster)
	if err != nil {
		return nil, fmt.Errorf("failed to get cluster info for %q: %w", destCluster.Server, err)
	}
	// isManaged runs for every cached resource under the cache lock.
	instanceName := a.InstanceName(c.settingsMgr.GetNamespace())
	return clusterInfo.GetManagedLiveObjs(targetObjs, func(r *clustercache.Resource) bool {
		return resInfo(r).AppName == instanceName
	})
}

func (c *liveStateCache) GetVersionsInfo(server *appv1.Cluster) (string, []kube.APIResourceInfo, error) {
	clusterInfo, err := c.getSyncedCluster(server)
	if err != nil {
		return "", nil, fmt.Errorf("failed to get cluster info for %q: %w", server.Server, err)
	}
	return clusterInfo.GetServerVersion(), clusterInfo.GetAPIResources(), nil
}

// 核心方法：handleResourceUpdated / appsToNotify / appsManagingCRD
// 职责：作为每个 ClusterCache 的 OnResourceUpdated 回调，把底层资源增删改事件转换为“哪些 Application 需要重新入队”。
// 处理链路：
//
//	1）从 newRes/oldRes 中取 ObjectReference（删除事件只有 oldRes，新增事件只有 newRes）；
//	2）开启 ignoreResourceUpdates 且新旧资源都存在时，skipResourceUpdate 依据 ResourceInfo（信息、镜像、健康、网络、manifest 哈希）
//	   过滤掉对应用无影响的热更新（如仅 status/annotation 抖动），避免无意义的重复比对；
//	3）appsToNotify 分别从新旧资源解析所属应用：根节点优先标记为 true；解析不到应用且变更对象是 CRD 时，
//	   通过 appInformer 的 ManagedCRDIndex 按 CRD 名反查所有在被管资源中列出该 CRD 的应用（再校验 destination server）；
//	4）调用注入的 onObjectUpdated 回调，由上层把应用加入刷新队列。
//
// [学习思考] ⑥ 同一个应用可能因 newRes/oldRes（例如 ownerReferences 变化）或 CRD 反查被多次命中，但最终只是入队一次；
// 真正要担心的是反向问题：哪些资源变更会“无主”而无人被通知？如果 CRD 变更解析出了应用但 server 写法不一致（末尾斜杠、名称 vs URL），
// 会造成什么后果？提示：看 appsToNotify 为空且非 CRD 的分支，以及 appsManagingCRD 里的 TrimRight 和 server 比较逻辑。
func (c *liveStateCache) handleResourceUpdated(server string, newRes *clustercache.Resource, oldRes *clustercache.Resource, namespaceResources map[kube.ResourceKey]*clustercache.Resource) {
	var ref corev1.ObjectReference
	if newRes != nil {
		ref = newRes.Ref
	} else {
		ref = oldRes.Ref
	}

	c.lock.RLock()
	cacheSettings := c.cacheSettings
	c.lock.RUnlock()

	if cacheSettings.ignoreResourceUpdatesEnabled && oldRes != nil && newRes != nil && skipResourceUpdate(resInfo(oldRes), resInfo(newRes)) {
		// Additional check for debug level so we don't need to evaluate the
		// format string in case of non-debug scenarios
		if log.GetLevel() >= log.DebugLevel {
			namespace := ref.Namespace
			if ref.Namespace == "" {
				namespace = "(cluster-scoped)"
			}
			log.WithFields(log.Fields{
				"server":      server,
				"namespace":   namespace,
				"name":        ref.Name,
				"api-version": ref.APIVersion,
				"kind":        ref.Kind,
			}).Debug("Ignoring change of object because none of the watched resource fields have changed")
		}
		return
	}

	c.onObjectUpdated(c.appsToNotify(server, ref, newRes, oldRes, namespaceResources), ref)
}

func (c *liveStateCache) appsToNotify(server string, ref corev1.ObjectReference, newRes, oldRes *clustercache.Resource, namespaceResources map[kube.ResourceKey]*clustercache.Resource) map[string]bool {
	toNotify := make(map[string]bool)
	for _, r := range []*clustercache.Resource{newRes, oldRes} {
		if r == nil {
			continue
		}
		app := getApp(r, namespaceResources)
		if app == "" || skipAppRequeuing(r.ResourceKey()) {
			continue
		}
		toNotify[app] = isRootAppNode(r) || toNotify[app]
	}
	if len(toNotify) == 0 && kube.IsCRDGroupVersionKind(ref.GroupVersionKind()) {
		for _, app := range c.appsManagingCRD(server, ref.Name) {
			toNotify[app] = true
		}
	}
	return toNotify
}

func (c *liveStateCache) appsManagingCRD(server string, crdName string) []string {
	if c.appInformer == nil {
		return nil
	}
	objs, err := c.appInformer.GetIndexer().ByIndex(ManagedCRDIndex, crdName)
	if err != nil {
		log.Warnf("Failed to look up applications managing CRD %q: %v", crdName, err)
		return nil
	}
	server = strings.TrimRight(server, "/")
	var apps []string
	for _, obj := range objs {
		app, ok := obj.(*appv1.Application)
		if !ok {
			continue
		}
		destServer, err := argo.GetDestinationServer(context.Background(), app.Spec.Destination, c.db)
		if err != nil {
			log.Debugf("Failed to get destination server of application %q: %v", app.QualifiedName(), err)
			continue
		}
		if destServer == server {
			apps = append(apps, app.QualifiedName())
		}
	}
	return apps
}

func (c *liveStateCache) isClusterHasApps(apps []any, cluster *appv1.Cluster) bool {
	for _, obj := range apps {
		app, ok := obj.(*appv1.Application)
		if !ok {
			continue
		}
		destCluster, err := argo.GetDestinationCluster(context.Background(), app.Spec.Destination, c.db)
		if err != nil {
			log.Warnf("Failed to get destination cluster: %v", err)
			continue
		}
		if destCluster.Server == cluster.Server {
			return true
		}
	}
	return false
}

func (c *liveStateCache) watchSettings(ctx context.Context) {
	updateCh := make(chan *settings.ArgoCDSettings, 1)
	c.settingsMgr.Subscribe(updateCh)

	done := false
	for !done {
		select {
		case <-updateCh:
			nextCacheSettings, err := c.loadCacheSettings()
			if err != nil {
				log.Warnf("Failed to read updated settings: %v", err)
				continue
			}

			c.applyCacheSettings(*nextCacheSettings)
		case <-ctx.Done():
			done = true
		}
	}
	log.Info("shutting down settings watch")
	c.settingsMgr.Unsubscribe(updateCh)
	close(updateCh)
}

func (c *liveStateCache) Init() error {
	cacheSettings, err := c.loadCacheSettings()
	if err != nil {
		return fmt.Errorf("error loading cache settings: %w", err)
	}
	c.cacheSettings = *cacheSettings
	return nil
}

// 核心方法：Run / handleAddEvent / handleModEvent / handleDeleteEvent
// 职责：liveStateCache 的生命周期驱动与按分片维护集群缓存。
//   - Run：启动 watchSettings 协程订阅 settings 变化；用 RetryUntilSucceed 持续调用 db.WatchClusters 监听集群增删改事件；
//     ctx 结束后对全部缓存执行一次 invalidate。
//   - handleAddEvent：先把集群登记进 clusterSharding，再判断是否属于本分片；本分片负责且尚无缓存时按需预热
//     （只有存在指向该集群的 Application 才异步 getSyncedCluster，避免为闲置集群白白 list/watch）。
//   - handleModEvent：若集群已漂移出本分片，则 Invalidate 并删除缓存；若 Config / Namespaces / ClusterResources 变化，
//     或 RefreshRequestedAt 晚于上次缓存同步时间，则组装 UpdateSettings 调用 Invalidate、重置 hosts 并异步 EnsureSynced；
//     原本不在缓存中但新进入本分片的集群按需预热。
//   - handleDeleteEvent：从分片与缓存表移除并 Invalidate 释放 watch。
//
// 安全/扩展不变量：分片过滤保证同一集群只由负责它的 controller 副本持有一份 watch/cache，避免重复 list/watch 压垮 kube-apiserver；
// 所有 Invalidate 都在释放 c.lock 之后执行，且 Invalidate 后可立即被下次读请求重新触发 EnsureSynced，状态机无需显式“已断开”标记。
// Run watches for resource changes annotated with application label on all registered clusters and schedule corresponding app refresh.
func (c *liveStateCache) Run(ctx context.Context) error {
	go c.watchSettings(ctx)

	kube.RetryUntilSucceed(ctx, clustercache.ClusterRetryTimeout, "watch clusters", logutils.NewLogrusLogger(logutils.NewWithCurrentConfig()), func() error {
		return c.db.WatchClusters(ctx, c.handleAddEvent, c.handleModEvent, c.handleDeleteEvent)
	})

	<-ctx.Done()
	c.invalidate(c.cacheSettings, false)
	return nil
}

func (c *liveStateCache) canHandleCluster(cluster *appv1.Cluster) bool {
	return c.clusterSharding.IsManagedCluster(cluster)
}

func (c *liveStateCache) handleAddEvent(cluster *appv1.Cluster) {
	c.clusterSharding.Add(cluster)
	if !c.canHandleCluster(cluster) {
		log.Infof("Ignoring cluster %s", cluster.Server)
		return
	}
	c.lock.Lock()
	_, ok := c.clusters[cluster.Server]
	c.lock.Unlock()
	if !ok {
		c.warmUpClusterCacheIfHasApps(cluster)
	}
}

func (c *liveStateCache) warmUpClusterCacheIfHasApps(cluster *appv1.Cluster) {
	log.Debugf("Checking if cluster %s has apps, appInformer set: %t", cluster.Server, c.appInformer != nil)
	if c.appInformer == nil {
		log.Warn("Cannot get a cluster appInformer. Cache may not be started this time")
		return
	}
	if c.isClusterHasApps(c.appInformer.GetStore().List(), cluster) {
		go func() {
			_, _ = c.getSyncedCluster(cluster)
		}()
	}
}

func (c *liveStateCache) handleModEvent(oldCluster *appv1.Cluster, newCluster *appv1.Cluster) {
	c.clusterSharding.Update(oldCluster, newCluster)
	c.lock.Lock()
	cluster, ok := c.clusters[newCluster.Server]
	c.lock.Unlock()
	if ok {
		if !c.canHandleCluster(newCluster) {
			cluster.Invalidate()
			c.lock.Lock()
			delete(c.clusters, newCluster.Server)
			delete(c.hosts, newCluster.Server)
			c.lock.Unlock()
			return
		}

		var updateSettings []clustercache.UpdateSettingsFunc
		if !reflect.DeepEqual(oldCluster.Config, newCluster.Config) {
			newClusterRESTConfig, err := clusterCacheRESTConfig(newCluster)
			if err != nil {
				c.dropClusterCache(newCluster.Server, cluster, err)
				return
			}
			updateSettings = append(updateSettings, clustercache.SetConfig(newClusterRESTConfig))
		}
		if !reflect.DeepEqual(oldCluster.Namespaces, newCluster.Namespaces) {
			updateSettings = append(updateSettings, clustercache.SetNamespaces(newCluster.Namespaces))
		}
		if !reflect.DeepEqual(oldCluster.ClusterResources, newCluster.ClusterResources) {
			updateSettings = append(updateSettings, clustercache.SetClusterResources(newCluster.ClusterResources))
		}
		forceInvalidate := false
		if newCluster.RefreshRequestedAt != nil &&
			cluster.GetClusterInfo().LastCacheSyncTime != nil &&
			cluster.GetClusterInfo().LastCacheSyncTime.Before(newCluster.RefreshRequestedAt.Time) {
			forceInvalidate = true
		}

		if len(updateSettings) > 0 || forceInvalidate {
			cluster.Invalidate(updateSettings...)
			c.lock.Lock()
			if _, ok := c.hosts[newCluster.Server]; ok {
				c.hosts[newCluster.Server] = &clusterHostsEntry{}
			}
			c.lock.Unlock()
			go func() {
				// warm up cluster cache
				_ = cluster.EnsureSynced()
			}()
		}
	} else if c.canHandleCluster(newCluster) {
		c.warmUpClusterCacheIfHasApps(newCluster)
	}
}

func (c *liveStateCache) handleDeleteEvent(clusterServer string) {
	c.lock.RLock()
	c.clusterSharding.Delete(clusterServer)
	cluster, ok := c.clusters[clusterServer]
	c.lock.RUnlock()
	if ok {
		cluster.Invalidate()
		c.lock.Lock()
		delete(c.clusters, clusterServer)
		delete(c.hosts, clusterServer)
		c.lock.Unlock()
	}
}

func (c *liveStateCache) GetClustersInfo() []clustercache.ClusterInfo {
	clusters := make(map[string]clustercache.ClusterCache)
	c.lock.RLock()
	for k := range c.clusters {
		clusters[k] = c.clusters[k]
	}
	c.lock.RUnlock()

	res := make([]clustercache.ClusterInfo, 0)
	for server, c := range clusters {
		info := c.GetClusterInfo()
		info.Server = server
		res = append(res, info)
	}
	return res
}

func (c *liveStateCache) GetClusterCache(server *appv1.Cluster) (clustercache.ClusterCache, error) {
	return c.getSyncedCluster(server)
}

// UpdateShard will update the shard of ClusterSharding when the shard has changed.
func (c *liveStateCache) UpdateShard(shard int) bool {
	return c.clusterSharding.UpdateShard(shard)
}
