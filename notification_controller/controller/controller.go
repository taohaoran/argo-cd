package controller

// 【文件导读】
//
// 1）定位：本文件属于 Argo CD 3.8.0 通知子系统（阶段 5：Notifications Controller 通知控制器主循环）的启动与装配层，
// 是“事件响应链路”（Watch Application 状态变化 -> 匹配 Trigger/Template -> 发送告警并写回已通知注解防重）在
// notification_controller 二进制中的入口。它本身不实现队列消费与去重逻辑，而是把 Argo CD 侧的 informer、
// 配置来源、项目级订阅合并、跳过规则组装进上游 notifications-engine 的 controller.NotificationController，
// 真正的 Run / processQueueItem / processApp（注解去重、并发 worker、错误重试退避）由 notifications-engine 的
// pkg/controller 实现。
//
// 2）核心速览：
//   - NotificationController 接口：对外只暴露 Init(ctx) 与 Run(ctx, processors)。
//   - notificationController 结构体：持有 notifications-engine 的 ctrl 及 4 个 informer（Application、AppProject、Secret、ConfigMap）。
//   - NewController：装配 informer、API 工厂（api.NewFactory）、SkipProcessing 过滤与 alterDestinations 扩展点。
//   - Init：注册 TLS 证书解析器并启动/等待全部 informer 缓存同步。
//   - Run：把 processor（并发 worker）数量与 ctx 取消信号转交给 notifications-engine。
//   - newInformer / getAppProj / isAppSyncStatusRefreshed / checkAppNotInAdditionalNamespaces：命名空间过滤、AppProject 模板变量解析、同步状态是否“新鲜”的判定。
//
// 3）上下游关系：
//   上游：cmd 侧读取 notification-controller 启动参数后调用 NewController -> Init -> Run；
//   下游：notifications-engine 的 controller.NewController（或多命名空间版 NewControllerWithNamespaceSupport），
//   再由其通过 apiFactory 读取 Secret/ConfigMap 中的 notifiers/templates/triggers/services 配置，
//   通过 argocdService 获取 Application 模板变量并回写 argoCdNotifications 注解。
//
// 4）阅读起点：先看 notificationController 结构与 NewController 的装配流程，再看 Init/Run，
//   最后看 isAppSyncStatusRefreshed 与 alterDestinations 这两个决定“是否发送/发给谁”的关键钩子。
//
// 注：本文件是装配层，Run/processQueueItem/processApp 的队列与重试实现需对照 notifications-engine 源码阅读。

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/argoproj/argo-cd/v3/util/glob"

	"github.com/argoproj/argo-cd/v3/util/notification/k8s"

	service "github.com/argoproj/argo-cd/v3/util/notification/argocd"

	argocert "github.com/argoproj/argo-cd/v3/util/cert"

	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/argoproj/argo-cd/v3/util/notification/settings"

	"github.com/argoproj/notifications-engine/pkg/api"
	"github.com/argoproj/notifications-engine/pkg/controller"
	"github.com/argoproj/notifications-engine/pkg/services"
	"github.com/argoproj/notifications-engine/pkg/subscriptions"
	httputil "github.com/argoproj/notifications-engine/pkg/util/http"
	log "github.com/sirupsen/logrus"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"

	"github.com/argoproj/argo-cd/v3/pkg/apis/application"
)

const (
	resyncPeriod = 60 * time.Second
)

var (
	applications = schema.GroupVersionResource{Group: application.Group, Version: "v1alpha1", Resource: application.ApplicationPlural}
	appProjects  = schema.GroupVersionResource{Group: application.Group, Version: "v1alpha1", Resource: application.AppProjectPlural}
)

func newAppProjClient(client dynamic.Interface, namespace string) dynamic.ResourceInterface {
	resClient := client.Resource(appProjects).Namespace(namespace)
	return resClient
}

// NotificationController 是通知控制器对进程入口暴露的最小生命周期接口：
// Init 负责启动 informer 并阻塞等待缓存同步完成（失败返回错误，避免在缓存未热时消费队列导致误判）；
// Run 以 processors 个并发 worker 驱动 notifications-engine 的主循环，直到 ctx 取消。
// 之所以拆成两段，是因为调用方需要在 Run 之前完成客户端注册与就绪检查。
type NotificationController interface {
	Run(ctx context.Context, processors int)
	Init(ctx context.Context) error
}

// notificationController 是 NotificationController 的实现，也是 Argo CD 与 notifications-engine 之间的适配壳。
// 字段语义：
//   - ctrl：上游 notifications-engine 的控制器，内部持有工作队列（processQueueItem/processApp）、
//     Trigger/Template 匹配、notifiers 投递，以及通过注解回写实现的“已通知去重”；其 Run(processors, stopCh)
//     决定并发 worker 数与优雅退出。
//   - appInformer：Application 的 dynamic informer，既是触发源也是状态读取源（注意 List 侧做了命名空间过滤，Watch 侧没有）。
//   - appProjInformer：AppProject informer，仅监听控制器所在命名空间，用于解析模板变量 appProject 与项目级订阅。
//   - secretInformer / configMapInformer：通知配置来源（notifiers、templates、triggers、services），变更会触发上游配置重载。
//   - namespace：控制器自身命名空间，也是 AppProject 与（默认情况下）通知配置的归属命名空间。
//
// 安全/一致性不变量：informer 缓存对象是共享的，凡需修改必须先 DeepCopy（见 getAppProj）；所有过滤判定都必须在
// 消费队列之前完成，避免对不该通知的 Application 产生副作用（例如写注解）。
//
// [学习思考] 通知控制器选择“基于注解回写 + 队列重试”而不是在内存中记录已发送集合，这对多副本部署下的重复通知
// 与重启后的幂等性分别意味着什么？如果同一 Application 在两次重试之间又发生了新的状态变更，去重键该如何区分？
// 提示：关注 argoCdNotifications 注解的键设计、notifications-engine 的 dedup 逻辑与“状态指纹”思路。
type notificationController struct {
	ctrl              controller.NotificationController
	appInformer       cache.SharedIndexInformer
	appProjInformer   cache.SharedIndexInformer
	secretInformer    cache.SharedIndexInformer
	configMapInformer cache.SharedIndexInformer
	namespace         string
}

// NewController 是通知控制器的装配入口：按参数构造 4 个 informer、生成 notifications-engine 的 API 工厂，
// 并注入三个扩展点后返回适配对象。关键分支：
//   - applicationNamespaces 为空时 appClient 限定在控制器所在命名空间，非空时跨所有命名空间 List，
//     再在 newInformer 的 List 回调中按命名空间列表做一次内存过滤。
//   - selfServiceNotificationEnabled 为 true 时，通知配置（Secret/ConfigMap）读取范围扩到全部命名空间，
//     且使用支持多命名空间的 NewControllerWithNamespaceSupport，允许租户自建 notifier 配置。
//   - WithSkipProcessing：把命名空间校验与“同步状态是否已刷新”合并成队列消费前的准入判定。
//   - WithAlterDestinations：注入 alterDestinations，使 AppProject 级别的订阅注解也参与收件人计算。
//
// [学习思考] SkipProcessing 把“不该发”和“暂不能发（sync 状态未刷新）”放进同一个 bool 返回值，但二者的语义完全不同：
// 前者应永久跳过，后者应在状态刷新后重新判断。结合 notifications-engine 对该回调结果的处理方式，判断这种复用是否
// 会导致事件被永久丢弃或漏发，你会如何用更明确的枚举返回值来区分？
// 提示：思考“返回 false 让引擎继续处理，后续状态变更会再次触发 informer 事件”这一补偿路径是否覆盖所有情况。
func NewController(
	k8sClient kubernetes.Interface,
	client dynamic.Interface,
	argocdService service.Service,
	namespace string,
	applicationNamespaces []string,
	appLabelSelector string,
	registry *controller.MetricsRegistry,
	secretName string,
	configMapName string,
	selfServiceNotificationEnabled bool,
) *notificationController {
	var appClient dynamic.ResourceInterface

	namespaceableAppClient := client.Resource(applications)
	appClient = namespaceableAppClient

	if len(applicationNamespaces) == 0 {
		appClient = namespaceableAppClient.Namespace(namespace)
	}
	appInformer := newInformer(appClient, namespace, applicationNamespaces, appLabelSelector)
	appProjInformer := newInformer(newAppProjClient(client, namespace), namespace, []string{namespace}, "")
	var notificationConfigNamespace string
	if selfServiceNotificationEnabled {
		notificationConfigNamespace = metav1.NamespaceAll
	} else {
		notificationConfigNamespace = namespace
	}
	secretInformer := k8s.NewSecretInformer(k8sClient, notificationConfigNamespace, secretName)
	configMapInformer := k8s.NewConfigMapInformer(k8sClient, notificationConfigNamespace, configMapName)
	// Let the service serve the `appProject` template var from this AppProject
	// informer cache (keyed on the controller namespace) instead of a per-evaluation
	// API GET.
	if argocdService != nil {
		argocdService.SetAppProjectInformer(appProjInformer)
	}
	apiFactory := api.NewFactory(settings.GetFactorySettings(argocdService, secretName, configMapName, selfServiceNotificationEnabled), namespace, secretInformer, configMapInformer)

	res := &notificationController{
		secretInformer:    secretInformer,
		configMapInformer: configMapInformer,
		appInformer:       appInformer,
		appProjInformer:   appProjInformer,
		namespace:         namespace,
	}
	skipProcessingOpt := controller.WithSkipProcessing(func(obj metav1.Object) (bool, string) {
		app, ok := obj.(*unstructured.Unstructured)
		if !ok {
			return false, ""
		}
		if checkAppNotInAdditionalNamespaces(app, namespace, applicationNamespaces) {
			return true, "app is not in one of the application-namespaces, nor the notification controller namespace"
		}
		return !isAppSyncStatusRefreshed(app, log.WithField("app", obj.GetName())), "sync status out of date"
	})
	metricsRegistryOpt := controller.WithMetricsRegistry(registry)
	alterDestinationsOpt := controller.WithAlterDestinations(res.alterDestinations)

	if !selfServiceNotificationEnabled {
		res.ctrl = controller.NewController(namespaceableAppClient, appInformer, apiFactory,
			skipProcessingOpt,
			metricsRegistryOpt,
			alterDestinationsOpt)
	} else {
		res.ctrl = controller.NewControllerWithNamespaceSupport(namespaceableAppClient, appInformer, apiFactory,
			skipProcessingOpt,
			metricsRegistryOpt,
			alterDestinationsOpt)
	}
	return res
}

// Check if app is not in the namespace where the controller is in, and also app is not in one of the applicationNamespaces
// checkAppNotInAdditionalNamespaces 判定 Application 是否“越界”：既不在控制器命名空间，
// 也不匹配 applicationNamespaces（按 glob.REGEXP 正则/通配匹配）。用于 SkipProcessing 的准入过滤，
// 防止跨命名空间误发通知。返回 true 表示该 Application 应被跳过。
// 注意：由于 Watch 侧未按命名空间过滤，事件仍可能到达，因此此处是必要的第二道防线。
func checkAppNotInAdditionalNamespaces(app *unstructured.Unstructured, namespace string, applicationNamespaces []string) bool {
	return namespace != app.GetNamespace() && !glob.MatchStringInList(applicationNamespaces, app.GetNamespace(), glob.REGEXP)
}

// alterDestinations 是 notifications-engine 的收件人扩展点：在引擎根据 Application 自身注解算出 destinations 之后，
// 追加该 Application 所属 AppProject 上的订阅配置（新版 subscriptions 注解与旧版 legacy 注解两套格式兼容）。
// 非 Unstructured 对象或找不到 AppProject 时原样返回，保证不会因缺项目而中断发送流程。
// 注意 destinations 为值类型切片/map 语义时需确认 Merge 的修改是否落在副本上（此处依赖上游传入的引用语义）。
//
// [学习思考] 项目级订阅与 Application 级订阅取并集（Merge），是否存在“租户在 App 上取消订阅但被项目注解再次加回”
// 的权限/预期冲突？如果把合并规则改为“App 级覆盖 Project 级”，对多租户自服务通知（self-service）意味着什么？
// 提示：结合 subscriptions.NewAnnotations 的语义与 GetLegacyDestinations 的兼容目标。
func (c *notificationController) alterDestinations(obj metav1.Object, destinations services.Destinations, cfg api.Config) services.Destinations {
	app, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return destinations
	}

	if proj := getAppProj(app, c.appProjInformer, c.namespace); proj != nil {
		destinations.Merge(subscriptions.NewAnnotations(proj.GetAnnotations()).GetDestinations(cfg.DefaultTriggers, cfg.ServiceDefaultTriggers))
		destinations.Merge(settings.GetLegacyDestinations(proj.GetAnnotations(), cfg.DefaultTriggers, cfg.ServiceDefaultTriggers))
	}
	return destinations
}

// newInformer 构造 Application / AppProject 共用的 dynamic SharedIndexInformer：
//   - resyncPeriod 固定 60s，周期性把缓存对象重新入队，为“sync 状态曾未刷新”的 Application 提供再判定机会；
//   - List 回调里叠加 LabelSelector 并在内存中按 controllerNamespace + applicationNamespaces 过滤返回值；
//   - Watch 回调只设置 LabelSelector，不做命名空间过滤（结果由 SkipProcessing 兜底）；
//   - 仅建立 Namespace 索引，便于按命名空间检索。
func newInformer(resClient dynamic.ResourceInterface, controllerNamespace string, applicationNamespaces []string, selector string) cache.SharedIndexInformer {
	informer := cache.NewSharedIndexInformer(
		&cache.ListWatch{
			ListWithContextFunc: func(ctx context.Context, options metav1.ListOptions) (runtime.Object, error) {
				// We are only interested in apps that exist in namespaces the
				// user wants to be enabled.
				options.LabelSelector = selector
				appList, err := resClient.List(ctx, options)
				if err != nil {
					return nil, fmt.Errorf("failed to list applications: %w", err)
				}
				newItems := []unstructured.Unstructured{}
				for _, res := range appList.Items {
					if controllerNamespace == res.GetNamespace() || glob.MatchStringInList(applicationNamespaces, res.GetNamespace(), glob.REGEXP) {
						newItems = append(newItems, res)
					}
				}
				appList.Items = newItems
				return appList, nil
			},
			WatchFuncWithContext: func(ctx context.Context, options metav1.ListOptions) (watch.Interface, error) {
				options.LabelSelector = selector
				return resClient.Watch(ctx, options)
			},
		},
		&unstructured.Unstructured{},
		resyncPeriod,
		cache.Indexers{
			cache.NamespaceIndex: cache.MetaNamespaceIndexFunc,
		},
	)
	return informer
}

// Init 完成启动前的两项前置工作：
//  1. 把 Argo CD 的 TLS 证书解析器注入 notifications-engine 的 HTTP 工具，使 webhook 等通知目标能信任
//     argocd-tls-certs-cm 中的自定义 CA；
//  2. 并发启动四个 informer 并阻塞等待全部缓存同步（带 ctx 取消），超时/取消返回错误，避免在缓存不全时处理事件。
func (c *notificationController) Init(ctx context.Context) error {
	// resolve certificates using injected "argocd-tls-certs-cm" ConfigMap
	httputil.SetCertResolver(argocert.GetCertificateForConnect)

	go c.appInformer.Run(ctx.Done())
	go c.appProjInformer.Run(ctx.Done())
	go c.secretInformer.Run(ctx.Done())
	go c.configMapInformer.Run(ctx.Done())

	if !cache.WaitForCacheSync(ctx.Done(), c.appInformer.HasSynced, c.appProjInformer.HasSynced, c.secretInformer.HasSynced, c.configMapInformer.HasSynced) {
		return errors.New("timed out waiting for caches to sync")
	}
	return nil
}

// Run 进入通知控制器主循环：把并发 worker 数（processors）与 ctx 的取消通道交给 notifications-engine。
// 引擎内部据此启动多个队列消费协程（processQueueItem -> processApp），实现配置重载、Trigger 求值、
// Template 渲染、notifier 投递与注解去重回写的完整链路；错误重试与退避同样由引擎负责。
//
// [学习思考] 在 processors 并发消费模式下，主循环如何避免“同一 Application 的两次不同事件被并发处理导致注解写回竞争”？
// 若 notices 发送成功但注解回写失败，重试会带来重复告警，这里应更偏向 at-most-once 还是 at-least-once？
// 提示：思考 notifications-engine 队列是否有按对象键去重/串行化，以及 notifier 侧是否可做幂等。
func (c *notificationController) Run(ctx context.Context, processors int) {
	c.ctrl.Run(processors, ctx.Done())
}

// getAppProj 从 informer 缓存中读取 Application 所属的 AppProject 对象（缺失 project 字段时回退为 "default"）。
// 关键点：AppProject 只存在于控制器命名空间，因此缓存键固定为 "<controllerNamespace>/<projName>"，
// 而非 Application 所在命名空间（否则 apps-in-any-namespace 场景会查询失败）；
// 返回前 DeepCopy 并确保 annotations 非 nil，避免修改共享缓存对象造成数据竞争。
func getAppProj(app *unstructured.Unstructured, appProjInformer cache.SharedIndexInformer, controllerNamespace string) *unstructured.Unstructured {
	projName, _, err := unstructured.NestedString(app.Object, "spec", "project")
	if err != nil {
		return nil
	}
	// An empty or absent project means the app belongs to the 'default' project.
	if projName == "" {
		projName = "default"
	}
	// AppProjects live in the controller namespace, and the informer only watches
	// that namespace, so key on it rather than the application's namespace (which
	// misses for apps-in-any-namespace). See argoproj/argo-cd#28137.
	projObj, ok, err := appProjInformer.GetIndexer().GetByKey(fmt.Sprintf("%s/%s", controllerNamespace, projName))
	if !ok || err != nil {
		return nil
	}
	proj, ok := projObj.(*unstructured.Unstructured)
	if !ok {
		return nil
	}
	// Informer cache objects are shared; deep-copy before mutating.
	proj = proj.DeepCopy()
	if proj.GetAnnotations() == nil {
		proj.SetAnnotations(map[string]string{})
	}
	return proj
}

// Checks if the application SyncStatus has been refreshed by Argo CD after an operation has completed
// isAppSyncStatusRefreshed 判断 Application 的 SyncStatus 是否已跟上最近一次操作结果：
// 若处于终止 phase（Failed/Error/Succeeded）且 operationState.finishedAt 晚于 status.reconciledAt 与 observedAt，
// 说明控制器尚未把最新同步结果写回状态，此时返回 false，让通知推迟到状态刷新后的下一次事件再发送，
// 避免告警内容基于过期状态。缺少 operationState / phase / finishedAt 或解析失败时视为可发送（返回 true）。
//
// [学习思考] 该函数用两个时间戳的“晚于”关系推断状态新鲜度，属于启发式判定：时钟偏移、时间戳缺失或
// operationState 被新操作覆盖时会怎样误判？如果要改成基于 generation/observedGeneration 的确定性判定，
// 需要 API 层面补充哪些字段，又会对兼容性造成什么影响？
// 提示：注意 finishedAt 解析失败时返回 false（判为过期）而字段缺失时返回 true（判为新鲜）的不对称处理。
func isAppSyncStatusRefreshed(app *unstructured.Unstructured, logEntry *log.Entry) bool {
	_, ok, err := unstructured.NestedMap(app.Object, "status", "operationState")
	if !ok || err != nil {
		logEntry.Debug("No OperationState found, SyncStatus is assumed to be up-to-date")
		return true
	}

	phase, ok, err := unstructured.NestedString(app.Object, "status", "operationState", "phase")
	if !ok || err != nil {
		logEntry.Debug("No OperationPhase found, SyncStatus is assumed to be up-to-date")
		return true
	}
	switch phase {
	case "Failed", "Error", "Succeeded":
		finishedAtRaw, ok, err := unstructured.NestedString(app.Object, "status", "operationState", "finishedAt")
		if !ok || err != nil {
			logEntry.Debugf("No FinishedAt found for completed phase '%s', SyncStatus is assumed to be out-of-date", phase)
			return false
		}
		finishedAt, err := time.Parse(time.RFC3339, finishedAtRaw)
		if err != nil {
			logEntry.Warnf("Failed to parse FinishedAt '%s'", finishedAtRaw)
			return false
		}
		var reconciledAt, observedAt time.Time
		reconciledAtRaw, ok, err := unstructured.NestedString(app.Object, "status", "reconciledAt")
		if ok && err == nil {
			reconciledAt, _ = time.Parse(time.RFC3339, reconciledAtRaw)
		}
		observedAtRaw, ok, err := unstructured.NestedString(app.Object, "status", "observedAt")
		if ok && err == nil {
			observedAt, _ = time.Parse(time.RFC3339, observedAtRaw)
		}
		if finishedAt.After(reconciledAt) && finishedAt.After(observedAt) {
			logEntry.Debugf("SyncStatus out-of-date (FinishedAt=%v, ReconciledAt=%v, Observed=%v", finishedAt, reconciledAt, observedAt)
			return false
		}
		logEntry.Debugf("SyncStatus up-to-date (FinishedAt=%v, ReconciledAt=%v, Observed=%v", finishedAt, reconciledAt, observedAt)
	default:
		logEntry.Debugf("Found phase '%s', SyncStatus is assumed to be up-to-date", phase)
	}

	return true
}
