package health

// 【文件导读】
// 1）定位：本文件是 gitops-engine 内置的 Kubernetes 资源健康评估入口（学习阶段 3C），
//    服务于主链路 A/B 的底层健康判断：controller 在每次比对/同步时调用这里的逻辑，
//    把单个资源的评估结果汇总成 Application 的 Health 状态，并决定 Sync Wave 是否继续推进。
// 2）核心速览：
//    - HealthStatusCode / HealthStatus：健康状态枚举与评估结果载体；
//    - HealthOverride：外部自定义健康检查扩展点（如 Lua 脚本、团队自定义规则）；
//    - IsWorse：按健康程度排序比较，用于汇总时“取最差状态”；
//    - pendingDeletionHealth：删除中（Terminating）资源的统一兜底处理；
//    - GetResourceHealth：单个资源的健康评估主入口（优先 override，其次内置检查，最后兜底）；
//    - GetHealthCheckFunc：按 GVK 分发到 Deployment/StatefulSet/ReplicaSet/DaemonSet/
//      Job/Pod/Service/Ingress/PVC/HPA/APIService/Argo Workflow 等具体检查函数。
// 3）上下游关系：
//    上游：controller 的状态比对与健康汇总（如 gitops-engine/pkg/sync、controller 层 health 汇总）、
//    Argo CD 的 Lua 健康检查通过 HealthOverride 接入；
//    下游：同目录下各资源的 health_*.go 具体判断函数，以及 pkg/sync/hook（判断 hook finalizer）
//    与 pkg/utils/kube（Kind 常量）。
// 4）建议阅读顺序：先看 HealthStatusCode/HealthStatus 与 healthOrder，再看 GetResourceHealth
//    的优先级与删除兜底，最后看 GetHealthCheckFunc 的分发表，按需跳读对应 health_*.go。
import (
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/sync/hook"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/utils/kube"
)

// 【中文导读】HealthStatusCode 是资源健康的有限状态枚举：
// Unknown（评估失败，状态未知）、Progressing（尚未健康但仍有希望达成）、Healthy（健康）、
// Suspended（被挂起/暂停，如 suspend 的 CronJob）、Degraded（失败或超时无法恢复）、
// Missing（集群内缺失该资源）。这些字符串值会直接暴露到 Application CR 的 status.health.status，
// 属于对外契约，不可随意改值。
// [学习思考] Healthy 与 Suspended 都被视为“可接受”，但二者语义完全不同；在汇总 Application 健康时，
// 如果一个资源是 Suspended、另一个是 Progressing，为什么 healthOrder 把 Suspended 排在 Progressing 之前？
// 提示：结合“取最差状态”的汇总规则和 Sync Wave 推进条件思考。
//
// Represents resource health status
// +enum
type HealthStatusCode string

const (
	// Indicates that health assessment failed and actual health status is unknown
	HealthStatusUnknown HealthStatusCode = "Unknown"
	// Progressing health status means that resource is not healthy but still have a chance to reach healthy state
	HealthStatusProgressing HealthStatusCode = "Progressing"
	// Resource is 100% healthy
	HealthStatusHealthy HealthStatusCode = "Healthy"
	// Assigned to resources that are suspended or paused. The typical example is a
	// [suspended](https://kubernetes.io/docs/tasks/job/automated-tasks-with-cron-jobs/#suspend) CronJob.
	HealthStatusSuspended HealthStatusCode = "Suspended"
	// Degrade status is used if resource status indicates failure or resource could not reach healthy state
	// within some timeout.
	HealthStatusDegraded HealthStatusCode = "Degraded"
	// Indicates that resource is missing in the cluster.
	HealthStatusMissing HealthStatusCode = "Missing"
)

// 【中文导读】HealthOverride 是健康评估的扩展点：实现方可以对任意资源返回自定义 *HealthStatus。
// 在 GetResourceHealth 中它优先级高于所有内置检查；返回 (nil, nil) 表示“不接管”，
// 从而回退到内置的 GetHealthCheckFunc 逻辑（Argo CD 的 Lua 健康检查即通过此接口接入）。
// [学习思考] 自定义健康脚本若返回 error，GetResourceHealth 会把状态置为 Unknown 并返回错误；
// 若返回 (nil, nil) 则回退内置检查。设计上为什么用“nil 表示不接管”而不是增加一个 bool 返回值？
// 提示：考虑 Lua 脚本按 GVK 局部覆写、其余资源仍走内置逻辑的场景，以及接口的向后兼容。
//
// Implements custom health assessment that overrides built-in assessment
type HealthOverride interface {
	GetResourceHealth(obj *unstructured.Unstructured) (*HealthStatus, error)
}

// 【中文导读】HealthStatus 是单资源健康评估结果：Status 为最终状态码，Message 为面向用户的说明。
// DeletionMessage 仅供自定义 Lua 检查在资源删除中覆写默认的 “Pending deletion” 文案，
// 会在 pendingDeletionHealth 中转成 Message，不会原样透出给最终调用方。
// Holds health assessment results
type HealthStatus struct {
	Status  HealthStatusCode `json:"status,omitempty"`
	Message string           `json:"message,omitempty"`
	// DeletionMessage is set by custom Lua health checks to override the default
	// terminating-resource message. It is not exposed on the final health result returned to callers.
	DeletionMessage string `json:"deletionMessage,omitempty"`
}

// 【中文导读】healthOrder 定义了从“最健康”到“最不健康”的全序，是状态汇总（取最差）的唯一依据；
// IsWorse 比较两个状态码的严重程度，未知状态码默认落到索引 0（视为最好），调用方需保证传入合法枚举。
// healthOrder is a list of health codes in order of most healthy to least healthy
var healthOrder = []HealthStatusCode{
	HealthStatusHealthy,
	HealthStatusSuspended,
	HealthStatusProgressing,
	HealthStatusMissing,
	HealthStatusDegraded,
	HealthStatusUnknown,
}

// IsWorse returns whether or not the new health status code is a worse condition than the current
func IsWorse(current, new HealthStatusCode) bool {
	currentIndex := 0
	newIndex := 0
	for i, code := range healthOrder {
		if current == code {
			currentIndex = i
		}
		if new == code {
			newIndex = i
		}
	}
	return newIndex > currentIndex
}

// 【中文导读】pendingDeletionHealth 统一处理删除中的资源（DeletionTimestamp 非空）：
// 1）带 Argo CD hook finalizer 的资源返回 nil，交给调用方按正常逻辑判断（避免把正在执行 PreDelete hook 的资源误判为删除中）；
// 2）若健康检查返回了 DeletionMessage，则以该 Message 和原 Status 覆写（自定义脚本接管删除中文案）；
// 3）否则兜底返回 Progressing / “Pending deletion”（若存在其他 finalizer 则把它们列进 Message，便于定位卡住原因）。
// 非删除中或带有 hook finalizer 时返回 nil，表示“不干预”。
// pendingDeletionHealth returns health for terminating resources that are not blocked on the
// Argo CD hook finalizer. When health sets DeletionMessage, the check has opted in to custom
// deletion handling and its status and DeletionMessage are used. Otherwise the default is
// Progressing / Pending deletion. Returns nil when the resource is not terminating or when
// the hook finalizer is present.
func pendingDeletionHealth(obj *unstructured.Unstructured, health *HealthStatus) *HealthStatus {
	if obj.GetDeletionTimestamp() == nil || hook.HasHookFinalizer(obj) {
		return nil
	}
	if health != nil && health.DeletionMessage != "" {
		// Health script overrides the default terminating health.
		return &HealthStatus{
			Status:  health.Status,
			Message: health.DeletionMessage,
		}
	}
	// Fall back to default.
	msg := "Pending deletion"
	if finalizers := obj.GetFinalizers(); len(finalizers) > 0 {
		msg = "Pending deletion; blocked by finalizers: " + strings.Join(finalizers, ", ")
	}
	return &HealthStatus{
		Status:  HealthStatusProgressing,
		Message: msg,
	}
}

// 【中文导读】GetResourceHealth 是单资源健康评估主入口，优先级为：
// 1）healthOverride 非空且返回非 nil 结果 → 采用自定义结果（但删除中的资源仍会经过 pendingDeletionHealth 覆写）；
// 2）否则按 GVK 查内置检查函数（GetHealthCheckFunc），命中则执行并同样经过删除兜底；
// 3）两者都不适用时，仅对删除中资源返回 "Pending deletion"，其他返回 (nil, nil) 表示无健康判断。
// 任一检查返回 error 时，会构造 Unknown 状态并把错误文本作为 Message 返回。
// [学习思考] 当自定义 override 返回 error 时状态变为 Unknown，但当内置检查返回 error 时直接透传 error；
// 为什么 override 的错误要被包装成 "failed to get resource health for ns/name" 并额外返回错误？
// 提示：考虑调用方既需要用 status 展示原因、又需要区分“评估脚本题故障”与“资源缺失/待删除”的语义。
//
// GetResourceHealth returns the health of a k8s resource
func GetResourceHealth(obj *unstructured.Unstructured, healthOverride HealthOverride) (health *HealthStatus, err error) {
	if healthOverride != nil {
		health, err := healthOverride.GetResourceHealth(obj)
		if err != nil {
			health = &HealthStatus{
				Status:  HealthStatusUnknown,
				Message: err.Error(),
			}
			return health, fmt.Errorf("failed to get resource health for %s/%s: %w", obj.GetNamespace(), obj.GetName(), err)
		}
		if health != nil {
			if deletionHealth := pendingDeletionHealth(obj, health); deletionHealth != nil {
				return deletionHealth, nil
			}
			return health, nil
		}
	}

	if healthCheck := GetHealthCheckFunc(obj.GroupVersionKind()); healthCheck != nil {
		if health, err = healthCheck(obj); err != nil {
			health = &HealthStatus{
				Status:  HealthStatusUnknown,
				Message: err.Error(),
			}
			return health, err
		}
		if deletionHealth := pendingDeletionHealth(obj, health); deletionHealth != nil {
			return deletionHealth, err
		}
		return health, err
	}

	// No health check matched. Preserve the historical "Pending deletion" behavior for terminating resources.
	if deletionHealth := pendingDeletionHealth(obj, nil); deletionHealth != nil {
		return deletionHealth, nil
	}
	return health, err
}

// 【中文导读】GetHealthCheckFunc 按 GVK 分发表：先从 GVK.Group 粗筛，再按 Kind 精匹配，
// 返回对应的检查函数；未命中返回 nil，由 GetResourceHealth 走无检查/删除兜底分支。
// 注意：Ingress 同时兼容 networking.k8s.io 与历史 extensions 组，核心组（Group 为空）覆盖
// Service/PVC/Pod，batch 覆盖 Job，autoscaling 覆盖 HPA；注意 apps 下的 StatefulSet/DaemonSet
// 等检查细节在各 health_*.go 文件中。
// [学习思考] 这里只按 Group+Kind 分发、完全忽略 Version（例如 apps/v1 与旧版 API 共用同一检查），
// 且把 Service/Pod/PVC 放在 Group=="" 分支下；如果未来集群出现自定义 CRD 与内置资源同名 Kind，
// 该分发策略会产生什么风险？扩展自定义 CRD 健康检查应优先走 HealthOverride 还是扩展这张表？
// 提示：考虑 CRD 所属 Group 的隔离性、扩展点解耦与 Argo CD 版本升级兼容性。
//
// GetHealthCheckFunc returns built-in health check function or nil if health check is not supported
func GetHealthCheckFunc(gvk schema.GroupVersionKind) func(obj *unstructured.Unstructured) (*HealthStatus, error) {
	switch gvk.Group {
	case "apps":
		switch gvk.Kind {
		case kube.DeploymentKind:
			return getDeploymentHealth
		case kube.StatefulSetKind:
			return getStatefulSetHealth
		case kube.ReplicaSetKind:
			return getReplicaSetHealth
		case kube.DaemonSetKind:
			return getDaemonSetHealth
		}
	case "extensions":
		if gvk.Kind == kube.IngressKind {
			return getIngressHealth
		}
	case "argoproj.io":
		if gvk.Kind == "Workflow" {
			return getArgoWorkflowHealth
		}
	case "apiregistration.k8s.io":
		if gvk.Kind == kube.APIServiceKind {
			return getAPIServiceHealth
		}
	case "networking.k8s.io":
		if gvk.Kind == kube.IngressKind {
			return getIngressHealth
		}
	case "":
		switch gvk.Kind {
		case kube.ServiceKind:
			return getServiceHealth
		case kube.PersistentVolumeClaimKind:
			return getPVCHealth
		case kube.PodKind:
			return getPodHealth
		}
	case "batch":
		if gvk.Kind == kube.JobKind {
			return getJobHealth
		}
	case "autoscaling":
		if gvk.Kind == kube.HorizontalPodAutoscalerKind {
			return getHPAHealth
		}
	}
	return nil
}
