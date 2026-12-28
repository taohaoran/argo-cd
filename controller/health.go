package controller

// 【文件导读】
// 1）架构定位：本文件属于 Argo CD 3.8.0 应用控制器（controller）中的“阶段 3B：Application 聚合健康状态计算”，
//    对应主链路 A：在完成资源比对之后，将每个受管资源的单资源健康状态聚合为应用整体 HealthStatus，
//    并在单资源健康评估中集成 Lua 自定义健康脚本（health.lua）的 override。
// 2）核心入口速览：
//    - setApplicationHealth：逐资源评估健康、应用忽略/排除策略（hook、ignore 注解、自引用应用、子 Application 的 Missing/Unknown），
//      按严重级别 Degraded > Missing > Progressing > Suspended > Healthy 聚合出应用整体状态，并回写每个资源的 Health 字段。
//    - formatHealthCauses：把导致当前聚合状态的关键资源（截断至 maxHealthCausesShown 条）格式化为事件/日志可读的原因文案。
//    - maxHealthCausesShown：原因文案中最多展示的资源数量上限。
// 3）上下游关系：上游由 controller 的比对/同步流程（如应用状态刷新逻辑）传入 resources、statuses、resourceOverrides 与 app；
//    内部调用 gitops-engine 的 health.GetResourceHealth / health.IsWorse 完成单资源与聚合判断，调用 lua.ResourceHealthOverrides
//    解析资源级 Lua 健康覆盖，调用 hookutil/ignore 做资源排除；结果返回给上游写入 app.Status.Health 与 app.Status.ResourceHealthSource。
// 4）阅读建议：先读 setApplicationHealth，抓住“排除 → 单资源评估（含 Lua override）→ 聚合与原因收集 → 资源 Health 回写”四段流程，
//    再读 formatHealthCauses 理解原因摘要的截断策略。

import (
	"fmt"
	"strings"

	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/health"
	hookutil "github.com/argoproj/argo-cd/gitops-engine/v3/pkg/sync/hook"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/sync/ignore"
	kubeutil "github.com/argoproj/argo-cd/gitops-engine/v3/pkg/utils/kube"
	log "github.com/sirupsen/logrus"

	"github.com/argoproj/argo-cd/v3/common"
	"github.com/argoproj/argo-cd/v3/pkg/apis/application"
	appv1 "github.com/argoproj/argo-cd/v3/pkg/apis/application/v1alpha1"
	applog "github.com/argoproj/argo-cd/v3/util/app/log"
	"github.com/argoproj/argo-cd/v3/util/lua"
)

// maxHealthCausesShown bounds how many causes are rendered in events/logs to keep them readable.
const maxHealthCausesShown = 3

// 核心函数：setApplicationHealth
// 职责：遍历本次比对涉及的全部受管资源，结合排除规则评估单资源健康，聚合成应用整体健康状态并输出原因摘要。
// 关键参数：
//   - resources / statuses：同一资源集合按索引一一对应（statuses[i].Health 在此处被回写），保持二者顺序/长度一致是隐含不变量。
//   - resourceOverrides：资源级覆盖配置，其中 health.lua 通过 lua.ResourceHealthOverrides 注入单资源评估。
//   - app：当前应用，用于自引用判断与日志上下文；persistResourceHealth 决定是否内联持久化资源健康。
// 返回值：聚合后的 HealthStatusCode、导致该状态的原因文案（由 formatHealthCauses 生成）、以及首个健康评估错误（多错误时汇总计数）。
// 聚合规则与安全边界：
//   - 跳过 hook、带 ignore 注解的资源、自身引用的 Application；无 live 对象的资源默认 Missing，但不拉低父应用状态（交由 OutOfSync 表达）。
//   - 子 Application 的 Missing/Unknown 不影响父应用；若期望有资源但完全没有 live 资源，整体降级为 Missing。
//   - 严重级别比较交给 health.IsWorse（Degraded > Missing > Progressing > Suspended > Healthy），同级别非 Healthy 资源追加为原因。
// 无状态、无锁：纯函数式聚合，不修改资源对象本身，只写回 statuses 元素的 Health 指针并读取 app.Status.ResourceHealthSource。
// [学习思考] ① 为什么“live 为 nil 的 Missing 资源”和“子 Application 的 Missing/Unknown”要被排除在聚合之外？如果去掉这两条 continue，
// 在应用首次创建、资源尚未同步或子应用尚未部署完成时，整体健康状态会出现怎样的抖动与误报？
// 提示：从 OutOfSync 与 Health 的职责分工、父应用对子应用的依赖语义来对比。
// [学习思考] ② resourceOverrides 的 Lua 健康脚本在每次循环中都会解析一次；如果多个资源共享同一 override，这种设计在扩展性、
// 缓存失效与脚本热更新一致性上有什么权衡？若引入按 override 键缓存，最需要保证什么失效语义？
// 提示：考虑 override 来自 Application/AppProject 配置变更，以及 Lua 脚本执行的成本与可观测性。
// [学习思考] ③ statuses[i].Health 按切片下标与 resources 对齐写入，若调用方传入的 resources 与 statuses 长度不一致或顺序错位，
// 会产生什么后果？为什么这里依赖调用方保证顺序，而不是按资源 UID/引用建立映射？
// 提示：结合 managedResource 与 ResourceStatus 的构造来源以及并发刷新场景思考。
// setApplicationHealth updates the health statuses of all resources performed in the comparison.
// It returns the aggregated application health status along with the resources that caused that status.
func setApplicationHealth(resources []managedResource, statuses []appv1.ResourceStatus, resourceOverrides map[string]appv1.ResourceOverride, app *appv1.Application, persistResourceHealth bool) (health.HealthStatusCode, string, error) {
	var savedErr error
	var errCount uint
	var containsResources, containsLiveResources bool
	var causes []managedResource

	appHealthStatus := health.HealthStatusHealthy
	for i, res := range resources {
		if res.Target != nil && hookutil.Skip(res.Target) {
			continue
		}
		if res.Live != nil && (hookutil.IsHook(res.Live) || ignore.Ignore(res.Live)) {
			continue
		}

		// Contains actual resources that are not hooks
		containsResources = true
		if res.Live != nil {
			containsLiveResources = true
		}

		// Do not aggregate the health of the resource if the annotation to ignore health check is set to true
		if res.Live != nil && res.Live.GetAnnotations() != nil && res.Live.GetAnnotations()[common.AnnotationIgnoreHealthCheck] == "true" {
			continue
		}

		var healthStatus *health.HealthStatus
		var err error
		healthOverrides := lua.ResourceHealthOverrides(resourceOverrides)
		if res.Live == nil {
			healthStatus = &health.HealthStatus{Status: health.HealthStatusMissing}
		} else {
			// App that manages itself should not affect own health
			if isSelfReferencedApp(app, kubeutil.GetObjectRef(res.Live)) {
				continue
			}
			healthStatus, err = health.GetResourceHealth(res.Live, healthOverrides)
			if err != nil && savedErr == nil {
				errCount++
				savedErr = fmt.Errorf("failed to get resource health for %q with name %q in namespace %q: %w", res.Live.GetKind(), res.Live.GetName(), res.Live.GetNamespace(), err)
				// also log so we don't lose the message
				log.WithFields(applog.GetAppLogFields(app)).Warn(savedErr)
			}
		}

		if healthStatus == nil {
			continue
		}

		if persistResourceHealth {
			resHealth := appv1.HealthStatus{Status: healthStatus.Status, Message: healthStatus.Message}
			statuses[i].Health = &resHealth
		} else {
			statuses[i].Health = nil
		}

		// Missing resources should not affect parent app health - the OutOfSync status already indicates resources are missing
		if res.Live == nil && healthStatus.Status == health.HealthStatusMissing {
			continue
		}

		// Missing or Unknown health status of child Argo CD app should not affect parent
		if res.Kind == application.ApplicationKind && res.Group == application.Group && (healthStatus.Status == health.HealthStatusMissing || healthStatus.Status == health.HealthStatusUnknown) {
			continue
		}

		if health.IsWorse(appHealthStatus, healthStatus.Status) {
			appHealthStatus = healthStatus.Status
			causes = []managedResource{res}
		} else if appHealthStatus == healthStatus.Status && appHealthStatus != health.HealthStatusHealthy {
			causes = append(causes, res)
		}
	}

	// If the app is expected to have resources but does not contain any live resources, set the app health to missing
	if containsResources && !containsLiveResources && health.IsWorse(appHealthStatus, health.HealthStatusMissing) {
		appHealthStatus = health.HealthStatusMissing
		causes = nil
	}

	if persistResourceHealth {
		app.Status.ResourceHealthSource = appv1.ResourceHealthLocationInline
	} else {
		app.Status.ResourceHealthSource = appv1.ResourceHealthLocationAppTree
	}
	if savedErr != nil && errCount > 1 {
		savedErr = fmt.Errorf("see application-controller logs for %d other errors; most recent error was: %w", errCount-1, savedErr)
	}
	return appHealthStatus, formatHealthCauses(causes), savedErr
}

// 核心函数：formatHealthCauses
// 职责：将导致应用当前聚合健康状态的资源列表渲染为 "Caused by group/Kind:namespace/name, ..." 的可读摘要，
// 仅保留前 maxHealthCausesShown 条并追加 " and N more"，避免事件/日志过长。
// 关键点：causes 为空返回空串；Group/Namespace 为空时省略前缀；输出顺序依赖调用方收集顺序（首个最差状态资源在前）。
// [学习思考] ④ 原因摘要只取前 N 条且依赖遍历顺序，当多个同级资源同时异常时，运维看到的“原因”是否稳定可复现？
// 如果希望事件文案稳定、便于告警去重，应在收集或排序阶段做什么处理？截断上限放在展示层而非聚合层有何利弊？
// 提示：考虑 resource 遍历顺序来自比对结果、事件更新去重以及日志可读性与完整诊断信息的平衡。
// formatHealthCauses renders a human-readable, truncated summary of the resources that caused
// the application's aggregated health status.
func formatHealthCauses(causes []managedResource) string {
	if len(causes) == 0 {
		return ""
	}
	parts := make([]string, 0, maxHealthCausesShown)
	for i, c := range causes {
		if i >= maxHealthCausesShown {
			break
		}
		gk := c.Kind
		if c.Group != "" {
			gk = c.Group + "/" + c.Kind
		}
		name := c.Name
		if c.Namespace != "" {
			name = c.Namespace + "/" + c.Name
		}
		parts = append(parts, fmt.Sprintf("%s:%s", gk, name))
	}
	summary := strings.Join(parts, ", ")
	if len(causes) > maxHealthCausesShown {
		summary = fmt.Sprintf("%s and %d more", summary, len(causes)-maxHealthCausesShown)
	}
	return "Caused by " + summary
}
