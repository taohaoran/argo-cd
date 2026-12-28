package template

// 【文件导读】
// 1. 架构定位：本文件属于 Argo CD 3.8.0 ApplicationSet 控制器的「模板渲染」子包，对应学习阶段 5
//    （ApplicationSet 模板渲染与 Go Template / FastTemplate 引擎），服务于主链路 D：
//    把 Generator 产出的键值参数安全渲染为完整的 Application 对象，并在需要时合并 TemplatePatch。
// 2. 核心入口与函数速览：
//    - GenerateApplications：本包唯一对外主入口，串起「Generator 展开 → 逐参数渲染 → 可选 TemplatePatch → 命名空间强制收敛」。
//    - renderTemplatePatch：渲染 TemplatePatch 字符串并委托 patch.go 的 applyTemplatePatch 做合并。
//    - GetTempApplication：把 ApplicationSetTemplate 适配为 *Application，供 Renderer 递归渲染。
//    - 模板引擎切换（GoTemplate / FastTemplate）、Sprig 函数安全限制、GoTemplateOptions（如 missingkey=error）
//      以及 RenderTemplateParams / RenderTemplateParamsFinal / renderTemplate 的实现均位于
//      applicationset/utils/utils.go 的 Renderer 接口背后，本文件只负责按 Spec.GoTemplate 等开关透传调用。
// 3. 上下游调用关系：
//    上游：applicationset/controllers 的 ApplicationSet Reconciler 调用 GenerateApplications；
//    下游：generators.Transform（把各 Generator 展开为 Template+Params 列表）、
//          utils.Renderer.RenderTemplateParams / Replace（参数模板渲染）、
//          patch.go:applyTemplatePatch（StrategicMergePatch 合并 TemplatePatch，并保护 Spec.Project 不被覆盖）；
//    同级辅助：GetTempApplication。
// 4. 安全不变量：无论 TemplatePatch 如何改写，最终 Application.Namespace 必须强制回写为 ApplicationSet 自身命名空间
//    （维护 appsets-in-any-namespace 的安全边界）；TemplatePatch 不得篡改 Spec.Project（由 applyTemplatePatch 兜底）。
// 5. 建议阅读起点：先读 GenerateApplications 掌握主流程与错误聚合，再读 GetTempApplication、
//    renderTemplatePatch，最后跳转 patch.go 与 applicationset/utils/utils.go 深入模板引擎细节。

import (
	"fmt"

	"sigs.k8s.io/controller-runtime/pkg/client"

	log "github.com/sirupsen/logrus"

	"github.com/argoproj/argo-cd/v3/applicationset/generators"
	"github.com/argoproj/argo-cd/v3/applicationset/utils"

	argov1alpha1 "github.com/argoproj/argo-cd/v3/pkg/apis/application/v1alpha1"
)

// [学习思考] GenerateApplications 通过 applicationSetInfo.Spec.GoTemplate 把引擎选择透传给 Renderer：
// GoTemplate 模式支持 Sprig 函数但需限制危险函数（如 env/expandenv 等可能泄露环境变量）并要求显式 missingkey 策略；
// FastTemplate 模式仅做简单占位符替换、能力弱但性能高且攻击面小。两者在参数含特殊字符（如 {{、$）或嵌套值时的输出语义并不等价。
// 试想：若同一 ApplicationSet 在升级/迁移过程中切换 GoTemplate 开关，已生成 Application 的 diff 会如何变化？是否会触发大规模 OutOfSync 或参数注入？
// 提示：关注 GoTemplateOptions 的 missingkey 行为、Sprig 函数表裁剪位置，以及 TemplatePatch 与主模板共用同一引擎开关的耦合。
//
// GenerateApplications 是 ApplicationSet 模板渲染子包的主入口。
// 职责：遍历 Spec.Generators，经 generators.Transform 展开为「模板 + 参数列表」，再对每个参数集执行：
//  1. GetTempApplication 构造临时 Application 模板；
//  2. renderer.RenderTemplateParams 渲染（内部按 Spec.GoTemplate 选择 Go Template 或 FastTemplate，
//     并受 GoTemplateOptions、Sprig 安全函数白名单约束，同时按 SyncPolicy 决定是否补 resources-finalizer）；
//  3. 若配置了 Spec.TemplatePatch，则单独渲染并 StrategicMergePatch 覆盖到已渲染结果上；
//  4. 强制 app.Namespace = applicationSetInfo.Namespace，守住多命名空间安全边界后追加到结果切片。
// 错误处理：采用「尽力继续」策略——单个生成器失败或单个参数渲染失败仅记录日志并 continue，
// 仅保存第一个错误 firstError 及其对应的 reason（GenerationError 优先于 RenderTemplateParamsError），
// 其余有效参数仍会被产出，属于部分成功语义。
// 返回值：成功渲染的 Application 列表、首个错误对应的 ApplicationSetReasonType、首个 error（无错误时为 nil）。
//
// [学习思考] 此处为何选择「记录首个错误 + continue 产出其余应用」而非 fail-fast？结合 Reconcile 的重试幂等性分析：
// 若部分参数持续渲染失败，status 中 reason 只保留首个错误是否会掩盖后续不同根因？如果 Generator 输出顺序变化，
// firstError 与 res 的先后顺序是否稳定？对这种部分成功结果，上层做 OwnerReference/删除清理时需要注意什么？
// 提示：关注 ApplicationSet 的 status 条件、每次 Reconcile 全量重建的期望状态模型，以及重复应用/孤儿应用的清理逻辑。
func GenerateApplications(logCtx *log.Entry, applicationSetInfo argov1alpha1.ApplicationSet, g map[string]generators.Generator, renderer utils.Renderer, client client.Client) ([]argov1alpha1.Application, argov1alpha1.ApplicationSetReasonType, error) {
	var res []argov1alpha1.Application

	var firstError error
	var applicationSetReason argov1alpha1.ApplicationSetReasonType

	for _, requestedGenerator := range applicationSetInfo.Spec.Generators {
		t, err := generators.Transform(requestedGenerator, g, applicationSetInfo.Spec.Template, &applicationSetInfo, map[string]any{}, client)
		if err != nil {
			logCtx.WithError(err).WithField("generator", requestedGenerator).
				Error("error generating application from params")
			if firstError == nil {
				firstError = err
				applicationSetReason = argov1alpha1.ApplicationSetReasonApplicationParamsGenerationError
			}
			continue
		}

		for _, a := range t {
			tmplApplication := GetTempApplication(a.Template)

			for _, p := range a.Params {
				app, err := renderer.RenderTemplateParams(tmplApplication, applicationSetInfo.Spec.SyncPolicy, p, applicationSetInfo.Spec.GoTemplate, applicationSetInfo.Spec.GoTemplateOptions)
				if err != nil {
					logCtx.WithError(err).WithField("params", a.Params).WithField("generator", requestedGenerator).
						Error("error generating application from params")

					if firstError == nil {
						firstError = err
						applicationSetReason = argov1alpha1.ApplicationSetReasonRenderTemplateParamsError
					}
					continue
				}

				if applicationSetInfo.Spec.TemplatePatch != nil {
					patchedApplication, err := renderTemplatePatch(renderer, app, applicationSetInfo, p)
					if err != nil {
						log.WithError(err).WithField("params", a.Params).WithField("generator", requestedGenerator).
							Error("error generating application from params")

						if firstError == nil {
							firstError = err
							applicationSetReason = argov1alpha1.ApplicationSetReasonRenderTemplateParamsError
						}
						continue
					}

					app = patchedApplication
				}

				// The app's namespace must be the same as the AppSet's namespace to preserve the appsets-in-any-namespace
				// security boundary.
				app.Namespace = applicationSetInfo.Namespace
				res = append(res, *app)
			}
		}
		if log.IsLevelEnabled(log.DebugLevel) {
			logCtx.WithField("generator", requestedGenerator).Debugf("apps from generator: %+v", res)
		} else {
			logCtx.Infof("generated %d applications", len(res))
		}
	}

	return res, applicationSetReason, firstError
}

// renderTemplatePatch 先用与主模板相同的参数和引擎配置渲染 Spec.TemplatePatch 字符串，
// 得到具体 JSON/YAML 补丁内容，再交给 patch.go 的 applyTemplatePatch 以 StrategicMergePatch 方式合并到基础 Application。
// 关键点：补丁模板自身也要经过一次参数替换（与主模板同样遵循 GoTemplate / FastTemplate 及 GoTemplateOptions），
// 之后合并结果会覆盖主模板渲染出的字段；其安全兜底（如禁止篡改 Spec.Project）在 applyTemplatePatch 内完成。
//
// [学习思考] TemplatePatch 与主模板是两次独立的模板渲染，二者的覆盖优先级如何影响最终字段（如 labels/annotations 的 map 合并、
// finalizers 等切片是替换还是追加）？如果恶意参数试图通过 TemplatePatch 修改目标 namespace、project 或注入控制器敏感字段，
// 现有防线分别在哪一层生效？为什么单靠模板转义不足以保证边界安全？
// 提示：结合 patch.go 中 strategicpatch.StrategicMergePatch 的语义，以及 GenerateApplications 末尾强制回写 Namespace 的时机思考。
func renderTemplatePatch(r utils.Renderer, app *argov1alpha1.Application, applicationSetInfo argov1alpha1.ApplicationSet, params map[string]any) (*argov1alpha1.Application, error) {
	replacedTemplate, err := r.Replace(*applicationSetInfo.Spec.TemplatePatch, params, applicationSetInfo.Spec.GoTemplate, applicationSetInfo.Spec.GoTemplateOptions)
	if err != nil {
		return nil, fmt.Errorf("error replacing values in templatePatch: %w", err)
	}

	return applyTemplatePatch(app, replacedTemplate)
}

// GetTempApplication 将 ApplicationSetTemplate 适配为 *Application 供渲染器递归替换参数。
// 注意：这里仅做字段级浅拷贝（Annotations/Labels map 与 Spec 内的结构共享底层引用），并未深拷贝；
// 它的安全性依赖下游 RenderTemplateParams 使用反射构造全新的 Application 目标对象
// （以及参数为空时直接返回同一指针的短路分支），调用方不应在渲染前直接修改返回对象里的 map/slice。
//
// [学习思考] 如果未来重构者在 GetTempApplication 之后、渲染之前直接向 Annotations/Labels 写入值，会发生什么跨参数甚至跨 Reconcile 的污染？
// RenderTemplateParams 在 len(params)==0 时直接返回入参指针而非深拷贝副本，这种短路在并发 Reconcile 或后续 TemplatePatch/Namespace 赋值场景下
// 是否潜藏数据竞争或共享状态被意外改写？应如何在性能与不可变性之间取舍？
// 提示：追踪 utils.RenderTemplateParams -> deeplyReplace 的反射深拷贝路径，以及 ApplicationSet 模板对象在缓存/Informer 中可能被复用的特点。
func GetTempApplication(applicationSetTemplate argov1alpha1.ApplicationSetTemplate) *argov1alpha1.Application {
	var tmplApplication argov1alpha1.Application
	tmplApplication.Annotations = applicationSetTemplate.Annotations
	tmplApplication.Labels = applicationSetTemplate.Labels
	tmplApplication.Namespace = applicationSetTemplate.Namespace
	tmplApplication.Name = applicationSetTemplate.Name
	tmplApplication.Spec = applicationSetTemplate.Spec
	tmplApplication.Finalizers = applicationSetTemplate.Finalizers

	return &tmplApplication
}
