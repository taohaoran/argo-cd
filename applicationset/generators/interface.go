package generators

// 【文件导读】
// 1）定位：本文件属于学习阶段 5（ApplicationSet Generator 统一抽象接口），对应主链路 D
//    （List/Cluster/Git/Matrix/Merge/SCM/PR/Plugin 等全部生成器的统一契约与轮询周期协议）。
//    它定义了所有 ApplicationSet 生成器共同实现的极简接口 Generator，以及全包共享的错误哨兵与
//    默认轮询（requeue）周期约定。
// 2）核心速览：Generator 接口仅含三个方法——GenerateParams（生成参数集合 []map[string]any）、
//    GetRequeueAfter（声明下次调谐间隔，0 表示忽略）、GetTemplate（返回生成器内联模板）；
//    另有 ErrEmptyAppSetGenerator（未配置任何生成器时的哨兵错误）、NoRequeueAfter（零值哨兵）
//    与 DefaultRequeueAfter / getDefaultRequeueAfter（默认 3 分钟、可用环境变量覆盖的轮询周期）。
// 3）上下游：上游由 ApplicationSet controller 持有并遍历 Generator 实现来产出参数、渲染并调谐
//    Application；下游由 List/Cluster/Git/SCM/PR/Plugin 等具体生成器实现，同时 Matrix/Merge 等
//    组合型生成器也实现同一接口，并递归调用其内部的子生成器。
// 4）建议入口：先从 Generator 接口的三个方法读起，再结合组合型生成器（Matrix/Merge）的递归调用
//    体会该极简契约如何支撑任意层级的嵌套与组合；最后看 getDefaultRequeueAfter 的边界约束。

import (
	"errors"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	argoprojiov1alpha1 "github.com/argoproj/argo-cd/v3/pkg/apis/application/v1alpha1"
	"github.com/argoproj/argo-cd/v3/util/env"
)

// 中文导读：全部生成器的统一抽象契约。接口刻意保持极简（仅生成参数、声明轮询间隔、取内联模板），
// 不关心生成器内部是静态列表、集群发现、Git 文件还是外部服务/插件，从而让 Matrix/Merge 等组合型
// 生成器可以持有任意实现同一接口的子生成器并递归组合，形成树状嵌套。
// 方法语义：
//   - GenerateParams：返回期望的参数列表（每个 map 对应一个 Application 模板实例），由上层渲染并与
//     集群现有 Application 调谐；返回 error 表示本轮生成失败，由调用方决定重试或降级；返回空切片
//     与返回错误语义不同（空结果可能触发清理不再匹配的生成对象）。
//   - GetRequeueAfter：生成器主动声明的下次调谐间隔；多生成器并存时取最小值，返回 0（NoRequeueAfter）
//     表示该生成器不参与决定周期；用于对外部状态变化（如 Git 轮询、集群/PR 变更）的主动刷新。
//   - GetTemplate：提取该生成器上可选的内联 ApplicationSetTemplate（如 List/SCM 等），无则返回空对象。
// [学习思考] GenerateParams 同时承担“读取外部状态”与“产出期望实例集合”两件事：当外部源短暂不可达时，
// 返回 error 与返回空切片分别会导致什么后果（已生成的 Application 是否被清理）？如何保证重试幂等与不误删？
// 提示：对比 controller 对 error 与空参数列表的处理分支，以及合并多个生成器结果时的策略。
// Generator defines the interface implemented by all ApplicationSet generators.
type Generator interface {
	// GenerateParams interprets the ApplicationSet and generates all relevant parameters for the application template.
	// The expected / desired list of parameters is returned, it then will be render and reconciled
	// against the current state of the Applications in the cluster.
	GenerateParams(appSetGenerator *argoprojiov1alpha1.ApplicationSetGenerator, applicationSetInfo *argoprojiov1alpha1.ApplicationSet, client client.Client) ([]map[string]any, error)

	// GetRequeueAfter is the generator can controller the next reconciled loop
	// In case there is more then one generator the time will be the minimum of the times.
	// In case NoRequeueAfter is empty, it will be ignored
	GetRequeueAfter(appSetGenerator *argoprojiov1alpha1.ApplicationSetGenerator) time.Duration

	// GetTemplate returns the inline template from the spec if there is any, or an empty object otherwise
	GetTemplate(appSetGenerator *argoprojiov1alpha1.ApplicationSetGenerator) *argoprojiov1alpha1.ApplicationSetTemplate
}

// 中文导读：包级哨兵与轮询周期常量。
//   - ErrEmptyAppSetGenerator：ApplicationSet 的 spec.generators 为空时返回的哨兵错误，供调用方用
//     errors.Is 精确识别“未配置生成器”，区别于生成器内部失败。
//   - NoRequeueAfter：time.Duration 零值（0），作为“不主动要求重新入队”的语义标记；聚合多个生成器
//     的轮询间隔时会忽略该值，仅在存在非零间隔时取最小值。
// [学习思考] 当 ApplicationSet 同时配置多个生成器（或 Matrix/Merge 递归组合出多个子生成器）时，
// 为什么轮询周期取所有生成器 GetRequeueAfter 的最小值，而不是最大值或求和？若某个子生成器返回 0，
// 聚合逻辑如何避免它把整体间隔“压缩”为 0 而导致高频空转或漏刷新？
// 提示：结合 GetRequeueAfter 注释中的“min 且忽略 NoRequeueAfter”约定，思考外部状态刷新时效与
// controller 队列压力的权衡。
var (
	ErrEmptyAppSetGenerator = errors.New("ApplicationSet is empty")
	NoRequeueAfter          time.Duration
)

// 中文导读：默认轮询周期（3 分钟），以及从环境变量 ARGOCD_APPLICATIONSET_CONTROLLER_REQUEUE_AFTER
// 读取并夹紧到 [1s, 1h*8760（1 年）] 区间的辅助函数；用于生成器未显式声明有效间隔时的兜底刷新。
// [学习思考] 将环境变量配置夹紧在 1 秒到 1 年之间，是对 controller 调谐压力与外部一致性时效的双重
// 安全边界；如果去掉下界或上界，分别可能引发什么问题？环境变量读取发生在每次调用而非进程启动时，
// 这对运行时动态调整和测试可注入性有什么利弊？
// 提示：考虑极端值下 reconcile 队列的洪峰/饥饿，以及 env.ParseDurationFromEnv 的解析失败回退行为。
const (
	DefaultRequeueAfter = 3 * time.Minute
)

// 中文导读：返回生效的默认调谐间隔；环境变量未设置或非法时回退到 DefaultRequeueAfter，
// 超出范围时按上下界夹紧，保证返回值始终落在 [1s, 8760h] 内。
func getDefaultRequeueAfter() time.Duration {
	// Default is 3 minutes, min is 1 second, max is 1 year
	return env.ParseDurationFromEnv("ARGOCD_APPLICATIONSET_CONTROLLER_REQUEUE_AFTER", DefaultRequeueAfter, 1*time.Second, 8760*time.Hour)
}
