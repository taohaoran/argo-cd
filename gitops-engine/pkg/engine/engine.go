/*
The package provides high-level interface that leverages "pkg/cache", "pkg/sync", "pkg/health" and "pkg/diff" packages
and "implements" GitOps.

Example

The https://github.com/argoproj/argo-cd/tree/master/gitops-engine/agent demonstrates how to use the engine.
*/

package engine

// 【文件导读】
// 1）定位：Argo CD 3.8.0 学习阶段 3C —— gitops-engine 独立模块的“总门面”。本文件把 pkg/cache（集群活对象缓存）、
//    pkg/diff（期望与实况差异计算）、pkg/sync（同步状态机/波次/钩子）等能力封装为与 Argo CD 应用层解耦的
//    GitOpsEngine 接口，对应主链路 A/B 的底层引擎边界：上层（Argo CD controller 或独立 gitops-agent）只依赖此接口，
//    不感知缓存监听、差异对比与 SyncContext 内部细节。
// 2）核心速览：
//    - StopFunc：Run 返回的停机函数，目前语义是让 ClusterCache 失效以停止监听。
//    - GitOpsEngine：对外契约，仅 Run() 与 Sync(...) 两个方法。
//    - gitOpsEngine：唯一实现，组合 rest.Config、cache.ClusterCache、kube.Kubectl 与 logr.Logger。
//    - NewEngine：工厂函数，opts 由同目录 engine_options.go（WithLogr/SetTracer/WithKubectl）提供默认值。
//    - Run：等待 ClusterCache 首次同步完成（EnsureSynced），返回清理闭包。
//    - Sync：核心编排——取受管活对象 → sync.Reconcile 对账分组 → diff.DiffArray 判断是否有改动 → 构建 SyncContext →
//      借助缓存更新事件 + 定时器驱动循环，直到阶段 Completed 或 ctx 取消。
// 3）上下游：上游为 Argo CD controller（appcontroller 同步流程）或 gitops-engine/agent 示例，通过 NewEngine 装配并调用
//    Run/Sync；下游为 cache.ClusterCache（EnsureSynced/Invalidate/GetManagedLiveObjs/OnResourceUpdated）、sync.Reconcile、
//    diff.DiffArray、sync.NewSyncContext（Sync/GetState/Terminate）。
// 4）阅读建议：先读 GitOpsEngine 接口把握对外契约，再读 Sync() 即可串起“缓存 → 对账 → 差异 → 同步”整条主链路；
//    Run() 很短，可顺带对照 ClusterCache 的 EnsureSynced/Invalidate 语义。

import (
	"context"
	"fmt"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"

	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/cache"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/diff"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/sync"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/sync/common"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/utils/kube"
)

const (
	operationRefreshTimeout = time.Second * 1
)

// StopFunc 是 Run 返回的收尾函数：调用后释放引擎运行期资源（当前实现即调用 ClusterCache.Invalidate 使缓存失效并停止 watch）。
// 约定由调用方在引擎生命周期结束时执行一次；它不保证幂等，重复调用是否安全取决于底层 ClusterCache 实现。
type StopFunc func()

// GitOpsEngine 是 gitops-engine 对外暴露的最小契约：调用方只需关心“启动引擎”和“同步一批期望资源”。
//   - Run：初始化并阻塞等待集群缓存就绪（EnsureSynced 内部含重试/超时）；返回的 StopFunc 用于收尾，失败时不应继续调用 Sync。
//   - Sync：将期望资源 resources（通常为渲染后的 manifest）与集群中受管活对象对账并驱动同步。
//     isManaged 为“活对象是否归本次同步管辖”的谓词，决定哪些实况对象参与对账与事件过滤；revision/namespace 标识同步版本与作用域；
//     opts 透传给 sync.SyncContext（钩子、dry-run、剪枝、服务端 apply 等行为开关）。
//
// 接口刻意不暴露缓存刷新、差异计算、健康评估与钩子波次，保证内核可被 Argo CD 之外的项目复用。
//
// [学习思考] 为什么 GitOpsEngine 只暴露 Run 与 Sync，而把 GetManagedLiveObjs / Diff / 健康评估都藏在实现内部？
// 提示：思考“稳定边界 vs 抽象泄漏”——若上层能直接读写 ClusterCache，会如何影响缓存一致性、同步期间的事件过滤与未来替换实现的自由度？
type GitOpsEngine interface {
	// Run initializes engine
	Run() (StopFunc, error)
	// Synchronizes resources in the cluster
	Sync(ctx context.Context, resources []*unstructured.Unstructured, isManaged func(r *cache.Resource) bool, revision string, namespace string, opts ...sync.SyncOpt) ([]common.ResourceSyncResult, error)
}

// gitOpsEngine 是 GitOpsEngine 的唯一实现，仅做依赖持有，自身无锁、无业务状态机；并发安全依赖各组合部件：
//   - config：目标集群 rest.Config，Sync 时作为 restConfig 与 rawConfig 两次传入 sync.NewSyncContext（前者构建 dynamic/discovery 客户端，后者供 kubectl.ManageResources）；
//   - cache：ClusterCache 抽象，是集群“实况”的唯一来源，提供活对象快照（GetManagedLiveObjs）与资源更新事件流（OnResourceUpdated）；
//   - kubectl：kube.Kubectl 抽象（默认 KubectlCmd），真正执行 apply/delete 等集群下发；
//   - log：logr.Logger，默认 textlogger，可由 WithLogr 注入。
//
// 真正的同步状态机在 sync.SyncContext，缓存与 watch 状态在 cache.ClusterCache 中。
type gitOpsEngine struct {
	config  *rest.Config
	cache   cache.ClusterCache
	kubectl kube.Kubectl
	log     logr.Logger
}

// 中文导读：装配工厂。用调用方已构建好的 ClusterCache 与目标集群 rest.Config 构造 gitOpsEngine；
// 引擎不创建也不接管缓存生命周期，只持有并驱动它。opts 为空时沿用 engine_options.go 的默认值
// （textlogger + KubectlCmd）。此处不做任何网络或集群访问，初始化延迟到 Run()。
// NewEngine creates new instances of the GitOps engine
func NewEngine(config *rest.Config, clusterCache cache.ClusterCache, opts ...Option) GitOpsEngine {
	o := applyOptions(opts)
	return &gitOpsEngine{
		config:  config,
		cache:   clusterCache,
		kubectl: o.kubectl,
		log:     o.log,
	}
}

// 中文导读：初始化入口。阻塞调用 ClusterCache.EnsureSynced，等待集群缓存完成首次全量同步（内部带重试与超时语义）；
// 失败时以 %w 包装返回，调用方不应在 Run 失败后继续 Sync。成功则返回 StopFunc：调用 ClusterCache.Invalidate，
// 使缓存失效、停止对集群 API 的 watch 并清理索引，避免 goroutine/连接泄漏；StopFunc 无幂等保护，应由调用方恰好执行一次。
//
// [学习思考] 为什么 Run() 必须阻塞等待 EnsureSynced 完成，而不是后台异步预热缓存？
// 提示：若缓存未就绪就执行 Sync，GetManagedLiveObjs 返回的“受管活对象”会缺失或滞后，对账/剪枝判断与 OnResourceUpdated 事件过滤会出什么问题？
// 同时思考初始同步失败应由引擎还是调用方负责重试。
func (e *gitOpsEngine) Run() (StopFunc, error) {
	err := e.cache.EnsureSynced()
	if err != nil {
		return nil, fmt.Errorf("failed to ensure the cache is synced: %w", err)
	}

	return func() {
		e.cache.Invalidate()
	}, nil
}

// 中文导读：一次同步的完整编排，可分为“准备”和“驱动循环”两段。
// 准备阶段：
//  1. e.cache.GetManagedLiveObjs 按 isManaged 谓词取出集群中受管的活对象快照（map 以 ResourceKey 为键）；
//  2. sync.Reconcile 把期望资源与活对象配对成 Target/Live/Hooks 等分组（对账结果）；
//  3. diff.DiffArray 对比 Target 与 Live，仅用其 Modified 标志决定是否跳过钩子：没有任何改动时追加 sync.WithSkipHooks(true)，
//     避免无变更同步误触发 PreSync/Sync/PostSync 钩子造成副作用；
//  4. sync.NewSyncContext 构建同步状态机（传入 e.config 两次：restConfig 用于 dynamic/discovery 客户端，rawConfig 用于
//     kubectl.ManageResources 的资源管理），defer cleanup() 释放其资源管理句柄。
//
// 驱动循环：
//   - 每轮先调用 syncCtx.Sync(ctx) 推进一个同步步骤，再 GetState() 读取阶段与各资源结果；
//     阶段 Completed 时返回：OperationError 会转成 error，其余（成功/部分失败等）通过 resources 结果集体现。
//   - 未完成时 select 等待三者之一：ctx.Done()（调用 syncCtx.Terminate(ctx) 后返回 ctx.Err()，不包装以保留 context 语义）、
//     1 秒兜底定时器 operationRefreshTimeout（应对缓存事件丢失或超时重试等无事件驱动的推进）、
//     或 resUpdated 事件（缓存中某个受管资源被创建/更新/删除）。
//
// 并发与通道细节：
//   - resUpdated 为无缓冲通道，OnResourceUpdated 回调中向它发送时同时 select resIgnore，避免函数返回后回调 goroutine 永久阻塞；
//     每个事件需要主循环接收后才能继续，天然形成背压/合并效果。defer close(resIgnore) 先于 defer unsubscribe() 执行（LIFO），
//     确保先解除发送方阻塞再取消订阅。
//   - 事件仅对 managedResources 中存在的 ResourceKey 转发，非受管资源的缓存抖动不会唤醒同步循环。
//
// [学习思考] 驱动循环为什么同时需要 1 秒定时器和 OnResourceUpdated 事件两套唤醒机制？如果只保留事件唤醒，哪些场景会让同步永久卡住？
// 提示：考虑 watch 断线重连导致的事件丢失、资源稳定后阶段推进（如等待健康状态超时）、以及无对象变更但需要重试的步骤。
//
// [学习思考] resUpdated 是无缓冲通道，回调里用 select 同时监听 resIgnore；若改成带缓冲通道或直接 close(resUpdated) 风格，
// 会引入什么竞态或阻塞风险？defer 的 LIFO 顺序（close(resIgnore) 在 unsubscribe() 之前）为何是必要的安全边界？
// 提示：思考 handler 回调运行在缓存的事件分发 goroutine 中、close 已关闭通道会 panic、以及关闭后仍有回调在途的可能。
func (e *gitOpsEngine) Sync(ctx context.Context,
	resources []*unstructured.Unstructured,
	isManaged func(r *cache.Resource) bool,
	revision string,
	namespace string,
	opts ...sync.SyncOpt,
) ([]common.ResourceSyncResult, error) {
	managedResources, err := e.cache.GetManagedLiveObjs(resources, isManaged)
	if err != nil {
		return nil, fmt.Errorf("failed to get managed live objects: %w", err)
	}
	result := sync.Reconcile(resources, managedResources, namespace, e.cache)
	diffRes, err := diff.DiffArray(ctx, result.Target, result.Live, diff.WithLogr(e.log))
	if err != nil {
		return nil, fmt.Errorf("failed to diff objects: %w", err)
	}
	opts = append(opts, sync.WithSkipHooks(!diffRes.Modified))
	syncCtx, cleanup, err := sync.NewSyncContext(revision, result, e.config, e.config, e.kubectl, namespace, opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to create sync context: %w", err)
	}
	defer cleanup()

	resUpdated := make(chan bool)
	resIgnore := make(chan struct{})
	unsubscribe := e.cache.OnResourceUpdated(func(newRes *cache.Resource, oldRes *cache.Resource, _ map[kube.ResourceKey]*cache.Resource) {
		var key kube.ResourceKey
		if newRes != nil {
			key = newRes.ResourceKey()
		} else {
			key = oldRes.ResourceKey()
		}
		if _, ok := managedResources[key]; ok {
			select {
			case resUpdated <- true:
			case <-resIgnore:
			}
		}
	})
	defer close(resIgnore)
	defer unsubscribe()
	for {
		syncCtx.Sync(ctx)
		phase, message, resources := syncCtx.GetState()
		if phase.Completed() {
			if phase == common.OperationError {
				err = fmt.Errorf("sync operation failed: %s", message)
			}
			return resources, err
		}
		select {
		case <-ctx.Done():
			syncCtx.Terminate(ctx)
			//nolint:wrapcheck // don't wrap context errors
			return resources, ctx.Err()
		case <-time.After(operationRefreshTimeout):
		case <-resUpdated:
		}
	}
}
