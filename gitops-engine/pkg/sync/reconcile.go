package sync

// 【文件导读】
// 定位：本文件属于 Argo CD 3.8.0 学习阶段 3C（gitops-engine 同步前置资源归类与协调），
// 对应主链路 B：在进入 SyncContext 状态机之前，把期望的 target 资源与集群 live 资源按
// Group/Kind/Namespace/Name 配对，并分离出 Hook 与待 Prune 的 live 资源。
// 核心速览：
//   - splitHooks：过滤 nil/忽略对象，将 target 拆分为普通资源与 Hook 资源。
//   - dedupLiveResources：按 UID 去除集群中因 API 组别名产生的重复 live 对象（除非在 Git 中显式定义）。
//   - ReconciliationResult：协调结果三集合（Live 与 Target 位置对齐，Hooks 单独存放）。
//   - Reconcile：入口函数，补齐命名空间、判定作用域、匹配 live 与 target、并输出剩余 live 供 prune。
// 上下游：上游通常由 gitops-engine 的 sync 协调器传入解析后的 target 清单与集群实时对象映射；
// 下游结果（ReconciliationResult）被 SyncContext/同步任务消费，用于决定 create/update/delete 与 hook 执行。
// 阅读建议：先读 Reconcile 把握整体数据流，再回看 splitHooks、dedupLiveResources 与 ReconciliationResult 的字段约定。
// 关键不变量：返回值中 Target 与 Live 等长且按索引一一对应（Target[i] 无对应 live 时 Live[i] 为 nil）；
// 未匹配且未被 Hook/忽略过滤掉的 live 对象会以 Target=nil 追加到尾部，成为 prune 候选。

import (
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	hookutil "github.com/argoproj/argo-cd/gitops-engine/v3/pkg/sync/hook"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/sync/ignore"
	kubeutil "github.com/argoproj/argo-cd/gitops-engine/v3/pkg/utils/kube"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/utils/text"
)

// splitHooks 将期望资源拆分为普通 target 与 Hook 两类。
// nil 对象以及带 ignore 注解的对象会被直接丢弃（不参与同步也不参与 prune）；
// Hook 判定复用 pkg/sync/hook.IsHook，与后续 SyncContext 的 Hook 执行阶段共享同一套注解语义。
func splitHooks(target []*unstructured.Unstructured) ([]*unstructured.Unstructured, []*unstructured.Unstructured) {
	targetObjs := make([]*unstructured.Unstructured, 0)
	hooks := make([]*unstructured.Unstructured, 0)
	for _, obj := range target {
		if obj == nil || ignore.Ignore(obj) {
			continue
		}
		if hookutil.IsHook(obj) {
			hooks = append(hooks, obj)
		} else {
			targetObjs = append(targetObjs, obj)
		}
	}
	return targetObjs, hooks
}

// dedupLiveResources 清理同 UID 的重复 live 对象：K8s 中同一对象可能经由多个 API 组别名
// （如 apps/Deployment 与 extensions/Deployment）出现在 live 映射里。函数原地删除非 Git 定义的
// 重复条目，并保证每个 UID 至少保留一个 live 对象，避免后续 reconcile 匹配与 prune 判断失真。
// 注意：本函数直接修改传入的 liveObjsByKey map，属于有副作用的就地整理。
// [学习思考] dedupLiveResources 在 UID 相同的多份 live 副本中删除“未出现在 Git 中”的副本，
// 但若全部副本都未出现在 Git 中则随机保留一个。这样做的幂等与安全边界是什么？
// 若改为保留任意规则或全部删除，会对后续 prune 与资源归属判断造成什么风险？
// 提示：同一集群对象的别名 API 组共享 UID，误删 live map 条目可能让 Git 定义的对象失去关联。
// dedupLiveResources handles removes live resource duplicates with the same UID. Duplicates are created in a separate resource groups.
// E.g. apps/Deployment produces duplicate in extensions/Deployment, authorization.openshift.io/ClusterRole produces duplicate in rbac.authorization.k8s.io/ClusterRole etc.
// The method removes such duplicates unless it was defined in git ( exists in target resources list ). At least one duplicate stays.
// If non of duplicates are in git at random one stays
func dedupLiveResources(targetObjs []*unstructured.Unstructured, liveObjsByKey map[kubeutil.ResourceKey]*unstructured.Unstructured) {
	targetObjByKey := make(map[kubeutil.ResourceKey]*unstructured.Unstructured)
	for i := range targetObjs {
		targetObjByKey[kubeutil.GetResourceKey(targetObjs[i])] = targetObjs[i]
	}
	liveObjsById := make(map[types.UID][]*unstructured.Unstructured)
	for k := range liveObjsByKey {
		obj := liveObjsByKey[k]
		if obj != nil {
			liveObjsById[obj.GetUID()] = append(liveObjsById[obj.GetUID()], obj)
		}
	}
	for id := range liveObjsById {
		objs := liveObjsById[id]

		if len(objs) > 1 {
			duplicatesLeft := len(objs)
			for i := range objs {
				obj := objs[i]
				resourceKey := kubeutil.GetResourceKey(obj)
				if _, ok := targetObjByKey[resourceKey]; !ok {
					delete(liveObjsByKey, resourceKey)
					duplicatesLeft--
					if duplicatesLeft == 1 {
						break
					}
				}
			}
		}
	}
}

// ReconciliationResult 是协调阶段的核心输出契约：
//   - Target 与 Live 为按索引对齐的平行切片：Target[i] 来自期望清单，Live[i] 为匹配到的集群对象
//     （未找到或新增资源时为 nil）；
//   - Target==nil 而 Live!=nil 的尾部条目表示集群中存在但 Git 未声明的资源，后续按 prune 策略处理；
//   - Hooks 单独存放，不进入普通 apply/prune 路径，由同步阶段的 Hook 执行器按波次调度。
// [学习思考] Target/Live 采用“平行切片按索引对齐”而非 map 表示配对关系。相比以 ResourceKey 为键的
// map，这种设计在重复资源、顺序稳定性和 prune 尾部追加上有哪些取舍？若引入并发或增量协调，需要注意什么？
// 提示：map 会丢失顺序与重复项，但平行切片要求任何一方追加/过滤时都保持同步维护。
type ReconciliationResult struct {
	Live   []*unstructured.Unstructured
	Target []*unstructured.Unstructured
	Hooks  []*unstructured.Unstructured
}

// Reconcile 是同步前的资源配对入口：先拆分 Hook 并对 live 去重，再逐个 target 在 live 映射中查找匹配项。
// 关键行为与边界：
//   - 命名空间补齐：对象显式 namespace 优先，否则回退到应用默认 namespace；
//   - 作用域判定：通过 resInfo.IsNamespaced 判断集群级/命名空间级资源；若探测失败（unknownScope），
//     同时尝试带 namespace 与空 namespace 的 key，宁可多查也不漏配，避免误把现存对象判为待删除；
//   - 匹配成功会从 liveObjByKey 中删除该 key，保证一个 live 对象最多被一个 target 认领，防止重复处置；
//   - 最终残留的 liveObjByKey 对象会以 Target=nil 追加到尾部，交由上层作为 prune 候选。
// [学习思考] Reconcile 直接就地修改了调用方传入的 liveObjByKey（通过 delete 消费已匹配的 key）。
// 这种“消费式匹配”如何保证幂等与无遗漏？如果同一 map 被多次调用或并发复用会导致什么后果？
// 提示：匹配即删除是为了让剩余 map 天然等于“未在 Git 中声明的 live 集合”；重复调用前需重新构建该 map。
// [学习思考] 当资源作用域探测失败时，Reconcile 会同时检查带 namespace 与集群级两种 key。
// 这一保守策略解决了什么安全性问题，又在什么极端场景下可能带来误配风险？为什么“漏配即误删”比“多查一次”更危险？
// 提示：未匹配的 live 会进入 prune 集合，漏配意味着对 Git 中仍存在的资源产生删除或重复创建判断。
func Reconcile(targetObjs []*unstructured.Unstructured, liveObjByKey map[kubeutil.ResourceKey]*unstructured.Unstructured, namespace string, resInfo kubeutil.ResourceInfoProvider) ReconciliationResult {
	targetObjs, hooks := splitHooks(targetObjs)
	dedupLiveResources(targetObjs, liveObjByKey)

	managedLiveObj := make([]*unstructured.Unstructured, len(targetObjs))
	for i, obj := range targetObjs {
		gvk := obj.GroupVersionKind()

		ns := text.FirstNonEmpty(obj.GetNamespace(), namespace)

		namespaced, err := resInfo.IsNamespaced(gvk.GroupKind())
		unknownScope := err != nil

		var keysToCheck []kubeutil.ResourceKey
		// If we get an error, we don't know whether the resource is namespaced. So we need to check for both in the
		// live objects. If we don't check for both, then we risk missing the object and deleting it.
		if namespaced || unknownScope {
			keysToCheck = append(keysToCheck, kubeutil.NewResourceKey(gvk.Group, gvk.Kind, ns, obj.GetName()))
		}
		if !namespaced || unknownScope {
			keysToCheck = append(keysToCheck, kubeutil.NewResourceKey(gvk.Group, gvk.Kind, "", obj.GetName()))
		}

		found := false
		for _, key := range keysToCheck {
			if liveObj, ok := liveObjByKey[key]; ok {
				managedLiveObj[i] = liveObj
				delete(liveObjByKey, key)
				found = true
				break
			}
		}
		if !found {
			managedLiveObj[i] = nil
		}
	}

	for _, obj := range liveObjByKey {
		targetObjs = append(targetObjs, nil)
		managedLiveObj = append(managedLiveObj, obj)
	}
	return ReconciliationResult{
		Target: targetObjs,
		Hooks:  hooks,
		Live:   managedLiveObj,
	}
}
