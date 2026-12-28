/*
The package provide functions that allows to compare set of Kubernetes resources using the logic equivalent to
`kubectl diff`.
*/
package diff

// 【文件导读】
// 1）架构定位：本文件属于 Argo CD 3.8.0 gitops-engine 的“阶段 3C：三方合并与 Server-Side Diff 算法内核”，
//    对应主链路 A（底层比对内核）：决定“期望配置 config”与“集群现状 live”之间是否存在差异，
//    并输出统一的 DiffResult。它是 sync 前预测（predicted live）、OutOfSync 判定与 diff 展示的共同底座。
// 2）核心结构体/接口/入口函数速览：
//    - DiffResult / DiffResultList：单资源与批量比对的统一结果载体（Modified、NormalizedLive、PredictedLive）。
//    - Normalizer 接口 + GetNoopNormalizer：比对前的资源归一化扩展点（由上层注入忽略差异、已知类型归一化等逻辑）。
//    - Diff：总入口，按 Options/注解在 Server-Side Diff、三方合并 Diff（ThreeWayDiff）与两方 Diff（TwoWayDiff）之间路由。
//    - ServerSideDiff / serverSideDiff：调用 kube-apiserver 的 Server-Side Apply dry-run 生成 predicted live，再与 live 比对。
//    - ThreeWayDiff / threeWayMergePatch：基于 last-applied-configuration 注释做三方合并（StrategicMergePatch 或 JSON Merge Patch）。
//    - DiffArray：对长度一致的 config/live 列表逐项调用 Diff 并汇总。
//    - Normalize / NormalizeSecret：按资源类型做通用归一化（Secret、RBAC、Endpoints 等）并调用自定义 Normalizer。
// 3）上下游关系：上游为 gitops-engine 的 sync/比对逻辑（如 pkg/sync 的资源比对与 Argo CD controller 的差异计算），
//    通过 Option 注入 serverSideDryRunner、normalizer、manager、logger 等依赖；下游依赖 scheme/strategicpatch/jsonmergepatch、
//    structured-merge-diff（fieldpath/typed）及 pkg/utils/json 做补丁与字段清理；结果回传上层用于同步策略与 UI/CLI 展示。
// 4）阅读建议：先读 Diff 掌握“如何选择比对算法”的主干分支，再按需读 ServerSideDiff（服务端路径）、
//    ThreeWayDiff/threeWayMergePatch（客户端三方合并路径）与 Normalize（归一化前置处理），最后看 DiffArray 批量封装。

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"reflect"

	jsonpatch "github.com/evanphx/json-patch/v5"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/jsonmergepatch"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"
	"sigs.k8s.io/structured-merge-diff/v6/typed"

	"github.com/argoproj/argo-cd/gitops-engine/v3/internal/kubernetes_vendor/pkg/api/v1/endpoints"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/sync/resource"
	jsonutil "github.com/argoproj/argo-cd/gitops-engine/v3/pkg/utils/json"
	gescheme "github.com/argoproj/argo-cd/gitops-engine/v3/pkg/utils/kube/scheme"
)

const (
	couldNotMarshalErrMsg       = "Could not unmarshal to object of type %s: %v"
	AnnotationLastAppliedConfig = "kubectl.kubernetes.io/last-applied-configuration"
	replacement                 = "++++++++"
)

// 【结构体导读】DiffResult / DiffResultList：比对结果的统一数据契约。
// DiffResult 以三字段表达单资源差异：Modified 是否不一致；NormalizedLive 是归一化后的线上现状 YAML；
// PredictedLive 是“应用期望配置后应当出现”的预测线上状态 YAML（创建/删除边界场景下可能为字面量 "null"）。
// DiffResultList 仅在批量场景（DiffArray）中使用，用聚合的 Modified 标记任一元素存在差异。
// 注意这两个字段都是 []byte 形式的 YAML 表示，便于上层直接转为展示/事件，不保留 unstructured 对象。
// Holds diffing result of two resources
type DiffResult struct {
	// Modified is set to true if resources are not matching
	Modified bool
	// Contains YAML representation of a live resource with applied normalizations
	NormalizedLive []byte
	// Contains "expected" YAML representation of a live resource
	PredictedLive []byte
}

// Holds result of two resources sets comparison
type DiffResultList struct {
	Diffs    []DiffResult
	Modified bool
}

type noopNormalizer struct{}

func (n *noopNormalizer) Normalize(_ *unstructured.Unstructured) error {
	return nil
}

// 【接口导读】Normalizer：比对前的资源归一化扩展点。
// Normalize 会原地修改传入的 unstructured（返回 error 但不中断比对，见 Normalize 中的错误仅记日志）。
// 上层（如 controller 的 ignoreDifferences、已知类型字段清理、自定义资源归一化）通过组合多个 Normalizer 注入，
// Diff 内部在计算差异前对 config、live、predictedLive、orig 分别调用。
// 默认实现 noopNormalizer 不做任何修改，GetNoopNormalizer 提供无副作用实例。
// [学习思考] 归一化函数会原地修改共享的 unstructured 对象，且多个 Normalizer 串联执行。如果同一对象在一条比对链路中被
// 多次 Normalize（例如 config 先在 Diff 里归一化，再传给 ServerSideDiff/ThreeWayDiff 内部再次归一化），会带来哪些
// 幂等性风险？提示：考虑删除字段、Secret base64 编码、忽略差异路径在不同阶段的叠加效果，以及深拷贝边界。
// Normalizer updates resource before comparing it
type Normalizer interface {
	Normalize(un *unstructured.Unstructured) error
}

// GetNoopNormalizer returns normalizer that does not apply any resource modifications
func GetNoopNormalizer() Normalizer {
	return &noopNormalizer{}
}

// 【函数导读】Diff：整个比对内核的总入口与算法路由器。
// 流程：解析 Option → 判定是否走 Server-Side Diff（显式 serverSideDiff 选项，或 config 带 ServerSideApply=true 注解）→
// 仅当 SSD 真正会执行时（显式选项或提供了 dryRunner）才跳过完整归一化（preDiffOpts 追加 WithSkipFullNormalize）→
// 对 config/live 做 remarshal 与归一化 → 若走 SSD 调用 ServerSideDiff；否则尝试读取 live 上的
// last-applied-configuration 注释作为 orig 走 ThreeWayDiff，失败或缺失时降级为 TwoWayDiff。
// 关键不变量：config 或 live 为 nil 代表创建/删除，会被对应的 Diff 实现转交 handleResourceCreateOrDeleteDiff 处理。
// [学习思考] Diff 中 willUseSSD 的判定条件比 serverSideDiff 意图更严格（仅有注解而无 dryRunner 时回退到客户端 diff）。
// 为什么不能只凭注解就跳过完整归一化？如果跳过，客户端回退路径会出现什么后果？提示：结合 ignoreDifferences 与
// 已知类型归一化在“无 dryRunner 的 CLI 场景”下的行为来思考。
// Diff performs a diff on two unstructured objects. If the live object happens to have a
// "kubectl.kubernetes.io/last-applied-configuration", then perform a three way diff.
func Diff(ctx context.Context, config, live *unstructured.Unstructured, opts ...Option) (*DiffResult, error) {
	preDiffOpts := opts
	o := applyOptions(opts)

	// TODO The two variables bellow are necessary because there is a cyclic
	// dependency with the kube package that blocks the usage of constants
	// from common package. common package needs to be refactored and exclude
	// dependency from kube.
	syncOptAnnotation := "argocd.argoproj.io/sync-options"
	ssaAnnotation := "ServerSideApply=true"

	// Server-Side Diff should be used when syncing with Server-Side Apply. It is
	// enabled either explicitly via the serverSideDiff option or implicitly when
	// the desired state resource has the Server-Side Apply sync option enabled.
	// This supersedes the now-discontinued structured-merge-diff strategy that was
	// previously selected for Server-Side Apply enabled resources.
	serverSideDiff := o.serverSideDiff ||
		(config != nil && resource.HasAnnotationOption(config, syncOptAnnotation, ssaAnnotation))

	// Server-Side Diff requires a dry-run runner to execute the Server-Side Apply
	// against the kube-apiserver. It can only actually run when it was explicitly
	// requested via the serverSideDiff option (in which case a missing runner is a
	// hard error, see serverSideDiff) or when a dry-run runner is configured. When
	// server-side diff is only implied by the Server-Side Apply annotation and no
	// runner is available, the caller is a client-side-only consumer (e.g.
	// `argocd app diff` without server-side generation) and we fall back to the
	// regular three-way / two-way client-side diff.
	willUseSSD := serverSideDiff && (o.serverSideDiff || o.serverSideDryRunner != nil)

	// Full normalization (including ignore differences and known-type normalization)
	// must only be skipped when server-side diff will actually run, since it performs
	// its own normalization after the dry-run apply. Skipping it on the client-side
	// fallback path would drop ignore-differences/known-type normalization and produce
	// noisy or incorrect diffs, so this is gated on willUseSSD rather than the bare
	// serverSideDiff intent.
	if willUseSSD {
		preDiffOpts = append(preDiffOpts, WithSkipFullNormalize(true))
	}
	if config != nil {
		config = remarshal(config, o)
		Normalize(config, preDiffOpts...)
	}
	if live != nil {
		live = remarshal(live, o)
		Normalize(live, preDiffOpts...)
	}

	if willUseSSD {
		r, err := ServerSideDiff(ctx, config, live, opts...)
		if err != nil {
			return nil, fmt.Errorf("error calculating server side diff: %w", err)
		}
		return r, nil
	}

	orig, err := GetLastAppliedConfigAnnotation(live)
	if err != nil {
		o.log.V(1).Info(fmt.Sprintf("Failed to get last applied configuration: %v", err))
	} else if orig != nil && config != nil {
		Normalize(orig, opts...)
		dr, err := ThreeWayDiff(orig, config, live)
		if err == nil {
			return dr, nil
		}
		o.log.V(1).Info(fmt.Sprintf("three-way diff calculation failed: %v. Falling back to two-way diff", err))
	}
	return TwoWayDiff(config, live)
}

// 【函数导读】ServerSideDiff / serverSideDiff：Server-Side Apply dry-run 比对路径。
// ServerSideDiff 是对外包装：config 与 live 均存在时进入 serverSideDiff；任一为 nil（创建/删除）则直接走浅层 diff，
// 避免一次多余的 KubeAPI 调用。serverSideDiff 核心依赖 options.serverSideDryRunner（缺失即报错），流程为：
// 让 kube-apiserver 以 manager 身份对 config 做 SSA dry-run 得到 predictedLive → 可选地用 removeWebhookMutation
// 剔除 mutating webhook 带来的非期望改动 → 对 predictedLive 与 live 做同等 remarshal/归一化 →
// 清除 managedFields/resourceVersion/generation/last-applied 注释等噪声元数据 → 序列化后交给 buildDiffResult。
// [学习思考] SSD 路径强依赖 apiserver 的 dry-run 结果，并会显式剥离 managedFields 与 resourceVersion。
// 如果 predictedLive 与 live 的 managedFields 处理不对称，或 dry-run 结果包含 transient 字段，会如何造成误报/漏报？
// 提示：思考幂等性（同一输入多次 dry-run 是否一致）、webhook 变更剔除依赖 TypeResolver 的安全边界。
// ServerSideDiff will execute a k8s server-side apply in dry-run mode with the
// given config. The result will be compared with given live resource to determine
// diff. If config or live are nil it means resource creation or deletion. In this
// no call will be made to kube-api and a simple diff will be returned.
func ServerSideDiff(ctx context.Context, config, live *unstructured.Unstructured, opts ...Option) (*DiffResult, error) {
	if live != nil && config != nil {
		result, err := serverSideDiff(ctx, config, live, opts...)
		if err != nil {
			return nil, fmt.Errorf("serverSideDiff error: %w", err)
		}
		return result, nil
	}
	// Currently, during resource creation a shallow diff (non ServerSide apply
	// based) will be returned. The reasons are:
	// - Saves 1 additional call to KubeAPI
	// - Much lighter/faster diff
	// - This is the existing behaviour users are already used to
	// - No direct benefit to the user
	result, err := handleResourceCreateOrDeleteDiff(config, live)
	if err != nil {
		return nil, fmt.Errorf("error handling resource creation or deletion: %w", err)
	}
	return result, nil
}

// ServerSideDiff will execute a k8s server-side apply in dry-run mode with the
// given config. The result will be compared with given live resource to determine
// diff. Modifications done by mutation webhooks are removed from the diff by default.
// This behaviour can be customized with Option.WithIgnoreMutationWebhook.
func serverSideDiff(ctx context.Context, config, live *unstructured.Unstructured, opts ...Option) (*DiffResult, error) {
	o := applyOptions(opts)
	if o.serverSideDryRunner == nil {
		return nil, errors.New("serverSideDryRunner is null")
	}
	predictedLiveStr, err := o.serverSideDryRunner.Run(ctx, config, o.manager)
	if err != nil {
		return nil, fmt.Errorf("error running server side apply in dryrun mode for resource %s/%s: %w", config.GetKind(), config.GetName(), err)
	}
	predictedLive, err := jsonStrToUnstructured(predictedLiveStr)
	if err != nil {
		return nil, fmt.Errorf("error converting json string to unstructured for resource %s/%s: %w", config.GetKind(), config.GetName(), err)
	}

	if o.ignoreMutationWebhook {
		predictedLive, err = removeWebhookMutation(predictedLive, live, o.typeResolver, o.manager)
		if err != nil {
			return nil, fmt.Errorf("error removing non config mutations for resource %s/%s: %w", config.GetKind(), config.GetName(), err)
		}
	}

	// Remarshal predictedLive to ensure it receives the same normalization as live.
	predictedLive = remarshal(predictedLive, o)

	Normalize(predictedLive, opts...)
	unstructured.RemoveNestedField(predictedLive.Object, "metadata", "managedFields")
	unstructured.RemoveNestedField(predictedLive.Object, "metadata", "resourceVersion")
	unstructured.RemoveNestedField(predictedLive.Object, "metadata", "generation")
	unstructured.RemoveNestedField(predictedLive.Object, "metadata", "annotations", AnnotationLastAppliedConfig)

	Normalize(live, opts...)
	unstructured.RemoveNestedField(live.Object, "metadata", "managedFields")
	unstructured.RemoveNestedField(live.Object, "metadata", "resourceVersion")
	unstructured.RemoveNestedField(live.Object, "metadata", "generation")
	unstructured.RemoveNestedField(live.Object, "metadata", "annotations", AnnotationLastAppliedConfig)

	predictedLiveBytes, err := json.Marshal(predictedLive)
	if err != nil {
		return nil, fmt.Errorf("error marshaling predicted live for resource %s/%s: %w", config.GetKind(), config.GetName(), err)
	}

	liveBytes, err := json.Marshal(live)
	if err != nil {
		return nil, fmt.Errorf("error marshaling live resource %s/%s: %w", config.GetKind(), config.GetName(), err)
	}
	return buildDiffResult(predictedLiveBytes, liveBytes), nil
}

// removeWebhookMutation will compare the predictedLive with live to identify changes done by mutation webhooks.
// Webhook mutations are removed from predictedLive by removing all fields which are not managed by the given 'manager'.
// At this step, we will only have the fields that are managed by the given 'manager'.
// It is then merged with the live state and re-assigned to predictedLive. This means that any
// fields not managed by the specified manager will be reverted with their state from live, including any webhook mutations.
// If the given predictedLive does not have the managedFields, an error will be returned.
func removeWebhookMutation(predictedLive, live *unstructured.Unstructured, typeResolver gescheme.TypeResolver, manager string) (*unstructured.Unstructured, error) {
	plManagedFields := predictedLive.GetManagedFields()
	if len(plManagedFields) == 0 {
		return nil, fmt.Errorf("predictedLive for resource %s/%s must have the managedFields", predictedLive.GetKind(), predictedLive.GetName())
	}
	gvk := predictedLive.GetObjectKind().GroupVersionKind()
	if typeResolver == nil {
		return nil, fmt.Errorf("unable to resolve parseableType for GroupVersionKind %s: no schema resolver", gvk)
	}
	pt, err := typeResolver.Type(gvk)
	if err != nil {
		return nil, fmt.Errorf("unable to resolve parseableType for GroupVersionKind %s: %w", gvk, err)
	}
	if pt == nil {
		return nil, fmt.Errorf("unable to resolve parseableType for GroupVersionKind: %s", gvk)
	}

	typedPredictedLive, err := pt.FromUnstructured(predictedLive.Object)
	if err != nil {
		return nil, fmt.Errorf("error converting predicted live state from unstructured to %s: %w", gvk, err)
	}

	typedLive, err := pt.FromUnstructured(live.Object)
	if err != nil {
		return nil, fmt.Errorf("error converting live state from unstructured to %s: %w", gvk, err)
	}

	managerFieldsSet, err := managerFieldSet(plManagedFields, manager)
	if err != nil {
		return nil, err
	}

	if managerFieldsSet.Empty() {
		return nil, fmt.Errorf("no managed fields found for manager: %s", manager)
	}

	predictedLiveFieldSet, err := typedPredictedLive.ToFieldSet()
	if err != nil {
		return nil, fmt.Errorf("error converting predicted live state to FieldSet: %w", err)
	}

	// Remove fields from predicted live that are not managed by the provided manager
	nonArgoFieldsSet := predictedLiveFieldSet.Difference(managerFieldsSet)

	// Some ancestor paths in nonArgoFieldsSet may have manager-owned descendants
	// that are absent from the set (e.g. fields under x-kubernetes-preserve-unknown-fields,
	// where Kubernetes records only the leaf paths owned by a manager, not every
	// intermediate container path). RemoveItems deletes a path's entire subtree
	// once the path itself is present, so such ancestors must be excluded here to
	// avoid deleting the manager-owned descendants along with them.
	nonArgoFieldsSet = excludeManagerOwnedAncestors(nonArgoFieldsSet, managerFieldsSet)

	// Compare the predicted live with the live resource
	comparison, err := typedLive.Compare(typedPredictedLive)
	if err != nil {
		return nil, fmt.Errorf("error comparing predicted resource to live resource: %w", err)
	}

	if comparison.Removed != nil && !comparison.Removed.Empty() {
		// exclude the removed fields not owned by this manager from the comparison
		comparison.Removed = comparison.Removed.Difference(nonArgoFieldsSet)

		// SSA only removes fields the applier owned. Anything else missing from predictedLive was
		// removed by another actor after live was read from the cache, so it is not a diff.
		liveManagerFieldsSet, err := managerFieldSet(live.GetManagedFields(), manager)
		if err != nil {
			return nil, err
		}
		// A path counts as owned if it or a descendant is owned (see excludeManagerOwnedAncestors).
		notOwned := excludeManagerOwnedAncestors(comparison.Removed.Difference(liveManagerFieldsSet), liveManagerFieldsSet)
		comparison.Removed = comparison.Removed.Difference(notOwned)
	}

	// In case any of the removed fields cause schema violations, we will keep those fields
	nonArgoFieldsSet = filterOutCompositeKeyFields(typedPredictedLive, nonArgoFieldsSet)
	typedPredictedLive = typedPredictedLive.RemoveItems(nonArgoFieldsSet)

	// Apply the predicted live state to the live state to get a diff without mutation webhook fields
	typedPredictedLive, err = typedLive.Merge(typedPredictedLive)

	if err != nil {
		return nil, fmt.Errorf("error applying predicted live to live state: %w", err)
	}

	// After applying the predicted live to live state, this would cause any removed fields to be restored.
	// We need to re-remove these from predicted live.
	typedPredictedLive = typedPredictedLive.RemoveItems(comparison.Removed)

	plu := typedPredictedLive.AsValue().Unstructured()
	pl, ok := plu.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("error converting live typedValue: expected map got %T", plu)
	}
	return &unstructured.Unstructured{Object: pl}, nil
}

// managerFieldSet returns the union of the fields owned by manager across entries.
func managerFieldSet(entries []metav1.ManagedFieldsEntry, manager string) (*fieldpath.Set, error) {
	managerFieldsSet := &fieldpath.Set{}
	for _, mfEntry := range entries {
		if mfEntry.Manager != manager {
			continue
		}
		managedFieldsSet := &fieldpath.Set{}
		if err := managedFieldsSet.FromJSON(bytes.NewReader(mfEntry.FieldsV1.Raw)); err != nil {
			return nil, fmt.Errorf("error building managedFields set: %w", err)
		}
		managerFieldsSet = managerFieldsSet.Union(managedFieldsSet)
	}
	return managerFieldsSet, nil
}

// excludeManagerOwnedAncestors removes any path from toRemove that has at
// least one strict descendant present in managerFieldsSet, i.e. owned by the
// manager. This is needed because a *fieldpath.Set can contain a path as a
// member of an ancestor's set even when a descendant of that path is a
// separate, distinct member of the manager's set: removing the ancestor would
// otherwise drop the manager-owned descendant too. Paths in toRemove are
// assumed to already exclude exact matches in managerFieldsSet (the caller
// builds toRemove via Difference(managerFieldsSet)), so only strict
// descendants need to be considered here.
func excludeManagerOwnedAncestors(toRemove, managerFieldsSet *fieldpath.Set) *fieldpath.Set {
	filtered := fieldpath.NewSet()
	toRemove.Iterate(func(path fieldpath.Path) {
		ownedSubtree := managerFieldsSet
		for _, pe := range path {
			ownedSubtree = ownedSubtree.WithPrefix(pe)
			if ownedSubtree.Empty() {
				break
			}
		}
		if ownedSubtree.Empty() {
			filtered.Insert(path)
		}
	})
	return filtered
}

// filterOutCompositeKeyFields filters out fields that are part of composite keys in associative lists.
// These fields must be preserved to maintain list element identity during merge operations.
func filterOutCompositeKeyFields(typedValue *typed.TypedValue, fieldsToRemove *fieldpath.Set) *fieldpath.Set {
	filteredFields := fieldpath.NewSet()

	fieldsToRemove.Iterate(func(fieldPath fieldpath.Path) {
		isCompositeKey := isCompositeKeyField(fieldPath)
		if !isCompositeKey {
			// Only keep fields that are NOT composite keys - these are safe to remove
			filteredFields.Insert(fieldPath)
		}
	})

	return filteredFields
}

// isCompositeKeyField checks if a field path represents a field that is part of a composite key
// in an associative list by examining the PathElement structure.
// Example: .spec.containers[name="nginx"].ports[containerPort=80,protocol="TCP"].protocol
// The path elements include:
//   - PathElement{Key: {name: "nginx"}} - single key (not composite)
//   - PathElement{Key: {containerPort: 80, protocol: "TCP"}} - composite key with 2 fields
func isCompositeKeyField(fieldPath fieldpath.Path) bool {
	if len(fieldPath) == 0 {
		return false
	}

	// Get the last path element
	lastElement := fieldPath[len(fieldPath)-1]
	if lastElement.FieldName == nil {
		return false
	}
	finalFieldName := *lastElement.FieldName

	// Look backwards through the path to find the most recent associative list key
	for i := len(fieldPath) - 2; i >= 0; i-- {
		pe := fieldPath[i]
		if pe.Key == nil {
			continue
		}
		if len(*pe.Key) <= 1 {
			continue
		}
		// This is a composite key
		for _, keyField := range *pe.Key {
			if keyField.Name == finalFieldName {
				return true
			}
		}
	}

	return false
}

func jsonStrToUnstructured(jsonString string) (*unstructured.Unstructured, error) {
	res := make(map[string]any)
	err := json.Unmarshal([]byte(jsonString), &res)
	if err != nil {
		return nil, fmt.Errorf("unmarshal error: %w", err)
	}
	return &unstructured.Unstructured{Object: res}, nil
}

func buildDiffResult(predictedBytes []byte, liveBytes []byte) *DiffResult {
	return &DiffResult{
		Modified:       !bytes.Equal(liveBytes, predictedBytes),
		NormalizedLive: liveBytes,
		PredictedLive:  predictedBytes,
	}
}

// TwoWayDiff performs a three-way diff and uses specified config as a recently applied config
func TwoWayDiff(config, live *unstructured.Unstructured) (*DiffResult, error) {
	if live != nil && config != nil {
		return ThreeWayDiff(config, config.DeepCopy(), live)
	}
	return handleResourceCreateOrDeleteDiff(config, live)
}

// handleResourceCreateOrDeleteDiff will calculate the diff in case of resource creation or
// deletion. Expects that config or live is nil which means that the resource is being
// created or being deleted. Will return error if both are nil or if none are nil.
func handleResourceCreateOrDeleteDiff(config, live *unstructured.Unstructured) (*DiffResult, error) {
	if live != nil && config != nil {
		return nil, errors.New("unnexpected state: expected live or config to be null: not create or delete operation")
	}
	if live != nil {
		liveData, err := json.Marshal(live)
		if err != nil {
			return nil, fmt.Errorf("error marshaling live resource: %w", err)
		}
		return &DiffResult{Modified: false, NormalizedLive: liveData, PredictedLive: []byte("null")}, nil
	} else if config != nil {
		predictedLiveData, err := json.Marshal(config.Object)
		if err != nil {
			return nil, fmt.Errorf("error marshaling config resource: %w", err)
		}
		return &DiffResult{Modified: true, NormalizedLive: []byte("null"), PredictedLive: predictedLiveData}, nil
	}
	return nil, errors.New("both live and config are null objects")
}

// generateSchemeDefaultPatch runs the scheme default functions on the given parameter, and
// return a patch representing the delta vs the origin parameter object.
func generateSchemeDefaultPatch(kubeObj runtime.Object) ([]byte, error) {
	// 1) Call scheme defaulter functions on a clone of our k8s resource object
	patched := kubeObj.DeepCopyObject()
	gescheme.Scheme.Default(patched)

	// 2) Compare the original object (pre-defaulter funcs) with patched object (post-default funcs),
	// and generate a patch that can be applied against the original
	// The last argument only tells the patch which type it is for, so it needs no copy.
	patch, success, err := CreateTwoWayMergePatch(kubeObj, patched, kubeObj)

	// Ignore empty patch: this only means that kubescheme.Scheme.Default(...) made no changes.
	if string(patch) == "{}" && err == nil {
		success = true
	}
	if err != nil || !success {
		if err == nil && !success {
			err = errors.New("empty result")
		}
		return nil, err
	}

	return patch, err
}

// applyPatch executes kubernetes server side patch:
// uses corresponding data structure, applies appropriate defaults and executes strategic merge patch
func applyPatch(liveBytes []byte, patchBytes []byte, newVersionedObject func() (runtime.Object, error)) ([]byte, []byte, error) {
	// Construct an empty instance of the object we are applying a patch against
	predictedLive, err := newVersionedObject()
	if err != nil {
		return nil, nil, err
	}

	// Apply the patchBytes patch against liveBytes, using predictedLive to indicate the k8s data type
	predictedLiveBytes, err := strategicpatch.StrategicMergePatch(liveBytes, patchBytes, predictedLive)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to construct strategic merge patch: %w", err)
	}

	// Unmarshal predictedLiveBytes into predictedLive; note that this will discard JSON fields in predictedLiveBytes
	// which are not in the predictedLive struct. predictedLive is thus "tainted" and we should not use it directly.
	if err = json.Unmarshal(predictedLiveBytes, &predictedLive); err == nil {
		// 1) Calls 'kubescheme.Scheme.Default(predictedLive)' and generates a patch containing the delta of that
		// call, which can then be applied to predictedLiveBytes.
		//
		// Why do we do this? Since predictedLive is "tainted" (missing extra fields), we cannot use it to populate
		// predictedLiveBytes, BUT we still need predictedLive itself in order to call the default scheme functions.
		// So, we call the default scheme functions on the "tainted" struct, to generate a patch, and then
		// apply that patch to the untainted JSON.
		patch, err := generateSchemeDefaultPatch(predictedLive)
		if err != nil {
			return nil, nil, err
		}

		// 2) Apply the default-funcs patch against the original "untainted" JSON
		// This allows us to apply the scheme default values generated above, against JSON that does not fully conform
		// to its k8s resource type (eg the JSON may contain those invalid fields that we do not wish to discard).
		// An empty patch (the defaults changed nothing) leaves the JSON as it is.
		if string(patch) != "{}" {
			predictedLiveBytes, err = strategicpatch.StrategicMergePatch(predictedLiveBytes, patch, predictedLive)
			if err != nil {
				return nil, nil, fmt.Errorf("failed to construct strategic merge patch for predicted state: %w", err)
			}
		}

		// 3) Unmarshall into a map[string]any, then back into byte[], to ensure the fields
		// are sorted in a consistent order (we do the same below, so that they can be
		// lexicographically compared with one another)
		var result map[string]any
		err = json.Unmarshal([]byte(predictedLiveBytes), &result)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to unmarshal strategic merge patch for predicted state: %w", err)
		}
		predictedLiveBytes, err = json.Marshal(result)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to marshal strategic merge patch for predicted state: %w", err)
		}
	}

	live, err := newVersionedObject()
	if err != nil {
		return nil, nil, err
	}

	// As above, unknown JSON fields in liveBytes will be discarded in the unmarshalling to 'live'.
	// However, this is much less likely since liveBytes is coming from a live k8s instance which
	// has already accepted those resources. Regardless, we still treat 'live' as tainted.
	if err = json.Unmarshal(liveBytes, live); err == nil {
		// As above, indirectly apply the schema defaults against liveBytes
		patch, err := generateSchemeDefaultPatch(live)
		if err != nil {
			return nil, nil, err
		}
		if string(patch) != "{}" {
			liveBytes, err = strategicpatch.StrategicMergePatch(liveBytes, patch, live)
			if err != nil {
				return nil, nil, fmt.Errorf("failed to construct strategic merge patch for live state: %w", err)
			}
		}

		// Ensure the fields are sorted in a consistent order (as above)
		var result map[string]any
		err = json.Unmarshal([]byte(liveBytes), &result)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to unmarshal strategic merge patch for live state: %w", err)
		}
		liveBytes, err = json.Marshal(result)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to marshal strategic merge patch for live state: %w", err)
		}
	}

	return liveBytes, predictedLiveBytes, nil
}

// 【函数导读】ThreeWayDiff：客户端三方合并（kubectl diff 等价逻辑）。
// 输入 orig（last-applied-configuration 反序列化）、config（期望）、live（现状）。
// 步骤：先对 orig/config 去除 metadata.namespace 与空 annotations（避免无意义差异）→ threeWayMergePatch 计算补丁：
// 若 GVK 能命中内置 scheme 则用 strategicpatch 三方合并（含 StatefulSet volumeClaimTemplates 特殊 workaround），
// 否则退化为 JSON Merge Patch（并从 live 中扣除 orig 未声明的字段）→ 将补丁应用到 live 得到 predictedLive →
// 与 live 一起交给 buildDiffResult。
// [学习思考] 同一个三路输入，命中内置 scheme 时走 StrategicMergePatch（可按 struct tag 合并 list、保留默认字段），
// 未命中时走 JSON Merge Patch 且会从 live 中移除 orig 里没有的字段。这种“两套语义”的不对称会如何影响 CRD/未知类型
// 的误报率？提示：考虑 CRD 的 list 合并语义、服务端默认值、以及该分支作为长期兼容边界的取舍。
// ThreeWayDiff performs a diff with the understanding of how to incorporate the
// last-applied-configuration annotation in the diff.
// Inputs are assumed to be stripped of type information
func ThreeWayDiff(orig, config, live *unstructured.Unstructured) (*DiffResult, error) {
	orig = removeNamespaceAnnotation(orig)
	config = removeNamespaceAnnotation(config)

	// 1. calculate a 3-way merge patch
	patchBytes, newVersionedObject, err := threeWayMergePatch(orig, config, live)
	if err != nil {
		return nil, err
	}

	// 2. get expected live object by applying the patch against the live object
	liveBytes, err := json.Marshal(live)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal live state: %w", err)
	}

	var predictedLiveBytes []byte
	// If orig/config/live represents a registered scheme...
	if newVersionedObject != nil {
		// Apply patch while applying scheme defaults
		liveBytes, predictedLiveBytes, err = applyPatch(liveBytes, patchBytes, newVersionedObject)
		if err != nil {
			return nil, err
		}
	} else {
		// Otherwise, merge patch directly as JSON
		predictedLiveBytes, err = jsonpatch.MergePatch(liveBytes, patchBytes)
		if err != nil {
			return nil, fmt.Errorf("failed to construct merge patch for predicted state: %w", err)
		}
	}

	return buildDiffResult(predictedLiveBytes, liveBytes), nil
}

// removeNamespaceAnnotation remove the namespace and an empty annotation map from the metadata.
// The namespace field is present in live (namespaced) objects, but not necessarily present in
// config or last-applied. This results in a diff which we don't care about. We delete the two so
// that the diff is more relevant.
func removeNamespaceAnnotation(orig *unstructured.Unstructured) *unstructured.Unstructured {
	orig = orig.DeepCopy()
	if metadataIf, ok := orig.Object["metadata"]; ok {
		metadata := metadataIf.(map[string]any)
		delete(metadata, "namespace")
		if annotationsIf, ok := metadata["annotations"]; ok {
			shouldDelete := false
			if annotationsIf == nil {
				shouldDelete = true
			} else {
				annotation, ok := annotationsIf.(map[string]any)
				if ok && len(annotation) == 0 {
					shouldDelete = true
				}
			}
			if shouldDelete {
				delete(metadata, "annotations")
			}
		}
	}
	return orig
}

// StatefulSet requires special handling since it embeds PersistentVolumeClaim resource.
// K8S API server applies additional default field which we cannot reproduce on client side.
// So workaround is to remove all "defaulted" fields from 'volumeClaimTemplates' of live resource.
func statefulSetWorkaround(orig, live *unstructured.Unstructured) *unstructured.Unstructured {
	origTemplate, ok, err := unstructured.NestedSlice(orig.Object, "spec", "volumeClaimTemplates")
	if !ok || err != nil {
		return live
	}

	liveTemplate, ok, err := unstructured.NestedSlice(live.Object, "spec", "volumeClaimTemplates")
	if !ok || err != nil {
		return live
	}
	live = live.DeepCopy()

	_ = unstructured.SetNestedField(live.Object, jsonutil.RemoveListFields(origTemplate, liveTemplate), "spec", "volumeClaimTemplates")
	return live
}

func threeWayMergePatch(orig, config, live *unstructured.Unstructured) ([]byte, func() (runtime.Object, error), error) {
	origBytes, err := json.Marshal(orig.Object)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to marshal original object: %w", err)
	}
	configBytes, err := json.Marshal(config.Object)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to marshal config object: %w", err)
	}

	if versionedObject, err := scheme.Scheme.New(orig.GroupVersionKind()); err == nil {
		gk := orig.GroupVersionKind().GroupKind()
		if (gk.Group == "apps" || gk.Group == "extensions") && gk.Kind == "StatefulSet" {
			live = statefulSetWorkaround(orig, live)
		}

		liveBytes, err := json.Marshal(live.Object)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to marshal live object: %w", err)
		}

		lookupPatchMeta, err := strategicpatch.NewPatchMetaFromStruct(versionedObject)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to construct lookup patch: %w", err)
		}
		patch, err := strategicpatch.CreateThreeWayMergePatch(origBytes, configBytes, liveBytes, lookupPatchMeta, true)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to construct thre way merge patch: %w", err)
		}
		newVersionedObject := func() (runtime.Object, error) {
			return scheme.Scheme.New(orig.GroupVersionKind())
		}
		return patch, newVersionedObject, nil
	}
	// Remove defaulted fields from the live object.
	// This subtracts any extra fields in the live object which are not present in last-applied-configuration.
	live = &unstructured.Unstructured{Object: jsonutil.RemoveMapFields(orig.Object, live.Object)}

	liveBytes, err := json.Marshal(live.Object)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to marshal live object: %w", err)
	}

	patch, err := jsonmergepatch.CreateThreeWayJSONMergePatch(origBytes, configBytes, liveBytes)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to construct thre way merge patch: %w", err)
	}
	return patch, nil, nil
}

// 【函数导读】GetLastAppliedConfigAnnotation：从 live 的注解中读取并反序列化
// kubectl.kubernetes.io/last-applied-configuration，作为三方合并的 orig（“上次应用时的期望”）。
// live 为 nil 或注解缺失返回 nil, nil（不视为错误），仅 JSON 非法时返回错误；Diff 中读取失败会记录日志并降级为两方 diff。
func GetLastAppliedConfigAnnotation(live *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	if live == nil {
		return nil, nil
	}
	annotations := live.GetAnnotations()
	lastAppliedStr, ok := annotations[corev1.LastAppliedConfigAnnotation]
	if !ok {
		return nil, nil
	}
	var obj unstructured.Unstructured
	err := json.Unmarshal([]byte(lastAppliedStr), &obj)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal %s in %s: %w", corev1.LastAppliedConfigAnnotation, live.GetName(), err)
	}
	return &obj, nil
}

// 【函数导读】DiffArray：批量比对封装。要求 configArray 与 liveArray 长度严格一致（按索引一一对应，代表同一组资源），
// 串行逐项调用 Diff，任一项出错即整体失败返回；聚合 Modified 为各项逻辑或。
// [学习思考] 当前按索引串行遍历并在首个错误处短路返回，而 SSD 路径每次 Diff 都可能触发一次 apiserver dry-run。
// 如果改为并发执行，需要守住哪些不变量？提示：结果顺序与下标对应、错误聚合/取消（context）、dry-run 限流与重试幂等。
// DiffArray performs a diff on a list of unstructured objects. Objects are expected to match
// environments
func DiffArray(ctx context.Context, configArray, liveArray []*unstructured.Unstructured, opts ...Option) (*DiffResultList, error) {
	numItems := len(configArray)
	if len(liveArray) != numItems {
		return nil, errors.New("left and right arrays have mismatched lengths")
	}

	diffResultList := DiffResultList{
		Diffs: make([]DiffResult, numItems),
	}
	for i := range numItems {
		config := configArray[i]
		live := liveArray[i]
		diffRes, err := Diff(ctx, config, live, opts...)
		if err != nil {
			return nil, err
		}
		diffResultList.Diffs[i] = *diffRes
		if diffRes.Modified {
			diffResultList.Modified = true
		}
	}
	return &diffResultList, nil
}

// 【函数导读】Normalize：比对前的统一归一化入口（原地修改传入对象）。
// 固定清理 metadata.creationTimestamp，并按 GVK 分派到专用归一化：Secret（NormalizeSecret 处理 stringData/空值）、
// RBAC Role/ClusterRole、Endpoints；随后在未设置 skipFullNormalize 时调用注入的 o.normalizer（忽略差异、已知类型归一化），
// 其错误只记录日志不向上返回。SSD 路径通过 WithSkipFullNormalize 跳过最后一步，由 SSD 自身在 dry-run 后执行归一化。
// [学习思考] Normalize 直接修改调用方传入的对象，且对 normalizer 的错误采取“吞掉并记日志”的容错策略。
// 这对调用方的对象所有权、缓存复用以及一致性意味着什么？若自定义 Normalizer 出错，静默继续比对是否会掩盖真实差异？
// 提示：结合控制器缓存中对象是否深拷贝、以及 SSD 路径“归一化时机后移”的设计权衡。
func Normalize(un *unstructured.Unstructured, opts ...Option) {
	if un == nil {
		return
	}
	o := applyOptions(opts)

	// creationTimestamp is sometimes set to null in the config when exported (e.g. SealedSecrets)
	// Removing the field allows a cleaner diff.
	unstructured.RemoveNestedField(un.Object, "metadata", "creationTimestamp")

	gvk := un.GroupVersionKind()
	switch {
	case gvk.Group == "" && gvk.Kind == "Secret":
		NormalizeSecret(un, opts...)
	case gvk.Group == "rbac.authorization.k8s.io" && (gvk.Kind == "ClusterRole" || gvk.Kind == "Role"):
		normalizeRole(un, o)
	case gvk.Group == "" && gvk.Kind == "Endpoints":
		normalizeEndpoint(un, o)
	}

	// Skip the full normalization (ignoreDifferences + knownTypes) for server-side diff
	// In the case an ignoreDifferences field is required, it needs to be present in the config
	// before server-side diff is calculated and normalized before final comparison.
	if !o.skipFullNormalize {
		err := o.normalizer.Normalize(un)
		if err != nil {
			o.log.Error(err, fmt.Sprintf("Failed to normalize %s/%s/%s", un.GroupVersionKind(), un.GetNamespace(), un.GetName()))
		}
	}
}

// NormalizeSecret mutates the supplied object and encodes stringData to data, and converts nils to
// empty strings. If the object is not a secret, or is an invalid secret, then returns the same object.
func NormalizeSecret(un *unstructured.Unstructured, opts ...Option) {
	if un == nil {
		return
	}
	gvk := un.GroupVersionKind()
	if gvk.Group != "" || gvk.Kind != "Secret" {
		return
	}

	// move stringData to data section
	if stringData, found, err := unstructured.NestedMap(un.Object, "stringData"); found && err == nil {
		var data map[string]any
		data, found, _ = unstructured.NestedMap(un.Object, "data")
		if !found {
			data = make(map[string]any)
		}

		// base64 encode string values and add non-string values as is.
		// This ensures that the apply fails if the secret is invalid.
		for k, v := range stringData {
			strVal, ok := v.(string)
			if ok {
				data[k] = base64.StdEncoding.EncodeToString([]byte(strVal))
			} else {
				data[k] = v
			}
		}

		err := unstructured.SetNestedField(un.Object, data, "data")
		if err == nil {
			delete(un.Object, "stringData")
		}
	}

	o := applyOptions(opts)
	var secret corev1.Secret
	err := runtime.DefaultUnstructuredConverter.FromUnstructured(un.Object, &secret)
	if err != nil {
		o.log.Error(err, "Failed to convert from unstructured into Secret")
		return
	}
	// We normalize nils to empty string to handle: https://github.com/argoproj/argo-cd/issues/943
	for k, v := range secret.Data {
		if len(v) == 0 {
			secret.Data[k] = []byte("")
		}
	}
	newObj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&secret)
	if err != nil {
		o.log.Error(err, "object unable to convert from secret")
		return
	}
	if secret.Data != nil {
		err = unstructured.SetNestedField(un.Object, newObj["data"], "data")
		if err != nil {
			o.log.Error(err, "failed to set secret.data")
			return
		}
	}
}

// normalizeEndpoint normalizes endpoint meaning that EndpointSubsets are sorted lexicographically
func normalizeEndpoint(un *unstructured.Unstructured, o options) {
	if un == nil {
		return
	}
	gvk := un.GroupVersionKind()
	if gvk.Group != "" || gvk.Kind != "Endpoints" {
		return
	}
	//nolint:staticcheck // SA1019: corev1.Endpoints is deprecated in v1.33+, but we need to keep it for backward compatibility
	var ep corev1.Endpoints
	err := runtime.DefaultUnstructuredConverter.FromUnstructured(un.Object, &ep)
	if err != nil {
		o.log.Error(err, "Failed to convert from unstructured into Endpoints")
		return
	}

	// add default protocol to subsets ports if it is empty
	for s := range ep.Subsets {
		subset := &ep.Subsets[s]
		for p := range subset.Ports {
			port := &subset.Ports[p]
			if port.Protocol == "" {
				port.Protocol = corev1.ProtocolTCP
			}
		}
	}

	endpoints.SortSubsets(ep.Subsets)

	newObj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&ep)
	if err != nil {
		o.log.Info(fmt.Sprintf(couldNotMarshalErrMsg, gvk, err))
		return
	}
	un.Object = newObj
}

// normalizeRole mutates the supplied Role/ClusterRole and sets rules to null if it is an empty list or an aggregated role
func normalizeRole(un *unstructured.Unstructured, o options) {
	if un == nil {
		return
	}
	gvk := un.GroupVersionKind()
	if gvk.Group != "rbac.authorization.k8s.io" || (gvk.Kind != "Role" && gvk.Kind != "ClusterRole") {
		return
	}

	// Check whether the role we're checking is an aggregation role. If it is, we ignore any differences in rules.
	if o.ignoreAggregatedRoles {
		aggrIf, ok := un.Object["aggregationRule"]
		if ok {
			_, ok = aggrIf.(map[string]any)
			if !ok {
				o.log.Info(fmt.Sprintf("Malformed aggregationRule in resource '%s', won't modify.", un.GetName()))
			} else {
				un.Object["rules"] = nil
			}
		}
	}

	rulesIf, ok := un.Object["rules"]
	if !ok {
		return
	}
	rules, ok := rulesIf.([]any)
	if !ok {
		return
	}
	if rules != nil && len(rules) == 0 {
		un.Object["rules"] = nil
	}
}

// CreateTwoWayMergePatch is a helper to construct a two-way merge patch from objects (instead of bytes)
func CreateTwoWayMergePatch(orig, new, dataStruct any) ([]byte, bool, error) {
	origBytes, err := json.Marshal(orig)
	if err != nil {
		return nil, false, fmt.Errorf("failed to marshal orig object: %w", err)
	}
	newBytes, err := json.Marshal(new)
	if err != nil {
		return nil, false, fmt.Errorf("failed to marshal new object: %w", err)
	}
	if bytes.Equal(origBytes, newBytes) {
		// Identical objects always give the empty patch, so there is nothing to compute.
		return []byte("{}"), false, nil
	}
	patch, err := strategicpatch.CreateTwoWayMergePatch(origBytes, newBytes, dataStruct)
	if err != nil {
		return nil, false, fmt.Errorf("failed to create two way merge patch: %w", err)
	}
	return patch, string(patch) != "{}", nil
}

// HideSecretData replaces secret data & optional annotations values in specified target, live secrets and in the last
// applied configuration annotation of both the target and live secrets with plus(+). Also preserves differences between
// target, live and last applied config values. E.g. if all three are equal the values would be replaced with same number of plus(+). If all are different then number of plus(+)
// in replacement should be different.
func HideSecretData(target *unstructured.Unstructured, live *unstructured.Unstructured, hideAnnotations map[string]bool) (*unstructured.Unstructured, *unstructured.Unstructured, error) {
	var liveLastAppliedAnnotation *unstructured.Unstructured
	var targetLastAppliedAnnotation *unstructured.Unstructured
	var liveLastAppliedInvalid, targetLastAppliedInvalid bool
	if live != nil {
		var err error
		liveLastAppliedAnnotation, err = GetLastAppliedConfigAnnotation(live)
		liveLastAppliedInvalid = err != nil
		live = live.DeepCopy()
	}
	if target != nil {
		var err error
		targetLastAppliedAnnotation, err = GetLastAppliedConfigAnnotation(target)
		targetLastAppliedInvalid = err != nil
		target = target.DeepCopy()
	}

	keys := map[string]bool{}
	for _, obj := range []*unstructured.Unstructured{target, live, targetLastAppliedAnnotation, liveLastAppliedAnnotation} {
		if obj == nil {
			continue
		}
		NormalizeSecret(obj)
		if data, found, err := unstructured.NestedMap(obj.Object, "data"); found && err == nil {
			for k := range data {
				keys[k] = true
			}
		}
	}

	var err error
	target, live, targetLastAppliedAnnotation, liveLastAppliedAnnotation, err = hide(target, live, targetLastAppliedAnnotation, liveLastAppliedAnnotation, keys, "data")
	if err != nil {
		return nil, nil, err
	}

	target, live, targetLastAppliedAnnotation, liveLastAppliedAnnotation, err = hide(target, live, targetLastAppliedAnnotation, liveLastAppliedAnnotation, hideAnnotations, "metadata", "annotations")
	if err != nil {
		return nil, nil, err
	}

	if live != nil && (liveLastAppliedAnnotation != nil || liveLastAppliedInvalid) {
		annotations := live.GetAnnotations()
		if annotations == nil {
			annotations = make(map[string]string)
		}
		// special case: hide "kubectl.kubernetes.io/last-applied-configuration" annotation
		if _, ok := hideAnnotations[corev1.LastAppliedConfigAnnotation]; ok || liveLastAppliedInvalid {
			annotations[corev1.LastAppliedConfigAnnotation] = replacement
		} else {
			lastAppliedData, err := json.Marshal(liveLastAppliedAnnotation)
			if err != nil {
				return nil, nil, fmt.Errorf("error marshaling json: %w", err)
			}
			annotations[corev1.LastAppliedConfigAnnotation] = string(lastAppliedData)
		}
		live.SetAnnotations(annotations)
	}
	if target != nil && (targetLastAppliedAnnotation != nil || targetLastAppliedInvalid) {
		annotations := target.GetAnnotations()
		if annotations == nil {
			annotations = make(map[string]string)
		}
		// special case: hide "kubectl.kubernetes.io/last-applied-configuration" annotation
		if _, ok := hideAnnotations[corev1.LastAppliedConfigAnnotation]; ok || targetLastAppliedInvalid {
			annotations[corev1.LastAppliedConfigAnnotation] = replacement
		} else {
			lastAppliedData, err := json.Marshal(targetLastAppliedAnnotation)
			if err != nil {
				return nil, nil, fmt.Errorf("error marshaling json: %w", err)
			}
			annotations[corev1.LastAppliedConfigAnnotation] = string(lastAppliedData)
		}
		target.SetAnnotations(annotations)
	}
	return target, live, nil
}

func hide(target, live, targetLastAppliedAnnotation, liveLastAppliedAnnotation *unstructured.Unstructured, keys map[string]bool, fields ...string) (*unstructured.Unstructured, *unstructured.Unstructured, *unstructured.Unstructured, *unstructured.Unstructured, error) {
	for k := range keys {
		// we use "+" rather than the more common "*"
		nextReplacement := replacement
		valToReplacement := make(map[string]string)
		for _, obj := range []*unstructured.Unstructured{target, live, targetLastAppliedAnnotation, liveLastAppliedAnnotation} {
			var data map[string]any
			if obj != nil {
				// handles an edge case when secret data has nil value
				// https://github.com/argoproj/argo-cd/issues/5584
				dataValue, ok, _ := unstructured.NestedFieldCopy(obj.Object, fields...)
				if ok {
					if dataValue == nil {
						continue
					}
				}
				var err error
				data, _, err = unstructured.NestedMap(obj.Object, fields...)
				if err != nil {
					return nil, nil, nil, nil, fmt.Errorf("unstructured.NestedMap error: %w", err)
				}
			}
			if data == nil {
				data = make(map[string]any)
			}
			valData, ok := data[k]
			if !ok {
				continue
			}
			val := toString(valData)
			replacement, ok := valToReplacement[val]
			if !ok {
				replacement = nextReplacement
				nextReplacement = nextReplacement + "++++"
				valToReplacement[val] = replacement
			}
			data[k] = replacement
			err := unstructured.SetNestedField(obj.Object, data, fields...)
			if err != nil {
				return nil, nil, nil, nil, fmt.Errorf("unstructured.SetNestedField error: %w", err)
			}
		}
	}
	return target, live, targetLastAppliedAnnotation, liveLastAppliedAnnotation, nil
}

func toString(val any) string {
	if val == nil {
		return ""
	}
	return fmt.Sprintf("%s", val)
}

// remarshal checks resource kind and version and re-marshal using corresponding struct custom marshaller.
// This ensures that expected resource state is formatter same as actual resource state in kubernetes
// and allows to find differences between actual and target states more accurately.
// Remarshalling also strips any type information (e.g. float64 vs. int) from the unstructured
// object. This is important for diffing since it will cause godiff to report a false difference.
func remarshal(obj *unstructured.Unstructured, o options) *unstructured.Unstructured {
	data, err := json.Marshal(obj)
	if err != nil {
		panic(err)
	}

	// Unmarshal again to strip type information (e.g. float64 vs. int) from the unstructured
	// object. This is important for diffing since it will cause godiff to report a false difference.
	var newUn unstructured.Unstructured
	err = json.Unmarshal(data, &newUn)
	if err != nil {
		panic(err)
	}
	obj = &newUn

	gvk := obj.GroupVersionKind()
	item, err := scheme.Scheme.New(obj.GroupVersionKind())
	if err != nil {
		// This is common. the scheme is not registered
		o.log.V(1).Info(fmt.Sprintf("Could not create new object of type %s: %v", gvk, err))
		return obj
	}
	// This will drop any omitempty fields, perform resource conversion etc...
	unmarshalledObj := reflect.New(reflect.TypeOf(item).Elem()).Interface()
	// Unmarshal data into unmarshalledObj, but detect if there are any unknown fields that are not
	// found in the target GVK object. The v2 API is faster than v1 and matches field names
	// case-sensitively, like the API server. Its stricter defaults (no duplicate names, valid
	// UTF-8) hold because data is json.Marshal output.
	if err := jsonv2.Unmarshal(data, unmarshalledObj, jsonv2.RejectUnknownMembers(true)); err != nil {
		// Likely a field present in obj that is not present in the GVK type, or user
		// may have specified an invalid spec in git, so return original object
		o.log.V(1).Info(fmt.Sprintf(couldNotMarshalErrMsg, gvk, err))
		return obj
	}
	unstrBody, err := runtime.DefaultUnstructuredConverter.ToUnstructured(unmarshalledObj)
	if err != nil {
		o.log.V(1).Info(fmt.Sprintf(couldNotMarshalErrMsg, gvk, err))
		return obj
	}
	// Remove all default values specified by custom formatter (e.g. creationTimestamp)
	unstrBody = jsonutil.RemoveMapFields(obj.Object, unstrBody)
	return &unstructured.Unstructured{Object: unstrBody}
}
