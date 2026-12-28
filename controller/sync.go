package controller

// 【文件导读】
//
// 1) 定位：本文件属于学习阶段 3B（Application 同步编排桥接层），是主链路 B
//    「Controller -> gitops-engine SyncContext」的核心桥接实现。它把 Application 的
//    同步请求（OperationState + SyncOperation）、CompareAppState 得到的差异/协调结果、
//    以及 AppProject / 目标集群（Cluster）上下文，组装成 gitops-engine 的 sync.SyncContext，
//    驱动真正的资源同步/终止，并把结果转换回 Application 的 OperationState。
//
// 2) 核心入口与函数速览：
//    - SyncAppState：同步总入口。依次完成 syncId 生成、SyncWindow 拦截、CompareAppState、
//      共享资源/错误条件检查、目标集群与 REST 配置解析、impersonation 注入、
//      SyncOpt 选项组装（Prune/Replace/SSA/PruneLast/Validate/RespectIgnoreDifferences 等）、
//      SyncContext 初始化与 Sync/Terminate 执行、结果回写 OperationState、写同步历史。
//    - newSyncOperationResult / NewOperationState：OperationState 与 SyncOperationResult 的构造与兜底。
//    - normalizeTargetResources / getMergePatch / applyMergePatch / restoreNonIgnoredFields：
//      RespectIgnoreDifferences=true 时，用 live 中被忽略字段的值回填 target，并撤销
//      patchStrategy:"replace" 带来的连带覆盖/丢失/新增（且显式剔除 status 字段）。
//    - validateSyncPermissions：SyncContext 的权限校验回调，检查项目 allow/deny 列表与目标命名空间。
//    - syncWindowPreventsSync：SyncWindow 是否阻止本次同步（Terminating 阶段不被窗口阻塞）。
//    - delayBetweenSyncWaves：挂到 gitops-engine 的 wave 间人工延迟回调（环境变量可调）。
//    - applyDiffImpersonationConfig / getServerSideDiffDryRunApplier / getOpenAPISchemaResolver：
//      为服务端 diff（dry-run apply）复用与同步一致的 impersonation 身份，并提供 OpenAPI schema 解析器。
//
// 3) 上下游调用关系：
//    - 上游：controller 的 Application 调谐链路（appStateManager 在对比/同步流程中调用
//      SyncAppState），以及 appcontroller 的 operation 处理逻辑。
//    - 下游：CompareAppState（util/argo/diff 等）、settingsMgr（是否启用 impersonation / tracking 等）、
//      目标集群 Cluster REST 配置、gitops-engine 的 sync.NewSyncContext / Sync / Terminate / GetState、
//      persistRevisionHistory。
//    - 跨模块契约：SyncContext 通过 SyncOpt 回调（权限校验、健康检查覆盖、资源过滤、
//      wave hook、命名空间修改等）反向调用本文件及 controller 的相关能力，通过 GetState 回传
//      最终 Phase/Message/各资源结果。
//
// 4) 建议阅读顺序：先读 SyncAppState 掌握「校验 -> 选项组装 -> 执行 -> 回写」主干，
//    再读 validateSyncPermissions 与 syncWindowPreventsSync 两个安全/时机边界，
//    随后按需读 normalizeTargetResources 与 delayBetweenSyncWaves，最后读结果构造辅助函数。
//
// 提示：SyncAppState 无返回值，所有失败都通过改写 state.Phase/state.Message 表达，
// 阅读每个 return 分支时请留意它属于 OperationError（不可继续）还是 OperationFailed 等语义差异。
import (
	"context"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"os"
	"reflect"
	"strconv"
	"time"

	"k8s.io/apimachinery/pkg/util/strategicpatch"

	cdcommon "github.com/argoproj/argo-cd/v3/common"

	gitopsDiff "github.com/argoproj/argo-cd/gitops-engine/v3/pkg/diff"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/sync"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/sync/common"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/utils/kube"
	jsonpatch "github.com/evanphx/json-patch"
	log "github.com/sirupsen/logrus"
	otel_codes "go.opentelemetry.io/otel/codes"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"

	"github.com/argoproj/argo-cd/v3/controller/metrics"
	"github.com/argoproj/argo-cd/v3/controller/syncid"
	"github.com/argoproj/argo-cd/v3/pkg/apis/application/v1alpha1"
	applog "github.com/argoproj/argo-cd/v3/util/app/log"
	"github.com/argoproj/argo-cd/v3/util/argo"
	"github.com/argoproj/argo-cd/v3/util/argo/diff"
	kubeutil "github.com/argoproj/argo-cd/v3/util/kube"
	logutils "github.com/argoproj/argo-cd/v3/util/log"
	"github.com/argoproj/argo-cd/v3/util/lua"
	"github.com/argoproj/argo-cd/v3/util/settings"
)

const (
	// EnvVarSyncWaveDelay is an environment variable which controls the delay in seconds between
	// each sync-wave
	EnvVarSyncWaveDelay = "ARGOCD_SYNC_WAVE_DELAY"
)

// getOpenAPISchemaResolver returns a new resolver that fetches the OpenAPI schemas of the given
// cluster on demand. Use one per operation.
// getOpenAPISchemaResolver 从 liveStateCache 的集群缓存中取出目标集群的 OpenAPI schema 解析器。
// 每次操作单独取一个，用于按需查询 CRD 等类型的 patch 元数据。
func (m *appStateManager) getOpenAPISchemaResolver(server *v1alpha1.Cluster) (kube.OpenAPISchemaResolver, error) {
	cluster, err := m.liveStateCache.GetClusterCache(server)
	if err != nil {
		return nil, err
	}
	return cluster.NewOpenAPISchemaResolver(), nil
}

// getServerSideDiffDryRunApplier will return the kubectl implementation of the KubeApplier
// interface that provides functionality to dry run apply kubernetes resources. Returns a
// cleanup function that must be called to remove the generated kube config for this
// server.
// getServerSideDiffDryRunApplier 返回用于服务端 diff 的 dry-run applier（内部走 kubectl 实现），
// 并注入与同步路径一致的 impersonation 配置；返回的 cleanup 必须在操作结束后调用，用于清理临时 kubeconfig。
func (m *appStateManager) getServerSideDiffDryRunApplier(cluster *v1alpha1.Cluster, project *v1alpha1.AppProject, app *v1alpha1.Application) (gitopsDiff.KubeApplier, func(), error) {
	rawConfig, err := cluster.RawRestConfig()
	if err != nil {
		return nil, nil, fmt.Errorf("error getting cluster REST config: %w", err)
	}
	// When impersonation is enabled, the dry-run apply is executed as the ServiceAccount
	// derived from the AppProject's destinationServiceAccounts, matching the identity used
	// by the sync operation.
	if err := m.applyDiffImpersonationConfig(rawConfig, project, app, cluster); err != nil {
		return nil, nil, err
	}
	ops, cleanup, err := kubeutil.ManageServerSideDiffDryRuns(rawConfig, m.onKubectlRun)
	if err != nil {
		return nil, nil, fmt.Errorf("error creating kubectl ResourceOperations: %w", err)
	}
	return ops, cleanup, nil
}

// applyDiffImpersonationConfig sets the impersonation headers on the given REST config
// so that the server-side diff dry-run runs as the same ServiceAccount used by sync.
// It mirrors the sync path's behaviour, including honoring the impersonation-enforced
// setting: when impersonation is enabled but no matching destinationServiceAccount is
// found, enforcement causes the diff to fail rather than silently fall back to the
// controller credential (the dry-run apply is authorized by the API server as a patch,
// so falling back would require the standing cluster credential to hold patch authority).
// applyDiffImpersonationConfig 按 AppProject 的 destinationServiceAccounts 推导出要 impersonate 的
// ServiceAccount，并写入 REST Config 的 Impersonate 字段，使服务端 diff 的 dry-run apply 与真实同步
// 使用同一身份。若启用了强制 impersonation 但未匹配到 SA，则直接报错，避免静默回退到 controller 身份；
// 非强制模式下允许回退到 controller 的 ServiceAccount。
func (m *appStateManager) applyDiffImpersonationConfig(config *rest.Config, project *v1alpha1.AppProject, app *v1alpha1.Application, destCluster *v1alpha1.Cluster) error {
	logEntry := log.WithFields(applog.GetAppLogFields(app))

	impersonationEnabled, err := m.settingsMgr.IsImpersonationEnabled()
	if err != nil {
		return fmt.Errorf("error getting impersonation setting: %w", err)
	}
	if !impersonationEnabled {
		return nil
	}
	serviceAccountToImpersonate, err := settings.DeriveServiceAccountToImpersonate(project, app, destCluster)
	if err != nil {
		return fmt.Errorf("error deriving service account to impersonate: %w", err)
	}
	if serviceAccountToImpersonate == "" {
		// No matching service account found - check enforcement.
		impersonationEnforced, err := m.settingsMgr.IsImpersonationEnforced()
		if err != nil {
			return fmt.Errorf("error getting impersonation enforcement setting: %w", err)
		}
		if impersonationEnforced {
			return fmt.Errorf("no matching service account found for destination server %s and namespace %s", destCluster.Server, app.Spec.Destination.Namespace)
		}
		// Non-enforced mode: fall back to the controller credential, consistent with sync.
		logEntry.Debugf("server-side diff: no matching service account found for impersonation (project: %s, server: %s, namespace: %s), falling back to controller service account", project.Name, destCluster.Server, app.Spec.Destination.Namespace)
		return nil
	}
	logEntry.Debugf("server-side diff: impersonating service account %q, matching sync", serviceAccountToImpersonate)
	config.Impersonate = rest.ImpersonationConfig{
		UserName: serviceAccountToImpersonate,
	}
	return nil
}

// NewOperationState 用给定的 Operation 初始化一个处于 Running 阶段的 OperationState，并记录开始时间。
func NewOperationState(operation v1alpha1.Operation) *v1alpha1.OperationState {
	return &v1alpha1.OperationState{
		Phase:     common.OperationRunning,
		Operation: operation,
		StartedAt: metav1.Now(),
	}
}

// newSyncOperationResult 在 OperationState 尚无 SyncResult 时做兜底初始化：
// 若 SyncOperation 显式指定了 Source/Sources 则采用它，否则回退到 Application.Spec 的源；
// Revision/Revisions 先沿用操作请求中的（可能还是分支名或 HEAD 等模糊值），
// 待 CompareAppState 解析出具体 commit SHA 后会在 SyncAppState 中回写覆盖。
func newSyncOperationResult(app *v1alpha1.Application, op v1alpha1.SyncOperation) *v1alpha1.SyncOperationResult {
	syncRes := &v1alpha1.SyncOperationResult{}

	if len(op.Sources) > 0 || op.Source != nil {
		// specific source specified in the SyncOperation
		if op.Source != nil {
			syncRes.Source = *op.Source
		}
		syncRes.Sources = op.Sources
	} else {
		// normal sync case, get sources from the spec
		syncRes.Sources = app.Spec.Sources
		syncRes.Source = app.Spec.GetSource()
	}

	// Sync requests might be requested with ambiguous revisions (e.g. master, HEAD, v1.2.3).
	// This can change meaning when resuming operations (e.g a hook sync). After calculating a
	// concrete git commit SHA, the revision of the SyncOperationResult will be updated with the SHA
	syncRes.Revision = op.Revision
	syncRes.Revisions = op.Revisions
	return syncRes
}

// SyncAppState 是 Application 同步/终止操作的总入口（主链路 B 的桥接核心）。
//
// 职责与流程：
//   - 生成 syncId 并校验 Operation.Sync 非空；必要时用 newSyncOperationResult 补齐 SyncResult。
//   - SyncWindow 拦截：若窗口禁止同步且当前不是 Terminating，则记录消息并直接返回（终止请求不受窗口限制）。
//   - 调用 CompareAppState 得到差异/协调结果；把解析出的具体 commit SHA 回写进 SyncResult.Revision(s)，
//     以便中断后恢复时仍指向同一版本。
//   - 校验共享资源（FailOnSharedResource=true）与 ComparisonError/InvalidSpecError 条件，不满足则终止操作。
//   - 解析目标集群、RawRestConfig/RESTConfig（包一层 metrics transport）、resourceOverrides，并换算
//     PrunePropagationPolicy、客户端 apply 迁移 manager、trackingMethod、installationID。
//   - 按是否启用 impersonation 推导并注入要模拟的 ServiceAccount（强制模式未匹配则报错）。
//   - 选项组装：把 SyncOperation 的 SyncOptions/SyncStrategy/Resources/DryRun 等翻译成一组 sync.SyncOpt，
//     包括日志/健康覆盖/权限校验回调/资源过滤回调/初始状态无状态恢复/wave hook 延迟/PruneLast/
//     ApplyOutOfSyncOnly/Replace/SSA/客户端迁移/PruneConfirmed/SkipDryRunOnMissingResource/CreateNamespace 等。
//   - 若 RespectIgnoreDifferences=true，先用 normalizeTargetResources 把 live 中被忽略字段的值回填到 target。
//   - 通过 sync.NewSyncContext 创建上下文（defer cleanup），Terminating 调 Terminate(ctx)，否则调 Sync(ctx)；
//     用 GetState 取回最终 Phase/Message/各资源结果，并逐条做消息增强后回写到 state.SyncResult.Resources。
//   - 非 DryRun、未限定单资源、且成功时调用 persistRevisionHistory 记录同步历史。
//
// 状态与副作用：本函数无返回值、无显式锁；它直接原地修改传入的 *v1alpha1.OperationState（Phase/Message/
// SyncResult 等），并依赖调用方在合适时机持久化 Application 状态；同时持有 SyncContext 的 cleanup 资源、
// 可能通过 impersonation 改写 REST 配置、可能触发 history 持久化。
//
// [学习思考] SyncAppState 在操作中途失败（例如 CompareAppState 之后某步报错）直接 return 时，
// 会遗留 Syncing 中的状态吗？结合「state.Phase 由调用方持久化」「syncId 每次重新生成」
// 「SyncResult.Resources 先置 nil 再重写」这几点，思考：中断后重试/恢复时如何保证不重复执行或漏记结果？
// 提示：关注 state.Phase 的初值与最终一次性赋值、GetState 的输出，以及 Terminating 分支走 Terminate 的语义。
func (m *appStateManager) SyncAppState(ctx context.Context, app *v1alpha1.Application, project *v1alpha1.AppProject, state *v1alpha1.OperationState) {
	ctx, span := tracer.Start(ctx, "controller.SyncAppState")
	setAppTraceAttrs(span, app)
	// SyncAppState is void; it signals failure through state.Phase rather than a return value, so
	// map a terminal failed phase onto the span status at exit (mirroring traceutil.EndSpan).
	defer func() {
		if state.Phase.Failed() {
			span.SetStatus(otel_codes.Error, state.Message)
		}
		span.End()
	}()
	syncId, err := syncid.Generate()
	if err != nil {
		state.Phase = common.OperationError
		state.Message = fmt.Sprintf("Failed to generate sync ID: %v", err)
		return
	}
	logEntry := log.WithFields(applog.GetAppLogFields(app)).WithField("syncId", syncId)

	if state.Operation.Sync == nil {
		state.Phase = common.OperationError
		state.Message = "Invalid operation request: no operation specified"
		return
	}

	syncOp := *state.Operation.Sync

	if state.SyncResult == nil {
		state.SyncResult = newSyncOperationResult(app, syncOp)
	}

	// A terminate request must not be blocked by a sync window. Otherwise an operation that is
	// no longer allowed to sync by its window can never be terminated and stays in the
	// terminating phase forever.
	if isBlocked, err := syncWindowPreventsSync(app, project); isBlocked && state.Phase != common.OperationTerminating {
		// If the operation is currently running, simply let the user know the sync is blocked by a current sync window
		if state.Phase == common.OperationRunning {
			state.Message = "Sync operation blocked by sync window"
			if err != nil {
				state.Message = fmt.Sprintf("%s: %v", state.Message, err)
			}
		}
		return
	}

	revisions := state.SyncResult.Revisions
	sources := state.SyncResult.Sources
	isMultiSourceSync := len(sources) > 0
	if !isMultiSourceSync {
		sources = []v1alpha1.ApplicationSource{state.SyncResult.Source}
		revisions = []string{state.SyncResult.Revision}
	}

	// ignore error if CompareStateRepoError, this shouldn't happen as noRevisionCache is true
	compareResult, err := m.CompareAppState(ctx, app, project, revisions, sources, false, true, syncOp.Manifests, isMultiSourceSync)
	if err != nil && !stderrors.Is(err, ErrCompareStateRepo) {
		state.Phase = common.OperationError
		state.Message = err.Error()
		return
	}

	// We are now guaranteed to have a concrete commit SHA. Save this in the sync result revision so that we remember
	// what we should be syncing to when resuming operations.
	state.SyncResult.Revision = compareResult.syncStatus.Revision
	state.SyncResult.Revisions = compareResult.syncStatus.Revisions

	// validates if it should fail the sync on that revision if it finds shared resources
	hasSharedResource, sharedResourceMessage := hasSharedResourceCondition(app)
	if syncOp.SyncOptions.HasOption("FailOnSharedResource=true") && hasSharedResource {
		state.Phase = common.OperationFailed
		state.Message = "Shared resource found: " + sharedResourceMessage
		return
	}

	// If there are any comparison or spec errors error conditions do not perform the operation
	if errConditions := app.Status.GetConditions(map[v1alpha1.ApplicationConditionType]bool{
		v1alpha1.ApplicationConditionComparisonError:  true,
		v1alpha1.ApplicationConditionInvalidSpecError: true,
	}); len(errConditions) > 0 {
		state.Phase = common.OperationError
		state.Message = argo.FormatAppConditions(errConditions)
		return
	}

	destCluster, err := argo.GetDestinationCluster(ctx, app.Spec.Destination, m.db)
	if err != nil {
		state.Phase = common.OperationError
		state.Message = fmt.Sprintf("Failed to get destination cluster: %v", err)
		return
	}

	rawConfig, err := destCluster.RawRestConfig()
	if err != nil {
		state.Phase = common.OperationError
		state.Message = err.Error()
		return
	}

	clusterRESTConfig, err := destCluster.RESTConfig()
	if err != nil {
		state.Phase = common.OperationError
		state.Message = err.Error()
		return
	}
	restConfig := metrics.AddMetricsTransportWrapper(m.metricsServer, app, clusterRESTConfig)

	resourceOverrides, err := m.settingsMgr.GetResourceOverrides()
	if err != nil {
		state.Phase = common.OperationError
		state.Message = fmt.Sprintf("Failed to load resource overrides: %v", err)
		return
	}

	initialResourcesRes := make([]common.ResourceSyncResult, len(state.SyncResult.Resources))
	for i, res := range state.SyncResult.Resources {
		key := kube.ResourceKey{Group: res.Group, Kind: res.Kind, Namespace: res.Namespace, Name: res.Name}
		initialResourcesRes[i] = common.ResourceSyncResult{
			ResourceKey: key,
			Message:     res.Message,
			Status:      res.Status,
			HookPhase:   res.HookPhase,
			HookType:    res.HookType,
			SyncPhase:   res.SyncPhase,
			Version:     res.Version,
			Images:      res.Images,
			Order:       i + 1,
		}
	}

	prunePropagationPolicy := metav1.DeletePropagationForeground
	switch {
	case syncOp.SyncOptions.HasOption("PrunePropagationPolicy=background"):
		prunePropagationPolicy = metav1.DeletePropagationBackground
	case syncOp.SyncOptions.HasOption("PrunePropagationPolicy=foreground"):
		prunePropagationPolicy = metav1.DeletePropagationForeground
	case syncOp.SyncOptions.HasOption("PrunePropagationPolicy=orphan"):
		prunePropagationPolicy = metav1.DeletePropagationOrphan
	}

	clientSideApplyManager := common.DefaultClientSideApplyMigrationManager
	// Check for custom field manager from application annotation
	if managerValue := app.GetAnnotation(cdcommon.AnnotationClientSideApplyMigrationManager); managerValue != "" {
		clientSideApplyManager = managerValue
	}

	reconciliationResult := compareResult.reconciliationResult

	// if RespectIgnoreDifferences is enabled, it should normalize the target
	// resources which in this case applies the live values in the configured
	// ignore differences fields.
	if syncOp.SyncOptions.HasOption("RespectIgnoreDifferences=true") {
		// Reuse the comparison's resolver so schemas it already fetched aren't fetched again.
		schemaResolver := compareResult.diffConfig.OpenAPISchemaResolver()
		if schemaResolver == nil {
			schemaResolver, err = m.getOpenAPISchemaResolver(destCluster)
			if err != nil {
				state.Phase = common.OperationError
				state.Message = fmt.Sprintf("failed to get OpenAPI schema resolver: %v", err)
				return
			}
		}

		patchedTargets, err := normalizeTargetResources(schemaResolver, compareResult)
		if err != nil {
			state.Phase = common.OperationError
			state.Message = fmt.Sprintf("Failed to normalize target resources: %s", err)
			return
		}
		reconciliationResult.Target = patchedTargets
	}

	installationID, err := m.settingsMgr.GetInstallationID()
	if err != nil {
		log.Errorf("Could not get installation ID: %v", err)
		return
	}
	trackingMethod, err := m.settingsMgr.GetTrackingMethod()
	if err != nil {
		log.Errorf("Could not get trackingMethod: %v", err)
		return
	}

	impersonationEnabled, err := m.settingsMgr.IsImpersonationEnabled()
	if err != nil {
		log.Errorf("could not get impersonation feature flag: %v", err)
		return
	}
	if impersonationEnabled {
		serviceAccountToImpersonate, err := settings.DeriveServiceAccountToImpersonate(project, app, destCluster)
		if err != nil {
			state.Phase = common.OperationError
			state.Message = fmt.Sprintf("failed to derive service account to impersonate: %v", err)
			return
		}

		if serviceAccountToImpersonate == "" {
			// No matching service account found - check enforcement
			impersonationEnforced, enforcedErr := m.settingsMgr.IsImpersonationEnforced()
			if enforcedErr != nil {
				log.Errorf("could not get impersonation enforcement flag: %v", enforcedErr)
				state.Phase = common.OperationError
				state.Message = fmt.Sprintf("failed to check impersonation enforcement setting: %v", enforcedErr)
				return
			}

			if impersonationEnforced {
				state.Phase = common.OperationError
				state.Message = fmt.Sprintf("no matching service account found for destination server %s and namespace %s", destCluster.Server, app.Spec.Destination.Namespace)
				return
			}

			// Non-enforced mode: log info and continue with controller SA
			logEntry.Infof("no matching service account found for impersonation (project: %s, server: %s, namespace: %s), falling back to controller service account", project.Name, destCluster.Server, app.Spec.Destination.Namespace)
		} else {
			logEntry = logEntry.WithFields(log.Fields{"impersonationEnabled": "true", "serviceAccount": serviceAccountToImpersonate})
			// set the impersonation headers.
			rawConfig.Impersonate = rest.ImpersonationConfig{
				UserName: serviceAccountToImpersonate,
			}
			restConfig.Impersonate = rest.ImpersonationConfig{
				UserName: serviceAccountToImpersonate,
			}
		}
	}

	opts := []sync.SyncOpt{
		sync.WithLogr(logutils.NewLogrusLogger(logEntry)),
		sync.WithHealthOverride(lua.ResourceHealthOverrides(resourceOverrides)),
		sync.WithPermissionValidator(func(un *unstructured.Unstructured, res *metav1.APIResource) error {
			return validateSyncPermissions(project, destCluster, func(proj string) ([]*v1alpha1.Cluster, error) {
				return m.db.GetProjectClusters(ctx, proj)
			}, un, res)
		}),
		sync.WithOperationSettings(syncOp.DryRun, syncOp.Prune, syncOp.SyncStrategy.Force(), syncOp.IsApplyStrategy() || len(syncOp.Resources) > 0),
		sync.WithInitialState(state.Phase, state.Message, initialResourcesRes, state.StartedAt),
		sync.WithResourcesFilter(func(key kube.ResourceKey, target *unstructured.Unstructured, live *unstructured.Unstructured) bool {
			return (len(syncOp.Resources) == 0 ||
				isPostDeleteHook(target) ||
				isPreDeleteHook(target) ||
				argo.ContainsSyncResource(key.Name, key.Namespace, schema.GroupVersionKind{Kind: key.Kind, Group: key.Group}, syncOp.Resources)) &&
				m.isSelfReferencedObj(live, target, app.GetName(), v1alpha1.TrackingMethod(trackingMethod), installationID)
		}),
		sync.WithManifestValidation(!syncOp.SyncOptions.HasOption(common.SyncOptionsDisableValidation)),
		sync.WithSyncWaveHook(delayBetweenSyncWaves),
		sync.WithPruneLast(syncOp.SyncOptions.HasOption(common.SyncOptionPruneLast)),
		sync.WithResourceModificationChecker(syncOp.SyncOptions.HasOption("ApplyOutOfSyncOnly=true"), compareResult.diffResultList),
		sync.WithPrunePropagationPolicy(&prunePropagationPolicy),
		sync.WithReplace(syncOp.SyncOptions.HasOption(common.SyncOptionReplace)),
		sync.WithServerSideApply(syncOp.SyncOptions.HasOption(common.SyncOptionServerSideApply)),
		sync.WithServerSideApplyManager(cdcommon.ArgoCDSSAManager),
		sync.WithClientSideApplyMigration(
			!syncOp.SyncOptions.HasOption(common.SyncOptionDisableClientSideApplyMigration),
			clientSideApplyManager,
		),
		sync.WithPruneConfirmed(app.IsDeletionConfirmed(state.StartedAt.Time)),
		sync.WithDefaultPruneOption(syncOp.SyncOptions.GetOptionValue(common.SyncOptionPrune)),
		sync.WithSkipDryRunOnMissingResource(syncOp.SyncOptions.HasOption(common.SyncOptionSkipDryRunOnMissingResource)),
	}

	if syncOp.SyncOptions.HasOption("CreateNamespace=true") {
		opts = append(opts, sync.WithNamespaceModifier(syncNamespace(app.Spec.SyncPolicy)))
	}

	syncCtx, cleanup, err := sync.NewSyncContext(
		compareResult.syncStatus.Revision,
		reconciliationResult,
		restConfig,
		rawConfig,
		m.kubectl,
		app.Spec.Destination.Namespace,
		opts...,
	)
	if err != nil {
		state.Phase = common.OperationError
		state.Message = fmt.Sprintf("failed to initialize sync context: %v", err)
		return
	}

	defer cleanup()

	start := time.Now()

	if state.Phase == common.OperationTerminating {
		syncCtx.Terminate(ctx)
	} else {
		syncCtx.Sync(ctx)
	}
	var resState []common.ResourceSyncResult
	state.Phase, state.Message, resState = syncCtx.GetState()
	state.SyncResult.Resources = nil

	if app.Spec.SyncPolicy != nil {
		state.SyncResult.ManagedNamespaceMetadata = app.Spec.SyncPolicy.ManagedNamespaceMetadata
	}

	var apiVersion []kube.APIResourceInfo
	for _, res := range resState {
		augmentedMsg, err := argo.AugmentSyncMsg(res, func() ([]kube.APIResourceInfo, error) {
			if apiVersion == nil {
				_, apiVersion, err = m.liveStateCache.GetVersionsInfo(destCluster)
				if err != nil {
					return nil, fmt.Errorf("failed to get version info from the target cluster %q", destCluster.Server)
				}
			}
			return apiVersion, nil
		})

		if err != nil {
			log.Errorf("using the original message since: %v", err)
		} else {
			res.Message = augmentedMsg
		}

		state.SyncResult.Resources = append(state.SyncResult.Resources, &v1alpha1.ResourceResult{
			HookType:  res.HookType,
			Group:     res.ResourceKey.Group,
			Kind:      res.ResourceKey.Kind,
			Namespace: res.ResourceKey.Namespace,
			Name:      res.ResourceKey.Name,
			Version:   res.Version,
			SyncPhase: res.SyncPhase,
			HookPhase: res.HookPhase,
			Status:    res.Status,
			Message:   res.Message,
			Images:    res.Images,
		})
	}

	logEntry.WithField("duration", time.Since(start)).Info("sync/terminate complete")

	if !syncOp.DryRun && len(syncOp.Resources) == 0 && state.Phase.Successful() {
		err := m.persistRevisionHistory(app, compareResult.syncStatus.Revision, compareResult.syncStatus.ComparedTo.Source, compareResult.syncStatus.Revisions, compareResult.syncStatus.ComparedTo.Sources, isMultiSourceSync, state)
		if err != nil {
			state.Phase = common.OperationError
			state.Message = fmt.Sprintf("failed to record sync to history: %v", err)
		}
	}
}

// normalizeTargetResources modifies target resources to ensure ignored fields are not touched during synchronization:
//   - applies normalization to the target resources based on the live resources
//   - copies ignored fields from the matching live resources: apply normalizer to the live resource,
//     calculates the patch performed by normalizer and applies the patch to the target resource
// normalizeTargetResources 在 RespectIgnoreDifferences=true 时改写目标资源（target），
// 使同步应用时不会覆盖掉用户在 ignoreDifferences 中声明忽略的 live 字段：
//  1. 先把 live 与 target 一起做 diff.Normalize 归一化；
//  2. 对每对 live/target 计算「归一化后的 live -> 原始 live」的合并补丁（忽略差异字段在归一化时被剥离，
//     因此差值正好代表被忽略字段的 live 值）；
//  3. 把该补丁应用到归一化后的 target 上，得到 patchedTarget；
//  4. 显式移除 status 字段，避免 SSA 下 controller 成为 status 的共享字段管理者（冻结过期 status）；
//  5. 调用 restoreNonIgnoredFields 撤销因 patchStrategy:"replace" 原子替换父字段而误伤的非忽略字段。
// 补丁元数据优先用内置 Kubernetes scheme 的 Go 结构推断，CRD 等则回退到 OpenAPI schemaResolver。
// 返回与 reconciliationResult.Live 等长的 patchedTargets 切片。
//
// [学习思考] 为什么要在打补丁前把 live 和 normalizedLive 的 `status` 字段都删掉？若不删，
// 在服务端 apply（ArgoCDSSAManager）下会对哪些资源（特别是自定义 status 子资源之外的资源）
// 造成难以自愈的状态冻结？另外，若 GetOpenAPISchemaResolver 失败时直接报错 vs 退化为 JSON merge patch，
// 在正确性与可用性之间该如何取舍？
// 提示：思考 field manager 共享所有权、target 与 live 两侧语义对齐、以及 CRD 无 Go struct 时的元数据来源。
func normalizeTargetResources(schemaResolver kube.OpenAPISchemaResolver, cr *comparisonResult) ([]*unstructured.Unstructured, error) {
	// Normalize live and target resources (cleaning or aligning them)
	normalized, err := diff.Normalize(cr.reconciliationResult.Live, cr.reconciliationResult.Target, cr.diffConfig)
	if err != nil {
		return nil, err
	}

	patchedTargets := []*unstructured.Unstructured{}

	for idx, live := range cr.reconciliationResult.Live {
		normalizedTarget := normalized.Targets[idx]
		if normalizedTarget == nil {
			patchedTargets = append(patchedTargets, nil)
			continue
		}
		gvk := normalizedTarget.GroupVersionKind()

		originalTarget := cr.reconciliationResult.Target[idx]
		if live == nil {
			// No live resource, just use target
			patchedTargets = append(patchedTargets, originalTarget)
			continue
		}

		var (
			lookupPatchMeta strategicpatch.LookupPatchMeta
			versionedObject any
		)

		// Load patch meta struct or OpenAPI schema for CRDs
		if versionedObject, err = scheme.Scheme.New(gvk); err == nil {
			if lookupPatchMeta, err = strategicpatch.NewPatchMetaFromStruct(versionedObject); err != nil {
				return nil, err
			}
		} else if schemaResolver != nil {
			if lookupPatchMeta, err = schemaResolver.LookupPatchMeta(gvk); err != nil {
				return nil, fmt.Errorf("failed to get patch metadata of %s/%s: %w", gvk.Kind, live.GetName(), err)
			}
		}

		// RespectIgnoreDifferences preserves ignored fields by copying their live
		// values into the target that is applied during sync. `status` must be
		// excluded from that copy: it is owned by the resource's own controller,
		// never by the sync. Merging live `status` into the apply makes the sync
		// field manager (ArgoCDSSAManager, "argocd-controller") a co-owner of
		// `status` under server-side apply. For resources without a /status
		// subresource (e.g. argoproj.io/Application) this freezes a stale
		// status.operationState.phase that the controller can no longer correct.
		liveForPatch, normalizedLiveForPatch := live, normalized.Lives[idx]
		liveForPatch = liveForPatch.DeepCopy()
		unstructured.RemoveNestedField(liveForPatch.Object, "status")

		if normalizedLiveForPatch != nil {
			normalizedLiveForPatch = normalizedLiveForPatch.DeepCopy()
			unstructured.RemoveNestedField(normalizedLiveForPatch.Object, "status")
		}

		// Calculate live patch
		livePatch, err := getMergePatch(normalizedLiveForPatch, liveForPatch, lookupPatchMeta)
		if err != nil {
			return nil, err
		}

		patchedTarget, err := applyMergePatch(normalizedTarget, livePatch, versionedObject, lookupPatchMeta)
		if err != nil {
			return nil, err
		}

		// Restore non-ignored fields that may have been overwritten due to
		// patchStrategy:"replace" on a parent field (e.g. policy/v1 PDB selector).
		// Strategic merge patch treats "replace" fields as atomic, so patching in
		// one ignored sub-field pulls the entire parent from live, clobbering
		// non-ignored sibling fields. We detect and undo this here.
		var normalizedLiveObj map[string]any
		if normalized.Lives[idx] != nil {
			normalizedLiveObj = normalized.Lives[idx].Object
		}
		restoreNonIgnoredFields(patchedTarget.Object, originalTarget.Object, normalizedTarget.Object, normalizedLiveObj)

		patchedTargets = append(patchedTargets, patchedTarget)
	}

	return patchedTargets, nil
}

// getMergePatch calculates and returns the patch between the original and the
// modified unstructures.
// getMergePatch 计算 original -> modified 的补丁：有 patch 元数据时走三路策略合并补丁，
// 否则退化为 RFC 6902/7386 风格的 JSON merge patch。
func getMergePatch(original, modified *unstructured.Unstructured, lookupPatchMeta strategicpatch.LookupPatchMeta) ([]byte, error) {
	originalJSON, err := original.MarshalJSON()
	if err != nil {
		return nil, err
	}
	modifiedJSON, err := modified.MarshalJSON()
	if err != nil {
		return nil, err
	}
	if lookupPatchMeta != nil {
		return strategicpatch.CreateThreeWayMergePatch(modifiedJSON, modifiedJSON, originalJSON, lookupPatchMeta, true)
	}

	return jsonpatch.CreateMergePatch(originalJSON, modifiedJSON)
}

// applyMergePatch will apply the given patch in the obj and return the patched unstructure.
// applyMergePatch 按可用信息选择补丁方式（内置类型用策略合并、仅元数据用 LookupPatchMeta 合并、
// 否则用 JSON merge patch），并将结果解码为 Unstructured 对象。
func applyMergePatch(obj *unstructured.Unstructured, patch []byte, versionedObject any, meta strategicpatch.LookupPatchMeta) (*unstructured.Unstructured, error) {
	originalJSON, err := obj.MarshalJSON()
	if err != nil {
		return nil, err
	}
	var patchedJSON []byte
	switch {
	case versionedObject != nil:
		patchedJSON, err = strategicpatch.StrategicMergePatch(originalJSON, patch, versionedObject)
	case meta != nil:
		var originalMap, patchMap map[string]any
		if err := json.Unmarshal(originalJSON, &originalMap); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(patch, &patchMap); err != nil {
			return nil, err
		}

		patchedMap, err := strategicpatch.StrategicMergeMapPatchUsingLookupPatchMeta(originalMap, patchMap, meta)
		if err != nil {
			return nil, err
		}
		patchedJSON, err = json.Marshal(patchedMap)
		if err != nil {
			return nil, err
		}
	default:
		patchedJSON, err = jsonpatch.MergePatch(originalJSON, patch)
	}
	if err != nil {
		return nil, err
	}

	patchedObj := &unstructured.Unstructured{}
	_, _, err = unstructured.UnstructuredJSONScheme.Decode(patchedJSON, nil, patchedObj)
	if err != nil {
		return nil, err
	}
	return patchedObj, nil
}

// restoreNonIgnoredFields walks patched, original, normalized (target), and
// normalizedLive in parallel. It corrects three classes of collateral damage
// caused by patchStrategy:"replace" treating a parent field as atomic:
//
//  1. Overwrite — a non-ignored value was replaced with the live value.
//  2. Drop — a non-ignored key was removed because live lacks it.
//  3. Add — a non-ignored live-only key leaked into the patched target.
//
// A field is considered "not ignored" when normalizedTarget == originalTarget
// for that field (the normalizer left it alone). For live-only keys (pass 2),
// a key is non-ignored if it exists in normalizedLive (the normalizer did not
// strip it from live).
// restoreNonIgnoredFields 并行遍历 patched / original(target) / normalizedTarget / normalizedLive，
// 修复 patchStrategy:"replace" 把父字段当整体原子替换带来的三类连带伤害：
// 覆盖（非忽略值被 live 值替换）、丢失（live 缺少时误删 key）、新增（live 独有的非忽略 key 泄漏进来）。
// 判定「非忽略」的依据：normalizedTarget == originalTarget（normalizer 未触碰该字段）；
// live 独有 key 则以是否存在于 normalizedLive 判定。递归进入 map 字段。
func restoreNonIgnoredFields(patched, original, normalizedTarget, normalizedLive map[string]any) {
	// Pass 1: restore non-ignored fields that were overwritten or dropped.
	for key, originalVal := range original {
		patchedVal, inPatched := patched[key]
		normalizedVal, inNormalized := normalizedTarget[key]

		patchedMap, patchedIsMap := patchedVal.(map[string]any)
		originalMap, originalIsMap := originalVal.(map[string]any)
		normalizedMap, normalizedIsMap := normalizedVal.(map[string]any)

		if inPatched && patchedIsMap && originalIsMap && normalizedIsMap {
			var normalizedLiveMap map[string]any
			if v, ok := normalizedLive[key].(map[string]any); ok {
				normalizedLiveMap = v
			}
			restoreNonIgnoredFields(patchedMap, originalMap, normalizedMap, normalizedLiveMap)
			continue
		}

		// Leaf, type-changed, or missing field.
		// If normalized == original, the normalizer did not touch this field,
		// so it is not ignored and should keep the original (target) value.
		if inNormalized && reflect.DeepEqual(normalizedVal, originalVal) && (!inPatched || !reflect.DeepEqual(patchedVal, originalVal)) {
			patched[key] = originalVal
		}
	}

	// Pass 2: remove non-ignored keys that were introduced into patched from
	// the live object via replace-strategy collateral but do not exist in the
	// original target. A key is non-ignored if it exists in normalizedLive
	// (the normalizer did not strip it). Ignored live-only keys are kept —
	// they were intentionally copied by the livePatch.
	for key := range patched {
		if _, inOriginal := original[key]; inOriginal {
			continue
		}
		if _, inNormalizedLive := normalizedLive[key]; inNormalizedLive {
			delete(patched, key)
		}
	}
}

// hasSharedResourceCondition will check if the Application has any resource that has already
// been synced by another Application. If the resource is found in another Application it returns
// true along with a human readable message of which specific resource has this condition.
// hasSharedResourceCondition 检查 Application 状态条件中是否存在「共享资源警告」
// （目标资源已被其他 Application 同步），返回是否存在及对应可读消息，供 FailOnSharedResource 判定使用。
func hasSharedResourceCondition(app *v1alpha1.Application) (bool, string) {
	for _, condition := range app.Status.Conditions {
		if condition.Type == v1alpha1.ApplicationConditionSharedResourceWarning {
			return true, condition.Message
		}
	}
	return false, ""
}

// delayBetweenSyncWaves is a gitops-engine SyncWaveHook which introduces an artificial delay
// between each sync wave. We introduce an artificial delay in order give other controllers a
// _chance_ to react to the spec change that we just applied. This is important because without
// this, Argo CD will likely assess resource health too quickly (against the stale object), causing
// hooks to fire prematurely. See: https://github.com/argoproj/argo-cd/issues/4669.
// Note, this is not foolproof, since a proper fix would require the CRD record
// status.observedGeneration coupled with a health.lua that verifies
// status.observedGeneration == metadata.generation
// delayBetweenSyncWaves 是挂到 gitops-engine 的 SyncWaveHook 回调：在非最后一个 wave 结束后
// 人为 sleep 一段时间（默认 2 秒，可由环境变量 ARGOCD_SYNC_WAVE_DELAY 覆盖），
// 给其他控制器留出响应 spec 变化并更新 status 的时间，避免 Argo CD 过早基于旧对象评估健康度、
// 导致 hook 提前触发。注意它是阻塞式同步 sleep，且并非完备方案（理想做法需结合 observedGeneration）。
//
// [学习思考] 在 wave 之间做固定 sleep 是一种「用时间换一致性」的启发式折中：
// 它如何影响大应用同步的总耗时与超时预算？若同时有多个 Application 并发同步，这种全局 sleep
// 会带来什么资源/吞吐问题？有没有更确定性的替代方案（例如等待 status.observedGeneration 追平 generation）？
// 提示：关注回调传入的 finalWave 与 wave 序号参数被忽略这一点，以及阻塞 goroutine 的代价。
func delayBetweenSyncWaves(_ common.SyncPhase, _ int, finalWave bool) error {
	if !finalWave {
		delaySec := 2
		if delaySecStr := os.Getenv(EnvVarSyncWaveDelay); delaySecStr != "" {
			if val, err := strconv.Atoi(delaySecStr); err == nil {
				delaySec = val
			}
		}
		duration := time.Duration(delaySec) * time.Second
		time.Sleep(duration)
	}
	return nil
}

// syncWindowPreventsSync 判断当前 Application 是否被其 SyncWindow 阻止同步：
// 根据 Operation 是否由人工发起（isManual）和操作开始时间（operationStartTime），
// 调用窗口的 CanSync。窗口规则本身出错时也按「阻止同步」处理（fail-closed）。
// 注意：调用方对 Terminating 阶段需跳过该拦截，否则一个已不被窗口允许的操作将永远无法终止。
//
// [学习思考] 为什么 CanSync 既要传入 isManual 又要传入 operationStartTime，而不是只看「当前时刻」？
// 若一个长耗时同步跨越了窗口边界，或窗口规则解析出错，fail-closed 与 fail-open 分别会带来什么后果？
// 提示：结合「窗口允许人工手动同步 vs 仅允许自动同步」的语义，以及 Terminating 绕过的必要性来思考。
func syncWindowPreventsSync(app *v1alpha1.Application, proj *v1alpha1.AppProject) (bool, error) {
	window := proj.Spec.SyncWindows.Matches(app)
	isManual := false
	var operationStartTime *time.Time
	if app.Status.OperationState != nil {
		isManual = !app.Status.OperationState.Operation.InitiatedBy.Automated
		if !app.Status.OperationState.StartedAt.IsZero() {
			t := app.Status.OperationState.StartedAt.Time
			operationStartTime = &t
		}
	}
	canSync, err := window.CanSync(isManual, operationStartTime)
	if err != nil {
		// prevents sync because sync window has an error
		return true, err
	}
	return !canSync, nil
}

// validateSyncPermissions checks whether the given resource is permitted by the project's
// allow/deny lists and destination rules. It returns an error if the API resource info is nil
// (preventing a nil-pointer panic), if the resource's group/kind is not permitted, or if
// the resource's namespace is not an allowed destination.
// validateSyncPermissions 作为 SyncContext 的权限校验回调，在真正 apply 每个资源前执行：
//  - APIResource 信息为 nil 时直接报错（防止后续 nil 解引用 panic，也属于 fail-closed）；
//  - 校验资源 Group/Kind/Name 是否被 AppProject 的 allow/deny 规则允许；
//  - 对命名空间级资源，再校验其命名空间是否在项目允许的目标范围内（其中项目集群查找由回调注入）。
// 返回首个不通过的错误，nil 表示放行。
//
// [学习思考] 权限校验放在 SyncContext 逐资源回调中，而非一开始一次性全量校验，意味着什么？
// 当权限被中途撤销、或目标命名空间/集群动态变化时，哪种策略能更快阻止越权 apply？
// 另一方面，这种「逐个回调」的设计对并发安全与错误聚合有什么隐含要求？
// 提示：结合 SyncContext 可能并发 apply 多个资源、以及 getProjectClusters 的去缓存查询来看。
func validateSyncPermissions(
	project *v1alpha1.AppProject,
	destCluster *v1alpha1.Cluster,
	getProjectClusters func(string) ([]*v1alpha1.Cluster, error),
	un *unstructured.Unstructured,
	res *metav1.APIResource,
) error {
	if res == nil {
		return fmt.Errorf("failed to get API resource info for %s/%s: unable to verify permissions", un.GroupVersionKind().Group, un.GroupVersionKind().Kind)
	}
	if !project.IsGroupKindNamePermitted(un.GroupVersionKind().GroupKind(), un.GetName(), res.Namespaced) {
		return fmt.Errorf("resource %s:%s is not permitted in project %s", un.GroupVersionKind().Group, un.GroupVersionKind().Kind, project.Name)
	}
	if res.Namespaced {
		permitted, err := project.IsDestinationPermitted(destCluster, un.GetNamespace(), getProjectClusters)
		if err != nil {
			return err
		}

		if !permitted {
			return fmt.Errorf("namespace %v is not permitted in project '%s'", un.GetNamespace(), project.Name)
		}
	}
	return nil
}
