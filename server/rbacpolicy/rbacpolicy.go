package rbacpolicy

// 【文件导读】
// 1）架构定位：本文件属于 Argo CD 3.8.0 的“阶段 4：RBAC 策略执行器（全局 Casbin 策略与 AppProject 角色联判）”，
//    对应主链路 C：所有 API 请求的细粒度鉴权内核。它在内置策略 + 用户自定义 policy.csv 之上，叠加 AppProject 角色策略
//    与 JWT Claims（sub / groups / 项目令牌主体 proj:<project>:<role>）做实时判定，全程只读内存缓存、不发起 API 调用。
// 2）核心速览：
//    - RBACPolicyEnforcer：组合全局 *rbac.Enforcer、AppProject NamespaceLister 与 JWT 组声明 scopes 的鉴权执行器。
//    - NewRBACPolicyEnforcer / SetScopes / GetScopes：构造与组字段配置；scopes 为 nil 时回退 rbac.DefaultScopes。
//    - EnforceClaims：ClaimsEnforcerFunc 实现，按“项目令牌短路 → 项目运行时策略 → 用户名 → 用户组”逐级判定。
//    - getProjectFromRequest：从 rvals（resource/action/object）推断目标 AppProject，是注入项目级运行时策略的唯一入口。
//    - enforceProjectToken：校验 proj:<project>:<role> 主体的项目归属一致后，仅按该项目运行时策略鉴权。
//    - IsProjectSubject / GetProjectRoleFromSubject：项目令牌主体解析工具。
// 3）上下游关系：上游 server/server.go 通过 enf.SetClaimsEnforcerFunc(policyEnf.EnforceClaims) 把它挂进 util/rbac.Enforcer，
//    此后任何以 jwt.Claims 为主体的 Enforce 调用都会回调 EnforceClaims；下游依赖 util/jwt（MapClaims/GetUserIdentifier/GetScopeValues）、
//    util/rbac（CreateEnforcerWithRuntimePolicy/EnforceWithCustomEnforcer/EnforceRuntimePolicy/NormalizeSubject）、
//    只读的 AppProject lister 缓存，以及 v1alpha1.AppProject.ProjectPoliciesString。
// 4）阅读建议：先读 RBACPolicyEnforcer 与 EnforceClaims 主流程，再读 getProjectFromRequest 把握项目解析范围与安全边界，
//    最后读 enforceProjectToken 与两个主体解析函数，体会多租户不变量与运行时策略 enforcer 的缓存复用。

import (
	"strings"

	"github.com/golang-jwt/jwt/v5"
	log "github.com/sirupsen/logrus"

	"github.com/argoproj/argo-cd/v3/pkg/apis/application/v1alpha1"
	applister "github.com/argoproj/argo-cd/v3/pkg/client/listers/application/v1alpha1"
	jwtutil "github.com/argoproj/argo-cd/v3/util/jwt"
	"github.com/argoproj/argo-cd/v3/util/rbac"
)

// 【核心结构体】RBACPolicyEnforcer
// 职责：Argo CD API Server 专用的 RBAC Claims 执行器，把全局策略、AppProject 运行时策略与 JWT 身份/用户组统一到一处判定。
// 字段说明：
//   - enf：底层 *rbac.Enforcer，持有内置策略与用户 policy.csv，并按项目名缓存叠加了运行时策略的 enforcer（policy 文本变化时重建）。
//   - projLister：AppProject 的只读 informer/lister 缓存，鉴权期间只查内存快照，不触发 Kubernetes API 调用。
//   - scopes：从 JWT Claims 中提取用户组所用的 claim 字段名列表（如 groups），nil 时回退 rbac.DefaultScopes。
//
// 并发与一致性：结构体自身无锁，依赖 lister 缓存快照与底层 Enforcer 的锁/缓存；AppProject 角色变更存在 informer 同步延迟。
// 安全不变量：只有从请求中解析出目标 AppProject 时才会叠加该项目的运行时策略，避免任意项目策略跨项目放大权限。
// [学习思考] ① projLister 读的是 informer 缓存，项目角色被移除后存在短暂同步延迟；这个“越权窗口”该如何权衡与收敛？
// 提示：对比直接调 API 的延迟/可用性代价，思考 lister 一致性、缓存 key 与安全边界的取舍。
//
// RBACPolicyEnforcer provides an RBAC Claims Enforcer which additionally consults AppProject
// roles, jwt tokens, and groups. It is backed by a AppProject informer/lister cache and does not
// make any API calls during enforcement.
type RBACPolicyEnforcer struct {
	enf        *rbac.Enforcer
	projLister applister.AppProjectNamespaceLister
	scopes     []string
}

// 【核心函数】NewRBACPolicyEnforcer
// 职责：构造 RBACPolicyEnforcer，注入全局 *rbac.Enforcer 与共享的 AppProject NamespaceLister。
// 说明：scopes 初始为 nil（语义上等价于 rbac.DefaultScopes），由上层按配置调用 SetScopes 覆盖；不启动任何 watch 或后台任务。
//
// NewRBACPolicyEnforcer returns a new RBAC Enforcer for the Argo CD API Server
func NewRBACPolicyEnforcer(enf *rbac.Enforcer, projLister applister.AppProjectNamespaceLister) *RBACPolicyEnforcer {
	return &RBACPolicyEnforcer{
		enf:        enf,
		projLister: projLister,
		scopes:     nil,
	}
}

// 【核心函数】SetScopes / GetScopes
// 职责：配置与读取从 JWT Claims 提取用户组时使用的字段名列表（默认 rbac.DefaultScopes）。
// 并发约定：SetScopes 直接写字段、无锁保护，隐含假设是“服务启动/配置加载期调用一次，之后只读”；
// EnforceClaims 在热路径上直接读 p.scopes 并按 nil 回退默认值，与 GetScopes 语义保持一致。
// [学习思考] ② 若运行期热更新 scopes（例如配置热加载再调 SetScopes），与并发中的 EnforceClaims 会构成什么竞态？
// 提示：Go 内存模型下无同步的切片头读写；对比用 atomic/锁保护或启动期冻结的取舍。
func (p *RBACPolicyEnforcer) SetScopes(scopes []string) {
	p.scopes = scopes
}

func (p *RBACPolicyEnforcer) GetScopes() []string {
	scopes := p.scopes
	if scopes == nil {
		scopes = rbac.DefaultScopes
	}
	return scopes
}

// 【核心函数】IsProjectSubject / GetProjectRoleFromSubject
// 职责：识别形如 "proj:<project>:<role>" 的项目角色主体，返回 (项目名, 角色名, 是否匹配)。
// 边界：用 ":" 切分后必须恰好 3 段且首段为 "proj"，项目名或角色名自身含 ":" 时会被判为普通主体（非法格式）。
func IsProjectSubject(subject string) bool {
	_, _, ok := GetProjectRoleFromSubject(subject)
	return ok
}

func GetProjectRoleFromSubject(subject string) (string, string, bool) {
	parts := strings.Split(subject, ":")
	if len(parts) == 3 && parts[0] == "proj" {
		return parts[1], parts[2], true
	}
	return "", "", false
}

// 【核心函数】EnforceClaims
// 职责：RBAC Claims 鉴权的总入口（由 util/rbac.Enforcer 的 ClaimsEnforcerFunc 回调），返回 true 放行、false 拒绝（fail-closed）。
// 判定流程：
// 第一步，jwtutil.MapClaims 把 claims 规范化为 MapClaims，失败直接拒绝。
// 第二步，jwtutil.GetUserIdentifier 取主体：优先 federated_claims.user_id（Dex 联邦登录），否则回退 sub。
// 第三步，getProjectFromRequest 解析目标 AppProject：命中时，若主体是 proj:<project>:<role> 项目令牌，直接转 enforceProjectToken 并短路返回；否则用 ProjectPoliciesString 生成 runtimePolicy、项目名作缓存键，经 CreateEnforcerWithRuntimePolicy 拿到“全局 + 项目运行时策略”的 enforcer；未命中项目时 runtimePolicy/projName 为空，仅用全局策略判定。
// 第四步，先用 subject 调 EnforceWithCustomEnforcer：rvals[0] 被替换为 subject，其余 rvals 原样保留；底层同时处理 defaultRole 兜底与主体大小写归一化。
// 第五步，再按 scopes 从 claims 提取用户组（GetScopeValues 支持 string / []string / []any），用 NormalizeSubject 归一化后与 enforcer 的 grouping policy 预筛，仅当组确实出现在 g 规则中才以组名作主体再判一次，避免无谓的 Casbin 求值。
// 第六步，全部失败记录 debug 日志并返回 false。
// 关键参数：claims 为 JWT claims；rvals 依次为 (原主体, resource, action, object)。rvals[1:] 原样透传，仅首元素被替换为待判主体。
// 安全要点：运行时策略是“叠加”而非“替换”，内置/用户策略中的显式 deny 仍可覆盖项目策略的 allow；项目令牌路径不检查全局分组。
// [学习思考] ③ 项目令牌在命中项目时直接短路，不再走默认角色与用户组分支；如果同一主体既形如 proj:x:y 又出现在全局 policy.csv 中，
// 这个短路顺序是收紧还是放宽了权限？为什么项目运行时策略必须按“叠加而非替换”的方式合并？
// 提示：对比内置策略里的显式 deny、ProjectPoliciesString 自动生成的 projects get 规则，以及跨项目越权的边界。
//
// EnforceClaims is an RBAC claims enforcer specific to the Argo CD API server
func (p *RBACPolicyEnforcer) EnforceClaims(claims jwt.Claims, rvals ...any) bool {
	mapClaims, err := jwtutil.MapClaims(claims)
	if err != nil {
		return false
	}

	subject := jwtutil.GetUserIdentifier(mapClaims)
	// Check if the request is for an application resource. We have special enforcement which takes
	// into consideration the project's token and group bindings
	var runtimePolicy string
	var projName string
	proj := p.getProjectFromRequest(rvals...)
	if proj != nil {
		if IsProjectSubject(subject) {
			return p.enforceProjectToken(subject, proj, rvals...)
		}
		runtimePolicy = proj.ProjectPoliciesString()
		projName = proj.Name
	}

	// NOTE: This calls prevent multiple creation of the wrapped enforcer
	enforcer := p.enf.CreateEnforcerWithRuntimePolicy(projName, runtimePolicy)

	// Check the subject. This is typically the 'admin' case.
	// NOTE: the call to EnforceWithCustomEnforcer will also consider the default role
	vals := append([]any{subject}, rvals[1:]...)
	if p.enf.EnforceWithCustomEnforcer(enforcer, vals...) {
		return true
	}

	scopes := p.scopes
	if scopes == nil {
		scopes = rbac.DefaultScopes
	}
	// Finally check if any of the user's groups grant them permissions
	groups := jwtutil.GetScopeValues(mapClaims, scopes)

	// Get groups to reduce the amount to checking groups
	groupingPolicies, err := enforcer.GetGroupingPolicy()
	if err != nil {
		log.WithError(err).Error("failed to get grouping policy")
		return false
	}
	for gidx := range groups {
		// Grouping policies are already normalized (lowercased when case-insensitive subject matching is
		// enabled), so normalize the claim value the same way before comparing.
		group := p.enf.NormalizeSubject(enforcer, groups[gidx])
		for gpidx := range groupingPolicies {
			// Prefilter user groups by groups defined in the model
			if groupingPolicies[gpidx][0] == group {
				vals := append([]any{groups[gidx]}, rvals[1:]...)
				if p.enf.EnforceWithCustomEnforcer(enforcer, vals...) {
					return true
				}
				break
			}
		}
	}
	logCtx := log.WithFields(log.Fields{"claims": claims, "rval": rvals, "subject": subject, "groups": groups, "project": projName, "scopes": scopes})
	logCtx.Debug("enforce failed")
	return false
}

// 【核心函数】getProjectFromRequest
// 职责：从 RBAC 请求参数 (subject, resource, action, object) 推断目标 AppProject，并从 lister 缓存读取；解析失败或查不到返回 nil。
// 解析规则：要求 len(rvals)==4，且 rvals[1]（resource）与 rvals[3]（object）均为 string：
//   - Applications / ApplicationSets / Repositories / Clusters / Logs / Exec：按 Argo CD 约定 object 以 "<project>/<name>" 形式组织，
//     取 "/" 前的第一段作为项目名（len(Split) >= 2 才认定）。
//   - Projects：object 本身即项目名；命中后可加载该项目运行时策略，配合 ProjectPoliciesString 自动生成的
//     "p, proj:<project>:<role>, projects, get, <project>, allow" 规则，实现项目令牌/组对所属项目的只读可见性。
//
// 安全边界：返回 nil 时调用方回退到仅全局策略；任何不匹配的 resource 或不符合 "<project>/..." 格式的 object 都不会触发项目策略加载。
// [学习思考] ④ 项目归属完全依赖 object 字符串前缀推断（而非独立的 project 字段）；若某类资源 object 不含 "/"、
// 或调用方传入的 resource/object 类型不是 string，会发生什么？这是“默认拒绝”还是“默认降级为全局策略”？
// 提示：追踪返回 nil 后 EnforceClaims 中 projName=""、runtimePolicy="" 的走向，以及全局策略对这类请求的兜底能力。
//
// getProjectFromRequest parses the project name from the RBAC request and returns the associated
// project (if it exists)
func (p *RBACPolicyEnforcer) getProjectFromRequest(rvals ...any) *v1alpha1.AppProject {
	if len(rvals) != 4 {
		return nil
	}
	getProjectByName := func(projName string) *v1alpha1.AppProject {
		proj, err := p.projLister.Get(projName)
		if err != nil {
			return nil
		}
		return proj
	}
	if res, ok := rvals[1].(string); ok {
		if obj, ok := rvals[3].(string); ok {
			switch res {
			case rbac.ResourceApplicationSets, rbac.ResourceApplications, rbac.ResourceRepositories, rbac.ResourceClusters, rbac.ResourceLogs, rbac.ResourceExec:
				if objSplit := strings.Split(obj, "/"); len(objSplit) >= 2 {
					return getProjectByName(objSplit[0])
				}
			case rbac.ResourceProjects:
				// we also automatically give project tokens and groups 'get' access to the project
				return getProjectByName(obj)
			}
		}
	}
	return nil
}

// 【核心函数】enforceProjectToken
// 职责：对项目令牌主体 "proj:<project>:<role>" 做多租户隔离校验并判权：主体中的项目名必须与请求解析出的目标项目一致，
// 否则直接拒绝（防止拿 A 项目的令牌去访问 B 项目）；一致则把 rvals[0] 替换为该主体，调用
// EnforceRuntimePolicy(proj.Name, proj.ProjectPoliciesString(), vals...)，即“全局策略 + 本项目运行时策略”的判定。
// 安全边界：函数本身只校验主体与目标项目的归属一致性并执行策略，不查询令牌黑名单；“令牌已吊销/角色已删除”通过
// AppProject 角色被移除后对应 proj:<project>:<role> 不再拥有任何 p/g 规则（或令牌校验失败）间接体现。
// 一致性：运行时策略 enforcer 由 util/rbac 按项目名缓存，并以 policy 文本作为校验条件，策略内容变化会触发重建；
// 但缓存键只看项目名，Lister 快照未更新前仍使用旧策略。
// [学习思考] ⑤ 假设某个项目角色的策略文本被修改、或令牌被撤销，而 informer 缓存尚未同步：现网会命中旧 enforcer 还是新策略？
// 如果要让“撤销立即生效”，你会把缓存失效点放在哪一层，代价是什么？
// 提示：结合 util/rbac 中 getCasbinEnforcer 的 enforcerCache（key=project，value 携带 policy 文本比对）与 informer 事件回调思考。
//
// enforceProjectToken will check to see the valid token has not yet been revoked in the project
func (p *RBACPolicyEnforcer) enforceProjectToken(subject string, proj *v1alpha1.AppProject, rvals ...any) bool {
	subjectSplit := strings.Split(subject, ":")
	if len(subjectSplit) != 3 {
		return false
	}
	projName, _ := subjectSplit[1], subjectSplit[2]
	if projName != proj.Name {
		// this should never happen (we generated a project token for a different project)
		return false
	}

	vals := append([]any{subject}, rvals[1:]...)
	return p.enf.EnforceRuntimePolicy(proj.Name, proj.ProjectPoliciesString(), vals...)
}
