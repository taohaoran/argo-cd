package session

// 【文件导读】
// 1）定位：本文件是 Argo CD 3.8.0 gRPC SessionService 的服务端实现，属于阶段 4（认证会话 API：
//    本地账号登录与 JWT 签发/注销），位于主链路 C：CLI/UI 登录 -> SessionService Create/Delete
//    -> util/session.SessionManager 校验与签发。它只负责本地账号（admin 与 local users）的账号密码
//    登录与 JWT 签发；SSO/OIDC/Dex 登录不走这里（由 server 包的 SSO 登录流程处理，登录成功后同样
//    依赖 util/session.SessionManager 签发 token，用户的来源差异最终统一体现在 JWT claims 上）。
// 2）核心速览：
//    - Server：聚合 SessionManager、SettingsManager、Authenticator、RBACPolicyEnforcer 与登录限流器工厂；
//    - Create / create：本地登录入口，限流 -> 参数校验 -> VerifyUsernamePassword -> 生成 jti -> 读会话时长 -> 签发 JWT；
//    - Delete：仅返回空 token，供 Web 端清理 Cookie；无状态 JWT 下不代表服务端撤销；
//    - AuthFuncOverride：让本服务绕过 gRPC 强制认证（避免“无凭证却要调登录接口”的鸡生蛋问题），并尽力解析已有 claims；
//    - GetUserInfo：读取 ctx 中的 claims，返回 LoggedIn / Username / Iss / Groups。
// 3）上下游：上游为 pkg/apiclient/session 客户端以及 server/server.go 中的 gRPC 服务注册；
//    下游为 util/session.SessionManager（VerifyUsernamePassword / Create / IncLoginRequestCounter /
//    LoggedIn / Username / Iss / Groups）与 util/settings.SettingsManager（GetSettings）。
// 4）建议阅读顺序：先看 Server 结构体理清依赖，再读 Create -> create 登录主流程，
//    最后看 Delete、AuthFuncOverride、GetUserInfo 的边界与安全语义。

import (
	"context"
	"fmt"

	"github.com/argoproj/argo-cd/v3/util/settings"

	"github.com/google/uuid"
	log "github.com/sirupsen/logrus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/argoproj/argo-cd/v3/pkg/apiclient/session"
	"github.com/argoproj/argo-cd/v3/server/rbacpolicy"
	utilio "github.com/argoproj/argo-cd/v3/util/io"
	sessionmgr "github.com/argoproj/argo-cd/v3/util/session"
)

// Server 是 gRPC SessionService 的实现，聚合本地登录所需的全部协作者：
//   - mgr：util/session.SessionManager，负责密码校验、JWT 签发与登录成功/失败计数指标；
//   - settingsMgr：读取 ArgoCDSettings（如 UserSessionDuration）等运行时配置；
//   - authenticator：从请求上下文解析既有会话 claims，供 AuthFuncOverride 使用；
//   - policyEnf：提供 RBAC scopes，供 GetUserInfo 计算 Groups；
//   - limitLoginAttempts：可选工厂函数，每次登录尝试申请一个“令牌”（Closer 释放），实现暴力破解防护。
//
// 并发说明：Server 自身无内部可变状态，并发安全取决于上述协作者；构造函数使用位置参数初始化，新增字段时需同步更新 NewServer。
//
// [学习思考] 为什么把防暴力破解抽象成 limitLoginAttempts func() (utilio.Closer, error) 注入，而不是在 create 内部直接做计数？
// 提示：考虑单测可替换性、多副本部署时共享限流存储（如 Redis）、以及“获取即占用、Close 即释放”的令牌语义。
//
// Server provides a Session service
type Server struct {
	mgr                *sessionmgr.SessionManager
	settingsMgr        *settings.SettingsManager
	authenticator      Authenticator
	policyEnf          *rbacpolicy.RBACPolicyEnforcer
	limitLoginAttempts func() (utilio.Closer, error)
}

// Authenticator 抽象“从请求上下文中认证并返回带 claims 的上下文”的能力。
// Server 通过它调用与外层 gRPC 认证拦截器相同的认证逻辑，从而在不要求必须登录的前提下，
// 尽力为 ctx 填充用户身份信息（供 GetUserInfo 使用），也便于单元测试注入替身。
type Authenticator interface {
	Authenticate(ctx context.Context) (context.Context, error)
}

const (
	success = "success"
	failure = "failure"
)

// NewServer returns a new instance of the Session service
func NewServer(mgr *sessionmgr.SessionManager, settingsMgr *settings.SettingsManager, authenticator Authenticator, policyEnf *rbacpolicy.RBACPolicyEnforcer, rateLimiter func() (utilio.Closer, error)) *Server {
	return &Server{mgr, settingsMgr, authenticator, policyEnf, rateLimiter}
}

// Create 是本地账号密码登录的 gRPC 入口（SessionService.Create）：
// 负责统一记录登录指标（s.mgr.IncLoginRequestCounter(success/failure)）与结构化日志，
// 然后把实际的校验与签发委托给 create。失败时原样透传错误（如 Unauthenticated），成功返回 JWT。
// 安全边界：仅处理 local 登录，admin 用户也走此路径；指标标签为成功的 "success" 与失败的 "failure"。
//
// Create generates a JWT token signed by Argo CD intended for web/CLI logins of the admin user
// using username/password
func (s *Server) Create(_ context.Context, q *session.SessionCreateRequest) (*session.SessionResponse, error) {
	logCtx := log.WithFields(log.Fields{"username": q.Username, "login.type": "local"})
	resp, err := s.create(q)
	if err != nil {
		s.mgr.IncLoginRequestCounter(failure)
		logCtx.WithError(err).Warn("Login failed")
		return nil, err
	}
	s.mgr.IncLoginRequestCounter(success)
	logCtx.Info("Login successful")
	return resp, nil
}

// create 是本地登录的核心流程（不含 gRPC 层的日志与指标包装）：
// 1）若配置了限流器则申请令牌并 defer 释放，用于阻止暴力破解（限流失败直接返回错误）；
// 2）拒绝已废弃的 token-based 会话创建，以及空用户名或空密码；
// 3）VerifyUsernamePassword 校验本地账号密码（用户是否存在、是否启用等状态检查由 SessionManager 负责）；
// 4）用 uuid.NewRandom 生成唯一 jti，读取 ArgoCDSettings.UserSessionDuration 作为过期时长；
// 5）以 "<username>:login" 作为 subject 调用 SessionManager.Create 签发 JWT。
//
// [学习思考] 为什么每次登录都生成新的随机 UUID 作为 JWT 的 jti，而不是复用用户名或时间戳？
// 提示：同一用户并发登录时不同会话需可区分、审计追踪需要唯一标识，也为将来按 jti 做黑名单/撤销预留语义。
//
// 资源管理注意：限流令牌在步骤 1 获取后由 defer utilio.Close(closer) 保证在任意失败路径释放；
// 登录失败计数则统一在 Create 层累加，因此所有错误返回路径都会被计入 failure。
func (s *Server) create(q *session.SessionCreateRequest) (*session.SessionResponse, error) {
	if s.limitLoginAttempts != nil {
		closer, err := s.limitLoginAttempts()
		if err != nil {
			return nil, err
		}
		defer utilio.Close(closer)
	}

	if q.Token != "" {
		return nil, status.Errorf(codes.Unauthenticated, "token-based session creation no longer supported. please upgrade argocd cli to v0.7+")
	}
	if q.Username == "" || q.Password == "" {
		return nil, status.Errorf(codes.Unauthenticated, "no credentials supplied")
	}
	if err := s.mgr.VerifyUsernamePassword(q.Username, q.Password); err != nil {
		return nil, err
	}
	uniqueId, err := uuid.NewRandom()
	if err != nil {
		return nil, err
	}
	argoCDSettings, err := s.settingsMgr.GetSettings()
	if err != nil {
		return nil, err
	}
	jwtToken, err := s.mgr.Create(
		fmt.Sprintf("%s:%s", q.Username, settings.AccountCapabilityLogin),
		int64(argoCDSettings.UserSessionDuration.Seconds()),
		uniqueId.String())
	if err != nil {
		return nil, err
	}
	return &session.SessionResponse{Token: jwtToken}, nil
}

// Delete 是 SessionService.Delete 的实现：不访问服务端状态，仅返回空 Token。
// 语义：Argo CD 的 JWT 是无状态的，服务端不维护会话表，因此这里不会也无法“撤销”已签发的 token；
// 对 Web 客户端而言，返回空 token 用于促使浏览器清理认证 Cookie，用户登出后旧 JWT 在过期前理论上仍可用。
//
// [学习思考] 无状态 JWT 下 Delete 只清 Cookie 会留下什么安全边界问题？若要做到“注销即失效”，你会如何改造 SessionManager 与 JWT claims？
// 提示：jti 黑名单/短期 access+refresh、把密码哈希或会话版本号写入 claims 并在校验时比对。
//
// Delete an authentication cookie from the client.  This makes sense only for the Web client.
func (s *Server) Delete(_ context.Context, _ *session.SessionDeleteRequest) (*session.SessionResponse, error) {
	return &session.SessionResponse{Token: ""}, nil
}

// AuthFuncOverride 覆盖 gRPC 认证拦截函数：本服务允许未认证请求通过（登录请求本身就没有凭证），
// 同时尽力调用 authenticator.Authenticate 为 ctx 填充已有会话 claims（忽略其错误），
// 使已登录用户调用 GetUserInfo 时能读到身份信息，而未登录/无效 token 时也能正常走 LoggedIn=false 分支。
//
// [学习思考] 如果这里不再忽略 Authenticator 的错误而是直接返回，会对登录流程和携带过期/无效 token 的 GetUserInfo 调用分别造成什么影响？
// 提示：登录接口必须能被无凭证访问；而“有无效 token 时查询用户信息”应返回 LoggedIn=false 还是直接拒绝，取决于调用方的降级预期。
//
// AuthFuncOverride overrides the authentication function and let us not require auth to receive auth.
// Without this function here, ArgoCDServer.authenticate would be invoked and credentials checked.
// Since this service is generally invoked when the user has _no_ credentials, that would create a
// chicken-and-egg situation if we didn't place this here to allow traffic to pass through.
func (s *Server) AuthFuncOverride(ctx context.Context, _ string) (context.Context, error) {
	// this authenticates the user, but ignores any error, so that we have claims populated
	ctx, _ = s.authenticator.Authenticate(ctx)
	return ctx, nil
}

// GetUserInfo 返回当前请求上下文中的会话信息：LoggedIn 表示是否已认证，
// Username / Iss 直接取自 JWT claims，Groups 则结合 policyEnf.GetScopes() 从 claims 中按 RBAC scopes 计算得到。
// 边界：它读取的是 AuthFuncOverride 尽力解析后的 claims，因此未登录或 token 无效时返回 LoggedIn=false 而非报错；
// 本地用户与 SSO 用户在此已统一抽象为 claims，不再区分登录来源。
func (s *Server) GetUserInfo(ctx context.Context, _ *session.GetUserInfoRequest) (*session.GetUserInfoResponse, error) {
	return &session.GetUserInfoResponse{
		LoggedIn: sessionmgr.LoggedIn(ctx),
		Username: sessionmgr.Username(ctx),
		Iss:      sessionmgr.Iss(ctx),
		Groups:   sessionmgr.Groups(ctx, s.policyEnf.GetScopes()),
	}, nil
}
