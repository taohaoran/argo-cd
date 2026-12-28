package reposerver

// 【文件导读】
// 1. 架构定位：本文件属于 Argo CD 3.8.0 的“阶段 3A：RepoServer 服务启动与 gRPC 注册”，对应主链路 A 的入口段
//    （Controller / API Server 通过 RepoServer 的 gRPC 接口触发清单渲染）。它不负责具体的 Git/Helm/Kustomize 渲染，
//    只负责组装一个“可启动的 repo-server 进程骨架”：TLS/mTLS 材料、并发上限、日志/指标/恢复拦截器、gRPC 服务注册。
// 2. 核心速览：
//    - ArgoCDRepoServer：进程级聚合结构，持有已预构建的 grpc.ServerOption、TLS 配置、临时健康检查客户端证书，
//      以及真正承载业务 RPC 的 repository.Service。
//    - NewServer：唯一的构造函数，按“TLS 与 mTLS → Prometheus 指标 → 并发限制器与拦截器链 → gRPC ServerOption →
//      repository.Service 初始化”的顺序装配全部依赖，任何一步失败都直接返回错误、不产出半成品。
//    - CreateGRPC：把预构建的 opts 实例化为 *grpc.Server，并注册 VersionService、RepoServerService（即清单生成的
//      gRPC 服务端实现，实际类型为 apiclient.RegisterRepoServerServiceServer）、gRPC Health 与 Reflection。
//    - GetTLSConfig / GetHealthCheckClientCert：供启动命令做自检（full=true 存活探针）与调试使用的只读访问器。
// 3. 上下游关系：上游是 cmd/argocd-repo-server/commands/argocd_repo_server.go，它解析 CLI 参数、构造 metrics/cache
//    与 repository.RepoServerInitConstants 后调用 NewServer，再调用 CreateGRPC 并监听 TCP；下游是
//    reposerver/repository（Service 实现各个 RPC 的渲染与缓存逻辑）、util/grpc（并发限制器、日志适配、错误脱敏）、
//    util/tls（自签服务端证书与客户端 CA 校验）、reposerver/metrics（Prometheus 注册表）。
// 4. 建议阅读顺序：先看 ArgoCDRepoServer 把握“配置在构造期一次性冻结”的形态，再精读 NewServer 的三段装配顺序
//    （TLS/mTLS 分支、指标与并发限制器、拦截器链与 Keepalive 参数），最后看 CreateGRPC 的服务注册清单；
//    可对照 cmd/argocd-repo-server/commands/argocd_repo_server.go 与 util/grpc/concurrency.go 一起阅读。

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"path/filepath"

	grpc_prometheus "github.com/grpc-ecosystem/go-grpc-middleware/providers/prometheus"
	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/logging"
	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/recovery"
	log "github.com/sirupsen/logrus"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/reflection"

	"github.com/argoproj/argo-cd/v3/common"
	versionpkg "github.com/argoproj/argo-cd/v3/pkg/apiclient/version"
	"github.com/argoproj/argo-cd/v3/reposerver/apiclient"
	reposervercache "github.com/argoproj/argo-cd/v3/reposerver/cache"
	"github.com/argoproj/argo-cd/v3/reposerver/metrics"
	"github.com/argoproj/argo-cd/v3/reposerver/repository"
	"github.com/argoproj/argo-cd/v3/server/version"
	"github.com/argoproj/argo-cd/v3/util/env"
	"github.com/argoproj/argo-cd/v3/util/git"
	grpc_util "github.com/argoproj/argo-cd/v3/util/grpc"
	tlsutil "github.com/argoproj/argo-cd/v3/util/tls"
)

// 【导读】ArgoCDRepoServer 是 repo-server 的进程级聚合体，本身不实现任何 RPC，只承担“装配结果 + 生命周期句柄”职责。
// 字段语义与不变量：
//   - repoService：真正实现清单生成等 RPC 的 repository.Service（同时实现 apiclient.RepoServerServiceServer 接口）；
//     它在 NewServer 中完成初始化（根目录权限修复/残留克隆目录恢复）后才被放入返回值。
//   - opts：在构造期一次性构建好的 grpc.ServerOption 列表（拦截器链、最大收发消息大小、Keepalive 策略、OTel、TLS 凭证），
//     之后不再修改，因此 CreateGRPC 可重复调用生成配置等价的 Server 实例。
//   - tlsConfig：为 nil 表示禁用了内置 TLS（由外部 sidecar 等承担 mTLS）；非 nil 时若 ClientCAs 非空则强制
//     RequireAndVerifyClientCert，这是该结构的核心安全不变量。
//   - healthCheckClientCert：仅在 mTLS 开启时生成的“临时自签客户端证书”，其公钥被追加进 tlsConfig.ClientCAs，
//     用于让 liveness 探针（full=true）从 localhost 回连自己时能通过双向认证；禁用 mTLS 时为 nil。
//
// [学习思考]
//  1. 为什么把 gRPC 的 ServerOption（包括拦截器链与 TLS 凭证）在 NewServer 里一次性构建并冻结，而不是在
//     CreateGRPC 中按需拼接？若进程内多次调用 CreateGRPC（例如测试或复用同一实例），这种“配置与实例分离”的形态
//     分别带来哪些一致性与隐患？
//     提示：关注 healthCheckClientCert 加入 ClientCAs 的时机，以及 grpc.NewServer 对同一个 ConcurrencyLimiter 的共享。
//
// ArgoCDRepoServer is the repo server implementation
type ArgoCDRepoServer struct {
	repoService *repository.Service
	opts        []grpc.ServerOption
	tlsConfig   *tls.Config
	// healthCheckClientCert is an ephemeral cert generated at startup for the liveness probe self-connection.
	// It is nil when mTLS is not enabled.
	healthCheckClientCert *tls.Certificate
}

// The hostnames to generate self-signed certificates with
var tlsHostList = []string{"localhost", "reposerver"}

// 【导读】NewServer 是 repo-server 唯一的装配入口，按顺序完成四件事，任一失败均返回 nil 与包装错误：
//  1. TLS / mTLS（disableTLS 为 false 时）：从 <app-config-path>/reposerver/tls/{tls.crt,tls.key} 加载或自签服务端证书
//     （tlsHostList 提供 localhost / reposerver 两个 SAN 主机名），再应用 tlsConfCustomizer 让启动参数可注入额外配置。
//     若同时提供了 clientCAPath（mTLS），额外生成一张临时客户端证书并把其加入 ClientCAs，使本进程的存活探针回连
//     自身时能满足“必须出示有效客户端证书”的双向认证要求；最终无论证书来源如何，只要 ClientCAs 非空就强制
//     RequireAndVerifyClientCert——防止自定义配置把校验意外放宽成只要求但不验证。
//  2. 指标：向 metricsServer 的 Prometheus 注册表注册 gRPC 的 ServerMetrics（可按环境变量额外开启处理耗时直方图）；
//     并注册 argocd_repo_server_active_requests Gauge，它直接读取并发限制器的在途计数，保证闸门与监控永不背离。
//  3. 并发与拦截器：用 MaxConcurrentGRPCRequests 创建一个 unary/stream 共享的 ConcurrencyLimiter（健康检查 RPC 在
//     util/grpc 内部豁免），拦截器顺序为 日志 → 指标 → 并发限制 → 恢复（unary 末尾再加错误脱敏），
//     确保被 ResourceExhausted 拒绝的请求仍被记录与计数，且 panic 恢复始终包住真实 handler。
//  4. gRPC ServerOption 与业务服务：限制最大收发消息为 apiclient.MaxGRPCMessageSize，设置 Keepalive 最小间隔策略、
//     OTel StatsHandler、非 nil 时的 TLS 凭证；最后构造 repository.Service 并调用其 Init（修复/恢复仓库根目录），
//     传入的 initConstants 决定并行度信号量、失败暂停、解包大小上限等渲染期约束。
//
// [学习思考]
// 并发限制器被放在日志、指标拦截器之后，却放在 recovery 之前，且 unary 与 stream 共用同一个 limiter。
// 请推导：如果一个请求处理中发生 panic，active_requests 计数会如何变化？把顺序换到最前或最后分别会破坏什么保证？
// 提示：对照 util/grpc/concurrency.go 中 acquire 的 defer release 与 recover 拦截器的包裹层次。
//
// [学习思考]
// NewServer 中“只有 mTLS 才生成临时客户端证书”，且该证书会被塞进服务端 ClientCAs；同时 disableTLS 分支下
// tlsConfig 保持为 nil。若运维误配（例如开启 clientCAPath 却漏挂 tls.crt/tls.key，导致走自签分支），
// 自签证书的信任边界与健康探针行为会发生什么变化？是否应该允许“自签服务端证书 + mTLS 客户端校验”共存？
// 提示：阅读 util/tls.CreateServerTLSConfig 对已有证书文件与自签路径的分支。
//
// NewServer returns a new instance of the Argo CD Repo server
func NewServer(metricsServer *metrics.MetricsServer, cache *reposervercache.Cache, tlsConfCustomizer tlsutil.ConfigCustomizer, initConstants repository.RepoServerInitConstants, gitCredsStore git.CredsStore, clientCAPath string, disableTLS bool) (*ArgoCDRepoServer, error) {
	var tlsConfig *tls.Config
	var healthCheckClientCert *tls.Certificate

	if !disableTLS {
		var err error
		certPath := env.StringFromEnv(common.EnvAppConfigPath, common.DefaultAppConfigPath) + "/reposerver/tls/tls.crt"
		keyPath := env.StringFromEnv(common.EnvAppConfigPath, common.DefaultAppConfigPath) + "/reposerver/tls/tls.key"
		tlsConfig, err = tlsutil.CreateServerTLSConfig(certPath, keyPath, tlsHostList, clientCAPath)
		if err != nil {
			return nil, fmt.Errorf("error creating server TLS config: %w", err)
		}
		if tlsConfCustomizer != nil {
			tlsConfCustomizer(tlsConfig)
		}

		// When mTLS is active the server will reject any connection that does not present a valid client cert.
		// The liveness probe connects to localhost, so we generate a dedicated ephemeral cert and register it with the
		// server's ClientCAs pool.
		if clientCAPath != "" && tlsConfig.ClientCAs != nil {
			hcCert, err := tlsutil.GenerateHealthCheckClientCert()
			if err != nil {
				return nil, fmt.Errorf("error generating health-check client certificate: %w", err)
			}
			parsedCert, err := x509.ParseCertificate(hcCert.Certificate[0])
			if err != nil {
				return nil, fmt.Errorf("error parsing health-check certificate: %w", err)
			}
			tlsConfig.ClientCAs.AddCert(parsedCert)
			healthCheckClientCert = hcCert
			log.Infof("Generated ephemeral health-check client certificate (CN=%s)", parsedCert.Subject.CommonName)
		}
	}
	// Always ensure ClientAuth is set if we have a CA pool, as we might have customized the config.
	if tlsConfig != nil && tlsConfig.ClientCAs != nil {
		tlsConfig.ClientAuth = tls.RequireAndVerifyClientCert
	}

	var serverMetricsOptions []grpc_prometheus.ServerMetricsOption
	if os.Getenv(common.EnvEnableGRPCTimeHistogramEnv) == "true" {
		serverMetricsOptions = append(serverMetricsOptions, grpc_prometheus.WithServerHandlingTimeHistogram())
	}
	serverMetrics := grpc_prometheus.NewServerMetrics(serverMetricsOptions...)
	metricsServer.PrometheusRegistry.MustRegister(serverMetrics)

	serverLog := log.NewEntry(log.StandardLogger())
	// A single limiter backs both the unary and stream interceptors so the limit and the
	// argocd_repo_server_active_requests gauge cover total gRPC concurrency. The limiter owns the
	// in-flight counter and the gauge reads it on scrape, so the two never diverge.
	concurrencyLimiter := grpc_util.NewConcurrencyLimiter(initConstants.MaxConcurrentGRPCRequests)
	metricsServer.RegisterActiveGRPCRequestsGauge(concurrencyLimiter.ActiveRequests)
	// The concurrency limiter is placed after the logging and metrics interceptors so that
	// requests rejected with ResourceExhausted are still logged and counted, and before the
	// recovery interceptor so the latter continues to wrap the actual handler.
	streamInterceptors := []grpc.StreamServerInterceptor{
		logging.StreamServerInterceptor(grpc_util.InterceptorLogger(serverLog)),
		serverMetrics.StreamServerInterceptor(),
		concurrencyLimiter.StreamServerInterceptor(),
		recovery.StreamServerInterceptor(recovery.WithRecoveryHandler(grpc_util.LoggerRecoveryHandler(serverLog))),
	}
	unaryInterceptors := []grpc.UnaryServerInterceptor{
		logging.UnaryServerInterceptor(grpc_util.InterceptorLogger(serverLog)),
		serverMetrics.UnaryServerInterceptor(),
		concurrencyLimiter.UnaryServerInterceptor(),
		recovery.UnaryServerInterceptor(recovery.WithRecoveryHandler(grpc_util.LoggerRecoveryHandler(serverLog))),
		grpc_util.ErrorSanitizerUnaryServerInterceptor(),
	}

	serverOpts := []grpc.ServerOption{
		grpc.ChainUnaryInterceptor(unaryInterceptors...),
		grpc.ChainStreamInterceptor(streamInterceptors...),
		grpc.MaxRecvMsgSize(apiclient.MaxGRPCMessageSize),
		grpc.MaxSendMsgSize(apiclient.MaxGRPCMessageSize),
		grpc.KeepaliveEnforcementPolicy(
			keepalive.EnforcementPolicy{
				MinTime: common.GetGRPCKeepAliveEnforcementMinimum(),
			},
		),
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
	}

	// We do allow for non-TLS servers to be created, in case of mTLS will be
	// implemented by e.g. a sidecar container.
	if tlsConfig != nil {
		serverOpts = append(serverOpts, grpc.Creds(credentials.NewTLS(tlsConfig)))
	}
	repoService := repository.NewService(metricsServer, cache, initConstants, gitCredsStore, filepath.Join(os.TempDir(), "_argocd-repo"))
	if err := repoService.Init(); err != nil {
		return nil, fmt.Errorf("failed to initialize the repo service: %w", err)
	}

	return &ArgoCDRepoServer{
		opts:                  serverOpts,
		repoService:           repoService,
		tlsConfig:             tlsConfig,
		healthCheckClientCert: healthCheckClientCert,
	}, nil
}

// 【导读】CreateGRPC 用构造期冻结的 a.opts 实例化 *grpc.Server，并在同一监听端口上注册四类服务：
//   - versionpkg.RegisterVersionServiceServer：版本查询，可用性回调恒返回 (true, nil)，供调用方探测对端版本；
//   - apiclient.RegisterRepoServerServiceServer：核心业务服务（即 RepoServerService，对应清单生成等主链路 A 的 RPC），
//     由 a.repoService 直接充当实现；
//   - grpc_health_v1.RegisterHealthServer：标准 gRPC 健康检查服务（供 liveness 探针 full=true 自连调用）；
//   - reflection.Register：开启 gRPC Server Reflection，便于 grpcurl 等工具在调试环境直接列出与调用方法。
//
// 注意：本函数只负责注册与返回未启动的 Server，监听端口、HTTP 健康/指标端点、启动 Serve 均由上游启动命令完成。
//
// [学习思考]
//  1. 这里注册的 health.NewServer() 没有显式 SetServingStatus，而 reflection 服务在生产环境同样保持开启。
//     请评估：健康服务默认状态语义是否符合“进程能接受连接即视为健康”的探针设计？reflection 暴露完整方法签名与
//     消息结构，在小集群与多租户场景下的收益与风险如何权衡（是否需要按环境开关）？
//     提示：查阅 google.golang.org/grpc/health 的默认状态行为，以及 upstream 是否已有相关 issue。
//
// CreateGRPC creates new configured grpc server
func (a *ArgoCDRepoServer) CreateGRPC() *grpc.Server {
	server := grpc.NewServer(a.opts...)
	versionpkg.RegisterVersionServiceServer(server, version.NewServer(nil, func() (bool, error) {
		return true, nil
	}))
	apiclient.RegisterRepoServerServiceServer(server, a.repoService)

	healthService := health.NewServer()
	grpc_health_v1.RegisterHealthServer(server, healthService)

	// Register reflection service on gRPC server.
	reflection.Register(server)

	return server
}

// GetTLSConfig returns the TLS configuration of the server
func (a *ArgoCDRepoServer) GetTLSConfig() *tls.Config {
	return a.tlsConfig
}

// GetHealthCheckClientCert returns the ephemeral client certificate used by the liveness probe self-connection
func (a *ArgoCDRepoServer) GetHealthCheckClientCert() *tls.Certificate {
	return a.healthCheckClientCert
}
