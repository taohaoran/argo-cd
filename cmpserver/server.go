package cmpserver

// 【文件导读】
// 1）定位：本文件是 Argo CD 3.8.0「CMP（Config Management Plugin）Sidecar」的 gRPC 服务端入口，
//    对应学习阶段 5（CMP Sidecar gRPC 服务端启动），属于主链路 A 的扩展链路：
//    RepoServer 通过同一 Pod 内共享的 Unix Domain Socket 调用本服务，由 CMP 插件生成自定义清单。
// 2）速览：
//    - ArgoCDCMPServer：服务端壳对象，持有 gRPC ServerOption、插件初始化常量、信号与完成通道。
//    - NewServer：装配 gRPC 拦截器链（日志 / Prometheus 指标 / Panic 恢复）、消息大小上限、Keepalive 策略与 OTel。
//    - Run：清理残留 socket 文件 → 监听 Unix Socket → 通知信号 → 后台 Shutdown → 阻塞 Serve。
//    - CreateGRPC：创建 grpc.Server 并注册 Version、ConfigManagementPlugin、Health、Reflection 四类服务。
//    - Shutdown：等待 SIGINT/SIGTERM，删除 socket 文件并通知 Run 退出。
// 3）上下游：上游为 cmd/argocd-cmp-server 调用 NewServer + Run；下游通过 plugin.Service 驱动具体 CMP 插件
//    （如 helm / kustomize / 自定义脚本）执行清单生成，并由 apiclient 定义的 gRPC 协议与 RepoServer 通信。
// 4）建议阅读顺序：先看 ArgoCDCMPServer 结构与 Run（生命周期主干），再读 CreateGRPC（服务注册与安全边界），
//    最后看 NewServer（拦截器链与资源配置）与 Shutdown（优雅退出协作）。
import (
	"context"
	"fmt"
	"net"
	"os"
	"os/signal"
	"syscall"

	grpc_prometheus "github.com/grpc-ecosystem/go-grpc-middleware/providers/prometheus"
	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/logging"
	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/recovery"
	"github.com/prometheus/client_golang/prometheus"
	log "github.com/sirupsen/logrus"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/reflection"

	"github.com/argoproj/argo-cd/v3/cmpserver/apiclient"
	"github.com/argoproj/argo-cd/v3/cmpserver/plugin"
	"github.com/argoproj/argo-cd/v3/common"
	versionpkg "github.com/argoproj/argo-cd/v3/pkg/apiclient/version"
	"github.com/argoproj/argo-cd/v3/server/version"
	"github.com/argoproj/argo-cd/v3/util/errors"
	grpc_util "github.com/argoproj/argo-cd/v3/util/grpc"
)

// ArgoCDCMPServer 是 CMP Sidecar 的服务端壳对象，只负责“进程生命周期 + gRPC 装配”，
// 不承载具体插件业务逻辑（插件逻辑在 plugin.Service 中）。
// 字段说明：
//   - opts：NewServer 预装配好的 gRPC ServerOption（拦截器链、收发消息上限、Keepalive、OTel StatsHandler）。
//   - initConstants：CMP 启动常量（插件配置路径、插件名等），透传给 plugin.NewService。
//   - stopCh：接收 SIGINT/SIGTERM 的信号通道；doneCh：Shutdown 清理完成后关闭的通知通道。
//   - sig：Shutdown 记录到的终止信号，Run 据此判断是否需要等待 doneCh。
// 并发不变量：Shutdown 在独立 goroutine 中写 a.sig 并 close(doneCh)；Run 在主 goroutine 中读 a.sig、
// 并在 a.sig != nil 时等待 doneCh。二者靠“close(doneCh) 先于 Run 读取”的顺序保证清理完成，
// 但 a.sig 的读写并无显式同步原语，属于需要留意的竞态点。
//
// [学习思考] 若 SIGTERM 在 grpcServer.Serve 返回之前到达，Shutdown 会先删除 socket 并关闭 doneCh，
// 而 Run 随后才检查 a.sig：这种“先 close 后检查”的写法在什么情况下可能让状态判断失效？
// 提示：考虑无锁读写 a.sig 的数据竞争、Serve 因 socket 被删而返回错误的路径，以及如何用 sync.Once / channel 收口。
// ArgoCDCMPServer is the config management plugin server implementation
type ArgoCDCMPServer struct {
	opts          []grpc.ServerOption
	initConstants plugin.CMPServerInitConstants
	stopCh        chan os.Signal
	doneCh        chan any
	sig           os.Signal
}

// NewServer 构造 ArgoCDCMPServer 实例，但不启动监听也不注册业务服务。
// 职责：装配 gRPC ServerOption ——
//  1）Prometheus 指标：仅在环境变量 EnvEnableGRPCTimeHistogramEnv=="true" 时开启按方法耗时直方图，避免高基数开销；
//  2）拦截器链顺序（unary 与 stream 对称）：日志 → 指标 → Panic 恢复，
//     即恢复放在最内层，保证 panic 能被记录并转成 gRPC Internal 错误，同时日志/指标覆盖到失败请求；
//  3）MaxRecvMsgSize / MaxSendMsgSize 统一设为 apiclient.MaxGRPCMessageSize，与 RepoServer 客户端对齐；
//  4）Keepalive EnforcementPolicy 使用 common.GetGRPCKeepAliveEnforcementMinimum()，约束客户端心跳频率；
//  5）OTel StatsHandler 提供链路追踪。
// 返回值为可复用对象，stopCh/doneCh 在此一次性创建。
// NewServer returns a new instance of the Argo CD config management plugin server
func NewServer(initConstants plugin.CMPServerInitConstants) (*ArgoCDCMPServer, error) {
	var serverMetricsOptions []grpc_prometheus.ServerMetricsOption
	if os.Getenv(common.EnvEnableGRPCTimeHistogramEnv) == "true" {
		serverMetricsOptions = append(serverMetricsOptions, grpc_prometheus.WithServerHandlingTimeHistogram())
	}
	serverMetrics := grpc_prometheus.NewServerMetrics(serverMetricsOptions...)
	reg := prometheus.NewRegistry()
	reg.MustRegister(serverMetrics)

	serverLog := log.NewEntry(log.StandardLogger())
	streamInterceptors := []grpc.StreamServerInterceptor{
		logging.StreamServerInterceptor(grpc_util.InterceptorLogger(serverLog)),
		serverMetrics.StreamServerInterceptor(),
		recovery.StreamServerInterceptor(recovery.WithRecoveryHandler(grpc_util.LoggerRecoveryHandler(serverLog))),
	}
	unaryInterceptors := []grpc.UnaryServerInterceptor{
		logging.UnaryServerInterceptor(grpc_util.InterceptorLogger(serverLog)),
		serverMetrics.UnaryServerInterceptor(),
		recovery.UnaryServerInterceptor(recovery.WithRecoveryHandler(grpc_util.LoggerRecoveryHandler(serverLog))),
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

	return &ArgoCDCMPServer{
		opts:          serverOpts,
		stopCh:        make(chan os.Signal),
		doneCh:        make(chan any),
		initConstants: initConstants,
	}, nil
}

// Run 是 CMP Sidecar 的主入口（文件清单中提到的监听与生命周期管理实际落在此函数），流程为：
//  1）读取插件配置中的监听地址 config.Address()（通常是 Pod 内共享卷上的 Unix Domain Socket 路径）；
//  2）先 os.Remove 掉残留的 socket 文件，再以 "unix" 网络监听——避免上次异常退出遗留的旧 socket 导致 bind 失败，
//     但这也意味着同一路径上的旧服务实例会被“抢占”，socket 文件权限/目录权限即安全边界（依赖挂载目录的权限收敛）；
//  3）signal.Notify 订阅 SIGINT/SIGTERM，并启动后台 goroutine 执行 Shutdown(地址)；
//  4）CreateGRPC 构建并注册服务，grpcServer.Serve(listener) 阻塞直到出错或被关闭；
//  5）若已捕获到终止信号（a.sig != nil），则等待 doneCh，确保 socket 清理完成后再退出。
// 所有错误通过 errors.CheckError 直接终止进程（fail-fast），Sidecar 由 K8s 依据退出码重启。
//
// [学习思考] 启动时无条件 os.Remove 旧 socket 文件、退出时再删除 socket：若同一 Pod 内两个 CMP 容器
// 误配了同一 socket 路径，或旧实例尚未退出而新实例启动，会发生什么？提示：从幂等清理、文件锁/独占绑定
// （如 net.ListenUnix 后检查存活）以及目录权限作为安全边界三个角度分析。
func (a *ArgoCDCMPServer) Run() {
	config := a.initConstants.PluginConfig

	// Listen on the socket address
	_ = os.Remove(config.Address())
	lc := &net.ListenConfig{}
	listener, err := lc.Listen(context.Background(), "unix", config.Address())
	errors.CheckError(err)
	log.Infof("argocd-cmp-server %s serving on %s", common.GetVersion(), listener.Addr())

	signal.Notify(a.stopCh, syscall.SIGINT, syscall.SIGTERM)
	go a.Shutdown(config.Address())

	grpcServer, err := a.CreateGRPC()
	errors.CheckError(err)
	err = grpcServer.Serve(listener)
	errors.CheckError(err)

	if a.sig != nil {
		<-a.doneCh
	}
}

// CreateGRPC 创建并配置 grpc.Server，注册四类服务：
//  1）VersionService：复用 server/version，健康检查回调恒返回 true（Sidecar 无集群依赖）；
//  2）ConfigManagementPluginService：核心业务服务，由 plugin.NewService(a.initConstants) 构造，
//     先调用 pluginService.Init(common.GetCMPWorkDir()) 完成工作目录/插件环境初始化，失败直接返回错误；
//  3）grpc_health_v1.HealthServer：标准 gRPC 健康检查（供 K8s 探针或客户端探测就绪）；
//  4）reflection：开启 gRPC 反射，便于 grpcurl 等调试工具在 Pod 内探查服务。
// 安全边界说明：插件服务与反射服务共用同一 Unix Socket，访问控制完全依赖 socket 路径所在目录的挂载与权限。
//
// [学习思考] 反射服务（reflection）和健康检查在 Sidecar 场景下是否都必要？若开启 reflection，
// 攻击面/信息暴露（方法列表）与排障便利之间如何权衡？提示：从同 Pod 共享卷访问者的可信边界思考。
// CreateGRPC creates new configured grpc server
func (a *ArgoCDCMPServer) CreateGRPC() (*grpc.Server, error) {
	server := grpc.NewServer(a.opts...)
	versionpkg.RegisterVersionServiceServer(server, version.NewServer(nil, func() (bool, error) {
		return true, nil
	}))
	pluginService := plugin.NewService(a.initConstants)
	err := pluginService.Init(common.GetCMPWorkDir())
	if err != nil {
		return nil, fmt.Errorf("error initializing plugin service: %w", err)
	}
	apiclient.RegisterConfigManagementPluginServiceServer(server, pluginService)

	healthService := health.NewServer()
	grpc_health_v1.RegisterHealthServer(server, healthService)

	// Register reflection service on gRPC server.
	reflection.Register(server)

	return server, nil
}

// Shutdown 在后台 goroutine 中等待 SIGINT/SIGTERM：收到信号后记录 a.sig、删除 socket 文件
// 并关闭 doneCh，通知 Run 可以退出；defer signal.Stop 取消信号订阅。
// 注意：此处只删除 socket 文件，并未调用 grpcServer.Stop()/GracefulStop()，在途请求不被显式排空。
//
// [学习思考] 为什么 Shutdown 仅删除 socket 而不做 gRPC 优雅关闭（GracefulStop）？
// 提示：Unix Socket 删除后新连接立即失败，但已建立连接仍可继续；考虑 Sidecar 被终止时
// RepoServer 侧调用的重试/超时语义，以及“连接生命周期”与“进程退出时机”的解耦。
func (a *ArgoCDCMPServer) Shutdown(address string) {
	defer signal.Stop(a.stopCh)
	a.sig = <-a.stopCh
	_ = os.Remove(address)
	close(a.doneCh)
}
