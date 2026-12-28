package plugin

// 【文件导读】
// 1）架构定位：本文件是 Argo CD 3.8.0 中 Config Management Plugin（CMP）服务端的核心实现，
//    位于学习阶段 5（CMP 插件执行核心），对应扩展主链路 A：
//    RepoServer 通过 gRPC 流式下发源码 tarball -> CMP Server 落到独立临时工作目录并按 plugin.yaml
//    执行 discover/init/generate 命令 -> 将清单、参数公告、仓库匹配结果流式回传给上游。
// 2）核心速览：
//    - Service / CMPServerInitConstants：ConfigManagementPluginService 的 gRPC 实现，持有只读插件配置。
//    - MatchRepository / matchRepository：判定仓库是否命中插件（FileName > Find.Glob > Find.Command 三级优先级）。
//    - GenerateManifest / generateManifestGeneric / generateManifest：接收源码流、校验 appPath 边界、
//      执行可选 init 与必选 generate，产出 ManifestResponse。
//    - GetParametersAnnouncement / getParametersAnnouncement：合并静态与动态参数公告。
//    - runCommand / withTraceContext / environ：插件命令执行、进程组超时清理、Trace 与环境变量注入。
//    - getTempDirMustCleanup / Init：请求级临时目录创建、强制清理与根工作目录初始化。
// 3）上下游关系：上游为 reposerver（借助 cmpserver/apiclient 作为客户端调用本服务），
//    下游为 exec 启动的外部插件进程以及 util/cmp.ReceiveRepoStream 的流式解压逻辑。
// 4）阅读建议：先沿 Service -> GenerateManifest -> generateManifestGeneric -> generateManifest 主链路阅读，
//    再回看 runCommand 的超时与清理细节，最后对照 matchRepository 理解插件发现优先级。
import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/golang/protobuf/ptypes/empty"

	"github.com/argoproj/argo-cd/v3/cmpserver/apiclient"
	"github.com/argoproj/argo-cd/v3/common"
	repoclient "github.com/argoproj/argo-cd/v3/reposerver/apiclient"
	"github.com/argoproj/argo-cd/v3/util/buffered_context"
	"github.com/argoproj/argo-cd/v3/util/cmp"
	argoexec "github.com/argoproj/argo-cd/v3/util/exec"
	"github.com/argoproj/argo-cd/v3/util/io/files"

	"go.opentelemetry.io/contrib/propagators/envcar"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/utils/kube"
	securejoin "github.com/cyphar/filepath-securejoin"
	"github.com/mattn/go-zglob"
	log "github.com/sirupsen/logrus"
)

var tracer = otel.Tracer("github.com/argoproj/argo-cd/v3/cmpserver/plugin")

// 【导读】服务端主动提前 100ms 截止的缓冲量：让 CMP Server 在客户端超时前结束工作并返回可读错误，
// 避免客户端先断开导致诊断信息丢失。
// cmpTimeoutBuffer is the amount of time before the request deadline to timeout server-side work. It makes sure there's
// enough time before the client times out to send a meaningful error message.
const cmpTimeoutBuffer = 100 * time.Millisecond

// 【导读】CMP Server 的 gRPC 服务实现，承载 ConfigManagementPluginService 的全部 RPC。
// Service 不保存请求级可变状态，仅在构造时注入只读的 initConstants（插件配置），
// 因此多个并发的 GenerateManifest / MatchRepository 请求可安全共享同一实例；
// 请求间隔离完全依赖 getTempDirMustCleanup 为每次调用创建独立临时目录。
// [学习思考] Service 本身无锁且无请求级状态，若未来要跨请求复用缓存（如已解压仓库、解析后的 plugin.yaml），
// 需要引入哪些并发控制与失效维度？共享临时目录又会带来哪些跨请求污染风险？
// 提示：从“请求级隔离边界”与“插件配置是否需要热更新”两个角度权衡。
// Service implements ConfigManagementPluginService interface
type Service struct {
	initConstants CMPServerInitConstants
}

// 【导读】保存启动时加载的插件配置（plugin.yaml 解析结果），在 Service 生命周期内只读，
// 是所有 RPC 行为的统一配置来源。
type CMPServerInitConstants struct {
	PluginConfig PluginConfig
}

// NewService returns a new instance of the ConfigManagementPluginService
func NewService(initConstants CMPServerInitConstants) *Service {
	return &Service{
		initConstants: initConstants,
	}
}

// 【导读】初始化 CMP Server 的根工作目录：先整体删除再以 0700 权限重建，
// 防止复用启动前的残留文件，并限制目录仅属主可访问。
func (s *Service) Init(workDir string) error {
	err := os.RemoveAll(workDir)
	if err != nil {
		return fmt.Errorf("error removing workdir %q: %w", workDir, err)
	}
	err = os.MkdirAll(workDir, 0o700)
	if err != nil {
		return fmt.Errorf("error creating workdir %q: %w", workDir, err)
	}
	return nil
}

const execIDLen = 5

// 【导读】生成 5 位十六进制随机执行 ID，仅用于日志字段 execID 关联同一次命令执行，
// 不具备安全令牌强度，不可用于鉴权或不可预测标识。
func randExecID() (string, error) {
	execIDBytes := make([]byte, execIDLen/2+1) // we need one extra letter to discard
	if _, err := rand.Read(execIDBytes); err != nil {
		return "", err
	}
	return hex.EncodeToString(execIDBytes)[0:execIDLen], nil
}

// 【导读】按 OpenTelemetry 环境变量载体规范，将当前 span 的跟踪上下文（TRACEPARENT，及存在时的 TRACESTATE）
// 注入子进程环境变量；先按传播器字段名删除继承的同名变量再追加，避免宿主环境中已有的旧 trace 变量重复或覆盖。
// withTraceContext returns a copy of env with the trace context of ctx added as
// environment variables (TRACEPARENT and, when set, TRACESTATE), following the
// OpenTelemetry environment carrier specification
// (https://opentelemetry.io/docs/specs/otel/context/env-carriers/), so that a
// plugin can continue the trace of the command span. The added context
// replaces every inherited trace context variable, including those it leaves
// unset. Nothing changes when tracing is disabled or ctx carries no valid span
// context.
func withTraceContext(ctx context.Context, env []string) []string {
	propagator := otel.GetTextMapPropagator()
	var injected []string
	propagator.Inject(ctx, &envcar.Carrier{SetEnvFunc: func(key, value string) {
		injected = append(injected, key+"="+value)
	}})
	if len(injected) == 0 {
		return slices.Clone(env)
	}
	// Name the variables the same way the injection does.
	fields := map[string]bool{}
	names := &envcar.Carrier{SetEnvFunc: func(key, _ string) { fields[key] = true }}
	for _, field := range propagator.Fields() {
		names.Set(field, "")
	}
	out := slices.DeleteFunc(slices.Clone(env), func(variable string) bool {
		key, _, _ := strings.Cut(variable, "=")
		return fields[key]
	})
	return append(out, injected...)
}

// 【导读】插件命令执行核心：在 path 工作目录下启动 command.Command[0]，并把 command.Command[1:] 与 command.Args 拼接为参数；
// stdout/stderr 分别缓冲在内存中，返回去除末尾单个换行符的 stdout；失败时包装为 *CmdError 携带脱敏后的 args 与 stderr。
// 超时与安全不变量：SysProcAttr 让子进程独立成组，ctx 取消时先对进程组（负 PID）发 TERM，等待 5s 后再 SIGKILL，
// 确保插件派生的子进程树被一并终止；每条命令注入当前 trace 上下文环境变量。
// [学习思考] 超时清理 goroutine 在 <-ctx.Done() 后无条件对 -cmd.Process.Pid 发信号并休眠 5s 再 SIGKILL：
// 若命令已正常退出、PID 被系统复用，或 cmd.Wait() 已回收进程，会产生什么竞态或误杀？如何既保证杀死子进程树又不泄漏 goroutine？
// 提示：关注 cmd.Wait 与 <-ctx.Done() 的竞态、调用方 defer cancel 的触发时机以及进程组生命周期。
func runCommand(ctx context.Context, command Command, path string, env []string) (string, error) {
	ctx, span := tracer.Start(ctx, "plugin.runCommand")
	defer span.End()

	if len(command.Command) == 0 {
		return "", errors.New("Command is empty")
	}
	cmd := exec.CommandContext(ctx, command.Command[0], append(command.Command[1:], command.Args...)...)

	cmd.Env = withTraceContext(ctx, env)
	cmd.Dir = path

	execId, err := randExecID()
	if err != nil {
		return "", err
	}
	logCtx := log.WithFields(log.Fields{"execID": execId})

	argsToLog := argoexec.GetCommandArgsToLog(cmd)
	logCtx.WithFields(log.Fields{"dir": cmd.Dir}).Info(argsToLog)
	span.SetAttributes(attribute.String("command", command.Command[0]))

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	// Make sure the command is killed immediately on timeout. https://stackoverflow.com/a/38133948/684776
	cmd.SysProcAttr = newSysProcAttr(true)

	start := time.Now()
	err = cmd.Start()
	if err != nil {
		return "", err
	}

	go func() {
		<-ctx.Done()
		// Kill by group ID to make sure child processes are killed. The - tells `kill` that it's a group ID.
		// Since we didn't set Pgid in SysProcAttr, the group ID is the same as the process ID. https://pkg.go.dev/syscall#SysProcAttr

		// Sending a TERM signal first to allow any potential cleanup if needed, and then sending a KILL signal
		_ = sysCallTerm(-cmd.Process.Pid)

		// modify cleanup timeout to allow process to cleanup
		cleanupTimeout := 5 * time.Second
		time.Sleep(cleanupTimeout)

		_ = sysCallKill(-cmd.Process.Pid)
	}()

	err = cmd.Wait()

	duration := time.Since(start)
	output := stdout.String()

	logCtx.WithFields(log.Fields{"duration": duration}).Debug(output)

	if err != nil {
		err := newCmdError(argsToLog, errors.New(err.Error()), strings.TrimSpace(stderr.String()))
		logCtx.Error(err.Error())
		return strings.TrimSuffix(output, "\n"), err
	}

	logCtx = logCtx.WithFields(log.Fields{
		"stderr":  stderr.String(),
		"command": command,
	})
	if output == "" {
		logCtx.Warn("Plugin command returned zero output")
	} else {
		// Log stderr even on successful commands to help develop plugins
		logCtx.Info("Plugin command successful")
	}

	return strings.TrimSuffix(output, "\n"), nil
}

// 【导读】插件命令执行失败的结构化错误：保留日志脱敏后的参数串、stderr 片段与底层原因，
// Error() 拼装为可读消息，最终透传给 reposerver 与 UI 辅助插件排障。
type CmdError struct {
	Args   string
	Stderr string
	Cause  error
}

func (ce *CmdError) Error() string {
	res := fmt.Sprintf("`%v` failed %v", ce.Args, ce.Cause)
	if ce.Stderr != "" {
		res = fmt.Sprintf("%s: %s", res, ce.Stderr)
	}
	return res
}

func newCmdError(args string, cause error, stderr string) *CmdError {
	return &CmdError{Args: args, Stderr: stderr, Cause: cause}
}

// 【导读】把 gRPC 传入的 EnvEntry 列表转换为 exec 所需的 "name=value" 切片，跳过 nil 或空名条目；
// 只负责转换追加，最终由调用方与 os.Environ() 合并。
// Environ returns a list of environment variables in name=value format from a list of variables
func environ(envVars []*apiclient.EnvEntry) []string {
	var environ []string
	for _, item := range envVars {
		if item != nil && item.Name != "" {
			environ = append(environ, fmt.Sprintf("%s=%s", item.Name, item.Value))
		}
	}
	return environ
}

// 【导读】在 baseDir（CMP 根工作目录）下为单次请求创建独立临时目录，并返回必须由调用方 defer 执行的 cleanup 函数；
// 清理失败时记录带 SecurityHigh 与 CWE-459（清理不完整）标记的错误日志，用于暴露源码残留与磁盘占用风险。
// getTempDirMustCleanup creates a temporary directory and returns a cleanup function.
func getTempDirMustCleanup(baseDir string) (workDir string, cleanup func(), err error) {
	workDir, err = files.CreateTempDir(baseDir)
	if err != nil {
		return "", nil, fmt.Errorf("error creating temp dir: %w", err)
	}
	cleanup = func() {
		if err := os.RemoveAll(workDir); err != nil {
			log.WithFields(map[string]any{
				common.SecurityField:    common.SecurityHigh,
				common.SecurityCWEField: common.SecurityCWEIncompleteCleanup,
			}).Errorf("Failed to clean up temp directory: %s", err)
		}
	}
	return workDir, cleanup, nil
}

// 【导读】抽象各类 gRPC 流请求中与具体 RPC 无关的最小能力：接收 AppStreamRequest 与读取请求上下文，
// 使 generateManifestGeneric / matchRepositoryGeneric 能在真实 gRPC 流与测试桩之间复用。
type Stream interface {
	Recv() (*apiclient.AppStreamRequest, error)
	Context() context.Context
}

type GenerateManifestStream interface {
	Stream
	SendAndClose(response *apiclient.ManifestResponse) error
}

// 【导读】GenerateManifest 是 gRPC 入口，委托给 generateManifestGeneric：
// 1）在客户端截止时间前 100ms 截断 ctx（buffered_context.WithEarlierDeadline），预留错误回传时间；
// 2）创建并 defer 清理请求级临时工作目录；
// 3）经 util/cmp.ReceiveRepoStream 边收流边解压源码 tarball（受 PreserveFileMode 控制文件权限模式）；
// 4）用 filepath.Join + Clean 拼接 AppRelPath 并校验不越出 workDir 边界；
// 5）调用 generateManifest 执行插件命令，最后 SendAndClose 回传 ManifestResponse。
// [学习思考] 此处边界校验用 strings.HasPrefix(appPath, workDir) 做字符串前缀判断，而同文件 matchRepository 使用
// securejoin.SecureJoin。两者差异在什么输入下会暴露（例如 appPath 落到 /tmp/work-evil 这类同前缀兄弟目录）？
// 为什么路径穿越防护应依赖显式路径解析与分隔符判断，而非单纯字符串前缀？
// 提示：同时考虑 workDir 自身为根目录或带尾斜杠、以及归档内符号链接的情况。
// GenerateManifest runs generate command from plugin config file and returns generated manifest files
func (s *Service) GenerateManifest(stream apiclient.ConfigManagementPluginService_GenerateManifestServer) error {
	return s.generateManifestGeneric(stream)
}

// 【导读】GenerateManifest 的通用实现，接受 Stream + SendAndClose 抽象的流接口；
// 每次请求独立创建、清理临时目录，核心流程见 GenerateManifest 导读。
func (s *Service) generateManifestGeneric(stream GenerateManifestStream) error {
	ctx, cancel := buffered_context.WithEarlierDeadline(stream.Context(), cmpTimeoutBuffer)
	defer cancel()

	ctx, span := tracer.Start(ctx, "plugin.generateManifestGeneric")
	defer span.End()

	workDir, cleanup, err := getTempDirMustCleanup(common.GetCMPWorkDir())
	if err != nil {
		return fmt.Errorf("error creating workdir for manifest generation: %w", err)
	}
	defer cleanup()

	metadata, err := cmp.ReceiveRepoStream(ctx, stream, workDir, s.initConstants.PluginConfig.Spec.PreserveFileMode)
	if err != nil {
		return fmt.Errorf("generate manifest error receiving stream: %w", err)
	}

	appPath := filepath.Clean(filepath.Join(workDir, metadata.AppRelPath))
	if !strings.HasPrefix(appPath, workDir) {
		return errors.New("illegal appPath: out of workDir bound")
	}
	response, err := s.generateManifest(ctx, appPath, metadata.GetEnv())
	if err != nil {
		return fmt.Errorf("error generating manifests: %w", err)
	}

	log.Tracef("Generated manifests result: %s", response.Manifests)

	err = stream.SendAndClose(response)
	if err != nil {
		return fmt.Errorf("error sending manifest response: %w", err)
	}
	return nil
}

// 【导读】单次清单生成的执行器：在 appDir 下将宿主环境变量与请求携带的环境变量合并
// （RepoServer 注入的 ARGOCD_ENV_* 配置即由此传入），先执行可选的 Init 命令，再执行必选的 Generate 命令，
// 生成输出经 kube.SplitYAMLToString 拆分为多份清单。
// 状态与安全要点：Init 与 Generate 共享同一 appDir，Init 产生的文件改动对 Generate 可见；
// 同名环境变量由追加在后的请求变量覆盖；YAML 拆分失败时仅截取前 1000 份清单写 Debug 日志，避免日志膨胀。
// [学习思考] env 以 append(os.Environ(), environ(envEntries)...) 合并：这既是插件读取 ARGOCD_ENV_* 的通道，
// 也可能让配置错误或恶意的插件覆盖宿主敏感变量；应在哪一层限制可注入的变量名？
// 若 Init 不幂等，对 RepoServer 缓存键设计与多次 Generate 的结果确定性有何影响？
// 提示：从凭据边界、进程隔离与“同一 commit 多次生成结果一致”的缓存假设三方面分析。
// generateManifest runs generate command from plugin config file and returns generated manifest files
func (s *Service) generateManifest(ctx context.Context, appDir string, envEntries []*apiclient.EnvEntry) (*apiclient.ManifestResponse, error) {
	if deadline, ok := ctx.Deadline(); ok {
		log.Infof("Generating manifests with deadline %v from now", time.Until(deadline))
	} else {
		log.Info("Generating manifests with no request-level timeout")
	}

	config := s.initConstants.PluginConfig

	env := append(os.Environ(), environ(envEntries)...)
	if len(config.Spec.Init.Command) > 0 {
		_, err := runCommand(ctx, config.Spec.Init, appDir, env)
		if err != nil {
			return &apiclient.ManifestResponse{}, err
		}
	}

	out, err := runCommand(ctx, config.Spec.Generate, appDir, env)
	if err != nil {
		return &apiclient.ManifestResponse{}, err
	}

	manifests, err := kube.SplitYAMLToString([]byte(out))
	if err != nil {
		sanitizedManifests := manifests
		if len(sanitizedManifests) > 1000 {
			sanitizedManifests = manifests[:1000]
		}
		log.Debugf("Failed to split generated manifests. Beginning of generated manifests: %q", sanitizedManifests)
		return &apiclient.ManifestResponse{}, err
	}

	return &apiclient.ManifestResponse{
		Manifests: manifests,
	}, err
}

type MatchRepositoryStream interface {
	Stream
	SendAndClose(response *apiclient.RepositoryResponse) error
}

// 【导读】gRPC 入口：接收仓库源码流并返回 RepositoryResponse{IsSupported, IsDiscoveryEnabled}。
// 发现规则严格按优先级短路执行：Discover.FileName（文件名通配）> Discover.Find.Glob（支持 ** 的 zglob）
// > Discover.Find.Command（命令输出非空即命中）；任一层配置后即不会再尝试更低优先级规则。
// MatchRepository receives the application stream and checks whether
// its repository type is supported by the config management plugin
// server.
// The checks are implemented in the following order:
//  1. If spec.Discover.FileName is provided it finds for a name match in Applications files
//  2. If spec.Discover.Find.Glob is provided if finds for a glob match in Applications files
//  3. Otherwise it runs the spec.Discover.Find.Command
func (s *Service) MatchRepository(stream apiclient.ConfigManagementPluginService_MatchRepositoryServer) error {
	return s.matchRepositoryGeneric(stream)
}

// 【导读】matchRepositoryGeneric 的通用封装：提前截断截止时间、创建并 defer 清理临时目录，
// 接收源码流后调用 matchRepository 判定，并通过 SendAndClose 返回结果。
func (s *Service) matchRepositoryGeneric(stream MatchRepositoryStream) error {
	bufferedCtx, cancel := buffered_context.WithEarlierDeadline(stream.Context(), cmpTimeoutBuffer)
	defer cancel()

	workDir, cleanup, err := getTempDirMustCleanup(common.GetCMPWorkDir())
	if err != nil {
		return fmt.Errorf("error creating workdir for repository matching: %w", err)
	}
	defer cleanup()

	metadata, err := cmp.ReceiveRepoStream(bufferedCtx, stream, workDir, s.initConstants.PluginConfig.Spec.PreserveFileMode)
	if err != nil {
		return fmt.Errorf("match repository error receiving stream: %w", err)
	}

	isSupported, isDiscoveryEnabled, err := s.matchRepository(bufferedCtx, workDir, metadata.GetEnv(), metadata.GetAppRelPath())
	if err != nil {
		return fmt.Errorf("match repository error: %w", err)
	}
	repoResponse := &apiclient.RepositoryResponse{IsSupported: isSupported, IsDiscoveryEnabled: isDiscoveryEnabled}

	err = stream.SendAndClose(repoResponse)
	if err != nil {
		return fmt.Errorf("error sending match repository response: %w", err)
	}
	return nil
}

// 【导读】插件匹配核心：用 securejoin.SecureJoin 将 appRelPath 安全拼到 workdir 下，再依次执行
// FileName（filepath.Glob）-> Find.Glob（zglob，支持 **）-> Find.Command（stdout 非空为命中）判定；
// 三者均未配置返回 (false, false, nil)，与“已配置但未命中”的 (false, true, nil) 区分发现开关状态。
// 安全细节：SecureJoin 报错时仅写 SecurityHigh/CWE 错误日志并未提前返回，后续仍会基于空/弱的 appPath 继续匹配。
// [学习思考] 三级发现规则“先配置者短路”而非“任一命中即支持”：若插件同时配置 FileName 与 Find.Command，
// 会产生哪些行为差异与运维陷阱？SecureJoin 出错后继续执行是否安全？
// 提示：结合 isDiscoveryConfigured 与 CheckPluginConfiguration 的语义，思考“配置即声明独占发现策略”。
func (s *Service) matchRepository(ctx context.Context, workdir string, envEntries []*apiclient.EnvEntry, appRelPath string) (isSupported bool, isDiscoveryEnabled bool, err error) {
	config := s.initConstants.PluginConfig

	appPath, err := securejoin.SecureJoin(workdir, appRelPath)
	if err != nil {
		log.WithFields(map[string]any{
			common.SecurityField:    common.SecurityHigh,
			common.SecurityCWEField: common.SecurityCWEIncompleteCleanup,
		}).Errorf("error joining workdir %q and appRelPath %q: %v", workdir, appRelPath, err)
	}

	if config.Spec.Discover.FileName != "" {
		log.Debugf("config.Spec.Discover.FileName is provided")
		pattern := filepath.Join(appPath, config.Spec.Discover.FileName)
		matches, err := filepath.Glob(pattern)
		if err != nil {
			e := fmt.Errorf("error finding filename match for pattern %q: %w", pattern, err)
			log.Debug(e)
			return false, true, e
		}
		return len(matches) > 0, true, nil
	}

	if config.Spec.Discover.Find.Glob != "" {
		log.Debugf("config.Spec.Discover.Find.Glob is provided")
		pattern := filepath.Join(appPath, config.Spec.Discover.Find.Glob)
		// filepath.Glob doesn't have '**' support hence selecting third-party lib
		// https://github.com/golang/go/issues/11862
		matches, err := zglob.Glob(pattern)
		if err != nil {
			e := fmt.Errorf("error finding glob match for pattern %q: %w", pattern, err)
			log.Debug(e)
			return false, true, e
		}

		return len(matches) > 0, true, nil
	}

	if len(config.Spec.Discover.Find.Command.Command) > 0 {
		log.Debugf("Going to try runCommand.")
		env := append(os.Environ(), environ(envEntries)...)
		find, err := runCommand(ctx, config.Spec.Discover.Find.Command, appPath, env)
		if err != nil {
			return false, true, fmt.Errorf("error running find command: %w", err)
		}
		return find != "", true, nil
	}

	return false, false, nil
}

// 【导读】抽象“接收源码流 + 回传参数公告”的流接口，供 GetParametersAnnouncement 使用。
// ParametersAnnouncementStream defines an interface able to send/receive a stream of parameter announcements.
type ParametersAnnouncementStream interface {
	Stream
	SendAndClose(response *apiclient.ParametersAnnouncementResponse) error
}

// 【导读】gRPC 入口：提前截断截止时间并创建临时目录 -> 接收源码流并解压 -> 用 filepath.Join + HasPrefix
// 校验 AppRelPath 边界 -> 委托 getParametersAnnouncement 合并静态与动态参数公告 -> SendAndClose 返回响应。
// GetParametersAnnouncement gets parameter announcements for a given Application and repo contents.
func (s *Service) GetParametersAnnouncement(stream apiclient.ConfigManagementPluginService_GetParametersAnnouncementServer) error {
	bufferedCtx, cancel := buffered_context.WithEarlierDeadline(stream.Context(), cmpTimeoutBuffer)
	defer cancel()

	workDir, cleanup, err := getTempDirMustCleanup(common.GetCMPWorkDir())
	if err != nil {
		return fmt.Errorf("error creating workdir for generating parameter announcements: %w", err)
	}
	defer cleanup()

	metadata, err := cmp.ReceiveRepoStream(bufferedCtx, stream, workDir, s.initConstants.PluginConfig.Spec.PreserveFileMode)
	if err != nil {
		return fmt.Errorf("parameters announcement error receiving stream: %w", err)
	}
	appPath := filepath.Clean(filepath.Join(workDir, metadata.AppRelPath))
	if !strings.HasPrefix(appPath, workDir) {
		return errors.New("illegal appPath: out of workDir bound")
	}

	repoResponse, err := getParametersAnnouncement(bufferedCtx, appPath, s.initConstants.PluginConfig.Spec.Parameters.Static, s.initConstants.PluginConfig.Spec.Parameters.Dynamic, metadata.GetEnv())
	if err != nil {
		return fmt.Errorf("get parameters announcement error: %w", err)
	}

	err = stream.SendAndClose(repoResponse)
	if err != nil {
		return fmt.Errorf("error sending parameters announcement response: %w", err)
	}
	return nil
}

// 【导读】参数公告合并器：若配置了动态命令则先执行并解析 JSON 数组；
// 动态公告追加在静态公告之前（dynamic 在前、static 在后），使静态项在后续按顺序覆盖时优先生效。
// 命令执行失败或 JSON 解析失败直接返回错误。
func getParametersAnnouncement(ctx context.Context, appDir string, announcements []*repoclient.ParameterAnnouncement, command Command, envEntries []*apiclient.EnvEntry) (*apiclient.ParametersAnnouncementResponse, error) {
	augmentedAnnouncements := announcements

	if len(command.Command) > 0 {
		env := append(os.Environ(), environ(envEntries)...)
		stdout, err := runCommand(ctx, command, appDir, env)
		if err != nil {
			return nil, fmt.Errorf("error executing dynamic parameter output command: %w", err)
		}

		var dynamicParamAnnouncements []*repoclient.ParameterAnnouncement
		err = json.Unmarshal([]byte(stdout), &dynamicParamAnnouncements)
		if err != nil {
			return nil, fmt.Errorf("error unmarshaling dynamic parameter output into ParametersAnnouncementResponse: %w", err)
		}

		// dynamic goes first, because static should take precedence by being later.
		augmentedAnnouncements = append(dynamicParamAnnouncements, announcements...)
	}

	repoResponse := &apiclient.ParametersAnnouncementResponse{
		ParameterAnnouncements: augmentedAnnouncements,
	}
	return repoResponse, nil
}

// 【导读】轻量探测 RPC：无需源码流，仅返回是否配置了任一发现机制（供 RepoServer 决定是否走 CMP 发现）
// 以及插件是否需要 Git 凭据（ProvideGitCreds）。
func (s *Service) CheckPluginConfiguration(_ context.Context, _ *empty.Empty) (*apiclient.CheckPluginConfigurationResponse, error) {
	isDiscoveryConfigured := s.isDiscoveryConfigured()
	response := &apiclient.CheckPluginConfigurationResponse{IsDiscoveryConfigured: isDiscoveryConfigured, ProvideGitCreds: s.initConstants.PluginConfig.Spec.ProvideGitCreds}

	return response, nil
}

// 【导读】判断三类发现规则中是否至少配置了一项，语义需与 matchRepository 的三级优先级保持一致。
func (s *Service) isDiscoveryConfigured() (isDiscoveryConfigured bool) {
	config := s.initConstants.PluginConfig
	return config.Spec.Discover.FileName != "" || config.Spec.Discover.Find.Glob != "" || len(config.Spec.Discover.Find.Command.Command) > 0
}
