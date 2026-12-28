package main

// 【文件导读】
// 1. 架构定位：本文件是 Argo CD 3.8.0 的“多合一二进制”（busybox 风格）总入口，对应阶段 1（多合一二进制入口与全局命令分发）。
// 所有组件共享同一份编译产物，启动时根据可执行文件名（或 ARGOCD_BINARY_NAME 环境变量）决定实际运行
// CLI、API Server、Application Controller、Repo Server、ApplicationSet Controller、CMP Server、
// Commit Server、Notifications Controller、Dex、GitAskPass、K8sAuth 中的哪一个。
// 2. 核心速览：binaryNameEnv 指定覆盖二进制名的环境变量；init 负责把 klog 接入 logrus 日志体系；
// selectCommand（包级变量，便于单测替换）完成二进制名到 Cobra 命令的映射并标记是否为 CLI；
// main 负责启动前环境修正、命令执行，以及 ExitError / 插件错误与退出码的统一收敛出口。
// 3. 上下游关系：上游是容器镜像中的符号链接（如 /usr/local/bin/argocd-server -> argocd）或显式设置的
// ARGOCD_BINARY_NAME；下游通过各子组件 cmd/*/commands.NewCommand() 构造各自的 Cobra 命令树；
// 当 CLI 遇到未知子命令时，错误交由 cmd/argocd/commands 的 DefaultPluginHandler 查找并执行 argocd-<name> 外部插件。
// 4. 建议阅读顺序：先看 binaryNameEnv 与 init 了解全局前置设置，再看 selectCommand 把握组件映射与 isArgocdCLI 语义，
// 最后精读 main 的三段处理（SRV 关闭、二进制名解析、错误与退出码处理），并配合 cmd/main_test.go、
// cmd/util/exit_error.go、cmd/argocd/commands/plugin.go 对照阅读。

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"

	"github.com/spf13/cobra"
	"k8s.io/klog/v2"

	appcontroller "github.com/argoproj/argo-cd/v3/cmd/argocd-application-controller/commands"
	applicationset "github.com/argoproj/argo-cd/v3/cmd/argocd-applicationset-controller/commands"
	cmpserver "github.com/argoproj/argo-cd/v3/cmd/argocd-cmp-server/commands"
	commitserver "github.com/argoproj/argo-cd/v3/cmd/argocd-commit-server/commands"
	dex "github.com/argoproj/argo-cd/v3/cmd/argocd-dex/commands"
	gitaskpass "github.com/argoproj/argo-cd/v3/cmd/argocd-git-ask-pass/commands"
	k8sauth "github.com/argoproj/argo-cd/v3/cmd/argocd-k8s-auth/commands"
	notification "github.com/argoproj/argo-cd/v3/cmd/argocd-notification/commands"
	reposerver "github.com/argoproj/argo-cd/v3/cmd/argocd-repo-server/commands"
	apiserver "github.com/argoproj/argo-cd/v3/cmd/argocd-server/commands"
	cli "github.com/argoproj/argo-cd/v3/cmd/argocd/commands"
	"github.com/argoproj/argo-cd/v3/cmd/util"
	"github.com/argoproj/argo-cd/v3/common"
	argoerrors "github.com/argoproj/argo-cd/v3/util/errors"
	"github.com/argoproj/argo-cd/v3/util/grpc"
	"github.com/argoproj/argo-cd/v3/util/log"
)

// binaryNameEnv 允许在不依赖可执行文件名的情况下显式指定要运行的组件名（取值应与 common.Command* 常量一致），
// 常用于本地调试、单二进制镜像或测试环境。
const (
	binaryNameEnv = "ARGOCD_BINARY_NAME"
)

// init 在任何子命令构造之前把 klog（client-go 等 Kubernetes 依赖使用的日志门面）重定向到 Argo CD 统一的
// logrus logger，确保所有组件的日志级别与格式配置一致。
func init() {
	// Make sure klog uses the configured log level and format.
	klog.SetLogger(log.NewLogrusLogger(log.NewWithCurrentConfig()))
}

// selectCommand 根据二进制名返回对应的 Cobra 根命令，并用 isArgocdCLI 标记该入口是否具备 CLI 语义
// （需要手动处理错误/用法输出，并允许未知命令回退到外部插件）。
// 设计意图：它被声明为包级变量而非普通函数，是为了让 cmd/main_test.go 能替换其实现，
// 从而隔离真实命令树，专门验证 main 的 ExitError 与插件错误处理分支。
//
// [学习思考]
//  1. 为什么 Argo CD 选择“单二进制 + 符号链接/环境变量分发”，而不是为每个组件构建独立二进制？
//     请从镜像体积、依赖版本一致性、发布流水线与进程隔离角度权衡。
//     提示：观察 cmd/ 下每个组件仍保留独立的 commands 包。
//  2. main 中先取 os.Args[0] 的基名，再允许 ARGOCD_BINARY_NAME 覆盖。这个优先级在容器/K8s 部署中，
//     以及 git-ask-pass 或 k8s-auth 被外部程序按固定路径（如 /usr/local/bin/argocd）调用时，有什么价值与风险？
//  3. isArgocdCLI 为 true 的不仅有 argocd，还包括 cmpserver、gitaskpass、k8sauth。为什么这三个“非交互式”组件
//     也需要走 CLI 的错误静默、ExitError 与插件错误处理路径？
//     提示：它们同样通过 Cobra 校验参数，并把错误与退出码反馈给调用方（如 git、kube-apiserver、repo-server）。
//  4. default 分支把任意未知二进制名（如 argocd-linux-amd64、argocd-windows-amd64.exe，甚至被重命名的二进制）
//     都当作 CLI。这种兜底的便利性与潜在误判是什么？若将来新增组件却忘记在 switch 中注册，会出现什么现象？
//     提示：结合 common.Command* 常量与发行包命名约定思考。
//
// selectCommand selects the appropriate command based on the binary name.
// It is a variable so cmd/main_test.go can mock the command selection for testing the exit error handling.
var selectCommand = func(binaryName string) (command *cobra.Command, isArgocdCLI bool) {
	switch binaryName {
	case common.CommandCLI:
		return cli.NewCommand(), true
	case common.CommandServer:
		return apiserver.NewCommand(), false
	case common.CommandApplicationController:
		return appcontroller.NewCommand(), false
	case common.CommandRepoServer:
		return reposerver.NewCommand(), false
	case common.CommandCMPServer:
		return cmpserver.NewCommand(), true
	case common.CommandCommitServer:
		return commitserver.NewCommand(), false
	case common.CommandDex:
		return dex.NewCommand(), false
	case common.CommandNotifications:
		return notification.NewCommand(), false
	case common.CommandGitAskPass:
		return gitaskpass.NewCommand(), true
	case common.CommandApplicationSetController:
		return applicationset.NewCommand(), false
	case common.CommandK8sAuth:
		return k8sauth.NewCommand(), true
	default:
		// "argocd-linux-amd64", "argocd-darwin-amd64", "argocd-windows-amd64.exe" are also valid binary names
		return cli.NewCommand(), true
	}
}

// main 是全部组件共用的进程入口：先关闭 gRPC 的 DNS SRV 查询，再解析目标二进制名
// （ARGOCD_BINARY_NAME 优先于 os.Args[0] 基名），经 selectCommand 得到命令树后统一执行，
// 并把 ExitError、普通错误与 CLI 插件错误收敛为确定的进程退出码。
// 对 CLI 入口会设置 SilenceErrors/SilenceUsage，避免 Cobra 在插件场景下重复打印错误与用法，
// 真正的错误展示与插件发现交由下方流程与 DefaultPluginHandler 处理。
//
// [学习思考]
//  1. grpc.DisableSRVLookups() 必须在任何 gRPC 连接建立之前调用，且它通过 go:linkname 修改 grpc 内部变量。
//     为什么把这类“全局环境修正”放在 main 最前面？若某个组件在 init() 阶段就拨号 gRPC 会怎样？
//     提示：阅读 util/grpc/srvworkaround.go 中的 panic 保护。
//  2. 为什么仅对 isArgocdCLI 设置 SilenceErrors/SilenceUsage，而 Server/Controller 等长驻服务保持 Cobra 默认行为？
//     提示：考虑插件执行、未知命令回退，以及服务启动失败时运维人员看到的输出差异。
//  3. 处理 *util.ExitError 时区分 IsPlainText()：普通消息走 fmt.Println，非纯文本走 argoerrors.Fatal。
//     这种区分解决了什么场景？如果所有错误都走 logger，脚本消费 CLI 输出会遇到什么问题？
//  4. 插件执行失败且返回 *exec.ExitError 时，main 透传插件的真实退出码，否则回退为 1。
//     为什么透传退出码对 Shell 脚本、CI 流水线和 argocd 插件生态很重要？如果统一返回 1 会造成什么语义丢失？
//     提示：结合 cmd/argocd/commands/plugin.go 中 HandleCommandExecutionError 的返回值设计。
func main() {
	// Enable the workaround for the SRV GRPC bug
	grpc.DisableSRVLookups()

	binaryName := filepath.Base(os.Args[0])
	if val := os.Getenv(binaryNameEnv); val != "" {
		binaryName = val
	}

	command, isArgocdCLI := selectCommand(binaryName)

	if isArgocdCLI {
		// silence errors and usages since we'll be printing them manually.
		// This is because if we execute a plugin, the initial
		// errors and usage are always going to get printed that we don't want.
		command.SilenceErrors = true
		command.SilenceUsage = true
	}

	err := command.Execute()
	// if an error is present, try to look for various scenarios
	// such as if the error is from the execution of a normal argocd command,
	// unknown command error or any other.
	if err != nil {
		if e, ok := errors.AsType[*util.ExitError](err); ok {
			if msg := e.Message(); msg != "" {
				if e.IsPlainText() {
					fmt.Println(msg) //nolint:forbidigo // CLI exit message for the user
				} else {
					argoerrors.Fatal(e.ExitCode(), msg)
				}
			}

			os.Exit(e.ExitCode())
		}

		errMsg, pluginErr := cli.NewDefaultPluginHandler().HandleCommandExecutionError(err, isArgocdCLI, os.Args)
		if pluginErr != nil {
			os.Stdout.WriteString(errMsg)
			if exitErr, ok := errors.AsType[*exec.ExitError](pluginErr); ok {
				// Return the actual plugin exit code
				os.Exit(exitErr.ExitCode())
			}
			// Fallback to exit code 1 if the error isn't an exec.ExitError
			os.Exit(1)
		}
	}
}
