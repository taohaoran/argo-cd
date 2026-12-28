package common

// 【文件导读】
// 1）定位：本文件属于阶段 1（全局契约、常量与组件协议定义），是主链路 A/B/C/D 的公共基础，
//    集中定义 Argo CD 3.8.0 各组件共享的硬编码契约：组件二进制名、内部服务地址与端口、
//    ConfigMap/Secret 资源名、Kubernetes 标签/注解键（tracking-id、compare-options、secret-type 等）、
//    环境变量（Git 重试、控制器分片、gRPC、凭据缓存时长等）、默认超时与安全日志分级。
//    这些常量被 controller、repo-server、server、applicationset-controller、CLI 及安装清单共同依赖，
//    实质上是一份隐式协议：改动键名或默认值会同时影响升级兼容性与已部署资源。
// 2）核心内容速览：主体是分组 const（二进制名、默认地址/端口、ConfigMap/Secret 名、标签注解、
//    环境变量、路径约定、安全日志字段与 CWE 编号），以及若干从环境变量读取配置的辅助函数
//    （GetGnuPGHomePath、GetPluginSockFilePath、GetCMPChunkSize、GetCMPWorkDir、
//    GetGRPCKeepAliveEnforcementMinimum/Time、GetChangePasswordSSOTokenMaxAge）和
//    SetOptionalRedisPasswordFromKubeConfig、ErrTokenVerification 等通用错误/包级变量。
// 3）上下游关系：上游由各组件启动参数解析与 util/env 读取；下游被 controller、server、repo-server、
//    cmp-server、applicationset-controller、util/* 与 e2e 测试引用；资源名与镜像内路径需与
//    manifests/ 下的安装清单保持一致。
// 4）建议阅读顺序：先看 Command* 与 ConfigMap/Secret 名称，再看标签/注解契约与 Env 变量，
//    最后阅读各 Get* 配置解析函数，体会“环境变量优先、非法值回退默认”的统一约定。

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/sirupsen/logrus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/argoproj/argo-cd/v3/util/env"
)

// Argo CD component names
// 各组件可执行文件（二进制）名称的统一常量，供进程拉起、容器 entrypoint、
// CLI 子进程调用与日志标识复用，属于安装清单与代码之间的硬编码契约。
const (
	CommandCLI                      = "argocd"
	CommandApplicationController    = "argocd-application-controller"
	CommandApplicationSetController = "argocd-applicationset-controller"
	CommandServer                   = "argocd-server"
	CommandCMPServer                = "argocd-cmp-server"
	CommandCommitServer             = "argocd-commit-server"
	CommandGitAskPass               = "argocd-git-ask-pass"
	CommandNotifications            = "argocd-notifications"
	CommandK8sAuth                  = "argocd-k8s-auth"
	CommandDex                      = "argocd-dex"
	CommandRepoServer               = "argocd-repo-server"
)

// Default service addresses and URLS of Argo CD internal services
const (
	// DefaultRepoServerAddr is the gRPC address of the Argo CD repo server
	DefaultRepoServerAddr = "argocd-repo-server:8081"
	// DefaultCommitServerAddr is the gRPC address of the Argo CD commit server
	DefaultCommitServerAddr = "argocd-commit-server:8086"
	// DefaultDexServerAddr is the HTTP address of the Dex OIDC server, which we run a reverse proxy against
	DefaultDexServerAddr = "argocd-dex-server:5556"
	// DefaultRedisAddr is the default redis address
	DefaultRedisAddr = "argocd-redis:6379"
)

// Kubernetes ConfigMap and Secret resource names which hold Argo CD settings
// Argo CD 所有配置类 ConfigMap/Secret 的固定名称（argocd-cm、argocd-secret、RBAC、TLS、GPG、
// 分片映射等）。这些名称同时被安装清单（manifests/）、控制器与 API Server 的 Settings 管理器引用，
// 重命名或修改键名会破坏已有集群的升级兼容性。
const (
	ArgoCDConfigMapName              = "argocd-cm"
	ArgoCDSecretName                 = "argocd-secret"
	ArgoCDNotificationsConfigMapName = "argocd-notifications-cm"
	ArgoCDNotificationsSecretName    = "argocd-notifications-secret"
	ArgoCDRBACConfigMapName          = "argocd-rbac-cm"
	// ArgoCDKnownHostsConfigMapName contains SSH known hosts data for connecting repositories. Will get mounted as volume to pods
	ArgoCDKnownHostsConfigMapName = "argocd-ssh-known-hosts-cm"
	// ArgoCDTLSCertsConfigMapName contains TLS certificate data for connecting repositories. Will get mounted as volume to pods
	ArgoCDTLSCertsConfigMapName = "argocd-tls-certs-cm"
	ArgoCDGPGKeysConfigMapName  = "argocd-gpg-keys-cm"
	// ArgoCDClusterCAConfigMapName contains the default CA bundle used to verify the Kubernetes API server of clusters
	// that do not define their own tlsClientConfig.caData. It has no effect on repository connections.
	ArgoCDClusterCAConfigMapName = "argocd-default-cluster-ca-cm"
	// ArgoCDClusterCAConfigMapKey is the key in ArgoCDClusterCAConfigMapName holding the PEM encoded CA bundle
	ArgoCDClusterCAConfigMapKey = "ca.crt"
	// ArgoCDAppControllerShardConfigMapName contains the application controller to shard mapping
	ArgoCDAppControllerShardConfigMapName = "argocd-app-controller-shard-cm"
	ArgoCDCmdParamsConfigMapName          = "argocd-cmd-params-cm"
)

// Some default configurables
const (
	DefaultSystemNamespace = "kube-system"
	DefaultRepoType        = "git"
)

// Default listener ports for ArgoCD components
const (
	DefaultPortAPIServer              = 8080
	DefaultPortRepoServer             = 8081
	DefaultPortArgoCDMetrics          = 8082
	DefaultPortArgoCDAPIServerMetrics = 8083
	DefaultPortRepoServerMetrics      = 8084
	DefaultPortCommitServer           = 8086
	DefaultPortCommitServerMetrics    = 8087
)

// DefaultAddressAPIServer for ArgoCD components
const (
	DefaultAddressAdminDashboard      = "localhost"
	DefaultAddressAPIServer           = "0.0.0.0"
	DefaultAddressAPIServerMetrics    = "0.0.0.0"
	DefaultAddressRepoServer          = "0.0.0.0"
	DefaultAddressRepoServerMetrics   = "0.0.0.0"
	DefaultAddressCommitServer        = "0.0.0.0"
	DefaultAddressCommitServerMetrics = "0.0.0.0"
)

// Default paths on the pod's file system
const (
	// DefaultPathTLSConfig is the default path where TLS certificates for repositories are located
	DefaultPathTLSConfig = "/app/config/tls"
	// DefaultPathSSHConfig is the default path where SSH known hosts are stored
	DefaultPathSSHConfig = "/app/config/ssh"
	// DefaultSSHKnownHostsName is the Default name for the SSH known hosts file
	DefaultSSHKnownHostsName = "ssh_known_hosts"
	// DefaultGnuPgHomePath is the Default path to GnuPG home directory
	DefaultGnuPgHomePath = "/app/config/gpg/keys"
	// DefaultAppConfigPath is the Default path to repo server TLS endpoint config
	DefaultAppConfigPath = "/app/config"
	// DefaultPluginSockFilePath is the Default path to cmp server plugin socket file
	DefaultPluginSockFilePath = "/home/argocd/cmp-server/plugins"
	// DefaultPluginConfigFilePath is the Default path to cmp server plugin configuration file
	DefaultPluginConfigFilePath = "/home/argocd/cmp-server/config"
	// PluginConfigFileName is the Plugin Config File is a ConfigManagementPlugin manifest located inside the plugin container
	PluginConfigFileName = "plugin.yaml"
)

// consts for podrequests metrics in cache/info
const (
	PodRequestsCPU = "cpu"
	PodRequestsMEM = "memory"
)

// Argo CD application related constants
// 应用级协议常量：Cookie 名称与有效期、凭据缓存时长、密码规则、控制器分片算法标识与心跳重试次数。
// 其中分片算法字符串（legacy/round-robin/consistent-hashing）会写入环境变量与 ConfigMap，
// 属于跨版本必须保持稳定的枚举值。
// [学习思考] 在滚动升级期间，新旧版本的 application-controller 可能同时消费同一份分片映射，
// 若把算法从 legacy 切到 round-robin 或 consistent-hashing，集群到分片的归属会如何漂移？
// 为什么默认值仍保留为 LegacyShardingAlgorithm？
// 提示：结合 AppControllerHeartbeatUpdateRetryCount 与“最小化分片/集群增删时的映射变化”目标思考。
const (
	// ArgoCDAdminUsername is the username of the 'admin' user
	ArgoCDAdminUsername = "admin"
	// ArgoCDUserAgentName is the default user-agent name used by the gRPC API client library and grpc-gateway
	ArgoCDUserAgentName = "argocd-client"
	// ArgoCDSSAManager is the default argocd manager name used by server-side apply syncs
	ArgoCDSSAManager = "argocd-controller"
	// AuthCookieName is the HTTP cookie name where we store our auth token
	AuthCookieName = "argocd.token"
	// StateCookieName is the HTTP cookie name that holds temporary nonce tokens for CSRF protection
	StateCookieName = "argocd.oauthstate"
	// SSOAutoLoginPausedCookieName is the HTTP cookie name that tells the UI not to redirect to SSO after a logout
	SSOAutoLoginPausedCookieName = "argocd.sso.autoLoginPaused"
	// StateCookieMaxAge is the maximum age of the oauth state cookie
	StateCookieMaxAge = time.Minute * 5

	// DefaultChangePasswordSSOTokenMaxAge is the default max token age for password change operation
	DefaultChangePasswordSSOTokenMaxAge = time.Minute * 5
	// ChangePasswordSSOTokenMaxAgeLimit is the maximum allowed value for configurable SSO token max age
	ChangePasswordSSOTokenMaxAgeLimit = time.Minute * 10
	// GithubAppCredsExpirationDuration is the default time used to cache the GitHub app credentials
	GithubAppCredsExpirationDuration = time.Minute * 60
	// AzureServicePrincipalCredsExpirationDuration is the default time used to cache the Azure service principal credentials
	// SP tokens are valid for 60 minutes, so cache for 59 minutes to avoid issues with token expiration when taking the cleanup interval of 1 minute into account
	AzureServicePrincipalCredsExpirationDuration = time.Minute * 59

	// PasswordPatten is the default password pattern
	PasswordPatten = `^.{8,32}$`

	// LegacyShardingAlgorithm is the default value for Sharding Algorithm it uses an `uid` based distribution (non-uniform)
	LegacyShardingAlgorithm = "legacy"
	// RoundRobinShardingAlgorithm is a flag value that can be opted for Sharding Algorithm it uses an equal distribution across all shards
	RoundRobinShardingAlgorithm = "round-robin"
	// AppControllerHeartbeatUpdateRetryCount is the retry count for updating the Shard Mapping to the Shard Mapping ConfigMap used by Application Controller
	AppControllerHeartbeatUpdateRetryCount = 3

	// ConsistentHashingWithBoundedLoadsAlgorithm uses an algorithm that tries to use an equal distribution across
	// all shards but is optimised to handle sharding and/or cluster addition or removal. In case of sharding or
	// cluster changes, this algorithm minimises the changes between shard and clusters assignments.
	ConsistentHashingWithBoundedLoadsAlgorithm = "consistent-hashing"

	DefaultShardingAlgorithm = LegacyShardingAlgorithm
)

// Dex related constants
const (
	// DexAPIEndpoint is the endpoint where we serve the Dex API server
	DexAPIEndpoint = "/api/dex"
	// LoginEndpoint is Argo CD's shorthand login endpoint which redirects to dex's OAuth 2.0 provider's consent page
	LoginEndpoint = "/auth/login"
	// LogoutEndpoint is Argo CD's shorthand logout endpoint which invalidates OIDC session after logout
	LogoutEndpoint = "/auth/logout"
	// CallbackEndpoint is Argo CD's final callback endpoint we reach after OAuth 2.0 login flow has been completed
	CallbackEndpoint = "/auth/callback"
	// DexCallbackEndpoint is Argo CD's final callback endpoint when Dex is configured
	DexCallbackEndpoint = "/api/dex/callback"
	// DexDeviceCallbackEndpoint is the Dex-internal device authorization callback
	// endpoint (RFC 8628). Dex uses this as the redirect_uri when forwarding the
	// user to the upstream connector (e.g. GitHub) during a device flow, so it
	// must be registered in the argo-cd-cli static client's redirectURIs.
	DexDeviceCallbackEndpoint = "/api/dex/device/callback"
	// ArgoCDClientAppName is name of the Oauth client app used when registering our web app to dex
	ArgoCDClientAppName = "Argo CD"
	// ArgoCDClientAppID is the Oauth client ID we will use when registering our app to dex
	ArgoCDClientAppID = "argo-cd"
	// ArgoCDCLIClientAppName is name of the Oauth client app used when registering our CLI to dex
	ArgoCDCLIClientAppName = "Argo CD CLI"
	// ArgoCDCLIClientAppID is the Oauth client ID we will use when registering our CLI to dex
	ArgoCDCLIClientAppID = "argo-cd-cli"
	// DexFederatedScope allows to receive the federated_claims from Dex. https://dexidp.io/docs/configuration/custom-scopes-claims-clients/
	DexFederatedScope = "federated:id"
)

// Resource metadata labels and annotations (keys and values) used by Argo CD components
// 资源跟踪与行为控制相关的标签/注解键契约：
// - LabelKeyAppInstance / AnnotationKeyAppInstance（tracking-id）用于把活集群中的资源归属到某个 Application；
// - LabelKeySecretType 及其取值区分 cluster/repository/repo-creds/repository-write 等 Secret 角色；
// - AnnotationKeyAppSkipReconcile、AnnotationKeyIgnoreDifferences、AnnotationCompareOptions、
//   AnnotationIgnoreHealthCheck 等用于控制 diff、健康评估与调和行为；
// - AnnotationKeyLinkPrefix 为 UI 外链扩展点，AnnotationKeyManagedBy 标记 Argo CD 管理的资源。
// 这些键被 controller 写入资源元数据、被 UI/CLI 反向解析，任意改动都会影响存量资源识别。
// [学习思考] 若用户手动删掉资源上的 tracking-id 注解或将其改写成另一个 Application 的名称，
// 会出现什么一致性风险（例如两个 Application 争抢同一资源、级联删除误伤）？
// 提示：对比基于标签（app.kubernetes.io/instance）与基于 tracking-id 的资源归属判定优先级。
const (
	// LabelKeyAppInstance is the label key to use to uniquely identify the instance of an application
	// The Argo CD application name is used as the instance name
	LabelKeyAppInstance = "app.kubernetes.io/instance"
	// LabelKeyAppName is the label key to use to uniquely identify the name of the Kubernetes application
	LabelKeyAppName = "app.kubernetes.io/name"
	// LabelKeyAutoLabelClusterInfo if set to true will automatically add extra labels from the cluster info (currently it only adds a k8s version label)
	LabelKeyAutoLabelClusterInfo = "argocd.argoproj.io/auto-label-cluster-info"
	// LabelKeyLegacyApplicationName is the legacy label (v0.10 and below) and is superseded by 'app.kubernetes.io/instance'
	LabelKeyLegacyApplicationName = "applications.argoproj.io/app-name"
	// LabelKeySecretType contains the type of argocd secret (currently: 'cluster', 'repository', 'repo-config' or 'repo-creds')
	LabelKeySecretType = "argocd.argoproj.io/secret-type"
	// LabelKeyClusterKubernetesVersion contains the kubernetes version of the cluster secret if it has been enabled
	LabelKeyClusterKubernetesVersion = "argocd.argoproj.io/kubernetes-version"
	// LabelValueSecretTypeCluster indicates a secret type of cluster
	LabelValueSecretTypeCluster = "cluster"
	// LabelValueSecretTypeRepository indicates a secret type of repository
	LabelValueSecretTypeRepository = "repository"
	// LabelValueSecretTypeRepoCreds indicates a secret type of repository credentials
	LabelValueSecretTypeRepoCreds = "repo-creds"
	// LabelValueSecretTypeRepositoryWrite indicates a secret type of repository credentials for writing
	LabelValueSecretTypeRepositoryWrite = "repository-write"
	// LabelValueSecretTypeRepoCredsWrite indicates a secret type of repository credentials for writing for templating
	LabelValueSecretTypeRepoCredsWrite = "repo-write-creds"
	// LabelValueSecretTypeSCMCreds indicates a secret type of SCM credentials
	LabelValueSecretTypeSCMCreds = "scm-creds"

	// AnnotationKeyAppInstance is the Argo CD application name is used as the instance name
	AnnotationKeyAppInstance = "argocd.argoproj.io/tracking-id"
	AnnotationInstallationID = "argocd.argoproj.io/installation-id"

	// AnnotationCompareOptions is a comma-separated list of options for comparison
	AnnotationCompareOptions = "argocd.argoproj.io/compare-options"

	// AnnotationClientSideApplyMigrationManager specifies a custom field manager for client-side apply migration
	AnnotationClientSideApplyMigrationManager = "argocd.argoproj.io/client-side-apply-migration-manager"

	// AnnotationIgnoreHealthCheck when set on an Application's immediate child indicates that its health check
	// can be disregarded.
	AnnotationIgnoreHealthCheck = "argocd.argoproj.io/ignore-healthcheck"

	// AnnotationKeyManagedBy is annotation name which indicates that k8s resource is managed by an application.
	AnnotationKeyManagedBy = "managed-by"
	// AnnotationValueManagedByArgoCD is a 'managed-by' annotation value for resources managed by Argo CD
	AnnotationValueManagedByArgoCD = "argocd.argoproj.io"

	// AnnotationKeyLinkPrefix tells the UI to add an external link icon to the application node
	// that links to the value given in the annotation.
	// The annotation key must be followed by a unique identifier. Ex: link.argocd.argoproj.io/dashboard
	// It's valid to have multiple annotations that match the prefix.
	// Values can simply be a url or they can have
	// an optional link title separated by a "|"
	// Ex: "http://grafana.example.com/d/yu5UH4MMz/deployments"
	// Ex: "Go to Dashboard|http://grafana.example.com/d/yu5UH4MMz/deployments"
	AnnotationKeyLinkPrefix = "link.argocd.argoproj.io/"
	// AnnotationKeyIgnoreDefaultLinks tells the Application to not add autogenerated links from this object into its externalURLs
	// This applies to ingress objects and takes effect if set to "true"
	// This only disables the default behavior of generating links based on the ingress spec, and does not disable AnnotationKeyLinkPrefix
	AnnotationKeyIgnoreDefaultLinks = "argocd.argoproj.io/ignore-default-links"

	// AnnotationKeyAppSkipReconcile tells the Application to skip the Application controller reconcile.
	// Skip reconcile when the value is "true" or any other string values that can be strconv.ParseBool() to be true.
	AnnotationKeyAppSkipReconcile = "argocd.argoproj.io/skip-reconcile"

	// AnnotationKeyIgnoreDifferences allows resources to specify ignore-differences rules as inline YAML.
	// The value must be a YAML list, currently only supports jsonPointers key listing RFC6901 JSON Pointer paths.
	// Example:
	//   argocd.argoproj.io/ignore-differences: |-
	//     jsonPointers:
	//     - /spec/replicas
	AnnotationKeyIgnoreDifferences = "argocd.argoproj.io/ignore-differences"

	// LabelKeyComponentRepoServer is the label key to identify the component as repo-server
	LabelKeyComponentRepoServer = "app.kubernetes.io/component"
	// LabelValueComponentRepoServer is the label value for the repo-server component
	LabelValueComponentRepoServer = "repo-server"
)

// Environment variables for tuning and debugging Argo CD
// 运行时调优与调试环境变量名清单：Git 重试策略、manifest 生成失败后的暂停节流、控制器副本/分片/
// 心跳、gRPC 消息大小与保活、日志格式、凭据缓存时长、API Server/Repo Server 组件名等。
// 大部分变量由 util/env 解析并在非法时回退到默认值，供 Chart 与 ConfigMap 注入。
const (
	// EnvVarSSODebug is an environment variable to enable additional OAuth debugging in the API server
	EnvVarSSODebug = "ARGOCD_SSO_DEBUG"
	// EnvVarRBACDebug is an environment variable to enable additional RBAC debugging in the API server
	EnvVarRBACDebug = "ARGOCD_RBAC_DEBUG"
	// EnvVarSSHDataPath overrides the location where SSH known hosts for repo access data is stored
	EnvVarSSHDataPath = "ARGOCD_SSH_DATA_PATH"
	// EnvVarTLSDataPath overrides the location where TLS certificate for repo access data is stored
	EnvVarTLSDataPath = "ARGOCD_TLS_DATA_PATH"
	// EnvGitAttemptsCount specifies number of git remote operations attempts count
	EnvGitAttemptsCount = "ARGOCD_GIT_ATTEMPTS_COUNT"
	// EnvGitRetryMaxDuration specifies max duration of git remote operation retry
	EnvGitRetryMaxDuration = "ARGOCD_GIT_RETRY_MAX_DURATION"
	// EnvGitRetryDuration specifies duration of git remote operation retry
	EnvGitRetryDuration = "ARGOCD_GIT_RETRY_DURATION"
	// EnvGitRetryFactor specifies factor of git remote operation retry
	EnvGitRetryFactor = "ARGOCD_GIT_RETRY_FACTOR"
	// EnvGitSubmoduleEnabled overrides git submodule support, true by default
	EnvGitSubmoduleEnabled = "ARGOCD_GIT_MODULES_ENABLED"
	// EnvHelmUserAgent specifies the User-Agent header for Helm repository requests
	EnvHelmUserAgent = "ARGOCD_HELM_USER_AGENT"
	// EnvGnuPGHome is the path to ArgoCD's GnuPG keyring for signature verification
	EnvGnuPGHome = "ARGOCD_GNUPGHOME"
	// EnvWatchAPIBufferSize is the buffer size used to transfer K8S watch events to watch API consumer
	EnvWatchAPIBufferSize = "ARGOCD_WATCH_API_BUFFER_SIZE"
	// EnvPauseGenerationAfterFailedAttempts will pause manifest generation after the specified number of failed generation attempts
	EnvPauseGenerationAfterFailedAttempts = "ARGOCD_PAUSE_GEN_AFTER_FAILED_ATTEMPTS"
	// EnvPauseGenerationMinutes pauses manifest generation for the specified number of minutes, after sufficient manifest generation failures
	EnvPauseGenerationMinutes = "ARGOCD_PAUSE_GEN_MINUTES"
	// EnvPauseGenerationRequests pauses manifest generation for the specified number of requests, after sufficient manifest generation failures
	EnvPauseGenerationRequests = "ARGOCD_PAUSE_GEN_REQUESTS"
	// EnvControllerReplicas is the number of controller replicas
	EnvControllerReplicas = "ARGOCD_CONTROLLER_REPLICAS"
	// EnvControllerHeartbeatTime will update the heartbeat for application controller to claim shard
	EnvControllerHeartbeatTime = "ARGOCD_CONTROLLER_HEARTBEAT_TIME"
	// EnvControllerShard is the shard number that should be handled by controller
	EnvControllerShard = "ARGOCD_CONTROLLER_SHARD"
	// EnvControllerShardingAlgorithm is the distribution sharding algorithm to be used: legacy or round-robin
	EnvControllerShardingAlgorithm = "ARGOCD_CONTROLLER_SHARDING_ALGORITHM"
	// EnvControllerReconciledAtHeartbeat bounds how stale the persisted Application
	// status.reconciledAt field may become while nothing else in status changes
	EnvControllerReconciledAtHeartbeat = "ARGOCD_APPLICATION_CONTROLLER_RECONCILED_AT_HEARTBEAT"
	// EnvEnableDynamicClusterDistribution enables dynamic sharding (ALPHA)
	EnvEnableDynamicClusterDistribution = "ARGOCD_ENABLE_DYNAMIC_CLUSTER_DISTRIBUTION"
	// EnvEnableGRPCTimeHistogramEnv enables gRPC metrics collection
	EnvEnableGRPCTimeHistogramEnv = "ARGOCD_ENABLE_GRPC_TIME_HISTOGRAM"
	// EnvGithubAppCredsExpirationDuration controls the caching of Github app credentials. This value is in minutes (default: 60)
	EnvGithubAppCredsExpirationDuration = "ARGOCD_GITHUB_APP_CREDS_EXPIRATION_DURATION"
	// EnvAzureServicePrincipalCredsExpirationDuration controls the caching of Azure service principal credentials. This value is in minutes (default: 59). Any value greater than 59 will be set to 59 minutes
	EnvAzureServicePrincipalCredsExpirationDuration = "ARGOCD_AZURE_SERVICE_PRINCIPAL_CREDS_EXPIRATION_DURATION"
	// EnvHelmIndexCacheDuration controls how the helm repository index file is cached for (default: 0)
	EnvHelmIndexCacheDuration = "ARGOCD_HELM_INDEX_CACHE_DURATION"
	// EnvAppConfigPath allows to override the configuration path for repo server
	EnvAppConfigPath = "ARGOCD_APP_CONF_PATH"
	// EnvAuthToken is the environment variable name for the auth token used by the CLI
	EnvAuthToken = "ARGOCD_AUTH_TOKEN"
	// EnvLogFormat log format that is defined by `--logformat` option
	EnvLogFormat = "ARGOCD_LOG_FORMAT"
	// EnvLogLevel log level that is defined by `--loglevel` option
	EnvLogLevel = "ARGOCD_LOG_LEVEL"
	// EnvLogFormatEnableFullTimestamp enables the FullTimestamp option in logs
	EnvLogFormatEnableFullTimestamp = "ARGOCD_LOG_FORMAT_ENABLE_FULL_TIMESTAMP"
	// EnvLogFormatTimestamp is the timestamp format used in logs
	EnvLogFormatTimestamp = "ARGOCD_LOG_FORMAT_TIMESTAMP"
	// EnvMaxCookieNumber max number of chunks a cookie can be broken into
	EnvMaxCookieNumber = "ARGOCD_MAX_COOKIE_NUMBER"
	// EnvPluginSockFilePath allows to override the pluginSockFilePath for repo server and cmp server
	EnvPluginSockFilePath = "ARGOCD_PLUGINSOCKFILEPATH"
	// EnvCMPChunkSize defines the chunk size in bytes used when sending files to the cmp server
	EnvCMPChunkSize = "ARGOCD_CMP_CHUNK_SIZE"
	// EnvCMPWorkDir defines the full path of the work directory used by the CMP server
	EnvCMPWorkDir = "ARGOCD_CMP_WORKDIR"
	// EnvGPGDataPath overrides the location where GPG keyring for signature verification is stored
	EnvGPGDataPath = "ARGOCD_GPG_DATA_PATH"
	// EnvServer is the server address of the Argo CD API server.
	EnvServer = "ARGOCD_SERVER"
	// EnvServerName is the name of the Argo CD server component, as specified by the value under the LabelKeyAppName label key.
	EnvServerName = "ARGOCD_SERVER_NAME"
	// EnvRepoServerName is the name of the Argo CD repo server component, as specified by the value under the LabelKeyAppName label key.
	EnvRepoServerName = "ARGOCD_REPO_SERVER_NAME"
	// EnvAppControllerName is the name of the Argo CD application controller component, as specified by the value under the LabelKeyAppName label key.
	EnvAppControllerName = "ARGOCD_APPLICATION_CONTROLLER_NAME"
	// EnvRedisName is the name of the Argo CD redis component, as specified by the value under the LabelKeyAppName label key.
	EnvRedisName = "ARGOCD_REDIS_NAME"
	// EnvRedisHaProxyName is the name of the Argo CD Redis HA proxy component, as specified by the value under the LabelKeyAppName label key.
	EnvRedisHaProxyName = "ARGOCD_REDIS_HAPROXY_NAME"
	// EnvGRPCKeepAliveMin defines the GRPCKeepAliveEnforcementMinimum, used in the grpc.KeepaliveEnforcementPolicy. Expects a "Duration" format (e.g. 10s).
	EnvGRPCKeepAliveMin = "ARGOCD_GRPC_KEEP_ALIVE_MIN"
	// EnvServerSideDiff defines the env var used to enable ServerSide Diff feature.
	// If defined, value must be "true" or "false".
	EnvServerSideDiff = "ARGOCD_APPLICATION_CONTROLLER_SERVER_SIDE_DIFF"
	// EnvGRPCMaxSizeMB is the environment variable to look for a max GRPC message size
	EnvGRPCMaxSizeMB = "ARGOCD_GRPC_MAX_SIZE_MB"
	// EnvChangePasswordSSOTokenMaxAge is the environment variable to configure the max age of SSO tokens for password changes
	EnvChangePasswordSSOTokenMaxAge = "ARGOCD_SSO_TOKEN_MAX_AGE"
)

// Config Management Plugin related constants
const (
	// DefaultCMPChunkSize defines chunk size in bytes used when sending files to the cmp server
	DefaultCMPChunkSize = 1024

	// DefaultCMPWorkDirName defines the work directory name used by the cmp-server
	DefaultCMPWorkDirName = "_cmp_server"

	ConfigMapPluginDeprecationWarning = "argocd-cm plugins are deprecated, and support will be removed in v2.7. Upgrade your plugin to be installed via sidecar. https://argo-cd.readthedocs.io/en/stable/user-guide/config-management-plugins/"
)

const (
	// MinClientVersion is the minimum client version that can interface with this API server.
	// When introducing breaking changes to the API or datastructures, this number should be bumped.
	// The value here may be lower than the current value in VERSION
	MinClientVersion = "1.4.0"
	// CacheVersion is a objects version cached using util/cache/cache.go.
	// Number should be bumped in case of backward incompatible change to make sure cache is invalidated after upgrade.
	CacheVersion = "1.8.3"
)

// Constants used by util/clusterauth package
const (
	ClusterAuthRequestTimeout = 10 * time.Second
)

const (
	BearerTokenTimeout = 30 * time.Second
)

// TokenRevocationTimeout is the maximum time allowed for a server-side token revocation call during logout.
const TokenRevocationTimeout = 10 * time.Second

// TokenRevocationClientTimeout is the maximum time the CLI waits for the server to complete token revocation.
const TokenRevocationClientTimeout = 15 * time.Second

const (
	DefaultGitRetryMaxDuration time.Duration = time.Second * 5        // 5s
	DefaultGitRetryDuration    time.Duration = time.Millisecond * 250 // 0.25s
	DefaultGitRetryFactor                    = int64(2)
)

// Constants represent the pod selector labels of the Argo CD component names. These values are determined by the
// installation manifests.
const (
	DefaultServerName                = "argocd-server"
	DefaultRepoServerName            = "argocd-repo-server"
	DefaultApplicationControllerName = "argocd-application-controller"
	DefaultRedisName                 = "argocd-redis"
	DefaultRedisHaProxyName          = "argocd-redis-ha-haproxy"
)

// 以下 Get* 函数统一遵循“环境变量优先、未设置或非法时回退默认值”的约定，
// 便于不同部署形态（本地进程、容器、Chart values）覆盖默认路径与参数。 

// GetGnuPGHomePath retrieves the path to use for GnuPG home directory, which is either taken from GNUPGHOME environment or a default value
func GetGnuPGHomePath() string {
	gnuPgHome := os.Getenv(EnvGnuPGHome)
	if gnuPgHome == "" {
		return DefaultGnuPgHomePath
	}
	return gnuPgHome
}

// GetPluginSockFilePath retrieves the path of plugin sock file, which is either taken from PluginSockFilePath environment or a default value
func GetPluginSockFilePath() string {
	pluginSockFilePath := os.Getenv(EnvPluginSockFilePath)
	if pluginSockFilePath == "" {
		return DefaultPluginSockFilePath
	}
	return pluginSockFilePath
}

// GetCMPChunkSize will return the env var EnvCMPChunkSize value if defined or DefaultCMPChunkSize otherwise.
// If EnvCMPChunkSize is defined but not a valid int, DefaultCMPChunkSize will be returned
func GetCMPChunkSize() int {
	if chunkSizeStr := os.Getenv(EnvCMPChunkSize); chunkSizeStr != "" {
		chunkSize, err := strconv.Atoi(chunkSizeStr)
		if err != nil {
			logrus.Warnf("invalid env var value for %s: not a valid int: %s. Default value will be used.", EnvCMPChunkSize, err)
			return DefaultCMPChunkSize
		}
		return chunkSize
	}
	return DefaultCMPChunkSize
}

// GetCMPWorkDir will return the full path of the work directory used by the CMP server.
// This directory and all it's contents will be deleted during CMP bootstrap.
func GetCMPWorkDir() string {
	if workDir := os.Getenv(EnvCMPWorkDir); workDir != "" {
		return filepath.Join(workDir, DefaultCMPWorkDirName)
	}
	return filepath.Join(os.TempDir(), DefaultCMPWorkDirName)
}

const (
	// AnnotationApplicationSetRefresh is an annotation that is added when an ApplicationSet is requested to be refreshed by a webhook. The ApplicationSet controller will remove this annotation at the end of reconciliation.
	AnnotationApplicationSetRefresh = "argocd.argoproj.io/application-set-refresh"
)

// gRPC settings
// gRPC 保活强制策略：最低保活间隔默认 10s，可由 ARGOCD_GRPC_KEEP_ALIVE_MIN 覆盖；
// 客户端发送间隔取强制下限的 2 倍，避免网络抖动触发服务端 ENHANCE_YOUR_CALM 限流错误。
// [学习思考] 为什么把 client keepalive time 设为 enforcement minimum 的 2 倍，而不是等于它？
// 若服务端把最小值调小、客户端仍按旧值发送，会有什么后果？
// 提示：考虑时钟漂移、网络抖动与服务端 gRPC KeepaliveEnforcementPolicy 的判定逻辑。
const (
	defaultGRPCKeepAliveEnforcementMinimum = 10 * time.Second
)

func GetGRPCKeepAliveEnforcementMinimum() time.Duration {
	if GRPCKeepAliveMinStr := os.Getenv(EnvGRPCKeepAliveMin); GRPCKeepAliveMinStr != "" {
		GRPCKeepAliveMin, err := time.ParseDuration(GRPCKeepAliveMinStr)
		if err != nil {
			logrus.Warnf("invalid env var value for %s: cannot parse: %s. Default value %s will be used.", EnvGRPCKeepAliveMin, err, defaultGRPCKeepAliveEnforcementMinimum)
			return defaultGRPCKeepAliveEnforcementMinimum
		}
		return GRPCKeepAliveMin
	}
	return defaultGRPCKeepAliveEnforcementMinimum
}

func GetGRPCKeepAliveTime() time.Duration {
	// GRPCKeepAliveTime is 2x enforcement minimum to ensure network jitter does not introduce ENHANCE_YOUR_CALM errors
	return 2 * GetGRPCKeepAliveEnforcementMinimum()
}

// Security severity logging
const (
	SecurityField = "security"
	// SecurityCWEField is the logs field for the CWE associated with a log line. CWE stands for Common Weakness Enumeration. See https://cwe.mitre.org/
	SecurityCWEField                          = "CWE"
	SecurityCWEIncompleteCleanup              = 459
	SecurityCWEMissingReleaseOfFileDescriptor = 775
	SecurityEmergency                         = 5 // Indicates unmistakably malicious events that should NEVER occur accidentally and indicates an active attack (i.e. brute forcing, DoS)
	SecurityCritical                          = 4 // Indicates any malicious or exploitable event that had a side effect (i.e. secrets being left behind on the filesystem)
	SecurityHigh                              = 3 // Indicates likely malicious events but one that had no side effects or was blocked (i.e. out of bounds symlinks in repos)
	SecurityMedium                            = 2 // Could indicate malicious events, but has a high likelihood of being user/system error (i.e. access denied)
	SecurityLow                               = 1 // Unexceptional entries (i.e. successful access logs)
)

// TokenVerificationError is a generic error message for a failure to verify a JWT
const TokenVerificationError = "failed to verify the token"

var ErrTokenVerification = errors.New(TokenVerificationError)

var PermissionDeniedAPIError = status.Error(codes.PermissionDenied, "permission denied")

var WatchAPIBufferSize = env.ParseNumFromEnv(EnvWatchAPIBufferSize, 1000, 0, math.MaxInt32)

// Redis password consts
const (
	// RedisInitialCredentials is the name for the argocd kubernetes secret which will have the redis password
	RedisInitialCredentials = "argocd-redis"
	// RedisInitialCredentialsKey is the key for the argocd kubernetes secret that maps to the redis password
	RedisInitialCredentialsKey = "auth"
)

// SetOptionalRedisPasswordFromKubeConfig 从 Argo CD 所在命名空间的 `argocd-redis` Secret 中读取
// 键 `auth`，写入 redis.Options.Password；Secret 缺失或缺少该键时返回错误而非静默降级，
// 以保证启用 Redis 认证时不会以空密码连接。kubeClient 使用接口类型便于单测注入 fake client。
// [学习思考] 该函数名带 "Optional"，但在 Secret 缺失或不含 auth 键时却直接返回错误，
// 这对使用无密码 Redis 的部署意味着什么？若改成“找不到就跳过”会引入哪些安全边界问题？
// 提示：区分“未启用认证”与“启用了认证但读不到密钥”两种状态，考虑启动期 fail-closed 与运行期被静默降级。
/*
SetOptionalRedisPasswordFromKubeConfig sets the optional Redis password if it exists in the k8s namespace's secrets.

We specify kubeClient as kubernetes.Interface to allow for mocking in tests, but this should be treated as a kubernetes.Clientset param.
*/
func SetOptionalRedisPasswordFromKubeConfig(ctx context.Context, kubeClient kubernetes.Interface, namespace string, redisOptions *redis.Options) error {
	secret, err := kubeClient.CoreV1().Secrets(namespace).Get(ctx, RedisInitialCredentials, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("failed to get secret %s/%s: %w", namespace, RedisInitialCredentials, err)
	}
	if secret == nil {
		return fmt.Errorf("failed to get secret %s/%s: secret is nil", namespace, RedisInitialCredentials)
	}
	_, ok := secret.Data[RedisInitialCredentialsKey]
	if !ok {
		return fmt.Errorf("secret %s/%s does not contain key %s", namespace, RedisInitialCredentials, RedisInitialCredentialsKey)
	}
	redisOptions.Password = string(secret.Data[RedisInitialCredentialsKey])
	return nil
}

// GetChangePasswordSSOTokenMaxAge 解析改密场景下 SSO 令牌的最大有效期：
// 优先读取 ARGOCD_SSO_TOKEN_MAX_AGE，解析失败或非正值回退默认 5 分钟，超过上限则截断为 10 分钟，
// 通过“上下界夹紧 + 默认回退”避免配置错误导致改密流程全部失败或令牌长期有效。
// GetChangePasswordSSOTokenMaxAge returns the maximum age for SSO tokens when changing passwords.
// It checks the environment variable ARGOCD_SSO_TOKEN_MAX_AGE first,
// and falls back to the default value of 5 minutes if not set or invalid.
func GetChangePasswordSSOTokenMaxAge() time.Duration {
	if val := os.Getenv(EnvChangePasswordSSOTokenMaxAge); val != "" {
		duration, err := time.ParseDuration(val)
		if err != nil {
			logrus.Warnf("failed to parse SSO token max age configuration from env %s, using default(5m)", EnvChangePasswordSSOTokenMaxAge)
			return DefaultChangePasswordSSOTokenMaxAge
		}
		// Reject non-positive values to avoid unintentionally failing all password changes.
		if duration <= 0 {
			logrus.Warnf("invalid non-positive SSO token max age configured in %s, using default(5m)", EnvChangePasswordSSOTokenMaxAge)
			return DefaultChangePasswordSSOTokenMaxAge
		}
		// Cap at maximum limit to prevent extreme values
		if duration > ChangePasswordSSOTokenMaxAgeLimit {
			return ChangePasswordSSOTokenMaxAgeLimit
		}
		return duration
	}
	return DefaultChangePasswordSSOTokenMaxAge
}
