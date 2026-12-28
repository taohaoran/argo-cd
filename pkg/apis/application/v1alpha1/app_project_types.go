package v1alpha1

// 【文件导读】
// 1. 定位：本文件属于阶段 2（核心 CRD 数据模型：AppProject 多租户边界），定义 Argo CD v1alpha1 的 AppProject CR 顶层类型，
//    以及多租户安全校验、源仓库/目标集群/资源白黑名单匹配、项目角色 Casbin 策略生成与 JWT Token 同步逻辑；服务于主链路 C
//    （API/RBAC 校验）和主链路 A/B（Controller 权限与同步窗口校验）。AppProjectSpec、SyncWindow、ProjectRole 等内嵌结构
//    定义在同包的 types.go 中，本文件主要承载 AppProject 自身的方法与校验不变量。
// 2. 核心速览：AppProject / AppProjectList / AppProjectStatus；配置校验入口 ValidateProject；权限判定 IsGroupKindNamePermitted、
//    IsLiveResourcePermitted、IsResourcePermitted、IsSourcePermitted、IsDestinationPermitted、IsAppNamespacePermitted；
//    角色与策略 GetRoleByName、AddGroupToRole、RemoveGroupFromRole、NormalizePolicies、ProjectPoliciesString；
//    JWT Token 管理 GetJWTTokenFromSpec、GetJWTToken、RemoveJWTToken、ValidateJWTTokenID、NormalizeJWTTokens。
// 3. 上下游调用关系：server 的 project 服务在创建/更新 AppProject 时调用 ValidateProject，并调用 ProjectPoliciesString 将项目
//    角色展开为 Casbin 策略；controller、gitops-engine 与 server 在同步/查询前调用 IsSourcePermitted、IsDestinationPermitted、
//    IsGroupKindNamePermitted 等按项目边界裁剪权限；IsDestinationPermitted 通过 projectClusters 回调向外部查询项目作用域集群。
// 4. 建议阅读顺序：先读 AppProject（理解多租户边界）→ ValidateProject（合法性与唯一性不变量）→ IsSourcePermitted /
//    IsDestinationPermitted（glob 与否定模式语义）→ ProjectPoliciesString（项目级 RBAC 展开）→ NormalizeJWTTokens（新旧 Token
//    存储兼容）。

import (
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"

	globutil "github.com/gobwas/glob"
	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/argoproj/argo-cd/v3/util/git"
	"github.com/argoproj/argo-cd/v3/util/glob"
)

const (
	// serviceAccountDisallowedCharSet contains the characters that are not allowed to be present
	// in a DefaultServiceAccount configured for a DestinationServiceAccount
	serviceAccountDisallowedCharSet = "!*[]{}\\/"
)

// AppProjectList is list of AppProject resources
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
type AppProjectList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata" protobuf:"bytes,1,opt,name=metadata"`
	Items           []AppProject `json:"items" protobuf:"bytes,2,rep,name=items"`
}

// 中文导读：AppProject 是 Argo CD 多租户隔离的核心 CRD，把“允许从哪些源仓库部署（SourceRepos）、可部署到哪些集群与命名空间
// （Destinations）、可创建哪些资源（资源白/黑名单）、谁以什么权限操作（Roles/Policies）”四类边界收敛在 Spec 中；Status 仅
// 存放按角色索引的 JWT Token。下方 +genclient/+kubebuilder/+k8s 指令供代码生成器产出客户端、CRD 与 DeepCopy，改动类型时需
// 通过生成器同步生成代码而非手改产物。
// [学习思考] AppProject 的权限边界依赖每次请求/同步时重新匹配 glob 白名单与否定模式，而不是在应用或资源上固化授权结果。
// 当通配符、否定项（!）与“默认拒绝”叠加时，如果规则顺序或匹配逻辑改变，可能造成静默越权；应如何在测试中锁定这类安全不变量？
// 提示：重点观察 IsSourcePermitted、isDestinationMatched 与 IsGroupKindNamePermitted 的短路返回条件。
//
// AppProject provides a logical grouping of applications, providing controls for:
// * where the apps may deploy to (cluster whitelist)
// * what may be deployed (repository whitelist, resource whitelist/blacklist)
// * who can access these applications (roles, OIDC group claims bindings)
// * and what they can do (RBAC policies)
// * automation access to these roles (JWT tokens)
// +genclient
// +genclient:noStatus
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
// +kubebuilder:resource:path=appprojects,shortName=appproj;appprojs
type AppProject struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata" protobuf:"bytes,1,opt,name=metadata"`
	Spec              AppProjectSpec   `json:"spec" protobuf:"bytes,2,opt,name=spec"`
	Status            AppProjectStatus `json:"status,omitempty" protobuf:"bytes,3,opt,name=status"`
}

// AppProjectStatus contains status information for AppProject CRs
type AppProjectStatus struct {
	// JWTTokensByRole contains a list of JWT tokens issued for a given role
	JWTTokensByRole map[string]JWTTokens `json:"jwtTokensByRole,omitempty" protobuf:"bytes,1,opt,name=jwtTokensByRole"`
}

// GetRoleByName returns the role in a project by the name with its index
func (proj *AppProject) GetRoleByName(name string) (*ProjectRole, int, error) {
	for i, role := range proj.Spec.Roles {
		if name == role.Name {
			return &role, i, nil
		}
	}
	return nil, -1, fmt.Errorf("role '%s' does not exist in project '%s'", name, proj.Name)
}

// GetJWTTokenFromSpec looks up the index of a JWTToken in a project by id (new token), if not then by the issue at time (old token)
func (proj *AppProject) GetJWTTokenFromSpec(roleName string, issuedAt int64, id string) (*JWTToken, int, error) {
	// This is for backward compatibility. In the oder version, JWTTokens are stored under spec.role
	role, _, err := proj.GetRoleByName(roleName)
	if err != nil {
		return nil, -1, err
	}

	if id != "" {
		for i, token := range role.JWTTokens {
			if id == token.ID {
				return &token, i, nil
			}
		}
	}

	if issuedAt != -1 {
		for i, token := range role.JWTTokens {
			if issuedAt == token.IssuedAt {
				return &token, i, nil
			}
		}
	}

	return nil, -1, fmt.Errorf("JWT token for role '%s' issued at '%d' does not exist in project '%s'", role.Name, issuedAt, proj.Name)
}

// GetJWTToken looks up the index of a JWTToken in a project by id (new token), if not then by the issue at time (old token)
func (proj *AppProject) GetJWTToken(roleName string, issuedAt int64, id string) (*JWTToken, int, error) {
	// This is for newer version, JWTTokens are stored under status
	if id != "" {
		for i, token := range proj.Status.JWTTokensByRole[roleName].Items {
			if id == token.ID {
				return &token, i, nil
			}
		}
	}

	if issuedAt != -1 {
		for i, token := range proj.Status.JWTTokensByRole[roleName].Items {
			if issuedAt == token.IssuedAt {
				return &token, i, nil
			}
		}
	}

	return nil, -1, fmt.Errorf("JWT token for role '%s' issued at '%d' does not exist in project '%s'", roleName, issuedAt, proj.Name)
}

// RemoveJWTToken removes the specified JWT from an AppProject
func (proj AppProject) RemoveJWTToken(roleIndex int, issuedAt int64, id string) error {
	roleName := proj.Spec.Roles[roleIndex].Name
	// For backward compatibility
	_, jwtTokenIndex, err1 := proj.GetJWTTokenFromSpec(roleName, issuedAt, id)
	if err1 == nil {
		proj.Spec.Roles[roleIndex].JWTTokens[jwtTokenIndex] = proj.Spec.Roles[roleIndex].JWTTokens[len(proj.Spec.Roles[roleIndex].JWTTokens)-1]
		proj.Spec.Roles[roleIndex].JWTTokens = proj.Spec.Roles[roleIndex].JWTTokens[:len(proj.Spec.Roles[roleIndex].JWTTokens)-1]
	}

	// New location for storing JWTToken
	_, jwtTokenIndex, err2 := proj.GetJWTToken(roleName, issuedAt, id)
	if err2 == nil {
		proj.Status.JWTTokensByRole[roleName].Items[jwtTokenIndex] = proj.Status.JWTTokensByRole[roleName].Items[len(proj.Status.JWTTokensByRole[roleName].Items)-1]
		proj.Status.JWTTokensByRole[roleName] = JWTTokens{Items: proj.Status.JWTTokensByRole[roleName].Items[:len(proj.Status.JWTTokensByRole[roleName].Items)-1]}
	}

	if err1 == nil || err2 == nil {
		// If we find this token from either places, we can say there are no error
		return nil
	}
	// If we could not locate this taken from either places, we can return any of the errors
	return err2
}

// ValidateJWTTokenID checks whether a given JWT token ID is already associated with the specified role.
//
// If the provided id is empty, the method returns nil (no validation error).
// If a token with the same id already exists in the role, an error of type
// codes.InvalidArgument is returned to indicate the token ID has been used.
// Otherwise, it returns nil.
func (proj *AppProject) ValidateJWTTokenID(roleName string, id string) error {
	role, _, err := proj.GetRoleByName(roleName)
	if err != nil {
		return err
	}
	if id == "" {
		return nil
	}
	for _, token := range role.JWTTokens {
		if id == token.ID {
			return status.Errorf(codes.InvalidArgument, "Token id '%s' has been used. ", id)
		}
	}
	return nil
}

// 中文导读：ValidateProject 是 server 写入 AppProject 前的统一校验闸门，覆盖 Destinations、SourceNamespaces、SourceRepos、
// Roles（角色名/策略/组名重复与格式）、SyncWindows（身份哈希唯一、自身合法性、至少命中应用/集群/命名空间之一）以及
// DestinationServiceAccounts（禁用 '!'、glob 可编译、默认 SA 合法性、组合唯一）。任一失败即返回 gRPC status 错误，校验本身
// 不修改接收者，可安全重试。
// [学习思考] SyncWindow 以 HashIdentity 作为去重键，且校验规则会在版本升级中收紧；若历史 AppProject 已存在不合规或重复窗口，
// 读写路径如何避免“升级即拒绝服务”，同时保证重试/多副本并发更新下的幂等性与一致性？
// 提示：结合 HashIdentity 的字段来源、ValidateProject 的只读校验方式，以及 API server 的更新冲突重试机制思考。
//
// ValidateProject performs a set of consistency and validation checks on the AppProject specification.
//
// The validation rules include:
//   - Destinations:
//   - Rejects invalid wildcard formats like "!*"
//   - Ensures uniqueness of (server/namespace) or (name/namespace) combinations
//   - SourceNamespaces:
//   - Must be unique
//   - SourceRepos:
//   - Rejects invalid wildcard formats like "!*"
//   - Must be unique
//   - Roles:
//   - Role names must be unique and valid
//   - Policies within a role must be unique and valid for the project/role
//   - Groups within a role must be unique and have valid names
//   - SyncWindows:
//   - Each window must have a unique identity hash
//   - Each window must validate successfully
//   - A window must target at least one of applications, clusters, or namespaces
//   - DestinationServiceAccounts:
//   - Server and namespace fields must not contain invalid characters or "!"
//   - Default service account must not be empty or contain disallowed characters
//   - Server/namespace values must compile as valid glob patterns
//   - Each (server/namespace) combination must be unique
func (proj *AppProject) ValidateProject() error {
	destKeys := make(map[string]bool)
	for _, dest := range proj.Spec.Destinations {
		if dest.Name == "!*" {
			return status.Errorf(codes.InvalidArgument, "name has an invalid format, '!*'")
		}

		if dest.Server == "!*" {
			return status.Errorf(codes.InvalidArgument, "server has an invalid format, '!*'")
		}

		if dest.Namespace == "!*" {
			return status.Errorf(codes.InvalidArgument, "namespace has an invalid format, '!*'")
		}

		key := fmt.Sprintf("%s/%s", dest.Server, dest.Namespace)
		if dest.Server == "" && dest.Name != "" {
			// destination cluster set using name instead of server endpoint
			key = fmt.Sprintf("%s/%s", dest.Name, dest.Namespace)
		}
		if _, ok := destKeys[key]; ok {
			return status.Errorf(codes.InvalidArgument, "destination '%s' already added", key)
		}
		destKeys[key] = true
	}

	srcNamespaces := make(map[string]bool)
	for _, ns := range proj.Spec.SourceNamespaces {
		if _, ok := srcNamespaces[ns]; ok {
			return status.Errorf(codes.InvalidArgument, "source namespace '%s' already added", ns)
		}
		srcNamespaces[ns] = true
	}

	srcRepos := make(map[string]bool)
	for _, src := range proj.Spec.SourceRepos {
		if src == "!*" {
			return status.Errorf(codes.InvalidArgument, "source repository has an invalid format, '!*'")
		}

		if _, ok := srcRepos[src]; ok {
			return status.Errorf(codes.InvalidArgument, "source repository '%s' already added", src)
		}
		srcRepos[src] = true
	}

	roleNames := make(map[string]bool)
	for _, role := range proj.Spec.Roles {
		if _, ok := roleNames[role.Name]; ok {
			return status.Errorf(codes.AlreadyExists, "role '%s' already exists", role.Name)
		}
		if err := validateRoleName(role.Name); err != nil {
			return err
		}
		existingPolicies := make(map[string]bool)
		for _, policy := range role.Policies {
			if _, ok := existingPolicies[policy]; ok {
				return status.Errorf(codes.AlreadyExists, "policy '%s' already exists for role '%s'", policy, role.Name)
			}
			if err := validatePolicy(proj.Name, role.Name, policy); err != nil {
				return err
			}
			existingPolicies[policy] = true
		}
		existingGroups := make(map[string]bool)
		for _, group := range role.Groups {
			if _, ok := existingGroups[group]; ok {
				return status.Errorf(codes.AlreadyExists, "group '%s' already exists for role '%s'", group, role.Name)
			}
			if err := validateGroupName(group); err != nil {
				return err
			}
			existingGroups[group] = true
		}
		roleNames[role.Name] = true
	}

	if proj.Spec.SyncWindows.HasWindows() {
		existingWindows := make(map[uint64]bool)
		for _, window := range proj.Spec.SyncWindows {
			if window == nil {
				continue
			}
			windowHash, hashErr := window.HashIdentity()
			if hashErr != nil {
				return status.Errorf(codes.Internal, "failed to generate hash for sync window with kind '%s', schedule '%s', and duration '%s': %v", window.Kind, window.Schedule, window.Duration, hashErr)
			}
			if _, ok := existingWindows[windowHash]; ok {
				return status.Errorf(codes.AlreadyExists, "sync window with kind '%s', schedule '%s', and duration '%s' already exists (hash=%d, duplicate detected)", window.Kind, window.Schedule, window.Duration, windowHash)
			}
			err := window.Validate()
			if err != nil {
				return err
			}
			if len(window.Applications) == 0 && len(window.Namespaces) == 0 && len(window.Clusters) == 0 {
				return status.Errorf(codes.OutOfRange, "window '%s':'%s':'%s' requires one of application, cluster or namespace", window.Kind, window.Schedule, window.Duration)
			}
			existingWindows[windowHash] = true
		}
	}

	destServiceAccts := make(map[string]bool)
	for _, destServiceAcct := range proj.Spec.DestinationServiceAccounts {
		if strings.Contains(destServiceAcct.Server, "!") {
			return status.Errorf(codes.InvalidArgument, "server has an invalid format, '%s'", destServiceAcct.Server)
		}

		if strings.Contains(destServiceAcct.Namespace, "!") {
			return status.Errorf(codes.InvalidArgument, "namespace has an invalid format, '%s'", destServiceAcct.Namespace)
		}

		if strings.Trim(destServiceAcct.DefaultServiceAccount, " ") == "" ||
			strings.ContainsAny(destServiceAcct.DefaultServiceAccount, serviceAccountDisallowedCharSet) {
			return status.Errorf(codes.InvalidArgument, "defaultServiceAccount has an invalid format, '%s'", destServiceAcct.DefaultServiceAccount)
		}

		_, err := globutil.Compile(destServiceAcct.Server)
		if err != nil {
			return status.Errorf(codes.InvalidArgument, "server has an invalid format, '%s'", destServiceAcct.Server)
		}

		_, err = globutil.Compile(destServiceAcct.Namespace)
		if err != nil {
			return status.Errorf(codes.InvalidArgument, "namespace has an invalid format, '%s'", destServiceAcct.Namespace)
		}

		key := fmt.Sprintf("%s/%s", destServiceAcct.Server, destServiceAcct.Namespace)
		if _, ok := destServiceAccts[key]; ok {
			return status.Errorf(codes.InvalidArgument, "destinationServiceAccount '%s' already added", key)
		}
		destServiceAccts[key] = true
	}

	return nil
}

// RoleGroupExists checks if a group exists in the role
func RoleGroupExists(role *ProjectRole) bool {
	return len(role.Groups) != 0
}

// AddGroupToRole adds an OIDC group to a role
func (proj *AppProject) AddGroupToRole(roleName, group string) (bool, error) {
	role, roleIndex, err := proj.GetRoleByName(roleName)
	if err != nil {
		return false, err
	}
	if slices.Contains(role.Groups, group) {
		return false, nil
	}
	role.Groups = append(role.Groups, group)
	proj.Spec.Roles[roleIndex] = *role
	return true, nil
}

// RemoveGroupFromRole removes an OIDC group from a role
func (proj *AppProject) RemoveGroupFromRole(roleName, group string) (bool, error) {
	role, roleIndex, err := proj.GetRoleByName(roleName)
	if err != nil {
		return false, err
	}
	for i, roleGroup := range role.Groups {
		if group == roleGroup {
			role.Groups = append(role.Groups[:i], role.Groups[i+1:]...)
			proj.Spec.Roles[roleIndex] = *role
			return true, nil
		}
	}
	return false, nil
}

// NormalizePolicies normalizes the policies in the project
func (proj *AppProject) NormalizePolicies() {
	for i, role := range proj.Spec.Roles {
		var normalizedPolicies []string
		for _, policy := range role.Policies {
			normalizedPolicies = append(normalizedPolicies, proj.normalizePolicy(policy))
		}
		proj.Spec.Roles[i].Policies = normalizedPolicies
	}
}

func (proj *AppProject) normalizePolicy(policy string) string {
	policyComponents := strings.Split(policy, ",")
	normalizedPolicy := ""
	for _, component := range policyComponents {
		if normalizedPolicy == "" {
			normalizedPolicy = component
		} else {
			normalizedPolicy = fmt.Sprintf("%s, %s", normalizedPolicy, strings.Trim(component, " "))
		}
	}
	return normalizedPolicy
}

// 中文导读：ProjectPoliciesString 将项目下每个角色展开为 Casbin 文本策略：为角色补一条“projects, get”基础权限，拼接
// role.Policies 原始策略，并把 OIDC 组映射为 g 规则（组 → proj:<project>:<role>），最终由 server 侧 RBAC 引擎加载。
// 因此 role/group/policy 中的逗号与换行都属于安全边界，必须依赖 ValidateProject 中的格式校验兜底。
// [学习思考] 该函数通过字符串拼接生成多行 Casbin 策略，若角色名、组名或策略内容被外部写入并包含换行/逗号，是否可能注入
// 额外策略行从而绕过项目边界？现有校验（validateRoleName、validateGroupName、validatePolicy）覆盖了哪些字符，还缺什么？
// 提示：检查拼接分隔符（逗号、换行）与各验证函数允许的字符集，并考虑 OIDC 组名来自外部身份提供方时的信任边界。
//
// ProjectPoliciesString returns a Casbin formatted string of a project's policies for each role
func (proj *AppProject) ProjectPoliciesString() string {
	var policies []string
	for _, role := range proj.Spec.Roles {
		projectPolicy := fmt.Sprintf("p, proj:%s:%s, projects, get, %s, allow", proj.Name, role.Name, proj.Name)
		policies = append(policies, projectPolicy)
		policies = append(policies, role.Policies...)
		for _, groupName := range role.Groups {
			policies = append(policies, fmt.Sprintf("g, %s, proj:%s:%s", groupName, proj.Name, role.Name))
		}
	}
	return strings.Join(policies, "\n")
}

// IsGroupKindNamePermitted validates if the given resource group/kind is permitted to be deployed in the project
func (proj AppProject) IsGroupKindNamePermitted(gk schema.GroupKind, name string, namespaced bool) bool {
	var isWhiteListed, isBlackListed bool
	res := metav1.GroupKind{Group: gk.Group, Kind: gk.Kind}

	if namespaced {
		namespaceWhitelist := proj.Spec.NamespaceResourceWhitelist
		namespaceBlacklist := proj.Spec.NamespaceResourceBlacklist

		isWhiteListed = namespaceWhitelist == nil || len(namespaceWhitelist) != 0 && isResourceInList(res, namespaceWhitelist)
		isBlackListed = len(namespaceBlacklist) != 0 && isResourceInList(res, namespaceBlacklist)
		return isWhiteListed && !isBlackListed
	}

	clusterWhitelist := proj.Spec.ClusterResourceWhitelist
	clusterBlacklist := proj.Spec.ClusterResourceBlacklist

	isWhiteListed = len(clusterWhitelist) != 0 && isNamedResourceInList(res, name, clusterWhitelist)
	isBlackListed = len(clusterBlacklist) != 0 && isNamedResourceInList(res, name, clusterBlacklist)
	return isWhiteListed && !isBlackListed
}

// IsLiveResourcePermitted returns whether a live resource found in the cluster is permitted by an AppProject
func (proj AppProject) IsLiveResourcePermitted(un *unstructured.Unstructured, destCluster *Cluster, projectClusters func(project string) ([]*Cluster, error)) (bool, error) {
	return proj.IsResourcePermitted(un.GroupVersionKind().GroupKind(), un.GetName(), un.GetNamespace(), destCluster, projectClusters)
}

func (proj AppProject) IsResourcePermitted(groupKind schema.GroupKind, name string, namespace string, destCluster *Cluster, projectClusters func(project string) ([]*Cluster, error)) (bool, error) {
	if !proj.IsGroupKindNamePermitted(groupKind, name, namespace != "") {
		return false, nil
	}
	if namespace != "" {
		return proj.IsDestinationPermitted(destCluster, namespace, projectClusters)
	}
	return true, nil
}

// HasFinalizer returns true if a resource finalizer is set on an AppProject
func (proj AppProject) HasFinalizer() bool {
	return getFinalizerIndex(proj.ObjectMeta, ResourcesFinalizerName) > -1
}

// RemoveFinalizer removes a resource finalizer from an AppProject
func (proj *AppProject) RemoveFinalizer() {
	setFinalizer(&proj.ObjectMeta, ResourcesFinalizerName, false)
}

// 中文导读：globMatch 是权限匹配的基础原语。allowNegation=true 且 pattern 以 '!' 开头时，语义取反（不匹配才为 true）；
// 单独 "*" 视为全匹配；其余交给 util/glob 按给定分隔符匹配，用于源仓库（按 '/' 分段）与目标集群/命名空间等场景。
// globMatch matches a value with a glob pattern
func globMatch(pattern string, val string, allowNegation bool, separators ...rune) bool {
	if allowNegation && isDenyPattern(pattern) {
		return !glob.Match(pattern[1:], val, separators...)
	}

	if pattern == "*" {
		return true
	}
	return glob.Match(pattern, val, separators...)
}

// 中文导读：IsSourcePermitted 判断应用源仓库 URL 是否命中项目 SourceRepos 白名单。它先用 git.NormalizeGitURL 归一化目标
// 与规则（消除 .git 后缀、协议/大小写差异），再逐条 globMatch；任一否定规则命中立即返回 false，否则必须至少命中一条
// 肯定规则才放行（默认拒绝）。RepoURL 匹配按 '/' 分段，避免跨路径通配。
// [学习思考] 该函数先对规则取反再交给 globMatch，而 globMatch 内部又会对 '!' 取反；这种双层否定在规则顺序变化或同时存在
// 肯定/否定模式时是否始终等价于集合差？另外 URL 归一化若与真实拉取地址不一致，会不会导致“校验通过但拉取另一地址”的 TOCTOU？
// 提示：跟踪 isDenyPattern 与 globMatch 两条取反路径，以及 git.NormalizeGitURL 的幂等性。
//
// IsSourcePermitted validates if the provided application's source is a one of the allowed sources for the project.
func (proj AppProject) IsSourcePermitted(src ApplicationSource) bool {
	srcNormalized := git.NormalizeGitURL(src.RepoURL)

	var normalized string
	anySourceMatched := false

	for _, repoURL := range proj.Spec.SourceRepos {
		if isDenyPattern(repoURL) {
			normalized = "!" + git.NormalizeGitURL(strings.TrimPrefix(repoURL, "!"))
		} else {
			normalized = git.NormalizeGitURL(repoURL)
		}

		matched := globMatch(normalized, srcNormalized, true, '/')
		if matched {
			anySourceMatched = true
		} else if !matched && isDenyPattern(normalized) {
			return false
		}
	}

	return anySourceMatched
}

// 中文导读：IsDestinationPermitted 校验目标集群与命名空间是否在项目 Destinations 允许范围内；destCluster 为空直接拒绝。
// 当项目开启 PermitOnlyProjectScopedClusters 时，即使规则匹配成功，仍会通过 projectClusters 回调拉取项目作用域集群并
// 要求目标集群在列表中，从而把“规则允许”收敛为“显式绑定到本项目”。回调出错会向上返回错误而非静默放行。
// IsDestinationPermitted validates if the provided application's destination is one of the allowed destinations for the project
func (proj AppProject) IsDestinationPermitted(destCluster *Cluster, destNamespace string, projectClusters func(project string) ([]*Cluster, error)) (bool, error) {
	if destCluster == nil {
		return false, nil
	}
	dst := ApplicationDestination{Server: destCluster.Server, Name: destCluster.Name, Namespace: destNamespace}
	destinationMatched := proj.isDestinationMatched(dst)
	if destinationMatched && proj.Spec.PermitOnlyProjectScopedClusters {
		clusters, err := projectClusters(proj.Name)
		if err != nil {
			return false, fmt.Errorf("could not retrieve project clusters: %w", err)
		}

		for _, cluster := range clusters {
			if cluster.Name == dst.Name || cluster.Server == dst.Server {
				return true, nil
			}
		}

		return false, nil
	}

	return destinationMatched, nil
}

func (proj AppProject) isDestinationMatched(dst ApplicationDestination) bool {
	anyDestinationMatched := false

	for _, item := range proj.Spec.Destinations {
		dstNameMatched := dst.Name != "" && globMatch(item.Name, dst.Name, true)
		dstServerMatched := dst.Server != "" && globMatch(item.Server, dst.Server, true)
		dstNamespaceMatched := globMatch(item.Namespace, dst.Namespace, true)

		// A deny pattern that positively matches the cluster's name or server
		// vetoes this entry, even when the entry's other identifier matches.
		// Otherwise the allow case below silently overrides the deny.
		if dstNamespaceMatched {
			if isDenyPattern(item.Name) && dst.Name != "" && glob.Match(item.Name[1:], dst.Name) {
				return false
			}
			if isDenyPattern(item.Server) && dst.Server != "" && glob.Match(item.Server[1:], dst.Server) {
				return false
			}
		}

		matched := (dstServerMatched || dstNameMatched) && dstNamespaceMatched
		switch {
		case matched:
			anyDestinationMatched = true
		case ((!dstNameMatched && isDenyPattern(item.Name)) || (!dstServerMatched && isDenyPattern(item.Server))) && dstNamespaceMatched:
			return false
		case !dstNamespaceMatched && isDenyPattern(item.Namespace) && (dstServerMatched || dstNameMatched):
			return false
		}
	}

	return anyDestinationMatched
}

// isDenyPattern checks if a pattern contains negation
func isDenyPattern(pattern string) bool {
	return strings.HasPrefix(pattern, "!")
}

// 中文导读：NormalizeJWTTokens 处理 AppProject JWT Token 的历史兼容与状态归一：旧版本把 Token 存在 spec.roles[].jwtTokens，
// 新版本存放在 status.jwtTokensByRole。它先为缺 ID 的 Token 用 IssuedAt 补 ID，再通过 syncJWTTokenBetweenStatusAndSpec
// 合并去重（以 ID 为键）、按 IssuedAt 倒序排序、让 Spec 与 Status 保持一致方向（返回是否发生变更，供上层决定是否回写）。
// [学习思考] 该函数同时改写 Spec 与 Status，而 Status 通常由 controller 维护、Spec 由用户/CLI 写入；双向同步遇到并发更新
// 或删除角色时，如何避免丢 Token 或把已吊销 Token 写回？返回值 needNormalize 被上层用于触发持久化，若进程在内存修改后
// 回写失败，下一次加载是否仍能幂等收敛？
// 提示：关注 syncJWTTokenBetweenStatusAndSpec 的合并策略（jwtTokensCombine 取并集）与对多余角色的删除逻辑。
//
// NormalizeJWTTokens normalizes JWT Tokens
func (proj *AppProject) NormalizeJWTTokens() bool {
	needNormalize := false
	for i, role := range proj.Spec.Roles {
		for j, token := range role.JWTTokens {
			if token.ID == "" {
				token.ID = strconv.FormatInt(token.IssuedAt, 10)
				role.JWTTokens[j] = token
				needNormalize = true
			}
		}
		proj.Spec.Roles[i] = role
	}
	for _, roleTokenEntry := range proj.Status.JWTTokensByRole {
		for j, token := range roleTokenEntry.Items {
			if token.ID == "" {
				token.ID = strconv.FormatInt(token.IssuedAt, 10)
				roleTokenEntry.Items[j] = token
				needNormalize = true
			}
		}
	}
	needSync := syncJWTTokenBetweenStatusAndSpec(proj)
	return needNormalize || needSync
}

func syncJWTTokenBetweenStatusAndSpec(proj *AppProject) bool {
	existingRole := map[string]bool{}
	needSync := false
	for roleIndex, role := range proj.Spec.Roles {
		existingRole[role.Name] = true

		tokensInSpec := role.JWTTokens
		tokensInStatus := []JWTToken{}
		if proj.Status.JWTTokensByRole == nil {
			tokensByRole := make(map[string]JWTTokens)
			proj.Status.JWTTokensByRole = tokensByRole
		} else {
			tokensInStatus = proj.Status.JWTTokensByRole[role.Name].Items
		}
		tokens := jwtTokensCombine(tokensInStatus, tokensInSpec)

		sort.Slice(proj.Spec.Roles[roleIndex].JWTTokens, func(i, j int) bool {
			return proj.Spec.Roles[roleIndex].JWTTokens[i].IssuedAt > proj.Spec.Roles[roleIndex].JWTTokens[j].IssuedAt
		})
		sort.Slice(proj.Status.JWTTokensByRole[role.Name].Items, func(i, j int) bool {
			return proj.Status.JWTTokensByRole[role.Name].Items[i].IssuedAt > proj.Status.JWTTokensByRole[role.Name].Items[j].IssuedAt
		})
		if !cmp.Equal(tokens, proj.Spec.Roles[roleIndex].JWTTokens) || !cmp.Equal(tokens, proj.Status.JWTTokensByRole[role.Name].Items) {
			needSync = true
		}

		proj.Spec.Roles[roleIndex].JWTTokens = tokens
		proj.Status.JWTTokensByRole[role.Name] = JWTTokens{Items: tokens}
	}
	if proj.Status.JWTTokensByRole != nil {
		for role := range proj.Status.JWTTokensByRole {
			if !existingRole[role] {
				delete(proj.Status.JWTTokensByRole, role)
				needSync = true
			}
		}
	}

	return needSync
}

func jwtTokensCombine(tokens1 []JWTToken, tokens2 []JWTToken) []JWTToken {
	tokensMap := make(map[string]JWTToken)
	for _, token := range append(tokens1, tokens2...) {
		tokensMap[token.ID] = token
	}

	var tokens []JWTToken
	for _, v := range tokensMap {
		tokens = append(tokens, v)
	}

	sort.Slice(tokens, func(i, j int) bool {
		return tokens[i].IssuedAt > tokens[j].IssuedAt
	})
	return tokens
}

// IsAppNamespacePermitted checks whether an application that associates with
// this AppProject is allowed by comparing the Application's namespace with
// the list of allowed namespaces in the AppProject.
//
// Applications in the installation namespace are always permitted. Also, at
// application creation time, its namespace may yet be empty to indicate that
// the application will be created in the controller's namespace.
func (proj AppProject) IsAppNamespacePermitted(app *Application, controllerNs string) bool {
	if app.Namespace == "" || app.Namespace == controllerNs {
		return true
	}

	return glob.MatchStringInList(proj.Spec.SourceNamespaces, app.Namespace, glob.REGEXP)
}
