package commit

// 【文件导读】
// 1）定位：本文件属于 Argo CD 3.8.0 的 CommitServer（阶段 5）核心实现，服务于主链路
//    D / Hydrator 写回链路。commit-server 是独立部署、仅持有目标仓库写权限的受隔离服务，
//    负责把 Hydrator 渲染好的目标分支清单写入 Git 仓库、提交（可选 GPG 签名）并推送，
//    同时用 git notes 记录「dry SHA -> hydrated SHA」的映射，供控制面判定某次变更是否已完成水合。
// 2）速览：
//    - Service：提交服务主体，聚合 metrics、仓库客户端工厂、签名配置与按 (repo, branch) 粒度的并发锁。
//    - CommitHydratedManifests：对外 gRPC 入口，做指标/日志包装后委托给 handleCommitRequest。
//    - handleCommitRequest：真正的写回主流程（加锁 -> 克隆临时工作目录 -> 检出 sync/target 分支 ->
//      写清单 -> 空变更短路 -> 提交 -> 本地验签 -> 推送 -> 写 git note）。
//    - AdvanceHydratorNote：不重新渲染清单，仅在 dry SHA 与当前 hydrated SHA 匹配时补写 git note。
//    - initGitClient：创建隔离临时目录、初始化并拉取仓库、设置提交作者。
//    - CommitNote / IsHydrated / AddNote / WriteForPaths：git notes 元数据结构及清单写入辅助（后两者在同包其他文件）。
// 3）上下游：上游为 repo-server/controller 经 commitserver/apiclient 发起的提交与推进 note 请求；
//    下游通过 util/git.Client、util/gpgsign 与 RepoClientFactory 操作远端 Git 仓库并回写 hydrated SHA。
// 4）建议阅读顺序：先看 Service 与 CommitHydratedManifests 建立整体印象，再精读 handleCommitRequest，
//    最后按需查看 AdvanceHydratorNote 与 initGitClient。

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/argoproj/pkg/v2/sync"
	log "github.com/sirupsen/logrus"

	"github.com/argoproj/argo-cd/v3/commitserver/apiclient"
	"github.com/argoproj/argo-cd/v3/commitserver/metrics"
	"github.com/argoproj/argo-cd/v3/pkg/apis/application/v1alpha1"
	"github.com/argoproj/argo-cd/v3/util/git"
	"github.com/argoproj/argo-cd/v3/util/gpgsign"
	"github.com/argoproj/argo-cd/v3/util/io"
	"github.com/argoproj/argo-cd/v3/util/io/files"
)

const (
	NoteNamespace = "hydrator.metadata" // NoteNamespace is the custom git notes namespace used by the hydrator to store and retrieve commit-related metadata.
	ManifestYaml  = "manifest.yaml"     // ManifestYaml constant for the manifest yaml
)

// 【中文导读】Service 是 commit-server 的核心服务对象，职责边界被刻意收窄为「只写 Git」：
// ① repoClientFactory：按仓库凭据构造 git.Client，凭据来源由 gitCredsStore 注入，体现写权限最小化隔离。
// ② signingConfig：非空时所有 hydrated 提交必须强制 GPG 签名且本地验签通过后才允许推送，无降级路径。
// ③ branchLock：以 repoURL + "\x00" + targetBranch 为 key 的进程内互斥锁，串行化同一分支的读-改-写（克隆、写入、提交、推送、写 note），避免并发请求基于同一基线互相覆盖。
// 注意该锁仅在单副本内生效，跨副本一致性仍依赖 Git 服务端拒绝非快进（non-fast-forward）推送。
// [学习思考] branchLock 只覆盖单副本，多副本 commit-server 并发写同一分支时会出现哪些可观测现象（non-fast-forward、重复签名开销、note 丢失）？若要跨副本串行化，应把锁放在 Git 层、服务端分布式锁还是接受「失败后由上游重试」？提示：对比乐观并发（Git 引用 CAS）与悲观锁的成本与故障语义。
// Service is the service that handles commit requests.
type Service struct {
	metricsServer     *metrics.Server
	repoClientFactory RepoClientFactory
	// signingConfig is non-nil when the commit server has been configured to
	// sign hydrated commits. When set, every commit produced by this service
	// is GPG-signed with the configured key, locally verified, and only then
	// pushed — there is no unsigned fallback.
	signingConfig *gpgsign.Config
	// branchLock serializes the read-modify-write of a given target branch so
	// concurrent requests for the same branch don't race each other. Keyed by
	// repo URL + target branch.
	branchLock sync.KeyLock
}

// NewService returns a new instance of the commit service. When signingConfig
// is non-nil, hydrated commits are GPG-signed with the configured key.
func NewService(gitCredsStore git.CredsStore, metricsServer *metrics.Server, signingConfig *gpgsign.Config) *Service {
	return &Service{
		metricsServer:     metricsServer,
		repoClientFactory: NewRepoClientFactory(gitCredsStore, metricsServer),
		signingConfig:     signingConfig,
		branchLock:        sync.NewKeyLock(),
	}
}

// 【中文导读】CommitNote 是写入自定义 git notes 命名空间（NoteNamespace）的元数据载体，
// 用 JSON 记录触发本次水合的 Dry SHA（原始分支提交），使 hydrated 提交自描述、可追溯。
// 把映射放在 git notes 而非重写提交信息，可避免污染业务提交哈希与历史，也不影响用户自建仓库的提交内容。
// [学习思考] 为什么选择 git notes 承载 dry->hydrated 映射，而不是复用提交信息、独立数据库或标签？当分支被 force-push 或历史被重写后，notes 与提交的关联会怎样？提示：从 Git 对象不可变性、跨副本可读性与自包含性角度权衡。
// CommitNote represents the structure of the git note associated with a hydrated commit.
// This struct is used to serialize/deserialize commit metadata (such as the dry run SHA)
// stored in the custom note namespace by the hydrator.
type CommitNote struct {
	DrySHA string `json:"drySha"` // SHA of original commit that triggered the hydrator
}

// 【中文导读】CommitHydratedManifests 是 commit-server 的 gRPC 主入口：仅做指标埋点（pending 计数、
// 成功/失败计数、耗时观测）与统一日志包装，真正的仓库操作全部委托给 handleCommitRequest。
// 返回值中的 HydratedSha 是目标分支水合后的提交 SHA；失败时返回空响应与已附带上文的错误。
// CommitHydratedManifests handles a commit request. It clones the repository, checks out the sync branch, checks out
// the target branch, clears the repository contents, writes the manifests to the repository, commits the changes, and
// pushes the changes. It returns the hydrated revision SHA and an error if one occurred.
func (s *Service) CommitHydratedManifests(ctx context.Context, r *apiclient.CommitHydratedManifestsRequest) (*apiclient.CommitHydratedManifestsResponse, error) {
	// This method is intentionally short. It's a wrapper around handleCommitRequest that adds metrics and logging.
	// Keep logic here minimal and put most of the logic in handleCommitRequest.
	startTime := time.Now()

	// We validate for a nil repo in handleCommitRequest, but we need to check for a nil repo here to get the repo URL
	// for metrics.
	var repoURL string
	if r.Repo != nil {
		repoURL = r.Repo.Repo
	}

	var err error
	s.metricsServer.IncPendingCommitRequest(repoURL)
	defer func() {
		s.metricsServer.DecPendingCommitRequest(repoURL)
		commitResponseType := metrics.CommitResponseTypeSuccess
		if err != nil {
			commitResponseType = metrics.CommitResponseTypeFailure
		}
		s.metricsServer.IncCommitRequest(repoURL, commitResponseType)
		s.metricsServer.ObserveCommitRequestDuration(repoURL, commitResponseType, time.Since(startTime))
	}()

	logCtx := log.WithFields(log.Fields{"branch": r.TargetBranch, "drySHA": r.DrySha})

	out, sha, err := s.handleCommitRequest(ctx, logCtx, r)
	if err != nil {
		logCtx.WithError(err).WithField("output", out).Error("failed to handle commit request")

		// No need to wrap this error, sufficient context is build in handleCommitRequest.
		return &apiclient.CommitHydratedManifestsResponse{}, err
	}

	logCtx.Info("Successfully handled commit request")
	return &apiclient.CommitHydratedManifestsResponse{
		HydratedSha: sha,
	}, nil
}

// 【中文导读】AdvanceHydratorNote 是不重新渲染清单、仅在期望 SHA 仍匹配时补写 git note 的辅助入口。
// 流程：校验参数 -> 获取与 handleCommitRequest 相同的分支锁 -> 初始化临时仓库并检出 sync/target 分支
// -> 读取目标分支当前 SHA 并与 ExpectedHydratedSha 比对（CAS 语义，拒绝写入过期映射）
// -> 若该 dry SHA 已记录则幂等返回 -> 否则 AddNote 并返回 NoteAdvanced=true。
// [学习思考] AdvanceHydratorNote 在检出分支后校验 ExpectedHydratedSha，但在写 note 前仍可能被其他副本推进分支引用；这种「先检查后写」的竞态为何无法仅靠进程内锁根除？若要严格幂等，是否应把 note 写入与对分支引用的原子条件绑定？提示：从 Git 引用更新是否具备 CAS、乐观重试与最终一致的角度思考。
// AdvanceHydratorNote advances the hydrator git note without performing
// a full hydration.
func (s *Service) AdvanceHydratorNote(
	ctx context.Context,
	r *apiclient.AdvanceHydratorNoteRequest,
) (*apiclient.AdvanceHydratorNoteResponse, error) {
	if err := validateRepoAndBranches(r.Repo, r.TargetBranch, r.SyncBranch); err != nil {
		return nil, err
	}
	if r.DrySha == "" {
		return nil, errors.New("dry sha is required")
	}
	if r.ExpectedHydratedSha == "" {
		return nil, errors.New("expected hydrated sha is required")
	}

	// Same key as handleCommitRequest, so a note advance never races a hydration of the same branch.
	branchKey := r.Repo.Repo + "\x00" + r.TargetBranch
	s.branchLock.Lock(branchKey)
	defer s.branchLock.Unlock(branchKey)

	logCtx := log.WithFields(log.Fields{"branch": r.TargetBranch, "drySHA": r.DrySha})
	logCtx.Debug("Initiating git client for hydrator note update")
	gitClient, _, cleanup, err := s.initGitClient(ctx, logCtx, r.Repo, "", "")
	if err != nil {
		return nil, fmt.Errorf("failed to init git client: %w", err)
	}
	defer cleanup()

	logCtx.Debugf("Checking out sync branch %s", r.SyncBranch)
	out, err := gitClient.CheckoutOrOrphan(ctx, r.SyncBranch, false)
	if err != nil {
		return nil, fmt.Errorf("failed to checkout sync branch: %w", err)
	}
	_ = out

	logCtx.Debugf("Checking out target branch %s", r.TargetBranch)
	out, err = gitClient.CheckoutOrNew(ctx, r.TargetBranch, r.SyncBranch, false)
	if err != nil {
		return nil, fmt.Errorf("failed to checkout target branch: %w", err)
	}
	_ = out

	hydratedSha, err := gitClient.CommitSHA(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get commit SHA: %w", err)
	}
	// Checked after checkout: another writer may have moved the branch since the caller verified it.
	if hydratedSha != r.ExpectedHydratedSha {
		return nil, fmt.Errorf("hydrated branch %s moved from %s to %s; not advancing the note", r.TargetBranch, r.ExpectedHydratedSha, hydratedSha)
	}

	isHydrated, err := IsHydrated(ctx, gitClient, r.DrySha, hydratedSha)
	if err != nil {
		return nil, fmt.Errorf("failed to get notes from git: %w", err)
	}
	if isHydrated {
		logCtx.Debugf("this dry sha %s is already hydrated", r.DrySha)
		return &apiclient.AdvanceHydratorNoteResponse{HydratedSha: hydratedSha}, nil
	}

	logCtx.Debug("Adding commit note")
	err = AddNote(ctx, gitClient, r.DrySha, hydratedSha)
	if err != nil {
		return nil, fmt.Errorf("failed to add commit note: %w", err)
	}

	return &apiclient.AdvanceHydratorNoteResponse{HydratedSha: hydratedSha, NoteAdvanced: true}, nil
}

// 【中文导读】handleCommitRequest 是写回主链路的核心实现，按阶段推进且带多处安全不变量：
// 1）参数校验后按 (repo, targetBranch) 加进程内锁，避免同分支读-改-写竞态；
// 2）initGitClient 每次请求在 /tmp/_commit-service 下创建独立临时目录并拉取仓库，实现按请求的工作目录隔离，cleanup 由 defer 保证释放；
// 3）依次检出 sync 分支（不存在则 orphan）和目标分支（不存在则基于 sync 新建）；
// 4）通过 IsHydrated 判断该 dry SHA 是否已记录，再调用 WriteForPaths 写入清单并返回 shouldCommit；若清单无变更则跳过提交，仅在需要时补写 note（空提交短路，保证幂等）；
// 5）有变更则提交（可选 GPG 签名）并取新 SHA；若启用签名，先本地校验签名状态与密钥匹配，任一不符合即失败，绝不推送未签名或错钥匙提交；
// 6）Push 成功后再写入 dry->hydrated 的 git note，并向调用方返回 hydrated SHA。
// [学习思考] 推送成功之后才执行 AddNote；若推送成功而 AddNote 失败，调用方收到错误但目标分支其实已更新。上游重试时会走 IsHydrated/WriteForPaths 的哪条分支，是否会产生空提交或重复签名？这种「写分支」与「写元数据」的非原子性应通过何种顺序或补偿机制缓解？提示：结合幂等键与 Git 自身状态判断。
// handleCommitRequest handles the commit request. It clones the repository, checks out the sync branch, checks out the
// target branch, clears the repository contents, writes the manifests to the repository, commits the changes, and pushes
// the changes. It returns the output of the git commands and an error if one occurred.
func (s *Service) handleCommitRequest(ctx context.Context, logCtx *log.Entry, r *apiclient.CommitHydratedManifestsRequest) (string, string, error) {
	if err := validateRepoAndBranches(r.Repo, r.TargetBranch, r.SyncBranch); err != nil {
		return "", "", err
	}

	// Serialize same-branch requests so they don't clone the same base and then
	// race on the push (the loser hits a non-fast-forward rejection after a
	// wasted sign cycle). Per-replica only; cross-replica safety still relies on
	// git rejecting non-fast-forward pushes. The NUL separator can't appear in
	// either field, so distinct (repo, branch) pairs never share a key.
	branchKey := r.Repo.Repo + "\x00" + r.TargetBranch
	s.branchLock.Lock(branchKey)
	defer s.branchLock.Unlock(branchKey)

	logCtx = logCtx.WithField("repo", r.Repo.Repo)
	logCtx.Debug("Initiating git client")
	gitClient, dirPath, cleanup, err := s.initGitClient(ctx, logCtx, r.Repo, r.AuthorName, r.AuthorEmail)
	if err != nil {
		return "", "", fmt.Errorf("failed to init git client: %w", err)
	}
	defer cleanup()

	root, err := os.OpenRoot(dirPath)
	if err != nil {
		return "", "", fmt.Errorf("failed to open root dir: %w", err)
	}
	defer io.Close(root)

	logCtx.Debugf("Checking out sync branch %s", r.SyncBranch)
	var out string
	out, err = gitClient.CheckoutOrOrphan(ctx, r.SyncBranch, false)
	if err != nil {
		return out, "", fmt.Errorf("failed to checkout sync branch: %w", err)
	}

	logCtx.Debugf("Checking out target branch %s", r.TargetBranch)
	out, err = gitClient.CheckoutOrNew(ctx, r.TargetBranch, r.SyncBranch, false)
	if err != nil {
		return out, "", fmt.Errorf("failed to checkout target branch: %w", err)
	}

	hydratedSha, err := gitClient.CommitSHA(ctx)
	if err != nil {
		return "", "", fmt.Errorf("failed to get commit SHA: %w", err)
	}

	/* git note changes
	1. Get the git note to check whether this dry SHA is already recorded on the current hydrated commit
	2. Get the last manifest from git for every path, compare it with the hydrated manifest
	2a. If no manifest changed, don't commit; add the note only if it isn't already recorded
	2b. Else, commit the manifests and push the updated note
	*/
	isHydrated, err := IsHydrated(ctx, gitClient, r.DrySha, hydratedSha)
	if err != nil {
		return "", "", fmt.Errorf("failed to get notes from git %w", err)
	}
	if isHydrated {
		logCtx.Debugf("this dry sha %s is already hydrated", r.DrySha)
	}

	logCtx.Debug("Writing manifests")
	// The README and hydrator.metadata describe where the manifests came from, which is the dry source repository.
	// A controller from before the field existed doesn't send it; it then is the repository being written to.
	drySourceRepoURL := r.DrySourceRepoURL
	if drySourceRepoURL == "" {
		drySourceRepoURL = r.Repo.Repo
	}
	shouldCommit, err := WriteForPaths(ctx, root, drySourceRepoURL, r.DrySha, r.TargetBranch, r.DryCommitMetadata, r.Paths, gitClient, r.ReadmeMessage)
	if err != nil {
		return "", "", fmt.Errorf("failed to write manifests: %w", err)
	}
	if !shouldCommit {
		// Manifests did not change, so no new commit is needed; only add the note if it isn't already there.
		if !isHydrated {
			logCtx.Debug("Adding commit note")
			err = AddNote(ctx, gitClient, r.DrySha, hydratedSha)
			if err != nil {
				return "", "", fmt.Errorf("failed to add commit note: %w", err)
			}
		}
		return "", hydratedSha, nil
	}
	logCtx.Debug("Committing changes")
	signingKeyID := ""
	if s.signingConfig != nil {
		signingKeyID = s.signingConfig.KeyID
	}
	out, err = gitClient.Commit(r.CommitMessage, signingKeyID)
	if err != nil {
		if s.signingConfig != nil {
			s.metricsServer.IncSigningFailure(r.Repo.Repo, metrics.SigningFailureReasonCommit)
		}
		return out, "", fmt.Errorf("failed to commit: %w", err)
	}

	logCtx.Debug("Getting commit SHA")
	sha, err := gitClient.CommitSHA(ctx)
	if err != nil {
		return "", "", fmt.Errorf("failed to get commit SHA: %w", err)
	}

	if s.signingConfig != nil {
		// Verify locally that the freshly-created commit is signed by the
		// expected key before pushing. If anything looks off, we fail here —
		// we must never push an unsigned (or wrongly-signed) hydrated commit.
		// The check names the exact SHA we just created rather than HEAD, so
		// it is self-evident which commit is being validated. (The worktree is
		// ours alone, so HEAD would resolve to the same commit either way.)
		status, keyID, sigErr := gitClient.CommitSignatureStatus(ctx, sha)
		if sigErr != nil {
			s.metricsServer.IncSigningFailure(r.Repo.Repo, metrics.SigningFailureReasonVerify)
			return out, "", fmt.Errorf("failed to verify signature of hydrated commit: %w", sigErr)
		}
		if status != git.SignatureStatusGood && status != git.SignatureStatusGoodUnknownTrust {
			s.metricsServer.IncSigningFailure(r.Repo.Repo, metrics.SigningFailureReasonBadStatus)
			return out, "", fmt.Errorf("hydrated commit signature status %q is not acceptable (want %q or %q)", status, git.SignatureStatusGood, git.SignatureStatusGoodUnknownTrust)
		}
		if !s.signingConfig.MatchesSigningKey(keyID) {
			s.metricsServer.IncSigningFailure(r.Repo.Repo, metrics.SigningFailureReasonWrongKey)
			return out, "", fmt.Errorf("hydrated commit signed by key %q, expected one of %v", keyID, s.signingConfig.SigningKeyIDs)
		}
		logCtx.WithField("signingKey", keyID).Debug("Hydrated commit signature verified")
	}

	logCtx.Debug("Pushing changes")
	if out, err = gitClient.Push(r.TargetBranch); err != nil {
		return out, "", fmt.Errorf("failed to push: %w", err)
	}

	// add the commit note
	logCtx.Debug("Adding commit note")
	err = AddNote(ctx, gitClient, r.DrySha, sha)
	if err != nil {
		return "", "", fmt.Errorf("failed to add commit note: %w", err)
	}
	return "", sha, nil
}

func validateRepoAndBranches(repo *v1alpha1.Repository, targetBranch, syncBranch string) error {
	if repo == nil {
		return errors.New("repo is required")
	}
	if repo.Repo == "" {
		return errors.New("repo URL is required")
	}
	if targetBranch == "" {
		return errors.New("target branch is required")
	}
	if syncBranch == "" {
		return errors.New("sync branch is required")
	}
	return nil
}

// 【中文导读】initGitClient 为单次请求构建隔离的 Git 工作环境：
// - 在 /tmp/_commit-service 下创建独立临时目录，任何失败路径都调用 cleanupOrLog 清理；
// - 通过 repoClientFactory 注入仓库凭据并构造 git.Client，再 Init + Fetch；
// - 作者信息优先取请求自带值，缺省回退为 "Argo CD <argo-cd@example.com>" 并 SetAuthor。
// 返回值包含 git.Client、本地临时目录路径 dirPath 及 cleanup 回调；handleCommitRequest 会用 dirPath
// 作为 os.OpenRoot 的根，限制清单写入只能落在该隔离目录内。
// [学习思考] 每次提交请求都新建临时目录并完整 Fetch，而非复用常驻克隆或 git worktree，这样换来了哪些隔离与安全属性，又付出哪些 I/O 成本？若同一分支请求频繁，如何在不破坏「工作树独占」不变量的前提下优化？提示：结合凭据泄漏面、并发安全与浅克隆/缓存权衡。
// initGitClient initializes a git client for the given repository and returns the client, the path to the directory where
// the repository is cloned, a cleanup function that should be called when the directory is no longer needed, and an error
// if one occurred.
func (s *Service) initGitClient(ctx context.Context, logCtx *log.Entry, repo *v1alpha1.Repository, authorName, authorEmail string) (git.Client, string, func(), error) {
	dirPath, err := files.CreateTempDir("/tmp/_commit-service")
	if err != nil {
		return nil, "", nil, fmt.Errorf("failed to create temp dir: %w", err)
	}
	// Call cleanupOrLog in this function if an error occurs to ensure the temp dir is cleaned up.
	cleanupOrLog := func() {
		err := os.RemoveAll(dirPath)
		if err != nil {
			logCtx.WithError(err).Error("failed to cleanup temp dir")
		}
	}

	gitClient, err := s.repoClientFactory.NewClient(repo, dirPath)
	if err != nil {
		cleanupOrLog()
		return nil, "", nil, fmt.Errorf("failed to create git client: %w", err)
	}

	logCtx.Debugf("Initializing repo %s", repo.Repo)
	err = gitClient.Init()
	if err != nil {
		cleanupOrLog()
		return nil, "", nil, fmt.Errorf("failed to init git client: %w", err)
	}

	logCtx.Debugf("Fetching repo %s", repo.Repo)
	err = gitClient.Fetch(ctx, "", 0, false)
	if err != nil {
		cleanupOrLog()
		return nil, "", nil, fmt.Errorf("failed to clone repo: %w", err)
	}

	// FIXME: make it work for GHE
	// logCtx.Debugf("Getting user info for repo credentials")
	// gitCreds := r.Repo.GetGitCreds(s.gitCredsStore)
	// startTime := time.Now()
	// authorName, authorEmail, err := gitCreds.GetUserInfo(ctx)
	// s.metricsServer.ObserveUserInfoRequestDuration(r.Repo.Repo, getCredentialType(r.Repo), time.Since(startTime))
	// if err != nil {
	//	 cleanupOrLog()
	//	 return nil, "", nil, fmt.Errorf("failed to get github app info: %w", err)
	// }
	// Use author name and email from request, defaulting to "Argo CD" if not provided
	if authorName == "" {
		authorName = "Argo CD"
	}
	if authorEmail == "" {
		authorEmail = "argo-cd@example.com"
	}

	logCtx.Debugf("Author config: request name='%s', request email='%s', final name='%s', final email='%s'",
		authorName, authorEmail, authorName, authorEmail)

	logCtx.Debugf("Setting author %s <%s>", authorName, authorEmail)
	_, err = gitClient.SetAuthor(ctx, authorName, authorEmail)
	if err != nil {
		cleanupOrLog()
		return nil, "", nil, fmt.Errorf("failed to set author: %w", err)
	}

	return gitClient, dirPath, cleanupOrLog, nil
}
