package application

// 【文件导读】
// 1. 定位：本文件属于阶段 4（API Server 本地 Application Informer 与 Watch 广播优化）、主链路 C 的客户端隔离与深拷贝保护层。
//    它本身不实现 ApplicationBroadcaster/DeepInformer 的广播逻辑，而是为 API Server 的读取入口提供深拷贝包装：
//    对 Application、AppProject、ApplicationSet 的 Get/List 结果调用 DeepCopy()，避免调用方修改对象时
//    污染底层客户端、共享缓存或测试 fake tracker，从而支撑“共享对象只读、修改前先复制”的并发安全不变量。
// 2. 核心类型速览：
//    - deepCopyAppClientset：顶层 clientset 包装器，只拦截 ArgoprojV1alpha1() 这一组资源客户端。
//    - deepCopyArgoprojV1alpha1Client：包装 Argo CD 资源组接口，为三类资源返回带深拷贝能力的子客户端。
//    - deepCopyApplicationClient / deepCopyAppProjectClient / deepCopyApplicationSetClient：
//      分别重写 Get/List，在返回前执行 DeepCopy()；Create/Update/Patch/Delete 等写操作原样透传。
// 3. 上下游关系：server/application.NewServer 使用 &deepCopyAppClientset{appclientset} 包裹注入的 clientset；
//    业务代码通过 s.appclientset.ArgoprojV1alpha1().Applications(ns).Get/List 读取 Argo CD 对象。
//    它与 util/argo.NewDeepCopyApplicationLister（Informer Lister 的深拷贝包装）共同维护共享对象不可被调用方修改的约定；
//    单元测试通过 GetUnderlyingClientSet() 取回原始 clientset 以注入或检查 fake tracker。
// 4. 阅读建议：先看 deepCopyAppClientset 理解包装边界，再看 deepCopyArgoprojV1alpha1Client 的资源分发，
//    最后对照 deepCopyApplicationClient.Get/List 理解深拷贝发生的位置及其并发安全意义。
import (
	"context"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"

	"github.com/argoproj/argo-cd/v3/pkg/apis/application/v1alpha1"
	appclientset "github.com/argoproj/argo-cd/v3/pkg/client/clientset/versioned"
	argoprojv1alpha1 "github.com/argoproj/argo-cd/v3/pkg/client/clientset/versioned/typed/application/v1alpha1"
)

// deepCopyAppClientset 包装 appclientset.Interface：除 ArgoprojV1alpha1() 外的方法全部通过嵌入接口透传，
// 而被拦截的资源组会为 Get/List 返回深拷贝。其安全不变量是“读取结果与底层存储不共享可变内存”，
// 让调用方可以安全修改对象而不影响其它并发读取者或底层客户端缓存。
// [学习思考] 为什么读路径要依赖包装器统一 DeepCopy，而不是只靠调用方遵守“只读”约定？
// 提示：结合共享 Informer 缓存、fake clientset 直接返回 tracker 指针，以及一次误修改可能污染全局状态来思考。
type deepCopyAppClientset struct {
	appclientset.Interface
}

// ArgoprojV1alpha1 返回包装后的 Argo CD 资源组客户端，
// 使 Applications、AppProjects、ApplicationSets 的读取结果经过深拷贝隔离。
func (d *deepCopyAppClientset) ArgoprojV1alpha1() argoprojv1alpha1.ArgoprojV1alpha1Interface {
	return &deepCopyArgoprojV1alpha1Client{
		ArgoprojV1alpha1Interface: d.Interface.ArgoprojV1alpha1(),
	}
}

// GetUnderlyingClientSet 返回被包裹的原始 clientset，是单元测试注入或检查 fake tracker 的专用逃生口。
// 生产代码不应绕过包装器直接使用它，否则会破坏读路径的深拷贝隔离约定。
// GetUnderlyingClientSet returns the underlying clientset.Interface.
// Unit tests should only call this
func (d *deepCopyAppClientset) GetUnderlyingClientSet() appclientset.Interface {
	return d.Interface
}

// deepCopyArgoprojV1alpha1Client 在 ArgoprojV1alpha1Interface 之上重写资源工厂方法，
// 将 AppProjects、ApplicationSets、Applications 包装成会深拷贝 Get/List 结果的子客户端；
// RESTClient 等其余方法沿用嵌入接口的实现。
// [学习思考] 采用“嵌入接口 + 逐个重写方法”的包装方式时，扩展点与遗漏风险分别在哪里？
// 提示：如果底层生成接口以后新增资源或 *InAnyNamespace 读取方法而这里没有同步重写，会发生什么？
type deepCopyArgoprojV1alpha1Client struct {
	argoprojv1alpha1.ArgoprojV1alpha1Interface
}

// RESTClient 直接透传底层 RESTClient；该接口返回的是原始 HTTP 客户端，不具备对象深拷贝能力。
func (d *deepCopyArgoprojV1alpha1Client) RESTClient() rest.Interface {
	return d.ArgoprojV1alpha1Interface.RESTClient()
}

// AppProjects 返回包装后的 AppProject 子客户端，使其 Get/List 结果与底层对象隔离。
func (d *deepCopyArgoprojV1alpha1Client) AppProjects(namespace string) argoprojv1alpha1.AppProjectInterface {
	return &deepCopyAppProjectClient{
		AppProjectInterface: d.ArgoprojV1alpha1Interface.AppProjects(namespace),
	}
}

// ApplicationSets 返回包装后的 ApplicationSet 子客户端，使其 Get/List 结果与底层对象隔离。
func (d *deepCopyArgoprojV1alpha1Client) ApplicationSets(namespace string) argoprojv1alpha1.ApplicationSetInterface {
	return &deepCopyApplicationSetClient{
		ApplicationSetInterface: d.ArgoprojV1alpha1Interface.ApplicationSets(namespace),
	}
}

// Applications 返回包装后的 Application 子客户端；这是 API Server 中最常用的读取入口，
// 后续 Get/List 返回深拷贝，而 Create/Update/Patch/Delete 等写方法仍透传到底层客户端。
func (d *deepCopyArgoprojV1alpha1Client) Applications(namespace string) argoprojv1alpha1.ApplicationInterface {
	return &deepCopyApplicationClient{
		ApplicationInterface: d.ArgoprojV1alpha1Interface.Applications(namespace),
	}
}

// deepCopyApplicationClient 包装 ApplicationInterface，只重写 Get 与 List：
// 两者在底层调用成功后对返回值执行 DeepCopy，阻断调用方与底层存储/缓存之间的可变对象别名；
// 更新、删除等写操作通过嵌入接口直接透传，不改变 Kubernetes 客户端的原有写语义。
type deepCopyApplicationClient struct {
	argoprojv1alpha1.ApplicationInterface
}

// Get 读取单个 Application 并返回深拷贝；底层错误原样返回，成功时调用方获得可独立修改的副本。
// [学习思考] DeepCopy 解决了内存共享问题，但它能防止两个请求先后“Get → 修改 → Update”造成覆盖吗？
// 提示：从资源版本 resourceVersion、乐观并发控制与冲突重试的角度分析两者职责边界。
func (d *deepCopyApplicationClient) Get(ctx context.Context, name string, options metav1.GetOptions) (*v1alpha1.Application, error) {
	app, err := d.ApplicationInterface.Get(ctx, name, options)
	if err != nil {
		return nil, err
	}
	return app.DeepCopy(), nil
}

// List 列出 Application 并对整个 ApplicationList 做深拷贝，避免 Items 中的对象及其内部引用与底层共享；底层错误原样返回。
// [学习思考] 为什么这里必须对 ApplicationList 整体 DeepCopy，而不能只复制结构体或只用切片拷贝复制 Items？
// 提示：检查 Application 的 Spec、Status 中可能包含的切片、map 与指针字段，思考浅拷贝下的数据竞争。
func (d *deepCopyApplicationClient) List(ctx context.Context, opts metav1.ListOptions) (*v1alpha1.ApplicationList, error) {
	appList, err := d.ApplicationInterface.List(ctx, opts)
	if err != nil {
		return nil, err
	}
	return appList.DeepCopy(), nil
}

// deepCopyAppProjectClient 包装 AppProjectInterface，仅重写 Get/List 使其返回深拷贝，
// 其余 AppProject 写操作与扩展方法由嵌入接口透传。
type deepCopyAppProjectClient struct {
	argoprojv1alpha1.AppProjectInterface
}

// Get 返回单个 AppProject 的深拷贝，底层错误原样返回。
func (d *deepCopyAppProjectClient) Get(ctx context.Context, name string, options metav1.GetOptions) (*v1alpha1.AppProject, error) {
	appProject, err := d.AppProjectInterface.Get(ctx, name, options)
	if err != nil {
		return nil, err
	}
	return appProject.DeepCopy(), nil
}

// List 返回 AppProjectList 的深拷贝，避免列表项及内部引用与底层对象共享。
func (d *deepCopyAppProjectClient) List(ctx context.Context, opts metav1.ListOptions) (*v1alpha1.AppProjectList, error) {
	appProjectList, err := d.AppProjectInterface.List(ctx, opts)
	if err != nil {
		return nil, err
	}
	return appProjectList.DeepCopy(), nil
}

// deepCopyApplicationSetClient 包装 ApplicationSetInterface，仅重写 Get/List 使其返回深拷贝，
// 其余 ApplicationSet 写操作与扩展方法由嵌入接口透传。
type deepCopyApplicationSetClient struct {
	argoprojv1alpha1.ApplicationSetInterface
}

// Get 返回单个 ApplicationSet 的深拷贝，底层错误原样返回。
func (d *deepCopyApplicationSetClient) Get(ctx context.Context, name string, options metav1.GetOptions) (*v1alpha1.ApplicationSet, error) {
	appSet, err := d.ApplicationSetInterface.Get(ctx, name, options)
	if err != nil {
		return nil, err
	}
	return appSet.DeepCopy(), nil
}

// List 返回 ApplicationSetList 的深拷贝，避免列表项及内部引用与底层对象共享。
func (d *deepCopyApplicationSetClient) List(ctx context.Context, opts metav1.ListOptions) (*v1alpha1.ApplicationSetList, error) {
	appSetList, err := d.ApplicationSetInterface.List(ctx, opts)
	if err != nil {
		return nil, err
	}
	return appSetList.DeepCopy(), nil
}
