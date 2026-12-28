package lua

// 【文件导读】
// 1. 定位：本文件属于 Argo CD 3.8.0 阶段 3A（Lua 自定义健康检查与 Resource Action 沙箱引擎），
//    是主链路 A/B/C 的公共底座：为 CRD 自定义健康评估（ResourceHealthOverrides.GetResourceHealth）、
//    资源动作发现/定义加载（GetResourceActionDiscovery / GetResourceAction）以及动作脚本执行
//    （ExecuteResourceAction / ExecuteResourceActionDiscovery）提供统一的安全 Lua 执行环境。
// 2. 核心速览：
//    - ResourceHealthOverrides / VM：入口调用方传入的资源覆盖配置与执行器（ResourceOverrides、UseOpenLibs）。
//    - runLua / runLuaWithResourceActionParameters：沙箱构造（仅开放 package/base/table 与安全版 os）、
//      注入全局 obj 与 actionParams、1 秒超时上下文、抹除堆栈信息后执行脚本。
//    - loadCompiledFunction / compiledScriptCache：按脚本源码内容寻址的进程级编译缓存（有界 LRU）。
//    - ExecuteHealthLua / GetHealthScript：健康脚本查找与结果 JSON 反序列化、状态码合法性校验。
//    - GetResourceActionDiscovery / ExecuteResourceActionDiscovery / GetResourceAction / ExecuteResourceAction：
//      动作发现脚本合并去重排序、动作定义查找、动作执行与旧/新两式返回值归一化（cleanReturnedObj）。
// 3. 上下游：上游为 controller（对比集群资源健康状态）与 server（触发资源动作）；
//    下游依赖 resource_customizations 内嵌的 health.lua / action.lua / discovery.lua、gitops-engine health 包、
//    gopher-lua VM 与 argocd-cm 中的 resource.customizations 覆盖项。
// 4. 建议阅读顺序：先看 VM 与 runLuaWithResourceActionParameters 理解沙箱边界，再看 GetHealthScript/ExecuteHealthLua，
//    最后看 Resource Action 系列函数与 compiledScriptCache 的编译缓存细节。

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/health"
	glob "github.com/bmatcuk/doublestar/v4"
	"github.com/golang/groupcache/lru"
	lua "github.com/yuin/gopher-lua"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	luajson "layeh.com/gopher-json"

	applicationpkg "github.com/argoproj/argo-cd/v3/pkg/apiclient/application"
	appv1 "github.com/argoproj/argo-cd/v3/pkg/apis/application/v1alpha1"
	"github.com/argoproj/argo-cd/v3/resource_customizations"
	argoglob "github.com/argoproj/argo-cd/v3/util/glob"
)

const (
	incorrectReturnType       = "expect %s output from Lua script, not %s"
	invalidHealthStatus       = "Lua returned an invalid health status"
	healthScriptFile          = "health.lua"
	actionScriptFile          = "action.lua"
	actionDiscoveryScriptFile = "discovery.lua"
)

// errScriptDoesNotExist is an error type for when a built-in script does not exist.
var errScriptDoesNotExist = errors.New("built-in script does not exist")

// compiledScriptCacheSize bounds the number of compiled Lua scripts retained in memory.
// The working set (embedded built-in scripts plus a small number of argocd-cm customizations)
// is well under this, so eviction is only a safety valve against pathological churn.
const compiledScriptCacheSize = 1024

var (
	// scriptCacheEnabled controls whether compiled Lua scripts are cached and reused across
	// executions. It is always enabled in production; it exists only as a seam so tests and
	// benchmarks can measure the compile-on-every-call path.
	scriptCacheEnabled = true
	// compiledScripts is a process-wide, content-addressed cache of compiled Lua scripts.
	// The cache key is the raw script source, so any change to a script (for example, an
	// edited argocd-cm customization) is a distinct key and a cache miss - no explicit
	// invalidation is required. A bounded size caps memory under pathological churn.
	compiledScripts = newCompiledScriptCache()
)

// 【核心结构：compiledScriptCache】进程级、以脚本源码为键的有界 LRU 编译缓存；多个 goroutine
// 共享同一份不可变 *lua.FunctionProto，跨 LState 复用，因此锁内只做 O(1) 的 map/LRU 操作。
// 脚本原文变化即自然形成新键，无需显式失效；编译失败不会进入缓存。
// [学习思考] 缓存键直接使用脚本原文（可达数 KB）并依赖内容寻址实现“自动失效”，
// 与按 GVK/版本号做键相比，在内存占用、命中率与 argocd-cm 热更新一致性上各有什么权衡？
// 提示：思考 LRU 淘汰时，已被取出并正在并发执行中的 FunctionProto 引用为何仍然安全。
// compiledScriptCache is a bounded, content-addressed cache of compiled Lua scripts.
// A gopher-lua FunctionProto is immutable and safe to reuse across LStates, so a single
// compiled proto can back any number of concurrent executions. The working set (embedded
// built-in scripts plus a small number of argocd-cm customizations) is finite and stable, so
// LRU eviction is only a safety valve against unbounded growth, not a hot-path concern.
//
// It is backed by github.com/golang/groupcache/lru. That cache's Get promotes the accessed
// entry (a mutation), so a sync.Mutex (not RWMutex) guards all access.
type compiledScriptCache struct {
	mu    sync.Mutex
	cache *lru.Cache
}

func newCompiledScriptCache() *compiledScriptCache {
	return &compiledScriptCache{
		cache: lru.New(compiledScriptCacheSize),
	}
}

func (c *compiledScriptCache) get(key string) (*lua.FunctionProto, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if v, ok := c.cache.Get(key); ok {
		return v.(*lua.FunctionProto), true
	}
	return nil, false
}

func (c *compiledScriptCache) add(key string, proto *lua.FunctionProto) {
	c.mu.Lock()
	defer c.mu.Unlock()
	// Keep the first compiled proto for a given source. Concurrent misses may both compile,
	// but the protos are equivalent, so retaining the earliest avoids needless churn.
	if _, ok := c.cache.Get(key); ok {
		return
	}
	c.cache.Add(key, proto)
}

// 【入口类型：ResourceHealthOverrides】以 ConfigMapKey（或 glob 模式）为键的资源覆盖表。
// GetResourceHealth 是主链路 A 的健康评估入口：按 obj 的 GVK 解析脚本，无脚本时返回 (nil, nil)
// 交给默认健康评估器；有脚本则构造临时 VM 执行并返回解析后的 HealthStatus。
type ResourceHealthOverrides map[string]appv1.ResourceOverride

func (overrides ResourceHealthOverrides) GetResourceHealth(obj *unstructured.Unstructured) (*health.HealthStatus, error) {
	luaVM := VM{
		ResourceOverrides: overrides,
	}
	script, useOpenLibs, err := luaVM.GetHealthScript(obj)
	if err != nil {
		return nil, err
	}
	if script == "" {
		return nil, nil
	}
	// enable/disable the usage of lua standard library
	luaVM.UseOpenLibs = useOpenLibs
	result, err := luaVM.ExecuteHealthLua(obj, script)
	if err != nil {
		return nil, err
	}
	return result, nil
}

// 【核心结构：VM】Lua 执行器值类型（无内部状态，可安全按值拷贝）。ResourceOverrides 来自 argocd-cm
// 的 resource.customizations（键为 GVK 的 ConfigMapKey，支持 glob 通配）；UseOpenLibs 为 false 时
// 跳过全部标准库（仅 runLua 中显式开放的 package/base/table 与安全版 os 可用），内置脚本执行时强制置为 true。
// VM Defines a struct that implements the luaVM
type VM struct {
	ResourceOverrides map[string]appv1.ResourceOverride
	// UseOpenLibs flag to enable open libraries. Libraries are disabled by default while running, but enabled during testing to allow the use of print statements
	UseOpenLibs bool
}

func (vm VM) runLua(obj *unstructured.Unstructured, script string) (*lua.LState, error) {
	return vm.runLuaWithResourceActionParameters(obj, script, nil)
}

// 【核心函数：runLuaWithResourceActionParameters】所有 Lua 执行的统一入口，构成沙箱安全边界：
// 1) 新建 LState 时 SkipOpenLibs=!vm.UseOpenLibs，随后仅显式打开 package/base/table 与安全版 os（OpenSafeOs/SafeOsLoader，
//    屏蔽 io/os.execute 等危险能力）；2) 设置 1 秒超时 context，超时或取消时中断脚本执行；
// 3) 将入参表注入全局 actionParams、将资源对象 decodeValue 后注入全局 obj；
// 4) 通过 loadCompiledFunction 复用已编译字节码，PCall 以 MultRet 取返回值；
// 5) 运行期错误会清空 ApiError.StackTrace，避免向用户泄露内部栈信息。
// 注意：defer l.Close() 在返回前关闭 LState，栈顶结果仍保留供调用方 Get(-1) 读取。
// [学习思考] 这里用 1 秒 context 超时作为脚本“熔断”，在 Lua 侧如何穿透死循环/长阻塞？
// 若脚本内调用耗时的原生函数（或大量字符串拼接），context 取消是否能立即生效？
// 提示：gopher-lua 在指令间检查上下文，但不可抢占的单个原生调用无法被中断。
func (vm VM) runLuaWithResourceActionParameters(obj *unstructured.Unstructured, script string, resourceActionParameters []*applicationpkg.ResourceActionParameters) (*lua.LState, error) {
	l := lua.NewState(lua.Options{
		SkipOpenLibs: !vm.UseOpenLibs,
	})
	defer l.Close()
	// Opens table library to allow access to functions to manipulate tables
	for _, pair := range []struct {
		n string
		f lua.LGFunction
	}{
		{lua.LoadLibName, lua.OpenPackage},
		{lua.BaseLibName, lua.OpenBase},
		{lua.TabLibName, lua.OpenTable},
		// load our 'safe' version of the OS library
		{lua.OsLibName, OpenSafeOs},
	} {
		if err := l.CallByParam(lua.P{
			Fn:      l.NewFunction(pair.f),
			NRet:    0,
			Protect: true,
		}, lua.LString(pair.n)); err != nil {
			panic(err)
		}
	}
	// preload our 'safe' version of the OS library. Allows the 'local os = require("os")' to work
	l.PreloadModule(lua.OsLibName, SafeOsLoader)

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	l.SetContext(ctx)

	// Inject action parameters as a hash table global variable
	actionParams := l.CreateTable(0, len(resourceActionParameters))
	for _, resourceActionParameter := range resourceActionParameters {
		value := decodeValue(l, resourceActionParameter.GetValue())
		actionParams.RawSetH(lua.LString(resourceActionParameter.GetName()), value)
	}
	l.SetGlobal("actionParams", actionParams) // Set the actionParams table as a global variable

	objectValue := decodeValue(l, obj.Object)
	l.SetGlobal("obj", objectValue)

	fn, err := loadCompiledFunction(l, script)
	if err == nil {
		l.Push(fn)
		err = l.PCall(0, lua.MultRet, nil)
	}

	// Remove the default lua stack trace from execution errors since these
	// errors will make it back to the user
	if apiErr, ok := errors.AsType[*lua.ApiError](err); ok {
		if apiErr.Type == lua.ApiErrorRun {
			apiErr.StackTrace = ""
			err = apiErr
		}
	}

	return l, err
}

// 【关键函数：loadCompiledFunction】将脚本源码编译为可在任意 LState 上执行的 LFunction：
// 命中缓存时用 NewFunctionFromProto 直接包装共享的 FunctionProto；未命中则 LoadString 编译后回填缓存。
// 编译失败不缓存，保证每次调用都返回真实语法错误。
// loadCompiledFunction returns a callable Lua function for the given script, using the
// compiled-script cache when enabled. On a cache miss (or when the cache is disabled) the
// script is compiled via LState.LoadString, which preserves the exact syntax-error behavior
// of the previous DoString call path. Compilation failures are never cached so that a fresh
// error is surfaced on each call.
func loadCompiledFunction(l *lua.LState, script string) (*lua.LFunction, error) {
	if !scriptCacheEnabled {
		return l.LoadString(script)
	}
	if proto, ok := compiledScripts.get(script); ok {
		return l.NewFunctionFromProto(proto), nil
	}
	fn, err := l.LoadString(script)
	if err != nil {
		return nil, err
	}
	compiledScripts.add(script, fn.Proto)
	return fn, nil
}

// 【关键函数：ExecuteHealthLua】执行健康脚本并将栈顶返回值（table）经 gopher-json 编码、JSON 反序列化为
// health.HealthStatus。空 table 会被编码成 JSON 数组从而触发 UnmarshalTypeError，此时返回空 HealthStatus；
// 状态码非法（非 Unknown/Progressing/Suspended/Healthy/Degraded/Missing）时归一化为带固定提示的 Unknown。
// ExecuteHealthLua runs the lua script to generate the health status of a resource
func (vm VM) ExecuteHealthLua(obj *unstructured.Unstructured, script string) (*health.HealthStatus, error) {
	l, err := vm.runLua(obj, script)
	if err != nil {
		return nil, err
	}
	returnValue := l.Get(-1)
	if returnValue.Type() == lua.LTTable {
		jsonBytes, err := luajson.Encode(returnValue)
		if err != nil {
			return nil, err
		}
		healthStatus := &health.HealthStatus{}
		err = json.Unmarshal(jsonBytes, healthStatus)
		if err != nil {
			// Validate if the error is caused by an empty object
			typeError := &json.UnmarshalTypeError{Value: "array", Type: reflect.TypeFor[*health.HealthStatus]()}
			if errors.As(err, &typeError) {
				return &health.HealthStatus{}, nil
			}
			return nil, err
		}
		if !isValidHealthStatusCode(healthStatus.Status) {
			return &health.HealthStatus{
				Status:  health.HealthStatusUnknown,
				Message: invalidHealthStatus,
			}, nil
		}

		return healthStatus, nil
	} else if returnValue.Type() == lua.LTNil {
		return nil, nil
	}
	return nil, fmt.Errorf(incorrectReturnType, "table", returnValue.Type().String())
}

// 【关键函数：GetHealthScript】按固定优先级解析健康脚本：
// 1) ResourceOverrides 中 GVK 精确键的 HealthLua；2) ResourceOverrides 中的 glob 通配项；
// 3) 内嵌 resource_customizations 的 <key>/health.lua；4) 内嵌通配目录（含 "_" 通配段）的 health.lua。
// 内置脚本返回时 useOpenLibs 强制为 true（允许使用标准库），argocd-cm 覆盖项沿用其 UseOpenLibs 配置；
// 均未命中时返回空脚本，由调用方按“无自定义健康检查”处理。
// GetHealthScript attempts to read lua script from config and then filesystem for that resource. If none exists, return
// an empty string.
func (vm VM) GetHealthScript(obj *unstructured.Unstructured) (script string, useOpenLibs bool, err error) {
	// first, search the gvk as is in the ResourceOverrides
	key := GetConfigMapKey(obj.GroupVersionKind())

	if script, ok := vm.ResourceOverrides[key]; ok && script.HealthLua != "" {
		return script.HealthLua, script.UseOpenLibs, nil
	}

	// if not found as is, perhaps it matches a wildcard entry in the configmap
	getWildcardHealthOverride, useOpenLibs := getWildcardHealthOverrideLua(vm.ResourceOverrides, obj.GroupVersionKind())

	if getWildcardHealthOverride != "" {
		return getWildcardHealthOverride, useOpenLibs, nil
	}

	// if not found in the ResourceOverrides at all, search it as is in the built-in scripts
	// (as built-in scripts are files in folders, named after the GVK, currently there is no wildcard support for them)
	builtInScript, err := vm.getPredefinedLuaScripts(key, healthScriptFile)
	if err != nil {
		if errors.Is(err, errScriptDoesNotExist) {
			// Try to find a wildcard built-in health script
			builtInScript, err = getWildcardBuiltInHealthOverrideLua(key)
			if err != nil {
				return "", false, fmt.Errorf("error while fetching built-in health script: %w", err)
			}
			if builtInScript != "" {
				return builtInScript, true, nil
			}

			// It's okay if no built-in health script exists. Just return an empty string and let the caller handle it.
			return "", false, nil
		}
		return "", false, err
	}
	// standard libraries will be enabled for all built-in scripts
	return builtInScript, true, err
}

// 【关键函数：ExecuteResourceAction】执行动作脚本并把返回值归一化为 []ImpactedResource：
// 返回值 table 经 JSON 编码后，按首尾是否为 "[" "]" 区分“新式数组输出”（逐个反序列化为 ImpactedResource）
// 与“旧式单对象输出”（默认 patch 操作，包装为单元素切片）。对 patch 类型结果调用 cleanReturnedObj，
// 修复 Lua 无法区分空 table 是数组还是对象、被错误编码为 [] 从而误改原有空对象字段的问题。
// [学习思考] 用 JSON 文本首尾字符判断数组/对象、再借 cleanReturnedObj 递归回填原对象结构，
// 这种“文本嗅探 + 结构对照”的方式在哪些边界输入下会失效或误判？
// 提示：考虑返回空 table、JSON 首尾空白、以及脚本新增与原有字段同名但类型不同的情形。
func (vm VM) ExecuteResourceAction(obj *unstructured.Unstructured, script string, resourceActionParameters []*applicationpkg.ResourceActionParameters) ([]ImpactedResource, error) {
	l, err := vm.runLuaWithResourceActionParameters(obj, script, resourceActionParameters)
	if err != nil {
		return nil, err
	}
	returnValue := l.Get(-1)
	if returnValue.Type() == lua.LTTable {
		jsonBytes, err := luajson.Encode(returnValue)
		if err != nil {
			return nil, err
		}

		var impactedResources []ImpactedResource

		jsonString := bytes.NewBuffer(jsonBytes).String()
		// nolint:staticcheck // Lua is fine to be capitalized.
		if len(jsonString) < 2 {
			return nil, errors.New("Lua output was not a valid json object or array")
		}
		// The output from Lua is either an object (old-style action output) or an array (new-style action output).
		// Check whether the string starts with an opening square bracket and ends with a closing square bracket,
		// avoiding programming by exception.
		if jsonString[0] == '[' && jsonString[len(jsonString)-1] == ']' {
			// The string represents a new-style action array output
			impactedResources, err = UnmarshalToImpactedResources(string(jsonBytes))
			if err != nil {
				return nil, err
			}
		} else {
			// The string represents an old-style action object output
			newObj, err := appv1.UnmarshalToUnstructured(string(jsonBytes))
			if err != nil {
				return nil, err
			}
			// Wrap the old-style action output with a single-member array.
			// The default definition of the old-style action is a "patch" one.
			impactedResources = append(impactedResources, ImpactedResource{newObj, PatchOperation})
		}

		for _, impactedResource := range impactedResources {
			// Cleaning the resource is only relevant to "patch"
			if impactedResource.K8SOperation == PatchOperation {
				impactedResource.UnstructuredObj.Object = cleanReturnedObj(impactedResource.UnstructuredObj.Object, obj.Object)
			}
		}
		return impactedResources, nil
	}
	return nil, fmt.Errorf(incorrectReturnType, "table", returnValue.Type().String())
}

// UnmarshalToImpactedResources 将 JSON 数组反序列化为 ImpactedResource 切片；空串或 "null" 返回 nil。
// UnmarshalToImpactedResources unmarshals an ImpactedResource array representation in JSON to ImpactedResource array
func UnmarshalToImpactedResources(resources string) ([]ImpactedResource, error) {
	if resources == "" || resources == "null" {
		return nil, nil
	}

	var impactedResources []ImpactedResource
	err := json.Unmarshal([]byte(resources), &impactedResources)
	if err != nil {
		return nil, err
	}
	return impactedResources, nil
}

// 【关键函数：cleanReturnedObj / cleanReturnedArray】递归对比新旧对象结构，当原字段是空对象 {} 但被 Lua
// 编码成空数组 [] 时回填为 {}，仅在 patch 路径调用；长度超出原数组的新增元素不做处理。
// cleanReturnedObj Lua cannot distinguish an empty table as an array or map, and the library we are using choose to
// decoded an empty table into an empty array. This function prevents the lua scripts from unintentionally changing an
// empty struct into empty arrays
func cleanReturnedObj(newObj, obj map[string]any) map[string]any {
	mapToReturn := newObj
	for key := range obj {
		if newValueInterface, ok := newObj[key]; ok {
			oldValueInterface, ok := obj[key]
			if !ok {
				continue
			}
			switch newValue := newValueInterface.(type) {
			case map[string]any:
				if oldValue, ok := oldValueInterface.(map[string]any); ok {
					convertedMap := cleanReturnedObj(newValue, oldValue)
					mapToReturn[key] = convertedMap
				}

			case []any:
				switch oldValue := oldValueInterface.(type) {
				case map[string]any:
					if len(newValue) == 0 {
						// Lua incorrectly decoded the empty object as an empty array, so set it to an empty object
						mapToReturn[key] = map[string]any{}
					}
				case []any:
					newArray := cleanReturnedArray(newValue, oldValue)
					mapToReturn[key] = newArray
				}
			}
		}
	}
	return mapToReturn
}

// cleanReturnedArray allows Argo CD to recurse into nested arrays when checking for unintentional empty struct to
// empty array conversions.
func cleanReturnedArray(newObj, obj []any) []any {
	arrayToReturn := newObj
	for i := range newObj {
		if i >= len(obj) {
			// If the new object is longer than the old one, we added an item to the array
			break
		}
		switch newValue := newObj[i].(type) {
		case map[string]any:
			if oldValue, ok := obj[i].(map[string]any); ok {
				convertedMap := cleanReturnedObj(newValue, oldValue)
				arrayToReturn[i] = convertedMap
			}
		case []any:
			if oldValue, ok := obj[i].([]any); ok {
				convertedMap := cleanReturnedArray(newValue, oldValue)
				arrayToReturn[i] = convertedMap
			}
		}
	}
	return arrayToReturn
}

// 【关键函数：ExecuteResourceActionDiscovery】依次运行每个发现脚本（argocd-cm 覆盖脚本 + 内置发现脚本），
// 合并各自返回的 action 名称/定义；同名动作以先出现者为准（覆盖优先于内置），最终按 Name 升序排序，
// 保证每次列出的动作顺序稳定。空 table 结果（编码为 "[]"）会被跳过，空定义以空对象兜底。
func (vm VM) ExecuteResourceActionDiscovery(obj *unstructured.Unstructured, scripts []string) ([]appv1.ResourceAction, error) {
	if len(scripts) == 0 {
		return nil, errors.New("no action discovery script provided")
	}
	availableActionsMap := make(map[string]appv1.ResourceAction)

	for _, script := range scripts {
		l, err := vm.runLua(obj, script)
		if err != nil {
			return nil, err
		}
		returnValue := l.Get(-1)
		if returnValue.Type() != lua.LTTable {
			return nil, fmt.Errorf(incorrectReturnType, "table", returnValue.Type().String())
		}
		jsonBytes, err := luajson.Encode(returnValue)
		if err != nil {
			return nil, fmt.Errorf("error in converting to lua table: %w", err)
		}
		if noAvailableActions(jsonBytes) {
			continue
		}
		actionsMap := make(map[string]any)
		err = json.Unmarshal(jsonBytes, &actionsMap)
		if err != nil {
			return nil, fmt.Errorf("error unmarshaling action table: %w", err)
		}
		for key, value := range actionsMap {
			resourceAction := appv1.ResourceAction{Name: key, Disabled: isActionDisabled(value)}
			if _, exist := availableActionsMap[key]; exist {
				continue
			}
			if emptyResourceActionFromLua(value) {
				availableActionsMap[key] = resourceAction
				continue
			}
			resourceActionBytes, err := json.Marshal(value)
			if err != nil {
				return nil, fmt.Errorf("error marshaling resource action: %w", err)
			}

			err = json.Unmarshal(resourceActionBytes, &resourceAction)
			if err != nil {
				return nil, fmt.Errorf("error unmarshaling resource action: %w", err)
			}
			availableActionsMap[key] = resourceAction
		}
	}

	availableActions := make([]appv1.ResourceAction, 0, len(availableActionsMap))
	for _, action := range availableActionsMap {
		availableActions = append(availableActions, action)
	}
	// Sort by name, so that the actions are listed in the same order every time.
	slices.SortFunc(availableActions, func(a, b appv1.ResourceAction) int {
		return strings.Compare(a.Name, b.Name)
	})

	return availableActions, nil
}

// Actions are enabled by default
func isActionDisabled(actionsMap any) bool {
	actions, ok := actionsMap.(map[string]any)
	if !ok {
		return false
	}
	for key, val := range actions {
		if vv, ok := val.(bool); ok {
			if key == "disabled" {
				return vv
			}
		}
	}
	return false
}

func emptyResourceActionFromLua(i any) bool {
	_, ok := i.([]any)
	return ok
}

func noAvailableActions(jsonBytes []byte) bool {
	// When the Lua script returns an empty table, it is decoded as a empty array.
	return string(jsonBytes) == "[]"
}

// 【关键函数：GetResourceActionDiscovery】收集发现脚本列表：argocd-cm 覆盖项若存在且
// MergeBuiltinActions=false 则只返回自定义发现脚本；否则追加内嵌 <key>/actions/discovery.lua。
// 内置脚本不存在不算错误，返回目前已收集的脚本。
func (vm VM) GetResourceActionDiscovery(obj *unstructured.Unstructured) ([]string, error) {
	key := GetConfigMapKey(obj.GroupVersionKind())
	var discoveryScripts []string

	// Check if there are resource overrides for the given key
	override, ok := vm.ResourceOverrides[key]
	if ok && override.Actions != "" {
		actions, err := override.GetActions()
		if err != nil {
			return nil, err
		}
		// Append the action discovery Lua script if built-in actions are to be included
		if !actions.MergeBuiltinActions {
			return []string{actions.ActionDiscoveryLua}, nil
		}
		discoveryScripts = append(discoveryScripts, actions.ActionDiscoveryLua)
	}

	// Fetch predefined Lua scripts
	discoveryKey := key + "/actions/"
	discoveryScript, err := vm.getPredefinedLuaScripts(discoveryKey, actionDiscoveryScriptFile)
	if err != nil {
		if errors.Is(err, errScriptDoesNotExist) {
			// No worries, just return what we have.
			return discoveryScripts, nil
		}
		return nil, fmt.Errorf("error while fetching predefined lua scripts: %w", err)
	}

	discoveryScripts = append(discoveryScripts, discoveryScript)

	return discoveryScripts, nil
}

// 【关键函数：GetResourceAction】查找指定动作的定义：优先在 argocd-cm 覆盖的 Actions.Definitions 中按名称匹配；
// 未命中则回退读取内嵌 <key>/actions/<actionName>/action.lua，构造仅含 Name 与 ActionLua 的定义。
// GetResourceAction attempts to read lua script from config and then filesystem for that resource
func (vm VM) GetResourceAction(obj *unstructured.Unstructured, actionName string) (appv1.ResourceActionDefinition, error) {
	key := GetConfigMapKey(obj.GroupVersionKind())
	override, ok := vm.ResourceOverrides[key]
	if ok && override.Actions != "" {
		actions, err := override.GetActions()
		if err != nil {
			return appv1.ResourceActionDefinition{}, err
		}
		for _, action := range actions.Definitions {
			if action.Name == actionName {
				return action, nil
			}
		}
	}

	actionKey := fmt.Sprintf("%s/actions/%s", key, actionName)
	actionScript, err := vm.getPredefinedLuaScripts(actionKey, actionScriptFile)
	if err != nil {
		return appv1.ResourceActionDefinition{}, err
	}

	return appv1.ResourceActionDefinition{
		Name:      actionName,
		ActionLua: actionScript,
	}, nil
}

// GetConfigMapKey 将 GVK 映射为覆盖配置与内嵌脚本目录使用的键：core group 仅用 Kind，其余为 "<group>/<Kind>"。
func GetConfigMapKey(gvk schema.GroupVersionKind) string {
	if gvk.Group == "" {
		return gvk.Kind
	}
	return fmt.Sprintf("%s/%s", gvk.Group, gvk.Kind)
}

// [学习思考] 该函数直接遍历 map 取首个匹配的 glob 覆盖，多个通配符同时命中时结果随 map 迭代顺序随机；
// 若要保证确定性，改成按 key 排序会引入什么代价？内置通配脚本已排序，为什么配置覆盖没有同步这样做？
// 提示：对比 getGlobHealthScriptPaths 中的 slices.Sort 与这里的遍历实现。
// getWildcardHealthOverrideLua returns the first encountered resource override which matches the wildcard and has a
// non-empty health script. Having multiple wildcards with non-empty health checks that can match the GVK is
// non-deterministic.
func getWildcardHealthOverrideLua(overrides map[string]appv1.ResourceOverride, gvk schema.GroupVersionKind) (string, bool) {
	gvkKeyToMatch := GetConfigMapKey(gvk)

	for key, override := range overrides {
		if override.HealthLua != "" && argoglob.Match(key, gvkKeyToMatch) {
			return override.HealthLua, override.UseOpenLibs
		}
	}
	return "", false
}

// getPredefinedLuaScripts 从内嵌的 resource_customizations 文件系统读取 <objKey>/<scriptFile>，
// 文件不存在时统一映射为 errScriptDoesNotExist，供上层区分“无内置脚本”与真实读取错误。
func (vm VM) getPredefinedLuaScripts(objKey string, scriptFile string) (string, error) {
	data, err := resource_customizations.Embedded.ReadFile(filepath.Join(objKey, scriptFile))
	if err != nil {
		if os.IsNotExist(err) {
			return "", errScriptDoesNotExist
		}
		return "", err
	}
	return string(data), nil
}

// [学习思考] getGlobHealthScriptPaths 内 err 是局部变量且仅在 Once.Do 首次执行时赋值：
// 如果首次 WalkDir 失败，后续调用会发生什么？这种“错误不缓存但状态已固化”的模式如何修复？
// 提示：观察首次失败后 globHealthScriptPathsOnce 已完成、globHealthScriptPaths 仍为空且 err 为 nil 的路径。
// globHealthScriptPathsOnce is a sync.Once instance to ensure that the globHealthScriptPaths are only initialized once.
// The globs come from an embedded filesystem, so it won't change at runtime.
var globHealthScriptPathsOnce sync.Once

// globHealthScriptPaths is a cache for the glob patterns of directories containing health.lua files. Don't use this
// directly, use getGlobHealthScriptPaths() instead.
var globHealthScriptPaths []string

// 【缓存初始化：getGlobHealthScriptPaths】借助 sync.Once 一次性扫描内嵌 FS 中含 health.lua 的通配目录
// （目录名含 "_" 表示通配段），生成排序后的目录列表，保证同一 GK 命中确定的内置通配脚本。
// getGlobHealthScriptPaths returns the paths of the directories containing health.lua files where the path contains a
// glob pattern. It uses a sync.Once to ensure that the paths are only initialized once.
func getGlobHealthScriptPaths() ([]string, error) {
	var err error
	globHealthScriptPathsOnce.Do(func() {
		// Walk through the embedded filesystem and get the directory names of all directories containing a health.lua.
		var patterns []string
		err = fs.WalkDir(resource_customizations.Embedded, ".", func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return fmt.Errorf("error walking path %q: %w", path, err)
			}

			// Skip non-directories at the top level
			if d.IsDir() && filepath.Dir(path) == "." {
				return nil
			}

			// Check if the directory contains a health.lua file
			if filepath.Base(path) != healthScriptFile {
				return nil
			}

			groupKindPath := filepath.Dir(path)
			// Check if the path contains a wildcard. If it doesn't, skip it.
			if !strings.Contains(groupKindPath, "_") {
				return nil
			}

			pattern := strings.ReplaceAll(groupKindPath, "_", "*")
			// Check that the pattern is valid.
			if !glob.ValidatePattern(pattern) {
				return fmt.Errorf("invalid glob pattern %q: %w", pattern, err)
			}

			patterns = append(patterns, groupKindPath)
			return nil
		})
		if err != nil {
			return
		}

		// Sort the patterns to ensure deterministic choice of wildcard directory for a given GK.
		slices.Sort(patterns)

		globHealthScriptPaths = patterns
	})
	if err != nil {
		return nil, fmt.Errorf("error getting health script glob directories: %w", err)
	}
	return globHealthScriptPaths, nil
}

// getWildcardBuiltInHealthOverrideLua 在已排序的内置通配目录中按顺序匹配 objKey，返回首个命中的
// health.lua 内容；未命中返回空字符串与 nil 错误。
func getWildcardBuiltInHealthOverrideLua(objKey string) (string, error) {
	// Check if the GVK matches any of the wildcard directories
	globs, err := getGlobHealthScriptPaths()
	if err != nil {
		return "", fmt.Errorf("error getting health script globs: %w", err)
	}
	for _, g := range globs {
		pattern := strings.ReplaceAll(g, "_", "*")
		if !glob.PathMatchUnvalidated(pattern, objKey) {
			continue
		}

		var script []byte
		script, err = resource_customizations.Embedded.ReadFile(filepath.Join(g, healthScriptFile))
		if err != nil {
			return "", fmt.Errorf("error reading %q file in embedded filesystem: %w", filepath.Join(objKey, healthScriptFile), err)
		}
		return string(script), nil
	}
	return "", nil
}

// isValidHealthStatusCode 校验 Lua 返回的健康状态码是否属于 Argo CD 预定义的合法枚举集合。
func isValidHealthStatusCode(statusCode health.HealthStatusCode) bool {
	switch statusCode {
	case health.HealthStatusUnknown, health.HealthStatusProgressing, health.HealthStatusSuspended, health.HealthStatusHealthy, health.HealthStatusDegraded, health.HealthStatusMissing:
		return true
	}
	return false
}

// decodeValue 将 Go/JSON 反序列化得到的 any 递归转换为 Lua 值：map 转 table 字段、[]any 转数组 table，
// 补齐 gopher-json 原生实现缺失的 int/int32/int64 分支（controller 中数值可能以 int64 出现）。
// Took logic from the link below and added the int, int32, and int64 types since the value would have type int64
// while actually running in the controller and it was not reproducible through testing.
// https://github.com/layeh/gopher-json/blob/97fed8db84274c421dbfffbb28ec859901556b97/json.go#L154
func decodeValue(l *lua.LState, value any) lua.LValue {
	switch converted := value.(type) {
	case bool:
		return lua.LBool(converted)
	case float64:
		return lua.LNumber(converted)
	case string:
		return lua.LString(converted)
	case json.Number:
		return lua.LString(converted)
	case int:
		return lua.LNumber(converted)
	case int32:
		return lua.LNumber(converted)
	case int64:
		return lua.LNumber(converted)
	case []any:
		arr := l.CreateTable(len(converted), 0)
		for _, item := range converted {
			arr.Append(decodeValue(l, item))
		}
		return arr
	case map[string]any:
		tbl := l.CreateTable(0, len(converted))
		for key, item := range converted {
			tbl.RawSetH(lua.LString(key), decodeValue(l, item))
		}
		return tbl
	case nil:
		return lua.LNil
	}

	return lua.LNil
}
