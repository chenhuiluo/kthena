/*
Copyright The Volcano Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/volcano-sh/kthena/pkg/autoscaler/autoscaler"
	corev1 "k8s.io/api/core/v1"

	clientset "github.com/volcano-sh/kthena/client-go/clientset/versioned"
	informersv1alpha1 "github.com/volcano-sh/kthena/client-go/informers/externalversions"
	workloadLister "github.com/volcano-sh/kthena/client-go/listers/workload/v1alpha1"
	workload "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/autoscaler/util"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	listerv1 "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
)

// =============================================================================
// Autoscale 控制器 — AutoscalingPolicy 的周期 reconcile 循环
// =============================================================================
//
// 【触发】固定 syncPeriodSeconds(默认 15s)轮询, 非事件驱动; informer 只用于本地
//   缓存 List/Get, 避免每个周期直接打 API Server。
//
// 【缓存】三种 target 各有一个内存 map(scalerMap/optimizerMap/disaggregatedScalerMap),
//   key = policy 命名空间/名/目标; 每轮先清理已删除 policy 的条目, 再逐 policy 分派。
//   scaler 实例跨轮持有滑动窗口历史与恐慌状态, policy UID/Generation 变化时重建。
//
// 【分派】Heterogeneous→doOptimize, Homogeneous→doScale, Disaggregated→doDisaggregatedScale。
//   只有 Disaggregated 路径会写回 AutoscalingPolicy.status(Ready/TargetFound condition
//   与逐 role 状态), 前两者仅写回 ModelServing。
// =============================================================================

// AutoscaleController 持有 informer 缓存、API 客户端与按 policy 缓存的伸缩器。
type AutoscaleController struct {
	// Client for k8s. Use it to call K8S API
	kubeClient kubernetes.Interface
	// client for custom resource
	client                      clientset.Interface
	autoscalingPoliciesLister   workloadLister.AutoscalingPolicyLister
	autoscalingPoliciesInformer cache.Controller
	modelServingLister          workloadLister.ModelServingLister
	modelServingInformer        cache.Controller
	podsLister                  listerv1.PodLister
	podsInformer                cache.Controller
	scalerMap                   map[string]*autoscaler.Autoscaler              // 同构伸缩器缓存
	optimizerMap                map[string]*autoscaler.Optimizer               // 异构优化器缓存
	disaggregatedScalerMap      map[string]*autoscaler.DisaggregatedAutoscaler // PD 伸缩器缓存
	syncPeriodSeconds           int                                            // 轮询周期(秒)
}

// NewAutoscaleController 构建控制器: 注册 AutoscalingPolicy/ModelServing informer,
// 并为 Pod informer 加上 GroupNameLabelKey 存在性选择器, 只缓存参与 PD 配对的 Pod,
// 减小缓存体积。syncPeriodSeconds<=0 时回落到默认值。
func NewAutoscaleController(kubeClient kubernetes.Interface, client clientset.Interface, syncPeriodSeconds int) *AutoscaleController {
	if syncPeriodSeconds <= 0 {
		syncPeriodSeconds = util.AutoscalingSyncPeriodSeconds
	}
	informerFactory := informersv1alpha1.NewSharedInformerFactory(client, 0)
	modelServings := informerFactory.Workload().V1alpha1().ModelServings()
	autoscalingPoliciesInformer := informerFactory.Workload().V1alpha1().AutoscalingPolicies()

	selector, err := labels.NewRequirement(workload.GroupNameLabelKey, selection.Exists, nil)
	if err != nil {
		klog.Errorf("can not create label selector,err:%v", err)
		return nil
	}
	kubeInformerFactory := informers.NewSharedInformerFactoryWithOptions(
		kubeClient, 0, informers.WithTweakListOptions(func(opts *metav1.ListOptions) {
			opts.LabelSelector = selector.String()
		}),
	)
	podsInformer := kubeInformerFactory.Core().V1().Pods()
	ac := &AutoscaleController{
		kubeClient:                  kubeClient,
		client:                      client,
		autoscalingPoliciesLister:   autoscalingPoliciesInformer.Lister(),
		autoscalingPoliciesInformer: autoscalingPoliciesInformer.Informer(),
		modelServingLister:          modelServings.Lister(),
		modelServingInformer:        modelServings.Informer(),
		podsLister:                  podsInformer.Lister(),
		podsInformer:                podsInformer.Informer(),
		scalerMap:                   make(map[string]*autoscaler.Autoscaler),
		optimizerMap:                make(map[string]*autoscaler.Optimizer),
		disaggregatedScalerMap:      make(map[string]*autoscaler.DisaggregatedAutoscaler),
		syncPeriodSeconds:           syncPeriodSeconds,
	}
	return ac
}

// Run 启动 informer 并等待缓存同步, 之后按固定周期执行 Reconcile, 直到 ctx 取消。
// 周期轮询而非事件驱动: 伸缩决策依赖指标窗口, 本身就是时间驱动的。
func (ac *AutoscaleController) Run(ctx context.Context) {
	defer utilruntime.HandleCrash()

	// start informers
	go ac.autoscalingPoliciesInformer.RunWithContext(ctx)
	go ac.modelServingInformer.RunWithContext(ctx)
	go ac.podsInformer.RunWithContext(ctx)
	cache.WaitForCacheSync(ctx.Done(),
		ac.autoscalingPoliciesInformer.HasSynced,
		ac.modelServingInformer.HasSynced,
		ac.podsInformer.HasSynced,
	)

	klog.Info("start autoscale controller")
	go wait.Until(func() {
		ac.Reconcile(ctx)
	}, time.Duration(ac.syncPeriodSeconds)*time.Second, nil)

	<-ctx.Done()
	klog.Info("shut down autoscale controller")
}

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
//
// 中文说明: 每轮先枚举现存 policy 并构造三类 key 集合, 删除缓存中已消失的条目
// (policy 被删/改 target), 再逐 policy 分派。单 policy 失败只记录日志并继续,
// 避免一个坏 policy 阻塞全量。
func (ac *AutoscaleController) Reconcile(ctx context.Context) {
	klog.V(4).Info("start to reconcile")
	ctx, cancel := context.WithTimeout(ctx, util.AutoscaleCtxTimeoutSeconds*time.Second)
	defer cancel()
	policies, err := ac.autoscalingPoliciesLister.List(labels.Everything())
	if err != nil {
		klog.Errorf("failed to list autoscaling policies, err: %v", err)
		return
	}

	// 第 1 步: 按 target 类型枚举现存 policy 的缓存 key。
	scalerSet := sets.New[string]()
	optimizerSet := sets.New[string]()
	disaggregatedScalerSet := sets.New[string]()

	for _, policy := range policies {
		if policy.Spec.HomogeneousTarget != nil {
			scalerSet.Insert(formatAutoscalerMapKey(policy.Namespace, policy.Name, &policy.Spec.HomogeneousTarget.Target.TargetRef))
		} else if policy.Spec.HeterogeneousTarget != nil {
			optimizerSet.Insert(formatAutoscalerMapKey(policy.Namespace, policy.Name, nil))
		} else if policy.Spec.DisaggregatedTarget != nil {
			disaggregatedScalerSet.Insert(formatAutoscalerMapKey(policy.Namespace, policy.Name, &policy.Spec.DisaggregatedTarget.TargetRef))
		} else {
			klog.Warningf("no target set, policy name: %s", policy.Name)
		}
	}

	// 第 2 步: 清理缓存中已不存在(被删除或改了 target)的伸缩器, 防止内存泄漏。
	for key := range ac.scalerMap {
		if !scalerSet.Has(key) {
			delete(ac.scalerMap, key)
		}
	}

	for key := range ac.optimizerMap {
		if !optimizerSet.Has(key) {
			delete(ac.optimizerMap, key)
		}
	}

	for key := range ac.disaggregatedScalerMap {
		if !disaggregatedScalerSet.Has(key) {
			delete(ac.disaggregatedScalerMap, key)
		}
	}

	// 第 3 步: 逐 policy 分派; 单个 policy 失败只记录日志, 不阻塞其它 policy。
	for _, policy := range policies {
		err := ac.schedule(ctx, policy)
		if err != nil {
			klog.Errorf("failed to process autoscale for policy %s: %v", klog.KObj(policy), err)
			continue
		}
	}
}

// updateTargetReplicas 用 merge patch 写回 ModelServing.spec.replicas。
// targetRef 未带命名空间时回落到 policy 命名空间; 值未变化时跳过写请求。
func (ac *AutoscaleController) updateTargetReplicas(ctx context.Context, target *workload.Target, defaultNamespace string, replicas int32) error {
	targetRef := target.TargetRef
	namespaceScope := targetRef.Namespace
	if namespaceScope == "" {
		namespaceScope = defaultNamespace
	}

	if err := checkModelServingTargetRef(targetRef); err != nil {
		return err
	}

	instance, err := ac.modelServingLister.ModelServings(namespaceScope).Get(targetRef.Name)
	if err != nil {
		return err
	}

	if instance.Spec.Replicas != nil && *instance.Spec.Replicas == replicas {
		return nil
	}
	patchBytes := []byte(fmt.Sprintf(`{"spec":{"replicas":%d}}`, replicas))
	_, err = ac.client.WorkloadV1alpha1().ModelServings(namespaceScope).Patch(
		ctx, targetRef.Name, types.MergePatchType, patchBytes, metav1.PatchOptions{})
	return err
}

// getTargetReplicas 读取目标 ModelServing 的当前副本数; spec.replicas 未设置时按
// API 默认值 1 处理(向后兼容)。
func (ac *AutoscaleController) getTargetReplicas(target *workload.Target, defaultNamespace string) (int32, error) {
	targetRef := target.TargetRef
	namespaceScope := targetRef.Namespace
	if namespaceScope == "" {
		namespaceScope = defaultNamespace
	}

	if err := checkModelServingTargetRef(targetRef); err != nil {
		return 0, err
	}
	instance, err := ac.modelServingLister.ModelServings(namespaceScope).Get(targetRef.Name)
	if err != nil {
		return 0, err
	}
	if instance.Spec.Replicas != nil {
		return *instance.Spec.Replicas, nil
	}
	// ModelServing.spec.replicas defaults to 1; treat unset as 1 for backward compatibility.
	return 1, nil
}

// schedule 按 target 类型分派到三条伸缩路径; 未配置 target 的 policy 只告警。
func (ac *AutoscaleController) schedule(ctx context.Context, autoscalePolicy *workload.AutoscalingPolicy) error {
	klog.V(2).Infof("start to process autoscaling policy %s", klog.KObj(autoscalePolicy))
	if autoscalePolicy.Spec.HeterogeneousTarget != nil {
		if err := ac.doOptimize(ctx, autoscalePolicy); err != nil {
			klog.Errorf("failed to do optimize for autoscaling policy %s: %v", klog.KObj(autoscalePolicy), err)
			return err
		}
	} else if autoscalePolicy.Spec.HomogeneousTarget != nil {
		if err := ac.doScale(ctx, autoscalePolicy); err != nil {
			klog.Errorf("failed to do scale for autoscaling policy %s: %v", klog.KObj(autoscalePolicy), err)
			return err
		}
	} else if autoscalePolicy.Spec.DisaggregatedTarget != nil {
		if err := ac.doDisaggregatedScale(ctx, autoscalePolicy); err != nil {
			klog.Errorf("failed to do disaggregated scale for autoscaling policy %s: %v", klog.KObj(autoscalePolicy), err)
			return err
		}
	} else {
		klog.Warningf("policy %s has no target configuration", autoscalePolicy.Name)
	}

	return nil
}

// doOptimize 执行异构伸缩: 先汇总各参数组当前副本, 交给优化器求全局最优分配,
// 再逐组写回 ModelServing.spec.replicas。
func (ac *AutoscaleController) doOptimize(ctx context.Context, autoscalePolicy *workload.AutoscalingPolicy) error {
	key := formatAutoscalerMapKey(autoscalePolicy.Namespace, autoscalePolicy.Name, nil)
	// 1) 取(或按需重建)缓存的优化器。
	optimizer, ok := ac.optimizerMap[key]
	if !ok || optimizer.NeedUpdate(autoscalePolicy) {
		optimizer = autoscaler.NewOptimizer(autoscalePolicy)
		ac.optimizerMap[key] = optimizer
		klog.Infof("asp: %s changed, create new optimizer", autoscalePolicy.Name)
	}
	// Fetch current replicas
	// 2) 汇总每个参数组的当前副本数, 作为优化器的聚合输入。
	replicasMap := make(map[string]int32, len(optimizer.Meta.Config.Params))
	for _, param := range optimizer.Meta.Config.Params {
		currentInstancesCount, err := ac.getTargetReplicas(&param.Target, autoscalePolicy.Namespace)
		if err != nil {
			klog.Errorf("failed to get current replicas, err: %v", err)
			return err
		}
		targetKey := autoscaler.HeterogeneousTargetKey(param.Target.TargetRef, autoscalePolicy.Namespace)
		replicasMap[targetKey] = currentInstancesCount
	}

	// Get recommended replicas
	// 3) 优化器求出各参数组的目标副本数(先算总需求, 再按成本贪心分配)。
	recommendedInstances, err := optimizer.Optimize(ctx, ac.podsLister, autoscalePolicy, replicasMap)
	if err != nil {
		klog.Errorf("failed to do optimize, err: %v", err)
		return err
	}
	// Do update replicas
	// 4) 逐参数组写回 ModelServing.spec.replicas。
	for _, param := range optimizer.Meta.Config.Params {
		targetKey := autoscaler.HeterogeneousTargetKey(param.Target.TargetRef, autoscalePolicy.Namespace)
		instancesCount, exists := recommendedInstances[targetKey]
		if !exists {
			klog.Warningf("recommended instances not exists, target: %s", targetKey)
			continue
		}
		if err := ac.updateTargetReplicas(ctx, &param.Target, autoscalePolicy.Namespace, instancesCount); err != nil {
			klog.Errorf("failed to update target kind:%s name: %s replicas:%d, err: %v", param.Target.TargetRef.Kind, param.Target.TargetRef.Name, instancesCount, err)
			return err
		}
	}

	return nil
}

// doScale 执行同构伸缩: 取当前副本 → 两阶段计算 → 写回 spec.replicas。
// Scale 返回 -1 表示本轮跳过(指标缺失/容忍带内), 不写回。
func (ac *AutoscaleController) doScale(ctx context.Context, autoscalePolicy *workload.AutoscalingPolicy) error {
	target := autoscalePolicy.Spec.HomogeneousTarget.Target
	key := formatAutoscalerMapKey(autoscalePolicy.Namespace, autoscalePolicy.Name, &target.TargetRef)
	// 1) 取(或按需重建)缓存的伸缩器; policy 变更时历史随重建清空。
	scaler, ok := ac.scalerMap[key]
	if !ok || scaler.NeedUpdate(autoscalePolicy) {
		scaler = autoscaler.NewAutoscaler(autoscalePolicy)
		ac.scalerMap[key] = scaler
		klog.Infof("asp: %s changed, create new scaler", autoscalePolicy.Name)
	}
	// Fetch current replicas
	// 2) 读取当前副本数(作为两阶段计算的输入)。
	currentInstancesCount, err := ac.getTargetReplicas(&target, autoscalePolicy.Namespace)
	if err != nil {
		klog.Errorf("failed to get current replicas, err: %v", err)
		return err
	}
	// 3) 两阶段计算推荐副本数。
	klog.InfoS("do homogeneous scaling for target", "targetRef", target.TargetRef, "currentInstancesCount", currentInstancesCount)
	recommendedInstances, err := scaler.Scale(ctx, ac.podsLister, autoscalePolicy, currentInstancesCount)
	if err != nil {
		klog.Errorf("failed to do homogeneous scaling for target %s, err: %v", target.TargetRef.Name, err)
		return err
	}
	// 4) -1 表示本轮跳过(指标缺失/容忍带内), 不写回。
	if recommendedInstances < 0 {
		return nil
	}
	// Do update replicas
	// 5) 写回 ModelServing.spec.replicas。
	if err := ac.updateTargetReplicas(ctx, &target, autoscalePolicy.Namespace, recommendedInstances); err != nil {
		klog.Errorf("failed to update target replicas %s, err: %v", target.TargetRef.Name, err)
		return err
	}
	klog.InfoS("successfully update target replicas", "targetRef", target.TargetRef, "recommendedInstances", recommendedInstances)
	return nil
}

// doDisaggregatedScale runs one reconcile cycle for a DisaggregatedTarget: read
// current role replicas, compute final role replicas, patch all changed roles in
// one request, and publish AutoscalingPolicy status.
//
// 中文说明: 目标 ModelServing 或 role 解析失败时也要写 status(TargetFound=False),
// 便于用户从 policy 上直接看到失败原因; 打补丁失败与成功都会刷新 status。
func (ac *AutoscaleController) doDisaggregatedScale(ctx context.Context, autoscalePolicy *workload.AutoscalingPolicy) error {
	target := autoscalePolicy.Spec.DisaggregatedTarget
	key := formatAutoscalerMapKey(autoscalePolicy.Namespace, autoscalePolicy.Name, &target.TargetRef)
	disaggregatedScaler, ok := ac.disaggregatedScalerMap[key]
	if !ok || disaggregatedScaler.NeedUpdate(autoscalePolicy) {
		disaggregatedScaler = autoscaler.NewDisaggregatedAutoscaler(autoscalePolicy)
		if disaggregatedScaler == nil {
			return fmt.Errorf("failed to create disaggregated scaler: policy or target is nil")
		}
		ac.disaggregatedScalerMap[key] = disaggregatedScaler
		klog.Infof("asp: %s changed, create new disaggregated scaler", autoscalePolicy.Name)
	}

	// 1) 解析目标 ModelServing; 失败时把 TargetFound=False 写回 status 后返回错误。
	modelServing, err := ac.getDisaggregatedTargetModelServing(target, autoscalePolicy.Namespace)
	if err != nil {
		if err := ac.updateDisaggregatedPolicyStatus(ctx, autoscalePolicy, nil, err, false); err != nil {
			klog.Warningf("failed to update disaggregated autoscaling policy status %s/%s: %v", autoscalePolicy.Namespace, autoscalePolicy.Name, err)
		}
		return err
	}
	// 2) 读取 policy 声明的每个 role 的当前副本数; role 缺失即报错。
	currentReplicas, err := getCurrentRoleReplicas(modelServing, target.Roles)
	if err != nil {
		if err := ac.updateDisaggregatedPolicyStatus(ctx, autoscalePolicy, nil, err, false); err != nil {
			klog.Warningf("failed to update disaggregated autoscaling policy status %s/%s: %v", autoscalePolicy.Namespace, autoscalePolicy.Name, err)
		}
		return err
	}

	// 3) 逐 role 计算最终副本数(含跨 role 比例约束); 返回 nil 表示本轮跳过。
	result, err := disaggregatedScaler.Scale(ctx, ac.podsLister, autoscalePolicy, currentReplicas)
	if err != nil {
		if err := ac.updateDisaggregatedPolicyStatus(ctx, autoscalePolicy, nil, err, true); err != nil {
			klog.Warningf("failed to update disaggregated autoscaling policy status %s/%s: %v", autoscalePolicy.Namespace, autoscalePolicy.Name, err)
		}

		return err
	}
	if result == nil {
		return nil
	}
	// 4) 用同一个 JSON Patch 请求原子写回所有发生变化的 role。
	if err := ac.updateTargetRoleReplicas(ctx, target, autoscalePolicy.Namespace, finalReplicasByRole(result.Roles)); err != nil {
		if err := ac.updateDisaggregatedPolicyStatus(ctx, autoscalePolicy, result, err, true); err != nil {
			klog.Warningf("failed to update disaggregated autoscaling policy status %s/%s: %v", autoscalePolicy.Namespace, autoscalePolicy.Name, err)
		}
		return err
	}
	// 5) 写回成功后刷新逐 role 状态与 Ready/TargetFound 条件。
	if err := ac.updateDisaggregatedPolicyStatus(ctx, autoscalePolicy, result, nil, true); err != nil {
		klog.Warningf("failed to update disaggregated autoscaling policy status %s/%s: %v", autoscalePolicy.Namespace, autoscalePolicy.Name, err)
	}
	return nil
}

// finalReplicasByRole derives the patch input from RoleScaleResult instead of
// carrying a second final-replica map in DisaggregatedScaleResult. Keeping a
// single source of truth avoids divergence between the status payload and the
// replica patch payload.
//
// 中文: 补丁输入与 status 共用同一份 FinalReplicas, 避免两处结果漂移。
func finalReplicasByRole(roles []autoscaler.RoleScaleResult) map[string]int32 {
	replicas := make(map[string]int32, len(roles))
	for _, role := range roles {
		replicas[role.Name] = role.FinalReplicas
	}
	return replicas
}

// getDisaggregatedTargetModelServing resolves the target ModelServing with the
// policy namespace as the default namespace and rejects unsupported target kinds.
func (ac *AutoscaleController) getDisaggregatedTargetModelServing(target *workload.DisaggregatedTarget, defaultNamespace string) (*workload.ModelServing, error) {
	targetRef := target.TargetRef
	namespaceScope := targetRef.Namespace
	if namespaceScope == "" {
		namespaceScope = defaultNamespace
	}
	if err := checkModelServingTargetRef(targetRef); err != nil {
		return nil, err
	}
	return ac.modelServingLister.ModelServings(namespaceScope).Get(targetRef.Name)
}

// checkModelServingTargetRef 校验 targetRef 只指向 ModelServing: kind 为空或
// ModelServing 才放行; 若带 apiVersion, 其 group 也必须匹配。
func checkModelServingTargetRef(targetRef corev1.ObjectReference) error {
	if targetRef.Kind != "" && targetRef.Kind != workload.ModelServingKind.Kind {
		return fmt.Errorf("target ref kind %s, name: %s not supported", targetRef.Kind, targetRef.Name)
	}
	if targetRef.APIVersion == "" {
		return nil
	}
	groupVersion, err := schema.ParseGroupVersion(targetRef.APIVersion)
	if err != nil {
		return fmt.Errorf("target ref apiVersion %s, kind %s, name: %s not supported: %w", targetRef.APIVersion, targetRef.Kind, targetRef.Name, err)
	}
	if groupVersion.Group != workload.ModelServingKind.Group {
		return fmt.Errorf("target ref group %s, kind %s, name: %s not supported", groupVersion.Group, targetRef.Kind, targetRef.Name)
	}
	return nil
}

// getCurrentRoleReplicas returns the current replica count for every role named
// in the policy. A nil role.replicas uses the API default of 1.
//
// 中文: policy 里声明的每个 role 都必须在 ModelServing 中存在, 缺一即报错,
// 避免把 role 名拼写错误静默当成 0 副本。
func getCurrentRoleReplicas(modelServing *workload.ModelServing, roleParams map[string]workload.RoleScalingParam) (map[string]int32, error) {
	if modelServing == nil {
		return nil, fmt.Errorf("modelServing is nil")
	}

	roleReplicas := make(map[string]int32, len(roleParams))
	for _, role := range modelServing.Spec.Template.Roles {
		if _, needed := roleParams[role.Name]; !needed {
			continue
		}
		replicas := int32(1)
		if role.Replicas != nil {
			replicas = *role.Replicas
		}
		roleReplicas[role.Name] = replicas
	}
	for roleName := range roleParams {
		if _, exists := roleReplicas[roleName]; !exists {
			return nil, fmt.Errorf("role %s not found in model serving %s/%s", roleName, modelServing.Namespace, modelServing.Name)
		}
	}
	return roleReplicas, nil
}

// jsonPatchOperation is the minimal JSON Patch operation used to update only
// role replica fields and avoid serializing resource/template fields.
//
// 中文: 只携带 op/path/value, 避免把整个 role 模板序列化进请求体。
type jsonPatchOperation struct {
	Op    string      `json:"op"`
	Path  string      `json:"path"`
	Value interface{} `json:"value"`
}

// updateTargetRoleReplicas patches all changed role replicas atomically. It uses
// JSON Patch array paths because ModelServing roles are stored as a list.
//
// 中文: 所有 role 的变更加在同一个 JSON Patch 请求里, 要么全部生效要么全不生效。
func (ac *AutoscaleController) updateTargetRoleReplicas(ctx context.Context, target *workload.DisaggregatedTarget, defaultNamespace string, desiredReplicas map[string]int32) error {
	modelServing, err := ac.getDisaggregatedTargetModelServing(target, defaultNamespace)
	if err != nil {
		return err
	}
	patches := make([]jsonPatchOperation, 0, len(desiredReplicas))
	// 只对真正变化的 role 生成补丁; 每个补丁成对出现(test 校验 + add 写入)。
	for roleName, desired := range desiredReplicas {
		roleIndex, current := getRoleReplica(modelServing, roleName)
		if roleIndex < 0 {
			return fmt.Errorf("role %s not found in model serving %s/%s", roleName, modelServing.Namespace, modelServing.Name)
		}
		if current == desired {
			continue
		}
		// Guard the array index with a JSON Patch test operation. The role index is
		// resolved from the informer cache, so the live object could be reordered by
		// another writer before the patch reaches the API server. If that happens,
		// the test fails atomically and prevents changing replicas on the wrong role.
		// Use add instead of replace because replicas is optional and may be absent;
		// JSON Patch add works for both creating the field and updating an existing
		// object member, while replace would fail when the field is omitted.
		// 中文: 先用 test 校验数组下标处的 role 名, 防止缓存过期导致把副本写到别的 role 上;
		// 用 add 而非 replace, 因为 replicas 是可选字段, 可能尚不存在。
		patches = append(patches,
			jsonPatchOperation{Op: "test", Path: fmt.Sprintf("/spec/template/roles/%d/name", roleIndex), Value: roleName},
			jsonPatchOperation{Op: "add", Path: fmt.Sprintf("/spec/template/roles/%d/replicas", roleIndex), Value: desired},
		)
	}
	if len(patches) == 0 {
		// 所有 role 都已达到目标值, 无需写请求。
		return nil
	}
	patchBytes, err := json.Marshal(patches)
	if err != nil {
		return err
	}
	_, err = ac.client.WorkloadV1alpha1().ModelServings(modelServing.Namespace).Patch(
		ctx, modelServing.Name, types.JSONPatchType, patchBytes, metav1.PatchOptions{})
	return err
}

// getRoleReplica 返回 role 在 spec.template.roles 中的下标与当前副本数;
// 未找到时下标为 -1。replicas 未设置按 API 默认值 1 处理。
func getRoleReplica(modelServing *workload.ModelServing, roleName string) (int, int32) {
	for i, role := range modelServing.Spec.Template.Roles {
		if role.Name != roleName {
			continue
		}
		replicas := int32(1)
		if role.Replicas != nil {
			replicas = *role.Replicas
		}
		return i, replicas
	}
	return -1, 0
}

// updateDisaggregatedPolicyStatus writes status for the last disaggregated
// reconcile. Ready reports the overall reconcile result, while TargetFound only
// reports whether the referenced ModelServing and configured roles were resolved.
//
// 中文说明: 两个 condition 语义不同——Ready 反映整体是否成功(包括写回失败),
// TargetFound 只反映目标对象/role 是否解析成功。status 只在内容变化时提交,
// 避免无意义的写请求触发 update 风暴。LastScaleTime 只在副本数真正变化时前进。
func (ac *AutoscaleController) updateDisaggregatedPolicyStatus(ctx context.Context, policy *workload.AutoscalingPolicy, result *autoscaler.DisaggregatedScaleResult, reconcileErr error, targetFound bool) error {
	policyCopy := &workload.AutoscalingPolicy{
		TypeMeta:   policy.TypeMeta,
		ObjectMeta: *policy.ObjectMeta.DeepCopy(),
		Status:     *policy.Status.DeepCopy(),
	}
	policyCopy.Status.ObservedGeneration = policy.Generation
	policyCopy.Status.HomogeneousStatus = nil
	policyCopy.Status.HeterogeneousStatus = nil
	policyCopy.Status.DisaggregatedStatus = nil

	readyCondition := metav1.Condition{
		Type:               "Ready",
		ObservedGeneration: policy.Generation,
		LastTransitionTime: metav1.Now(),
	}
	targetFoundCondition := metav1.Condition{
		Type:               "TargetFound",
		ObservedGeneration: policy.Generation,
		LastTransitionTime: metav1.Now(),
	}
	if reconcileErr != nil {
		readyCondition.Status = metav1.ConditionFalse
		readyCondition.Reason = "ReconcileFailed"
		readyCondition.Message = reconcileErr.Error()
	} else {
		readyCondition.Status = metav1.ConditionTrue
		readyCondition.Reason = "Reconciled"
		readyCondition.Message = "disaggregated autoscaling policy reconciled"
	}
	if targetFound {
		targetFoundCondition.Status = metav1.ConditionTrue
		targetFoundCondition.Reason = "TargetFound"
		targetFoundCondition.Message = "target model serving and roles found"
	} else {
		targetFoundCondition.Status = metav1.ConditionFalse
		targetFoundCondition.Reason = "TargetInvalid"
		if reconcileErr != nil {
			targetFoundCondition.Message = reconcileErr.Error()
		} else {
			targetFoundCondition.Message = "target model serving or configured roles were not found"
		}
	}
	meta.SetStatusCondition(&policyCopy.Status.Conditions, readyCondition)
	meta.SetStatusCondition(&policyCopy.Status.Conditions, targetFoundCondition)

	if result != nil {
		roleStatuses := make([]workload.TargetScalingStatus, 0, len(result.Roles))
		prevLastScaleTimeByRole := map[string]*metav1.Time{}
		if policy.Status.DisaggregatedStatus != nil {
			for _, prev := range policy.Status.DisaggregatedStatus.Roles {
				prevLastScaleTimeByRole[prev.Name] = prev.LastScaleTime
			}
		}
		now := metav1.Now()
		for _, role := range result.Roles {
			lastScaleTime := prevLastScaleTimeByRole[role.Name]
			if reconcileErr == nil && role.CurrentReplicas != role.FinalReplicas {
				lastScaleTime = &now
			}
			roleStatuses = append(roleStatuses, workload.TargetScalingStatus{
				Name:            role.Name,
				CurrentReplicas: role.CurrentReplicas,
				DesiredReplicas: role.DesiredReplicas,
				Mode:            role.Mode,
				LastScaleTime:   lastScaleTime,
			})
		}
		policyCopy.Status.DisaggregatedStatus = &workload.DisaggregatedScalingStatus{
			Roles:         roleStatuses,
			RatioStatus:   result.RatioStatus,
			RatioAdjusted: result.RatioAdjusted,
		}
	}

	if equality.Semantic.DeepEqual(policy.Status, policyCopy.Status) {
		return nil
	}
	_, err := ac.client.WorkloadV1alpha1().AutoscalingPolicies(policy.Namespace).UpdateStatus(ctx, policyCopy, metav1.UpdateOptions{})
	return err
}

// formatAutoscalerMapKey 生成伸缩器缓存的 key: policy 命名空间/名/目标命名空间/目标 kind/目标名。
// 无 targetRef 时只含 policy 命名空间/名(异构优化器使用); 缺省命名空间与 kind 会被归一化。
func formatAutoscalerMapKey(policyNamespace, policyName string, targetRef *corev1.ObjectReference) string {
	key := policyNamespace + "/" + policyName
	if targetRef != nil {
		targetKind := targetRef.Kind
		if targetKind == "" {
			targetKind = workload.ModelServingKind.Kind
		}
		targetNamespace := targetRef.Namespace
		if targetNamespace == "" {
			targetNamespace = policyNamespace
		}
		key += "/" + targetNamespace + "/" + targetKind + "/" + targetRef.Name
	}
	return key
}
