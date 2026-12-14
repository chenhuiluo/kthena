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

package autoscaler

import (
	"context"
	"fmt"
	"sort"

	workload "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/autoscaler/algorithm"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	listerv1 "k8s.io/client-go/listers/core/v1"
	"k8s.io/klog/v2"
)

// =============================================================================
// PD 分离伸缩器 — DisaggregatedTarget 的按 Role 独立伸缩 + 跨 Role 比例约束
// =============================================================================
//
// 【流程】对每个 role 独立跑一遍同构两阶段管道(采集 → 推荐 → 修正), 再在所有 role
//   的修正结果之上执行可选的 ratioConstraint(如 prefill:decode 比例)。可理解为
//   "多个 HomogeneousTarget + 一个跨 role 的最终护栏"。
//
// 【固定角色】min==max 的 role 视为固定容量占位: 不采集指标、不计算推荐, 直接取 min;
//   但仍保留在元数据中, 以便比例约束和状态展示完整。
//
// 【单 role 也支持】虽然 API 为 P/D 分离设计, 也允许只配置一个 role, 便于用户复用
//   role 级伸缩而无需编造一个对端 role。
//
// 【输出】DesiredReplicas 是比例调整前的指标推荐值, FinalReplicas 是最终写回值;
//   controller 用 FinalReplicas 打补丁, 用两者一起渲染 status。
// =============================================================================

const (
	// ScaleModeStable reports that a role is using the normal stable scaling path.
	// 稳定模式: 走常规扩缩容速率限制。
	ScaleModeStable = "Stable"
	// ScaleModePanic reports that a role is temporarily using panic-mode scale-up rules.
	// 恐慌模式: 处于恐慌持有期内, 只扩不缩。
	ScaleModePanic = "Panic"
)

// DisaggregatedAutoscaler scales roles in one ModelServing independently, then
// applies an optional cross-role ratio constraint before returning final replicas.
// Although the API was introduced for P/D disaggregation, it also supports a
// single role so operators can use the same role-level autoscaling path without
// configuring an artificial peer role.
//
// 中文说明: 每个 role 持有独立的 MetricCollector 与 Status, 历史互不干扰;
// 比例约束是跨 role 的, 在所有 role 修正完成后统一执行。
type DisaggregatedAutoscaler struct {
	Meta        *DisaggregatedScalingMeta   // policy 派生的不可变配置
	Collectors  map[string]*MetricCollector // role 名 -> 指标采集器
	Statuses    map[string]*Status          // role 名 -> 运行时状态
	Generations                             // UID/Generation, 用于判定是否重建
}

// DisaggregatedScalingMeta stores immutable policy-derived configuration used by
// the scaler instance. A new scaler is created when the policy is edited or recreated.
type DisaggregatedScalingMeta struct {
	Config        *workload.DisaggregatedTarget // 目标、roles 与比例约束
	MetricTargets map[string]algorithm.Metrics  // role 名 -> 指标目标值(固定角色为空)
	Namespace     string                        // policy 命名空间, 作为 targetRef 缺省命名空间
}

// RoleScaleResult records both metric-derived and final replica decisions for
// one role. FinalReplicas may differ from DesiredReplicas after ratio repair.
type RoleScaleResult struct {
	Name            string // role 名
	CurrentReplicas int32  // 本轮开始时观察到的副本数
	DesiredReplicas int32  // 指标推荐并修正后的值(比例调整前)
	FinalReplicas   int32  // 比例约束修复后的最终写回值
	Mode            string // Stable / Panic
}

// DisaggregatedScaleResult is the controller-facing result of one disaggregated
// autoscaling cycle, including the role patch payload and status information.
type DisaggregatedScaleResult struct {
	Roles         []RoleScaleResult         // 按 role 名排序的逐 role 结果
	RatioStatus   *workload.RoleRatioStatus // 比例约束观测值(未配置时为 nil)
	RatioAdjusted bool                      // 本轮是否因比例约束改写了指标推荐值
}

// NewDisaggregatedAutoscaler builds per-role collectors and per-role scaling
// histories from a disaggregated autoscaling policy. Fixed roles still get an
// entry in the scaler metadata for status and ratio enforcement, but their
// metric target map is empty and Scale will skip collection for them.
//
// 中文说明: 固定角色(min==max)也建 Status, 但其指标目标为空, Scale 里走固定分支
// 不会去采集; 这样状态输出和比例约束都能看到完整的 role 集合。
func NewDisaggregatedAutoscaler(policy *workload.AutoscalingPolicy) *DisaggregatedAutoscaler {
	if policy == nil || policy.Spec.DisaggregatedTarget == nil {
		return nil
	}
	metricTargetsByRole := GetDisaggregatedMetricTargets(policy)
	collectors := make(map[string]*MetricCollector, len(policy.Spec.DisaggregatedTarget.Roles))
	statuses := make(map[string]*Status, len(policy.Spec.DisaggregatedTarget.Roles))

	for roleName, roleParam := range policy.Spec.DisaggregatedTarget.Roles {
		target := workload.Target{
			TargetRef:     policy.Spec.DisaggregatedTarget.TargetRef,
			MetricSources: metricSourcesForRole(roleName, roleParam.MetricSources),
		}
		collectors[roleName] = NewMetricCollector(&target, policy, metricTargetsByRole[roleName])
		statuses[roleName] = NewStatus(&policy.Spec.Behavior)
	}

	return &DisaggregatedAutoscaler{
		Meta: &DisaggregatedScalingMeta{
			Config:        policy.Spec.DisaggregatedTarget,
			MetricTargets: metricTargetsByRole,
			Namespace:     policy.Namespace,
		},
		Collectors: collectors,
		Statuses:   statuses,
		Generations: Generations{
			AutoscalePolicyUID:        policy.UID,
			AutoscalePolicyGeneration: policy.Generation,
		},
	}
}

// NeedUpdate reports whether the cached scaler should be rebuilt for the latest policy.
// 与同构路径一致: UID 或 Generation 变化即重建。
func (autoscaler *DisaggregatedAutoscaler) NeedUpdate(policy *workload.AutoscalingPolicy) bool {
	return autoscaler.AutoscalePolicyUID != policy.UID ||
		autoscaler.AutoscalePolicyGeneration != policy.Generation
}

// Scale computes final replicas for every role in a DisaggregatedTarget.
//
// The flow mirrors homogeneous scaling per role:
//  1. collect role-scoped metrics,
//  2. calculate a metric-derived recommendation,
//  3. apply per-role behavior/stabilization and panic-mode limits,
//  4. enforce the optional role ratio constraint across the corrected results.
//
// DesiredReplicas in the returned role results is the metric-derived value before
// ratio enforcement, while FinalReplicas is the value that should be patched to
// ModelServing.spec.template.roles[*].replicas.
//
// 中文说明: 任一 role 指标不可用(collector 返回 Skip)时整轮放弃(返回 nil, nil),
// 避免只更新部分 role 造成 P/D 比例瞬时失衡; 历史的追加放在比例约束之后,
// 保证本轮所有 role 看到的都是上一轮的窗口。
func (autoscaler *DisaggregatedAutoscaler) Scale(ctx context.Context, podLister listerv1.PodLister, policy *workload.AutoscalingPolicy, currentReplicas map[string]int32) (*DisaggregatedScaleResult, error) {
	if autoscaler == nil || autoscaler.Meta == nil || autoscaler.Meta.Config == nil {
		return nil, fmt.Errorf("scaler is not properly initialized")
	}

	correctedReplicas := make(map[string]int32, len(autoscaler.Meta.Config.Roles))
	desiredReplicas := make(map[string]int32, len(autoscaler.Meta.Config.Roles))
	scaleResults := make(map[string]scaleOneTargetResult, len(autoscaler.Meta.Config.Roles))
	bounds := make(map[string]algorithm.ReplicaBounds, len(autoscaler.Meta.Config.Roles))
	roleNames := make([]string, 0, len(autoscaler.Meta.Config.Roles))

	// Build deterministic role order for stable status output and collect each
	// role's replica bounds for the later ratio projection.
	// 中文: 排序保证 status 输出稳定(测试与 diff 友好), 同时预取各 role 边界供比例投影。
	for roleName, roleParam := range autoscaler.Meta.Config.Roles {
		roleNames = append(roleNames, roleName)
		bounds[roleName] = algorithm.ReplicaBounds{Min: roleParam.MinReplicas, Max: roleParam.MaxReplicas}
	}
	sort.Strings(roleNames)

	// 第 1 步: 逐 role 独立计算 —— 固定角色直接取 min, 其余采集该 role 的指标并
	// 跑一遍同构两阶段管道(推荐 → 修正)。
	for _, roleName := range roleNames {
		roleParam := autoscaler.Meta.Config.Roles[roleName]
		current := currentReplicas[roleName]
		if isFixedRole(roleParam) {
			// A fixed role is intentionally not autoscaled. This allows policies that
			// scale only one role while keeping peer roles at a constant size.
			// 中文: 固定角色不采集指标, 直接取 min(==max); 仍参与后续比例约束。
			desiredReplicas[roleName] = roleParam.MinReplicas
			correctedReplicas[roleName] = roleParam.MinReplicas
			continue
		}

		collector, exists := autoscaler.Collectors[roleName]
		if !exists {
			return nil, fmt.Errorf("collector for role %s not found", roleName)
		}
		status, exists := autoscaler.Statuses[roleName]
		if !exists {
			status = NewStatus(&policy.Spec.Behavior)
			autoscaler.Statuses[roleName] = status
		}

		// Metric sources are role-scoped before each collection so pod scraping is
		// automatically filtered to pods carrying the current role label.
		// 中文: 采集前把指标源收窄到当前 role 的 Pod(注入 role label), 无需用户手写 selector。
		unreadyInstancesCountByMetric, readyInstancesMetrics, externalMetrics, err := collector.UpdateMetrics(ctx, podLister, metricSourcesForRole(roleName, roleParam.MetricSources))
		if err != nil {
			return nil, fmt.Errorf("update metrics for role %s: %w", roleName, err)
		}

		scaleResult := scaleOneTarget(scaleOneTargetInput{
			Status:                        status,
			Behavior:                      &policy.Spec.Behavior,
			MinReplicas:                   roleParam.MinReplicas,
			MaxReplicas:                   roleParam.MaxReplicas,
			CurrentReplicas:               current,
			TolerancePercent:              policy.Spec.TolerancePercent,
			MetricTargets:                 collector.MetricTargets,
			UnreadyInstancesCountByMetric: unreadyInstancesCountByMetric,
			ReadyInstancesMetrics:         readyInstancesMetrics,
			ExternalMetrics:               externalMetrics,
		})
		if scaleResult.Skip {
			// 任一 role 指标缺失/落在容忍带内则整轮放弃: 部分更新会让 P/D 比例瞬时失衡。
			klog.InfoS("skip disaggregated scaling because role metrics are unavailable", "role", roleName)
			return nil, nil
		}
		// 记录指标推荐值(比例调整前)与修正值(比例调整前), 供状态展示。
		desiredReplicas[roleName] = scaleResult.RecommendedReplicas
		correctedReplicas[roleName] = scaleResult.CorrectedReplicas
		scaleResults[roleName] = scaleResult
	}

	// 第 2 步: 跨 role 比例约束 —— 在所有 role 修正结果之上做最后修复,
	// 返回值作为最终写回的副本数。
	// Ratio enforcement is intentionally applied after per-role behavior
	// correction, because it is the final cross-role guardrail before patching.
	// 中文: 比例约束是写回前的最后一道跨 role 护栏, 因此必须放在逐 role 修正之后。
	finalReplicas, ratioAdjusted, currentRatio, err := algorithm.EnforceRoleRatio(correctedReplicas, bounds, autoscaler.Meta.Config.RatioConstraint)
	if err != nil {
		return nil, err
	}
	// 历史追加放在比例约束之后, 保证本轮读到的窗口是上一轮的。
	for roleName, scaleResult := range scaleResults {
		recordScaleOneTargetResult(autoscaler.Statuses[roleName], scaleResult)
	}

	// 第 3 步: 组装面向 controller 的状态 —— 同时展示比例调整前的 Desired 与
	// 最终写回的 Final, 以及该 role 当前处于 Stable 还是 Panic。
	// Build the status payload after ratio enforcement so the controller can show
	// both the metric-derived desired value and the final value that was patched.
	roles := make([]RoleScaleResult, 0, len(roleNames))
	for _, roleName := range roleNames {
		mode := ScaleModeStable
		if autoscaler.Statuses[roleName].IsPanicMode() {
			mode = ScaleModePanic
		}
		roles = append(roles, RoleScaleResult{
			Name:            roleName,
			CurrentReplicas: currentReplicas[roleName],
			DesiredReplicas: desiredReplicas[roleName],
			FinalReplicas:   finalReplicas[roleName],
			Mode:            mode,
		})
	}

	var ratioStatus *workload.RoleRatioStatus
	// 配置了比例约束时, 把观测到的比值一并写回 status, 便于排障。
	if constraint := autoscaler.Meta.Config.RatioConstraint; constraint != nil {
		ratioStatus = &workload.RoleRatioStatus{
			NumeratorRole:   constraint.NumeratorRole,
			DenominatorRole: constraint.DenominatorRole,
			CurrentRatio:    currentRatio,
		}
	}

	return &DisaggregatedScaleResult{
		Roles:         roles,
		RatioStatus:   ratioStatus,
		RatioAdjusted: ratioAdjusted,
	}, nil
}

// GetDisaggregatedMetricTargets resolves effective metric targets for each role.
// Role-level metrics override policy-level metrics; when a role omits metrics,
// it inherits spec.metrics. Fixed roles intentionally receive no metric targets
// because their min/max bounds already define the desired replica count.
func GetDisaggregatedMetricTargets(policy *workload.AutoscalingPolicy) map[string]algorithm.Metrics {
	metricTargetsByRole := make(map[string]algorithm.Metrics)
	if policy == nil || policy.Spec.DisaggregatedTarget == nil {
		return metricTargetsByRole
	}
	for roleName, roleParam := range policy.Spec.DisaggregatedTarget.Roles {
		if isFixedRole(roleParam) {
			// 固定角色无需指标: 空指标目标意味着 Scale 不会为它采集, 直接返回固定副本数。
			metricTargetsByRole[roleName] = algorithm.Metrics{}
			continue
		}
		// 未配置 role 级 metrics 时继承 policy 级 spec.metrics。
		metrics := roleParam.Metrics
		if len(metrics) == 0 {
			metrics = policy.Spec.Metrics
		}
		metricTargets := algorithm.Metrics{}
		for _, metric := range metrics {
			metricTargets[metric.Name] = metric.TargetValue.AsFloat64Slow()
		}
		metricTargetsByRole[roleName] = metricTargets
	}
	return metricTargetsByRole
}

// isFixedRole reports whether a role is a capacity placeholder rather than an
// autoscaled unit. This is needed for partial role autoscaling: for example,
// scale only "prefill" while keeping "decode" fixed, or run a single-role
// disaggregated policy with no ratio constraint.
//
// 中文: min>0 且 min==max 视为固定角色(容量占位), 不参与指标伸缩。
func isFixedRole(roleParam workload.RoleScalingParam) bool {
	return roleParam.MaxReplicas > 0 && roleParam.MinReplicas == roleParam.MaxReplicas
}

// metricSourcesForRole returns a defensive copy of metric sources with pod
// sources narrowed to the given ModelServing role. This keeps role selectors
// implicit for users while preserving any selector labels they already set.
//
// 中文: 拷贝一份指标源, 在 Pod 源上追加 role label(保留用户已有 matchLabels),
// 从而把采集范围收敛到当前 role 的 Pod, 用户无需手写 role selector。
func metricSourcesForRole(roleName string, sources map[string]workload.MetricSource) map[string]workload.MetricSource {
	if sources == nil {
		return nil
	}
	result := make(map[string]workload.MetricSource, len(sources))
	for metricName, source := range sources {
		copied := source
		if source.Pod != nil {
			pod := *source.Pod
			if pod.LabelSelector != nil {
				pod.LabelSelector = pod.LabelSelector.DeepCopy()
			} else {
				pod.LabelSelector = &metav1.LabelSelector{}
			}
			if pod.LabelSelector.MatchLabels == nil {
				pod.LabelSelector.MatchLabels = map[string]string{}
			}
			pod.LabelSelector.MatchLabels[workload.RoleLabelKey] = roleName
			copied.Pod = &pod
		}
		result[metricName] = copied
	}
	return result
}
