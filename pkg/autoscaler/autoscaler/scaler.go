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

	workload "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"github.com/volcano-sh/kthena/pkg/autoscaler/algorithm"
	listerv1 "k8s.io/client-go/listers/core/v1"
	"k8s.io/klog/v2"
)

// =============================================================================
// 同构伸缩器 — HomogeneousTarget 的两阶段伸缩管道
// =============================================================================
//
// 【职责】对整份 ModelServing(以 ServingGroup 副本数计)做一次伸缩决策。只计算、
//   不写 API; 写回由 controller 的 doScale 负责(见 controller/autoscale_controller.go)。
//
// 【两阶段管道】
//
//  1. 推荐阶段 GetRecommendedInstances: 用当前指标计算"让每副本平均负载等于目标值"
//     所需的副本数, 包含容忍带(防抖静区)与多指标取 max(任一指标超标即扩容)。
//  2. 修正阶段 GetCorrectedInstances: 在推荐值上叠加工程安全约束(防抖窗口、每周期
//     速率限制、恐慌模式), 最后夹紧到 [MinReplicas, MaxReplicas]。
//
// 【状态持有】Autoscaler 实例按 policy 缓存在 controller 的 scalerMap 中, 跨 reconcile
//   保留滑动窗口历史与恐慌模式状态; policy UID/Generation 变化时由 NeedUpdate 触发
//   重建, 历史随之清空(与 K8s HPA 重启后行为一致)。
// =============================================================================

// Autoscaler 是单个 HomogeneousTarget 的有状态伸缩器。
type Autoscaler struct {
	Collector *MetricCollector // 指标采集器与指标目标值
	Status    *Status          // 跨 reconcile 的运行时状态(恐慌模式 + 5 个滑动窗口历史)
	Meta      *ScalingMeta     // 由 policy 派生的不可变配置
}

// ScalingMeta 保存从 AutoscalingPolicy 派生的配置, 仅在 policy 变更时整体重建。
type ScalingMeta struct {
	Config      *workload.HomogeneousTarget // 目标引用与 min/max 副本边界
	Namespace   string                      // policy 命名空间, 作为 targetRef 缺省命名空间
	Generations                             // UID/Generation, 用于判定 policy 是否变更
}

// NewAutoscaler 基于 policy 构建伸缩器: 初始化指标采集器、恐慌状态机与滑动窗口。
func NewAutoscaler(autoscalePolicy *workload.AutoscalingPolicy) *Autoscaler {
	return &Autoscaler{
		Status:    NewStatus(&autoscalePolicy.Spec.Behavior),
		Collector: NewMetricCollector(&autoscalePolicy.Spec.HomogeneousTarget.Target, autoscalePolicy, GetMetricTargets(autoscalePolicy)),
		Meta: &ScalingMeta{
			Config:    autoscalePolicy.Spec.HomogeneousTarget,
			Namespace: autoscalePolicy.Namespace,
			Generations: Generations{
				AutoscalePolicyUID:        autoscalePolicy.UID,
				AutoscalePolicyGeneration: autoscalePolicy.Generation,
			},
		},
	}
}

// NeedUpdate 判断缓存是否过期: UID 变化说明 policy 被删除重建, Generation 变化说明
// spec 被编辑。两者都要求重建伸缩器(历史与收集器配置都可能不再适用)。
func (autoscaler *Autoscaler) NeedUpdate(autoscalePolicy *workload.AutoscalingPolicy) bool {
	return autoscaler.Meta.AutoscalePolicyUID != autoscalePolicy.UID ||
		autoscaler.Meta.AutoscalePolicyGeneration != autoscalePolicy.Generation
}

// UpdateAutoscalePolicy 仅在 policy 被重新编辑(Generation 前进)时同步代际, 供不重建
// 场景复用; 当前 controller 走 NeedUpdate 重建路径, 此方法作为兜底。
func (autoscaler *Autoscaler) UpdateAutoscalePolicy(autoscalePolicy *workload.AutoscalingPolicy) {
	if autoscaler.Meta.Generations.AutoscalePolicyGeneration == autoscalePolicy.Generation {
		return
	}
	autoscaler.Meta.Generations.AutoscalePolicyGeneration = autoscalePolicy.Generation
}

// Scale 执行一次完整伸缩: 采集指标 → 推荐 → 修正。
//
// 返回值 -1 表示本轮跳过(指标缺失或处于容忍带内), 调用方不应写回副本数;
// 其余情况返回修正后的副本数, 并把本轮推荐/修正值写入历史窗口。
func (autoscaler *Autoscaler) Scale(ctx context.Context, podLister listerv1.PodLister, autoscalePolicy *workload.AutoscalingPolicy, currentInstancesCount int32) (int32, error) {
	// 第 1 步: 采集指标。返回按指标名索引的未就绪 Pod 数、就绪 Pod 指标、
	// Prometheus 外部指标; 任一采集配置错误直接失败(不基于残缺指标做决策)。
	unreadyInstancesCountByMetric, readyInstancesMetrics, externalMetrics, err := autoscaler.Collector.UpdateMetrics(ctx, podLister, autoscaler.Meta.Config.Target.MetricSources)
	if err != nil {
		klog.Errorf("update metrics error: %v", err)
		return -1, err
	}
	// 第 2 步: 两阶段计算 —— 推荐(目标追踪) → 修正(防抖/速率/恐慌)。
	result := scaleOneTarget(scaleOneTargetInput{
		Status:                        autoscaler.Status,
		Behavior:                      &autoscalePolicy.Spec.Behavior,
		MinReplicas:                   autoscaler.Meta.Config.MinReplicas,
		MaxReplicas:                   autoscaler.Meta.Config.MaxReplicas,
		CurrentReplicas:               currentInstancesCount,
		TolerancePercent:              autoscalePolicy.Spec.TolerancePercent,
		MetricTargets:                 autoscaler.Collector.MetricTargets,
		UnreadyInstancesCountByMetric: unreadyInstancesCountByMetric,
		ReadyInstancesMetrics:         readyInstancesMetrics,
		ExternalMetrics:               externalMetrics,
	})
	// 第 3 步: 指标缺失或落在容忍带内, 本轮不改变副本数。
	if result.Skip {
		klog.InfoS("skip recommended instances")
		return -1, nil
	}
	// 第 4 步: 统一落库本轮结果(恐慌续期 + 推荐/修正历史)。
	recordScaleOneTargetResult(autoscaler.Status, result)

	klog.InfoS("autoscale controller", "currentInstancesCount", currentInstancesCount, "recommendedInstances", result.RecommendedReplicas, "correctedInstances", result.CorrectedReplicas)
	return result.CorrectedReplicas, nil
}

// scaleOneTargetInput 是单目标伸缩所需的全部输入, 同构/PD 两条路径共用。
type scaleOneTargetInput struct {
	Status                        *Status                             // 该目标的运行时状态(历史窗口 + 恐慌)
	Behavior                      *workload.AutoscalingPolicyBehavior // 扩缩容行为策略
	MinReplicas                   int32                               // 生效下界
	MaxReplicas                   int32                               // 生效上界
	CurrentReplicas               int32                               // 当前副本数
	TolerancePercent              int32                               // 容忍带百分比, 转为 0~1 的容忍度
	MetricTargets                 algorithm.Metrics                   // 指标名 -> 目标值
	UnreadyInstancesCountByMetric map[string]int32                    // 指标名 -> 未就绪 Pod 数
	ReadyInstancesMetrics         map[string][]algorithm.Metrics      // 指标名 -> 各就绪 Pod 的指标值
	ExternalMetrics               algorithm.Metrics                   // 指标名 -> Prometheus 外部指标值
}

// scaleOneTargetResult 是单目标一轮计算的结果。
type scaleOneTargetResult struct {
	RecommendedReplicas int32 // 推荐阶段输出(未叠加安全约束)
	CorrectedReplicas   int32 // 修正阶段输出(最终写回值)
	RefreshPanicMode    bool  // 本轮是否命中恐慌条件, 需要续期恐慌持有期
	Skip                bool  // 本轮是否跳过(指标缺失/容忍带内)
}

// scaleOneTarget computes the replicas for one target. Its only history write is
// the one-time seed of the stabilization windows. Results are recorded by
// recordScaleOneTargetResult.
//
// 中文说明: 函数体只做"读历史 → 算推荐 → 算修正", 不落库本轮结果。首次 reconcile
// 时用当前副本数播种两个防抖窗口(否则第一轮扩缩容会因窗口为空而被跳过); 推荐/修正
// 值的追加由调用方在本轮全部计算完成后通过 recordScaleOneTargetResult 统一完成。
func scaleOneTarget(input scaleOneTargetInput) scaleOneTargetResult {
	// 首次 reconcile 用当前副本数播种防抖窗口, 否则第一轮扩缩容会因窗口为空而跳过。
	input.Status.RecordInitialRecommendation(input.CurrentReplicas)
	// 推荐阶段输入: 生效边界、容忍带(百分比转 0~1 的小数)、各指标与 Pod 负载。
	instancesAlgorithm := algorithm.RecommendedInstancesAlgorithm{
		MinInstances:                  input.MinReplicas,
		MaxInstances:                  input.MaxReplicas,
		CurrentInstancesCount:         input.CurrentReplicas,
		Tolerance:                     float64(input.TolerancePercent) * 0.01,
		MetricTargets:                 input.MetricTargets,
		UnreadyInstancesCountByMetric: input.UnreadyInstancesCountByMetric,
		ReadyInstancesMetrics:         input.ReadyInstancesMetrics,
		ExternalMetrics:               input.ExternalMetrics,
	}
	recommendedReplicas, skip := instancesAlgorithm.GetRecommendedInstances()
	// 无可用指标(或当前值已在边界外被拉回): 本轮跳过, 不写历史。
	if skip {
		return scaleOneTargetResult{Skip: true}
	}

	// 恐慌模式触发条件: 推荐值达到当前值的 PanicThresholdPercent%(默认 200%, 即翻倍)。
	// 触发后只要仍在 PanicModeHold 持有期内就保持恐慌; 每轮命中都会续期, 实现滞后退出。
	isPanic := input.Status.IsPanicMode()
	refreshPanicMode := false
	if input.Behavior.ScaleUp.PanicPolicy.PanicThresholdPercent != nil && recommendedReplicas*100 >= input.CurrentReplicas*(*input.Behavior.ScaleUp.PanicPolicy.PanicThresholdPercent) {
		refreshPanicMode = true
		// 仅在配置了持有期(>0)时才真正进入恐慌, 未配置则视为禁用。
		isPanic = input.Status.PanicModeHoldMilliseconds > 0
	}
	// 修正阶段输入: 用本轮恐慌判定 + 历史窗口对推荐值做防抖与速率限制。
	correctedAlgorithm := algorithm.CorrectedInstancesAlgorithm{
		IsPanic:              isPanic,
		History:              input.Status.History,
		Behavior:             input.Behavior,
		MinInstances:         input.MinReplicas,
		MaxInstances:         input.MaxReplicas,
		CurrentInstances:     input.CurrentReplicas,
		RecommendedInstances: recommendedReplicas,
	}
	correctedReplicas := correctedAlgorithm.GetCorrectedInstances()

	// 只返回结果, 不在此写历史; 由 recordScaleOneTargetResult 统一追加。
	return scaleOneTargetResult{
		RecommendedReplicas: recommendedReplicas,
		CorrectedReplicas:   correctedReplicas,
		RefreshPanicMode:    refreshPanicMode,
	}
}

// recordScaleOneTargetResult 将本轮结果写入状态: 先处理恐慌续期, 再追加推荐/修正历史。
// 同构路径在 Scale 末尾调用一次; PD 路径在所有 role 计算完(比例约束之后)逐 role 调用,
// 保证本轮计算读到的都是上一轮的历史。
func recordScaleOneTargetResult(status *Status, result scaleOneTargetResult) {
	// 先续期恐慌持有期, 再追加推荐/修正历史(供下一轮防抖与速率限制使用)。
	if result.RefreshPanicMode {
		status.RefreshPanicMode()
	}
	status.AppendRecommendation(result.RecommendedReplicas)
	status.AppendCorrected(result.CorrectedReplicas)
}
