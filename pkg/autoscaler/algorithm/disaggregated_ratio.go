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

package algorithm

import (
	"fmt"
	"math"
	"strconv"

	workload "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
)

// =============================================================================
// PD 跨 Role 比例约束 — 写回前的最后一道护栏
// =============================================================================
//
// 【位置】在逐 role 的推荐/修正完成后执行, 只调整 role 间的相对数量, 不改变
//   指标驱动的总体趋势。
//
// 【修复策略】扩优先(scale-up-biased): 比例越界时先抬高"不足"的一侧; 只有当抬高
//   会突破该侧 max 上界时才退而降低另一侧。理由: 宁可多分配容量, 也不要削减已被
//   指标证明需要的容量。
//
// 【scale-to-zero】两侧都为 0 时保持联动归零; 仅一侧为 0 时先把该侧播种为 1,
//   再修复比例(单侧存活的 P/D 部署无法服务, 视为非法中间态)。
// =============================================================================

// ReplicaBounds defines the inclusive replica range for a scalable unit.
type ReplicaBounds struct {
	Min int32 // 下界(含)
	Max int32 // 上界(含)
}

// EnforceRoleRatio projects replicas into the feasible region described by the
// role ratio constraint. It follows the scale-up-biased repair from the P/D
// disaggregated autoscaling proposal: raise the deficient role first, and only
// reduce the other side if raising would exceed that role's max bound.
//
// 返回 (最终副本, 是否发生比例调整, 最终比值, 错误)。constraint 为 nil 时只做
// 边界夹紧并按原值返回, adjusted=false。
func EnforceRoleRatio(replicas map[string]int32, bounds map[string]ReplicaBounds, constraint *workload.RoleRatioConstraint) (map[string]int32, bool, string, error) {
	// Work on a copy so callers can keep the metric/behavior-corrected input for
	// status reporting and tests.
	// 中文: 先拷贝并夹紧到各 role 边界; 原入参保持不变, 供 status 展示"调整前"的值。
	finalReplicas := make(map[string]int32, len(replicas))
	for role, value := range replicas {
		if b, ok := bounds[role]; ok {
			value = min(max(value, b.Min), b.Max)
		}
		finalReplicas[role] = value
	}
	if constraint == nil {
		return finalReplicas, false, "", nil
	}

	numeratorRole := constraint.NumeratorRole
	denominatorRole := constraint.DenominatorRole
	// 比例约束引用的两个 role 必须都存在, 否则无法计算。
	numerator, ok := finalReplicas[numeratorRole]
	if !ok {
		return finalReplicas, false, "", fmt.Errorf("ratio numerator role %s not found", numeratorRole)
	}
	denominator, ok := finalReplicas[denominatorRole]
	if !ok {
		return finalReplicas, false, "", fmt.Errorf("ratio denominator role %s not found", denominatorRole)
	}
	// 修复过程中用到的边界同样必须存在。
	numeratorBounds, ok := bounds[numeratorRole]
	if !ok {
		return finalReplicas, false, "", fmt.Errorf("bounds for ratio numerator role %s not found", numeratorRole)
	}
	denominatorBounds, ok := bounds[denominatorRole]
	if !ok {
		return finalReplicas, false, "", fmt.Errorf("bounds for ratio denominator role %s not found", denominatorRole)
	}

	// When both sides are zero, preserve coupled scale-to-zero and skip the ratio
	// calculation. When exactly one side is zero, seed that side to one before
	// ratio repair; a P/D deployment with only one live role cannot serve traffic.
	// 中文: 双侧归零 = 联动缩到 0, 直接返回; 单侧归零则先播种为 1(夹紧到该侧边界)。
	if numerator == 0 && denominator == 0 {
		return finalReplicas, false, "", nil
	}

	minRatio := constraint.MinRatio.AsFloat64Slow()
	maxRatio := constraint.MaxRatio.AsFloat64Slow()
	if math.IsNaN(minRatio) || math.IsNaN(maxRatio) || math.IsInf(minRatio, 0) || math.IsInf(maxRatio, 0) {
		return finalReplicas, false, "", fmt.Errorf("ratio constraint contains non-finite value")
	}

	adjusted := false
	// 单侧归零: 先播种为 1(夹紧到该侧边界), 再进入下面的比例修复。
	if numerator == 0 {
		numerator = min(max(int32(1), numeratorBounds.Min), numeratorBounds.Max)
		adjusted = true
	}
	if denominator == 0 {
		denominator = min(max(int32(1), denominatorBounds.Min), denominatorBounds.Max)
		adjusted = true
	}
	// 当前比值 = 分子 / 分母; 低于下界与高于上界分别修复。
	ratio := float64(numerator) / float64(denominator)
	switch {
	case ratio < minRatio:
		// The numerator side is deficient. Raise it first so the final result
		// preserves metric-requested capacity whenever the max bound allows it.
		// 中文: 比值过低 -> 抬分子(ceil 保证满足下界); 抬到 max 仍不够时
		// 饱和分子再压分母, 尽可能保留容量。
		raisedNumerator := ceilInt32(minRatio * float64(denominator))
		if raisedNumerator <= numeratorBounds.Max {
			numerator = max(raisedNumerator, numeratorBounds.Min)
		} else if minRatio > 0 {
			// If raising numerator is impossible, saturate it before reducing denominator so we keep as much capacity as possible.
			numerator = numeratorBounds.Max
			denominator = floorInt32(float64(numerator) / minRatio)
			denominator = min(max(denominator, denominatorBounds.Min), denominatorBounds.Max)
		}
		adjusted = true
	case ratio > maxRatio:
		if maxRatio <= 0 {
			// 上界为 0: 分子必须归零(通常在 scale-to-zero 场景出现)。
			numerator = 0
		} else {
			// The denominator side is deficient. Raise it first for the same
			// scale-up-biased reason used in the minimum-ratio branch.
			// 中文: 比值过高 -> 抬分母; 抬到 max 仍不够时饱和分母再压分子。
			raisedDenominator := ceilInt32(float64(numerator) / maxRatio)
			if raisedDenominator <= denominatorBounds.Max {
				denominator = max(raisedDenominator, denominatorBounds.Min)
			} else {
				// If denominator cannot be raised enough, saturate it before lowering numerator so we keep as much capacity as possible.
				denominator = denominatorBounds.Max
				numerator = floorInt32(maxRatio * float64(denominator))
				numerator = min(max(numerator, numeratorBounds.Min), numeratorBounds.Max)
			}
		}
		adjusted = true
	}

	// 写回前再次夹紧到各自边界, 防止修复过程越界; 分母非 0 时顺便记录最终比值。
	finalReplicas[numeratorRole] = min(max(numerator, numeratorBounds.Min), numeratorBounds.Max)
	finalReplicas[denominatorRole] = min(max(denominator, denominatorBounds.Min), denominatorBounds.Max)
	currentRatio := ""
	if finalReplicas[denominatorRole] != 0 {
		currentRatio = strconv.FormatFloat(float64(finalReplicas[numeratorRole])/float64(finalReplicas[denominatorRole]), 'f', -1, 64)
	}
	return finalReplicas, adjusted, currentRatio, nil
}

// ceilInt32 returns ceil(value) with int32 saturation.
// 中文: 向上取整并饱和到 int32 范围; NaN 返回 0。
func ceilInt32(value float64) int32 {
	if math.IsNaN(value) {
		return 0
	}
	value = math.Ceil(value)
	if value > float64(math.MaxInt32) {
		return math.MaxInt32
	}
	if value < float64(math.MinInt32) {
		return math.MinInt32
	}
	return int32(value)
}

// floorInt32 returns floor(value) with int32 saturation.
// 中文: 向下取整并饱和到 int32 范围; NaN 返回 0。
func floorInt32(value float64) int32 {
	if math.IsNaN(value) {
		return 0
	}
	value = math.Floor(value)
	if value > float64(math.MaxInt32) {
		return math.MaxInt32
	}
	if value < float64(math.MinInt32) {
		return math.MinInt32
	}
	return int32(value)
}
