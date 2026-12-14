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

package histogram

import (
	"fmt"
	"math"
	"sort"

	io_prometheus_client "github.com/prometheus/client_model/go"
)

// =============================================================================
// 直方图增量分位数 — 从 Prometheus HISTOGRAM 指标计算 SLO 延迟
// =============================================================================
//
// 【目的】伸缩决策常以"最近一个窗口的 P95 延迟"为指标。直接对累计直方图取分位数
// 会混入历史数据, 因此本包对"当前快照 - 上一拍快照"求增量桶计数, 再在增量桶上
// 做线性插值得到增量 P95。
//
// 【边界】+Inf 桶没有上界, 用前一桶上界的 2 倍近似; 桶长度不一致、计数回退
// (Pod 重启)等异常返回错误, 由调用方降级处理。
// =============================================================================

// Snapshot 是某一时刻直方图的不可变快照(累计桶计数 + 总和 + 总计数)。
type Snapshot struct {
	sum     float64  // 样本总和(用于外部展示, 分位数计算不使用)
	count   int64    // 样本总计数
	buckets []Bucket // 按上界升序排列的累计桶
}

// Bucket 是直方图的一个累计桶: 上界 le 及小于等于该上界的样本数。
type Bucket struct {
	leValue float64 // 桶上界
	count   int64   // 累计计数
}

// NewDefaultSnapshot 返回空快照, 作为"没有历史"时的增量基准。
func NewDefaultSnapshot() *Snapshot {
	return &Snapshot{
		sum:     0,
		count:   0,
		buckets: []Bucket{},
	}
}

// NewSnapshotOfHistogram 从 Prometheus 客户端模型拷贝一份快照, 并按上界排序。
func NewSnapshotOfHistogram(histogram *io_prometheus_client.Histogram) *Snapshot {
	buckets := make([]Bucket, 0, len(histogram.GetBucket()))
	for _, bucket := range histogram.GetBucket() {
		buckets = append(buckets, Bucket{bucket.GetUpperBound(), int64(bucket.GetCumulativeCount())})
	}
	sort.Slice(buckets, func(i, j int) bool {
		return buckets[i].leValue < buckets[j].leValue
	})
	return &Snapshot{
		sum:     histogram.GetSampleSum(),
		count:   int64(histogram.GetSampleCount()),
		buckets: buckets,
	}
}

// QuantileInDiff 计算 now 相对 past 的增量 P{percentile}。
//
// 步骤:
//  1. 校验入参与桶长度一致性(过去为空桶视为默认快照, 全量参与);
//  2. 用总计数差求秩 rank = ceil(diff*percentile/100), 秩 <= 0 时返回 0;
//  3. 逐桶求增量计数, 定位 rank 落入的桶并做线性插值;
//  4. +Inf 桶用 2 倍前一桶上界近似。
//
// 任一不变量被破坏(计数回退、桶不匹配)都返回错误, 由调用方决定降级。
func QuantileInDiff(percentile int32, now *Snapshot, past *Snapshot) (float64, error) {
	if percentile < 1 || percentile > 100 {
		return 0, fmt.Errorf("invalid percentile (%v invalid out of [1,100])", percentile)
	}
	if now == nil {
		return 0, fmt.Errorf("now is nil")
	}
	if past == nil {
		return 0, fmt.Errorf("past is nil")
	}
	if now.buckets == nil {
		return 0, fmt.Errorf("now.buckets is nil")
	}
	if past.buckets == nil {
		return 0, fmt.Errorf("past.buckets is nil")
	}

	totalCountDiff := now.count - past.count
	if totalCountDiff < 0 {
		// 计数回退说明直方图被重置(Pod 重启), 无法求增量。
		return 0, fmt.Errorf("invalid totalCountDiff (%v invalid out of [0, +Inf))", totalCountDiff)
	}
	if totalCountDiff == 0 {
		return 0, nil
	}

	length := len(now.buckets)
	pastBucketsIsDefault := len(past.buckets) == 0
	if !pastBucketsIsDefault && length != len(past.buckets) {
		// 桶布局变化(指标配置调整)时无法逐桶相减。
		return 0, fmt.Errorf("unmatched buckets lengths (len(now.buckets): %v, len(past.buckets): %v)", length, len(past.buckets))
	}
	// 增量样本的第 percentile 百分位的秩(向上取整, 至少 1)。
	rankFracMolecular := totalCountDiff * int64(percentile)
	rankCeil := rankFracMolecular / 100
	if rankFracMolecular%100 > 0 {
		rankCeil++
	}
	lowValue := 0.0
	lastHighRank := int64(0)
	for i := range length {
		nowBucket := now.buckets[i]
		lowRank := lastHighRank + 1
		highRank := nowBucket.count
		if !pastBucketsIsDefault {
			pastBucket := past.buckets[i]
			highRank -= pastBucket.count
		}
		if highRank < lastHighRank {
			return 0, fmt.Errorf("non-decreasing is broken")
		}
		countBucket := highRank - lowRank + 1
		highValue := nowBucket.leValue
		if math.IsInf(highValue, 1) {
			// +Inf 桶无上界, 用前一桶上界的 2 倍近似。
			highValue = lowValue * 2.0
		}
		if countBucket > 0 && rankCeil <= highRank {
			// 在 [lowValue, highValue] 区间内按秩线性插值。
			result := highValue - float64(highRank-rankCeil)*(highValue-lowValue)/float64(countBucket)
			return result, nil
		}
		lowValue = highValue
		lastHighRank = highRank
	}
	return 0, fmt.Errorf("percentile %v not found", percentile)
}
