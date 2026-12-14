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

package datastructure

import (
	"github.com/gammazero/deque"
	"github.com/volcano-sh/kthena/pkg/autoscaler/util"
)

// =============================================================================
// 伸缩算法使用的三种滑动窗口
// =============================================================================
//
// 【RmqRecordSlidingWindow】带时间戳的单调队列, 维护"新鲜窗口内最优值"(最大/最小),
//   摊还 O(1) 读写。用于推荐阶段的防抖: 记住近期推荐过的最优值, 收敛过慢的伸缩被抑制。
//
// 【RmqLineChartSlidingWindow】折线图式窗口, 与 Record 版的区别是"延迟一拍":
//   Append 的是一拍的样本, 但计算最优值时会额外混入上一拍样本(driftingValue)。
//   用于修正阶段的速率限制 —— 必须拿"过去"的样本做约束, 否则本轮的速率限制会
//   约束到本轮推荐值自身, 永远不生效。
//
// 【SnapshotSlidingWindow】保留最近一段时间的原始快照(如直方图), 用于
//   QuantileInDiff 计算增量分位数; 窗口外的旧快照被淘汰。
//
// 所有窗口都按毫秒时间戳判断新鲜度, 时间源可注入以便测试。
// =============================================================================

type snapshotRecord[T any] struct {
	timestamp int64 // 记录时刻(毫秒)
	value     T     // 样本值
}

// Number 是窗口支持的数值类型约束。
type Number interface {
	int | uint | int8 | uint8 | int16 | uint16 | int32 | uint32 | int64 | uint64 | float32 | float64
}

// isFresh 判断快照是否仍在新鲜期内: 快照时间 + 新鲜时长 >= 当前时间。
func isFresh(freshMilliseconds int64, currentTimestamp int64, snapshotTimestamp int64) bool {
	return snapshotTimestamp+freshMilliseconds >= currentTimestamp
}

// RmqRecordSlidingWindow 是单调队列实现的记录窗口, 维护窗口内最优值(最大或最小)。
type RmqRecordSlidingWindow[T Number] struct {
	pool                deque.Deque[snapshotRecord[T]] // 单调队列: 从队首到队尾按"变差"排列
	freshMilliseconds   int64                          // 新鲜期(毫秒), 0 表示窗口关闭
	isBetter            func(me T, other T) bool       // 比较器: 最大窗口为 >, 最小窗口为 <
	getCurrentTimestamp func() int64                   // 时间源, 测试可注入
}

// NewMaximumRecordSlidingWindow 创建维护最大值的记录窗口(缩容防抖)。
func NewMaximumRecordSlidingWindow[T Number](freshMilliseconds int64) *RmqRecordSlidingWindow[T] {
	return &RmqRecordSlidingWindow[T]{
		pool:              deque.Deque[snapshotRecord[T]]{},
		freshMilliseconds: freshMilliseconds,
		isBetter: func(me T, other T) bool {
			return me > other
		},
		getCurrentTimestamp: util.GetCurrentTimestamp,
	}
}

// NewMinimumRecordSlidingWindow 创建维护最小值的记录窗口(扩容防抖)。
func NewMinimumRecordSlidingWindow[T Number](freshMilliseconds int64) *RmqRecordSlidingWindow[T] {
	return &RmqRecordSlidingWindow[T]{
		pool:              deque.Deque[snapshotRecord[T]]{},
		freshMilliseconds: freshMilliseconds,
		isBetter: func(me T, other T) bool {
			return me < other
		},
		getCurrentTimestamp: util.GetCurrentTimestamp,
	}
}

// expire 从队首淘汰过期样本(队首最旧)。
func (window *RmqRecordSlidingWindow[T]) expire(currentTimestamp int64) {
	for window.pool.Len() > 0 {
		if isFresh(window.freshMilliseconds, currentTimestamp, window.pool.Front().timestamp) {
			break
		}
		window.pool.PopFront()
	}
}

// Append 追加样本: 先淘汰过期项, 再从队尾弹出被新样本支配的旧样本, 保持单调性。
func (window *RmqRecordSlidingWindow[T]) Append(value T) {
	currentTimestamp := window.getCurrentTimestamp()
	window.expire(currentTimestamp)
	for window.pool.Len() > 0 {
		if window.isBetter(window.pool.Back().value, value) {
			break
		}
		window.pool.PopBack()
	}
	window.pool.PushBack(snapshotRecord[T]{currentTimestamp, value})
}

// GetBest 返回窗口内最优值; 窗口关闭(freshMilliseconds=0)或为空时 ok=false。
func (window *RmqRecordSlidingWindow[T]) GetBest() (value T, ok bool) {
	currentTimestamp := window.getCurrentTimestamp()
	window.expire(currentTimestamp)
	if window.pool.Len() == 0 || window.freshMilliseconds == 0 {
		return value, false
	}
	return window.pool.Front().value, true
}

// RmqLineChartSlidingWindow 是"延迟一拍"的单调窗口: Append 只把样本暂存为
// driftingValue, 真正的入队发生在下一次 Append 时。这样本轮 GetBest 看到的
// 永远是上一拍及更早的样本, 速率限制才不会约束到本轮推荐值自身。
type RmqLineChartSlidingWindow[T Number] struct {
	pool                    deque.Deque[snapshotRecord[T]] // 单调队列(不含最新一拍)
	freshMilliseconds       int64                          // 新鲜期(毫秒), 0 表示窗口关闭
	driftingValue           T                              // 最近一拍样本(尚未入队)
	driftTimestamp          int64                          // 最近一拍样本的时间戳
	maxDriftingMilliseconds int64                          // 漂移样本的最长保留期(= 2 倍新鲜期)
	isBetter                func(me T, other T) bool       // 比较器: 最大窗口为 >, 最小窗口为 <
	getCurrentTimestamp     func() int64                   // 时间源, 测试可注入
}

// NewMaximumLineChartSlidingWindow 创建维护最大值的折线窗口(缩容速率限制)。
func NewMaximumLineChartSlidingWindow[T Number](freshMilliseconds int64) *RmqLineChartSlidingWindow[T] {
	var driftingValue T
	return &RmqLineChartSlidingWindow[T]{
		pool:                    deque.Deque[snapshotRecord[T]]{},
		freshMilliseconds:       freshMilliseconds,
		driftingValue:           driftingValue,
		driftTimestamp:          0,
		maxDriftingMilliseconds: freshMilliseconds * 2,
		isBetter: func(me T, other T) bool {
			return me > other
		},
		getCurrentTimestamp: util.GetCurrentTimestamp,
	}
}

// NewMinimumLineChartSlidingWindow 创建维护最小值的折线窗口(扩容速率限制)。
func NewMinimumLineChartSlidingWindow[T Number](freshMilliseconds int64) *RmqLineChartSlidingWindow[T] {
	var driftingValue T
	return &RmqLineChartSlidingWindow[T]{
		pool:                    deque.Deque[snapshotRecord[T]]{},
		freshMilliseconds:       freshMilliseconds,
		driftingValue:           driftingValue,
		driftTimestamp:          0,
		maxDriftingMilliseconds: freshMilliseconds * 2,
		isBetter: func(me T, other T) bool {
			return me < other
		},
		getCurrentTimestamp: util.GetCurrentTimestamp,
	}
}

// expire 淘汰过期样本; 漂移样本超过最长保留期时一并清除。
func (window *RmqLineChartSlidingWindow[T]) expire(currentTimestamp int64) {
	for window.pool.Len() > 0 {
		if isFresh(window.freshMilliseconds, currentTimestamp, window.pool.Front().timestamp) {
			break
		}
		window.pool.PopFront()
	}
	if !isFresh(window.maxDriftingMilliseconds, currentTimestamp, window.driftTimestamp) {
		window.driftTimestamp = 0
	}
}

// Append 先把"上一拍"样本(driftingValue)按单调性入队, 再把当前样本暂存为新的
// driftingValue。因此队列里永远比调用方看到的晚一拍。
func (window *RmqLineChartSlidingWindow[T]) Append(value T) {
	currentTimestamp := window.getCurrentTimestamp()
	window.expire(currentTimestamp)
	if window.driftTimestamp > 0 {
		for window.pool.Len() > 0 {
			if window.isBetter(window.pool.Back().value, window.driftingValue) {
				break
			}
			window.pool.PopBack()
		}
		window.pool.PushBack(snapshotRecord[T]{currentTimestamp, window.driftingValue})
	}
	window.driftingValue = value
	window.driftTimestamp = currentTimestamp
}

// GetBest 在"当前值、漂移样本、队首最优历史"三者中取最优; 窗口关闭时 ok=false。
func (window *RmqLineChartSlidingWindow[T]) GetBest(currentValue T) (value T, ok bool) {
	if window.freshMilliseconds == 0 {
		return value, false
	}
	currentTimestamp := window.getCurrentTimestamp()
	window.expire(currentTimestamp)
	value = currentValue
	if window.driftTimestamp > 0 {
		if window.isBetter(window.driftingValue, value) {
			value = window.driftingValue
		}
	}
	if window.pool.Len() > 0 {
		frontValue := window.pool.Front().value
		if window.isBetter(frontValue, value) {
			value = frontValue
		}
	}
	return value, true
}

// SnapshotSlidingWindow 保留最近一段时间的原始快照(如直方图), 供增量分位数计算。
type SnapshotSlidingWindow[T any] struct {
	pool                deque.Deque[snapshotRecord[T]] // 按时间排列的快照
	freshMilliseconds   int64                          // 新鲜期(毫秒), 0 表示窗口关闭
	expireMilliseconds  int64                          // 过期期(毫秒), 超过即淘汰
	getCurrentTimestamp func() int64                   // 时间源, 测试可注入
}

// NewSnapshotSlidingWindow 创建快照窗口; fresh 用于判定"新鲜", expire 用于彻底淘汰。
func NewSnapshotSlidingWindow[T any](freshMilliseconds int64, expireMilliseconds int64) *SnapshotSlidingWindow[T] {
	return &SnapshotSlidingWindow[T]{
		pool:                deque.Deque[snapshotRecord[T]]{},
		freshMilliseconds:   freshMilliseconds,
		expireMilliseconds:  expireMilliseconds,
		getCurrentTimestamp: util.GetCurrentTimestamp,
	}
}

// expire 先按过期期淘汰旧快照, 再保证至少保留一个"非新鲜"快照作为上一拍基准。
func (window *SnapshotSlidingWindow[T]) expire(currentTimestamp int64) {
	for window.pool.Len() > 0 {
		if isFresh(window.expireMilliseconds, currentTimestamp, window.pool.Front().timestamp) {
			break
		}
		window.pool.PopFront()
	}
	for window.pool.Len() > 1 {
		if isFresh(window.freshMilliseconds, currentTimestamp, window.pool.At(1).timestamp) {
			break
		}
		window.pool.PopFront()
	}
}

// Append 追加一份快照(时间戳取当前时间)。
func (window *SnapshotSlidingWindow[T]) Append(value T) {
	currentTimestamp := window.getCurrentTimestamp()
	window.expire(currentTimestamp)
	window.pool.PushBack(snapshotRecord[T]{currentTimestamp, value})
}

// GetLastUnfreshSnapshot 返回最近一份"已不新鲜"的快照(即上一拍基准);
// 若最新快照仍新鲜或窗口为空则 ok=false。
func (window *SnapshotSlidingWindow[T]) GetLastUnfreshSnapshot() (value T, ok bool) {
	if window.freshMilliseconds == 0 {
		return value, false
	}
	currentTimestamp := window.getCurrentTimestamp()
	window.expire(currentTimestamp)
	if window.pool.Len() == 0 {
		return value, false
	}
	front := window.pool.Front()
	if isFresh(window.freshMilliseconds, currentTimestamp, front.timestamp) {
		return value, false
	}
	return front.value, true
}
