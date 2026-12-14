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

package scheduler

import (
	"fmt"
	"slices"
	"sort"
	"time"

	"k8s.io/klog/v2"

	"github.com/volcano-sh/kthena/pkg/kthena-router/datastore"
	"github.com/volcano-sh/kthena/pkg/kthena-router/metrics"
	"github.com/volcano-sh/kthena/pkg/kthena-router/scheduler/framework"
)

// =============================================================================
// 调度器实现 — 仿照 kube-scheduler 的 Filter → Score → TopN → PostHook 管线
// =============================================================================
//
// 【与 kube-scheduler 的对应关系】
//
//   kube-scheduler              kthena-router scheduler         说明
//   ─────────────────           ──────────────────────         ────
//   PreFilter                   (无)                           无需预过滤
//   Filter                      RunFilterPlugins()             硬约束: Pod 能不能处理此请求
//   PreScore                    (无)                           无需预打分
//   Score                       RunScorePlugins()              软偏好: Pod 好不好 (加权打分)
//   NormalizeScore              (内嵌于 Score)                 各插件自行归一化到 [0,100]
//   Select                      TopNPodInfos()                 取 Top5 而非只选1个 (允许重试)
//   PostFilter                  (无)                           Filter 全部剔除时直接返回错误
//   Permit / Reserve / Bind     (无)                           无需 K8s 调度周期
//   PostBind                    RunPostHooks()                 请求成功后更新缓存状态
//
// 【Schedule() 主流程】
//   1. [syncOnFlight] 从 Redis 同步跨 router 在途计数 (仅 least-request 启用时)
//   2. RunFilterPlugins():  逐一运行 Filter 插件, 不合格的 Pod 被剔除
//   3. PD 分离检测: 若 ctx.PDGroup != nil, 分 Pod 为 decodePods + prefillPods
//   4a.[同构] RunScorePlugins() → TopNPodInfos(topN) → ctx.BestPods
//   4b.[PD分离] 对 decodePods + prefillPods 分别 RunScorePlugins() → TopN
//   5. RunPostHooks(): 请求成功后执行后处理 (如 prefix-cache 写缓存)
//
// 【同构场景】
//   Schedule() 填充 ctx.BestPods → 上层调 proxyModelEndpoint()
//
// 【PD 分离场景】
//   Schedule() 分别填充 ctx.DecodePods(Top5) 和 ctx.PrefillPods(每个 Decode 配 1 个 Prefill)
//   → 上层调 proxyToPDDisaggregated()
//
// 【打分公式】
//   总分 = Σ (plugin_score × plugin_weight)
//   plugin_score 范围 [0, 100], 权重默认 1
//   多个 Score 插件的加权总分用于 TopN 排序
// =============================================================================

const (
	// topN = 5: 从所有候选 Pod 中取加权总分最高的前 5 个 Pod
	// 选择 5 个而非 1 个是为了让上层 proxy() 函数有重试空间:
	// 如果第 1 个 Pod 代理失败,可以换第 2 个 Pod 重试,以此类推
	topN = 5
)

// SchedulerImpl 是调度器的具体实现,持有 Filter/Score/PostHook 插件列表
type SchedulerImpl struct {
	// store: DataStore,提供 Pod 列表/ModelServer 信息/PD 分组查询等
	store datastore.Store

	// filterPlugins: Filter 插件列表 — 过滤不合格的 Pod
	// 任一 Filter 返回剔除 → 该 Pod 不进入 Score 阶段
	// 已有插件: least-request (队列深度过滤), lora-affinity (适配器匹配)
	//
	// scorePlugins: Score 插件列表 (含权重) — 对通过过滤的 Pod 打分
	// 各自打分 [0,100] × 权重 → 加权总分用于 TopN 排序
	// 已有插件: least-request, least-latency, prefix-cache, kvcache-aware, gpu-usage, random
	//
	// postScheduleHooks: PostHook 插件列表 — 调度完成后执行后处理
	// 如 prefix-cache 插件在代理成功后将 prompt hash 写入缓存
	//
	// syncOnFlight: 是否在 Schedule() 开始前同步 Redis 中的在途请求计数
	// 仅当 least-request 插件启用时为 true (需要跨 router 共享计数)
	//
	// 说明: 上述插件列表现由 framework.ScheduleChain 按请求解析, 不再作为
	// SchedulerImpl 的字段持有; 此处保留各阶段职责说明。
	//
	// scorePlugin 封装 Score 插件及其权重
	// 最终权重 = plugin.Score() × weight
	// 默认权重为 1,可通过 ConfigMap 调整 (如 prefix-cache 设为 2 以优先 prefix 命中)
}

// podInfoWithValue 是 TopN 排序用的中间结构,关联 Pod 和其加权总分
type podInfoWithValue struct {
	pod   *datastore.PodInfo
	score int
}

// NewScheduler 创建并初始化调度器
// 参数:
//   - store: DataStore,提供集群状态查询
//   - routerConfig: 路由配置 (从 ConfigMap 解析),包含启用的插件列表+权重+参数
//
// 流程:
//  1. 创建插件注册表 + 注册默认插件 (least-request, prefix-cache 等)
//  2. 如果 routerConfig 为 nil,使用硬编码默认配置 (3 score + 1 filter)
//  3. 从 routerConfig 加载插件配置 (启用列表+权重+参数)
//  4. 检测 least-request 是否启用 (决定是否需要 syncOnFlight)
//  5. 实例化各插件并组装 SchedulerImpl
//
// 说明: 插件现按 SchedulerProfile 解析为 framework.ScheduleChain, 由 router
// 在每轮调度前构建并挂到 Context 上; NewScheduler 只保留 DataStore 依赖。
func NewScheduler(store datastore.Store) Scheduler {
	return &SchedulerImpl{
		store: store,
	}
}

// Schedule 是调度器的主入口 — 对应 kube-scheduler 的 Filter → Score → Select 阶段
//
//	kube-scheduler 流程:  Pod → PreFilter → Filter → PreScore → Score → NormalizeScore → Select → Bind
//	kthena-router 流程:  Pod → [syncOnFlight] → RunFilter → RunScore → TopN → (proxy成功后) RunPostHooks
//
// 同构场景: 填充 ctx.BestPods (Top5 Pod)
// PD 分离: 填充 ctx.DecodePods (Top5) + ctx.PrefillPods (每个 Decode 配 1 个 Prefill)
//
// 完整流程:
//  1. [syncOnFlight] 从 Redis 同步跨 router 在途请求计数 (仅 least-request 启用时)
//  2. RunFilterPlugins(): 逐一运行 Filter 插件,不合格 Pod 被剔除
//  3. PD 分离检测: ctx.PDGroup != nil 时走 PD 分支,否则走同构分支
//     4a. [同构] RunScorePlugins() → TopNPodInfos(topN) → ctx.BestPods
//     4b. [PD 分离]
//     - store.GetDecodePods(): 获取该 ModelServer 的所有 decode Pod
//     - RunScorePlugins(decodePods): 对 decode Pod 打分
//     - TopNPodInfos(topN): 取 Top5 decode Pod → ctx.DecodePods
//     - 对每个 Top5 decode Pod:
//     - store.GetPrefillPodsForDecodeGroup(): 查找同 PDGroup 的 prefill Pod
//     - RunScorePlugins(prefillPods): 对 prefill Pod 打分
//     - TopNPodInfos(1): 取最优 1 个 prefill Pod
//     - 校验至少有 1 对有效 (decode, prefill)
func (s *SchedulerImpl) Schedule(ctx *framework.Context, pods []*datastore.PodInfo) error {
	// 如果 least-request 插件启用,先从 Redis 同步在途请求计数
	// 这确保了跨 router 副本的全局负载视图一致
	// Rate-limited internally: 不会每次 Schedule 都调用 Redis,有内部限频
	// (该同步现由 least-request 的 PreSchedule 钩子执行)
	// The router (doLoadbalance) resolves the chain for this round and carries
	// it on the context; a missing chain means the caller skipped that step.
	chain := ctx.ScheduleChain
	if chain == nil {
		return fmt.Errorf("no schedule chain on context for ModelServer %s", ctx.ModelServerName)
	}

	// Run each plugin's pre-schedule hook before scoring.
	for _, hook := range chain.PreScheduleHooks() {
		hook.PreSchedule(ctx)
	}

	// ===== PD 分离分支 =====
	if ctx.PDGroup != nil {
		klog.V(4).Info("Using optimized PD disaggregated scheduling")

		// 从 DataStore 获取该 ModelServer 的所有 decode Pod (O(1) 查找)
		// DataStore 内部已按 PDGroup.GroupKey 分类存储
		decodePods, err := s.store.GetDecodePods(ctx.ModelServerName)
		if err != nil {
			return fmt.Errorf("failed to get decode pods: %v", err)
		}

		if len(decodePods) == 0 {
			return fmt.Errorf("no decode pod found")
		}

		// The initial pod list contains both prefill and decode roles. Filter the
		// role-specific list after retrieving it from the store so overloaded
		// decode pods cannot bypass filters in the optimized PD path.
		decodePods, err = s.RunFilterPlugins(chain.Filters(), decodePods, ctx)
		if err != nil {
			return err
		}

		var decodeCandidates []*datastore.PodInfo
		var prefillCandidates []*datastore.PodInfo
		// PD session sticky: pin a complete Prefill/Decode pair, then skip Score
		// (same as aggregated sticky). Half a pair is never preferred.
		// 1. Require both sticky names; otherwise fall through to normal scoring.
		if ctx.StickyPodName != "" && ctx.StickyPrefillPodName != "" {
			// 2. Sticky decode must still be in the filtered decode list.
			stickyDecodeIndex := slices.IndexFunc(decodePods, func(pod *datastore.PodInfo) bool {
				return pod != nil && pod.GetPodNamespacedName().Name == ctx.StickyPodName
			})
			if stickyDecodeIndex >= 0 {
				stickyDecode := decodePods[stickyDecodeIndex]
				// 3. Load prefills in the same PD group as that decode, then Filter them.
				stickyPrefillPods, stickyErr := s.store.GetPrefillPodsForDecodeGroup(
					ctx.ModelServerName, stickyDecode.GetPodNamespacedName())
				if stickyErr == nil {
					stickyPrefillPods, stickyErr = s.RunFilterPlugins(chain.Filters(), stickyPrefillPods, ctx)
				}
				// 4. Sticky prefill must still be selectable in that group.
				stickyPrefillIndex := slices.IndexFunc(stickyPrefillPods, func(pod *datastore.PodInfo) bool {
					return pod != nil && pod.GetPodNamespacedName().Name == ctx.StickyPrefillPodName
				})
				if stickyErr == nil && stickyPrefillIndex >= 0 {
					// 5. Both sides OK: pin only this pair and return (no Score, no topN fill).
					ctx.DecodePods = []*datastore.PodInfo{stickyDecode}
					ctx.PrefillPods = []*datastore.PodInfo{stickyPrefillPods[stickyPrefillIndex]}
					return nil
				}
			}
			// 6. Sticky miss (decode gone, prefill filtered, or group mismatch):
			// clear names and score new pairs normally.
			ctx.StickyPodName = ""
			ctx.StickyPrefillPodName = ""
		}

		klog.V(4).Info("Running score plugins for decode pod")
		scores := s.RunScorePlugins(chain.Scores(), decodePods, ctx)

		// 取 Top5 decode Pod
		topNDecodePods := TopNPodInfos(scores, topN)

		// 为每个 Top5 decode Pod 配对一个最优 prefill Pod
		for _, decodePod := range topNDecodePods {
			decodePodName := decodePod.GetPodNamespacedName()
			if decodePodName.Name == "" {
				continue
			}
			// 查找与 decode Pod 同 PDGroup 的 prefill Pod (O(1) 查找)
			// PDGroup.GroupKey 相同的 Pod 属于同一分组
			selectedPods, err := s.store.GetPrefillPodsForDecodeGroup(ctx.ModelServerName, decodePodName)
			if err != nil || len(selectedPods) == 0 {
				klog.V(4).InfoS("prefill pods for decode group not found", "decode instance", decodePodName, "error", err)
				continue
			}

			selectedPods, err = s.RunFilterPlugins(chain.Filters(), selectedPods, ctx)
			if err != nil {
				klog.V(4).InfoS("prefill pods were filtered out", "decode instance", decodePodName, "error", err)
				continue
			}

			klog.V(4).Info("Running score plugins for prefill pod")
			scores = s.RunScorePlugins(chain.Scores(), selectedPods, ctx)
			bestPrefillPod := TopNPodInfos(scores, 1)
			if len(bestPrefillPod) == 0 {
				klog.V(4).InfoS("no valid prefill pods after scoring, skipping",
					"decode instance", decodePodName)
				continue
			}
			decodeCandidates = append(decodeCandidates, decodePod)
			prefillCandidates = append(prefillCandidates, bestPrefillPod[0])
		}
		ctx.DecodePods = decodeCandidates
		ctx.PrefillPods = prefillCandidates
		// 至少需要 1 对有效的 (decode, prefill) 才能进行 PD 分离推理
		if len(decodeCandidates) == 0 {
			return fmt.Errorf("no valid prefill-decode pod pairs found")
		}

		return nil
	}

	// ===== 同构/PD 聚合分支 =====
	pods, err := s.RunFilterPlugins(chain.Filters(), pods, ctx)
	if err != nil {
		return err
	}

	if ctx.StickyPodName != "" {
		for _, p := range pods {
			if p.GetPodNamespacedName().Name == ctx.StickyPodName {
				// Sticky pod already passed filters; skip score plugins.
				ctx.BestPods = []*datastore.PodInfo{p}
				return nil
			}
		}
		ctx.StickyPodName = ""
	}

	klog.V(4).Info("Running score plugins for PD aggregated pod")
	scores := s.RunScorePlugins(chain.Scores(), pods, ctx)
	// 取 Top5 Pod 作为候选,供上层 proxy() 函数逐个尝试代理
	ctx.BestPods = TopNPodInfos(scores, topN)

	return nil
}

// RunFilterPlugins 逐一运行所有 Filter 插件 — 对应 kube-scheduler 的 Filter 阶段
//
//	kube-scheduler:   每个 Pod 对每个 Node 逐一调用 FilterPlugin.Filter()，返回成功/失败
//	kthena-router:    每个 Filter 插件接收完整 Pod 列表，批量过滤后返回新列表 (更高效)
//
// 过滤规则: 任一 Filter 返回的 Pod 列表不包含某 Pod → 该 Pod 被剔除
// 如果某个 Filter 把所有 Pod 都过滤掉了,直接返回错误 (避免后续无 Pod 可调度)
//
// 执行顺序: 按 filterPlugins 数组顺序 (即 ConfigMap 中的配置顺序)
// 插件间是串联关系: 前一个 Filter 的输出 = 后一个 Filter 的输入
//
// 已有 Filter 插件:
//   - least-request: 过滤掉在途等待请求 ≥ maxWaitingRequests 的 Pod (默认 10)
//   - lora-affinity: 过滤掉不支持请求中 LoRA 适配器的 Pod
func (s *SchedulerImpl) RunFilterPlugins(filters []framework.FilterPlugin, pods []*datastore.PodInfo, ctx *framework.Context) ([]*datastore.PodInfo, error) {
	for _, filterPlugin := range filters {
		// 记录插件执行耗时 (用于 Prometheus 指标)
		startTime := time.Now()
		pods = filterPlugin.Filter(ctx, pods)
		duration := time.Since(startTime)

		// 写入调度器插件延迟指标
		if ctx.MetricsRecorder != nil {
			ctx.MetricsRecorder.RecordSchedulerPluginDuration(filterPlugin.Name(), metrics.PluginTypeFilter, duration)
		}

		// 全部被过滤掉 → 返回错误,避免无 Pod 可用
		if len(pods) == 0 {
			return nil, fmt.Errorf("pods have all been filtered out by %q", filterPlugin.Name())
		}
	}

	return pods, nil
}

// RunScorePlugins 逐一运行所有 Score 插件 — 对应 kube-scheduler 的 Score + NormalizeScore 阶段
//
//	kube-scheduler:   ScorePlugin.Score() → NormalizeScore() → × weight → 加权总分
//	kthena-router:    ScorePlugin.Score() (已含归一化到 [0,100]) → × weight → 加权总分
//
// 打分公式:
//
//	总分[pod] = Σ (plugin.Score(ctx, pods)[pod] × plugin.Weight)
//
// 每个插件的 Score() 方法返回 map[*PodInfo]int,值范围 [0, 100]:
//
//	0 = 最差 (如 Pod 队列已满)
//	100 = 最优 (如 prefix cache 100% 命中)
//
// 权重 (Weight) 默认为 1,可通过 ConfigMap 调整:
//
//	如 "prefix-cache": 2 表示 prefix-cache 插件的分数权重翻倍
//
// 已有 Score 插件:
//   - least-request: 按 Pod 在途请求数打分,越少分越高
//   - least-latency: 按 TTFT/TPOT 加权延迟打分,越低分越高
//   - prefix-cache: 按 prefix hash 匹配 KV Cache 块数打分,命中越多分越高
//   - kvcache-aware: 按 KV Cache 利用率打分
//   - gpu-usage: 按 GPU 利用率打分
//   - random: 随机打分 (用于测试)
func (s *SchedulerImpl) RunScorePlugins(scores []framework.WeightedScorePlugin, pods []*datastore.PodInfo, ctx *framework.Context) map[*datastore.PodInfo]int {
	res := make(map[*datastore.PodInfo]int, len(pods))
	for _, pod := range pods {
		res[pod] = 0
	}
	// Checked once: V(4) arguments are boxed before klog can discard them
	logScores := klog.V(4).Enabled()
	for _, scorePlugin := range scores {
		// 记录插件执行耗时
		startTime := time.Now()
		scores := scorePlugin.Plugin.Score(ctx, pods)
		duration := time.Since(startTime)

		// 写入调度器插件延迟指标
		if ctx.MetricsRecorder != nil {
			ctx.MetricsRecorder.RecordSchedulerPluginDuration(scorePlugin.Plugin.Name(), metrics.PluginTypeScore, duration)
		}

		if logScores {
			klog.Infof("ScorePlugin: %s", scorePlugin.Plugin.Name())
		}
		// 将各插件打分 × 权重 累加到总分
		for k, v := range scores {
			if logScores {
				if podName := k.GetPodNamespacedName(); podName.Name != "" {
					klog.Infof("Pod: %s/%s, Score: %d", podName.Namespace, podName.Name, v)
				}
			}
			if _, ok := res[k]; !ok {
				// 首次出现 (不在候选列表) 的 Pod 跳过, 不参与加权
				continue
			}
			// 已有: 累加加权分
			res[k] += v * scorePlugin.Weight
		}
	}

	// 日志输出最终加权总分 (用于调试)
	if logScores {
		klog.Info("Final Pod Scores:")
		for k, v := range res {
			if podName := k.GetPodNamespacedName(); podName.Name != "" {
				klog.Infof("  Pod: %s/%s, Final Score: %d", podName.Namespace, podName.Name, v)
			}
		}
	}

	return res
}

// RunPostHooks 在调度完成后执行所有 PostScheduleHook — 对应 kube-scheduler 的 PostBind 阶段
//
//	kube-scheduler:   Pod 绑定到 Node 后 → PostBind() (如更新缓存)
//	kthena-router:    请求代理成功后 → PostSchedule() (如 prefix-cache 写入 LRU 缓存)
//
// 参数 index 是本次代理在 TopN 列表中的索引,用于定位当前使用的 Pod
// 已有 PostHook: prefix-cache (将 prompt hash 写入缓存,加速同 session 后续请求)
func (s *SchedulerImpl) RunPostHooks(ctx *framework.Context, index int) {
	// Reuse the chain resolved in Schedule (carried on the context).
	chain := ctx.ScheduleChain
	if chain == nil {
		klog.Errorf("ModelServer %s: no schedule chain on context, skipping post hooks", ctx.ModelServerName)
		return
	}
	for _, hook := range chain.PostScheduleHooks() {
		hook.PostSchedule(ctx, index)
	}
}

// TopNPodInfos 从 Pod→分数 映射中取加权总分最高的前 N 个 Pod — 对应 kube-scheduler 的 Select 阶段
//
//	kube-scheduler:   只选 1 个最优 Node (通过 PrioritySort 排序)
//	kthena-router:    取 Top5 Pod (允许重试，第1个失败可换第2个)
//
// 用于 Schedule() 的最后一步: 将所有 Score 插件的加权总分排序后取 Top5
// 排序规则: 分数降序 (score 越高 = 越优)
func TopNPodInfos(m map[*datastore.PodInfo]int, n int) []*datastore.PodInfo {
	// One entry per scored pod, so the length is known before the loop
	list := make([]podInfoWithValue, 0, len(m))
	for k, v := range m {
		list = append(list, podInfoWithValue{pod: k, score: v})
	}

	sort.Slice(list, func(i, j int) bool {
		return list[i].score > list[j].score
	})

	// Clamp first, make() panics on a negative capacity
	if n > len(list) {
		n = len(list)
	}
	if n < 0 {
		n = 0
	}
	res := make([]*datastore.PodInfo, 0, n)
	for i := 0; i < n; i++ {
		res = append(res, list[i].pod)
	}

	return res
}
