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

/*
KV Cache Aware Plugin

The KV Cache Aware Plugin is a scoring plugin for the Kthena router scheduler that implements
intelligent pod scheduling based on KV cache hit potential using token-level block matching
with Redis-based distributed coordination.

For detailed design documentation, architecture overview, and implementation details,
see: docs/proposal/kvcache-aware-plugin-design.md

=============================================================================
中文说明 — kvcache-aware 插件设计
=============================================================================

【与 prefix-cache 的区别】
  维度        prefix-cache              kvcache-aware
  ──────      ──────────────            ──────────────────
  匹配粒度    字节级 (prompt 切 64 字节块)  token 级 (tokenize 后切 16 token 块)
  哈希算法    xxhash 滚动哈希链          SHA-256 独立块哈希
  缓存存储    本地 LRU (单 router 副本)   Redis (跨 router 副本共享)
  代价        极轻 (无网络/无 tokenize)   较重 (需远程 tokenize + Redis 查询)
  精度        粗 (字节相同≠token 相同)     精 (token 相同=KV cache 真命中)

  两者并存: prefix-cache 轻量兜底, kvcache-aware 精确但重 — 权重可配。

【Score 主流程】
  1. tokenize: 调用远程 Pod 的 /tokenize 端点, 把 prompt 转 token 序列
     (vllm 端口 8000, sglang 端口 30000, 按 Pod 引擎类型选)
  2. 分块哈希: tokens 按 blockSize(默认16) 切块, 每块算 SHA-256 取 63 位正整数
     最多 maxBlocksToMatch(默认128) 块
  3. Redis 查询: 用 pipeline 批量查每个块哈希 → 哪些 Pod 缓存了该块
     key: "matrix:kv:block:{model}@{hash}", field: "pod-name.namespace", value: 时间戳
  4. 前缀匹配: 从第 0 块开始, 要求 Pod 连续命中前缀块 — 任一块断链则该 Pod 出局
     (与 prefix-cache 同理: 命中第 k 块保证前 k 块都命中)
  5. 打分: score = 连续命中块数 / 总块数 × 100

【GC 机制】
  Redis 字段记录的是 Pod 最后缓存该块的时间戳。startGC 起一个后台 goroutine,
  每小时 SCAN 一批 key, 删除超过 kvCacheFieldFreshDuration(24h) 未更新的 field。
  原因: Pod 重启/下线后其缓存失效, 旧 field 会污染匹配结果, 必须定期清理。

=============================================================================
*/

package plugins

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/volcano-sh/kthena/pkg/kthena-router/datastore"
	"github.com/volcano-sh/kthena/pkg/kthena-router/metrics"
	"github.com/volcano-sh/kthena/pkg/kthena-router/scheduler/framework"
	"k8s.io/klog/v2"

	"github.com/volcano-sh/kthena/pkg/kthena-router/scheduler/plugins/tokenization"
	"github.com/volcano-sh/kthena/pkg/kthena-router/utils"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/yaml"
)

const (
	// KVCacheAwarePluginName is the name identifier for the KV cache scoring plugin
	KVCacheAwarePluginName = "kvcache-aware"

	// kvCacheKeyPrefix is the Redis key prefix for storing token block mappings
	// Redis key format: "matrix:kv:block:{model}@{hash}"
	// Example: "matrix:kv:block:deepseek-ai/DeepSeek-R1-Distill-Qwen-7B@12345678901234567890"
	kvCacheKeyPrefix = "matrix:kv:block:"

	// defaultBlockSizeToHash is the default number of tokens per block for hashing
	// Each token sequence is divided into blocks of this size before generating hashes
	defaultBlockSizeToHash = 16

	// defaultMaxBlocksToMatch is the default maximum number of blocks to process for scoring
	// Limits the number of blocks to prevent excessive Redis queries and processing time
	defaultMaxBlocksToMatch = 128

	// defaultVLLMTokenizerPort is the upstream-default port for the vLLM
	defaultVLLMTokenizerPort = 8000

	// defaultSGLangTokenizerPort is the upstream-default port for sglang
	defaultSGLangTokenizerPort = 30000

	// defaultTensorRTLLMTokenizerPort is the upstream-default port for
	// trtllm-serve OpenAI server (render endpoints share the same port).
	defaultTensorRTLLMTokenizerPort = 8000
	maxTokenizerPort                = 65535

	// kvCacheFieldFreshDuration is how long a field whose owner is gone from
	// the pod store is kept before it is dropped: a transient gap in the store
	// must not delete a live pod's cache. Fields of live pods are never dropped
	// by age alone, see staleOwnership.
	kvCacheFieldFreshDuration = 24 * time.Hour

	kvCacheGCInterval = time.Hour
	kvCacheGCScanSize = int64(100)

	// kvCacheIndexModeRedis queries the Redis block matrix written by runtime
	// sidecars (default). kvCacheIndexModeMemory serves scores from an in-memory
	// index fed by KV events that runtime sidecars stream to this router.
	kvCacheIndexModeRedis  = "redis"
	kvCacheIndexModeMemory = "memory"
)

type KVCacheAwareArgs struct {
	BlockSizeToHash  int `yaml:"blockSizeToHash,omitempty"`
	MaxBlocksToMatch int `yaml:"maxBlocksToMatch,omitempty"`
	// VLLMTokenizerPort overrides the default vLLM tokenizer port (8000).
	VLLMTokenizerPort int `yaml:"vllmTokenizerPort,omitempty"`
	// SGLangTokenizerPort overrides the default SGLang tokenizer port (30000).
	SGLangTokenizerPort int `yaml:"sglangTokenizerPort,omitempty"`
	// TensorRTLLMTokenizerPort overrides the default TensorRT-LLM tokenizer
	// port (8000, trtllm-serve render endpoints).
	TensorRTLLMTokenizerPort int `yaml:"tensorrtllmTokenizerPort,omitempty"`
	// IndexMode selects the coordination backend: "redis" (default) or "memory".
	IndexMode string `yaml:"indexMode,omitempty"`
	// RuntimePort is the port of the runtime sidecar the router streams KV
	// events from (memory mode only, default 9000).
	RuntimePort int `yaml:"runtimePort,omitempty"`
	// MaxBlocksPerPod caps how many blocks a single pod may hold in the
	// in-memory index across all models; at the cap, the pod's oldest blocks
	// are evicted to store new ones (memory mode only, default 1048576).
	MaxBlocksPerPod int `yaml:"maxBlocksPerPod,omitempty"`
	// TokenizerService configures the optional dedicated tokenizer service.
	TokenizerService *TokenizerServiceArgs `yaml:"tokenizerService,omitempty"`
}

// TokenizerServiceArgs configures the dedicated tokenizer service used for
// prompt tokenization instead of the backend inference engines.
type TokenizerServiceArgs struct {
	// Enabled turns on the dedicated tokenizer service. Default: false.
	Enabled bool `yaml:"enabled,omitempty"`
	// Endpoint is the base URL of the tokenizer service, e.g.
	// "http://127.0.0.1:8100" for the sidecar deployment or
	// "http://kthena-tokenizer.kthena-system.svc:8100" for standalone.
	Endpoint string `yaml:"endpoint,omitempty"`
	// FallbackToEngine falls back to engine-side tokenization when the
	// tokenizer service fails. Default: true.
	FallbackToEngine *bool `yaml:"fallbackToEngine,omitempty"`
}

type KVCacheAware struct {
	name             string
	maxBlocksToMatch int
	keyPrefix        string
	indexMode        string
	redisClient      *redis.Client
	memoryIndex      *KVBlockMemoryIndex
	buildCtx         BuildContext
	processor        *TokenBlockProcessor
	tokenizerManager *tokenization.TokenizerManager
	// modeStop tears down the memory mode's background workers (KV event
	// subscriber + index GC) and the pod-event callback when the plugin is
	// closed. Redis mode uses the process-wide RedisGC instead.
	modeStop func()
	// breaker is this chain's own redis circuit breaker: whether a query
	// succeeds depends on this chain's query size, so availability is tracked
	// per chain, not on the shared RedisGC.
	breaker redisBreaker
}

var _ framework.ScorePlugin = &KVCacheAware{}

type TokenBlockProcessor struct {
	blockSize int
}

// KVCacheAwareBlock represents a token block for Redis storage
type KVCacheAwareBlock struct {
	ModelName string // Model name (e.g., "deepseek-ai/DeepSeek-R1-Distill-Qwen-7B")
	ChunkHash uint64 // SHA-256 hash of the token block
}

// String generates the Redis key for this token block
// Format: "{prefix}{model}@{hash}"
// Example: "matrix:kv:block:deepseek-ai/DeepSeek-R1-Distill-Qwen-7B@12345678901234567890"
//
// The resulting Redis hash structure:
//
//	Key: "matrix:kv:block:deepseek-ai/DeepSeek-R1-Distill-Qwen-7B@12345678901234567890"
//	Fields: {
//	  "pod-name-1.namespace": "1703123456",
//	  "pod-name-2.namespace": "1703123789"
//	}
func (b KVCacheAwareBlock) String(prefix string) string {
	return fmt.Sprintf("%s%s@%d", prefix, b.ModelName, b.ChunkHash)
}

func NewKVCacheAware(buildCtx BuildContext) (*KVCacheAware, error) {
	klog.Infof("KVCacheAware: initializing plugin, raw args length=%d", len(buildCtx.Args.Raw))

	var args KVCacheAwareArgs
	if len(buildCtx.Args.Raw) > 0 {
		if err := yaml.Unmarshal(buildCtx.Args.Raw, &args); err != nil {
			klog.Warningf("Failed to unmarshal KVCacheAwareArgs: %v", err)
		}
	}

	blockSizeToHash := args.BlockSizeToHash
	if blockSizeToHash <= 0 {
		blockSizeToHash = defaultBlockSizeToHash
	}
	maxBlocksToMatch := args.MaxBlocksToMatch
	if maxBlocksToMatch <= 0 {
		maxBlocksToMatch = defaultMaxBlocksToMatch
	}
	indexMode, err := normalizeIndexMode(args.IndexMode)
	if err != nil {
		return nil, err
	}

	vllmPort := normalizeTokenizerPort(tokenization.EngineVLLM, args.VLLMTokenizerPort, defaultVLLMTokenizerPort)
	sglangPort := normalizeTokenizerPort(tokenization.EngineSGLang, args.SGLangTokenizerPort, defaultSGLangTokenizerPort)
	trtllmPort := normalizeTokenizerPort(tokenization.EngineTensorRTLLM, args.TensorRTLLMTokenizerPort, defaultTensorRTLLMTokenizerPort)

	klog.Infof("KVCacheAware: config indexMode=%s, blockSizeToHash=%d, maxBlocksToMatch=%d, vllmTokenizerPort=%d, sglangTokenizerPort=%d, tensorrtllmTokenizerPort=%d",
		indexMode, blockSizeToHash, maxBlocksToMatch, vllmPort, sglangPort, trtllmPort)

	managerConfig := tokenization.TokenizerManagerConfig{
		EndpointPorts: map[string]int{
			tokenization.EngineVLLM:        vllmPort,
			tokenization.EngineSGLang:      sglangPort,
			tokenization.EngineTensorRTLLM: trtllmPort,
		},
		Service: normalizeTokenizerServiceArgs(args.TokenizerService),
	}
	manager := tokenization.NewTokenizerManager(managerConfig)

	plugin := &KVCacheAware{
		name:             KVCacheAwarePluginName,
		maxBlocksToMatch: maxBlocksToMatch,
		indexMode:        indexMode,
		buildCtx:         buildCtx,
		keyPrefix:        kvCacheKeyPrefix,
		processor:        &TokenBlockProcessor{blockSize: blockSizeToHash},
		tokenizerManager: manager,
	}

	if indexMode == kvCacheIndexModeMemory {
		plugin.memoryIndex = NewKVBlockMemoryIndex(args.MaxBlocksPerPod)
		if err := plugin.startMemoryMode(buildCtx.Store, args); err != nil {
			return nil, err
		}
		return plugin, nil
	}

	plugin.redisClient = utils.NewRedisClient()
	// The block-index GC is process-wide: started once, shared by all chains.
	runSharedRedisGC(buildCtx.Store, plugin.keyPrefix)
	return plugin, nil
}

func normalizeIndexMode(mode string) (string, error) {
	switch mode {
	case "", kvCacheIndexModeRedis:
		return kvCacheIndexModeRedis, nil
	case kvCacheIndexModeMemory:
		return kvCacheIndexModeMemory, nil
	default:
		return "", fmt.Errorf("invalid indexMode %q, must be %q or %q",
			mode, kvCacheIndexModeRedis, kvCacheIndexModeMemory)
	}
}

// startMemoryMode starts streaming KV events from the runtime sidecars and the
// in-memory index GC.
func (t *KVCacheAware) startMemoryMode(store datastore.Store, args KVCacheAwareArgs) error {
	if store == nil {
		return fmt.Errorf("memory mode requires a datastore to find runtime sidecars")
	}
	runtimePort := args.RuntimePort
	if runtimePort == 0 {
		runtimePort = defaultRuntimePort
	} else if runtimePort < 1 || runtimePort > maxTokenizerPort {
		return fmt.Errorf("invalid runtimePort %d, must be within [1, %d]", runtimePort, maxTokenizerPort)
	}

	// Profile chains register with a per-chain router id so a rebuilt chain
	// never kicks the streams of the draining old chain.
	routerID := routerInstanceID()
	if !t.buildCtx.IsGlobal() {
		routerID = routerChainInstanceID(t.buildCtx.Profile)
	}
	subscriber := newKVEventSubscriber(store, t.memoryIndex, t.buildCtx.Profile, routerID, runtimePort)
	ctx, cancel := context.WithCancel(context.Background())
	// Wake on Pod lifecycle and ModelServer changes (pod membership and
	// SchedulerProfile references) instead of waiting for the resync.
	unregisterPod := store.RegisterCallback("Pod", subscriber.onStoreEvent)
	unregisterModelServer := store.RegisterCallback("ModelServer", subscriber.onStoreEvent)
	go subscriber.run(ctx)
	go t.memoryIndex.runGC(ctx, kvCacheGCInterval, func() map[string]int64 { return liveOwners(store) })
	t.modeStop = func() {
		cancel()
		unregisterPod()
		unregisterModelServer()
	}
	klog.Infof("KVCacheAware: memory mode active, routerID=%s, runtimePort=%d, maxBlocksPerPod=%d",
		routerID, runtimePort, t.memoryIndex.maxBlocksPerOwner)
	return nil
}

func normalizeTokenizerPort(engine string, configuredPort, defaultPort int) int {
	if configuredPort >= 1 && configuredPort <= maxTokenizerPort {
		return configuredPort
	}
	if configuredPort != 0 {
		klog.Warningf("KVCacheAware: invalid %s tokenizer port %d, using default %d", engine, configuredPort, defaultPort)
	}
	return defaultPort
}

// normalizeTokenizerServiceArgs validates the tokenizer service plugin args and
// converts them to the tokenization package config. The feature is disabled by
// default; fallback to engine tokenization defaults to true.
func normalizeTokenizerServiceArgs(args *TokenizerServiceArgs) tokenization.TokenizerServiceConfig {
	if args == nil || !args.Enabled {
		return tokenization.TokenizerServiceConfig{}
	}
	if args.Endpoint == "" {
		klog.Warningf("KVCacheAware: tokenizerService.enabled is true but endpoint is empty, disabling tokenizer service")
		return tokenization.TokenizerServiceConfig{}
	}
	fallback := true
	if args.FallbackToEngine != nil {
		fallback = *args.FallbackToEngine
	}
	klog.Infof("KVCacheAware: tokenizer service enabled, endpoint=%s, fallbackToEngine=%v", args.Endpoint, fallback)
	return tokenization.TokenizerServiceConfig{
		Enabled:          true,
		Endpoint:         args.Endpoint,
		FallbackToEngine: fallback,
	}
}

func (t *KVCacheAware) Name() string {
	return t.name
}

// normalizeAndTokenizePrompt 把 prompt 文本 tokenize 成 token 序列。
//
// 【token 是怎么来的 — 完整链路】
//   本函数 → tokenizerManager.TokenizePrompt(model, prompt, pods)
//         → 从候选 pods 里随机选一个可用 Pod (避免单 Pod 压力)
//         → 按 Pod 的推理引擎类型(vllm/sglang)选对应 adapter
//         → HTTP POST 到该 Pod 的 /tokenize 端点:
//             vllm:   http://{podIP}:8000/tokenize   (defaultVLLMTokenizerPort)
//             sglang: http://{podIP}:30000/tokenize  (defaultSGLangTokenizerPort)
//         → 请求体: {"model": model, "prompt": prompt文本}
//         → 响应体: {"tokens": [token_id1, token_id2, ...]} (uint32 序列)
//         → 返回 []uint32
//
//   为什么用远程 tokenize 而非本地分词器:
//     本地需为每个模型加载 tokenizer 文件(几百MB), 多模型时内存爆炸;
//     推理 Pod 本就有 tokenizer, 复用其 /tokenize 端点零成本、且与引擎实际分词一致。
//   代价: 一次 HTTP 往返 (~ms 级), 有 retry(见 tokenization/remote_client.go)。

// Close stops the active mode's background workers, unregisters the pod
// event callback, and closes the Redis client if one was created. In-flight
// requests keep working against the index; it just stops receiving updates.
// Runs only after the chain's in-flight count has drained.
func (t *KVCacheAware) Close() error {
	if t.modeStop != nil {
		t.modeStop()
		t.modeStop = nil
		klog.V(2).Infof("KVCacheAware: stopped %s mode workers", t.indexMode)
	}
	if t.redisClient != nil {
		// Tolerate ErrClosed so Close stays idempotent.
		if err := t.redisClient.Close(); err != nil && !errors.Is(err, redis.ErrClosed) {
			return err
		}
	}
	return nil
}

func (t *KVCacheAware) normalizeAndTokenizePrompt(ctx *framework.Context, pods []*datastore.PodInfo) ([]uint32, error) {
	if t.tokenizerManager == nil {
		return nil, fmt.Errorf("tokenizer manager not available")
	}
	// 真正的 tokenize 发生在这行: 远程调用某个候选 Pod 的 /tokenize
	return t.tokenizerManager.TokenizePrompt(ctx.UpstreamModel, ctx.Prompt, pods)
}

func (t *KVCacheAware) renderPrompt(ctx *framework.Context, pods []*datastore.PodInfo) ([]uint32, []tokenization.MultiModalPlaceholder, error) {
	if t.tokenizerManager == nil {
		return nil, nil, fmt.Errorf("tokenizer manager not available")
	}
	requestCtx := ctx.RequestContext
	if requestCtx == nil {
		requestCtx = context.Background()
	}
	result, err := t.tokenizerManager.RenderPrompt(requestCtx, ctx.UpstreamModel, ctx.Prompt, pods)
	if err != nil {
		return nil, nil, err
	}
	return result.Tokens, result.MultiModal, nil
}

// promptBlockHashes tokenizes the prompt and returns its KV block hashes, or
// nil if the prompt cannot be tokenized.
func (t *KVCacheAware) promptBlockHashes(ctx *framework.Context, pods []*datastore.PodInfo) []uint64 {
	// The engine expands each media item into placeholder tokens and keys the
	// KV blocks holding them by the item as well, so a multimodal prompt is
	// rendered by the engine, which returns both, rather than tokenized.
	start := time.Now()
	var tokens []uint32
	var media []tokenization.MultiModalPlaceholder
	var err error
	if ctx.Prompt.HasMultiModal() {
		tokens, media, err = t.renderPrompt(ctx, pods)
	} else {
		tokens, err = t.normalizeAndTokenizePrompt(ctx, pods)
	}
	tokenizerDuration := time.Since(start)
	klog.V(4).Infof("KVCacheAware.Score: tokenization took %v, tokens=%d, media=%d, err=%v",
		tokenizerDuration, len(tokens), len(media), err)

	if err != nil {
		if ctx.MetricsRecorder != nil {
			ctx.MetricsRecorder.RecordKVCacheError(metrics.StageTokenize)
		}
		klog.V(4).Infof("KVCacheAware.Score: tokenization failed (err=%v)", err)
		return nil
	}
	if ctx.MetricsRecorder != nil {
		ctx.MetricsRecorder.RecordKVCacheTokenizeDuration(tokenizerDuration)
	}
	if len(tokens) == 0 {
		klog.V(4).Infof("KVCacheAware.Score: empty token sequence")
		return nil
	}

	blockHashes := t.processor.MultiModalTokensToBlockHashes(tokens, media, t.maxBlocksToMatch)
	klog.V(4).Infof("KVCacheAware.Score: generated %d block hashes from %d tokens (blockSize=%d)",
		len(blockHashes), len(tokens), t.processor.blockSize)
	return blockHashes
}

// Score 对每个候选 Pod 打 KV cache 前缀命中分 [0,100]。
//
// 完整链路: tokenize(远程Pod /tokenize) → 分块SHA-256哈希 → Redis pipeline 查各块缓存Pod
//
//	→ 前缀连续匹配 → score = 连续命中块数/总块数 × 100
//
// 任一步失败(无Redis/tokenize失败)返回 nil, 不参与本次打分 (不影响其他插件)
func (t *KVCacheAware) Score(ctx *framework.Context, pods []*datastore.PodInfo) map[*datastore.PodInfo]int {
	scoreStart := time.Now()
	if ctx == nil || ctx.Prompt == nil {
		klog.V(4).Infof("KVCacheAware.Score: early return - nil context or prompt")
		return nil
	}

	if klog.V(4).Enabled() {
		podNames := make([]string, 0, len(pods))
		for _, p := range pods {
			podNames = append(podNames, p.GetPodNamespacedName().Name)
		}
		klog.Infof("KVCacheAware.Score: called for model=%q, pods=%v, promptTextLen=%d, messagesLen=%d",
			ctx.UpstreamModel, podNames, len(ctx.Prompt.Text), len(ctx.Prompt.Messages))
	}

	if (ctx.Prompt.Text == "" && len(ctx.Prompt.Messages) == 0) || ctx.UpstreamModel == "" {
		klog.V(4).Infof("KVCacheAware.Score: early return — empty prompt or model (model=%q, textLen=%d, messagesLen=%d)",
			ctx.UpstreamModel, len(ctx.Prompt.Text), len(ctx.Prompt.Messages))
		return nil
	}

	// ===== 阶段 1: tokenize — 远程调用 Pod 的 /tokenize 把 prompt 转 token 序列 =====
	// tokens 即 token id 序列 (如 [1234, 5678, 9012, ...]), 每个数对应模型词表里的一个 token
	// ===== 阶段 2: 分块 + SHA-256 哈希 — tokens 切成 blockSize(默认16) 的块, 每块算一个哈希 =====
	// blockHashes 是一个 []uint64, 每个元素代表一个 token 块的指纹, 最多 maxBlocksToMatch(128) 个
	// PD 调度会对同一请求多次打分, 只在首次计算并缓存到 ctx, 后续复用
	if !ctx.KVCacheBlockHashesComputed {
		ctx.KVCacheBlockHashes = t.promptBlockHashes(ctx, pods)
		ctx.KVCacheBlockHashesComputed = true
	}
	blockHashes := ctx.KVCacheBlockHashes
	if len(blockHashes) == 0 {
		klog.V(4).Infof("KVCacheAware.Score: early return — no block hashes for the prompt")
		return nil
	}

	// ===== 阶段 3: Redis pipeline 查询 — 查每个块哈希被哪些 Pod 缓存过 =====
	// blockToPods: map[blockHash]→[]podName, 即"哪些 Pod 的 KV cache 里有这个 token 块"
	redisStart := time.Now()
	blockToPods, err := t.queryBlocks(blockHashes, ctx.UpstreamModel, ownerStartTimes(pods))
	redisDuration := time.Since(redisStart)
	if err != nil {
		if ctx.MetricsRecorder != nil {
			ctx.MetricsRecorder.RecordKVCacheError(metrics.StageRedis)
		}
		klog.Warningf("KVCacheAware.Score: block index query failed after %v: %v", redisDuration, err)
		return nil
	}
	klog.V(4).Infof("KVCacheAware.Score: block index query took %v, blocksWithHits=%d/%d",
		redisDuration, len(blockToPods), len(blockHashes))

	if ctx.MetricsRecorder != nil {
		ctx.MetricsRecorder.RecordKVCacheRedisDuration(redisDuration)
	}

	// ===== 阶段 4: 候选 Pod 过滤 — Redis 返回的 Pod 可能已不在本次候选列表, 只保留当前候选 Pod =====
	candidateNames := make(map[string]struct{}, len(pods))
	for _, p := range pods {
		candidateNames[podCacheOwnerIdentifier(p)] = struct{}{}
	}
	// 对每个 block 的 pod 列表做交集过滤: 只保留仍是本次候选的 Pod
	for hash, podNames := range blockToPods {
		kept := podNames[:0]
		for _, name := range podNames {
			if _, ok := candidateNames[name]; ok {
				kept = append(kept, name)
			}
		}
		if len(kept) == 0 {
			delete(blockToPods, hash)
		} else {
			blockToPods[hash] = kept
		}
	}

	podScores, longestMatch := t.calculatePodScores(blockHashes, blockToPods)
	if ctx.MetricsRecorder != nil {
		ctx.MetricsRecorder.RecordKVCacheMatchRatio(matchRatio(longestMatch, len(blockHashes)))
	}
	scoreResults := make(map[*datastore.PodInfo]int, len(podScores))
	for _, pod := range pods {
		podScoreKey := podCacheOwnerIdentifier(pod)
		if score, exists := podScores[podScoreKey]; exists {
			scoreResults[pod] = score
		}
	}

	klog.V(4).Infof("KVCacheAware.Score: completed in %v, finalScores=%v", time.Since(scoreStart), podScores)
	return scoreResults
}

// queryBlocks resolves block ownership through the configured backend.
func (t *KVCacheAware) queryBlocks(blockHashes []uint64, modelName string, ownerStartedAt map[string]int64) (map[uint64][]string, error) {
	if t.indexMode == kvCacheIndexModeMemory {
		return t.queryMemoryForBlocks(blockHashes, modelName, ownerStartedAt)
	}
	// Fail fast while this chain's breaker is open, so other score plugins still
	// rank the pods instead of every request waiting on the query timeout.
	ok, probe := t.breaker.allowQuery()
	if !ok {
		return nil, errRedisCircuitOpen
	}
	result, err := t.queryRedisForBlocks(blockHashes, modelName, ownerStartedAt)
	t.breaker.report(probe, err)
	return result, err
}

// queryMemoryForBlocks resolves block ownership from the in-memory index fed
// by KV events pushed by runtime sidecars.
func (t *KVCacheAware) queryMemoryForBlocks(blockHashes []uint64, modelName string, ownerStartedAt map[string]int64) (map[uint64][]string, error) {
	if t.memoryIndex == nil {
		return nil, fmt.Errorf("memory index not initialized")
	}

	blockToPods := make(map[uint64][]string)
	for hash, entries := range t.memoryIndex.GetBlockOwners(modelName, blockHashes) {
		pods := freshOwners(entries, ownerStartedAt)
		if len(pods) == 0 {
			continue
		}
		blockToPods[hash] = pods
	}
	klog.V(4).Infof("KVCacheAware.queryMemory: total blocks with hits: %d/%d", len(blockToPods), len(blockHashes))
	return blockToPods, nil
}

// queryRedisForBlocks 查询哪些 Pod 缓存了给定的 token 块哈希。
// 用 Redis pipeline 批量 HKeys(每个块哈希一个 key), 一次网络往返查全部块,
// 避免逐块查询的 N 次 RTT。返回 map[blockHash]→[]podName (pod.namespace owner 标识)。
//
// Redis 数据结构: key="matrix:kv:block:{model}@{hash}", 是个 hash,
//
//	field = "pod-name.namespace", value = 时间戳(Pod 最后缓存该块的 Unix 时间)。
//
// HKeys 只取 field 名(即 Pod 列表), 不取 value(时间戳由 GC 用)。
// ownerStartedAt 携带每个候选 Pod 的容器启动时间,用于丢弃重启前的过期所有权。
func (t *KVCacheAware) queryRedisForBlocks(blockHashes []uint64, modelName string, ownerStartedAt map[string]int64) (map[uint64][]string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	blockToPods := make(map[uint64][]string)

	if t.redisClient == nil {
		klog.Warningf("KVCacheAware.queryRedis: redis client is nil, cannot query")
		return blockToPods, fmt.Errorf("redis client not initialized")
	}

	klog.V(2).Infof("KVCacheAware.queryRedis: querying %d block hashes for model=%q", len(blockHashes), modelName)

	pipe := t.redisClient.Pipeline()
	cmds := make([]*redis.MapStringStringCmd, len(blockHashes))
	keys := make([]string, len(blockHashes))

	// Build pipeline commands for batch Redis query. Values are read alongside the owners so
	// ownership predating a restart can be dropped.
	for i, hash := range blockHashes {
		block := KVCacheAwareBlock{ModelName: modelName, ChunkHash: hash}
		key := block.String(t.keyPrefix)
		keys[i] = key
		cmds[i] = pipe.HGetAll(ctx, key)
	}

	if len(keys) > 0 {
		klog.V(2).Infof("KVCacheAware.queryRedis: sample keys [0]=%s, [last]=%s", keys[0], keys[len(keys)-1])
	}

	_, err := pipe.Exec(ctx)
	if err != nil {
		klog.Warningf("KVCacheAware.queryRedis: pipeline exec failed: %v", err)
		return nil, err
	}

	// Process results and extract pod names
	for i, cmd := range cmds {
		entries, err := cmd.Result()
		if err != nil || len(entries) == 0 {
			continue
		}
		pods := freshOwners(entries, ownerStartedAt)
		if len(pods) == 0 {
			continue
		}

		klog.V(2).Infof("KVCacheAware.queryRedis: block[%d] hash=%d key=%s matched pods=%v", i, blockHashes[i], keys[i], pods)

		blockToPods[blockHashes[i]] = pods
	}

	klog.V(4).Infof("KVCacheAware.queryRedis: total blocks with hits: %d/%d", len(blockToPods), len(blockHashes))
	return blockToPods, nil
}

// podCacheOwnerIdentifier 返回 pod 的缓存 owner 标识 (pod-name.namespace 格式),
// 与 Runtime 写入 Redis 的 owner 格式一致。用全名+namespace 区分跨 namespace 同名 Pod。
func podCacheOwnerIdentifier(pod *datastore.PodInfo) string {
	return cacheOwnerIdentifier(pod.GetPodNamespacedName())
}

func cacheOwnerIdentifier(podName types.NamespacedName) string {
	return fmt.Sprintf("%s.%s", podName.Name, podName.Namespace)
}

// 中文说明: startGC 启动后台 GC goroutine (Redis client 为 nil 则跳过)。
// GC 定期清理 Redis 中过期的 Pod field, 避免已下线/重启 Pod 的旧缓存污染匹配结果。
// liveOwners 提供 GC 判断所需的活跃 Pod 集合 (owner → 容器启动时间)。
//
// liveOwners maps every cache owner that can still serve its blocks to the
// start time of the newest running container of its pod. Owners are keyed the
// same way the runtime writes them, so a field whose owner is absent was
// written by a pod that no longer exists. A zero start time means the pod has
// no running container status: either a static endpoint, which has no
// containers, or a pod whose status has not been filled in yet.
func liveOwners(store subscriberStore) map[string]int64 {
	owners := make(map[string]int64)
	if store == nil {
		return owners
	}
	for name, info := range store.GetAllPods() {
		owners[cacheOwnerIdentifier(name)] = podLastContainerStartUnix(info.GetPod())
	}
	return owners
}

// 中文说明:
// runGC 每小时触发一次 gcStaleFields, 用游标增量扫描避免阻塞 Redis。
// gcStaleFields 增量扫描 Redis key, 删除超过 kvCacheFieldFreshDuration(24h) 未更新的 field。
//
//	SCAN 用游标(gcCursor)每次扫 kvCacheGCScanSize(100) 个 key, 跨次调用推进游标, 最终遍历全库。
//	对每个 key HGetAll 取所有 field(pod→timestamp), 时间戳超 24h 的收集起来批量删除。
//	原因: Pod 重启后其 KV cache 清空, 但 Redis 里旧的 "pod→block" 记录还在,
//	会误导 Score 把请求路由到已无缓存的 Pod, 故必须定期清理。
//
// staleOwnership 是上述清理的判定核心: 判断某个 block 的所有权是否可安全删除。
//
// staleOwnership reports whether the ownership of a block, written at
// writtenAt, can be dropped. A block that is still cached on a live pod must
// stay in the index however long ago it was first stored, so age alone never
// makes a field stale.
//
// An owner that is still registered keeps only the blocks written after its
// newest container started: ownership written before that start is already
// ignored by freshOwners on the read path, so it can be dropped right away.
// A registered owner without a container start time (a static endpoint, or a
// pod whose status is not filled in yet) has nothing to compare the write
// against and keeps its blocks while registered.
//
// Only an owner that is gone from the pod store is dropped, and only after
// the freshness window measured from the write. This keeps recently written
// ownership through a transient gap in the store; ownership that predates the
// gap by more than the window is collected on the next sweep, as it was before
// this change.
func staleOwnership(owner string, writtenAt int64, live map[string]int64, now time.Time) bool {
	if startedAt, ok := live[owner]; ok {
		if startedAt <= 0 {
			return false
		}
		return writtenAt <= startedAt
	}
	if now.Sub(time.Unix(writtenAt, 0)) <= kvCacheFieldFreshDuration {
		return false
	}
	return true
}

// podLastContainerStartUnix 返回 Pod 容器最后启动的 Unix 时间,无运行中容器则返回 0。
// 不用 readiness (探针失败也会翻转 readiness,但缓存仍在,不应据此丢弃)。
func podLastContainerStartUnix(pod *corev1.Pod) int64 {
	if pod == nil {
		return 0
	}
	var newest int64
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.State.Running == nil {
			continue
		}
		if started := cs.State.Running.StartedAt.Unix(); started > newest {
			newest = started
		}
	}
	return newest
}

// ownerStartTimes 把每个候选 Pod 的缓存 owner 标识映射到其容器启动时间。
// 用完整的 name.namespace 格式作 key,跨 namespace 同名 Pod 也能区分。
func ownerStartTimes(pods []*datastore.PodInfo) map[string]int64 {
	owners := make(map[string]int64, len(pods))
	for _, p := range pods {
		if started := podLastContainerStartUnix(p.GetPod()); started > 0 {
			owners[podCacheOwnerIdentifier(p)] = started
		}
	}
	return owners
}

// freshOwners 丢弃在 owning Pod 容器启动前写入的所有权 (重启前的旧缓存)。
// 不在 ownerStartedAt 中的 owner 保留;Score 阶段再按标识过滤非候选。
func freshOwners(entries map[string]string, ownerStartedAt map[string]int64) []string {
	owners := make([]string, 0, len(entries))
	for owner, writtenAt := range entries {
		startedAt, tracked := ownerStartedAt[owner]
		if tracked {
			written, err := strconv.ParseInt(writtenAt, 10, 64)
			// An unparsable timestamp is kept: gcStaleFields skips it too, and a future
			// higher-precision format would otherwise drop every owner at once.
			// Both sides are second-truncated, so a same-second write is dropped: it may have
			// preceded the restart, and keeping it would route to a cache that is gone.
			if err == nil && written <= startedAt {
				klog.V(4).Infof("KVCacheAware.queryRedis: dropping ownership by %s written at %d, containers started at %d",
					owner, written, startedAt)
				continue
			}
		}
		owners = append(owners, owner)
	}
	return owners
}

// calculatePodScores 做前缀连续匹配并打分, 返回每个 Pod 的分数 + 最长匹配块数(供命中率指标)。
//
// 匹配规则(与 prefix-cache 同理):
//   - 第 0 块: 缓存了该块的 Pod 入 activePods, 起始分 1
//   - 第 i 块: activePods 与该块缓存 Pod 取交集, 交集里的 Pod matchLen++ 仍 active;
//     交集为空或某块无 Pod 缓存 → 前缀断链, 停止
//   - score = matchLen / totalBlocks × 100
//
// 即"Pod 连续命中从第 0 块开始的前缀块数占比" — 命中第 k 块保证前 k 块都命中(KV cache 前缀特性)。
func (t *KVCacheAware) calculatePodScores(blockHashes []uint64, blockToPods map[uint64][]string) (map[string]int, int) {
	if len(blockHashes) == 0 {
		klog.V(4).Infof("KVCacheAware.calculateScores: no block hashes to process")
		return map[string]int{}, 0
	}

	firstBlockPods, exists := blockToPods[blockHashes[0]]
	if !exists || len(firstBlockPods) == 0 {
		klog.V(4).Infof("KVCacheAware.calculateScores: first block hash=%d has no cached pods — all scores 0", blockHashes[0])
		return map[string]int{}, 0
	}

	// only pods holding the first block can ever score, so this is the final size.
	podScores := make(map[string]int, len(firstBlockPods))

	klog.V(4).Infof("KVCacheAware.calculateScores: first block matched pods=%v, starting prefix matching across %d blocks",
		firstBlockPods, len(blockHashes))

	for _, podName := range firstBlockPods {
		podScores[podName] = 1
	}

	// A pod is still matching at block i exactly when its score is i, so podScores
	// doubles as the active set and no per-block intersection map is needed.
	lastMatchedBlock := 0
	for i := 1; i < len(blockHashes); i++ {
		blockPods, exists := blockToPods[blockHashes[i]]
		if !exists || len(blockPods) == 0 {
			klog.V(4).Infof("KVCacheAware.calculateScores: block[%d] hash=%d has no cached pods, stopping", i, blockHashes[i])
			break
		}

		stillActive := 0
		for _, podName := range blockPods {
			if podScores[podName] == i {
				podScores[podName]++
				stillActive++
			}
		}

		if stillActive == 0 {
			klog.V(4).Infof("KVCacheAware.calculateScores: no pod survived intersection at block %d", i)
			break
		}

		lastMatchedBlock = i
	}

	totalBlocks := len(blockHashes)
	klog.V(4).Infof("KVCacheAware.calculateScores: prefix matching ended at block %d/%d, scoring %d pods",
		lastMatchedBlock+1, totalBlocks, len(podScores))

	longestMatch := lastMatchedBlock + 1
	for podName, matchLen := range podScores {
		score := int((float64(matchLen) / float64(totalBlocks)) * 100)
		podScores[podName] = score
		klog.V(4).Infof("KVCacheAware.calculateScores: pod=%s matched=%d/%d blocks, score=%d",
			podName, matchLen, totalBlocks, score)
	}

	return podScores, longestMatch
}

// TokensToBlockHashes 把 token 序列转成块哈希序列: tokens → chunks → hashes。
// 两步: chunkTokens(按 blockSize 切块) → computeBlockHashes(每块 SHA-256)。
// 返回 []uint64, 每个元素是一个 token 块的指纹, 长度 = min(块数, maxBlocks)。
func (tbp *TokenBlockProcessor) TokensToBlockHashes(tokens []uint32, maxBlocks int) []uint64 {
	if len(tokens) == 0 {
		klog.V(4).Infof("KVCacheAware.TokensToBlockHashes: no tokens provided")
		return nil
	}

	// 第一步: token 序列切成 blockSize 大小的块 (最后一块可能不足 blockSize)
	chunks := tbp.chunkTokens(tokens, maxBlocks)
	// 第二步: 每块算 SHA-256, 取前 8 字节为 uint64, 清 MSB 保证正数
	hashes := tbp.computeBlockHashes(chunks)
	klog.V(4).Infof("KVCacheAware.TokensToBlockHashes: %d tokens -> %d chunks -> %d hashes (blockSize=%d, maxBlocks=%d)",
		len(tokens), len(chunks), len(hashes), tbp.blockSize, maxBlocks)
	return hashes
}

// MultiModalTokensToBlockHashes is TokensToBlockHashes for a prompt rendered
// with media, whose items are given ordered by offset. The hash of a block
// holding placeholder tokens of media items also covers the identifier of each
// item and its offset relative to the block, as the engine keys such blocks.
// Blocks without media hash as in TokensToBlockHashes.
func (tbp *TokenBlockProcessor) MultiModalTokensToBlockHashes(
	tokens []uint32,
	media []tokenization.MultiModalPlaceholder,
	maxBlocks int,
) []uint64 {
	if len(media) == 0 {
		return tbp.TokensToBlockHashes(tokens, maxBlocks)
	}

	chunks := tbp.chunkTokens(tokens, maxBlocks)
	hashes := make([]uint64, len(chunks))
	// next is the first item not wholly before the current block.
	next := 0
	var keys []multiModalBlockKey
	for i, chunk := range chunks {
		blockStart := i * tbp.blockSize
		blockEnd := blockStart + tbp.blockSize
		for next < len(media) && media[next].Offset+media[next].Length <= blockStart {
			next++
		}
		keys = keys[:0]
		for _, item := range media[next:] {
			if item.Offset >= blockEnd {
				break
			}
			keys = append(keys, multiModalBlockKey{identifier: item.Identifier, offset: int64(item.Offset - blockStart)})
		}
		// Chained to the previous block as in computeBlockHashes.
		var parent *uint64
		if i > 0 && len(chunk) == tbp.blockSize {
			parent = &hashes[i-1]
		}
		hashes[i] = computeStandardizedHashWithParent(chunk, parent, keys...)
	}
	return hashes
}

// multiModalBlockKey is a media item overlapping a KV block: the identifier
// the engine keys the item by, and the offset of its first placeholder token
// relative to the block, which is negative if it starts in an earlier block.
type multiModalBlockKey struct {
	identifier string
	offset     int64
}

// computeStandardizedHash 对一个 token 块(token id 序列)算 SHA-256, 返回 63 位正整数。
//
//	为什么用 SHA-256 而非 xxhash(如 prefix-cache):
//	  kvcache-aware 跨 Pod/跨 router 共享 Redis, 不同 Pod 的 tokenizer 可能不同(token id 不同),
//	  但"相同 token 块"的 SHA-256 必须一致才能命中。SHA-256 确定性 + 抗碰撞, 适合做共享缓存键。
//	为什么清 MSB(最高位):
//	  Redis 的 hash field/value 是字符串, 负数会带 '-' 前缀导致排序/比较混乱,
//	  清 MSB 保证 uint64 正数, 字符串形式干净。
//
// computeStandardizedHash hashes the first block of a sequence.
func computeStandardizedHash(tokenIds []uint32, mmKeys ...multiModalBlockKey) uint64 {
	return computeStandardizedHashWithParent(tokenIds, nil, mmKeys...)
}

// computeStandardizedHashWithParent generates a consistent hash for a token
// block using SHA-256. Returns a 63-bit positive integer for Redis/database
// compatibility.
// The hashed bytes are the parent block's hash, if any, as a big-endian
// uint64, then the tokens, then the media items overlapping the block, if
// any, each as the big-endian uint32 byte length of its identifier, the
// identifier, and its offset as a big-endian int64. The runtime sidecar
// hashes the blocks reported by the engine the same way
// (compute_standardized_hash in python/kthena/runtime/kv_cache_manager.py),
// and both must change together.
func computeStandardizedHashWithParent(tokenIds []uint32, parentHash *uint64, mmKeys ...multiModalBlockKey) uint64 {
	if len(tokenIds) == 0 {
		return 0
	}

	h := sha256.New()
	if parentHash != nil {
		var parentBytes [8]byte
		binary.BigEndian.PutUint64(parentBytes[:], *parentHash)
		h.Write(parentBytes[:])
	}
	var tokenBytes [4]byte
	for _, tokenId := range tokenIds {
		binary.BigEndian.PutUint32(tokenBytes[:], tokenId)
		h.Write(tokenBytes[:])
	}
	var offsetBytes [8]byte
	for _, key := range mmKeys {
		binary.BigEndian.PutUint32(tokenBytes[:], uint32(len(key.identifier)))
		h.Write(tokenBytes[:])
		h.Write([]byte(key.identifier))
		binary.BigEndian.PutUint64(offsetBytes[:], uint64(key.offset))
		h.Write(offsetBytes[:])
	}

	hashBytes := h.Sum(nil)
	fullHash := binary.BigEndian.Uint64(hashBytes[:8])

	// Clear MSB to ensure positive value (0x7FFFFFFFFFFFFFFF masks out sign bit)
	result := fullHash & 0x7FFFFFFFFFFFFFFF
	klog.V(4).Infof("KVCacheAware: compute standardized hash - token_ids=%v, hash=%d", tokenIds, result)
	return result
}

// chunkTokens 把 token 序列切成 blockSize 大小的块 (最后一块可能不足 blockSize)。
// 块数上限 maxBlocks, 超出则截断 (只取前 maxBlocks 块, 即 prompt 前缀部分)。
// 例: 200 tokens, blockSize=16, maxBlocks=128 → 13 块 (前 12 块各 16, 末块 8)
func (tbp *TokenBlockProcessor) chunkTokens(tokens []uint32, maxBlocks int) [][]uint32 {
	numBlocks := (len(tokens) + tbp.blockSize - 1) / tbp.blockSize // 向上取整的块数
	if numBlocks > maxBlocks {
		numBlocks = maxBlocks // 超上限截断
	}
	chunks := make([][]uint32, 0, numBlocks)
	for i := 0; i < len(tokens) && len(chunks) < maxBlocks; i += tbp.blockSize {
		end := i + tbp.blockSize
		if end > len(tokens) {
			end = len(tokens) // 末块不足 blockSize, 截到实际长度
		}
		chunks = append(chunks, tokens[i:end])
	}
	return chunks
}

// computeBlockHashes 对每个 token 块调用 computeStandardizedHash, 得到块哈希序列。
// 输入 chunks(每块 []uint32), 输出 []uint64(每块一个哈希)。
func (tbp *TokenBlockProcessor) computeBlockHashes(chunks [][]uint32) []uint64 {
	hashes := make([]uint64, len(chunks))
	for i, chunk := range chunks {
		// Engines cache only full blocks. A short last chunk is hashed without
		// its parent, so its input is never as long as a cached block's.
		if i == 0 || len(chunk) < tbp.blockSize {
			hashes[i] = computeStandardizedHash(chunk)
		} else {
			hashes[i] = computeStandardizedHashWithParent(chunk, &hashes[i-1])
		}
	}
	return hashes
}

// ValidateKVCacheAwareArgs validates the kvcache-aware plugin arguments:
// indexMode must be "redis" or "memory", the tokenizer/runtime ports must be
// within [0, 65535], and size knobs must not be negative.
func ValidateKVCacheAwareArgs(pluginArg runtime.RawExtension, strict bool) error {
	if len(pluginArg.Raw) == 0 {
		return nil
	}

	var args KVCacheAwareArgs
	decoder := yaml.Unmarshal
	if strict {
		decoder = yaml.UnmarshalStrict
	}
	if err := decoder(pluginArg.Raw, &args); err != nil {
		return fmt.Errorf("unmarshal kvcache-aware arguments: %w", err)
	}

	if args.IndexMode != "" && args.IndexMode != kvCacheIndexModeRedis && args.IndexMode != kvCacheIndexModeMemory {
		return fmt.Errorf("indexMode must be %q or %q, got %q", kvCacheIndexModeRedis, kvCacheIndexModeMemory, args.IndexMode)
	}
	for name, port := range map[string]int{
		"vllmTokenizerPort":   args.VLLMTokenizerPort,
		"sglangTokenizerPort": args.SGLangTokenizerPort,
		"runtimePort":         args.RuntimePort,
	} {
		if port < 0 || port > maxTokenizerPort {
			return fmt.Errorf("%s must be within [0, %d], got %d", name, maxTokenizerPort, port)
		}
	}

	if args.BlockSizeToHash < 0 {
		return fmt.Errorf("blockSizeToHash must not be negative, got %d", args.BlockSizeToHash)
	}
	if args.MaxBlocksToMatch < 0 {
		return fmt.Errorf("maxBlocksToMatch must not be negative, got %d", args.MaxBlocksToMatch)
	}
	if args.MaxBlocksPerPod < 0 {
		return fmt.Errorf("maxBlocksPerPod must not be negative, got %d", args.MaxBlocksPerPod)
	}
	if args.TokenizerService != nil && args.TokenizerService.Enabled && args.TokenizerService.Endpoint == "" {
		return fmt.Errorf("tokenizerService.endpoint must be set when tokenizerService is enabled")
	}
	return nil
}
