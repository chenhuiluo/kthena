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

package conf

import (
	"fmt"
	"os"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"
	yaml "sigs.k8s.io/yaml/goyaml.v3"

	"github.com/volcano-sh/kthena/pkg/kthena-router/accesslog"
)

// =============================================================================
// 调度器配置解析 — 把 ConfigMap YAML 解析成运行时可用的插件配置
// =============================================================================
//
// 【配置来源】ConfigMap YAML, 路径由 routerConfigPath 传入 NewRouter()
//
// 【YAML 结构示例】
//   scheduler:
//     pluginConfig:                  # 各插件参数 (name → args JSON)
//       - name: least-request
//         args:
//           maxWaitingRequests: 10
//       - name: prefix-cache
//         args:
//           blockSizeToHash: 64
//     plugins:
//       Filter:
//         enabled: [least-request]    # 启用的 Filter 插件
//         disabled: [lora-affinity]
//       Score:
//         enabled:                    # 启用的 Score 插件 + 权重
//           - name: least-request
//             weight: 1
//           - name: prefix-cache
//             weight: 2
//         disabled: []
//
// 【解析流程】LoadSchedulerConfig():
//   1. unmarshalPlugins():    Score.Enabled → map[name]weight, Filter.Enabled → []name
//   2. handleRandomPluginConflicts(): random 与其他 Score 共存时删除 random (见其注释)
//   3. unmarshalPluginsConfig(): PluginConfig → map[name]RawExtension (插件参数)
//   返回三个 map/列表供 NewScheduler 实例化插件用
// =============================================================================

// RouterConfiguration 路由器顶层配置, 含调度器与鉴权两部分
type RouterConfiguration struct {
	Scheduler     SchedulerConfiguration `yaml:"scheduler"`
	Auth          AuthenticationConfig   `yaml:"auth"`
	SessionSticky *SessionStickyConfig   `yaml:"sessionSticky,omitempty"`
	AccessLog     AccessLogConfig        `yaml:"accessLog,omitempty"`
}

// AccessLogConfig holds access-log options that do not fit the ACCESS_LOG_*
// environment variables, which keep controlling enablement, format and output.
type AccessLogConfig struct {
	// IncludeUpstreamUsage records the input and cached-input token counts the
	// upstream reports in its usage as upstream_input_tokens and
	// cached_input_tokens.
	IncludeUpstreamUsage bool `yaml:"includeUpstreamUsage"`
	// ClaimFields maps access log field names to top-level JWT claim names.
	// Values are taken only from a JWT the router has validated.
	ClaimFields map[string]string `yaml:"claimFields,omitempty"`
}

// SessionStickyConfig selects the session affinity backing store for the router.
type SessionStickyConfig struct {
	// Backend is "memory" (default) or "redis".
	Backend string              `yaml:"backend"`
	Redis   *SessionStickyRedis `yaml:"redis,omitempty"`
}

// SessionStickyRedis holds Redis connection settings for shared session stickiness.
// TODO(FAUST-BENCHOU): Support Redis password via a Kubernetes Secret reference when auth is required.
type SessionStickyRedis struct {
	Address string `yaml:"address"`
}

// SchedulerConfiguration 调度器配置: 启用的插件列表 + 各插件参数
type SchedulerConfiguration struct {
	PluginConfig []PluginConfig `yaml:"pluginConfig"` // 插件参数列表
	Plugins      Plugins        `yaml:"plugins"`      // 启用/禁用的插件
}

// Plugins 分 Filter/Score 两类插件配置
type Plugins struct {
	Filter Filter `yaml:"Filter"`
	Score  Score  `yaml:"Score"`
}

// Filter 插件启用/禁用列表 (仅名称, Filter 无权重)
type Filter struct {
	Enabled  []string `yaml:"enabled"`
	Disabled []string `yaml:"disabled"`
}

// Score 插件启用/禁用列表 (含权重, 打分时 ×weight)
type Score struct {
	Enabled  []PluginWithWeight `yaml:"enabled"`
	Disabled []PluginWithWeight `yaml:"disabled"`
}

// PluginWithWeight 插件名 + 权重 (权重默认 1, <0 会被 getScorePlugins 改为 0)
type PluginWithWeight struct {
	Name   string `yaml:"name"`
	Weight int    `yaml:"weight"`
}

// PluginConfig 单个插件的参数 (args 为原始 JSON, 由各插件的 New 函数自行 unmarshal)
type PluginConfig struct {
	Name string               `yaml:"name"`
	Args runtime.RawExtension `yaml:"args,omitempty"`
}

// UnmarshalYAML preserves plugin arguments as YAML. Parsing the outer
// configuration through JSON rejects valid YAML scalar values such as .nan and
// .inf before the plugin has a chance to validate or default them.
func (p *PluginConfig) UnmarshalYAML(value *yaml.Node) error {
	if value.Kind != yaml.MappingNode {
		return fmt.Errorf("plugin configuration must be a mapping")
	}

	p.Args = runtime.RawExtension{}
	for i := 0; i < len(value.Content); i += 2 {
		key := value.Content[i]
		field := value.Content[i+1]
		switch key.Value {
		case "name":
			if err := field.Decode(&p.Name); err != nil {
				return fmt.Errorf("decode plugin name: %w", err)
			}
		case "args":
			args, err := yaml.Marshal(field)
			if err != nil {
				return fmt.Errorf("marshal plugin arguments: %w", err)
			}
			p.Args.Raw = args
		}
	}
	return nil
}

// AuthenticationConfig JWT 鉴权配置 (Issuer/Audiences/JWKS URI)
type AuthenticationConfig struct {
	Issuer    string   `yaml:"issuer"`
	Audiences []string `yaml:"audiences"`
	JwksUri   string   `yaml:"jwksUri"`
}

// ParseRouterConfig 从文件读取并反序列化整个 RouterConfiguration。
// configMapPath 是 ConfigMap 挂载到容器内的 YAML 文件路径。
func ParseRouterConfig(configMapPath string) (*RouterConfiguration, error) {
	data, err := os.ReadFile(configMapPath)
	if err != nil {
		return nil, fmt.Errorf("failed to read config file %s: %w", configMapPath, err)
	}
	var routerConfig RouterConfiguration
	if err := yaml.Unmarshal(data, &routerConfig); err != nil {
		klog.Errorf("failed to Unmarshal routerConfiguration: %v", err)
		return nil, fmt.Errorf("failed to Unmarshal routerConfiguration: %v", err)
	}
	if err := accesslog.ValidateClaimFields(routerConfig.AccessLog.ClaimFields); err != nil {
		return nil, fmt.Errorf("invalid accessLog.claimFields: %w", err)
	}
	return &routerConfig, nil
}

// LoadSchedulerConfig 解析调度器配置, 返回三样东西供 NewScheduler 用:
//   - scorePluginMap:  map[插件名]权重 (用于实例化 Score 插件)
//   - filterPlugins:   []插件名 (用于实例化 Filter 插件)
//   - pluginsArgMap:   map[插件名]RawExtension (各插件的参数 JSON)
func LoadSchedulerConfig(schedulerConfig *SchedulerConfiguration) (map[string]int, []string, map[string]runtime.RawExtension, error) {
	if schedulerConfig == nil {
		return nil, nil, nil, fmt.Errorf("schedulerConfig is nil")
	}
	scorePluginMap := make(map[string]int, len(schedulerConfig.Plugins.Score.Enabled))
	for i, plugin := range schedulerConfig.Plugins.Score.Enabled {
		if _, exists := scorePluginMap[plugin.Name]; exists {
			return nil, nil, nil, fmt.Errorf("plugins.Score.enabled[%d]: duplicate score plugin %q", i, plugin.Name)
		}
		scorePluginMap[plugin.Name] = plugin.Weight
	}

	// 处理 random 插件冲突: random 与其他 Score 插件共存时移除 random
	filterPlugins := schedulerConfig.Plugins.Filter.Enabled
	seenFilters := sets.New[string]()
	for i, name := range filterPlugins {
		if seenFilters.Has(name) {
			return nil, nil, nil, fmt.Errorf("plugins.Filter.enabled[%d]: duplicate filter plugin %q", i, name)
		}
		seenFilters.Insert(name)
	}

	pluginsArgMap := make(map[string]runtime.RawExtension, len(schedulerConfig.PluginConfig))
	for i, plugin := range schedulerConfig.PluginConfig {
		if _, exists := pluginsArgMap[plugin.Name]; exists {
			return nil, nil, nil, fmt.Errorf("pluginConfig[%d]: duplicate pluginConfig entry for %q", i, plugin.Name)
		}
		pluginsArgMap[plugin.Name] = plugin.Args
	}
	return scorePluginMap, filterPlugins, pluginsArgMap, nil
}
