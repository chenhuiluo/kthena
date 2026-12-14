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

package webhook

import (
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	registryv1 "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	"gomodules.xyz/jsonpatch/v2"
	admissionv1 "k8s.io/api/admission/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"
)

// =============================================================================
// AutoscalingPolicy 默认值 Webhook
// =============================================================================
//
// 【职责】为未设置的 behavior 子字段补齐默认值, 使"带 webhook"与"仅靠 CRD
//   kubebuilder default"两条创建路径得到一致的行为配置。
//
// 【分工】多数字段由 CRD 的 +kubebuilder:default 兜底; 但 stabilizationWindow
//   没有 CRD 默认值, 由本 webhook 拥有(缩容默认 5m, 扩容默认 0s)。
//
// 【实现】以 JSON Patch 增量回填, 只 add 缺失部分, 不覆盖用户显式配置;
//   先整体判断空值, 能一次补齐时就提前返回。
// =============================================================================

// AutoscalingPolicyMutator handles mutation of AutoscalingPolicy resources
type AutoscalingPolicyMutator struct {
}

// NewAutoscalingPolicyMutator creates a new AutoscalingPolicyMutator
func NewAutoscalingPolicyMutator() *AutoscalingPolicyMutator {
	return &AutoscalingPolicyMutator{}
}

// Handle handles admission requests for AutoscalingPolicy resources
// 中文: 解析请求 -> 生成 JSON Patch -> 以 Allowed=true 返回(仅做默认值, 不做拒绝)。
func (m *AutoscalingPolicyMutator) Handle(w http.ResponseWriter, r *http.Request) {
	// Parse the admission request
	admissionReview, policy, err := parseAdmissionRequest[registryv1.AutoscalingPolicy](r)
	if err != nil {
		klog.Errorf("Failed to parse admission request: %v", err)
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	patch := createPolicyBatch(policy)

	patchBytes, err := createPolicyPatchBytes(patch)
	if err != nil {
		klog.Errorf("Failed to create patch: %v", err)
		http.Error(w, fmt.Sprintf("could not create patch: %v", err), http.StatusInternalServerError)
		return
	}

	// Create the admission response
	patchType := admissionv1.PatchTypeJSONPatch
	admissionResponse := admissionv1.AdmissionResponse{
		Allowed:   true,
		UID:       admissionReview.Request.UID,
		Patch:     patchBytes,
		PatchType: &patchType,
	}

	// Create the admission review response
	admissionReview.Response = &admissionResponse

	// Send the response
	if err := sendAdmissionResponse(w, admissionReview); err != nil {
		klog.Errorf("Failed to send admission response: %v", err)
		http.Error(w, fmt.Sprintf("could not send response: %v", err), http.StatusInternalServerError)
		return
	}
}

// Default values mirror the +kubebuilder:default markers on the
// AutoscalingPolicy API types so that policies created with or without the
// webhook end up with the same behavior.
//
// 中文: 与 API 类型上的 kubebuilder default 一一对应; 修改时两边必须同步。
const (
	defaultStablePolicyInstances = int32(1)
	defaultStablePolicyPercent   = int32(100)
	defaultStablePolicyPeriod    = 15 * time.Second
	defaultPanicPercent          = int32(1000)
	defaultPanicThresholdPercent = int32(200)
	// A zero PanicModeHold disables panic mode; it is disabled by default.
	// 中文: 0 表示禁用恐慌模式(默认关闭)。
	defaultPanicModeHold = time.Duration(0)

	// Stabilization windows have no CRD default and are owned by the webhook.
	// 中文: 缩容稳定窗口默认 5m(抑制抖动), 扩容窗口默认 0s(尽快响应)。
	defaultScaleDownStabilizationWindow = 5 * time.Minute
	defaultScaleUpStabilizationWindow   = time.Duration(0)
)

// createPolicyBatch 计算需要回填的 JSON Patch 列表:
// 整个 behavior 为空时一次性补齐并返回; 否则逐段补齐 scaleDown/scaleUp 的
// 空子结构或缺失的 stabilizationWindow。
func createPolicyBatch(policy *registryv1.AutoscalingPolicy) []jsonpatch.Operation {
	// Define default values
	DefaultScaleDown := registryv1.AutoscalingPolicyStablePolicy{
		Instances:           ptr.To(defaultStablePolicyInstances),
		Percent:             ptr.To(defaultStablePolicyPercent),
		Period:              &metav1.Duration{Duration: defaultStablePolicyPeriod},
		SelectPolicy:        registryv1.SelectPolicyOr,
		StabilizationWindow: &metav1.Duration{Duration: defaultScaleDownStabilizationWindow},
	}
	DefaultScaleUpStablePolicy := registryv1.AutoscalingPolicyStablePolicy{
		Instances:           ptr.To(defaultStablePolicyInstances),
		Percent:             ptr.To(defaultStablePolicyPercent),
		Period:              &metav1.Duration{Duration: defaultStablePolicyPeriod},
		SelectPolicy:        registryv1.SelectPolicyOr,
		StabilizationWindow: &metav1.Duration{Duration: defaultScaleUpStabilizationWindow},
	}
	DefaultScaleUpPanicPolicy := registryv1.AutoscalingPolicyPanicPolicy{
		Percent:               ptr.To(defaultPanicPercent),
		Period:                metav1.Duration{Duration: 0},
		PanicThresholdPercent: ptr.To(defaultPanicThresholdPercent),
		PanicModeHold:         &metav1.Duration{Duration: defaultPanicModeHold},
	}

	DefaultScaleUp := registryv1.AutoscalingPolicyScaleUpPolicy{
		StablePolicy: DefaultScaleUpStablePolicy,
		PanicPolicy:  DefaultScaleUpPanicPolicy,
	}
	var patch []jsonpatch.Operation

	// Only set default behavior if behavior doesn't exist
	if policy.Spec.Behavior == (registryv1.AutoscalingPolicyBehavior{}) {
		DefaultBehavior := registryv1.AutoscalingPolicyBehavior{
			ScaleUp:   DefaultScaleUp,
			ScaleDown: DefaultScaleDown,
		}
		patch = append(patch, jsonpatch.NewOperation("add", "/spec/behavior", DefaultBehavior))
		return patch
	}

	// Only set default scaleDown if it doesn't exist
	if policy.Spec.Behavior.ScaleDown == (registryv1.AutoscalingPolicyStablePolicy{}) {
		patch = append(patch, jsonpatch.NewOperation("add", "/spec/behavior/scaleDown", DefaultScaleDown))
	} else if policy.Spec.Behavior.ScaleDown.StabilizationWindow == nil {
		patch = append(patch, jsonpatch.NewOperation("add", "/spec/behavior/scaleDown/stabilizationWindow", "5m"))
	}

	if policy.Spec.Behavior.ScaleUp == (registryv1.AutoscalingPolicyScaleUpPolicy{}) {
		patch = append(patch, jsonpatch.NewOperation("add", "/spec/behavior/scaleUp", DefaultScaleUp))
		return patch
	}

	// Only set default scaleUp/stablePolicy if it doesn't exist
	if policy.Spec.Behavior.ScaleUp.StablePolicy == (registryv1.AutoscalingPolicyStablePolicy{}) {
		patch = append(patch, jsonpatch.NewOperation("add", "/spec/behavior/scaleUp/stablePolicy", DefaultScaleUpStablePolicy))
	} else if policy.Spec.Behavior.ScaleUp.StablePolicy.StabilizationWindow == nil {
		patch = append(patch, jsonpatch.NewOperation("add", "/spec/behavior/scaleUp/stablePolicy/stabilizationWindow", "0s"))
	}

	// Only set default scaleUp/panicPolicy if it doesn't exist
	// 中文: panicPolicy 为空结构时整体补默认; 否则保留用户配置。
	if policy.Spec.Behavior.ScaleUp.PanicPolicy == (registryv1.AutoscalingPolicyPanicPolicy{}) {
		patch = append(patch, jsonpatch.NewOperation("add", "/spec/behavior/scaleUp/panicPolicy", DefaultScaleUpPanicPolicy))
	}
	return patch
}

// createPolicyPatchBytes 把 JSON Patch 操作序列化为 admission 响应体。
func createPolicyPatchBytes(patch []jsonpatch.Operation) ([]byte, error) {
	patchBytes, err := json.Marshal(patch)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal patch: %v", err)
	}

	return patchBytes, nil
}
