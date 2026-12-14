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

package util

import (
	"context"
	"fmt"
	"strings"
	"time"

	clientset "github.com/volcano-sh/kthena/client-go/clientset/versioned"
	workloadLister "github.com/volcano-sh/kthena/client-go/listers/workload/v1alpha1"
	workload "github.com/volcano-sh/kthena/pkg/apis/workload/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	listerv1 "k8s.io/client-go/listers/core/v1"
	"k8s.io/klog/v2"
)

// =============================================================================
// Autoscaler 通用客户端工具 — 目标解析 / 指标 Pod 发现 / 写回
// =============================================================================
//
// 「入口 Pod」: 只有带 entry 标签的 Pod 才代表一个 ServingGroup 对外服务,
// 指标采集只针对 entry Pod, 避免 worker 重复计数。所有选择器都以
// ModelServingNameLabelKey + EntryLabelKey 为基础, 再叠加用户自定义标签。
// =============================================================================

const (
	ModelServingEntryPodLabel = "leader" // 入口 Pod 标签值
	ModelServingRoleKind      = "Role"   // Role 级 targetRef 的 kind
	Entry                     = "true"   // 入口 Pod 标签值
)

// GetModelServingTarget 从 lister 缓存读取目标 ModelServing。
func GetModelServingTarget(lister workloadLister.ModelServingLister, namespace string, name string) (*workload.ModelServing, error) {
	if instance, err := lister.ModelServings(namespace).Get(name); err != nil {
		return nil, err
	} else {
		return instance, nil
	}
}

// GetMetricPods 按 target + 指标源选择器列出需要采集的 Pod。
func GetMetricPods(lister listerv1.PodLister, namespace string, target *workload.Target, podSource *workload.PodMetricSource) ([]*corev1.Pod, error) {
	selector, err := GetTargetLabels(target, podSource)
	if err != nil {
		return nil, err
	}
	if selector == nil {
		return nil, nil
	}
	if podList, err := lister.Pods(namespace).List(*selector); err != nil {
		return nil, err
	} else {
		return podList, nil
	}
}

// UpdateModelServing 以"先 Get 补 ResourceVersion 再 Update"的方式整对象写回,
// 降低并发写冲突; 写入受 AutoscaleCtxTimeoutSeconds 超时约束。
func UpdateModelServing(ctx context.Context, client clientset.Interface, modelServing *workload.ModelServing) error {
	modelServingCtx, cancel := context.WithTimeout(ctx, AutoscaleCtxTimeoutSeconds*time.Second)
	defer cancel()
	if oldModelServing, err := client.WorkloadV1alpha1().ModelServings(modelServing.Namespace).Get(modelServingCtx, modelServing.Name, metav1.GetOptions{}); err == nil {
		modelServing.ResourceVersion = oldModelServing.ResourceVersion
		if _, updateErr := client.WorkloadV1alpha1().ModelServings(modelServing.Namespace).Update(modelServingCtx, modelServing, metav1.UpdateOptions{}); updateErr != nil {
			klog.Errorf("failed to update ModelServing %s/%s: %v", modelServing.Namespace, modelServing.Name, updateErr)
			return updateErr
		}
	} else {
		klog.Errorf("failed to get old ModelServing %s/%s: %v", modelServing.Namespace, modelServing.Name, err)
		return err
	}
	return nil
}

// GetRoleName 解析 "modelServing/role" 形式的 targetRef 名, 返回(模型名, role 名)。
// 名称为空时返回空串且不报错。
func GetRoleName(targetRef *corev1.ObjectReference) (string, string, error) {
	if targetRef == nil || targetRef.Name == "" {
		return "", "", nil
	}
	strs := strings.Split(targetRef.Name, "/")
	if len(strs) != 2 || strs[0] == "" || strs[1] == "" {
		klog.Errorf("invalid model serving role name, name: %s", targetRef.Name)
		return "", "", fmt.Errorf("invalid model serving role name, name: %s", targetRef.Name)
	}
	return strs[0], strs[1], nil
}

// GetTargetLabels 构造 Pod 选择器: 以 ModelServingNameLabelKey + EntryLabelKey
// 为基础, 叠加用户提供的 LabelSelector。kind 为空时默认 ModelServing, 其它 kind 报错。
func GetTargetLabels(target *workload.Target, podSource *workload.PodMetricSource) (*labels.Selector, error) {
	if target == nil || target.TargetRef.Name == "" {
		return nil, nil
	}
	kind := target.TargetRef.Kind
	if kind == "" {
		kind = workload.ModelServingKind.Kind
	}

	selector := metav1.LabelSelector{}
	if kind == workload.ModelServingKind.Kind {
		if podSource != nil && podSource.LabelSelector != nil {
			selector = *podSource.LabelSelector.DeepCopy()
		}
		if selector.MatchLabels == nil {
			selector.MatchLabels = map[string]string{}
		}
		selector.MatchLabels[workload.ModelServingNameLabelKey] = target.TargetRef.Name
		selector.MatchLabels[workload.EntryLabelKey] = Entry
	} else {
		return nil, fmt.Errorf("unsupported target ref kind: %s", kind)
	}

	labelSelector, err := metav1.LabelSelectorAsSelector(&selector)
	if err != nil {
		return nil, err
	}

	return &labelSelector, nil
}
