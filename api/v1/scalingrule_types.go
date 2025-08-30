/*
Copyright 2025.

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

package v1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!
// NOTE: json tags are required.  Any new fields you add must have json tags for the fields to be serialized.

// ScalingRuleSpec defines the desired state of ScalingRule
type ScalingRuleSpec struct {
	// INSERT ADDITIONAL SPEC FIELDS - desired state of cluster
	// Important: Run "make" to regenerate code after modifying this file
	// The following markers will use OpenAPI v3 schema to validate the value
	// More info: https://book.kubebuilder.io/reference/markers/crd-validation.html

	// +required
	DeploymentName *string `json:"deploymentName"`
	// +required
	Namespace *string `json:"namespace"`
	// +required
	MinReplicas int `json:"minReplicas"`
	// +required
	MaxReplicas int `json:"maxReplicas"`
	// +required
	NatsMonitoringURL *string `json:"natsMonitoringURL"`
	// +required
	Subject *string `json:"subject"`
	// +required
	ScaleUpThreshold int `json:"scaleUpThreshold"`
	// +required
	ScaleDownThreshold int `json:"scaleDownThreshold"`
	// +required
	PollIntervalSeconds int `json:"pollIntervalSeconds"`
}

// ScalingRuleStatus defines the observed state of ScalingRule.
type ScalingRuleStatus struct {
	// INSERT ADDITIONAL STATUS FIELD - define observed state of cluster
	// Important: Run "make" to regenerate code after modifying this file
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status

// ScalingRule is the Schema for the scalingrules API
type ScalingRule struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty,omitzero"`

	// spec defines the desired state of ScalingRule
	// +required
	Spec ScalingRuleSpec `json:"spec"`

	// status defines the observed state of ScalingRule
	// +optional
	Status ScalingRuleStatus `json:"status,omitempty,omitzero"`
}

// +kubebuilder:object:root=true

// ScalingRuleList contains a list of ScalingRule
type ScalingRuleList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ScalingRule `json:"items"`
}

func init() {
	SchemeBuilder.Register(&ScalingRule{}, &ScalingRuleList{})
}
