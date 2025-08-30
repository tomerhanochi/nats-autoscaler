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

package controller

import (
	"context"

	"github.com/nats-io/nats-server/v2/server"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/tomerhanochi/nats-autoscaler/internal/nats"
	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	tomerhanochicomv1 "github.com/tomerhanochi/nats-autoscaler/api/v1"
)

type DummyClient struct{}

func (c *DummyClient) Consumer(_, _, _ *string) (*server.ConsumerInfo, error) {
	return &server.ConsumerInfo{}, nil
}

var _ nats.JszClient = &DummyClient{}

var _ = Describe("ScalingRule Controller", func() {
	Context("When reconciling a resource", func() {
		scalingRuleNamespacedName := types.NamespacedName{
			Name:      "test-scalingrule",
			Namespace: "default", // TODO(user):Modify as needed
		}

		deploymentNamespacedName := types.NamespacedName{
			Name:      "test-deployment",
			Namespace: "default", // TODO(user):Modify as needed
		}

		ctx := context.Background()

		jszClient := &DummyClient{}
		consumer, _ := jszClient.Consumer(nil, nil, nil)
		consumer.NumPending = 1

		BeforeEach(func() {
			By("creating the custom resource for the Kind Deployment")
			deployment := &appsv1.Deployment{}
			err := k8sClient.Get(ctx, deploymentNamespacedName, deployment)
			if err != nil && errors.IsNotFound(err) {
				var replicas int32 = 2
				resource := &appsv1.Deployment{
					ObjectMeta: metav1.ObjectMeta{
						Name:      deploymentNamespacedName.Name,
						Namespace: deploymentNamespacedName.Namespace,
					},
					Spec: appsv1.DeploymentSpec{
						Replicas: &replicas,
						Selector: &metav1.LabelSelector{
							MatchLabels: map[string]string{
								"app": deploymentNamespacedName.Name,
							},
						},
						Template: v1.PodTemplateSpec{
							ObjectMeta: metav1.ObjectMeta{
								Labels: map[string]string{
									"app": deploymentNamespacedName.Name,
								},
							},
							Spec: v1.PodSpec{
								Containers: []v1.Container{
									{
										Name:  "main",
										Image: "nginx:latest",
									},
								},
							},
						},
					},
				}
				Expect(k8sClient.Create(ctx, resource)).To(Succeed())
			}

			By("creating the custom resource for the Kind ScalingRule")
			scalingRule := &tomerhanochicomv1.ScalingRule{}
			err = k8sClient.Get(ctx, scalingRuleNamespacedName, scalingRule)
			if err != nil && errors.IsNotFound(err) {
				resource := &tomerhanochicomv1.ScalingRule{
					ObjectMeta: metav1.ObjectMeta{
						Name:      scalingRuleNamespacedName.Name,
						Namespace: scalingRuleNamespacedName.Namespace,
					},
					Spec: tomerhanochicomv1.ScalingRuleSpec{
						DeploymentName:      &deploymentNamespacedName.Name,
						Namespace:           &deploymentNamespacedName.Namespace,
						MinReplicas:         1,
						MaxReplicas:         3,
						NatsMonitoringURL:   &deploymentNamespacedName.Name,
						AccountName:         &deploymentNamespacedName.Name,
						StreamName:          &deploymentNamespacedName.Name,
						ConsumerName:        &deploymentNamespacedName.Name,
						ScaleUpThreshold:    10,
						ScaleDownThreshold:  100,
						PollIntervalSeconds: 0,
					},
				}
				Expect(k8sClient.Create(ctx, resource)).To(Succeed())
			}
		})

		AfterEach(func() {
			scalingRule := &tomerhanochicomv1.ScalingRule{}
			Expect(k8sClient.Get(ctx, scalingRuleNamespacedName, scalingRule)).To(Succeed())

			By("Cleanup the specific resource instance ScalingRule")
			Expect(k8sClient.Delete(ctx, scalingRule)).To(Succeed())

			deployment := &appsv1.Deployment{}
			Expect(k8sClient.Get(ctx, deploymentNamespacedName, deployment)).To(Succeed())

			By("Cleanup the specific resource instance deployment")
			Expect(k8sClient.Delete(ctx, deployment)).To(Succeed())
		})
		It("should successfully reconcile the resource", func() {
			By("Reconciling the created resource")
			controllerReconciler := &ScalingRuleReconciler{
				Client:    k8sClient,
				Scheme:    k8sClient.Scheme(),
				JszClient: &DummyClient{},
			}

			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: scalingRuleNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())

			deployment := &appsv1.Deployment{}
			Expect(k8sClient.Get(ctx, deploymentNamespacedName, deployment)).To(Succeed())
			Expect(*deployment.Spec.Replicas).To(Equal(int32(1)))
		})
	})
})
