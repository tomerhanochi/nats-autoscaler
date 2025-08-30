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
	"encoding/json"
	"fmt"
	"net/http"
	urllib "net/url"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	tomerhanochicomv1 "github.com/tomerhanochi/nats-autoscaler/api/v1"
	v1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

const RequeueAfterErrorInterval = 10 * time.Second

// ScalingRuleReconciler reconciles a ScalingRule object
type ScalingRuleReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=tomerhanochi.com,resources=scalingrules,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=tomerhanochi.com,resources=scalingrules/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=tomerhanochi.com,resources=scalingrules/finalizers,verbs=update
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;update;patch

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// TODO(user): Modify the Reconcile function to compare the state specified by
// the ScalingRule object against the actual cluster state, and then
// perform operations to make the cluster state reflect the state specified by
// the user.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.21.0/pkg/reconcile
func (r *ScalingRuleReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var scalingRule tomerhanochicomv1.ScalingRule
	if err := r.Get(ctx, req.NamespacedName, &scalingRule); err != nil {
		log.Error(err, "unable to fetch ScalingRule")
		// we'll ignore not-found errors, since they can't be fixed by an immediate
		// requeue (we'll need to wait for a new notification), and we can get them
		// on deleted requests.
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	pending, err := pendingMessages(scalingRule.Spec.NatsMonitoringURL, scalingRule.Spec.AccountName, scalingRule.Spec.StreamName, scalingRule.Spec.ConsumerName)
	if err != nil {
		log.Error(err, "unable to get pending messages", "scalingRuleNamespace", scalingRule.Namespace, "scalingRuleName", scalingRule.Name, "account", scalingRule.Spec.AccountName, "stream", scalingRule.Spec.StreamName, "consumer", scalingRule.Spec.ConsumerName)
		return ctrl.Result{RequeueAfter: RequeueAfterErrorInterval}, nil
	}

	deploymentNamespacedName := types.NamespacedName{
		Namespace: *scalingRule.Spec.Namespace,
		Name:      *scalingRule.Spec.DeploymentName,
	}
	var deployment v1.Deployment
	if err := r.Get(ctx, deploymentNamespacedName, &deployment); err != nil {
		log.Error(err, "unable to fetch Deployment", "scalingRuleNamespace", scalingRule.Namespace, "scalingRuleName", scalingRule.Name, "deployment", deploymentNamespacedName)
		return ctrl.Result{RequeueAfter: RequeueAfterErrorInterval}, nil
	}
	if pending <= scalingRule.Spec.ScaleDownThreshold && deployment.Spec.Replicas != &scalingRule.Spec.MinReplicas {
		log.Info("scaling down deployment", "scalingRuleNamespace", scalingRule.Namespace, "scalingRuleName", scalingRule.Name, "deployment", deploymentNamespacedName)
		deployment.Spec.Replicas = &scalingRule.Spec.MinReplicas
	} else if pending >= scalingRule.Spec.ScaleUpThreshold && deployment.Spec.Replicas != &scalingRule.Spec.MaxReplicas {
		log.Info("scaling up deployment", "scalingRuleNamespace", scalingRule.Namespace, "scalingRuleName", scalingRule.Name, "deployment", deploymentNamespacedName)
		deployment.Spec.Replicas = &scalingRule.Spec.MaxReplicas
	} else {
		log.Info("keeping deployment replicas as is", "scalingRuleNamespace", scalingRule.Namespace, "scalingRuleName", scalingRule.Name, "deployment", deploymentNamespacedName)
	}
	if err := r.Update(ctx, &deployment); err != nil {
		log.Error(err, "failed to scale deployment", "scalingRuleNamespace", scalingRule.Namespace, "scalingRuleName", scalingRule.Name, "deployment", deploymentNamespacedName)
		return ctrl.Result{RequeueAfter: RequeueAfterErrorInterval}, err
	}
	return ctrl.Result{RequeueAfter: time.Duration(scalingRule.Spec.PollIntervalSeconds) * time.Second}, nil
}

func pendingMessages(url *string, accountName *string, streamName *string, consumerName *string) (int64, error) {
	jsz, err := fetchJsz(*url)
	if err != nil {
		return -1, fmt.Errorf("failed to fetch jsz: %e", err)
	}
	account, err := extractAccountFromJsz(jsz, accountName)
	if err != nil {
		return -1, fmt.Errorf("failed to extract account from jsz: %e", err)
	}
	consumer, err := extractConsumerFromAccount(account, streamName, consumerName)
	if err != nil {
		return -1, fmt.Errorf("failed to extract consumer from account: %e", err)
	}
	// Note, this will wrap around for ints larger than ((2 ^ 63) - 1).
	// If we have so many pending messages, something is very wrong.
	return int64(consumer.NumPending), nil
}

func fetchJsz(url string) (*server.JSInfo, error) {
	parsedUrl, err := urllib.Parse(url)
	if err != nil {
		return nil, fmt.Errorf("failed to parse url '%s': %e", url, err)
	}
	url = jszUrl(*parsedUrl)
	res, err := http.Get(url)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch jsz from url '%s': %e", url, err)
	}
	defer res.Body.Close()
	var jsz server.JSInfo
	if err := json.NewDecoder(res.Body).Decode(&jsz); err != nil {
		return nil, fmt.Errorf("failed to decode json response from '%s': %e", url, err)
	}
	return &jsz, nil
}

func extractAccountFromJsz(jsz *server.JSInfo, accountName *string) (*server.AccountDetail, error) {
	for _, account := range jsz.AccountDetails {
		if account.Name != *accountName {
			continue
		}
		return account, nil
	}
	return nil, fmt.Errorf("failed to find account named '%s'", *accountName)
}

func jszUrl(url urllib.URL) string {
	url = *url.JoinPath("jsz")
	q := url.Query()
	q.Set("consumers", "true")
	url.RawQuery = q.Encode()
	return url.String()
}

func extractConsumerFromAccount(account *server.AccountDetail, streamName *string, consumerName *string) (*server.ConsumerInfo, error) {
	for _, stream := range account.Streams {
		if stream.Name != *streamName {
			continue
		}
		for _, consumer := range stream.Consumer {
			if consumer.Name != *consumerName {
				continue
			}
			return consumer, nil
		}
		return nil, fmt.Errorf("failed to find consumer named '%s' for stream named '%s' in account named '%s'", *consumerName, *streamName, account.Name)
	}
	return nil, fmt.Errorf("failed to find stream named '%s' in account named '%s'", *streamName, account.Name)
}

// SetupWithManager sets up the controller with the Manager.
func (r *ScalingRuleReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&tomerhanochicomv1.ScalingRule{}).
		Named("scalingrule").
		Complete(r)
}
