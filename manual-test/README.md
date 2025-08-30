# Manual Controller Test

## Prerequisites
* Install kind, helm and kubectl.

## Setup

Run the following commands:
```bash
cd <repository>

kind create cluster --config ./manual-test/manifests/kind/cluster.yaml

helm repo add nats https://nats-io.github.io/k8s/helm/charts/
helm repo update

helm upgrade --install --values ./manual-test/manifests/nats/values.yaml nats nats/nats --wait

helm upgrade --install --values ./manual-test/manifests/nack/values.yaml nack nats/nack --wait
kubectl apply -f ./manual-test/manifests/nack/extra-objects.yaml

make docker-build IMG=ghcr.io/tomerhanochi/nats-autoscaler:v0

kind load docker-image --name nats-autoscaler ghcr.io/tomerhanochi/nats-autoscaler:v0

make manifests install deploy IMG=ghcr.io/tomerhanochi/nats-autoscaler:v0
kubectl wait --for=condition=Ready pod --all --namespace=nats-autoscaler-system

kubectl apply -f ./manual-test/manifests/vanilla/deployment.yaml

kubectl get deployment test-deployment -n default -o jsonpath='{.spec.replicas}'
# Should show 2

kubectl apply -f ./manual-test/manifests/nats-autoscaler/scalingrule.yaml
sleep 20

kubectl get deployment test-deployment -o jsonpath='{.spec.replicas}'
# Should show 1

kubectl exec -it $(kubectl get po --no-headers -o custom-columns=X:.metadata.name | grep '^nats-box') -- nats pub test-subject hi --count=20
sleep 20

kubectl get deployment test-deployment -o jsonpath='{.spec.replicas}'
# Should show 3

kubectl exec -it $(kubectl get po --no-headers -o custom-columns=X:.metadata.name | grep '^nats-box') -- nats consumer next test-stream test-consumer --count=20 --ack
sleep 20

kubectl get deployment test-deployment -o jsonpath='{.spec.replicas}'
# Should show 1

kind delete clusters nats-autoscaler
```