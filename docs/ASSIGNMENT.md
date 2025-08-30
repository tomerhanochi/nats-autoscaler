# Home Assignment – Kubernetes Operator in Go
## Task Overview
Build a Go based Kubernetes operator that dynamically scales a Deployment based on
message traffic observed in a NATS queue. Instead of polling messages directly, use NATS
monitoring metrics to determine the queue length.

### Requirements:
#### Core Functionality:
* The operator must:
  * Watch a Custom Resource Definition (CRD) called ScalingRule.
  * Query the NATS monitoring endpoint (/jsz) to determine the number of pending messages per subject.
  * Based on the result, scale a specific Deployment up or down according to thresholds in the CRD.
#### Use These Technologies:
* Programming language: Go
* Operator framework: Kubebuilder or Operator SDK
* CRD definition:
  ```yaml
  spec:
    deploymentName: string
    namespace: string
    minReplicas: int
    maxReplicas: int
    natsMonitoringURL: string # e.g., http://nats:8222
    subject: string # The queue subject
    scaleUpThreshold: int
    scaleDownThreshold: int
    pollIntervalSeconds: int
  ```
#### Scaling Logic:
* If the number of pending messages on the subject exceeds scaleUpThreshold, increase replicas (up to maxReplicas).
* If it drops below scaleDownThreshold, decrease replicas (down to minReplicas).
* Print each scaling action with reason and timestamp to the pod logs.
* Provide an HTTP endpoint that exposes recent scaling activity.
* Support multiple ScalingRule CRDs concurrently.

#### Testing:
* You must include a test that uses envtest to verify your operator logic.
* The test must be runnable inside a Docker container as part of the home assignment.
#### Documentation:
* Provide a concise README file that includes:
  * How to install dependencies.
  * How to deploy the operator locally (e.g., with kind or minikube).
  * How to apply a sample ScalingRule.
  * How to run the Docker-based envtest.
### Bonus (Optional):
* Use DB of your choice to persist historical scaling actions.
* Provide a Helm chart or Kustomize manifests for deployment.

## Time Estimate
This task is scoped to 5 days. Please submit your solution as a public GitHub repository or a zip
file with the README.

## Notes
* Focus on clean code, extensibility, and observability.
* We expect production-quality resource naming, error handling, and logical separation of concerns.

Good luck!
