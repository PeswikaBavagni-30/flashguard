#!/usr/bin/env bash
# One-time setup of the local platform on the current kubectl context
# (Docker Desktop Kubernetes, or kind in CI):
#   Argo Rollouts, Prometheus/Alertmanager/Grafana, Loki + Alloy, then the flash-sale stack.
set -euo pipefail
cd "$(dirname "$0")/../.."
source deploy/scripts/lib.sh

ROLLOUTS_VERSION=v1.8.3
echo "==> context: $(kubectl config current-context)"

echo "==> Argo Rollouts $ROLLOUTS_VERSION"
kubectl create namespace argo-rollouts --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -n argo-rollouts --server-side --force-conflicts \
  -f "https://github.com/argoproj/argo-rollouts/releases/download/${ROLLOUTS_VERSION}/install.yaml"

echo "==> monitoring (Prometheus, Alertmanager, Grafana, Loki, Alloy)"
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts >/dev/null
helm repo add grafana https://grafana.github.io/helm-charts >/dev/null
helm repo update >/dev/null
helm upgrade --install kube-prometheus-stack prometheus-community/kube-prometheus-stack \
  -n monitoring --create-namespace -f deploy/monitoring/kube-prometheus-stack.values.yaml --wait --timeout 10m
helm upgrade --install loki grafana/loki -n monitoring -f deploy/monitoring/loki.values.yaml --wait --timeout 10m
helm upgrade --install alloy grafana/alloy -n monitoring -f deploy/monitoring/alloy.values.yaml --wait --timeout 5m
kubectl rollout status -n argo-rollouts deploy/argo-rollouts --timeout 3m

echo "==> flash-sale stack"
build_image dev            # the manifests' initial image; later versions go through release.sh
echo "==> building flashguard/incident-agent:dev"
docker build -q -t flashguard/incident-agent:dev incident-agent >/dev/null
if [[ -n "${KIND_CLUSTER:-}" ]]; then kind load docker-image flashguard/incident-agent:dev --name "$KIND_CLUSTER" >/dev/null; fi
kubectl apply -k deploy/k8s
kubectl apply -k deploy/monitoring
kubectl -n flashsale rollout status statefulset/postgres --timeout 5m
kubectl -n flashsale rollout status statefulset/kafka --timeout 5m

kubectl -n flashsale wait rollout/flashsale --for=condition=Available --timeout 5m
kubectl -n flashsale rollout status deploy/shopper-traffic --timeout 5m

cat <<'MSG'

Platform is up.
  Grafana     kubectl -n monitoring port-forward svc/kube-prometheus-stack-grafana 3000:80    (admin / flashguard)
  Prometheus  kubectl -n monitoring port-forward svc/kube-prometheus-stack-prometheus 9090
  Service     kubectl -n flashsale port-forward svc/flashsale 8080
  Drill       deploy/scripts/drill-bad-release.sh
  Agent       kubectl -n flashsale port-forward svc/incident-agent 8090:8000   (GET /incidents)
  Auto-deploy deploy/scripts/gitops-up.sh
MSG
