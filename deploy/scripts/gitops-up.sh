#!/usr/bin/env bash
# Auto-deploy on the local cluster: install Argo CD and point it at this repo (deploy/gitops on main).
# Run after cluster-up.sh. From then on every green push to main is deployed without touching the cluster.
set -euo pipefail
cd "$(dirname "$0")/../.."
ARGOCD_VERSION=v2.14.11
kubectl create namespace argocd --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -n argocd --server-side --force-conflicts \
  -f "https://raw.githubusercontent.com/argoproj/argo-cd/${ARGOCD_VERSION}/manifests/install.yaml"
kubectl -n argocd rollout status deploy/argocd-repo-server --timeout 5m
kubectl apply -f deploy/gitops/argocd-app.yaml
echo "Argo CD is syncing deploy/gitops from main."
echo "UI: kubectl -n argocd port-forward svc/argocd-server 8443:443  (user admin, password:"
echo "    kubectl -n argocd get secret argocd-initial-admin-secret -o jsonpath='{.data.password}' | base64 -d)"
