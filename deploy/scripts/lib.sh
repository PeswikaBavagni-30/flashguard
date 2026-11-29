# shellcheck shell=bash
# shared helpers for the deploy scripts
# a python that actually runs (on Windows `python3` can be a Microsoft Store stub)
PY=""
for candidate in python3 python; do
  if command -v "$candidate" >/dev/null && "$candidate" -c 'import json' >/dev/null 2>&1; then PY=$candidate; break; fi
done
[[ -n "$PY" ]] || { echo "python 3 is required" >&2; exit 1; }

IMAGE_REPO=${IMAGE_REPO:-flashguard/flashsale-service}

build_image() {  # build_image <tag>
  local image="$IMAGE_REPO:$1"
  if [[ "${SKIP_BUILD:-}" != "1" ]]; then
    echo "==> building $image"
    docker build -q -t "$image" flashsale-service >/dev/null
  fi
  if [[ -n "${KIND_CLUSTER:-}" ]]; then kind load docker-image "$image" --name "$KIND_CLUSTER" >/dev/null; fi
}

admin_call() {  # admin_call <METHOD> <path>: call the service API from inside the cluster
  local token
  token=$(kubectl -n flashsale get secret flashsale-secrets -o jsonpath='{.data.ADMIN_TOKEN}' | base64 -d)
  kubectl -n flashsale run "admin-call-$RANDOM" --rm -i --quiet --restart=Never --image=curlimages/curl:8.11.1 -- \
    curl -s -X "$1" -H "X-Admin-Token: $token" "http://flashsale:8080$2"
}
