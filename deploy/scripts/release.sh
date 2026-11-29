#!/usr/bin/env bash
# Build an image and roll it out as a canary. Argo Rollouts runs the analysis and either promotes it
# or rolls it back on its own; this script only starts the release and reports the verdict.
#
#   release.sh v2                                     # normal release
#   release.sh v2-bad FAULT_SKIP_STOCK_GIVEBACK=true  # drill: a release carrying a defect
#
# Exit code: 0 = promoted, 2 = rolled back by analysis, 1 = error / timeout.
set -euo pipefail
cd "$(dirname "$0")/../.."
source deploy/scripts/lib.sh
VERSION=${1:?usage: release.sh <version> [FAULT_VAR=value ...]}; shift
IMAGE=$IMAGE_REPO:$VERSION
NS=flashsale

build_image "$VERSION"

echo "==> rolling out $IMAGE${*:+ with faults: $*}"
# Rollout is a CRD (no `kubectl set image/env`): rewrite the pod template and replace it.
kubectl -n $NS get rollout flashsale -o json | $PY -c '
import json, sys
image, version, faults = sys.argv[1], sys.argv[2], sys.argv[3:]
r = json.load(sys.stdin)
c = r["spec"]["template"]["spec"]["containers"][0]
c["image"] = image
env = [e for e in c["env"] if not e["name"].startswith("FAULT_") and e["name"] != "APP_VERSION"]
env.append({"name": "APP_VERSION", "value": version})
env += [{"name": k, "value": v} for k, v in (f.split("=", 1) for f in faults)]
c["env"] = env
for k in ("resourceVersion", "uid", "creationTimestamp", "generation", "managedFields"):
    r["metadata"].pop(k, None)
r.pop("status", None)
print(json.dumps(r))
' "$IMAGE" "$VERSION" "$@" | kubectl replace -f - >/dev/null

rollout_field() { kubectl -n $NS get rollout flashsale -o jsonpath="{.status.$1}"; }

# verdict: the new revision becomes stable (promoted) or the rollout aborts (rolled back)
deadline=$((SECONDS + ${TIMEOUT:-900}))
sleep 5
while (( SECONDS < deadline )); do
  phase=$(rollout_field phase); aborted=$(rollout_field abort); step=$(rollout_field currentStepIndex)
  current=$(rollout_field currentPodHash); stable=$(rollout_field stableRS)
  printf '   %s  phase=%-12s step=%s\n' "$(date +%T)" "$phase" "${step:-?}"

  if [[ "$aborted" == "true" ]]; then
    echo "==> ROLLED BACK: canary $VERSION failed analysis; the stable version kept serving"
    run=$(kubectl -n $NS get analysisrun --sort-by=.metadata.creationTimestamp -o name | tail -1)
    kubectl -n $NS get "$run" -o json | $PY -c '
import json, sys
for m in json.load(sys.stdin)["status"].get("metricResults", []):
    last = (m.get("measurements") or [{}])[-1]
    print("   {:<30} {:<12} last={}".format(m["name"], m["phase"], last.get("value")))'
    exit 2
  fi
  if [[ "$phase" == "Healthy" && -n "$current" && "$current" == "$stable" ]]; then
    echo "==> PROMOTED: $VERSION passed technical and business analysis"
    exit 0
  fi
  sleep 15
done
echo "==> timed out waiting for a verdict"
exit 1
