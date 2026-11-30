#!/usr/bin/env bash
# Release drill: ship a deliberately broken version and prove the pipeline rolls it back by itself.
#
#   drill-bad-release.sh silent   # stock never returned to the gate after declined payments:
#                                 # no 5xx, no latency change; only the business gate can see it
#   drill-bad-release.sh slow     # +400 ms on every purchase (technical latency gate)
#   drill-bad-release.sh errors   # 20% of purchases fail with 500 (technical error gate)
#
# Exit 0 only if the bad canary was rolled back and the system was restored to healthy.
set -euo pipefail
cd "$(dirname "$0")/../.."
source deploy/scripts/lib.sh
NS=flashsale

case "${1:-silent}" in
  silent) FAULT=FAULT_SKIP_STOCK_GIVEBACK=true ;;
  slow)   FAULT=FAULT_CHECKOUT_DELAY=400ms ;;
  errors) FAULT=FAULT_CHECKOUT_ERROR_RATE=0.2 ;;
  *) echo "unknown drill: $1 (silent|slow|errors)"; exit 1 ;;
esac

good_image=$(kubectl -n $NS get rollout flashsale -o jsonpath='{.spec.template.spec.containers[0].image}')
good_version=${good_image##*:}
echo "==> stable version: $good_version; shipping a canary with $FAULT"

# Pause the incident agent so the drill measures the release gates alone (it would abort the canary or
# repair the drift itself).
kubectl -n $NS scale deploy/incident-agent --replicas=0 >/dev/null
trap 'kubectl -n $NS scale deploy/incident-agent --replicas=1 >/dev/null' EXIT

start=$SECONDS
set +e
SKIP_BUILD=1 IMAGE_REPO=${good_image%:*} deploy/scripts/release.sh "$good_version" "$FAULT"
verdict=$?
set -e
elapsed=$((SECONDS - start))

if [[ $verdict -ne 2 ]]; then
  echo "DRILL FAILED: the bad canary was not rolled back (release.sh exit $verdict)"
  exit 1
fi
echo "==> detected and rolled back in ${elapsed}s"

echo "==> restoring the rollout spec to the stable version"
SKIP_BUILD=1 IMAGE_REPO=${good_image%:*} deploy/scripts/release.sh "$good_version" >/dev/null

# A rollback stops new damage; state the bad version already corrupted must be repaired.
echo "==> repairing state: resync the stock gate for sales reporting REDIS_BEHIND"
for sale in $(admin_call GET /api/admin/business-health | $PY -c '
import json, sys
print(" ".join(str(r["saleId"]) for r in json.load(sys.stdin) if "REDIS_BEHIND" in r["violations"]))' | tr -d '\r'); do
  echo "   sale $sale: $(admin_call POST "/api/sales/$sale/resync-gate")"
done

echo "==> DRILL PASSED"
