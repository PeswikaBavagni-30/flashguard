#!/usr/bin/env bash
# CI helper: turn stdin into one GitHub error annotation (readable from the run page without signing in).
#   some-command | deploy/scripts/annotate.sh "title"
title=${1:-diagnostics}
body=$(tail -c 3500 | tr -d '\r')
body=${body//'%'/'%25'}
body=${body//$'\n'/'%0A'}
printf '::error title=%s::%s\n' "$title" "${body:-<empty>}"
