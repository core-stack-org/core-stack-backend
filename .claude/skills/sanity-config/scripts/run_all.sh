#!/usr/bin/env bash
# Check every sanity config, run the unit tests, then validate every config on
# every tehsil in the cache and save the report.
#
#   .claude/skills/sanity-config/scripts/run_all.sh [--cache DIR] [--mutation] [validate.py options]
#
# Default cache: ~/.cache/core-stack-sanity-latest (fill it with fetch_all.sh).
# The report is written to <cache>/reports/validate-<date-time>.txt and a
# summary (failed checks per config) is printed. --mutation also runs
# mutation_check.py (slow: it re-validates once per check). Other options go to
# validate.py, e.g. --configs drought_frequency --tehsils kerala__alappuzha__kuttanad.
# Exit: 0 all passed, 1 some check failed, 2 a config doesn't load, a test fails or validation stops early.
set -uo pipefail

SCRIPTS="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$SCRIPTS/../../../.." && pwd)"
CACHE="$HOME/.cache/core-stack-sanity-latest"
MUTATION=0
PASS=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --cache) CACHE="$2"; shift 2 ;;
    --mutation) MUTATION=1; shift ;;
    -h|--help) sed -n '2,12p' "$0"; exit 0 ;;
    *) PASS+=("$1"); shift ;;
  esac
done

CONDA="${CONDA:-$(command -v conda || echo "$HOME/miniconda3/bin/conda")}"
PY=("$CONDA" run --no-capture-output -n "${CONDA_ENV:-corestackenv}" python)
cd "$REPO" || exit 2

echo "== configs"
"${PY[@]}" -m computing.sanity.run_validation --check-configs || exit 2
echo "== unit tests"
"${PY[@]}" -m unittest discover -s computing/sanity/tests -t . 2>&1 | tail -3
[[ ${PIPESTATUS[0]} -eq 0 ]] || exit 2

mkdir -p "$CACHE/reports"
REPORT="$CACHE/reports/validate-$(date +%F-%H%M).txt"
echo "== validate ($CACHE)"
"${PY[@]}" "$SCRIPTS/validate.py" --cache "$CACHE" --no-matches "${PASS[@]}" > "$REPORT" 2>&1
if [[ $? -ne 0 ]]; then
  tail -5 "$REPORT"
  echo "validate.py stopped early; the report is incomplete: $REPORT" >&2
  exit 2
fi

# Per config: forms checked, forms that failed, and failed checks.
awk '
  /^== / { cfg = $2; order[++n] = cfg; next }
  / (vector|excel): (PASSED|FAILED)/ {
    forms[cfg]++
    if ($0 ~ /FAILED/) { bad[cfg]++; match($0, /failed=[0-9]+/); checks[cfg] += substr($0, RSTART + 7, RLENGTH - 7) }
  }
  /CONFIG ERROR/ { err[cfg] = 1 }
  END {
    printf "%-34s %6s %6s %8s\n", "config", "forms", "failed", "checks"
    for (i = 1; i <= n; i++) {
      c = order[i]
      printf "%-34s %6d %6d %8d%s\n", c, forms[c], bad[c], checks[c], (err[c] ? "  CONFIG ERROR" : "")
      tf += bad[c]; tc += checks[c]
    }
    printf "%-34s %6s %6d %8d\n", "total", "", tf, tc
  }' "$REPORT"
echo "report: $REPORT"

status=0
grep -q "FAILED\|CONFIG ERROR" "$REPORT" && status=1

if [[ $MUTATION -eq 1 ]]; then
  MREPORT="$CACHE/reports/mutation-$(date +%F-%H%M).txt"
  echo "== mutation check"
  "${PY[@]}" "$SCRIPTS/mutation_check.py" --cache "$CACHE" "${PASS[@]}" > "$MREPORT" 2>&1
  sed -n '/^== summary/,$p' "$MREPORT"
  echo "report: $MREPORT"
fi
exit $status
