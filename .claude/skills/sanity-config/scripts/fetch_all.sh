#!/usr/bin/env bash
# Fetch prod data for every tehsil in references/tehsils.txt into one cache.
#
#   .claude/skills/sanity-config/scripts/fetch_all.sh [--cache DIR] [--list FILE]
#
# Default cache: ~/.cache/core-stack-sanity-latest. A tehsil's layers that are
# already in the cache are kept, so a rerun only fetches what's missing; to get
# fresh prod data, fetch into a new directory (e.g. --cache
# ~/.cache/core-stack-sanity-$(date +%F)). "api" rows need an API key (set it
# once with set_api_key.py, in your own terminal); "wfs" rows don't.
# Then validate everything with run_all.sh --cache DIR.
set -uo pipefail

SCRIPTS="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LIST="$SCRIPTS/../references/tehsils.txt"
CACHE="$HOME/.cache/core-stack-sanity-latest"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --cache) CACHE="$2"; shift 2 ;;
    --list) LIST="$2"; shift 2 ;;
    -h|--help) sed -n '2,12p' "$0"; exit 0 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done

# The geo libraries live in the conda env; plain python3 lacks pandas.
CONDA="${CONDA:-$(command -v conda || echo "$HOME/miniconda3/bin/conda")}"
PY=("$CONDA" run --no-capture-output -n "${CONDA_ENV:-corestackenv}" python)

if grep -qE '\|[[:space:]]*api[[:space:]]*$' "$LIST"; then
  if ! "${PY[@]}" "$SCRIPTS/fetch_tehsil.py" --check-key; then
    echo "The list has api tehsils; set the key first, or use a list with wfs rows only." >&2
    exit 1
  fi
fi

failed=()
count=0
while IFS='|' read -r state district tehsil source; do
  state="$(echo "$state" | xargs)"; district="$(echo "$district" | xargs)"
  tehsil="$(echo "$tehsil" | xargs)"; source="$(echo "$source" | xargs)"
  [[ -z "$state" || "$state" == \#* ]] && continue
  count=$((count + 1))
  echo "=== $state / $district / $tehsil ($source)"
  extra=()
  [[ "$source" == "wfs" ]] && extra=(--wfs-only)
  # </dev/null: conda run reads stdin, which here is the rest of the list.
  if ! "${PY[@]}" "$SCRIPTS/fetch_tehsil.py" --state "$state" --district "$district" --tehsil "$tehsil" \
      --cache "$CACHE" "${extra[@]}" < /dev/null; then
    failed+=("$state / $district / $tehsil")
  fi
done < "$LIST"

echo
echo "Fetched $((count - ${#failed[@]})) of $count tehsils into $CACHE"
if [[ ${#failed[@]} -gt 0 ]]; then
  printf '  failed: %s\n' "${failed[@]}"
  exit 1
fi
