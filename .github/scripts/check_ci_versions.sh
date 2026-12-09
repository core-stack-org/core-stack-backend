#!/usr/bin/env bash
# Fails if the Postgres image in the CI workflow differs from the one in
# docker-compose.yml, so a version bump there can't leave CI testing against
# an older database.
#
# Usage: check_ci_versions.sh <checkout>
set -euo pipefail

root=${1:?usage: check_ci_versions.sh <checkout>}

# Prints each distinct postgres image tag in a file, one per line.
postgres_tags() {
  sed -nE 's/^[[:space:]]*image:[[:space:]]*postgres:([^[:space:]@]+).*/\1/p' "$1" | sort -u
}

compose=$(postgres_tags "$root/docker-compose.yml")
ci=$(postgres_tags "$root/.github/workflows/tests.yml")

if [[ -z $compose || $compose == *$'\n'* ]]; then
  echo "::error::Expected one postgres image tag in docker-compose.yml, found: ${compose:-none}"
  exit 1
fi
if [[ $ci != "$compose" ]]; then
  echo "::error::CI uses postgres:${ci:-none} but docker-compose.yml uses postgres:$compose. Update .github/workflows/tests.yml."
  exit 1
fi
echo "Postgres image matches docker-compose.yml: postgres:$compose"
