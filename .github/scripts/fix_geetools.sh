#!/usr/bin/env bash
# Applies the Dockerfile's geetools fix to a micromamba environment: removes
# the pip copy and reinstalls the conda package at the version the given
# environment.yml pins.
#
# Usage: fix_geetools.sh <environment name> <environment.yml>
set -euo pipefail

env_name=${1:?usage: fix_geetools.sh <environment name> <environment.yml>}
env_file=${2:?usage: fix_geetools.sh <environment name> <environment.yml>}

version=$(sed -nE 's/^[[:space:]]*-[[:space:]]*geetools=([0-9][0-9.]*)[[:space:]]*$/\1/p' "$env_file")
if [[ -z $version || $version == *$'\n'* ]]; then
  echo "::error::Expected one 'geetools=<version>' conda pin in $env_file, found: ${version:-none}"
  exit 1
fi
micromamba run -n "$env_name" python -m pip uninstall -y geetools || true
micromamba install -y -n "$env_name" -c conda-forge --force-reinstall "geetools=$version"
