#!/usr/bin/env bash
# aoi-init: the backend apps keep no migrations in git, so generate them here
# (as installation/docker/database-init.sh does), then migrate. The aoi app's
# own migrations are in git.
set -euo pipefail
cd "${BACKEND_DIR:-/app}"

find . -maxdepth 2 -name apps.py -type f -print0 |
    while IFS= read -r -d '' apps_file; do
        dir="$(dirname "$apps_file")/migrations"
        mkdir -p "$dir"
        touch "$dir/__init__.py"
    done

python manage.py makemigrations --skip-checks --noinput
python manage.py migrate --noinput
