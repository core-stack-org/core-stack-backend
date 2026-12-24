#!/usr/bin/env bash
# Download admin-boundary data, tehsil_mws, and local-compute base layers
# inside the container onto DATA_DIR (same volume used at runtime).
set -euo pipefail

DATA_DIR="${DATA_DIR:-/var/tmp/core-stack-data}"
BACKEND_DIR="${BACKEND_DIR:-/app}"
APP_ENV_FILE="${APP_ENV_FILE:-$BACKEND_DIR/nrm_app/.env}"
ENV_TEMPLATE="${ENV_TEMPLATE:-$BACKEND_DIR/installation/docker/env.template}"
ADMIN_DIR="$DATA_DIR/base_layers/admin-boundary"
LEGACY_ADMIN_DIR="$DATA_DIR/admin-boundary"
ARCHIVE="$DATA_DIR/admin-boundary.zip"
LEGACY_ARCHIVE="$DATA_DIR/dataset.7z"
EXTRACT="$DATA_DIR/.admin-boundary-extract"
FILE_ID="${ADMIN_BOUNDARY_GDRIVE_ID:-1nwImymR86Zl7gFauD_EtqTiD9txSQxLo}"
TEHSIL_MWS_DIR="$DATA_DIR/base_layers/tehsil_mws"
TEHSIL_MWS_FOLDER_ID="${TEHSIL_MWS_GDRIVE_FOLDER_ID:-1a88TsSH3wX16TXRgSnBNILyXj6DIuD6I}"
GEOCODER_DB_PATH="${CORE_GEOCODER_DB_PATH:-$DATA_DIR/base_layers/geocoder/gazetteer.sqlite}"
GEOCODER_GDRIVE_ID="${CORE_GEOCODER_GDRIVE_ID:-1x9Q3ru-hq572ANKdohkmlQ4rPS-_Pr51}"

admin_boundary_ready() {
    [ -f "$ADMIN_DIR/input/soi_tehsil.geojson" ] \
        && find "$ADMIN_DIR/input" -mindepth 2 -name '*.geojson' -print -quit 2>/dev/null | grep -q .
}

tehsil_mws_ready() {
    [ -d "$TEHSIL_MWS_DIR" ] \
        && find "$TEHSIL_MWS_DIR" -type f \( -name '*.geojson' -o -name '*.gpkg' \) -print -quit 2>/dev/null | grep -q .
}

ensure_gdown() {
    python -c "import gdown" 2>/dev/null || python -m pip install --quiet --user gdown
}

extract_archive() {
    local archive_file="$1"
    local dest_dir="$2"
    mkdir -p "$dest_dir"
    case "${archive_file,,}" in
        *.zip)
            if command -v unzip >/dev/null 2>&1; then
                unzip -oq "$archive_file" -d "$dest_dir"
            else
                7z x -y "$archive_file" -o"$dest_dir"
            fi
            ;;
        *)
            7z x -y "$archive_file" -o"$dest_dir"
            ;;
    esac
}

# Older releases kept the dataset at $DATA_DIR/admin-boundary.
migrate_legacy_layout() {
    [ -d "$LEGACY_ADMIN_DIR" ] && [ -n "$(ls -A "$LEGACY_ADMIN_DIR" 2>/dev/null)" ] || return 0
    if [ -d "$ADMIN_DIR" ] && [ -n "$(ls -A "$ADMIN_DIR" 2>/dev/null)" ]; then
        echo "WARNING: both $LEGACY_ADMIN_DIR and $ADMIN_DIR exist; using $ADMIN_DIR."
        return 0
    fi
    echo "Moving admin-boundary data from $LEGACY_ADMIN_DIR to $ADMIN_DIR ..."
    mkdir -p "$(dirname "$ADMIN_DIR")"
    rm -rf "$ADMIN_DIR"
    mv "$LEGACY_ADMIN_DIR" "$ADMIN_DIR"
}

normalize_nested_layout() {
    local nested="$ADMIN_DIR/admin-boundary"
    if [ -d "$nested" ] && { [ -d "$nested/input" ] || [ -d "$nested/output" ]; }; then
        echo "Normalizing nested admin-boundary layout..."
        mkdir -p "$ADMIN_DIR/input" "$ADMIN_DIR/output"
        if [ -d "$nested/input" ]; then
            find "$nested/input" -mindepth 1 -maxdepth 1 -exec mv -t "$ADMIN_DIR/input" {} +
        fi
        if [ -d "$nested/output" ]; then
            find "$nested/output" -mindepth 1 -maxdepth 1 -exec mv -t "$ADMIN_DIR/output" {} +
        fi
        rm -rf "$nested"
    fi
}

place_extraction() {
    local candidate=""
    local child=""
    rm -rf "$EXTRACT/__MACOSX"

    if [ -d "$EXTRACT/admin-boundary" ] && { [ -d "$EXTRACT/admin-boundary/input" ] || [ -d "$EXTRACT/admin-boundary/output" ]; }; then
        candidate="$EXTRACT/admin-boundary"
    elif [ -d "$EXTRACT/input" ] || [ -d "$EXTRACT/output" ]; then
        candidate="$EXTRACT"
    else
        while IFS= read -r child; do
            [ -n "$child" ] || continue
            if [ -d "$child/admin-boundary/input" ] || [ -d "$child/admin-boundary/output" ]; then
                candidate="$child/admin-boundary"
                break
            fi
            if [ -d "$child/input" ] || [ -d "$child/output" ]; then
                candidate="$child"
                break
            fi
        done < <(find "$EXTRACT" -mindepth 1 -maxdepth 1 -type d ! -name '__MACOSX' | sort)
        if [ -z "$candidate" ]; then
            candidate="$(find "$EXTRACT" -mindepth 1 -maxdepth 1 -type d ! -name '__MACOSX' | sort | head -n 1 || true)"
        fi
    fi

    rm -rf "$ADMIN_DIR"
    mkdir -p "$(dirname "$ADMIN_DIR")"
    if [ -z "$candidate" ]; then
        echo "ERROR: could not detect admin-boundary layout under $EXTRACT"
        return 1
    fi
    if [ "$candidate" = "$EXTRACT" ]; then
        mkdir -p "$ADMIN_DIR"
        find "$candidate" -mindepth 1 -maxdepth 1 ! -name '__MACOSX' -exec mv -t "$ADMIN_DIR" {} +
    else
        mv "$candidate" "$ADMIN_DIR"
    fi
    normalize_nested_layout
    mkdir -p "$ADMIN_DIR/input" "$ADMIN_DIR/output"
}

upsert_env() {
    local file="$1"
    local key="$2"
    local value="$3"
    [ -n "$value" ] || return 0
    mkdir -p "$(dirname "$file")"
    if [ -f "$file" ] && grep -q "^${key}=" "$file"; then
        sed -i "s|^${key}=.*|${key}=${value}|" "$file"
    else
        echo "${key}=${value}" >> "$file"
    fi
}

ensure_django_env() {
    if [ ! -f "$APP_ENV_FILE" ]; then
        if [ ! -f "$ENV_TEMPLATE" ]; then
            echo "ERROR: Django env template missing at $ENV_TEMPLATE"
            return 1
        fi
        echo "Creating ${APP_ENV_FILE} from Docker template..."
        mkdir -p "$(dirname "$APP_ENV_FILE")"
        cp "$ENV_TEMPLATE" "$APP_ENV_FILE"
    fi
    upsert_env "$APP_ENV_FILE" "DATA_DIR" "$DATA_DIR"
    upsert_env "$APP_ENV_FILE" "EXCEL_DIR" "$DATA_DIR/excel_files"
    upsert_env "$APP_ENV_FILE" "S3_ACCESS_KEY" "${S3_ACCESS_KEY:-}"
    upsert_env "$APP_ENV_FILE" "S3_SECRET_KEY" "${S3_SECRET_KEY:-}"
    upsert_env "$APP_ENV_FILE" "S3_REGION" "${S3_REGION:-}"
    upsert_env "$APP_ENV_FILE" "S3_BUCKET" "${S3_BUCKET:-}"
}

download_admin_boundary() {
    mkdir -p "$DATA_DIR"

    if [ "${SKIP_ADMIN_BOUNDARY_DOWNLOAD:-0}" = "1" ]; then
        echo "Skipping admin-boundary download (SKIP_ADMIN_BOUNDARY_DOWNLOAD=1)."
        return 0
    fi

    migrate_legacy_layout

    if [ "${FORCE_DATA_DOWNLOAD:-0}" != "1" ] && admin_boundary_ready; then
        echo "Admin-boundary data already present at $ADMIN_DIR"
        return 0
    fi

    if [ "${FORCE_DATA_DOWNLOAD:-0}" != "1" ]; then
        normalize_nested_layout || true
        if admin_boundary_ready; then
            echo "Admin-boundary data already present at $ADMIN_DIR"
            return 0
        fi
    fi

    rm -rf "$EXTRACT"
    mkdir -p "$EXTRACT"
    # A browser download saved as data/admin-boundary.zip (or legacy data/dataset.7z)
    # is used as is. gdown writes to a .part file first, so an interrupted download
    # is never mistaken for one.
    local active_archive="$ARCHIVE"
    if [ "${FORCE_DATA_DOWNLOAD:-0}" != "1" ] && [ -f "$ARCHIVE" ]; then
        echo "Using existing archive $ARCHIVE"
    elif [ "${FORCE_DATA_DOWNLOAD:-0}" != "1" ] && [ -f "$LEGACY_ARCHIVE" ]; then
        active_archive="$LEGACY_ARCHIVE"
        echo "Using existing legacy archive $LEGACY_ARCHIVE"
    else
        echo "Downloading zipped admin-boundary dataset (first run only)..."
        ensure_gdown
        rm -f "$ARCHIVE" "$ARCHIVE.part"
        gdown "$FILE_ID" -O "$ARCHIVE.part"
        mv "$ARCHIVE.part" "$ARCHIVE"
    fi
    if ! extract_archive "$active_archive" "$EXTRACT"; then
        echo "ERROR: could not extract $active_archive. Delete it and start again to re-download."
        return 1
    fi
    rm -f "$active_archive"
    place_extraction
    rm -rf "$EXTRACT"

    if ! admin_boundary_ready; then
        echo "ERROR: download finished but $ADMIN_DIR/input/soi_tehsil.geojson is missing."
        return 1
    fi

    echo "Admin-boundary data ready at $ADMIN_DIR"
}

download_tehsil_mws() {
    if [ "${SKIP_TEHSIL_MWS_DOWNLOAD:-0}" = "1" ] || [ "${SKIP_LAYER_SETUP:-0}" = "1" ]; then
        echo "Skipping tehsil_mws download (SKIP_TEHSIL_MWS_DOWNLOAD=1)."
        return 0
    fi

    mkdir -p "$TEHSIL_MWS_DIR"

    if [ "${FORCE_DATA_DOWNLOAD:-0}" != "1" ] && tehsil_mws_ready; then
        echo "Tehsil MWS data already present at $TEHSIL_MWS_DIR"
        return 0
    fi

    echo "Downloading tehsil_mws base layers from Google Drive into $TEHSIL_MWS_DIR ..."
    ensure_gdown
    gdown --folder "https://drive.google.com/drive/folders/${TEHSIL_MWS_FOLDER_ID}" -O "$TEHSIL_MWS_DIR" --remaining-ok

    if [ -d "$TEHSIL_MWS_DIR/tehsil_mws" ]; then
        find "$TEHSIL_MWS_DIR/tehsil_mws" -mindepth 1 -maxdepth 1 -exec mv -t "$TEHSIL_MWS_DIR" {} +
        rm -rf "$TEHSIL_MWS_DIR/tehsil_mws"
    fi

    local archive_file=""
    while IFS= read -r archive_file; do
        [ -n "$archive_file" ] || continue
        echo "Extracting $(basename "$archive_file") into $TEHSIL_MWS_DIR ..."
        extract_archive "$archive_file" "$TEHSIL_MWS_DIR"
        rm -f "$archive_file"
    done < <(find "$TEHSIL_MWS_DIR" -maxdepth 1 -type f \( -iname '*.zip' -o -iname '*.7z' \) | sort)

    if [ -d "$TEHSIL_MWS_DIR/tehsil_mws" ]; then
        find "$TEHSIL_MWS_DIR/tehsil_mws" -mindepth 1 -maxdepth 1 -exec mv -t "$TEHSIL_MWS_DIR" {} +
        rm -rf "$TEHSIL_MWS_DIR/tehsil_mws"
    fi
    rm -rf "$TEHSIL_MWS_DIR/__MACOSX"

    echo "Tehsil MWS data ready at $TEHSIL_MWS_DIR"
}

run_layer_setup() {
    local command="$1"
    shift
    echo "Running: python manage.py $command --skip-checks $*"
    python manage.py "$command" --skip-checks "$@"
}

download_local_compute_layers() {
    if [ "${SKIP_BASE_LAYER_DOWNLOAD:-1}" = "1" ] || [ "${SKIP_LAYER_SETUP:-0}" = "1" ]; then
        echo "Skipping local compute base-layer downloads."
        return 0
    fi

    if [ ! -f "$BACKEND_DIR/manage.py" ]; then
        echo "ERROR: manage.py not found at $BACKEND_DIR/manage.py"
        return 1
    fi
    if [ ! -f "$BACKEND_DIR/computing/management/commands/local_compute_layer_setup.py" ]; then
        echo "ERROR: local_compute_layer_setup command is missing from the checkout."
        return 1
    fi

    ensure_django_env
    mkdir -p "$DATA_DIR/base_layers" "$DATA_DIR/excel_files"
    cd "$BACKEND_DIR"
    export DATA_DIR

    echo "Downloading local compute layers into $DATA_DIR ..."
    run_layer_setup local_compute_layer_setup terrain mws lulc_v3
    run_layer_setup local_compute_layer_setup static_layers
    run_layer_setup local_compute_layer_setup tehsil_level
    run_layer_setup local_compute_layer_setup --ensure-soi-tehsil
    echo "Local compute layers ready under $DATA_DIR"
}

download_geocoder_db() {
    if [ "${SKIP_GEOCODER_DOWNLOAD:-0}" = "1" ] || [ "${SKIP_LAYER_SETUP:-0}" = "1" ]; then
        echo "Skipping geocoder gazetteer download (SKIP_GEOCODER_DOWNLOAD=1)."
        return 0
    fi

    if [ "${FORCE_DATA_DOWNLOAD:-0}" != "1" ] && [ -s "$GEOCODER_DB_PATH" ]; then
        echo "Geocoder gazetteer already present at $GEOCODER_DB_PATH"
        return 0
    fi

    mkdir -p "$(dirname "$GEOCODER_DB_PATH")"
    echo "Downloading core-geocoder gazetteer into $GEOCODER_DB_PATH ..."
    if command -v core-geocoder >/dev/null 2>&1; then
        core-geocoder download --output "$GEOCODER_DB_PATH" --force \
            || core-geocoder download --gdrive-id "$GEOCODER_GDRIVE_ID" --output "$GEOCODER_DB_PATH" --force
    else
        echo "WARNING: core-geocoder CLI not installed; skipping gazetteer download."
        return 0
    fi
    echo "Geocoder gazetteer ready at $GEOCODER_DB_PATH"
}

mkdir -p "$DATA_DIR"

if [ "${BASH_SOURCE[0]}" = "$0" ]; then
    download_admin_boundary
    download_tehsil_mws
    download_geocoder_db
    download_local_compute_layers
fi
