# Docker installation

Runs the CoRE Stack backend with PostgreSQL, Redis, GeoServer and Celery in
Docker. Nothing else is installed on the host.

When it is done you have:

- the API and Django admin at http://localhost:8000
- GeoServer at http://localhost:8080/geoserver

## 1. Before you start

| You need | Check |
| --- | --- |
| Docker Engine with Compose v2 | `docker compose version` |
| Your user can run Docker (member of the `docker` group) | `docker ps` works without `sudo` |
| git | `git --version` |
| About 20 GB free disk, plus space for the [data](#data-for-local-compute) you add | `df -h .` |
| Ports 8000, 8080 and 5432 free | `ss -ltn \| grep -E ':(8000\|8080\|5432) '` prints nothing |

For the GPU jobs you also need an NVIDIA driver and the
[NVIDIA Container Toolkit](https://docs.nvidia.com/datacenter/cloud-native/container-toolkit/latest/install-guide.html).
This must print your GPU:

```bash
docker run --rm --gpus all nvidia/cuda:12.9.0-base-ubuntu22.04 nvidia-smi
```

On a network that only reaches the internet through a proxy (for example a
campus network), read [Behind a proxy](#behind-a-proxy) first.

If this machine already has CoRE Stack containers or images from an earlier
installation, [remove them](#remove-an-earlier-installation) first.

## 2. Install

**1. Get the code**

```bash
git clone https://github.com/core-stack-org/core-stack-backend.git
cd core-stack-backend
```

**2. Create the settings file**

```bash
cp installation/docker/env.template nrm_app/.env
chmod 600 nrm_app/.env
```

`nrm_app/.env` holds every setting and password. Docker Compose and Django
both read it.

**3. Edit `nrm_app/.env`**

Set the admin account you will log in with:

```dotenv
DJANGO_SUPERUSER_USERNAME=admin
DJANGO_SUPERUSER_EMAIL=you@example.com
DJANGO_SUPERUSER_PASSWORD='choose-a-password'
```

On a machine with an NVIDIA GPU, uncomment this line (see
[GPU and long jobs](#gpu-and-long-jobs)):

```dotenv
COMPOSE_PROFILES=heavy
```

Leave everything else as it is for now.

**4. Optional: download admin boundaries and `tehsil_mws` yourself**

The first start downloads the zipped admin-boundary archive from Google Drive
and extracts it to `data/base_layers/admin-boundary/` (`input/` and `output/`),
and downloads `tehsil_mws` into `data/base_layers/tehsil_mws/`. To use a
browser download instead, which is often faster, download the zipped admin
boundaries from
[here](https://drive.google.com/file/d/1nwImymR86Zl7gFauD_EtqTiD9txSQxLo/view?usp=drive_link)
and save it as `data/admin-boundary.zip` in the repository, and download
`tehsil_mws` from
[this folder](https://drive.google.com/drive/folders/1a88TsSH3wX16TXRgSnBNILyXj6DIuD6I?usp=drive_link)
into `data/base_layers/tehsil_mws/`. Data left at the old
`data/admin-boundary/` location is moved automatically.

**5. Build and start**

```bash
docker compose --env-file nrm_app/.env up -d --build
```

The first run takes 5 to 60 minutes, depending on your connection. The
command waits while the database is set up and the data is downloaded; let
it finish. If it is interrupted, run the same command again.

Every Compose command needs `--env-file nrm_app/.env`, and must be run
from the repository root.

**6. Check that it works**

```bash
docker compose --env-file nrm_app/.env ps -a
```

- `app-init`, `database-init`, `geoserver-init`, `data-download` and
  `gee-config` show `Exited (0)`.
- `backend`, `postgres`, `redis` and `geoserver` show `Up (healthy)`.
- The `celery-*` workers show `Up`. `celery-heavy` is there only with
  `COMPOSE_PROFILES=heavy`.

If a job shows a non-zero exit code, read its log:
`docker compose --env-file nrm_app/.env logs <service>`.

Log in to the API. This reads the username and password from `nrm_app/.env`
and keeps the token in `$TOKEN` for the requests in
[Test the APIs](#test-the-apis):

```bash
export no_proxy=localhost,127.0.0.1 NO_PROXY=localhost,127.0.0.1
TOKEN=$(set -a; . nrm_app/.env; set +a; python3 -c '
import json, os, urllib.request
req = urllib.request.Request("http://localhost:8000/api/v1/auth/login/",
    data=json.dumps({"username": os.environ["DJANGO_SUPERUSER_USERNAME"],
                     "password": os.environ["DJANGO_SUPERUSER_PASSWORD"]}).encode(),
    headers={"Content-Type": "application/json"})
print(json.load(urllib.request.urlopen(req))["access"])')
echo "${TOKEN:0:20}"
```

It prints the start of a token (`eyJhbGci...`). You can also log in to
Django admin at http://localhost:8000/admin/.

## 3. What to set up next

The stack now runs. Set up only what you need:

| To | Set up |
| --- | --- |
| Compute layers locally (LULC, hydrology, runoff) | [Data for local compute](#data-for-local-compute) |
| Run Google Earth Engine jobs | [Google Earth Engine](#google-earth-engine) |
| Download ET (evapotranspiration) data | [NASA Earthdata](#nasa-earthdata) |
| Run the GPU and multi-hour jobs | [GPU and long jobs](#gpu-and-long-jobs) |
| Work behind a proxy | [Behind a proxy](#behind-a-proxy) |

Other settings are listed in [Settings](#settings).

## Data for local compute

Local computation (`"compute": "local"` in a request) reads its inputs from
`data/base_layers/`. All of it is in
[this Google Drive folder](https://drive.google.com/drive/folders/1MpWl10qo8-x_GsTnD7Z1S0XLHwUQC37b),
in the same layout as `data/base_layers/`. Download what you need and place
it at the same path, for example as shown below.

| Data | Download | Place at `data/base_layers/` |
| --- | --- | --- |
| Terrain (569 MB) | [Download](https://drive.google.com/file/d/1PJG5pWOZSU6fp9YvtexBO_2AxdNABjpl/view) | `terrain_raster_fabdam_pan_india.tif` |
| Soil (6 MB) | [Download](https://drive.google.com/drive/folders/1DSjWNYBubQtcgQ1HdqDWgFI_crtJqK-E) | `soil/hysogs_india_250m_4326.tif` |
| LULC, one file per year (63 GB) | [Download](https://drive.google.com/file/d/1VO0iyDnLevTFqV-sk_apFUtkC8cuYnYP/view) | `lulc/lulc_v3_<year>_<year+1>.tif` |
| India boundary (8 MB) | [Download](https://drive.google.com/drive/folders/1DSjWNYBubQtcgQ1HdqDWgFI_crtJqK-E) | `PanIndia_Boundaries/india_state_outer_no_islands.geojson` |
| Aquifer (102 MB) | [Download](https://drive.google.com/drive/folders/1DSjWNYBubQtcgQ1HdqDWgFI_crtJqK-E) | `aquifer/aquifer.geojson` |
| Microwatersheds (5.4 GB) | [Download](https://drive.google.com/drive/folders/1MpWl10qo8-x_GsTnD7Z1S0XLHwUQC37b) | `static_layers/mws/Microwatershed_v2_with_details.geojson` |
| Admin boundary (zipped) | [Download](https://drive.google.com/file/d/1nwImymR86Zl7gFauD_EtqTiD9txSQxLo/view?usp=drive_link) | `admin-boundary/input/`, `admin-boundary/output/` |
| SOI tehsils only (316 MB, already in Admin boundary) | [Download](https://drive.google.com/drive/folders/1MpWl10qo8-x_GsTnD7Z1S0XLHwUQC37b) | `admin-boundary/input/soi_tehsil.geojson` |
| Tehsil mws | [Download](https://drive.google.com/drive/folders/1a88TsSH3wX16TXRgSnBNILyXj6DIuD6I?usp=drive_link) | `tehsil_mws/<state>/<district>/<block>/filtered_mws_<district>_<block>_uid.geojson` |
| Runoff (164 GB) | [Download](https://drive.google.com/file/d/1kUM0wUcpbx8XdM-ZbZOTQW770EGYAD22/view) | `hydrology/runoff/` |
| ET (114 GB) | [Download](https://drive.google.com/file/d/1kUM0wUcpbx8XdM-ZbZOTQW770EGYAD22/view) | `hydrology/et/` |
| Pan-India annual hydrology (20 GB) | [Download](https://drive.google.com/file/d/1kUM0wUcpbx8XdM-ZbZOTQW770EGYAD22/view) | `hydrology/annual/` |

Files can be added while the stack runs; no restart is needed.

Runoff, ET and pan-India annual hydrology can also be generated with the
APIs in [Test the APIs](#test-the-apis), but that takes many hours.
Tehsil hydrology needs the pan-India annual layer for every year it covers;
the API tells you which years are missing.

With S3 credentials for the CoRE Stack datasets bucket, terrain, LULC,
aquifer and microwatersheds can be downloaded automatically: set
`S3_ACCESS_KEY`, `S3_SECRET_KEY`, `S3_REGION`, `S3_BUCKET` and
`SKIP_BASE_LAYER_DOWNLOAD=0`, then run
`docker compose --env-file nrm_app/.env run --rm data-download`.

## Google Earth Engine

You need a Google Cloud service account with Earth Engine access and its JSON
key.

1. Open http://localhost:8000/admin/gee_computing/geeaccount/add/ and log in.
2. Fill in a name, the `client_email` from the JSON as the service account
   email, and upload the JSON as the credentials file. Save.
3. Open the account again, set **Helper account** to the same account, and
   save.
4. The account id is the number in the page address
   (`.../geeaccount/1/change/`). Put it in `nrm_app/.env`:

   ```dotenv
   GEE_DEFAULT_ACCOUNT_ID=1
   GEE_HELPER_ACCOUNT_ID=1
   ```

5. Apply it:

   ```bash
   docker compose --env-file nrm_app/.env up -d --force-recreate
   ```

The key is stored encrypted in the database and the uploaded file is deleted,
so keep your own copy. The encryption key is `FERNET_KEY` in `nrm_app/.env`;
if it changes, upload the JSON again.

## NASA Earthdata

The ET download (`/api/v1/et_download/`) fetches FLDAS data from NASA GES
DISC.

1. Create an account at https://urs.earthdata.nasa.gov.
2. In your profile, under **Applications → Authorized Apps**, approve
   **NASA GESDISC DATA ARCHIVE**.
3. Put the login in `nrm_app/.env`. Keep the single quotes if the password
   contains `$`:

   ```dotenv
   USERNAME_GESDISC=your-username
   PASSWORD_GESDISC='your-password'
   ```

4. Apply it:

   ```bash
   docker compose --env-file nrm_app/.env up -d --force-recreate
   ```

A wrong password or an unapproved application makes the task fail with an
HTML page from GES DISC in the `celery-heavy` log.

## GPU and long jobs

Four endpoints start jobs that run for hours:

| Endpoint | Uses the GPU |
| --- | --- |
| `/api/v1/runoff_gpu/` | yes |
| `/api/v1/et_download/` | no |
| `/api/v1/pan-india/hydrology_annual/` | no |
| `/api/v1/pan-india/hydrology_fortnightly/` | no |

They run on the `celery-heavy` worker, one at a time, so they never block
the other layers. `COMPOSE_PROFILES=heavy` in `nrm_app/.env` creates that
worker and gives it the GPU. Without it, these four endpoints answer `503`.

To run the three CPU jobs on a machine without a GPU, set both:

```dotenv
COMPOSE_PROFILES=heavy
GPU_AVAILABLE=False
```

After changing the profile, run
`docker compose --env-file nrm_app/.env up -d --remove-orphans`.

Check that the worker sees the GPU:

```bash
docker compose --env-file nrm_app/.env exec celery-heavy nvidia-smi
```

## Behind a proxy

Image pulls are done by the Docker daemon, which needs its own proxy
setting: see [Docker daemon proxy](https://docs.docker.com/engine/daemon/proxy/).
`docker info | grep -i proxy` shows the current one.

Builds and containers use the proxy from your shell. If `http_proxy` and
`https_proxy` are exported, nothing else is needed. Otherwise uncomment and
set these in `nrm_app/.env`:

```dotenv
HTTP_PROXY=http://proxy.example.org:3128
HTTPS_PROXY=http://proxy.example.org:3128
```

For your own `curl` calls to the stack, keep local addresses off the proxy:

```bash
export no_proxy=localhost,127.0.0.1 NO_PROXY=localhost,127.0.0.1
```

## Settings

All in `nrm_app/.env`. After a change, run
`docker compose --env-file nrm_app/.env up -d --force-recreate`.

| Setting | Default | Meaning |
| --- | --- | --- |
| `CORESTACK_HOST_DATA_DIR` | `.` | Where `data/`, `gee_confs/` and `backups/` live on the host. Set before the first start. |
| `BACKEND_PORT`, `GEOSERVER_PORT`, `POSTGRES_PORT` | `8000`, `8080`, `5432` | Host ports, bound to `127.0.0.1` only. |
| `DB_PASSWORD`, `GEOSERVER_PASSWORD` | placeholders | Change before the first start on any shared machine. |
| `CELERY_NRM_CONCURRENCY` | `3` | Layer jobs that run in parallel. |
| `SKIP_ADMIN_BOUNDARY_DOWNLOAD` | `0` | `1` skips the admin-boundary download. |
| `SKIP_BASE_LAYER_DOWNLOAD` | `1` | `0` downloads base layers from S3 (needs S3 credentials). |
| `SKIP_TEHSIL_MWS_DOWNLOAD` | `0` | `1` skips downloading `tehsil_mws` from Google Drive. |
| `CELERY_TASK_ALWAYS_EAGER` | `False` | Keep `False`. `True` runs every task inside the web server and bypasses the workers. |

## Test the APIs

Log in first ([step 6](#2-install)). Each request answers at once and queues
a task; follow it in the worker log, for example
`docker compose --env-file nrm_app/.env logs -f celery-nrm`.

```bash
api() { curl -s -X POST "http://localhost:8000/api/v1/$1/" \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' -d "$2"; echo; }
```

| Test | Request | Worker | Output |
| --- | --- | --- | --- |
| LULC | `api lulc_vector '{"compute":"local","state":"karnataka","district":"raichur","block":"devadurga","start_year":2023,"end_year":2023}'` | `celery-nrm` | `data/lulc/lulc_vector_local/...`, GeoServer workspace `lulc_vector` |
| Tehsil hydrology | `api hydrology_annual '{"compute":"local","state":"karnataka","district":"raichur","block":"devadurga","start_year":2017,"end_year":2024}'` | `celery-nrm` | `data/hydrology/hydrology_local/...`, GeoServer workspace `mws_layers` |
| ET download | `api et_download '{"compute":"local","pan_india":true,"start_date":"2023-07-01","end_date":"2023-07-03"}'` | `celery-heavy` | `data/base_layers/hydrology/et/` |
| Pan-India annual | `api pan-india/hydrology_annual '{"compute":"local","start_year":2017,"end_year":2018}'` | `celery-heavy` | `data/base_layers/hydrology/annual/` |
| Pan-India fortnightly | `api pan-india/hydrology_fortnightly '{"compute":"local","start_year":2017,"end_year":2018}'` | `celery-heavy` | `data/base_layers/hydrology/fortnightly/` |
| Runoff (hours) | `api runoff_gpu '{"compute":"local","pan_india":true,"start_year":2023,"end_year":2024}'` | `celery-heavy` | `data/base_layers/hydrology/runoff/` |

Tehsil hydrology needs `start_year` 2017. Pan-India requests take one year
per call: `end_year` is `start_year + 1`.

## Everyday use

```bash
docker compose --env-file nrm_app/.env ps            # status
docker compose --env-file nrm_app/.env logs -f backend
docker compose --env-file nrm_app/.env stop          # stop, keep everything
docker compose --env-file nrm_app/.env up -d         # start again
```

After `git pull`:

```bash
docker compose --env-file nrm_app/.env up -d --build --force-recreate
```

Commands that write files, such as `manage.py` commands, should run as your
user so the files stay yours:

```bash
docker compose --env-file nrm_app/.env exec --user "$(id -u):$(id -g)" backend python manage.py <command>
```

`docker compose --env-file nrm_app/.env down -v` deletes the database,
GeoServer and Redis data. `data/` on the host is kept.

## Remove an earlier installation

This deletes the containers, the database, GeoServer and Redis data, the
images and the build cache. `data/` on the host is kept.

```bash
docker compose -p core-stack down --volumes --remove-orphans
docker rmi corestack-backend-local:latest postgres:16-bookworm redis:7-alpine kartoza/geoserver:2.24.4 alpine:3.20
docker builder prune -af
```

`No such image` for one of the images is fine. Check that nothing is left;
each command prints only its header, and the last prints nothing:

```bash
docker ps -a --filter name=core-stack
docker volume ls --filter name=core-stack
docker network ls --filter name=corestack
docker images | grep -E 'corestack|postgres|redis|geoserver|alpine'
```

To also delete the downloaded and computed data, remove `data/` in the
repository, or under `CORESTACK_HOST_DATA_DIR` if you set it:

```bash
rm -rf data
```

Use `sudo` if an older installation left files owned by root. The next start
downloads the admin boundaries again; see [step 4](#2-install) to use your own
copy.

## Troubleshooting

| Problem | Cause and fix |
| --- | --- |
| `curl` to `localhost` returns `503` | Your proxy is answering. `export no_proxy=localhost,127.0.0.1 NO_PROXY=localhost,127.0.0.1`. |
| `backend` never starts | An init job failed. `ps -a` shows which; read its log. |
| Build fails at `apt-get` or `pip` | No internet from the build. See [Behind a proxy](#behind-a-proxy). |
| `Missing Pan-India hydrology annual base layer(s)` | Tehsil hydrology needs the pan-India annual layer for those years. Add it from [Data](#data-for-local-compute) or generate it. |
| `JSONDecodeError` or missing MWS on a tehsil request | `data/base_layers/tehsil_mws/<state>/<district>/<block>/filtered_mws_<district>_<block>_uid.geojson` is missing. |
| The four long-job endpoints return `503` | `COMPOSE_PROFILES=heavy` is not set. See [GPU and long jobs](#gpu-and-long-jobs). |
| `Earth Engine client library not initialized` in logs | Earth Engine is not set up. Harmless for local compute. |
| `401` from `geoserver.core-stack.org` in logs | The STAC catalog step uses the public CoRE Stack GeoServer. The layer itself is saved and published locally. |
| Admin page has no styling | The CSS and JS under `/static/` are not being served. See [Static files](#static-files). |
| `Permission denied` on files in the repository | Left by an older setup that ran as root. `docker compose --env-file nrm_app/.env up -d` gives them back to you. |
| A second copy of the repository uses the first one's database | All copies share the Compose project name `core-stack`. Run one installation per machine. |

If the general, NRM, or layer bulk Celery workers are stuck, this command
force-stops all three containers and interrupts any tasks they are running.

```bash
docker kill core-stack-celery-general-1 core-stack-celery-nrm-1 core-stack-celery-layer-bulk-1
```

To stop a long job that is running on `celery-heavy`:

```bash
docker compose --env-file nrm_app/.env kill celery-heavy
docker compose --env-file nrm_app/.env exec celery-nrm celery -A nrm_app purge -Q heavy -f
docker compose --env-file nrm_app/.env exec redis redis-cli del unacked unacked_index
docker compose --env-file nrm_app/.env up -d celery-heavy
```

Without the `purge` and `redis-cli` steps the job starts again when the worker
restarts.
The `redis-cli` step also drops tasks started but not finished on other
workers.

### Static files

`database-init` runs `collectstatic` on every start, which copies the admin,
Swagger and REST framework assets into `static/` in the repository. The
`backend` container serves them from there through WhiteNoise, because
gunicorn does not serve static files by itself.

If the admin at <http://localhost:8000/admin/> has no styling, check each
step in turn:

```bash
# 1. Did collectstatic run? Look for "N static files copied to '/app/static'".
docker compose --env-file nrm_app/.env logs database-init | grep -i "static files"

# 2. Are the files on the host?
ls static/admin/css/base.css

# 3. Are they served? Expect 200.
curl -s -o /dev/null -w '%{http_code}\n' http://localhost:8000/static/admin/css/base.css

# 4. Is WhiteNoise in the image? Expect a version number.
docker compose --env-file nrm_app/.env exec backend python -c "import whitenoise; print(whitenoise.__version__)"
```

- Step 1 or 2 fails: run collectstatic yourself, then restart the backend:

  ```bash
  docker compose --env-file nrm_app/.env exec --user "$(id -u):$(id -g)" backend python manage.py collectstatic --noinput
  docker compose --env-file nrm_app/.env restart backend
  ```

- Step 3 returns `404` and step 4 fails with `ModuleNotFoundError`: the image
  was built before WhiteNoise was added. Rebuild it:

  ```bash
  docker compose --env-file nrm_app/.env up -d --build --force-recreate
  ```

- Step 3 returns `404` and step 4 works: WhiteNoise looks for the files when
  the backend starts, so files collected after that are not served yet. Run
  `docker compose --env-file nrm_app/.env restart backend`.

## Running on a server

- Change `DB_PASSWORD`, `GEOSERVER_PASSWORD` and the admin password before
  the first start.
- Set `DEBUG=False`, and `ALLOWED_HOSTS` to the server's host name.
- Keep ports bound to `127.0.0.1`; put an HTTPS reverse proxy in front.
- Set `CORESTACK_HOST_DATA_DIR` to a path on a disk with room for the data,
  for example `/srv/core-stack-data`.
- Back up the database regularly:
  `docker compose --env-file nrm_app/.env --profile maintenance run --rm database-backup`
  writes a dump to `backups/postgres/`.

## After a Git pull or code change

The code is bind-mounted, so edited files become visible inside containers
immediately. However, Gunicorn and Celery load Python code at startup and must
be restarted to run updated code.

A plain `docker compose up -d` does **not** restart services when their
configuration and image have not changed.

### Which command should I run?

| What changed? | Action | Why? |
| --- | --- | --- |
| Python code only (views, tasks, utilities) | Restart application services | Reloads Python code quickly |
| Django models (`models.py`), or unsure what changed | Recreate services | Reruns `database-init` (`makemigrations`, `migrate`, `collectstatic`) |
| `docker-compose.yml` or `nrm_app/.env` | `up -d` | Recreates services affected by configuration changes |
| `environment.yml`, `Dockerfile`, or `installation/docker/*.sh` | Rebuild and recreate | Applies dependency or image build changes |

**Python code only:**

```bash
docker compose --env-file nrm_app/.env restart \
  backend celery-nrm celery-general celery-geoserver celery-layer-bulk
```

Add `celery-heavy` or `celery-beat` if you enabled the `heavy` or `periodic`
profile.

**Models changed, or unsure what changed:**

```bash
docker compose --env-file nrm_app/.env up -d --force-recreate
```

**Compose configuration or `.env` changed:**

```bash
docker compose --env-file nrm_app/.env up -d
```

**Dependencies or image build changed:**

```bash
docker compose --env-file nrm_app/.env up -d --build --force-recreate
```

> [!NOTE]
> `database-init` runs migrations and collects static files only when services
> are recreated. A plain `restart` does not rerun the one-shot init jobs.

### Default workflow after `git pull`

```bash
docker compose --env-file nrm_app/.env up -d --force-recreate
```

Only add `--build` when dependencies or build instructions changed. Check what
the last pull changed:

```bash
git diff --stat HEAD@{1} HEAD -- \
  installation/environment.yml Dockerfile installation/docker/
```

If this shows nothing, a rebuild is unnecessary. An unnecessary rebuild is
usually quick when the Docker build cache is valid, but this is not
guaranteed.

### Updating `environment.yml`

Changing `environment.yml` invalidates the cached Conda environment layer, so
the next build downloads the whole environment again, roughly **2 GB**. This is
slow and can fail on slower connections with
`Download error (28) Timeout was reached`.

To add a single package, prefer a separate `RUN ... pip install` step in the
`Dockerfile`, after the `micromamba create` step, rather than modifying the
Conda environment. WhiteNoise is installed this way.

> [!TIP]
> If you must change `environment.yml`, make the Conda step more tolerant of
> slow downloads first: raise the download timeout with
> `MAMBA_REMOTE_CONNECT_TIMEOUT_SECS=1800` on that `RUN` line, and add
> `--mount=type=cache,target=/opt/conda/pkgs` (dropping `micromamba clean`) so
> packages downloaded by a failed attempt are kept for the next one.

## Troubleshooting failed initialization

If an init job fails after a pull, `docker compose --env-file nrm_app/.env ps -a`
shows it as `Exited (1)` and the services that depend on it do not start.

Inspect its logs:

```bash
docker compose --env-file nrm_app/.env logs database-init
```

A common cause is a model change that `makemigrations` cannot handle without an
interactive answer, for example adding a required field without a default.

Fix the model or migration issue, then recreate:

```bash
docker compose --env-file nrm_app/.env up -d --force-recreate
```

## PostgreSQL data persistence

PostgreSQL data lives in the `postgres_data` Docker volume, not in the
container, so recreating the container keeps it. Changes made by hand inside a
container outside its volumes and mounts, such as `apt install` or `pip install`,
are lost when the container is recreated.

### Safe operations vs. destructive operations

| Preserves persistent data | Can delete data or volumes |
| --- | --- |
| `up -d --force-recreate` | `docker compose ... down -v` |
| `up -d --build` | `docker volume rm core-stack_postgres_data` |
| `restart`, `stop`, `start` | `docker system prune --volumes` (may remove unused volumes) |
| `down` without `-v` | [Remove an earlier installation](#remove-an-earlier-installation) |
| Reboot or Docker restart | |

> [!CAUTION]
> `docker compose down -v` removes the Compose project's named volumes,
> including the database, GeoServer and Redis data. Do not use it when you need
> the existing database, and do not remove the PostgreSQL data volume by hand.

Back up the database before anything risky:

```bash
docker compose --env-file nrm_app/.env --profile maintenance run --rm database-backup
```
