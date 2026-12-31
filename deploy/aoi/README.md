# CoRE Stack custom AOI service

Users sign in with Google, upload the boundary of an area of interest (AOI) and
get the CoRE Stack datasets computed for that area: map layers, tables, an Excel
summary and an API. Everything is computed on this machine from the pan-India
base layers; nothing uses Earth Engine.

- **Public address:** https://www.cse.iitd.ac.in/act4dws5/aoi/ (use `https`; sign-in does not work over `http`)
- **Version:** [VERSION](VERSION), also the image tag
- **Demo video:** to be added to the front page (Tower checklist, item 11)

## How it works

```mermaid
flowchart LR
    U[Browser or script] -->|https /act4dws5/aoi/| F[CSE web server]
    F -->|/aoi/| N[corestack-nginx]
    N --> A["aoi: portal, sign-in, API"]
    G[Google sign-in] -.->|ID token| A
    A <--> P[(corestackpostgres, database aoi)]
    A -->|AIRFLOW_API_BASE set: start a run| D[STACD Airflow, CoreStack_DAG_AOI]
    D -->|one call per dataset| W["aoi-worker: computes the datasets"]
    A -.->|AIRFLOW_API_BASE empty: the worker takes the run itself| W
    W --> P
    B[/base layers, read-only/] --> W
    W --> O[("data/aoi/: one folder per AOI")]
    A -->|downloads, after the access check| O
    A --> L[data/logs/aoi/]
    W --> L
```

Both containers run the same image and code. `aoi` answers users and never
computes; `aoi-worker` computes and has no public route.

| Host folder | In the containers | Holds |
|---|---|---|
| `code/` | `/app` (read-only) | this repository |
| `data/` | `/app/data` | AOI outputs, uploads, logs |
| `AOI_BASE_DIR` | `/base` (read-only, `aoi-worker` only) | `base_layers/` and `base_resources/` |

There are no model weights, so there is no `models/` folder. How long each output
is kept is in [../outputs.yaml](../outputs.yaml): `public` outputs may be shared
by the host, `private_persistent` ones stay private and are kept, `delete` ones are
removed after `ttl_days`. AOI outputs are `private_persistent`, because private and
public AOIs share a tree: FileBrowser must not show `data/aoi/`.

## Install on ws5

Commands run from the service folder, `~/deployment/code/aoi`, beside the other Tower services.

**1. Code and settings**

```bash
mkdir -p ~/deployment/code/aoi /storage/hdd20tb-01/aoi/data && cd ~/deployment/code/aoi
chmod 700 /storage/hdd20tb-01/aoi        # private AOIs: no other login may read them
ln -s /storage/hdd20tb-01/aoi/data data  # as TreeCrown and BioMon do
git clone https://github.com/core-stack-org/core-stack-backend.git code
cp code/deploy/aoi/.env.example .env && chmod 600 .env   # then fill it in
cp code/deploy/aoi/docker-compose.yml docker-compose-prod.yml
```

Like the other Tower services, ws5 starts from a `prod` compose file that is not in git.
Here it is a plain copy: server settings go in `.env`, so do not edit it.

Set `AOI_UID` and `AOI_GID` to the owner of `data/` (`id -u`, `id -g`). Make each
secret with `python3 -c "import secrets; print(secrets.token_urlsafe(48))"`.

**2. Image.** Build it here. It holds only the Python and GDAL libraries, each at a fixed
version (`conda-lock.txt`, `requirements.txt`); the code comes from `code/`.

```bash
docker build -t corestack-aoi:1.0.0 code/deploy/aoi
```

If the build cannot reach the internet, add `--build-arg HTTP_PROXY=<proxy>` and
`--build-arg HTTPS_PROXY=<proxy>`, for example `http://proxy21.iitd.ac.in:3128`.
Once the image is published, this replaces the build (set `AOI_IMAGE` to the same name):

```bash
docker pull ghcr.io/core-stack-org/corestack-aoi:1.0.0
```

**3. Base layers.** On a machine that has them, from its own service folder:

```bash
./manage.sh aoi_base_files > base_files.txt
rsync -t --partial --info=progress2 --files-from=base_files.txt \
  <AOI_BASE_DIR>/ <user>@<ws5>:<AOI_BASE_DIR>/
```

Without a `manage.sh`, run `python manage.py aoi_base_files` in `aoi-worker`. Keep
`-t`: an indexed `.fgb` copy is used only when it is newer than its GeoJSON.

**4. Database** on the central Postgres, by its administrator. The `aoi` role owns it.

```bash
docker exec -i corestackpostgres psql -U postgres <<'SQL'
CREATE USER aoi WITH PASSWORD 'the DB_PASSWORD in .env';
CREATE DATABASE aoi OWNER aoi;
SQL
```

**5. Start.** `aoi-init` creates and updates the tables before each start.

```bash
docker-compose -f docker-compose-prod.yml up -d
docker exec aoi_aoi_1 curl -fsS http://localhost:8000/healthz        # {"status": "ok"}
docker exec aoi_aoi-worker_1 python manage.py aoi_base_files | wc -l  # lists every base file, or says what is missing
```

**6. Airflow.** The DAG has one task per dataset and is generated from
`computing/layer_registry.yaml`, so it always matches the code. As every service on ws5, AOI
has its own Airflow role, which may run only its own DAG. Create the role and the login
before adding the DAG file, because the file names the role:

```bash
A=corestac-stacd-airflow
docker exec $A airflow roles create AOI_Op
docker exec $A airflow roles add-perms AOI_Op -a can_read -r Website
docker exec $A airflow roles add-perms AOI_Op -a can_edit -r 'DAG Runs'  # stops a run when its AOI is deleted
docker exec $A airflow users create --username aoi_service --role AOI_Op \
  --firstname AOI --lastname Service --email aoi-service@localhost --password '...'
docker exec $A airflow variables set AOI_SERVICE_TOKEN 'the AOI_SERVICE_TOKEN in .env'
docker exec aoi_aoi_1 python manage.py aoi_build_dag --role AOI_Op \
  --max-active-runs 1 --max-active-tasks 2 > CoreStack_DAG_AOI_generated.py
sudo cp CoreStack_DAG_AOI_generated.py ~/deployment/stacd/stacd_catalog_data/dags/
```

ws5's Airflow runs 4 tasks at a time for all services together, so keep the two limits.
Within about 5 minutes the DAG `CoreStack_DAG_AOI` (`AIRFLOW_DAG_ID`) is listed. Then set
`AIRFLOW_API_BASE`, `AIRFLOW_USERNAME` and `AIRFLOW_PASSWORD` in `.env` and recreate the
containers (Update, below).

With `AIRFLOW_API_BASE` empty, `aoi-worker` runs the datasets itself, with the same results:
that is also the way back if Airflow is down. `CORESTACK_API_BASE` is where Airflow reports
the end of a run, `http://aoi:8000`.

**7. Nginx.** Add the route in [nginx.conf](nginx.conf) to `~/deployment/nginx/geoserver.conf`, inside
its `server { }` block. Edit the file in place (`nano`, not `sed -i` or a copy over it): the container
keeps reading the old file if it is replaced. Then check and reload:

```bash
docker exec corestack-nginx sh -c 'nginx -t && nginx -s reload'
curl -I https://www.cse.iitd.ac.in/act4dws5/aoi/
```

**8. Google sign-in.** `GOOGLE_CLIENT_ID` must be a web client with these authorized
JavaScript origins. There is no redirect URI, and the client secret is not used.
- ws5: `https://www.cse.iitd.ac.in`, `https://cse.iitd.ac.in`, `https://www.cse.iitd.ernet.in`
  and `https://cse.iitd.ernet.in`
- local: `http://localhost` and `http://localhost:8810`

The service also has to reach Google to check a sign-in. This should print 200:

```bash
docker exec aoi_aoi_1 curl -s -m 10 -o /dev/null -w '%{http_code}\n' https://www.googleapis.com/oauth2/v1/certs
```

If it prints 000, add `-x http://proxy21.iitd.ac.in:3128`; if that works, set
`AOI_GOOGLE_PROXY` to that proxy and recreate the containers. On ws5 the proxy is needed.

## Update

```bash
cd ~/deployment/code/aoi/code && git pull && cd ..
cp code/deploy/aoi/docker-compose.yml docker-compose-prod.yml
docker-compose -f docker-compose-prod.yml rm -sf
docker-compose -f docker-compose-prod.yml up -d
```

- Use the last two commands after changing `.env`: a restart does not re-read it. Remove
  before starting, because docker-compose 1.29.2 cannot recreate containers in place on newer
  Docker versions (`KeyError: 'ContainerConfig'`). The data is in `data/` and Postgres, not
  in the containers, and a run that was cut short continues.
- After a change to `computing/layer_registry.yaml`, build the DAG and copy it again (step 6, last two commands).
- To change a library, edit its line in `conda-lock.txt` or `requirements.txt`, raise
  `VERSION`, build with the new number as the tag, run the tests, then set `AOI_IMAGE` in `.env`.

## Logs, proxy and backups

- **Logs:** `tail -f data/logs/aoi/api.log data/logs/aoi/worker.log`, or `docker logs -f aoi_aoi_1`.
  `LOG_LEVEL` is `debug`, `info` (default) or `error`. Logs hold no tokens or passwords.
- **Proxy:** the service needs the internet only for Google's sign-in keys. If containers
  reach it through a proxy, set `AOI_GOOGLE_PROXY`. The compose file adds the internal
  hosts to `NO_PROXY` and `no_proxy`; add `aoi` and `aoi-worker` to Airflow's as well.
- **Backups:** the database and `data/aoi/` together hold everything users made.
  Keep the copies on another disk than `data/`.
  `docker exec corestackpostgres pg_dump -U postgres aoi | gzip > aoi_$(date +%F).sql.gz`

## Local development

Start with `docker compose -f code/deploy/aoi/docker-compose.yml
-f code/deploy/aoi/docker-compose.local.yml --project-directory . up -d` for a Postgres of its own and the
portal on http://localhost:8810. In `.env`, set `AOI_SCRIPT_NAME=`,
`AOI_SECURE_COOKIES=False`, `DB_HOST=aoi-postgres` and `AOI_POSTGRES_DIR`;
`AOI_DEV_LOGIN=True` allows sign-in by email. Tests: `python manage.py test aoi`.
