# The AOI service's libraries, every version fixed. No code: compose mounts it at /app.
#   docker build -t corestack-aoi:$(cat code/deploy/aoi/VERSION) code/deploy/aoi
FROM mambaorg/micromamba:1.5.10-bookworm@sha256:b5ae1132bf7d5fb6901d7012d4d72bed927c587eda62306996faffa001461a08

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*

COPY conda-lock.txt requirements.txt /tmp/aoi/
RUN micromamba create -y -n aoi -f /tmp/aoi/conda-lock.txt \
    && micromamba run -n aoi python -m pip install --no-cache-dir --no-deps -r /tmp/aoi/requirements.txt \
    && micromamba clean --all --yes \
    && rm -rf /tmp/aoi

ENV PATH="/opt/conda/envs/aoi/bin:${PATH}" \
    MAMBA_DEFAULT_ENV=aoi \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app
EXPOSE 8000
