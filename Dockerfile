# syntax=docker/dockerfile:1
# Pin the base image by digest for byte-for-byte rebuilds: BASE_IMAGE=python:3.12-slim-bookworm@sha256:...
ARG BASE_IMAGE=python:3.12-slim-bookworm

FROM ${BASE_IMAGE} AS build
ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    SOURCE_DATE_EPOCH=0
WORKDIR /src
COPY requirements/ requirements/
RUN python -m venv /opt/cht-purge \
 && /opt/cht-purge/bin/pip install --require-hashes --no-deps -r requirements/build.txt \
 && /opt/cht-purge/bin/pip install --require-hashes --no-deps --only-binary=:all: \
        -r requirements/runtime.txt
COPY pyproject.toml README.md LICENSE NOTICE ./
COPY src/ src/
RUN /opt/cht-purge/bin/pip install --no-deps --no-build-isolation . \
 && /opt/cht-purge/bin/pip uninstall --yes setuptools wheel packaging pip \
 && find /opt/cht-purge -name '__pycache__' -prune -exec rm -rf {} +

FROM ${BASE_IMAGE}
LABEL org.opencontainers.image.title="cht-purge" \
      org.opencontainers.image.description="Purge selected documents from a CHT CouchDB in small, monitored, resumable batches" \
      org.opencontainers.image.licenses="Apache-2.0"
ENV PATH=/opt/cht-purge/bin:$PATH \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1
COPY --from=build /opt/cht-purge /opt/cht-purge
RUN useradd --system --uid 10001 --no-create-home --shell /usr/sbin/nologin cht-purge
USER 10001:10001
WORKDIR /tmp
ENTRYPOINT ["cht-purge"]
CMD ["--help"]
