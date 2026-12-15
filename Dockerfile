FROM scratch AS wheelhouse
FROM python:3.12-alpine3.24 AS base
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app

FROM base AS builder
COPY pyproject.toml uv.lock ./
RUN --mount=type=bind,from=wheelhouse,target=/wheels \
    if [ -n "$(ls -A /wheels)" ]; then \
        export PIP_NO_INDEX=1 PIP_FIND_LINKS=/wheels UV_NO_INDEX=1 UV_FIND_LINKS=/wheels; \
    fi && \
    pip install --no-cache-dir uv==0.9.24 && \
    uv sync --frozen --no-dev --no-install-project --no-cache --no-python-downloads

FROM base
RUN addgroup -S -g 10001 datahub && adduser -S -D -H -u 10001 -G datahub datahub && \
    mkdir -m 0700 /data /artifacts /backups /keys && \
    chown 10001:10001 /data /artifacts /backups /keys && \
    python -c "import sqlite3; print(sqlite3.sqlite_version); assert sqlite3.sqlite_version_info >= (3, 51, 3)"
COPY --from=builder /app/.venv /app/.venv
COPY src/ src/
COPY plugins/ plugins/
COPY scripts/ scripts/
COPY deploy/container.py deploy/container.py
ENV PATH="/app/.venv/bin:$PATH" DATAHUB_DB_PATH=/data/datahub.db \
    DATAHUB_CALLBACK_API_KEY_FILE=/keys/callback DATAHUB_STRICT_PLUGINS=1
USER 10001:10001
EXPOSE 8000
HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD ["python", "-m", "deploy.container", "health"]
ENTRYPOINT ["python", "-m", "deploy.container"]
CMD ["serve"]
