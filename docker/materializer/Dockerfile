# The versions come from uv.lock, the same file that CI installs from.
FROM ghcr.io/astral-sh/uv:0.13.4 AS uv

FROM python:3.13-slim

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

COPY pyproject.toml uv.lock README.md ./
COPY src/ ./src/

RUN --mount=from=uv,source=/uv,target=/usr/local/bin/uv \
    uv export --locked --no-emit-project --extra streaming \
        --output-file /tmp/requirements.txt > /dev/null \
    && pip install --requirement /tmp/requirements.txt \
    && pip install --no-deps . \
    && rm /tmp/requirements.txt \
    && pip check \
    && python -c "import featureforge.streaming.materialize_embedding; print('Materializer import: OK')"

RUN useradd --create-home --uid 10001 featureforge \
    && mkdir -p /var/lib/featureforge/history \
    && chown featureforge /var/lib/featureforge/history
USER featureforge

ENTRYPOINT ["python", "-m", "featureforge.streaming.materialize_embedding"]
