FROM python:3.13-slim

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

COPY pyproject.toml README.md ./
COPY src/ ./src/

RUN pip install ".[streaming]" \
    && pip check \
    && python -c "import featureforge.streaming.materialize_embedding; print('Materializer import: OK')"

RUN useradd --create-home --uid 10001 featureforge \
    && mkdir -p /var/lib/featureforge/history \
    && chown featureforge /var/lib/featureforge/history
USER featureforge

ENTRYPOINT ["python", "-m", "featureforge.streaming.materialize_embedding"]
