FROM ghcr.io/mlflow/mlflow:v3.18.1

COPY docker/mlflow/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --requirement /tmp/requirements.txt
