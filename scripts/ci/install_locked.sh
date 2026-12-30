#!/usr/bin/env bash
# Install the project with exactly the versions of uv.lock.
# Usage: scripts/ci/install_locked.sh dev,feature-store,spark,streaming,ml
set -euo pipefail

# One place for the uv version: the images name it, and Dependabot updates it there.
UV_VERSION="$(sed -n 's|^FROM ghcr.io/astral-sh/uv:\([0-9.]*\) AS uv$|\1|p' docker/service/Dockerfile)"
extras="${1:?usage: install_locked.sh extra[,extra...]}"

args=()
for extra in ${extras//,/ }; do
  args+=(--extra "$extra")
done

python -m pip install "uv==${UV_VERSION:?no uv stage in docker/service/Dockerfile}"
requirements="$(mktemp)"
trap 'rm -f "$requirements"' EXIT
# --locked fails when uv.lock no longer matches pyproject.toml.
python -m uv export --locked --no-emit-project "${args[@]}" --output-file "$requirements" >/dev/null
python -m pip install --requirement "$requirements"
python -m pip install --no-deps --editable .
python -m pip check
