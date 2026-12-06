# Knoggin API and engine, CPU build. docker-compose.yml runs it with Postgres.
FROM python:3.12-slim@sha256:12316debbfb86890f6b2d825820612741ba527ad5a44e3902759141d572bfe8f

# opencv (used by Docling's OCR) needs libGL and glib at import time.
RUN apt-get update && apt-get install -y --no-install-recommends \
        libgl1 libglib2.0-0 \
    && rm -rf /var/lib/apt/lists/*

COPY --from=ghcr.io/astral-sh/uv:0.8@sha256:1d31be550ff927957472b2a491dc3de1ea9b5c2d319a9cea5b6a48021e2990a6 /uv /uvx /bin/

# Runs as root in the container. Knoggin needs rootless Docker, which maps that
# root to the host user, so files written to the config folder stay theirs.
WORKDIR /app

ENV UV_LINK_MODE=copy \
    PATH="/app/.venv/bin:$PATH"

COPY pyproject.toml uv.lock ./
COPY server/pyproject.toml server/
COPY api/pyproject.toml api/
# The uv download cache stays in a build cache, out of the image. The cpu extra
# installs PyTorch without the CUDA libraries this image never uses.
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --package api --extra cpu --no-install-workspace

# Bake the default local models at their pinned versions, read from the same
# list the app uses, so the first start needs no downloads. Only this file is
# copied here, so the layer rebuilds only when a pin changes.
COPY server/src/common/model_cache.py /tmp/model_cache.py
RUN python - <<'PY'
import sys
from huggingface_hub import snapshot_download

sys.path.insert(0, "/tmp")
from model_cache import PINNED_REVISIONS, download_ignore_patterns

for repo, revision in PINNED_REVISIONS.items():
    # Only the ONNX weights of the default backend. EMBEDDING_BACKEND=torch
    # downloads the PyTorch weights on first use.
    snapshot_download(repo, revision=revision, ignore_patterns=download_ignore_patterns("onnx"))
PY
# Docling's PDF models, checked file by file against the committed manifest.
COPY server/src/common/docling_models.py server/src/common/docling_models.json /tmp/
RUN docling-tools models download --output-dir /root/.cache/knoggin/docling \
        layout tableformer rapidocr --quiet \
    && python -c "import sys; sys.path.insert(0, '/tmp'); import docling_models as d; d.verify(d.artifacts_path())"

COPY . .
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --package api --extra cpu

# RUNTIME_USER_NAME comes from .env; the API refuses to start without it.
ENV SETTINGS_DIR=/app/config
EXPOSE 8000
WORKDIR /app/api/src
CMD ["uvicorn", "app:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]
