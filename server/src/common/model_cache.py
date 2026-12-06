"""Load Hugging Face models from the local cache when they are already there."""

from __future__ import annotations

import os
from pathlib import Path

from huggingface_hub import snapshot_download

# The exact Hub commit of each default model, so a download gets the version
# Knoggin was tested with rather than whatever is newest. The Dockerfile reads
# this list too. Update a pin on purpose, after testing the new version.
PINNED_REVISIONS = {
    "BAAI/bge-base-en-v1.5": "a5beb1e3e68b9ab74eb54cfd186867f64f240e1a",
    "BAAI/bge-reranker-base": "2cfc18c9415c912f9d8155881c133215df768a70",
}


# Weight files each embedding backend can load. The ONNX backend can also
# export ONNX from PyTorch weights, so either kind will do for it.
BACKEND_WEIGHTS = {
    "onnx": ("onnx/model.onnx", "model.safetensors", "pytorch_model.bin"),
    "torch": ("model.safetensors", "pytorch_model.bin"),
}


def download_ignore_patterns(backend: str) -> list[str]:
    """Files a download for this backend skips: weights it never loads. The
    Docker image keeps only the ONNX weights, which halves the models' size."""

    unused = ["*.bin", "*.h5", "*.msgpack", "*.ot"]
    return unused + (["*.safetensors"] if backend == "onnx" else ["onnx/*"])


def model_revision(model_id: str, revision_variable: str) -> str | None:
    """The revision to load: the user's setting, else the pin for a default
    model. A model Knoggin does not ship with stays unpinned."""

    return os.getenv(revision_variable) or PINNED_REVISIONS.get(model_id)


def cached_model_path(
    model_id: str, revision: str | None = None, backend: str | None = None
) -> str | None:
    """The local folder for a model, or None when it is not cached yet.

    Loaders given a Hub name ask huggingface.co for the file list on every
    load, which fails offline even with every file cached. Passing this folder
    instead keeps a cached model local; prefetch_models.py downloads updates.
    A cached copy without the weights ``backend`` loads counts as not cached,
    so the loader downloads them instead of failing on a trimmed copy.
    """
    if Path(model_id).is_dir():
        return model_id
    try:
        path = snapshot_download(model_id, revision=revision, local_files_only=True)
    except Exception:
        return None
    if backend in BACKEND_WEIGHTS and not any(
        (Path(path) / name).is_file() for name in BACKEND_WEIGHTS[backend]
    ):
        return None
    return path
