from huggingface_hub import constants

from common.model_cache import cached_model_path, download_ignore_patterns


def test_a_cached_model_resolves_to_its_local_folder_without_the_hub(tmp_path, monkeypatch):
    monkeypatch.setattr(constants, "HF_HUB_OFFLINE", True)  # any Hub call would fail
    monkeypatch.setattr(constants, "HF_HUB_CACHE", str(tmp_path))
    repo = tmp_path / "models--org--model"
    (repo / "refs").mkdir(parents=True)
    (repo / "refs" / "main").write_text("abc123")
    snapshot = repo / "snapshots" / "abc123"
    snapshot.mkdir(parents=True)
    (snapshot / "config.json").write_text("{}")

    assert cached_model_path("org/model") == str(snapshot)
    assert cached_model_path("org/other") is None
    assert cached_model_path(str(snapshot)) == str(snapshot)


def test_a_copy_without_the_backends_weights_counts_as_not_cached(tmp_path, monkeypatch):
    monkeypatch.setattr(constants, "HF_HUB_OFFLINE", True)
    monkeypatch.setattr(constants, "HF_HUB_CACHE", str(tmp_path))
    repo = tmp_path / "models--org--model"
    (repo / "refs").mkdir(parents=True)
    (repo / "refs" / "main").write_text("abc123")
    snapshot = repo / "snapshots" / "abc123"
    (snapshot / "onnx").mkdir(parents=True)
    (snapshot / "config.json").write_text("{}")

    # No weights at all: neither backend can load it.
    assert cached_model_path("org/model", backend="onnx") is None
    assert cached_model_path("org/model", backend="torch") is None
    assert cached_model_path("org/model") == str(snapshot)

    # ONNX only, as in the Docker image: PyTorch needs a download.
    (snapshot / "onnx" / "model.onnx").write_text("")
    assert cached_model_path("org/model", backend="onnx") == str(snapshot)
    assert cached_model_path("org/model", backend="torch") is None

    # PyTorch weights serve both: ONNX can be exported from them.
    (snapshot / "onnx" / "model.onnx").unlink()
    (snapshot / "model.safetensors").write_text("")
    assert cached_model_path("org/model", backend="onnx") == str(snapshot)
    assert cached_model_path("org/model", backend="torch") == str(snapshot)

    # A folder the user named is used as given.
    assert cached_model_path(str(snapshot / "onnx"), backend="torch") == str(snapshot / "onnx")


def test_each_backend_downloads_only_its_own_weights():
    assert "*.safetensors" in download_ignore_patterns("onnx")
    assert "onnx/*" not in download_ignore_patterns("onnx")
    assert "onnx/*" in download_ignore_patterns("torch")
    assert "*.safetensors" not in download_ignore_patterns("torch")
