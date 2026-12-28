"""A project export round-trips, and a bad or hostile one is refused before anything is made."""

import io
import json
import zipfile

import pytest

from common.schema.primitives import ImportedAssistantTurn, ImportedExchange
from core.knowledge.documents.filesystem import ProjectFilesystemFactory
from core.project import project_bundle as bundles

LIMITS = {"max_files": 10, "max_bytes": 1000}


def _bundle(**overrides):
    return bundles.ProjectBundle(
        project={"name": "Garden", "domain": {"version": 3}},
        sessions=[{
            "model": "model-a", "enabled_tools": ["web"], "created_at": "2026-01-01T00:00:00+00:00",
            "turns": [
                {"user_content": "I planted tomatoes.", "user_timestamp": "2026-01-01T10:00:00+00:00",
                 "assistant_content": "Nice.", "assistant_timestamp": "2026-01-01T10:00:05+00:00"},
                {"assistant_content": "Reminder: water them.",
                 "assistant_timestamp": "2026-01-02T08:00:00+00:00"},
            ],
        }],
        context_notes=[{"section_key": "current_state", "markdown": "- Grows tomatoes"}],
        links=[{"url": "https://example.com", "title": "Tips", "summary": None}],
        **overrides,
    )


def _zip(manifest=None, files=None):
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as archive:
        if manifest is not None:
            archive.writestr(bundles.MANIFEST, json.dumps(manifest))
        for name, content in (files or {}).items():
            archive.writestr(name, content)
    out.seek(0)
    return zipfile.ZipFile(out)


def _manifest(files=(), **overrides):
    return {
        "format": bundles.FORMAT, "version": bundles.VERSION,
        "project": {"name": "Garden"},
        "files": [{"path": path, "size": size} for path, size in files],
        **overrides,
    }


def test_an_export_reads_back_with_its_files_but_not_the_engines_own(tmp_path):
    filesystem = ProjectFilesystemFactory(tmp_path).for_project("project-1")
    filesystem.write_bytes("PROJECT.md", b"# Garden\n")
    filesystem.write_bytes("CONTEXT.md", b"engine owned")
    filesystem.write_bytes("notes/seeds.md", b"heirloom")
    filesystem.write_bytes("notes/.knoggin-abc.tmp", b"scratch")

    out = io.BytesIO()
    written = bundles.write_bundle(out, _bundle(), filesystem, **LIMITS)
    assert [item.path for item in written.files] == ["PROJECT.md", "notes/seeds.md"]

    out.seek(0)
    with zipfile.ZipFile(out) as archive:
        opened = bundles.open_bundle(archive, **LIMITS)
        assert bundles.read_file(archive, opened.files[1]) == b"heirloom"
    turns = opened.sessions[0]["turns"]
    assert isinstance(turns[0], ImportedExchange) and isinstance(turns[1], ImportedAssistantTurn)
    assert opened.sessions[0]["model"] == "model-a"
    assert opened.context_notes == [{"section_key": "current_state", "markdown": "- Grows tomatoes"}]
    assert opened.counts() == {"sessions": 1, "turns": 2, "context_notes": 1, "links": 1, "files": 2}


def test_an_export_over_the_limits_is_refused(tmp_path):
    filesystem = ProjectFilesystemFactory(tmp_path).for_project("project-1")
    filesystem.write_bytes("big.md", b"x" * 600)
    filesystem.write_bytes("more.md", b"x" * 600)
    with pytest.raises(bundles.BundleError, match="exceed"):
        bundles.write_bundle(io.BytesIO(), _bundle(), filesystem, **LIMITS)
    with pytest.raises(bundles.BundleError, match="more than"):
        bundles.write_bundle(io.BytesIO(), _bundle(), filesystem, max_files=1, max_bytes=10_000)


@pytest.mark.parametrize("archive, message", [
    (lambda: _zip(), "not a Knoggin"),
    (lambda: _zip({"format": "other"}), "not a Knoggin"),
    (lambda: _zip(_manifest(version=99)), "version 99"),
    (lambda: _zip(_manifest(project={"name": " "})), "names no project"),
    # A file the manifest does not list, or a listed file that is missing.
    (lambda: _zip(_manifest(), {"files/extra.md": "x"}), "do not match"),
    (lambda: _zip(_manifest([("gone.md", 1)])), "do not match"),
    (lambda: _zip(_manifest([("../escape.md", 1)]), {"files/../escape.md": "x"}), "unsafe path"),
    (lambda: _zip(_manifest([("CONTEXT.md", 1)]), {"files/CONTEXT.md": "x"}), "unsafe path"),
    (lambda: _zip(_manifest([("a.md", 1)]), {"files/a.md": "x" * 2000}), "exceed"),
    (lambda: _zip(_manifest(sessions=[{"turns": [{"user_content": " ",
                                                  "user_timestamp": "2026-01-01"}]}])),
     "malformed chat turn"),
    (lambda: _zip(_manifest(context_notes=[{"section_key": "x"}])), "malformed Context note"),
    (lambda: _zip(_manifest(links=[{"title": "no url"}])), "malformed saved link"),
])
def test_a_bad_export_is_refused(archive, message):
    with pytest.raises(bundles.BundleError, match=message):
        bundles.open_bundle(archive(), **LIMITS)


def test_a_file_larger_than_it_declared_is_refused():
    archive = _zip(_manifest([("a.md", 1)]), {"files/a.md": "x"})
    item = bundles.open_bundle(archive, **LIMITS).files[0]
    with pytest.raises(bundles.BundleError, match="declared size"):
        bundles.read_file(archive, bundles.BundleFile(item.path, 0))
