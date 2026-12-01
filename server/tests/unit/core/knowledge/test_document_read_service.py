import pytest

from core.knowledge.documents.read_service import DocumentReadService


class RecordingService:
    def __init__(self):
        self.calls = []

    async def project_documents_for_paths(self, paths):
        self.calls.append(("paths", paths))
        return {"a.py": {"document_id": "document-1"}}

    async def excerpt_still_present(self, **kwargs):
        self.calls.append(("excerpt", kwargs))
        return True


@pytest.mark.unit
@pytest.mark.no_network
async def test_source_lookups_reach_the_document_service():
    """Runtimes given only the read-only service can still record and check
    sources."""
    service = RecordingService()
    reader = DocumentReadService(service)

    assert await reader.project_documents_for_paths(["a.py"]) == {
        "a.py": {"document_id": "document-1"}
    }
    assert await reader.excerpt_still_present(document_id="document-1", excerpt="x") is True
    assert service.calls == [
        ("paths", ["a.py"]),
        ("excerpt", {"document_id": "document-1", "excerpt": "x"}),
    ]
