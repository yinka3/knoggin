"""What document extraction produces: chunks, layout regions, parse snapshots
and PDF page groups."""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional


@dataclass(frozen=True)
class DocumentChunk:
    """One retrieval chunk with a displayable location in its source document."""

    content: str
    language: Optional[str] = None
    chunk_kind: str = "text"
    symbol_name: Optional[str] = None
    page_number: Optional[int] = None
    start_line: Optional[int] = None
    end_line: Optional[int] = None
    start_row: Optional[int] = None
    end_row: Optional[int] = None
    section_path: Optional[tuple[str, ...]] = None
    start_paragraph: Optional[int] = None
    end_paragraph: Optional[int] = None
    layout_region: Optional[Dict[str, Any]] = None


@dataclass(frozen=True)
class LayoutRegion:
    """One source-grade region from a layout-aware parse snapshot.

    Coordinates stay in PDF points with Docling's bottom-left origin.  Keeping
    that convention avoids a lossy conversion between parsing, retrieval, and
    provenance display.
    """

    page_number: int
    element_type: str
    extraction_method: str
    bbox: tuple[float, float, float, float] | None = None
    text_start: int | None = None
    text_end: int | None = None

    def as_locator(self) -> Dict[str, Any]:
        locator: Dict[str, Any] = {
            "kind": "layout_region",
            "page": self.page_number,
            "element_type": self.element_type,
            "extraction_method": self.extraction_method,
            "coordinate_unit": "pdf_points",
            "coordinate_origin": "bottom_left",
        }
        if self.bbox is not None:
            left, bottom, right, top = self.bbox
            locator["bbox"] = {
                "left": left,
                "bottom": bottom,
                "right": right,
                "top": top,
            }
        if self.text_start is not None:
            locator["text_start"] = self.text_start
        if self.text_end is not None:
            locator["text_end"] = self.text_end
        return locator


@dataclass(frozen=True)
class NativePdfTextCell:
    """One native PDF text cell; invalid bounds do not discard its text."""

    text: str
    bbox: tuple[float, float, float, float] | None


@dataclass(frozen=True)
class DocumentSnapshotPage:
    """The canonical text and regions for one one-based parsed page."""

    page_number: int
    text: str
    regions: tuple[LayoutRegion, ...] = ()


@dataclass(frozen=True)
class DocumentParseSnapshot:
    """Immutable, versioned parse data published with a document index.

    This is the representation used by indexing, reading, selections, and
    source evidence.  Source bytes are only used to create this snapshot; they
    are not reparsed during ordinary reads.
    """

    text: str
    structure: Dict[str, Any]
    parser_name: str
    parser_version: str
    parser_fingerprint: str
    pages: tuple[DocumentSnapshotPage, ...] = ()
    schema_version: int = 1

    def to_storage_payload(self) -> Dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "text": self.text,
            "structure": self.structure,
            "parser": {
                "name": self.parser_name,
                "version": self.parser_version,
                "fingerprint": self.parser_fingerprint,
            },
            "pages": [
                {
                    "page_number": page.page_number,
                    "text": page.text,
                    "regions": [region.as_locator() for region in page.regions],
                }
                for page in self.pages
            ],
        }


@dataclass(frozen=True)
class DocumentExtraction:
    """The extracted text and location-preserving chunks for one document."""

    text: str
    chunks: List[DocumentChunk]
    snapshot: DocumentParseSnapshot


@dataclass(frozen=True)
class PdfPageGroup:
    """One inclusive original-page range sent through Docling as a unit."""

    start_page: int
    end_page: int

    @property
    def page_count(self) -> int:
        return self.end_page - self.start_page + 1


@dataclass(frozen=True)
class PdfOcrPreflight:
    """Cheap evidence used to recommend, but never silently enable, OCR."""

    page_count: int
    low_text_page_count: int
    scanned_page_count: int
    ocr_recommended: bool
    reason: str
