"""Format-aware document extraction, snapshots, and chunk construction."""

import asyncio
import io
import json
import math
import os
import pickle
import re
import shutil
import sys
import tempfile
import threading
from dataclasses import replace
from functools import lru_cache
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import Any, Dict, List

import pytesseract
from loguru import logger
from PIL import Image as PILImage
from pypdf import PdfReader, PdfWriter

from common import docling_models
from common.exceptions import DependencyError
from common.schema.document import DocumentExtractionMode, DocumentExtractionStrategy
from core.knowledge.documents.constants import (
    ACCEPTED_EXTENSIONS,
    IMAGE_EXTENSIONS,
)
from core.knowledge.documents.extraction_models import (
    DocumentChunk,
    DocumentExtraction,
    DocumentParseSnapshot,
    DocumentSnapshotPage,
    LayoutRegion,
    NativePdfTextCell,
    PdfOcrPreflight,
    PdfPageGroup,
)
from core.knowledge.documents.splitting import (
    _CODE_LANGUAGES,
    _exact_text_configuration,
    _fingerprint,
    split_document,
    split_text,
)

_DOCLING_CONVERSION_LOCK = threading.RLock()


_DOCLING_PROCESS_LOCK = asyncio.Lock()


_DOCLING_CPU_THREADS = 4


_DOCLING_PROCESS_POLL_SECONDS = 0.1


_DOCLING_PROCESS_STOP_SECONDS = 5.0


_DOCLING_PROCESS_TIMEOUT_SECONDS = float(
    os.getenv("DOCLING_TIMEOUT_SECONDS", str(3 * 60 * 60))
)


_DOCLING_PAGE_GROUP_TARGET = int(
    os.getenv("DOCLING_PAGE_GROUP_SIZE", "100")
)


_OCR_PREFLIGHT_MAX_NATIVE_CHARACTERS = 50


_OCR_PREFLIGHT_MIN_SCANNED_RATIO = 0.60


_OCR_PREFLIGHT_MIN_IMAGE_PIXELS = 250_000


def _resources_have_large_raster_image(resources: Any, seen: set[int]) -> bool:
    try:
        resources = resources.get_object()
    except AttributeError:
        pass
    xobjects = resources.get("/XObject") or {}
    try:
        xobjects = xobjects.get_object()
    except AttributeError:
        pass
    for reference in xobjects.values():
        try:
            item = reference.get_object() if hasattr(reference, "get_object") else reference
            object_key = id(item)
            if object_key in seen:
                continue
            seen.add(object_key)
            if (
                item.get("/Subtype") == "/Image"
                and int(item.get("/Width", 0)) * int(item.get("/Height", 0))
                >= _OCR_PREFLIGHT_MIN_IMAGE_PIXELS
            ):
                return True
            if item.get("/Subtype") == "/Form" and _resources_have_large_raster_image(
                item.get("/Resources") or {}, seen
            ):
                return True
        except (AttributeError, TypeError, ValueError):
            continue
    return False


def _page_has_large_raster_image(page: Any) -> bool:
    return _resources_have_large_raster_image(page.get("/Resources") or {}, set())


def inspect_pdf_ocr_need(content: bytes) -> PdfOcrPreflight:
    """Inspect native text and raster evidence without running Docling or OCR."""
    reader = PdfReader(io.BytesIO(content))
    page_count = len(reader.pages)
    if page_count == 0:
        raise ValueError("PDF contains no pages")
    low_text_pages = 0
    scanned_pages = 0
    for page in reader.pages:
        try:
            native_text = page.extract_text() or ""
        except Exception:
            native_text = ""
        low_text = len("".join(native_text.split())) < _OCR_PREFLIGHT_MAX_NATIVE_CHARACTERS
        if low_text:
            low_text_pages += 1
            if _page_has_large_raster_image(page):
                scanned_pages += 1
    required_pages = max(1, math.ceil(page_count * _OCR_PREFLIGHT_MIN_SCANNED_RATIO))
    recommended = scanned_pages >= required_pages
    reason = (
        f"{scanned_pages} of {page_count} pages have little native text and a large raster image"
        if recommended
        else f"only {scanned_pages} of {page_count} pages look scanned"
    )
    return PdfOcrPreflight(
        page_count=page_count,
        low_text_page_count=low_text_pages,
        scanned_page_count=scanned_pages,
        ocr_recommended=recommended,
        reason=reason,
    )


def _docling_parser_configuration(
    extraction_mode: DocumentExtractionMode,
) -> Dict[str, Any]:
    if extraction_mode not in {"standard", "ocr"}:
        raise ValueError("Unsupported document extraction mode")
    return {
        "knoggin_projection_revision": 4,
        "extraction_mode": extraction_mode,
        "accelerator": "cpu",
        "do_ocr": extraction_mode == "ocr",
        "do_table_structure": True,
        "do_code_enrichment": False,
        "do_formula_enrichment": False,
        "do_picture_description": False,
        "do_picture_classification": False,
        "remote_services": False,
        "external_plugins": False,
        "chapter_page_group_target": _DOCLING_PAGE_GROUP_TARGET,
    }


def locator_repair_fingerprints() -> dict[str, str]:
    """Parser identities that include the notebook and PDF locator repairs."""
    return {
        ".pdf": _fingerprint(_docling_parser_configuration("standard")),
        ".pdf:ocr": _fingerprint(_docling_parser_configuration("ocr")),
        ".ipynb": _fingerprint(
            {"format": ".ipynb", "mode": "exact_text", "knoggin_projection_revision": 2}
        ),
    }


def looks_binary(content: bytes) -> bool:
    if not content:
        return False
    if b"\x00" in content:
        return True
    control_bytes = sum(
        byte < 32 and byte not in (8, 9, 10, 12, 13) for byte in content
    )
    return control_bytes / len(content) > 0.30


def is_accepted_extension(extension: str) -> bool:
    """Return True if the extension is supported for upload and indexing."""
    return extension.lower() in ACCEPTED_EXTENSIONS


def is_code_extension(extension: str) -> bool:
    """Return whether the extension is rendered as source code."""
    return extension.lower() in _CODE_LANGUAGES


def extract_text(content: bytes, extension: str) -> str:
    ext = extension.lower()

    if ext not in ACCEPTED_EXTENSIONS:
        raise ValueError(
            f"Unsupported file type '{ext}'. "
            f"Accepted types include PDF, DOCX, plain text, source code, and images."
        )

    if ext in {".pdf", ".docx"}:
        return _extract_docling_snapshot(content, ext).text
    elif ext == ".ipynb":
        text = _extract_notebook_text(content)
    elif ext in IMAGE_EXTENSIONS:
        image = PILImage.open(io.BytesIO(content))
        text = pytesseract.image_to_string(image)
        if not text.strip():
            raise ValueError(
                "Image contains no readable text — it may be a photo or illustration."
            )
        return text
    else:
        if looks_binary(content):
            raise ValueError("Document appears to contain binary content")
        try:
            text = content.decode("utf-8-sig", errors="strict")
        except UnicodeDecodeError as exc:
            raise ValueError("Document is not valid UTF-8 text") from exc

    if not text.strip():
        raise ValueError("Document contains no extractable text")
    return text


def _docling_version() -> str:
    try:
        return version("docling")
    except PackageNotFoundError:  # pragma: no cover - dependency is declared.
        return "unavailable"


@lru_cache(maxsize=1)
def _docling_converter(extraction_mode: DocumentExtractionMode = "standard"):
    """Build the one local-only converter shared by blocking index workers."""

    from docling.datamodel.accelerator_options import (
        AcceleratorDevice,
        AcceleratorOptions,
    )
    from docling.datamodel.base_models import InputFormat
    from docling.datamodel.pipeline_options import PdfPipelineOptions
    from docling.document_converter import DocumentConverter, PdfFormatOption

    pdf_options = PdfPipelineOptions(
        # Only the checked models folder; never the Hub or Docling's own cache.
        artifacts_path=docling_models.artifacts_path(),
        accelerator_options=AcceleratorOptions(
            device=AcceleratorDevice.CPU,
            num_threads=_DOCLING_CPU_THREADS,
        ),
        do_ocr=extraction_mode == "ocr",
        do_table_structure=True,
        do_code_enrichment=False,
        do_formula_enrichment=False,
        do_picture_description=False,
        do_picture_classification=False,
        enable_remote_services=False,
        allow_external_plugins=False,
    )
    return DocumentConverter(
        allowed_formats=[InputFormat.PDF, InputFormat.DOCX],
        format_options={InputFormat.PDF: PdfFormatOption(pipeline_options=pdf_options)},
    )


def _parse_with_docling(
    content: bytes,
    extension: str,
    extraction_mode: DocumentExtractionMode = "standard",
):
    """Convert in a single serialized local pipeline invocation.

    Docling keeps parser/model state inside its converter.  The lock prevents
    concurrent index workers from racing that state while preserving the async
    runtime because this function is always called through the blocking runner.
    """

    from docling_core.types.io import DocumentStream

    try:
        with _DOCLING_CONVERSION_LOCK:
            return _docling_converter(extraction_mode).convert(
                DocumentStream(
                    name=f"captured-document{extension}",
                    stream=io.BytesIO(content),
                )
            ).document
    except Exception as exc:
        detail = str(exc).strip() or type(exc).__name__
        models_missing = extension == ".pdf" and not docling_models.artifacts_path().is_dir()
        if models_missing or "LocalEntryNotFoundError" in detail or "huggingface.co" in detail:
            raise DependencyError(
                "Docling PDF models are not installed; run "
                "uv run --package server python server/scripts/prefetch_models.py before indexing PDFs"
            ) from exc
        raise ValueError(f"Docling could not parse the {extension} document: {detail}") from exc


def _native_pdf_cells(
    content: bytes,
) -> Dict[int, tuple[NativePdfTextCell, ...]]:
    """Read native text and bounds before Docling adds OCR-derived text."""

    from docling_parse.pdf_parser import DoclingPdfParser

    parser = DoclingPdfParser()
    document = parser.load(io.BytesIO(content))
    try:
        regions: Dict[int, tuple[NativePdfTextCell, ...]] = {}
        for page_number, page in document.iterate_pages():
            boxes = []
            for cell in page.textline_cells:
                if not cell.text.strip():
                    continue
                rect = cell.rect
                coordinates = (
                    rect.r_x0, rect.r_x1, rect.r_x2, rect.r_x3,
                    rect.r_y0, rect.r_y1, rect.r_y2, rect.r_y3,
                )
                if not all(math.isfinite(value) for value in coordinates):
                    boxes.append(NativePdfTextCell(text=cell.text.strip(), bbox=None))
                    continue
                boxes.append(
                    NativePdfTextCell(
                        text=cell.text.strip(),
                        bbox=(
                            min(rect.r_x0, rect.r_x1, rect.r_x2, rect.r_x3),
                            min(rect.r_y0, rect.r_y1, rect.r_y2, rect.r_y3),
                            max(rect.r_x0, rect.r_x1, rect.r_x2, rect.r_x3),
                            max(rect.r_y0, rect.r_y1, rect.r_y2, rect.r_y3),
                        ),
                    )
                )
            if boxes:
                regions[page_number] = tuple(boxes)
        return regions
    finally:
        document.unload()


def _page_numbers(structure: Dict[str, Any]) -> List[int]:
    pages = structure.get("pages")
    if not isinstance(pages, dict):
        return []
    return sorted(
        int(page_number)
        for page_number in pages
        if str(page_number).isdigit() and int(page_number) >= 1
    )


def _region_bbox(value: object) -> tuple[float, float, float, float] | None:
    if not isinstance(value, dict):
        return None
    values = (value.get("l"), value.get("b"), value.get("r"), value.get("t"))
    if not all(isinstance(item, (int, float)) for item in values):
        return None
    left, bottom, right, top = (float(item) for item in values)
    if not all(math.isfinite(item) for item in (left, bottom, right, top)):
        return None
    if right <= left or top <= bottom:
        return None
    return left, bottom, right, top


def _sanitize_parser_structure(value: Any) -> Any:
    """Keep parser data JSON-compatible without inventing coordinates."""

    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, dict):
        return {key: _sanitize_parser_structure(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_sanitize_parser_structure(item) for item in value]
    return value


def _regions_from_docling_structure(
    structure: Dict[str, Any],
    *,
    native_regions: Dict[int, tuple[tuple[float, float, float, float], ...]],
    ocr_enabled: bool = True,
) -> Dict[int, tuple[LayoutRegion, ...]]:
    """Retain Docling element provenance in a small stable region projection."""

    regions: Dict[int, list[LayoutRegion]] = {}
    for collection in ("texts", "tables", "pictures", "key_value_items"):
        entries = structure.get(collection)
        if not isinstance(entries, list):
            continue
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            element_type = str(entry.get("label") or collection.rstrip("s"))
            provenance = entry.get("prov")
            if not isinstance(provenance, list):
                continue
            for item in provenance:
                if not isinstance(item, dict):
                    continue
                page_number = item.get("page_no")
                if not isinstance(page_number, int) or page_number < 1:
                    continue
                bbox = _region_bbox(item.get("bbox"))
                native_boxes = native_regions.get(page_number, ())
                if collection != "texts":
                    extraction_method = "model_interpretation"
                elif not ocr_enabled:
                    extraction_method = "unknown" if bbox is None else "native_text"
                elif not native_boxes:
                    extraction_method = "ocr"
                elif bbox is None:
                    extraction_method = "unknown"
                elif any(_boxes_overlap(bbox, native) for native in native_boxes):
                    extraction_method = "native_text"
                else:
                    extraction_method = "ocr"
                # Docling's provenance charspan indexes this item, not our
                # canonical page text, so no page text offsets can be asserted.
                regions.setdefault(page_number, []).append(
                    LayoutRegion(
                        page_number=page_number,
                        element_type=element_type,
                        extraction_method=extraction_method,
                        bbox=bbox,
                    )
                )
    return {page: tuple(items) for page, items in regions.items()}


def _document_index_page_numbers(structure: Dict[str, Any]) -> set[int]:
    """Return pages whose text was classified as a document index."""

    pages: set[int] = set()
    for collection in ("texts", "tables", "pictures", "key_value_items"):
        entries = structure.get(collection)
        if not isinstance(entries, list):
            continue
        for entry in entries:
            if not isinstance(entry, dict) or entry.get("label") != "document_index":
                continue
            provenance = entry.get("prov")
            if not isinstance(provenance, list):
                continue
            for item in provenance:
                if isinstance(item, dict) and isinstance(item.get("page_no"), int):
                    pages.add(item["page_no"])
    return pages


def _document_index_boxes(
    structure: Dict[str, Any],
) -> Dict[int, tuple[tuple[float, float, float, float], ...]]:
    """Locate index regions so adjacent native text is not indexed twice."""

    boxes: Dict[int, list[tuple[float, float, float, float]]] = {}
    for collection in ("texts", "tables", "pictures", "key_value_items"):
        entries = structure.get(collection)
        if not isinstance(entries, list):
            continue
        for entry in entries:
            if not isinstance(entry, dict) or entry.get("label") != "document_index":
                continue
            provenance_items = entry.get("prov")
            if not isinstance(provenance_items, list):
                continue
            for provenance in provenance_items:
                if not isinstance(provenance, dict):
                    continue
                page_number = provenance.get("page_no")
                bbox = _region_bbox(provenance.get("bbox"))
                if isinstance(page_number, int) and page_number >= 1 and bbox is not None:
                    boxes.setdefault(page_number, []).append(bbox)
    return {page: tuple(page_boxes) for page, page_boxes in boxes.items()}


def _missing_index_cell_text(
    structure: Dict[str, Any], page_number: int, native_text: str
) -> str:
    """Keep OCR-only index cells without copying Docling's whole table rendering."""

    entries = structure.get("tables")
    if not isinstance(entries, list):
        return ""
    known_text = " ".join(native_text.split()).casefold()
    missing: list[str] = []
    for entry in entries:
        if not isinstance(entry, dict) or entry.get("label") != "document_index":
            continue
        provenance = entry.get("prov")
        if not isinstance(provenance, list) or not any(
            isinstance(item, dict) and item.get("page_no") == page_number
            for item in provenance
        ):
            continue
        data = entry.get("data")
        cells = data.get("table_cells") if isinstance(data, dict) else None
        if not isinstance(cells, list):
            continue
        for cell in cells:
            value = cell.get("text") if isinstance(cell, dict) else None
            if not isinstance(value, str) or not value.strip():
                continue
            value = value.strip()
            normalized = " ".join(value.split()).casefold()
            if f" {normalized} " not in f" {known_text} ":
                missing.append(value)
                known_text = f"{known_text} {normalized}"
    return "\n".join(missing)


def _native_page_text(cells: tuple[NativePdfTextCell, ...]) -> str:
    """Reconstruct readable lines from native cells in PDF coordinates."""

    lines: list[dict[str, Any]] = []
    positioned = [cell for cell in cells if cell.bbox is not None]
    unpositioned = [cell.text for cell in cells if cell.bbox is None]
    for cell in sorted(positioned, key=lambda item: (-item.bbox[3], item.bbox[0])):
        bottom, top = cell.bbox[1], cell.bbox[3]
        center = (bottom + top) / 2
        height = top - bottom
        line = next(
            (
                candidate
                for candidate in lines
                if abs(center - candidate["center"])
                <= max(2.0, min(height, candidate["height"]) * 0.5)
            ),
            None,
        )
        if line is None:
            lines.append({"center": center, "height": height, "cells": [cell]})
        else:
            line["cells"].append(cell)
    rendered = []
    for line in sorted(lines, key=lambda value: -value["center"]):
        ordered = sorted(line["cells"], key=lambda item: item.bbox[0])
        rendered.append(" ".join(cell.text for cell in ordered))
    # Invalid bounds prevent placement, but the cell's text still belongs in the index.
    return "\n".join(value for value in (*rendered, *unpositioned) if value.strip()).strip()


def _boxes_overlap(
    first: tuple[float, float, float, float],
    second: tuple[float, float, float, float],
) -> bool:
    """Return whether two PDF-point rectangles overlap with positive area."""

    return (
        min(first[2], second[2]) > max(first[0], second[0])
        and min(first[3], second[3]) > max(first[1], second[1])
    )


def _extract_docling_snapshot(
    content: bytes,
    extension: str,
    extraction_mode: DocumentExtractionMode = "standard",
) -> DocumentParseSnapshot:
    document = _parse_with_docling(content, extension, extraction_mode)
    structure = _sanitize_parser_structure(document.export_to_dict(coord_precision=3))
    text = document.export_to_markdown().strip()
    if not text and extension != ".pdf":
        raise ValueError("Document contains no extractable text")

    pages: tuple[DocumentSnapshotPage, ...] = ()
    if extension == ".pdf":
        native_cells = _native_pdf_cells(content)
        regions = _regions_from_docling_structure(
            structure,
            native_regions={
                page: tuple(cell.bbox for cell in cells if cell.bbox is not None)
                for page, cells in native_cells.items()
            },
            ocr_enabled=extraction_mode == "ocr",
        )
        document_index_pages = _document_index_page_numbers(structure)
        index_boxes = _document_index_boxes(structure)
        page_numbers = _page_numbers(structure) or sorted(regions)
        native_index_pages: set[int] = set()
        mixed_index_pages: set[int] = set()
        page_results = []
        for page_number in page_numbers:
            page_text = document.export_to_markdown(page_no=page_number).strip()
            if page_number in document_index_pages and native_cells.get(page_number):
                boxes = index_boxes.get(page_number, ())
                index_cells = tuple(
                    cell
                    for cell in native_cells[page_number]
                    if cell.bbox is None
                    or not boxes
                    or any(_boxes_overlap(cell.bbox, box) for box in boxes)
                )
                native_text = _native_page_text(index_cells)
                if native_text:
                    from docling_core.types.doc import DocItemLabel

                    recovered_cells = _missing_index_cell_text(
                        structure, page_number, native_text
                    )
                    if recovered_cells:
                        mixed_index_pages.add(page_number)
                    other_text = document.export_to_markdown(
                        page_no=page_number,
                        labels=set(DocItemLabel) - {DocItemLabel.DOCUMENT_INDEX},
                    ).strip()
                    page_text = "\n\n".join(
                        part
                        for part in (
                            "\n".join(part for part in (native_text, recovered_cells) if part),
                            other_text,
                        )
                        if part
                    )
                    native_index_pages.add(page_number)
            page_results.append(
                DocumentSnapshotPage(
                    page_number=page_number,
                    text=page_text,
                    regions=regions.get(page_number, ()),
                )
            )
        pages = tuple(page_results)
        if not any(page.text for page in pages):
            raise ValueError("Document contains no extractable text")
        if native_index_pages or not text:
            text = "\n\n".join(page.text for page in pages if page.text)
            pages = tuple(
                replace(
                    page,
                    regions=tuple(
                        replace(
                            region,
                            extraction_method=(
                                (
                                    "mixed"
                                    if page.page_number in mixed_index_pages
                                    else "native_text"
                                )
                                if page.page_number in native_index_pages
                                and region.element_type == "document_index"
                                else region.extraction_method
                            ),
                        )
                        for region in page.regions
                    ),
                )
                for page in pages
            )

    return DocumentParseSnapshot(
        text=text,
        structure=structure,
        parser_name="docling",
        parser_version=_docling_version(),
        parser_fingerprint=_fingerprint(
            _docling_parser_configuration(extraction_mode)
        ),
        pages=pages,
    )


def _exact_text_snapshot(text: str, extension: str) -> DocumentParseSnapshot:
    configuration = _exact_text_configuration(extension)
    return DocumentParseSnapshot(
        text=text,
        structure=configuration,
        parser_name="knoggin-exact-text",
        parser_version="1",
        parser_fingerprint=_fingerprint(configuration),
    )


def _page_locator(page: DocumentSnapshotPage) -> Dict[str, Any]:
    methods = {region.extraction_method for region in page.regions}
    method = next(iter(methods)) if len(methods) == 1 else "mixed" if methods else "unknown"
    return LayoutRegion(
        page_number=page.page_number,
        element_type="page",
        extraction_method=method,
    ).as_locator()


def extract_and_split_document(
    content: bytes,
    extension: str,
    extraction_mode: DocumentExtractionMode = "standard",
) -> DocumentExtraction:
    """Capture one canonical parse, then derive all retrieval chunks from it."""

    normalized_extension = extension.lower()
    if normalized_extension == ".pdf":
        snapshot = _extract_docling_snapshot(
            content,
            normalized_extension,
            extraction_mode,
        )
        chunks = [
            DocumentChunk(
                content=chunk,
                page_number=page.page_number,
                layout_region=_page_locator(page),
            )
            for page in snapshot.pages
            if page.text
            for chunk in split_text(page.text)
        ]
    elif normalized_extension == ".docx":
        snapshot = _extract_docling_snapshot(content, normalized_extension)
        chunks = split_document(snapshot.text, extension=".md")
    else:
        text = extract_text(content, normalized_extension)
        snapshot = _exact_text_snapshot(text, normalized_extension)
        chunks = split_document(text, extension=normalized_extension)
    if not chunks:
        raise ValueError("Document produced no non-empty chunks")
    return DocumentExtraction(text=snapshot.text, chunks=chunks, snapshot=snapshot)


def _flatten_pdf_outline(
    reader: PdfReader,
) -> list[tuple[int, str, int]]:
    """Return valid one-based outline destinations in reading order."""

    flattened: list[tuple[int, str, int]] = []

    def visit(items: list[Any], depth: int) -> None:
        for item in items:
            if isinstance(item, list):
                visit(item, depth + 1)
                continue
            try:
                page_number = reader.get_destination_page_number(item) + 1
            except Exception:
                continue
            title = str(getattr(item, "title", "")).strip()
            if title and 1 <= page_number <= len(reader.pages):
                flattened.append((page_number, title, depth))

    try:
        visit(reader.outline, 0)
    except Exception:
        return []
    return flattened


def _chapter_outline_entries(
    outline: list[tuple[int, str, int]],
) -> list[tuple[int, str, int]]:
    explicit = [
        entry
        for entry in outline
        if re.match(r"^chapter\s+\d+(?:\D|$)", entry[1], re.IGNORECASE)
    ]
    candidates = explicit or [
        entry for entry in outline if re.match(r"^\d+\s+\S", entry[1])
    ]
    if not candidates:
        return []
    if not explicit:
        shallowest_depth = min(entry[2] for entry in candidates)
        candidates = [entry for entry in candidates if entry[2] == shallowest_depth]
    by_page: dict[int, tuple[int, str, int]] = {}
    for entry in candidates:
        by_page.setdefault(entry[0], entry)
    chapters = [by_page[page] for page in sorted(by_page)]
    # One bookmark is not enough evidence of a chapter structure. Treat it as
    # an ordinary bookmark so auto mode can use the safer fixed-page fallback.
    return chapters if len(chapters) >= 2 else []


def _pdf_page_groups(
    reader: PdfReader,
    *,
    target_pages: int,
) -> tuple[PdfPageGroup, ...]:
    """Pack whole outline chapters into bounded, gap-free page groups."""

    if target_pages <= 0:
        raise ValueError("Docling page group target must be positive")
    page_count = len(reader.pages)
    if page_count == 0:
        raise ValueError("PDF contains no pages")

    outline = _flatten_pdf_outline(reader)
    chapters = _chapter_outline_entries(outline)
    if not chapters:
        return tuple(
            PdfPageGroup(start, min(start + target_pages - 1, page_count))
            for start in range(1, page_count + 1, target_pages)
        )

    boundaries = {1, page_count + 1}
    for start_page, _title, depth in chapters:
        boundaries.add(start_page)
        next_peer_page = next(
            (
                page
                for page, _next_title, next_depth in outline
                if page > start_page and next_depth <= depth
            ),
            page_count + 1,
        )
        boundaries.add(next_peer_page)
    ordered_boundaries = sorted(boundaries)
    spans = [
        PdfPageGroup(start, end - 1)
        for start, end in zip(ordered_boundaries, ordered_boundaries[1:])
        if start < end
    ]

    groups: list[PdfPageGroup] = []
    current: PdfPageGroup | None = None
    for span in spans:
        if current is None:
            current = span
            continue
        if current.page_count + span.page_count <= target_pages:
            current = PdfPageGroup(current.start_page, span.end_page)
            continue
        groups.append(current)
        current = span
    if current is not None:
        groups.append(current)
    return tuple(groups)


def _pdf_group_bytes(reader: PdfReader, group: PdfPageGroup) -> bytes:
    writer = PdfWriter()
    for page_index in range(group.start_page - 1, group.end_page):
        writer.add_page(reader.pages[page_index])
    output = io.BytesIO()
    writer.write(output)
    return output.getvalue()


def _rebase_pdf_group_extraction(
    extraction: DocumentExtraction,
    group: PdfPageGroup,
) -> DocumentExtraction:
    page_offset = group.start_page - 1
    pages = tuple(
        replace(
            page,
            page_number=page.page_number + page_offset,
            regions=tuple(
                replace(region, page_number=region.page_number + page_offset)
                for region in page.regions
            ),
        )
        for page in extraction.snapshot.pages
    )
    chunks = [
        replace(
            chunk,
            page_number=(
                chunk.page_number + page_offset
                if chunk.page_number is not None
                else None
            ),
            layout_region=(
                {**chunk.layout_region, "page": chunk.layout_region["page"] + page_offset}
                if chunk.layout_region is not None
                else None
            ),
        )
        for chunk in extraction.chunks
    ]
    return DocumentExtraction(
        text="\n\n".join(page.text for page in pages if page.text),
        chunks=chunks,
        snapshot=replace(extraction.snapshot, text="", pages=pages),
    )


def _combine_pdf_group_extractions(
    groups: list[tuple[PdfPageGroup, DocumentExtraction]],
    extraction_mode: DocumentExtractionMode,
    grouping_method: str,
) -> DocumentExtraction:
    if not groups:
        raise ValueError("PDF extraction produced no page groups")
    pages = tuple(page for _group, result in groups for page in result.snapshot.pages)
    text = "\n\n".join(page.text for page in pages if page.text)
    chunks = [chunk for _group, result in groups for chunk in result.chunks]
    first_snapshot = groups[0][1].snapshot
    structure = {
        "schema_name": "KnogginGroupedDoclingDocument",
        "version": 1,
        "page_group_target": _DOCLING_PAGE_GROUP_TARGET,
        "grouping_method": grouping_method,
        "groups": [
            {
                "start_page": group.start_page,
                "end_page": group.end_page,
                "structure": result.snapshot.structure,
            }
            for group, result in groups
        ],
    }
    snapshot = DocumentParseSnapshot(
        text=text,
        structure=structure,
        parser_name=first_snapshot.parser_name,
        parser_version=first_snapshot.parser_version,
        parser_fingerprint=_fingerprint(_docling_parser_configuration(extraction_mode)),
        pages=pages,
    )
    return DocumentExtraction(text=text, chunks=chunks, snapshot=snapshot)


async def _stop_docling_process(process: asyncio.subprocess.Process) -> None:
    """Stop and reap a dedicated extraction subprocess."""

    if process.returncode is not None:
        return
    process.terminate()
    try:
        async with asyncio.timeout(_DOCLING_PROCESS_STOP_SECONDS):
            await process.wait()
    except TimeoutError:
        process.kill()
        await process.wait()


async def extract_and_split_docling_document(
    content: bytes,
    extension: str,
    extraction_mode: DocumentExtractionMode = "standard",
    extraction_strategy: DocumentExtractionStrategy = "auto",
) -> DocumentExtraction:
    """Run PDF/DOCX extraction in a disposable spawned process.

    Process ownership stays here so success, failure, timeout, and caller
    cancellation all reap the worker.  Only the stable Knoggin extraction
    projection crosses back to the server process; Docling state dies with
    the worker.
    """

    normalized_extension = extension.lower()
    if normalized_extension not in {".pdf", ".docx"}:
        raise ValueError("Isolated Docling extraction only supports PDF and DOCX")
    if extraction_strategy not in {"auto", "full", "bounded"}:
        raise ValueError("Unsupported document extraction strategy")
    if _DOCLING_PROCESS_TIMEOUT_SECONDS <= 0:
        raise ValueError("DOCLING_TIMEOUT_SECONDS must be positive")
    if _DOCLING_PAGE_GROUP_TARGET <= 0:
        raise ValueError("DOCLING_PAGE_GROUP_SIZE must be positive")

    if normalized_extension == ".pdf":
        reader = PdfReader(io.BytesIO(content))
        page_count = len(reader.pages)
        if page_count == 0:
            raise ValueError("PDF contains no pages")
        use_bounded_groups = extraction_strategy == "bounded" or (
            extraction_strategy == "auto" and page_count > _DOCLING_PAGE_GROUP_TARGET
        )
        if not use_bounded_groups:
            return await _extract_and_split_docling_document_locked(
                content,
                normalized_extension,
                extraction_mode,
            )
        has_chapter_outline = bool(
            _chapter_outline_entries(_flatten_pdf_outline(reader))
        )
        page_groups = _pdf_page_groups(
            reader,
            target_pages=_DOCLING_PAGE_GROUP_TARGET,
        )
        extracted_groups: list[tuple[PdfPageGroup, DocumentExtraction]] = []
        for group_index, page_group in enumerate(page_groups, start=1):
            logger.info(
                "Docling extraction group "
                f"{group_index}/{len(page_groups)} | "
                f"pages={page_group.start_page}-{page_group.end_page}"
            )
            group_result = await _extract_and_split_docling_document_locked(
                _pdf_group_bytes(reader, page_group),
                normalized_extension,
                extraction_mode,
            )
            extracted_groups.append(
                (
                    page_group,
                    _rebase_pdf_group_extraction(group_result, page_group),
                )
            )
            logger.info(
                "Completed Docling extraction group "
                f"{group_index}/{len(page_groups)} | "
                f"pages={page_group.start_page}-{page_group.end_page}"
            )
        return _combine_pdf_group_extractions(
            extracted_groups,
            extraction_mode,
            "chapters" if has_chapter_outline else "fixed_pages",
        )
    return await _extract_and_split_docling_document_locked(
        content,
        normalized_extension,
        extraction_mode,
    )


async def _extract_and_split_docling_document_locked(
    content: bytes,
    normalized_extension: str,
    extraction_mode: DocumentExtractionMode,
) -> DocumentExtraction:
    """Run one worker under the admission lock, released between page groups."""

    # Per worker, not per document: a slow or timed-out group must not block
    # other documents for every remaining group.
    async with _DOCLING_PROCESS_LOCK:
        return await _extract_and_split_docling_document_unlocked(
            content,
            normalized_extension,
            extraction_mode,
        )


async def _extract_and_split_docling_document_unlocked(
    content: bytes,
    normalized_extension: str,
    extraction_mode: DocumentExtractionMode,
) -> DocumentExtraction:
    """Own one child process while the global Docling admission lock is held."""

    work_directory = Path(tempfile.mkdtemp(prefix="knoggin-docling-"))
    input_path = work_directory / "source.bin"
    result_path = work_directory / "result.pickle"
    stderr_path = work_directory / "stderr.log"
    try:
        # Inside the try: a failed write (disk full) still removes the folder.
        input_path.write_bytes(content)
        with stderr_path.open("wb") as stderr_file:
            start_process = asyncio.create_task(
                asyncio.create_subprocess_exec(
                    sys.executable,
                    "-m",
                    "core.knowledge.documents.extraction_worker",
                    str(input_path),
                    str(result_path),
                    normalized_extension,
                    extraction_mode,
                    stdout=asyncio.subprocess.DEVNULL,
                    stderr=stderr_file,
                )
            )
            try:
                process = await asyncio.shield(start_process)
            except asyncio.CancelledError:
                process = await start_process
                await asyncio.shield(_stop_docling_process(process))
                raise
        try:
            async with asyncio.timeout(_DOCLING_PROCESS_TIMEOUT_SECONDS):
                while not result_path.is_file() and process.returncode is None:
                    await asyncio.sleep(_DOCLING_PROCESS_POLL_SECONDS)
        except TimeoutError as exc:
            raise TimeoutError(
                "Docling extraction exceeded "
                f"{_DOCLING_PROCESS_TIMEOUT_SECONDS:g} seconds"
            ) from exc
        finally:
            await asyncio.shield(_stop_docling_process(process))

        if not result_path.is_file():
            detail = stderr_path.read_text(encoding="utf-8", errors="replace").strip()
            # A crash or OOM kill says nothing about the document: retryable.
            raise DependencyError(
                "Docling extraction process exited without returning a result "
                f"(exit code {process.returncode}): {detail[-1000:]}"
            )
        try:
            with result_path.open("rb") as result_file:
                status, payload = pickle.load(result_file)
        except (EOFError, pickle.UnpicklingError) as exc:
            raise DependencyError(
                "Docling extraction process returned an unreadable result"
            ) from exc
    finally:
        shutil.rmtree(work_directory, ignore_errors=True)

    if status == "ok":
        return payload
    if status == "dependency_error":
        raise DependencyError(payload)
    if status == "value_error":
        raise ValueError(payload)
    # Unexpected worker exceptions (including MemoryError) are retryable;
    # bad content arrives as value_error above.
    raise DependencyError(f"Docling extraction process failed: {payload}")


def _extract_notebook_text(content: bytes) -> str:
    try:
        notebook = json.loads(content.decode("utf-8-sig", errors="strict"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("Notebook is not valid JSON") from exc
    cells = notebook.get("cells") if isinstance(notebook, dict) else None
    if not isinstance(cells, list):
        raise ValueError("Notebook contains no cell list")

    serialized_cells = []
    for index, cell in enumerate(cells, start=1):
        if not isinstance(cell, dict):
            continue
        cell_type = cell.get("cell_type")
        source = cell.get("source", "")
        if cell_type not in {"code", "markdown"}:
            continue
        if isinstance(source, list):
            source = "".join(str(line) for line in source)
        if not isinstance(source, str) or not source.strip():
            continue
        serialized_cells.append(
            f"[[KNOGGIN_NOTEBOOK_CELL index={index} type={cell_type} "
            f"length={len(source)}]]\n{source}"
        )
    if not serialized_cells:
        raise ValueError("Notebook contains no extractable code or Markdown cells")
    return "\n\n".join(serialized_cells)
