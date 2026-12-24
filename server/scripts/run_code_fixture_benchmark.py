#!/usr/bin/env python3
"""Benchmark code retrieval on every fixture in doc_testing/code_fixtures.

For each fixture listed in queries.json this indexes the file with the local
embedding and reranker models, runs its queries, and records the rank of the
chunk holding the expected text, the chunk count, and whether that chunk's
line range covers the expected text.

It also counts reranker inputs longer than the reranker's limit: the cross
encoder cuts such a pair without a warning, so the end of a long chunk is
never scored.

Fixtures with an "edit" entry also test that a citation survives an edit:
take a quote from the chunk the first query found, insert 30 comment lines
before the passage and rename a nearby method, index the file again, and
check that the quote is still found, the query still finds it, and the
file's content hash changed (so a saved citation reports the file changed).

One throwaway database and one model load serve every fixture. Reports go to
doc_testing/reports/ (git-ignored): a JSON file and a markdown table.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import shutil
import sys
import tempfile
import time
from pathlib import Path
from typing import Any
from uuid import uuid4

from dotenv import load_dotenv

SERVER_ROOT = Path(__file__).resolve().parents[1]
REPOSITORY_ROOT = SERVER_ROOT.parent
sys.path.insert(0, str(SERVER_ROOT / "src"))

from run_full_document_ingestion import (  # noqa: E402
    DEFAULT_DATABASE_URL,
    _configure_model_downloads,
    _create_database,
    _drop_database,
)

from common.embedding_contract import (  # noqa: E402
    DEFAULT_EMBEDDING_MODEL,
    DEFAULT_RERANKER_MODEL,
)
from core.knowledge.db.embedding_rebuilder import EmbeddingRebuilder  # noqa: E402
from core.knowledge.documents import (  # noqa: E402
    DocumentService,
    ProjectFilesystemFactory,
)
from core.knowledge.embedding_service import EmbeddingService  # noqa: E402
from infrastructure.postgres_client import PostgresClient  # noqa: E402

FIXTURES = REPOSITORY_ROOT / "doc_testing" / "code_fixtures"
INSERTED_LINES = 30


def _parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--database-url", default=os.getenv("TEST_DATABASE_URL", DEFAULT_DATABASE_URL)
    )
    parser.add_argument("--queries", type=Path, default=FIXTURES / "queries.json")
    parser.add_argument("--only", action="append", help="run only these fixture names")
    parser.add_argument("--results-per-query", type=int, default=5)
    parser.add_argument("--allow-model-downloads", action="store_true")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    if args.output is None:
        stamp = time.strftime("%Y%m%d-%H%M%S")
        args.output = REPOSITORY_ROOT / "doc_testing" / "reports" / f"code-fixtures-{stamp}.json"
    return args


class RerankRecorder:
    """Wraps EmbeddingService.rerank to count inputs past the reranker's limit."""

    def __init__(self, embedding: EmbeddingService) -> None:
        self._embedding = embedding
        self._rerank = embedding.rerank
        self.pairs: list[dict[str, Any]] = []
        embedding.rerank = self  # type: ignore[method-assign]

    async def __call__(self, query, candidates, batch_size=None):
        scores = await self._rerank(query, candidates, batch_size)
        reranker = self._embedding._reranker
        tokenizer = getattr(reranker, "tokenizer", None)
        limit = getattr(reranker, "max_length", None) or getattr(
            tokenizer, "model_max_length", None
        )
        for candidate in candidates:
            tokens = (
                len(tokenizer(query, candidate, truncation=False)["input_ids"])
                if tokenizer is not None else None
            )
            self.pairs.append({
                "query": query, "tokens": tokens, "limit": limit,
                "truncated": bool(tokens and limit and tokens > limit),
                "candidate_head": candidate[:120],
            })
        return scores

    def take(self) -> list[dict[str, Any]]:
        pairs, self.pairs = self.pairs, []
        return pairs


def _line_of(text: str, needle: str) -> int | None:
    index = text.find(needle)
    return None if index < 0 else text.count("\n", 0, index) + 1


def _quote_from(content: str, expected: str) -> str:
    """Two lines of the chunk starting at the expected text: what a citation keeps."""
    lines = content.splitlines()
    for number, line in enumerate(lines):
        if expected in line:
            return "\n".join(lines[number:number + 2]).strip()
    return content.strip().splitlines()[0]


async def _search(service, query, name, limit):
    return [dict(row) for row in await service.search(query, n_results=limit, relative_path=name)]


def _rank(rows, expected) -> int | None:
    return next(
        (rank for rank, row in enumerate(rows, start=1) if expected in str(row.get("content", ""))),
        None,
    )


async def _fixture(service, client, recorder, name, spec, limit) -> dict[str, Any]:
    source = (FIXTURES / name).read_text(encoding="utf-8")
    started = time.perf_counter()
    document = await service.submit_document(content=source.encode(), original_name=name)
    if document["status"] != "indexed":
        raise RuntimeError(f"{name} did not index: {document.get('error_message')}")
    chunks = await client.fetch_all(
        "SELECT chunk_index, symbol_name, start_line, end_line FROM public.document_chunks "
        "WHERE document_id = %s ORDER BY chunk_index",
        (document["document_id"],),
    )
    result: dict[str, Any] = {
        "fixture": name, "lines": source.count("\n") + 1, "chunks": len(chunks),
        "symbols": sorted({row["symbol_name"] for row in chunks if row["symbol_name"]}),
        "index_seconds": round(time.perf_counter() - started, 2), "queries": [],
    }
    for query in spec["queries"]:
        rows = await _search(service, query["query"], name, limit)
        rank = _rank(rows, query["expected"])
        expected_line = _line_of(source, query["expected"])
        hit = rows[rank - 1] if rank else None
        pairs = recorder.take()
        result["queries"].append({
            **query, "rank": rank, "expected_line": expected_line,
            "chunk_lines": [hit.get("start_line"), hit.get("end_line")] if hit else None,
            "chunk_symbol": hit.get("symbol_name") if hit else None,
            "lines_cover_expected": bool(
                hit and expected_line
                and hit.get("start_line") <= expected_line <= hit.get("end_line")
            ),
            "reranked": len(pairs),
            "rerank_truncated": sum(pair["truncated"] for pair in pairs),
            "rerank_max_tokens": max((pair["tokens"] or 0 for pair in pairs), default=0),
            "top": [
                {"lines": [row.get("start_line"), row.get("end_line")],
                 "symbol": row.get("symbol_name"), "score": row.get("score")}
                for row in rows
            ],
        })
    if "edit" in spec:
        result["edit"] = await _edit(service, client, document, source, spec, limit, recorder)
    return result


async def _edit(service, client, document, source, spec, limit, recorder) -> dict[str, Any]:
    edit = spec["edit"]
    query = spec["queries"][edit["query"]]
    name = document["relative_path"]
    rows = await _search(service, query["query"], name, limit)
    rank = _rank(rows, query["expected"])
    recorder.take()
    if rank is None:
        return {"skipped": "the query did not find the passage before the edit"}
    quote = _quote_from(str(rows[rank - 1]["content"]), query["expected"])
    old_name, new_name = edit["rename"]
    # A quote that holds the renamed method must stop matching after the edit,
    # so the check cannot pass by matching anything.
    renamed_line = next(line for line in source.splitlines() if old_name in line).strip()
    before = {
        "quote": await service.excerpt_still_present(
            document_id=document["document_id"], excerpt=quote),
        "renamed_line": await service.excerpt_still_present(
            document_id=document["document_id"], excerpt=renamed_line),
    }
    inserted = "".join(
        f"// Inserted line {number}: notes added above the passage after it was cited.\n"
        for number in range(1, INSERTED_LINES + 1)
    )
    anchor = source.index(edit["insert_before"])
    anchor = source.rfind("\n", 0, anchor) + 1
    edited = source[:anchor] + inserted + source[anchor:]
    edited = edited.replace(old_name, new_name)
    await service.update_project_file(
        name, edited, expected_content_hash=hashlib.sha256(source.encode()).hexdigest()
    )
    current = (await service.project_documents_for_paths([name]))[name]
    if current["status"] != "indexed":
        current = await service.index_document(document_id=current["document_id"])
    rows = await _search(service, query["query"], name, limit)
    new_rank = _rank(rows, query["expected"])
    hit = rows[new_rank - 1] if new_rank else None
    pairs = recorder.take()
    new_line = _line_of(edited, query["expected"])
    chunk_after = next(
        (row for row in await client.fetch_all(
            "SELECT start_line, end_line, content FROM public.document_chunks "
            "WHERE document_id = %s ORDER BY chunk_index", (current["document_id"],))
         if new_line and row["start_line"] <= new_line <= row["end_line"]),
        None,
    )
    return {
        "quote": quote,
        "document_id_kept": current["document_id"] == document["document_id"],
        "status_after": current["status"],
        "content_hash_changed": current["content_hash"] != document["content_hash"],
        "before": before,
        "after": {
            "quote": await service.excerpt_still_present(
                document_id=current["document_id"], excerpt=quote),
            "renamed_line": await service.excerpt_still_present(
                document_id=current["document_id"], excerpt=renamed_line),
        },
        "rank_before": rank, "rank_after": new_rank,
        "expected_line_before": _line_of(source, query["expected"]),
        "expected_line_after": new_line,
        "chunk_lines_after": [hit.get("start_line"), hit.get("end_line")] if hit else None,
        "chunk_holding_passage_after": {
            "lines": [chunk_after["start_line"], chunk_after["end_line"]],
            "passage_offset_chars": str(chunk_after["content"]).find(query["expected"]),
            "chars": len(str(chunk_after["content"])),
        } if chunk_after else None,
        "top_after": [
            {"lines": [row.get("start_line"), row.get("end_line")], "score": row.get("score")}
            for row in rows
        ],
        "rerank_after": [
            {"tokens": pair["tokens"], "truncated": pair["truncated"]} for pair in pairs
        ],
        "lines_cover_expected_after": bool(
            hit and new_line and hit.get("start_line") <= new_line <= hit.get("end_line")
        ),
    }


def _markdown(report: dict[str, Any]) -> str:
    lines = [
        f"Models: {report['models']['embedding']} + {report['models']['reranker']} "
        f"({report['models']['backend']}, {report['models']['provider']})", "",
        "| Fixture | Lines | Chunks | Ranks | Lines cover | Reranker pairs cut |",
        "| --- | --- | --- | --- | --- | --- |",
    ]
    for row in report["fixtures"]:
        if "error" in row:
            lines.append(f"| {row['fixture']} | - | - | failed: {row['error']} | - | - |")
            continue
        ranks = " / ".join(str(q["rank"] or "miss") for q in row["queries"])
        cover = " / ".join("yes" if q["lines_cover_expected"] else "no" for q in row["queries"])
        cut = sum(q["rerank_truncated"] for q in row["queries"])
        total = sum(q["reranked"] for q in row["queries"])
        lines.append(
            f"| {row['fixture']} | {row['lines']} | {row['chunks']} | {ranks} | {cover} "
            f"| {cut} of {total} |"
        )
    edits = [row for row in report["fixtures"] if "edit" in row]
    if edits:
        lines += [
            "", "| Fixture | Quote found before / after | Renamed line after | "
            "Hash changed | Rank before / after | Lines cover after |",
            "| --- | --- | --- | --- | --- | --- |",
        ]
        for row in edits:
            edit = row["edit"]
            if "skipped" in edit:
                lines.append(f"| {row['fixture']} | skipped: {edit['skipped']} | | | | |")
                continue
            lines.append(
                f"| {row['fixture']} | {edit['before']['quote']} / {edit['after']['quote']} "
                f"| {edit['after']['renamed_line']} | {edit['content_hash_changed']} "
                f"| {edit['rank_before']} / {edit['rank_after'] or 'miss'} "
                f"| {edit['lines_cover_expected_after']} |"
            )
    return "\n".join(lines) + "\n"


async def _run(args) -> dict[str, Any]:
    _configure_model_downloads(allowed=args.allow_model_downloads)
    spec = json.loads(args.queries.read_text(encoding="utf-8"))["fixtures"]
    names = [name for name in spec if not args.only or name in args.only]
    database = f"knoggin_code_fixtures_{uuid4().hex[:12]}"
    project_id = f"code-fixtures-{uuid4().hex[:12]}"
    project_root = Path(tempfile.mkdtemp(prefix="knoggin-code-fixtures-"))
    database_url = _create_database(args.database_url, database)
    client = PostgresClient(database_url, min_size=1, max_size=2)
    embedding = EmbeddingService(
        embedding_model=os.getenv("EMBEDDING_MODEL", DEFAULT_EMBEDDING_MODEL),
        reranker_model=os.getenv("RERANKER_MODEL", DEFAULT_RERANKER_MODEL),
        device="cpu",
        embedding_backend=os.getenv("EMBEDDING_BACKEND", "onnx"),
    )
    report: dict[str, Any] = {"fixtures": []}
    try:
        await client.connect()
        await client.execute(
            "INSERT INTO public.projects (project_id, user_name, name, domain_config) "
            "VALUES (%s, 'code_fixture_runner', 'Code fixtures', '{\"version\": 1}'::jsonb)",
            (project_id,),
        )
        await embedding.load_models()
        await embedding.load_reranker()
        await EmbeddingRebuilder(client, embedding).ensure_configuration()
        report["models"] = {
            "embedding": embedding._embedding_model if hasattr(embedding, "_embedding_model")
            else DEFAULT_EMBEDDING_MODEL,
            "reranker": DEFAULT_RERANKER_MODEL,
            "backend": embedding.embedding_backend, "provider": embedding.onnx_provider,
        }
        recorder = RerankRecorder(embedding)
        service = DocumentService(
            project_id=project_id, postgres_client=client, embedding_service=embedding,
            readable_project_ids=[project_id],
            filesystem_factory=ProjectFilesystemFactory(project_root),
            document_rerank_enabled=True,
        )
        for name in names:
            try:
                row = await _fixture(
                    service, client, recorder, name, spec[name], args.results_per_query
                )
            except Exception as error:  # noqa: BLE001 - report it and go on
                row = {"fixture": name, "error": f"{type(error).__name__}: {error}"}
            report["fixtures"].append(row)
            print(f"{name}: " + (row.get("error") or " / ".join(
                str(q["rank"] or "miss") for q in row["queries"])), flush=True)
    finally:
        embedding.cleanup()
        await client.close()
        _drop_database(args.database_url, database)
        shutil.rmtree(project_root, ignore_errors=True)
    return report


def main(argv=None) -> int:
    load_dotenv(REPOSITORY_ROOT / ".env")
    args = _parse_args(argv)
    report = asyncio.run(_run(args))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2, default=str) + "\n", encoding="utf-8")
    table = args.output.with_suffix(".md")
    table.write_text(_markdown(report), encoding="utf-8")
    print("\n" + table.read_text(encoding="utf-8"))
    print(f"Report written to {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
