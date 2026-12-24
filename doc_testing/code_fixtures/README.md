# Cross-language code retrieval fixtures

Sixteen fixtures, two per language (TypeScript, JavaScript, Java, C#, C++, Go,
Rust, Zig):

- `DocumentIndexCoordinator.*`: about 560 lines of repetitive methods. They
  probe chunk boundaries and symbol metadata, not the difficulty of real code.
- `DocumentIndexerRealistic.*`: 160 to 210 lines porting the repository's
  Python `DocumentIndexer` (claiming, hash checks, publication, reconciliation,
  embedding validation, recovery, a drain loop). Competing recovery, retry and
  embedding methods make their ranks a stronger signal.

All sixteen parse without Tree-sitter syntax errors. The JavaScript port passes
`node --check`, the Java port `javac`, and the C++ port
`g++ -std=c++20 -fsyntax-only`; no compiler was available for C#, Go, Rust or
Zig.

## Running the benchmark

From `server/`, with the local models cached (`scripts/prefetch_models.py`)
and a Postgres server at `TEST_DATABASE_URL`:

```sh
uv run python scripts/run_code_fixture_benchmark.py
uv run python scripts/run_code_fixture_benchmark.py --only DocumentIndexerRealistic.go
```

It creates a throwaway database, loads the embedding and reranker models once,
indexes each fixture listed in [`queries.json`](queries.json), and writes a JSON
report and a markdown table to `doc_testing/reports/` (git-ignored).

For each query it records the rank of the first result whose text contains the
query's `expected` text, whether that chunk's line range covers it, and how
many reranker inputs were over the reranker's 512-token limit. To add a
fixture, put the file here and give it three queries in `queries.json`; an
`edit` entry also runs the edit check below.

For one file with your own queries, `scripts/run_code_document_retrieval.py`
still works (`--query` and `--expected-term`, repeated in pairs).

## Results (2026-12-24)

`BAAI/bge-base-en-v1.5` with `BAAI/bge-reranker-base`, ONNX on CPU. Ranks are
for the three queries in `queries.json`, in order; the line range of the
ranked chunk covered the expected text in every case.

| Fixture | Lines | Chunks | Ranks | Reranker inputs cut |
| --- | --- | --- | --- | --- |
| Coordinator.ts | 564 | 41 | 1 / 1 / 1 | 0 of 45 |
| Coordinator.js | 564 | 41 | 1 / 1 / 1 | 0 of 45 |
| Coordinator.java | 564 | 41 | 1 / 1 / 1 | 0 of 45 |
| Coordinator.cs | 564 | 41 | 1 / 1 / 1 | 0 of 45 |
| Coordinator.cpp | 565 | 41 | 1 / 1 / 1 | 0 of 45 |
| Coordinator.rs | 565 | 42 | 1 / 1 / 1 | 0 of 45 |
| Coordinator.go | 564 | 42 | 1 / 1 / 1 | 0 of 45 |
| Coordinator.zig | 564 | 41 | 1 / 2 / 1 | 0 of 45 |
| Realistic.ts | 159 | 22 | 1 / 1 / 2 | 0 of 45 |
| Realistic.js | 183 | 16 | 1 / 1 / 2 | 3 of 45 |
| Realistic.java | 212 | 35 | 1 / 1 / 1 | 0 of 45 |
| Realistic.cs | 158 | 19 | 1 / 1 / 1 | 0 of 45 |
| Realistic.cpp | 189 | 28 | 1 / 1 / 1 | 0 of 45 |
| Realistic.go | 197 | 21 | 1 / 1 / 3 | 3 of 45 |
| Realistic.rs | 181 | 24 | 1 / 1 / 2 | 3 of 45 |
| Realistic.zig | 164 | 33 | 1 / 2 / 2 | 0 of 45 |

Every query found its passage in the top three, and 41 of 48 at rank 1.

- **Every language chunks per method.** Classes, impls, traits and namespaces
  in TypeScript, JavaScript, Java, C#, C++ and Rust are split at their methods,
  and each method chunk is named `Class.method` (`Indexer.recover` for a Rust
  impl). Comments, decorators and attributes directly above a method stay with
  it, up to 20 lines; a longer comment block stays out, so a method's chunk is
  not swamped by a file header or a commented-out block.
- **The reranker sees whole chunks.** It is a cross-encoder that cuts a
  question and chunk pair at 512 tokens without a warning. Method chunks fit,
  so only the few long methods are cut.
- **The "659 > 512" tokenizer message is not a truncation.** It is printed the
  first time the embedding service measures a text longer than the model's
  limit (`_validate_embedding_inputs`, `split_for_embedding`); that text is
  then split to fit before it is embedded.

Files indexed before method chunking are reindexed when the project's indexer
starts: code snapshots now carry a chunking revision in their parser
fingerprint, and recovery queues any indexed code file whose fingerprint is
older.

## A citation after an edit

A citation keeps a path and a quote, and re-finds its passage by the quote when
line numbers no longer hold. Each realistic fixture tests that: take two lines
from the chunk the recovery query found, insert 30 comment lines above the
passage, rename a nearby method, index the file again, and check.

| Fixture | Quote found after | Renamed line found | Hash changed | Rank before / after |
| --- | --- | --- | --- | --- |
| Realistic.ts | yes | no | yes | 1 / 1 |
| Realistic.js | yes | no | yes | 1 / 1 |
| Realistic.java | yes | no | yes | 1 / 1 |
| Realistic.cs | yes | no | yes | 1 / 1 |
| Realistic.cpp | yes | no | yes | 1 / 1 |
| Realistic.go | yes | no | yes | 1 / 1 |
| Realistic.rs | yes | no | yes | 1 / 1 |
| Realistic.zig | yes | no | yes | 1 / 1 |

In every fixture:

- the quote check (`excerpt_still_present`) found the quote after the edit;
- the line of the renamed method stopped matching, so the check does not pass
  by matching anything;
- the content hash changed, so a citation saved before the edit reports the
  file as changed;
- the same query still ranked the method's chunk first, and its line range
  covered the moved passage.

`tests/contract/storage/test_code_citation_survives_edit.py` runs this check
on the TypeScript port with the local models (`-m "slow and model"`), and
also checks that the top chunk is named
`DocumentIndexerRealistic.recoverPendingIndexes`. It skips where the models
are not cached.

## History

Before method chunking (earlier on 2026-12-24), the class languages were cut
by size: five chunks of about 110 lines for a 560-line Coordinator file, with
only the class name as symbol metadata. Ranks were still all in the top five,
but the reranker cut 12 to 15 of 15 inputs for the Coordinator fixtures, and
after the edit the Java port's method signature landed in a different chunk
from its body, so the recovery query missed the top five.

The first baseline (November 2026) used exact-symbol, retry and chunk-boundary
queries that were not recorded; its ranks were TypeScript 1 / 1 / 1,
JavaScript 1 / 3 / 1, Java 1 / 5 / 1, C# 1 / 3 / 1, C++ 1 / 3 / 1 and Rust
1 / 1 / 5. Go was not run then: chunking crashed with `tree-sitter` 0.26.0,
fixed by pinning the binding to 0.25.2.
