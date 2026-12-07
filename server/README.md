# Knoggin Server

This package contains Knoggin's Python engine: project and session management, agent tools, ingestion, retrieval, and Postgres storage. An embedding application starts the runtime and owns any user interface or HTTP service.

## Getting started

Follow the [repository setup](../README.md#local-setup) to start Postgres and install dependencies. The runtime entry point is `ApplicationRuntime.start(user_name=..., config_dir=...)` in `src/runtime/application.py`. Shut it down with `await runtime.shutdown()` when the host application exits.

The `config_dir` argument selects where Knoggin manages `knoggin.yml`. The runtime does not provide a standalone server command.

## How the engine works

### Main information structures

| Structure | What it holds and how it is used |
| --- | --- |
| **Project Brief (`PROJECT.md`)** | User-written goals, background, and preferences for a project. The agent reads it as project guidance. |
| **Context (`CONTEXT.md`)** | The project's current working memory. Knoggin stores it as versioned blocks with evidence links, then renders the latest revision into `CONTEXT.md` for people to read and edit. The agent receives the committed Context when it works in that project. |
| **Run Notebook** | The agent's working memory during one run. It collects results from message, entity, graph, Episode, document, and web tools under stable references, then gives the agent a bounded view of what it has found. It is not persisted after the run. |
| **Semantic window** | A bounded group of completed conversation exchanges. It freezes the source messages and processing settings so Episode, Context, and knowledge updates can move through durable checkpoints. |
| **Episode** | A summary of related conversation messages: what happened, what changed, and what remains unresolved. It keeps links to those messages and can connect to the entities and relationships mentioned in them. |
| **Entity identity and project entity context** | A stable identity lets Knoggin recognize the same entity across a user's projects. Each project keeps its own type, topic, and activity for that identity. |
| **Relationship observations** | Evidence-backed connections between entities in a project. These observations support graph retrieval and can be reviewed when they conflict. |
| **Project files and source references** | Original files stay in the project library; searchable chunks are derived from them. Source references and Context supports let Knoggin trace derived information back to messages or documents. |

In short, source messages and files supply evidence; semantic windows turn conversation history into Episodes, Context revisions, and graph knowledge. Retrieval brings relevant pieces into the Run Notebook while the agent works. Context remains the project's durable memory across runs.

### What Context contains and where it goes

Context is a readable summary of a project's current state, active work, decisions and constraints, preferences, and open questions. Those are the default sections; a project's domain configuration can define different ones. Each piece of text is a block with its own identity and type, such as a user assertion, source-grounded information, an agent-derived note, or a human edit. Supported blocks link back to the messages or assistant-used sources behind them.

Knoggin saves each Context revision in Postgres and renders the latest one as `CONTEXT.md`. A person can edit that file; Knoggin reconciles the edit into a new revision. The agent receives the committed Context in its project prompt as current working memory. It can use Episodes, messages, and documents to check details when needed.

The knowledge stage builds the entity graph from each Episode's messages, one Episode per model call, with calls run in parallel. Names already in the graph are matched directly; the extraction model finds the rest and then the relationships between them, using the entity types and relationship vocabulary from the project's domain configuration. Every entity and relationship cites the messages that state it, so it disappears with those messages. A later message that changes a fact adds a newer observation; the older one stays as history. Notes you write in `CONTEXT.md` stay in Context for every agent but do not feed the graph.

### Ingestion

Knoggin stores conversation messages first, then processes completed exchanges in bounded, project-owned semantic windows. Each window moves through durable stages: it builds Episodes, updates project context, and extracts entities and relationships. The stages can resume after a failure without treating partial work as complete.

Episodes summarize what happened across related messages, including developments and unresolved points. Entity matching uses the project's domain configuration and known aliases, with model-assisted extraction where configured. Knoggin keeps the source messages behind these derived records so an agent can inspect the evidence later.

Project files follow a separate path. Knoggin keeps the files in a confined project library, extracts text and structure, splits them into searchable chunks, and indexes those chunks. The project files remain the source of truth; the index can be rebuilt from them.

### Knowledge storage

Postgres holds messages, Episodes, document metadata and chunks, entity records, relationship observations, and their source references. The local database image adds pgvector for embeddings. The knowledge graph lives in ordinary tables: graph lookups and path searches query the relationships table directly.

Entity identity is shared across a user's projects. Project context, documents, Episodes, and relationship observations stay scoped to their projects. Knoggin records observed relationships with evidence rather than silently treating every extraction as a settled fact. Potential duplicate entities and conflicting relationship evidence can be reviewed through maintenance workflows.

### Retrieval

Conversation search combines full-text and embedding matches and can rerank candidates before returning surrounding message context. Each finished exchange gets its own embedding as soon as it closes, so recent conversation is searchable before any Episode covers it. Episode search returns compact summaries first; an agent can then open an Episode to read its source messages. Entity search and graph traversal expose related entities and the evidence for their connections.

Document search is a separate path. It combines text and embedding matches over indexed chunks, can rerank results, and supports narrowing the search to a document or project subtree. Reads respect the project's configured visibility into other projects.

## Checks

Run these from the repository root:

```powershell
uv run --package server pytest server/tests
uv run ruff check server/src server/tests
```

The package is under active development and is not yet released.
