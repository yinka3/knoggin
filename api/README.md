# Knoggin API

The `api/` package is the local HTTP bridge between `server/` and the app. One
process serves one user: it starts one `ApplicationRuntime` for
`RUNTIME_USER_NAME` and `SETTINGS_DIR` from `.env`, and requests cannot pick a
different user or settings store.

```bash
uv run --package api uvicorn app:create_app --factory --env-file .env --host 127.0.0.1
```

Or run everything, Postgres included, with `docker compose up -d` (see the root
README).

`GET /v1/docs` lists every route the API serves, read from the app itself.
This README covers the rules the route list cannot show.

## Conventions

- **Errors** are `{"error": {"code": "...", "message": "..."}}` with a matching
  HTTP status. Clients should branch on `code`.
- **Pages** return `items` and `next_cursor`; pass the cursor back unchanged.
- **Edits that can race** (domain, notebooks, episodes, project files) take an
  expected version, revision, or content hash and return 409 when it is stale.
- **Archived projects** stay readable; changes return `project_archived` (409).
- **Credentials** come from the environment first (`OPENROUTER_API_KEY`,
  `BRAVE_API_KEY`, `TAVILY_API_KEY`, `JEV_API_KEY`, `HF_TOKEN`, `KAGGLE_USERNAME`
  + `KAGGLE_KEY`, `GITHUB_TOKEN`), then from logins saved with
  `PUT /v1/connections/{service}` (`{"values": {...}}`, every field of the
  service). Saved logins live in `credentials.json` in the config folder, owner
  readable only, and are never returned: `GET /v1/connections` shows only
  `configured` and `source` (`environment` or `saved`). `DELETE` forgets a saved
  one. A saved OpenRouter key takes effect immediately. Hugging Face, Kaggle
  and GitHub logins reach sandbox commands only in projects that list them in
  `connections` (set on create or `PATCH /v1/projects/{id}`).
- **Sandbox profiles:** a project's `sandbox_profile` (set on create or
  `PATCH /v1/projects/{id}`; `null` returns it to the default) picks the image
  its commands run in: `minimal` (Python only), `full` (adds git, Node/npm,
  the SQLite CLI and DuckDB), `cpp` (full plus GCC, Make and CMake, C++20 by
  default) or `go` (full plus Go). The default is
  `developer_settings.workspace_commands.default_profile` (`full`). Images
  other than `minimal` are built on the host on first use, which takes a few
  minutes once.
- **Sandbox reset:** `POST /v1/projects/{id}/sandbox/reset` discards the
  project's command container; the next command starts a fresh one. Installed
  packages and downloads under `/home/sandbox` are kept.
- **Sandbox services:** each command runs in a fresh container that is
  removed when it ends. The agent can also start long-running services (a
  database, a dev server), each in its own container capped at
  `service_memory_mb` (1024), which commands reach on localhost; nothing has
  internet. `GET /v1/projects/{id}/sandbox/services` lists them with status,
  memory cap and recent output; `DELETE
  /v1/projects/{id}/sandbox/services/{name}` stops one, and the sandbox reset
  removes them all. They also stop after `idle_minutes` without commands, when
  the project's last chat closes, and when it is archived or deleted. Neither
  call waits for a running command.
- **Settings** are edited with `PATCH /v1/settings/{section}`. Check
  `fully_applied` and `restart_required_fields` in the response. Every limit
  mentioned below lives under `developer_settings`.
- **Timezone**: `PATCH /v1/settings/timezone` takes a JSON string, an IANA
  name such as `"America/New_York"`, or `""` to clear it. `GET /v1/settings`
  returns the saved `timezone` and the `effective_timezone` in use, which is
  the machine's zone when none is saved.
- **Model server check**: `POST /v1/settings/llm/check` tests the saved `llm`
  settings, or unsaved `base_url` and model names given in the body, without
  generating text. It reports `reachable`, whether the server refused the key
  (`key.refused`, naming the variable it reads), each model's `found` and
  `context_tokens`, and `ok` with a one-line `message`. Keys never travel in
  the request.
- **CORS** allows `localhost:3000` and `127.0.0.1:3000`.

## Runs

- `POST /v1/sessions/{session_id}/runs` returns an SSE stream: `run_started`,
  `message_delta`, `tool`, `source_added`, `usage_updated`, `steer_applied`,
  then one of `run_completed`, `clarification_required`, `run_cancelled`, or
  `run_failed`. Every event carries `run_id` and a `sequence`.
- A run sent without `research_mode` may have its depth chosen from the
  user's words ("quick answer", "go deeper") when `jev.settings_mode` is
  `active`. It then starts with `run_settings_chosen`: `depth` (`quick`,
  `research` or `deep_research`), the `research_mode` it runs in, JEV's
  `confidence`, and, when the user seemed to ask for it from now on, a
  `proposed_default` that is never saved by itself. To undo it, send the run
  again with `research_mode` set.
- **Saved depth:** `PUT /v1/projects/{project_id}/run-settings` with
  `{"default_depth": "research"}` saves a project's depth, such as when the
  user confirms a `proposed_default`; `null` clears it, and `GET` reads it.
  A run uses `research_mode` when sent, then what the message's words ask for,
  then the saved depth, then the usual run.
- **Reconnecting:** a run keeps going for `run_events.unwatched_run_grace_seconds`
  (default 120) after its last viewer disconnects. Resume with
  `GET .../runs/{run_id}/events?after={last_sequence}`. If nobody reconnects in
  time, the run stops with `run_cancelled` and `"reason":"unwatched"`.
  `GET .../runs` gives the active run ID if the first event was missed. Live
  runs and their events do not survive an API restart.
- **During a run:** `POST .../steers` sends one instruction the next step
  applies, and `POST .../follow-ups` queues up to five later turns.
- **Editing a message:** start a run with `replaces_message_id`, a user
  message of the same session whose answer has finished. The old message and
  its answer leave the chat at once, and the new one gets a fresh answer.
  History shows the replacement at the end of the chat, with
  `replaces_message_id`; later exchanges stay. Memory drops what it learned
  from the old exchange the way a forget does, then learns the new wording.
  The old wording is kept, not erased, unless a later forget reaches it.
  Edits are not listed in `.../forget-records`. A message that was
  forgotten, already replaced, or is not in the session returns
  `message_not_found` (404); one still being answered,
  `message_not_finished` (409).
- **Annotations:** a run, steer, or follow-up may quote up to five spans of
  earlier answers: `{"message_id", "start", "end", "quote"}`. Offsets are
  Unicode code points (JavaScript must convert from UTF-16), and the quote must
  match the stored answer exactly.
- **Tools:** `enabled_tools` takes tool names or the groups `core`, `web`, and
  `maintenance`. A run's choice wins over the session's, then the agent's, then
  `tools.default_groups`. With `tools.disclosure: tiered`, working steps send
  the core reading tools in full and list the rest one line each; the agent
  calls `load_tools` to use a listed one. Off (`full`) by default.
- **Prompt cache:** editing project context, the project brief, or other text
  sent early in a model prompt can reduce provider cache reuse on later calls.
  Those calls may take longer or cost more until the new prefix is cached.
  A revision number alone does not imply a cache miss; provider behavior varies.

## Importing chats

`POST /v1/sessions/{session_id}/imports` adds recorded turns without running
the agent: `{"exchanges": [{"user_content", "user_timestamp",
"assistant_content"?, "assistant_timestamp"?}]}`. Times without a zone are UTC.
Imported turns become memory like any chat. A turn with the same content and
time is stored once, so a stopped import can be sent again. Up to
`ingestion.max_import_exchanges` (default 1000) exchanges per request.

## Background work

The engine reports finished background work by adding a turn to the chat that
asked for it (shown in `/follow-ups`):

- **Background tasks** (`POST .../background-tasks` with `question` and
  `mode`: `normal`, `research` or `deep_research`). A normal task has the chat's
  tools except starting more tasks. After a restart, a task that was cut off is
  `interrupted` and waits for `POST .../background-tasks/{job_id}/resume` (or
  `background_tasks.resume_after_restart`), because rerunning it costs again.
- **Tool work handed to the background** (a long command): when its run stops
  because nobody was watching, it keeps going and reports when done; a stop
  the user asked for stops it too. `GET .../handoffs` lists a chat's items,
  `DELETE .../handoffs/{item_id}` stops one. One per chat
  (`background_tasks.max_handoffs_per_chat`); after a restart a running item is
  `interrupted`.
- **Folder imports** given a `session_id` report once every file is indexed or
  has failed for good.
- **Duplicate entities** are checked every `jobs.duplicate_review.interval_hours`
  (default 5) and open `entity_merge` reviews. Nothing merges until the user
  applies one.

## Multi-step flows

- **Large folder upload:** `POST .../folders/intakes` with each file's path and
  size, `PUT` each file's bytes, `POST .../preview`, then `POST .../commit`
  until `complete`. Staging lives in the API process only. Pass `workspace`
  on either import route to place the files under that workspace.
- **Duplicate pairs that need a choice:** `GET /v1/maintenance/duplicates`, then
  `/v1/maintenance/merges/preview` with `context_choices`, then
  `POST /v1/maintenance/merges`. Or dismiss the pair for good.
- **JEV corrections:** flag through `.../jev-context-corrections` or
  `.../jev-identity-corrections`, inspect the review and preview, then apply.
- **Forgetting:** `POST /v1/projects/{id}/forget` with `values` (words to
  forget wherever they appear, 3 to 500 characters each), `message_ids`, or
  `block_ids` (current Context blocks). No model decides what goes. Each
  message goes with its whole exchange and leaves search, the Brain, and open
  loops at once; the response lists them. The project's memory job then
  removes the Context blocks that depend on them and rewrites the Episodes
  and relationship notes drawn from them, before it saves new conversation
  (a window already in progress finishes first). Erasure
  follows after `ingestion.forget.erase_after_days`. A block not in current
  Context returns `context_block_not_found` (404); when nothing matched,
  `forget_id` is null. `GET .../forget-records` lists every request with its
  `origin` (`conversation` or `user`) and whether its cleanup has finished.
- **Conflicts:** `GET /v1/projects/{id}/maintenance/conflicts` lists possible
  conflicts found in the project's relationship evidence (`status`: `open`,
  the default, `closed` or `all`); `GET .../conflicts/{conflict_id}` shows one
  with its evidence snapshot and, once resolved, the classification.
  `POST .../conflicts/{conflict_id}/resolution` with `resolution_kind`
  (`confirmed_conflict`, `normal_temporal_change`, `not_a_conflict`,
  `insufficient_evidence`, or `custom` with a `resolution_note`) records your
  judgment; the evidence and relationships are not rewritten. Sending the same
  resolution again returns it; a different one returns
  `conflict_already_resolved`, and a dismissed or stale conflict
  `conflict_closed` (409). Dismissing without a classification still goes
  through `.../reviews/{review_id}/decision`.
- **Entity cleanup:** `GET /v1/projects/{id}/maintenance/entity-cleanup` lists
  the project's entities, least recently mentioned first, with how many of
  this project's messages, relationships and Episodes use each (`limit` up to
  100). `POST` the same path with `entity_ids` (up to 100) to delete them from
  this project: their relationships, mentions and Episode links here go,
  messages stay, and an entity another project uses stays there. A merged
  entity goes with the ones merged into it. Your own entity can't be deleted.
- **After changing the domain:** `GET .../maintenance/reclassification` shows
  how the active domain would change stored entity types and topics, and
  `GET .../maintenance/relationship-normalization` the same for relationship
  types; nothing changes. `POST` either with the preview's `domain_version` as
  `expected_domain_version` (optional `batch_size`, and `max_entities` or
  `max_relationships`) to apply it. A domain changed since returns
  `domain_version_conflict`; entities are shared, so a chat open in any
  project returns `projects_busy` with `active_project_ids`. Archived
  projects can preview but not apply.
- **Regenerating an Episode:** `POST /v1/projects/{id}/episodes/{episode_id}/regenerate`
  writes the Episode's narrative again from its source messages, in one
  extraction-model call, and saves nothing. The reply has the `draft`
  (`summary`, `new_developments`, `updates`, `unresolved`), its
  `narrative_chars` against `max_narrative_chars`, and the Episode's
  `updated_at` as `expected_updated_at`. To keep it, `PUT` the Episode with
  the draft and that `expected_updated_at`, as for any edit; trim it first if
  it is over the limit. Forgotten messages are left out; an Episode with none
  left returns `episode_has_no_sources` (409). Events and the graph are not
  rebuilt.
- **Changes to your notes:** memory building never changes a Context user
  note on its own. When a chat newer than a note changes or removes it,
  `GET /v1/projects/{id}/context/user-notes` lists the change under
  `proposals`: the `change` (`replace` or `remove`), the proposed `markdown`,
  the note's `current_markdown` and the `message_ids` behind it.
  `POST .../context/note-proposals/{review_id}/accept` applies it as your own
  edit; `.../decline` keeps the note. A note edited since returns
  `note_changed` (409), and a proposal already resolved `proposal_closed`
  (409). A newer proposal for the same note replaces an open one, and
  forgetting removes any proposal holding the forgotten words. A replace
  backed only by chats older than the note keeps its text as a new block.
  Proposals are also maintenance reviews of kind `context_note_change`.
- **Context history:** `GET /v1/projects/{id}/context/revisions` lists
  Context's revisions, newest first (`limit` up to 200; pass `next_before` as
  `before` for the next page). Each says what made it in `change`:
  `conversation`, `user_note`, `forget`, `file_edit` or `restore`.
  `GET .../context/revisions/{revision_id}` shows one revision's blocks. A
  block a forget covers has `markdown` null and `hidden` set to `forgotten`
  or `erased`, also before erasure replaces its words.
- **Restoring Context:** `GET .../context/revisions/{revision_id}/restore`
  previews going back to that revision: the blocks that come back
  (`restored`), the current ones that go (`removed`), how many stay (`kept`),
  and the ones left out with a `reason`: `forgotten` or `erased`, or
  `section_removed` when the active domain dropped its section. `POST` the
  same path with the preview's `current_revision_id` as
  `expected_revision_id` to apply it. The restore is a new revision, so
  history stays and the next memory update builds on it. Blocks come back
  unchanged, with their sources. Context changed since the preview returns
  `context_conflict`, and a memory update in progress `memory_update_running`
  (409). Archived projects can read history but not restore.

## Moving a project

`GET /v1/projects/{id}/export` downloads one project as a zip: its open chats
with their times, the project's files (not `CONTEXT.md`), Context user notes,
saved links, the domain, workspaces and project settings. Forgotten messages,
messages an edit replaced and turns still being answered stay out. Archived
projects can be exported too. More than `documents.max_reconciled_files`
files or `documents.max_staged_folder_bytes` bytes of them returns
`export_too_large` (413).

`POST /v1/projects/import` with the zip as the request body creates a new
project from it and returns `{"project", "imported"}` with what it added
(201). The export is checked before anything is made; a file that is not an
export, or one with unsafe paths or sizes that do not match, returns
`invalid_export` (422). The chats go through chat import, so the new project
builds its memory again: Episodes, Context and the graph, at about what
building them cost the first time. Hand edits to Episodes, merges and
conflict resolutions are not carried over. A chat's model or tools this
install does not accept fall back to the defaults. If the import fails
partway, the new project is removed.

For a copy of a whole install, use backup and restore below.

## Database upgrades

The API brings the database up to date when it starts: it runs each file in
`server/src/infrastructure/migrations/` that the `schema_migrations` table has
not recorded, in order, each in its own transaction. A schema change goes in
the next numbered file; never edit one that has shipped. The API refuses a
database that has tables but no `schema_migrations` table.

## Backup and restore

Stop the API, then run `./backup.sh` from the repository root. It saves a
PostgreSQL dump, `knoggin.yml`, and the project files under `~/knoggin-backups`,
and `./backup.sh verify <dir>` checks one. When the `knoggin-postgres`
container is running it uses that container's `pg_dump` and `pg_restore`, so
no local tools are needed; otherwise they must match your Postgres version
(set `KNOGGIN_PG_CONTAINER` to use another container). The backup can contain API keys stored in
`knoggin.yml`, so keep it private.

Restore only into a new, empty database and empty folders:

```bash
uv run --package server python server/scripts/instance_backup.py restore <backup-dir> \
  --settings-dir ~/.config/knoggin-restored
```

Then point `DATABASE_URL` and `SETTINGS_DIR` at the new targets.

## Tests

`api/tests` covers the routes. Postgres-backed behavior is tested in
`server/tests/contract/storage`. Passing route tests do not prove a full
journey works; for that, run a real chat against a throwaway database.
