# Knoggin

Knoggin gives an AI assistant a long-term memory for your projects.

As you chat and add files, Knoggin keeps a short, readable summary of where each project stands: the current state, decisions, preferences, and open questions. It also writes up what happened in each conversation and remembers the people, tools, and other things you mention and how they connect. When you come back days later, the assistant starts from that summary and can look up the details, and every remembered fact links back to the message or file it came from so you can check it.

Your memory is stored on your machine. See [Where your data goes](#where-your-data-goes) for what is sent to the language model.

The project is under active development and is not yet released.

## How it works, in short

1. **You work in a project.** You chat with the assistant and add files such as notes, PDFs, and code.
2. **Knoggin builds memory in the background.** When a conversation pauses, Knoggin reads it and updates the project's memory: a write-up of what happened, the project summary, and the things you mentioned and how they relate.
3. **The assistant starts from memory.** On your next question it gets the project summary up front, and it can search past conversations, project files, and (if enabled) the web for details.
4. **Everything is traceable.** Each piece of memory points to its source, and notes the assistant inferred on its own are kept apart from what you actually said.

### Key terms

- **Project brief (`PROJECT.md`):** what you write about the project: goals, background, and preferences.
- **Context (`CONTEXT.md`):** Knoggin's running summary of the project. You can read and edit it like any Markdown file.
- **Episode:** a short write-up of one stretch of conversation: what happened, what changed, and what is still open.
- **Entity and relationship:** a person, tool, organization, or other thing you mention, and how two of them are connected.
- **Run notebook:** the assistant's scratch pad while it answers one question; it is not kept afterwards.

For how the engine stores, builds, and retrieves memory, see [How the engine works](server/README.md#how-the-engine-works).

## Repository layout

- `server/` contains the Python engine, runtime, storage, and tests. See [server/README.md](server/README.md).
- `api/` contains the local HTTP service. See [api/README.md](api/README.md).
- `app/` contains the Next.js configuration; its frontend source and API integration are in progress.
- `Dockerfile` builds the API image; `docker-compose.yml` runs it with Postgres.

The engine runs inside an application and does not start an HTTP service on its own. The `api/` package hosts the HTTP service.

## Local setup

You need Python 3.12+, [uv](https://docs.astral.sh/uv/), and [rootless Docker](https://docs.docker.com/engine/security/rootless/) with the Compose plugin. Knoggin refuses to run project commands on Docker that runs as root.

Knoggin is built and tested on Linux and on WSL 2 under Windows. macOS is untested and unsupported: Docker there runs inside a virtual machine as root, so the sandbox refuses it, and Intel Macs can't install the PyTorch version Knoggin uses.

From the repository root:

```powershell
Copy-Item .env.example .env
docker compose up -d
uv sync --package server
```

The copied `.env` works with the local Docker defaults. For a different database password, set both `POSTGRES_PASSWORD` and the password in `DATABASE_URL` to the same value before starting Postgres.

Model files download when first needed. After that, Knoggin loads them from the local cache without contacting Hugging Face, so it starts offline. To download them ahead of time, run:

```powershell
uv run --package server python server/scripts/prefetch_models.py
```

Each default model is pinned to the exact version Knoggin was tested with (`PINNED_REVISIONS` in `server/src/common/model_cache.py`), so a download never picks up an unreviewed change. To use a different version, set `EMBEDDING_MODEL_REVISION` or `RERANKER_MODEL_REVISION` in `.env`; a version that is not cached downloads on first use. Models never run code from their repositories. Docling's PDF models are checked file by file against `server/src/common/docling_models.json`.

Stop Postgres with `docker compose down`. This keeps the database volume; `docker compose down -v` deletes it.

### Running everything in Docker

`docker compose up -d` also builds and starts the API on `http://127.0.0.1:8000`, after Postgres is healthy. The image is a CPU build: it installs PyTorch without the CUDA libraries (`uv sync --extra cpu`), and the default embedding, reranker, and Docling models are already inside, so the first start downloads nothing. On a Linux machine without an NVIDIA GPU, `uv sync --extra cpu` saves the same few gigabytes outside Docker.

- The API reads `.env` for `RUNTIME_USER_NAME` and provider keys. Compose points it at the `postgres` service and mounts the host folder named by `SETTINGS_DIR` (default `./config`), so `knoggin.yml` and project files are shared with a local run.
- The API runs as root inside its container. Rootless Docker maps that to your own user, so files it writes to the settings folder stay yours.
- For a local model server, run Ollama in Compose too (see [Using a local model](#using-a-local-model)). Rootless Docker keeps containers off your machine's `127.0.0.1`, so the API container can't reach a model server installed directly on the host.
- Start only the database with `docker compose up -d postgres`.

#### Workspace commands in Compose

For a single-host Linux Compose setup, the API needs your rootless Docker socket before it can run agent commands in project workspaces. Opt in with `docker-compose.sandbox.yml`; the regular Compose setup does not mount the socket. Other deployment layouts need their own runtime and project-storage wiring.

The override mounts `$XDG_RUNTIME_DIR/docker.sock`, so start it from your login shell. Set one value in `.env` first:

```dotenv
KNOGGIN_HOST_LIBRARY_ROOT=/absolute/path/to/config/data/projects
```

Set `KNOGGIN_HOST_LIBRARY_ROOT` to the **host** path of `developer_settings.documents.project_library_root` under your `SETTINGS_DIR`; the default project library is `data/projects`. The path must be absolute and must point to the same files the API sees through its settings mount. If `container_runtime.socket` is explicitly set in `knoggin.yml`, use `/var/run/docker.sock`, the socket's path inside the API container.

```sh
docker compose -f docker-compose.yml -f docker-compose.sandbox.yml up -d
```

The socket gives the API process control over your rootless Docker, which has your user's rights on the machine and no more. Project command containers still start with networking disabled. The override supports Linux Unix sockets; other host runtimes need a different connection setup.

The agent can ask to install an exact-version Python package such as `duckdb==2.0.0`. Approval creates a temporary networked container that reaches PyPI and mounts only the project's sandbox home and temporary folders; it cannot read project workspaces. The package is saved under `/home/sandbox/python` in the project directory and stays available to later offline project commands after a container rebuild. Only prebuilt wheels install, so no package's setup code runs with network access; a package published only as source cannot be installed this way. Denying or ignoring the question leaves networking off. This first install tool does not install operating-system packages or arbitrary CLI programs.

Each workspace command stops its project container when it finishes, so background work cannot survive a call. The next command restarts it with the same workspace and project home; `/tmp` is cleared after each command. The container filesystem is read-only, with writable workspace, home, and temporary folders under the project directory. Agents can read but never change what runs later on your machine: `.git`, `.hg`, `.svn`, `.jj`, `.vscode`, `.idea`, `.devcontainer`, `.husky` and `.envrc`. The file tools refuse these paths, and command containers mount the ones at a workspace's top level read-only. If a command creates one there, it is moved to the project's `.sandbox/blocked` folder when the command ends. Ones deeper in a workspace are covered by the file tools but not inside commands. Commands also refuse to start, or stop while running, when the filesystem holding the project library has less than 2 GiB free. Set `developer_settings.workspace_commands.min_free_disk_mb` and `disk_check_interval_seconds` in `knoggin.yml` to tune that guard; the defaults are 2048 MiB and 1 second. This is a safety threshold, not a disk quota: a fast write can cross it between checks.

## Where your data goes

Knoggin stores your memory locally: the database, your project files, search indexes, embeddings, reranking, and document parsing all run on your machine.

Web pages the assistant reads are kept in the database for 7 days, per project, so it can re-read them without fetching them again. Only the page text is kept. Set `developer_settings.web_cache.ttl_days` to change how long (`0` turns this off), and `DELETE /v1/projects/{project_id}/web-cache` clears a project's copies.

Each agent also keeps a Brain: what it has learned about working with you across projects, such as how you like answers, words you use for things, which tools tend to help, and its past questions. You don't edit it directly; correcting or forgetting your messages, Context, or graph reaches it, and items fade unless they keep being confirmed. `DELETE /v1/agents/{agent_id}/brain` wipes an agent's Brain permanently: there is no undo, because its snapshots are deleted too. The agent keeps its identity and persona, and the follow-ups it owes in each project stay with those projects.

Each project also tracks what it has been about lately, so the assistant searches those people and things first and is told about them at the start of a run. This comes from the entities your messages mention, what its answers cite, and the project's Context, and fades by half every two weeks. Nothing new is written apart from a list of what each answer cited. Forgetting a message takes back what it added, and deleting the project deletes it all. `GET /v1/projects/{project_id}/focus` shows it.

The follow-ups an agent owes in a project are listed at `GET /v1/projects/{project_id}/open-loops` (`?status=open|closed|all`). You can close one with `POST .../open-loops/{loop_id}/close` (`{"outcome": "done" | "dropped", "note": "..."}`) or remove it with `DELETE .../open-loops/{loop_id}`.

The language model is the exception. By default Knoggin uses OpenRouter, so this text is sent to the model provider you configure:

- each agent step: the system prompt, Project Context, retrieved results, and recent conversation;
- memory building: each conversation window, for Episodes, Context updates, and entity and relationship extraction;
- web search queries, when web tools are enabled;
- JEV requests, when JEV is enabled (it is off by default).

To keep everything on your machine, point Knoggin at a local model server (see below). A model server you run yourself on another machine works the same way; see [Using a remote model server](#using-a-remote-model-server).

## Using a local model

Knoggin works with any OpenAI-compatible server, such as Ollama, LM Studio, or vLLM. With Ollama:

1. Start Ollama with a context window large enough for Knoggin's prompts. Ollama's default is about 2K tokens and it silently drops anything longer, so set it explicitly. Either run it in Compose, which sets `OLLAMA_CONTEXT_LENGTH` (default 65536) for you:

   ```bash
   docker compose --profile ollama up -d
   docker compose exec ollama ollama pull qwen3:8b
   ```

   or install Ollama directly, if Knoggin also runs outside Docker:

   ```bash
   OLLAMA_CONTEXT_LENGTH=65536 ollama serve
   ```

   A larger context uses more GPU memory; choose the largest your hardware handles. If a model processes far fewer tokens than Knoggin sent, Knoggin stops with an error that names this setting instead of continuing with a cut prompt.

   Knoggin sizes its prompts to the model. Once a model is loaded, Ollama reports the context it serves, and Knoggin gives the agent 60% of it for input and shrinks memory-building windows to fit the extraction model. OpenRouter and vLLM report sizes for every model, so this works from the first request. With large models, agent input stops growing at about 157K tokens, so 1M-token models stay fast.

2. Choose models in the `llm` settings, either through `PATCH /v1/settings/llm` or in `knoggin.yml`. Knoggin uses a separate model for each kind of work, so you can match each one to the job:

   - `agent_model` answers your questions and calls tools. It needs tool-calling support (for example Qwen 2.5/3 or Llama 3.1 and later), and a stronger model gives better answers.
   - `extraction_model` builds memory in the background: Episodes, Context updates, and relationships. It runs often, so a smaller, faster model is usually a good trade. After each Context update it also checks every new block against the blocks already in its section. When the new block is a newer state of one ("Moved to Denver" beside "Lives in Boston"), the old block is replaced instead of kept beside it. That costs one small call for each update that adds such a block; set `developer_settings.ingestion.context.check_additions: false` to turn it off, or `check_model` to use another model.
   - `merge_model` gives advice when you review possible duplicate entities. It runs rarely, so a stronger model costs little.
   - `utility_model` does short jobs that happen while you wait, so a fast, cheap model fits. Today that's one job: when the agent answers in plain text instead of through its answer tool, it names the sources the answer used. Its calls never think, whatever `thinking` is set to. Leave it empty to use `extraction_model`.

   ```yaml
   llm:
     base_url: http://localhost:11434/v1
     agent_model: qwen3:14b
     extraction_model: qwen3:8b
     merge_model: qwen3:14b
     request_timeout_seconds: 900
   ```

   When the API itself runs in Compose, `localhost` inside its container is the container itself, so it needs the Ollama service's name instead. Set this in `.env` rather than changing `base_url`:

   ```dotenv
   COMPOSE_PROFILES=ollama
   KNOGGIN_DOCKER_LLM_BASE_URL=http://ollama:11434/v1
   ```

   Compose passes it to the API container as `KNOGGIN_LLM_BASE_URL`, which overrides `base_url` without saving to `knoggin.yml`. A Knoggin run outside Docker shares the same settings and keeps using `http://localhost:11434/v1`. `COMPOSE_PROFILES=ollama` also starts Ollama with a plain `docker compose up -d`. `GET /v1/settings` shows an active override as `llm.base_url_override`. All the models are served by the same `base_url`, unless you split them across two servers (see [Splitting models across two servers](#splitting-models-across-two-servers)). No API key is needed for a local server; a server that asks for one gets `LLM_SERVER_API_KEY`. To test the settings, `POST /v1/settings/llm/check` reports whether Knoggin can reach the server, whether it accepts the key, whether the chosen models are there, and their context sizes, for each server when there are two, without generating any text. Large models on limited hardware can take minutes per call, so raise `request_timeout_seconds` if requests time out.

3. Thinking is limited by default. Local servers can only turn a model's thinking on or off, so Knoggin uses `thinking: planning_only`: the model thinks on the agent's planning step and final answer, and not on tool steps or memory building. On a 27B Qwen this was several times faster with the same results. On OpenRouter, agent steps think within `planning_thinking_tokens` and `step_thinking_tokens`, and memory building and other background calls are asked not to think; a model whose thinking can't be turned off runs at its lowest effort. Set `thinking: off` to disable it everywhere, or `thinking: provider_default` to let the model think on every step; Knoggin then warns that responses will be several times slower.

Repeated agent steps reuse the model's work on the unchanged start of the prompt, so steps after the first in a run are much faster.

### NVIDIA GPU for the Compose Ollama

Without a GPU, the Compose Ollama runs models on the CPU. To give it an NVIDIA GPU under rootless Docker:

1. Install the GPU driver on the host. On WSL, that is the Windows NVIDIA driver; don't install a Linux driver inside WSL.
2. Install the [NVIDIA Container Toolkit](https://docs.nvidia.com/datacenter/cloud-native/container-toolkit/latest/install-guide.html), then set it up for rootless Docker. Rootless Docker can't manage device access the way root can, so `no-cgroups` is required:

   ```bash
   nvidia-ctk runtime configure --runtime=docker --config=$HOME/.config/docker/daemon.json
   sudo nvidia-ctk config --set nvidia-container-cli.no-cgroups --in-place
   systemctl --user restart docker
   docker run --rm --gpus all ubuntu nvidia-smi   # should list your GPU
   ```

3. Start Ollama with the GPU override:

   ```bash
   docker compose --profile ollama -f docker-compose.yml -f docker-compose.gpu.yml up -d
   ```

## Using a remote model server

The model server can run on another machine, such as a GPU server or cloud VM, while Knoggin and your memory stay on yours. Set `base_url` to the server's address, and if it asks for a key, put that in `LLM_SERVER_API_KEY`. Your `OPENROUTER_API_KEY` is never sent to it. To put only some models on that machine, see [Splitting models across two servers](#splitting-models-across-two-servers).

How to reach the server depends on how you run Knoggin:

| Connection | Knoggin run directly | Knoggin's API in Compose |
|---|---|---|
| HTTPS address, e.g. `https://models.example.com/v1` | Works | Works |
| VPN such as WireGuard or Tailscale, e.g. `http://10.0.0.5:11434/v1` | Works | Works |
| SSH tunnel to `localhost`, e.g. `ssh -N -L 11434:localhost:11434 you@server` | Works | Doesn't work: rootless Docker keeps containers off your machine's `127.0.0.1` |

For the API in Compose, set the address with `KNOGGIN_DOCKER_LLM_BASE_URL` in `.env` (see [Using a local model](#using-a-local-model)).

Don't expose an unprotected model server to the internet. Ollama has no logins, so reach it over a VPN or SSH, or put it behind HTTPS with a key. A key sent to a plain `http://` address outside your network can be read on the way, so `POST /v1/settings/llm/check` warns about it under `warnings`; addresses on your own network, such as `192.168.x.x`, `10.x.x.x`, Tailscale's, or a name like `ollama` or `gpu-box.local`, don't warn.

An SSH tunnel stops when your machine sleeps or changes networks. `autossh` restarts it:

```bash
autossh -M 0 -N -o ServerAliveInterval=30 -o ServerAliveCountMax=3 -L 11434:localhost:11434 you@server
```

To check the setup, `POST /v1/settings/llm/check` reports whether Knoggin can reach the server, whether it accepts the key, whether your three models are there, and their context sizes.

### Splitting models across two servers

Each model can run on `base_url` or on a second server, so you can keep the agent on OpenRouter and build memory on your own GPU, which runs often and costs nothing there:

```yaml
llm:
  base_url: https://openrouter.ai/api/v1
  second_server_url: http://gpu-box:11434/v1
  agent_model: google/gemini-3-flash-preview
  merge_model: anthropic/claude-haiku-5.5
  extraction_model: qwen3:8b
  extraction_server: second
  utility_model: gemma4:e4b
  utility_server: second
```

- **Which server:** `agent_server`, `extraction_server`, `merge_server` and `utility_server` are each `base` (the default) or `second`. A call goes to the second server when its model is one a role there names, so Context and Brain model overrides follow that role's model.
- **One server per model:** a model name can't be on both servers. An empty `utility_model` is the extraction model, so with `utility_server: second`, either move extraction there too or name a utility model.
- **The second server:** any OpenAI-compatible server except OpenRouter, which goes in `base_url`: Ollama, vLLM, LM Studio, here or on another machine. To use a local model for everything instead, set `base_url` to it.
- **Its key:** `SECOND_SERVER_API_KEY`, if it needs one. It never gets `OPENROUTER_API_KEY` or `LLM_SERVER_API_KEY`, which belong to `base_url`.
- **Compose:** `KNOGGIN_LLM_BASE_URL` doesn't change `second_server_url`, so when the API runs in Compose and the second server is the Ollama service, use `http://ollama:11434/v1`.
- **Spending limit:** with one set, add `model_pricing` for the second server's models, at 0 if they're free.

## Configuration

`.env.example` lists database, model, and credential settings. Provider API keys (`OPENROUTER_API_KEY`, `LLM_SERVER_API_KEY`, `SECOND_SERVER_API_KEY`, `BRAVE_API_KEY`, `TAVILY_API_KEY`, `JEV_API_KEY`) are read from the environment or `.env`, or saved as logins; they are never saved in `knoggin.yml`. `OPENROUTER_API_KEY` is sent only to OpenRouter; a model server at any other `base_url` gets `LLM_SERVER_API_KEY`, if it needs a key at all. The application runtime also takes a configuration directory and manages `knoggin.yml` there.

Set `timezone` at the top of `knoggin.yml` to your IANA zone, such as `timezone: America/New_York`. Memory building reads each message's sent time on that clock, so "I went today" at 9pm is filed under the right day, and the agent tells time in it. Unset, Knoggin uses the machine's zone, which inside Docker is usually UTC. See [server/README.md](server/README.md) for its runtime entry point.

## Development

```powershell
uv run --package server pytest server/tests
uv run ruff check server/src server/tests
```

## License

[AGPL-3.0](LICENSE)

## Contact

Feedback is welcome at adedewe.a@northeastern.edu.
