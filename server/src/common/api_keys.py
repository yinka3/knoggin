"""Provider credentials: from the environment first, then saved logins.

Secrets never go in ``knoggin.yml``: saved logins live in their own owner-only
file (see common.credential_store), so the settings API, shared config files
and backups never carry one.
"""

from urllib.parse import urlsplit

from common import credential_store

LLM_API_KEY_ENV = "OPENROUTER_API_KEY"
# For a model server other than OpenRouter (llm.base_url), if it needs a key.
MODEL_SERVER_API_KEY_ENV = "LLM_SERVER_API_KEY"
# For the second model server (llm.second_server_url), if it needs one.
SECOND_SERVER_API_KEY_ENV = "SECOND_SERVER_API_KEY"
JEV_API_KEY_ENV = "JEV_API_KEY"
BRAVE_API_KEY_ENV = "BRAVE_API_KEY"
TAVILY_API_KEY_ENV = "TAVILY_API_KEY"


def _env(name: str) -> str:
    return credential_store.get(name)


def is_openrouter_url(url: str) -> bool:
    """By host name only, so a path or query that mentions openrouter.ai
    can't pull the OpenRouter key toward another server."""

    host = urlsplit(url).hostname or ""
    return host == "openrouter.ai" or host.endswith(".openrouter.ai")


def openrouter_api_key() -> str:
    return _env(LLM_API_KEY_ENV)


def llm_api_key_variable(base_url: str) -> str:
    return LLM_API_KEY_ENV if is_openrouter_url(base_url) else MODEL_SERVER_API_KEY_ENV


def llm_api_key(base_url: str) -> str:
    """The key for this model server. The OpenRouter key goes only to
    OpenRouter; any other server gets LLM_SERVER_API_KEY, often unset."""

    return _env(llm_api_key_variable(base_url))


def second_server_api_key() -> str:
    """The key for second_server_url's server. Only its own variable: falling
    back to LLM_SERVER_API_KEY would send base_url's key to another server."""

    return _env(SECOND_SERVER_API_KEY_ENV)


def jev_api_key(endpoint: str = "") -> str:
    """JEV's own key; OpenRouter's Decisions API can reuse the OpenRouter key."""

    return _env(JEV_API_KEY_ENV) or (
        openrouter_api_key() if is_openrouter_url(endpoint) else ""
    )


def brave_api_key() -> str:
    return _env(BRAVE_API_KEY_ENV)


def tavily_api_key() -> str:
    return _env(TAVILY_API_KEY_ENV)
