"""Test the model server settings without generating any text.

Answers, in order: can Knoggin reach the server, does the server accept the
key, are the chosen models there, and how much context do they serve. Only
read-only requests are made, so a check costs nothing on OpenRouter. It also
warns when a key would cross the internet in plain http.
"""

from __future__ import annotations

import ipaddress
from typing import Any
from urllib.parse import urlsplit

import httpx

from common.api_keys import (
    SMALL_MODEL_API_KEY_ENV,
    is_openrouter_url,
    llm_api_key,
    llm_api_key_variable,
    small_model_api_key,
)
from common.schema.settings import LLMSettings
from infrastructure.llm_client import base_url_override, effective_base_url

# small_model is checked only when set (empty, it is the extraction model),
# and on small_model_url's server when that is set.
ROLES = ("agent_model", "extraction_model", "merge_model", "small_model")
# Knoggin's prompts often need more than this; Ollama's default is about 2K.
SMALL_CONTEXT_TOKENS = 16_384
# Names that only resolve on the user's own network: a Compose service name
# ("ollama"), mDNS, home routers, Docker's host name, and Tailscale, whose
# traffic is encrypted anyway.
_OWN_NETWORK_SUFFIXES = (".localhost", ".local", ".lan", ".home.arpa", ".internal", ".ts.net")
# Carrier-grade NAT space, which Tailscale addresses come from.
_SHARED_ADDRESS_SPACE = ipaddress.ip_network("100.64.0.0/10")


def _on_own_network(host: str) -> bool:
    host = host.lower().rstrip(".")
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return host == "localhost" or "." not in host or host.endswith(_OWN_NETWORK_SUFFIXES)
    return (
        address.is_private or address.is_loopback or address.is_link_local
        or address in _SHARED_ADDRESS_SPACE
    )


def _plain_http_warning(base_url: str, key: str, variable: str) -> str | None:
    """A key sent over plain http to a host outside the user's network can be
    read on the way; one inside it is the usual home lab, so only warn."""

    parsed = urlsplit(base_url)
    if not key or parsed.scheme != "http" or _on_own_network(parsed.hostname or ""):
        return None
    return (
        f"{variable} would be sent unencrypted to {parsed.hostname}; "
        "use an https:// address for a server outside your network"
    )


def _listed_window(row: dict) -> int | None:
    # OpenRouter says context_length; vLLM says max_model_len.
    for key in ("context_length", "max_model_len", "context_window"):
        value = row.get(key)
        if isinstance(value, int) and value > 0:
            return value
    return None


def _find(name: str, listed: dict[str, Any]) -> str | None:
    """The listed id for a model name; Ollama adds ':latest' to bare names."""

    for candidate in (name, f"{name}:latest", name.removesuffix(":latest")):
        if candidate in listed:
            return candidate
    return None


async def _ollama_contexts(http: httpx.AsyncClient, root: str) -> dict[str, int] | None:
    """Context sizes of the models Ollama has loaded, or None if not Ollama."""

    try:
        response = await http.get(f"{root.removesuffix('/v1')}/api/ps")
        response.raise_for_status()
        rows = response.json()["models"]
    except (httpx.HTTPError, ValueError, KeyError, TypeError):
        return None
    contexts = {}
    for row in rows if isinstance(rows, list) else []:
        value = row.get("context_length") if isinstance(row, dict) else None
        if isinstance(value, int) and value > 0:
            for key in ("name", "model"):
                if isinstance(row.get(key), str):
                    contexts[row[key]] = value
    return contexts


async def check_model_server(
    settings: LLMSettings,
    *,
    timeout: float = 10.0,
    transport: httpx.AsyncBaseTransport | None = None,
) -> dict:
    """Check base_url's server for its models, and small_model_url's, when set,
    for the small model. That server is reported under small_model_server,
    None when the small model shares base_url; warnings collects both."""

    base_url = effective_base_url(settings.base_url)
    roles = [
        (role, getattr(settings, role)) for role in ROLES
        if getattr(settings, role) and not (role == "small_model" and settings.small_model_url)
    ]
    result = await _check_server(
        base_url, roles,
        variable=llm_api_key_variable(base_url), key=llm_api_key(base_url),
        from_environment=base_url_override() is not None,
        timeout=timeout, transport=transport,
    )
    result["small_model_server"] = None
    if settings.small_model_url and settings.small_model:
        small = await _check_server(
            settings.small_model_url, [("small_model", settings.small_model)],
            variable=SMALL_MODEL_API_KEY_ENV, key=small_model_api_key(),
            from_environment=False, timeout=timeout, transport=transport,
        )
        result["small_model_server"] = small
        result["warnings"] += small["warnings"]
        if not small["ok"]:
            problem = f"Small model server ({settings.small_model_url}): {small['message']}"
            result["message"] = (
                f"{result['message']}; {problem}" if not result["ok"] else problem
            )
            result["ok"] = False
    return result


async def _check_server(
    base_url: str,
    roles: list[tuple[str, str]],
    *,
    variable: str,
    key: str,
    from_environment: bool,
    timeout: float,
    transport: httpx.AsyncBaseTransport | None,
) -> dict:
    openrouter = is_openrouter_url(base_url)
    result: dict[str, Any] = {
        "ok": False,
        "message": "",
        "base_url": base_url,
        "base_url_from_environment": from_environment,
        "server": "openrouter" if openrouter else "openai_compatible",
        "reachable": False,
        "key": {"variable": variable, "configured": bool(key), "refused": None},
        "models": [],
        # Problems that don't stop the server from working.
        "warnings": [],
    }
    parsed = urlsplit(base_url)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        result["message"] = "The model server address must be an http:// or https:// URL"
        return result
    if warning := _plain_http_warning(base_url, key, variable):
        result["warnings"].append(warning)

    root = base_url.rstrip("/")
    headers = {"Authorization": f"Bearer {key}"} if key else {}
    problems: list[str] = []
    async with httpx.AsyncClient(timeout=timeout, transport=transport) as http:
        try:
            response = await http.get(f"{root}/models", headers=headers)
        except httpx.TimeoutException:
            result["message"] = f"No answer from {base_url} within {timeout:g} seconds"
            return result
        except httpx.HTTPError:
            result["message"] = (
                f"Could not connect to {base_url}. Check the address and that the server is running."
            )
            return result
        result["reachable"] = True
        if response.status_code in (401, 403):
            result["key"]["refused"] = True
            result["message"] = (
                f"The server refused the key in {variable}" if key
                else f"The server needs a key; set {variable}"
            )
            return result
        if response.is_error:
            result["message"] = f"The server answered HTTP {response.status_code} for {root}/models"
            return result
        try:
            rows = response.json()["data"]
            listed = {str(row["id"]): row for row in rows}
        except (ValueError, KeyError, TypeError):
            result["message"] = f"{root}/models did not return an OpenAI-style model list"
            return result

        if openrouter:
            # OpenRouter's model list is public, so ask about the key itself.
            if not key:
                problems.append(f"OpenRouter needs a key; set {variable}")
            else:
                try:
                    answer = await http.get(f"{root}/key", headers=headers)
                    if answer.status_code in (401, 403):
                        result["key"]["refused"] = True
                        problems.append(f"OpenRouter refused the key in {variable}")
                    elif answer.is_success:
                        result["key"]["refused"] = False
                except httpx.HTTPError:
                    pass  # the list worked; leave the key unconfirmed
        elif key:
            result["key"]["refused"] = False

        ollama = None if openrouter else await _ollama_contexts(http, root)
        if ollama is not None:
            result["server"] = "ollama"

    missing = []
    for role, name in roles:
        found = _find(name, listed)
        entry: dict[str, Any] = {
            "role": role, "name": name, "found": found is not None,
            "context_tokens": None, "note": None,
        }
        if found is None:
            missing.append(name)
        elif ollama is not None:
            entry["context_tokens"] = ollama.get(found) or ollama.get(name)
            if entry["context_tokens"] is None:
                entry["note"] = "Ollama reports the context it serves once the model is loaded"
        else:
            entry["context_tokens"] = _listed_window(listed[found])
        tokens = entry["context_tokens"]
        if tokens is not None and tokens < SMALL_CONTEXT_TOKENS:
            entry["note"] = (
                f"Only {tokens:,} tokens of context; Knoggin's prompts often need more"
                + (" (raise OLLAMA_CONTEXT_LENGTH)" if ollama is not None else "")
            )
        result["models"].append(entry)
    if missing:
        names = ", ".join(dict.fromkeys(missing))
        problems.append(
            f"Not on this server: {names}"
            + (". Pull it with `ollama pull`." if ollama is not None else "")
        )

    result["ok"] = not problems
    result["message"] = (
        "; ".join(problems) if problems
        else f"Connected to {base_url}; all chosen models are available"
    )
    return result
