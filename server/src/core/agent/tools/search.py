"""The agent's search tools: the project's documents and the web, as one surface."""

from core.agent.tools.document_search import DocumentSearchTools
from core.agent.tools.web import WebTools


class SearchTools(DocumentSearchTools, WebTools):
    """Combined tool surface used by the agent executor."""
