"""Requests that change a project's memory: its open loops."""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class CloseLoop(BaseModel):
    model_config = ConfigDict(extra="forbid")
    outcome: Literal["done", "dropped"]
    note: str | None = Field(default=None, max_length=500)
