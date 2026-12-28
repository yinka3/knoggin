"""Request shapes for project-owned settings operations."""

from typing import Any

from pydantic import BaseModel, ConfigDict, Field, StrictInt

from common.schema.document import FolderScanSettings
from core.project.run_defaults import RunDepth


class DomainActivationRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: StrictInt = Field(ge=0)
    config: dict[str, Any]


class FolderScanSettingsRequest(FolderScanSettings):
    model_config = ConfigDict(extra="forbid", frozen=True)

class RunSettingsRequest(BaseModel):
    """A project's saved run depth; None clears it."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    default_depth: RunDepth | None
