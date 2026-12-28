"""Turn MEME scenarios into replayable sessions of timed exchanges."""

import json
import logging
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

from common.schema.primitives import ImportedAssistantTurn, ImportedExchange

logger = logging.getLogger("meme")

# Turns in one session keep their own times and order; sessions never overlap.
TURN_SPACING = timedelta(seconds=2)
REPLY_DELAY = timedelta(seconds=1)
SESSION_GAP = timedelta(seconds=1)


@dataclass(frozen=True)
class ReplaySession:
    session_id: str
    kind: str
    started_at: datetime
    exchanges: list[ImportedExchange | ImportedAssistantTurn]


@dataclass(frozen=True)
class Checkpoint:
    name: str  # "before" or "after"
    asked_at: datetime
    # Sessions [0, sessions_through) must be in memory before asking.
    sessions_through: int
    questions: list[dict]


@dataclass(frozen=True)
class Scenario:
    episode_id: str  # "pl_001"
    domain: str
    root: str
    raw: dict
    sessions: list[ReplaySession]
    checkpoints: list[Checkpoint]


def parse_date(value: str) -> datetime:
    """Read MEME's '2023/03/01 (Wed) 09:00' as UTC."""

    day, _weekday, clock = value.split(" ")
    return datetime.strptime(f"{day} {clock}", "%Y/%m/%d %H:%M").replace(
        tzinfo=timezone.utc
    )


def pair_turns(
    turns: list[dict], started_at: datetime, *, label: str
) -> list[ImportedExchange | ImportedAssistantTurn]:
    """Keep message order, pairing only adjacent user/assistant turns."""

    segments: list[list[str | None]] = []
    for turn in turns:
        role, content = turn["role"], turn["content"]
        if not content or not content.strip():
            logger.warning("%s: dropped a blank %s turn", label, role)
            continue
        if role == "user":
            segments.append(["user", content, None])
        elif role == "assistant":
            if segments and segments[-1][0] == "user" and segments[-1][2] is None:
                segments[-1][2] = content
            else:
                segments.append(["assistant", content, None])
        else:
            logger.warning("%s: dropped a turn with role %r", label, role)

    result: list[ImportedExchange | ImportedAssistantTurn] = []
    for index, (role, content, reply) in enumerate(segments):
        at = started_at + index * TURN_SPACING
        if role == "assistant":
            result.append(ImportedAssistantTurn(assistant_content=content, assistant_timestamp=at))
        else:
            result.append(ImportedExchange(
                user_content=content, user_timestamp=at,
                assistant_content=reply,
                assistant_timestamp=at + REPLY_DELAY if reply else None,
            ))
    return result


def _last_turn_at(turns) -> datetime | None:
    if not turns:
        return None
    last = turns[-1]
    if isinstance(last, ImportedAssistantTurn):
        return last.assistant_timestamp
    return last.assistant_timestamp or last.user_timestamp


def _scenario(raw: dict) -> Scenario:
    episode_id = str(raw["episode_id"])
    sessions: list[ReplaySession] = []
    previous_end: datetime | None = None
    # MEME's list order is the order it feeds sessions in; checkpoints index it.
    for session in raw["sessions"]:
        date = parse_date(session["timestamp"])
        started_at = max(date, previous_end + SESSION_GAP) if previous_end else date
        exchanges = pair_turns(
            session["conversation"], started_at, label=f"{episode_id}/{session['session_id']}"
        )
        sessions.append(ReplaySession(session["session_id"], session["type"], started_at, exchanges))
        previous_end = _last_turn_at(exchanges) or previous_end

    checkpoints = []
    for name in ("before", "after"):
        block = raw[f"{name}_questions"]
        through = block["position_after_session"] + 1
        last_end = _last_turn_at(sessions[through - 1].exchanges) or sessions[through - 1].started_at
        asked_at = max(parse_date(block["timestamp"]), last_end + SESSION_GAP)
        checkpoints.append(Checkpoint(name, asked_at, through, list(block["questions"])))
    return Scenario(episode_id, raw["domain"], raw.get("root", ""), raw, sessions, checkpoints)


def load_scenarios(path: Path, episode_ids: list[str] | None = None) -> list[Scenario]:
    """All scenarios in file order, or the named ones in the order given."""

    raws = {str(raw["episode_id"]): raw for raw in json.loads(path.read_text(encoding="utf-8"))}
    if episode_ids is None:
        return [_scenario(raw) for raw in raws.values()]
    missing = [e for e in episode_ids if e not in raws]
    if missing:
        raise KeyError(f"Unknown scenarios: {missing}")
    return [_scenario(raws[e]) for e in episode_ids]
