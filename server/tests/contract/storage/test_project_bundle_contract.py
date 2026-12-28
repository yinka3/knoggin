"""An export carries each chat's visible turns, with their answers."""

import pytest

from core.project.project_bundle import read_session_turns

pytestmark = [pytest.mark.storage, pytest.mark.requires_postgres, pytest.mark.no_network]


async def _message(client, message_id, role, content, *, session="chat-1", user_msg_id=None,
                   state="sealed", exchange="closed", project="project-1"):
    await client.execute(
        """INSERT INTO public.messages
           (user_name, session_id, project_id, message_id, role, content,
            user_msg_id, timestamp_ms, lifecycle_state, exchange_state,
            exchange_outcome, exchange_closed_at_ms)
           VALUES ('ada', %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
        (session, project, message_id, role, content, user_msg_id, message_id * 1000, state,
         exchange if role == "user" else "open",
         "assistant_final" if role == "user" and exchange == "closed" else None,
         message_id * 1000 if role == "user" and exchange == "closed" else None),
    )


async def test_export_reads_visible_turns_in_order(real_postgres_client):
    client = real_postgres_client
    await client.execute(
        "INSERT INTO public.sessions (session_id, project_id, user_name, model, enabled_tools, status)"
        " VALUES ('chat-1', 'project-1', 'ada', 'model-a', '[\"web\"]', 'open'),"
        " ('chat-2', 'project-1', 'ada', NULL, NULL, 'deleted'),"
        " ('chat-3', 'project-2', 'ada', NULL, NULL, 'open')"
    )
    await _message(client, 10, "user", "I live in Boston.")
    await _message(client, 12, "assistant", "Noted: Boston.", user_msg_id=10)
    await _message(client, 13, "user", "Forget this.", state="forgotten")
    await _message(client, 14, "assistant", "Forgotten answer.", user_msg_id=13, state="forgotten")
    await _message(client, 15, "assistant", "Weekly report.")
    await _message(client, 16, "user", "Still being answered.", state="editable", exchange="open")
    await _message(client, 17, "user", "No answer kept.")
    await _message(client, 20, "user", "Deleted chat.", session="chat-2")
    await _message(client, 30, "user", "Other project.", session="chat-3", project="project-2")

    sessions = await read_session_turns(client, user_name="ada", project_id="project-1")

    assert len(sessions) == 1
    session = sessions[0]
    assert (session["model"], session["enabled_tools"]) == ("model-a", ["web"])
    assert [
        (turn.get("user_content"), turn.get("assistant_content")) for turn in session["turns"]
    ] == [
        ("I live in Boston.", "Noted: Boston."),
        (None, "Weekly report."),
        ("No answer kept.", None),
    ]
    assert session["turns"][0]["user_timestamp"] == "1970-01-01T00:00:10+00:00"
