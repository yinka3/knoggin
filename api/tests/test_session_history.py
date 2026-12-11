import asyncio
import json
from types import SimpleNamespace

from routes.sessions import history


def test_history_exposes_only_public_message_metadata():
    class Sessions:
        async def list_sessions(self):
            return {"session-1": {"session_id": "session-1"}}

        async def get_session_history_readonly(self, session_id, limit):
            assert (session_id, limit) == ("session-1", 100)
            return [{
                "message_id": 4,
                "role": "user",
                "content": "Focus on recovery",
                "timestamp": 1234,
                "user_msg_id": 4,
                "metadata": {
                    "idempotency_key": "private-request-key",
                    "request_fingerprint": "private-fingerprint",
                    "internal_future_field": {"secret": True},
                    "origin": "background_task_report",
                    "response_annotations": [{"message_id": 2, "start": 0, "end": 5,
                                               "quote": "Earlier", "private": "hidden"}],
                    "run_steer": {
                        "steer_id": "steer-1",
                        "instruction": "Check the retry path",
                        "state": "applied",
                        "internal": "hidden",
                    },
                },
            }, {
                "message_id": 5,
                "role": "assistant",
                "content": "The retry path is safe.",
                "timestamp": 1235,
                "user_msg_id": 4,
                "metadata": {
                    "usage": {
                        "prompt_tokens": 10,
                        "completion_tokens": 4,
                        "total_tokens": 14,
                        "approximate": False,
                        "provider_payload": "hidden",
                    },
                    "research_mode": "research",
                    "fallback": True,
                    "origin": "import",
                },
            }]

    request = SimpleNamespace(
        path_params={"session_id": "session-1"},
        query_params={},
        app=SimpleNamespace(state=SimpleNamespace(
            runtime=SimpleNamespace(sessions=Sessions())
        )),
    )
    response = asyncio.run(history(request))
    payload = json.loads(response.body)

    assert payload[0] == {
        "message_id": 4,
        "role": "user",
        "content": "Focus on recovery",
        "timestamp": 1234,
        "user_msg_id": 4,
        "metadata": {
            "response_annotations": [{"message_id": 2, "start": 0, "end": 5,
                                      "quote": "Earlier"}],
            "run_steer": {
                "steer_id": "steer-1",
                "instruction": "Check the retry path",
                "state": "applied",
            },
        },
    }
    assert payload[1]["metadata"] == {
        "usage": {
            "prompt_tokens": 10,
            "completion_tokens": 4,
            "total_tokens": 14,
            "approximate": False,
        },
        "research_mode": "research",
        "fallback": True,
        "origin": "import",
    }
    assert "private-request-key" not in response.body.decode()
    assert "private-fingerprint" not in response.body.decode()


def test_history_shows_an_excerpt_of_a_forgotten_message_as_forgotten():
    class Sessions:
        async def list_sessions(self):
            return {"session-1": {"session_id": "session-1"}}

        async def get_session_history_readonly(self, session_id, limit):
            quote = {"message_id": 2, "start": 0, "end": 5, "quote": "lupus"}
            return [{
                "message_id": 4, "role": "user", "content": "Is this right?",
                "timestamp": 1234, "forgotten_quote_ids": [2],
                "metadata": {
                    "response_annotations": [quote],
                    "run_steer": {"steer_id": "s1", "instruction": "Check it",
                                  "state": "applied", "response_annotations": [quote]},
                },
            }]

    request = SimpleNamespace(
        path_params={"session_id": "session-1"},
        query_params={},
        app=SimpleNamespace(state=SimpleNamespace(
            runtime=SimpleNamespace(sessions=Sessions())
        )),
    )
    [message] = json.loads(asyncio.run(history(request)).body)

    forgotten = {"message_id": 2, "start": 0, "end": 5,
                 "quote": "[Forgotten at the user’s request.]"}
    assert message["content"] == "Is this right?"
    assert "forgotten_quote_ids" not in message
    assert message["metadata"]["response_annotations"] == [forgotten]
    assert message["metadata"]["run_steer"]["response_annotations"] == [forgotten]
