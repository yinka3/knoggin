from core.agent.brain_consolidation import _MAX_MESSAGES, AgentWindow, window_parts


def _messages(roles):
    return [
        {"message_id": index, "role": role, "content": f"m{index}"}
        for index, role in enumerate(roles, start=1)
    ]


def _exchanges(count):
    return _messages(["user", "assistant"] * count)


def test_a_window_that_fits_is_one_part():
    messages = _exchanges(40)
    assert window_parts(messages) == [messages]
    assert window_parts([]) == []


def test_a_long_window_is_split_so_every_message_is_in_one_part():
    messages = _exchanges(130)
    parts = window_parts(messages)
    assert [m for part in parts for m in part] == messages
    assert all(len(part) <= _MAX_MESSAGES for part in parts)
    # Each part starts at a user message, so no reply is cut from its question.
    assert all(part[0]["role"] == "user" for part in parts)


def test_a_part_ends_before_a_user_message_rather_than_inside_an_exchange():
    # An exchange with two replies straddles the limit.
    roles = ["user", "assistant"] * 39 + ["user", "assistant", "assistant", "user"]
    parts = window_parts(_messages(roles))
    assert len(parts[0]) == 78
    assert parts[1][0]["role"] == "user"


def test_a_run_with_no_user_message_is_cut_at_the_limit():
    parts = window_parts(_messages(["assistant"] * 170))
    assert [len(part) for part in parts] == [80, 80, 10]


def test_only_the_messages_the_model_is_shown_are_judged():
    window = AgentWindow("agent-1", _exchanges(50))
    assert len(window.handles) == _MAX_MESSAGES
    shown = {m["message_id"] for m in window.handles.values()}
    assert set(window.user_message_ids) <= shown
    assert len(window.user_message_ids) == _MAX_MESSAGES // 2
