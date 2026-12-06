"""Shared names for the agent Brain's learned layers."""

from __future__ import annotations

# What a question was mainly about, as the agent labels it when it answers.
# The tool track record is kept per question type, so the agent can learn
# which tools serve which kind of question.
QUESTION_TYPES = (
    "past_conversations",  # what was said, decided, or done before
    "project_files",  # documents, notes, and code in the project
    "people_and_things",  # entities and how they relate
    "web",  # current or outside information
    "advice",  # reasoning, planning, or writing that needs little lookup
    "other",
)
