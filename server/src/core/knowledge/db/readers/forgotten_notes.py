"""How readers treat a relationship note whose evidence was partly forgotten."""

# Shown instead of a note written partly from messages the user forgot, until
# the note is written again from the messages that remain.
NOTE_WITHHELD = "[Note withheld: some of its evidence was forgotten at the user’s request.]"


def forgotten_support_sql(alias: str) -> str:
    """SQL true when the observation `alias` cites a forgotten message.

    Its note quotes or paraphrases those messages, so it is not shown.
    """

    return f"""EXISTS (
        SELECT 1
        FROM public.relationship_observation_messages AS forgotten_support
        JOIN public.messages AS forgotten_message
          ON forgotten_message.message_id = forgotten_support.message_id
         AND forgotten_message.project_id = forgotten_support.project_id
        WHERE forgotten_support.observation_id = {alias}.observation_id
          AND forgotten_support.project_id = {alias}.project_id
          AND forgotten_message.lifecycle_state = 'forgotten'
    )"""
