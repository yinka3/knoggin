"""Semantic Episode search finds a project's match past other projects' rows.

With this few rows the planner may not use the HNSW index at all; the test
pins the result and that the iterative-scan setting is accepted.
"""

import json

import pytest

from core.knowledge.db.readers.episode_reader import EpisodeReader


def _vector(head: float) -> str:
    values = [head, 1.0] + [0.0] * 766
    return json.dumps(values)


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_a_project_match_is_found_behind_many_closer_rows_elsewhere(real_postgres_client):
    client = real_postgres_client
    await client.execute(
        "INSERT INTO public.projects (project_id, user_name, name, domain_config) "
        "VALUES ('recall-other', 'ada', 'Other', '{}'::jsonb)"
    )
    # 80 Episodes in another project sit closer to the query than the one
    # match in project-1, more than the 40 an HNSW scan returns by default.
    for index in range(80):
        await client.execute(
            """INSERT INTO public.episodes (episode_id, project_id, summary, embedding)
               VALUES (%s, 'recall-other', 'Elsewhere.', %s::vector)""",
            (f"other-{index}", _vector(0.0)),
        )
    await client.execute(
        """INSERT INTO public.episodes (episode_id, project_id, summary, embedding)
           VALUES ('mine', 'project-1', 'Here.', %s::vector)""",
        (_vector(0.3),),
    )
    matches = await EpisodeReader(client).search_project_episodes_by_embedding(
        json.loads(_vector(0.0)),
        user_name="ada",
        project_id="project-1",
        visible_project_ids=["project-1"],
        limit=5,
        score_threshold=0.5,
    )

    assert [card.episode_id for card, _score in matches] == ["mine"]
