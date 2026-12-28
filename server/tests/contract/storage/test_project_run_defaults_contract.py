"""A project's saved run depth, on real PostgreSQL."""

import psycopg
import pytest

from core.project.run_defaults import read_default_depth, save_default_depth

pytestmark = [pytest.mark.storage, pytest.mark.requires_postgres, pytest.mark.no_network]


async def _project(pg, project_id, user_name="ada"):
    await pg.execute(
        "INSERT INTO public.projects (project_id, user_name, name, domain_config) "
        "VALUES (%s, %s, 'Project', '{}'::jsonb)",
        (project_id, user_name),
    )


async def test_a_saved_depth_is_read_back_and_can_be_cleared(real_postgres_client):
    pg = real_postgres_client
    await _project(pg, "depth-project-1")
    await _project(pg, "depth-project-2")

    assert await read_default_depth(pg, "ada", "depth-project-1") is None
    assert await save_default_depth(pg, "ada", "depth-project-1", "research")
    assert await read_default_depth(pg, "ada", "depth-project-1") == "research"
    # Each project keeps its own.
    assert await read_default_depth(pg, "ada", "depth-project-2") is None

    assert await save_default_depth(pg, "ada", "depth-project-1", None)
    assert await read_default_depth(pg, "ada", "depth-project-1") is None


async def test_another_users_or_a_missing_project_is_not_changed(real_postgres_client):
    pg = real_postgres_client
    await _project(pg, "depth-project-1", user_name="bea")

    assert not await save_default_depth(pg, "ada", "depth-project-1", "quick")
    assert not await save_default_depth(pg, "ada", "missing", "quick")
    assert await read_default_depth(pg, "bea", "depth-project-1") is None


async def test_only_known_depths_can_be_stored(real_postgres_client):
    pg = real_postgres_client
    await _project(pg, "depth-project-1")

    with pytest.raises(ValueError):
        await save_default_depth(pg, "ada", "depth-project-1", "maximum")
    with pytest.raises(psycopg.errors.CheckViolation):
        await pg.execute(
            "UPDATE public.projects SET default_run_depth = 'maximum' WHERE project_id = 'depth-project-1'"
        )
