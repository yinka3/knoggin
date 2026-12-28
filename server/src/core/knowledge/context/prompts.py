"""Prompts for the project Context reconciliation operation."""

from common.utils.prompt_loader import load_named_prompt


def get_context_update_prompt(user_name: str) -> str:
    """Load the server-owned Context reconciliation instructions."""

    return load_named_prompt("update_context", user_name=user_name)


def get_context_addition_check_prompt(user_name: str) -> str:
    """Load the instructions that check new blocks against the ones they may update."""

    return load_named_prompt("check_context_additions", user_name=user_name)
