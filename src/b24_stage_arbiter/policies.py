"""Load and validate the active YAML policies."""

from collections.abc import Iterable
from pathlib import Path

import yaml

from b24_stage_arbiter.contracts import StagePolicy


def index_policies(
    policies: Iterable[StagePolicy],
) -> dict[tuple[int, str], StagePolicy]:
    """Index gates and reject ambiguous policy configuration."""
    indexed: dict[tuple[int, str], StagePolicy] = {}
    for policy in policies:
        key = (policy.category_id, policy.control_stage_id)
        if key in indexed:
            raise ValueError(f"duplicate gate: {key}")
        indexed[key] = policy
    return indexed


def load_policies(directory: Path) -> list[StagePolicy]:
    """Validate every YAML file in the policy directory."""
    paths = sorted([*directory.glob("*.yaml"), *directory.glob("*.yml")])
    if not paths:
        raise ValueError(f"no YAML policies found in {directory}")
    policies = [load_policy(path) for path in paths]
    index_policies(policies)
    return policies


def load_policy(path: Path) -> StagePolicy:
    """Read and validate a single YAML gate."""
    return StagePolicy.model_validate(yaml.safe_load(path.read_text("utf-8")))
