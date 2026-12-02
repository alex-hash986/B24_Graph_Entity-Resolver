"""Load resolver policy YAML without converting decimals through float."""

import re
from decimal import Decimal
from pathlib import Path

import yaml
from yaml.constructor import ConstructorError
from yaml.nodes import MappingNode, ScalarNode
from yaml.resolver import BaseResolver

from .contracts import HygienePolicy, ResolverPolicy, Signal


class PolicyLoader(yaml.SafeLoader):
    """Safe YAML loader with exact decimals and unique mapping keys."""


def _decimal(loader: PolicyLoader, node: ScalarNode) -> Decimal:
    value = loader.construct_scalar(node)
    if not re.fullmatch(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?", value):
        raise ValueError("expected a finite base-10 decimal in YAML")
    return Decimal(value)


def _mapping(loader: PolicyLoader, node: MappingNode) -> dict[object, object]:
    result: dict[object, object] = {}
    for key_node, value_node in node.value:
        key: object = loader.construct_object(key_node)
        if not isinstance(key, str) or key in result:
            raise ConstructorError(None, None, "expected a unique string key", key_node.start_mark)
        result[key] = loader.construct_object(value_node)
    return result


PolicyLoader.add_constructor("tag:yaml.org,2002:float", _decimal)
PolicyLoader.add_constructor(BaseResolver.DEFAULT_MAPPING_TAG, _mapping)


def load_policy(path: Path) -> ResolverPolicy:
    """Read and validate one YAML policy."""
    raw: object = yaml.load(path.read_text(encoding="utf-8"), Loader=PolicyLoader)
    if isinstance(raw, dict):
        for key in ("auto_merge_threshold", "manual_review_threshold"):
            if type(raw.get(key)) is int:
                raw[key] = Decimal(raw[key])
        hygiene = raw.get("hygiene")
        if isinstance(hygiene, dict):
            for key in HygienePolicy.model_fields:
                if type(hygiene.get(key)) is int:
                    hygiene[key] = Decimal(hygiene[key])
        weights = raw.get("weights")
        if isinstance(weights, dict):
            for signal in Signal:
                if type(weights.get(signal.value)) is int:
                    weights[signal.value] = Decimal(weights[signal.value])
    return ResolverPolicy.model_validate(raw)


def validate_policies(directory: Path) -> list[str]:
    """Validate all YAML policies in stable filename order."""
    files = sorted(
        path for path in directory.iterdir()
        if path.is_file() and path.suffix.lower() in {".yaml", ".yml"}
    )
    if not files:
        raise ValueError("policy directory contains no YAML files")
    for path in files:
        load_policy(path)
    return [path.name for path in files]
