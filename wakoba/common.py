"""Shared wire validation. Resolve contract references from the checkout only."""

import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import yaml
from jsonschema import Draft202012Validator, FormatChecker
from referencing import Registry
from referencing.jsonschema import DRAFT202012

CONTRACTS = Path(__file__).resolve().parents[1] / "contracts"
SPEC = yaml.safe_load((CONTRACTS / "openapi.yaml").read_text())
BASE = (CONTRACTS / "openapi.yaml").as_uri()
RESOURCES = Registry().with_resource(BASE, DRAFT202012.create_resource(SPEC))
for file in (CONTRACTS / "schemas").glob("*.json"):
    RESOURCES = RESOURCES.with_resource(
        file.as_uri(), DRAFT202012.create_resource(json.loads(file.read_text()))
    )


class Error(Exception):
    def __init__(self, status, code):
        super().__init__(code)
        self.status = status
        self.code = code


def validate(name, value, variant=None):
    if name[0].islower():
        ref = (CONTRACTS / "schemas" / f"{name}.json").as_uri()
        if variant:
            ref += f"#/$defs/{variant}"
    else:
        ref = f"{BASE}#/components/schemas/{name}"
    validator = Draft202012Validator(
        {"$ref": ref}, registry=RESOURCES, format_checker=FormatChecker()
    )
    if not validator.is_valid(value):
        raise Error(422, "invalid_input")


def uid(prefix):
    return f"{prefix}_{uuid4().hex}"


def now():
    return datetime.now(UTC).isoformat()


def page(items, actor, path, query):
    try:
        filters = {k: v for k, v in query.items() if k != "cursor"}
        scope = hashlib.sha256(
            json.dumps([actor, path, filters], sort_keys=True).encode()
        ).hexdigest()[:24]
        tag, value = query.get("cursor", scope + ".0").split(".")
        if tag != scope:
            raise ValueError
        offset = int(value)
        limit = int(query.get("limit", 25))
        if offset < 0 or not 1 <= limit <= 100:
            raise ValueError
    except ValueError:
        raise Error(400, "invalid_page") from None
    end = offset + limit
    return {
        "items": items[offset:end],
        "next_cursor": f"{scope}.{end}" if end < len(items) else None,
    }
