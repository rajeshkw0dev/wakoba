"""Check proposed contracts too, without pretending every operation is available."""

import json

from jsonschema import Draft202012Validator
from openapi_spec_validator import validate as validate_openapi

from wakoba.common import BASE, CONTRACTS, SPEC, validate
from wakoba.mcp import READ_TOOLS, WRITE_TOOLS


def test_wire_contracts():
    validate_openapi(SPEC, base_uri=BASE)
    for schema in (CONTRACTS / "schemas").glob("*.json"):
        Draft202012Validator.check_schema(json.loads(schema.read_text()))
    tools = json.loads((CONTRACTS / "mcp/tools.json").read_text())["tools"]
    assert set(READ_TOOLS + WRITE_TOOLS) <= {t["name"] for t in tools}
    for tool in tools:
        for key in ("inputSchema", "outputSchema"):
            Draft202012Validator.check_schema(tool[key])
    examples = CONTRACTS.parent / "examples/github-engineering-team"
    for file, model in {
        "agent": "Agent",
        "subscription": "SubscriptionCreate",
        "delivery": "Delivery",
        "simulation": "SimulationInput",
        "decision": "Simulation",
    }.items():
        data = json.loads((examples / f"{file}.json").read_text())
        validate(model, data)
        if file in ("simulation", "decision"):
            tool = next(t for t in tools if t["name"] == "simulate_event")
            Draft202012Validator(
                tool["inputSchema" if file == "simulation" else "outputSchema"]
            ).validate(data)
