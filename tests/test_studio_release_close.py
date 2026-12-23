import hmac
import json
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path

from fastapi.testclient import TestClient

from wakoba import store

EXAMPLE = Path(__file__).parents[1] / "examples" / "studio-release-close"
spec = spec_from_file_location("studio_release", EXAMPLE / "serve.py")
service = module_from_spec(spec)
spec.loader.exec_module(service)


def test_studio_routes_one_verified_closure_to_daniel(tmp_path, monkeypatch):
    agent = "fixture-daniel"
    secret = "a" * 64
    closer = 541
    (tmp_path / "issues-secret").write_text(secret)
    settings = dict(daniel_engine_id=agent, closer_ids=[closer], pi_ip="192.0.2.5")
    issue = dict(
        id=870,
        number=12,
        state="closed",
        closed_at="2026-12-23T05:00:00Z",
        title="Release dev-v2026.12.23-1 [Wakoba delivery test]",
    )
    live = dict(issue, state="open", closed_at=None)
    reads, fires = [], []

    def lookup(repo, number):
        reads.append((repo, number))
        return live

    def engine(method, path, **kwargs):
        if method == "POST":
            fire = kwargs["json"]
            fires.append(json.loads(fire["body"]))
            return {
                "runId": "fixture-run",
                "sessionId": "fixture-session",
                "triggerSlug": service.SLUG,
            }
        if path.endswith("/" + service.SLUG):
            return {
                "slug": service.SLUG,
                "enabled": True,
                "methods": ["POST"],
                "deliveryHeader": "x-wakoba-delivery-id",
            }
        return {"id": agent, "config": {"enabled": True}}

    monkeypatch.setattr(service, "read_issue", lookup)
    app = service.service(settings, tmp_path, engine)
    path = "/hooks/github/release_issues"

    def post(client, payload_issue, delivery):
        body = json.dumps(
            {
                "repository": {"full_name": service.REPO, "id": 42},
                "sender": {"id": closer},
                "action": "closed",
                "issue": payload_issue,
            }
        ).encode()
        return client.post(
            path,
            content=body,
            headers={
                "X-GitHub-Event": "issues",
                "X-GitHub-Delivery": delivery,
                "X-Hub-Signature-256": "sha256="
                + hmac.digest(secret.encode(), body, "sha256").hex(),
            },
        )

    with TestClient(app, client=("192.0.2.6", 42000)) as stranger:
        assert post(stranger, issue, "wrong-peer").status_code == 404
    with TestClient(app, client=(settings["pi_ip"], 42000)) as client:
        assert post(client, issue, "first-close").status_code == 202
        assert not fires
        later = dict(issue, closed_at="2026-12-23T05:03:00Z")
        live.update(later)
        first = post(client, later, "new-close")
        assert first.status_code == 202
        assert len(fires) == 1
        assert fires[0]["external_id"] == agent
        assert reads and set(reads) == {(service.REPO, 12)}
        again = post(client, later, "new-transport-id")
        assert again.status_code == 200
        assert again.json() == {
            "receipt_id": first.json()["receipt_id"],
            "duplicate": True,
        }
        assert len(fires) == 1

    with store.transaction(tmp_path / "release.sqlite3") as db:
        assert db.execute("SELECT count(*) FROM deliveries").fetchone()[0] == 1
