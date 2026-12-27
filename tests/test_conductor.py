"""Exercise the adapter through authenticated REST with disposable runtime state."""

from copy import deepcopy
from uuid import uuid4

import httpx
import pytest
from fastapi.testclient import TestClient

from wakoba import conductor, dispatch, recovery, rerun
from wakoba.app import create_app
from wakoba.common import now

BASE = "/api/v1/workflows/"
START = dict(
    actor_id="requester",
    name="document",
    brief="Create notice",
    acceptance="Copies are filed",
)
HEADERS = {"Authorization": "Bearer bridge", "Idempotency-Key": "once"}


@pytest.fixture
def adapter(tmp_path, monkeypatch):
    database = tmp_path / "adapter.db"
    names = ["requester", "maker", "other"]
    config = dict(
        actors=[dict(id="operator", role="admin", sources=["adapter"], token="admin")],
        destination_id="dst",
        receiver="http://127.0.0.1:8999",
        receiver_token="receiver",
        sources={
            "adapter": dict(
                provider="generic", group="team", origin="urn:adapter", secret="ingress"
            )
        },
        identities={},
        rerun={"slug": "wake", "tokens": {n: "trigger" + n for n in names}},
        conductor=dict(
            url="http://127.0.0.1:9090",
            source_id="adapter",
            name="document",
            task="work_item",
            steps={"draft": "assignee", "check": "requester", "file": "requester"},
            assignee_id="maker",
            requesters=["requester", "other"],
            admins=["observer"],
            token="bridge",
        ),
    )
    app = TestClient(create_app(config, database), headers=HEADERS)

    def admin(path, body):
        return (
            app.post(
                "/api/v1/" + path,
                json=body,
                headers={
                    "Authorization": "Bearer admin",
                    "Idempotency-Key": uuid4().hex,
                    "If-Match": '"1"',
                },
            )
            .raise_for_status()
            .json()
        )

    for name in names:
        aid = admin(
            "agents",
            dict(name=name, external_id=name, groups=["team"], destination_id="dst"),
        )["resource_id"]
        admin(
            "subscriptions",
            dict(
                name=name,
                source_id="adapter",
                enabled=True,
                events=["generic.event"],
                recipient=dict(resolve="agent", agent_id=aid),
                delivery=dict(fallback="none", acknowledgement="execution_started"),
            ),
        )
    monkeypatch.setattr(
        rerun,
        "agents",
        lambda _: {
            n: dict(name=n, availability="available", enabled=True) for n in names
        },
    )
    admin("agents/reconcile", {"destination_id": "dst"})
    sent = []
    flow = {}

    def send(_, body):
        sent.append(body)
        return dict(state="accepted", runtime_run_id="run", receipt_id="run")

    monkeypatch.setattr(rerun, "send", send)
    monkeypatch.setattr(
        rerun,
        "lookup",
        lambda *args: dict(state="started", started_at=now(), runtime_run_id="run"),
    )

    def api(c, method, path, **kwargs):
        if method == "POST" and path == "metadata/workflow":
            config.setdefault("_definitions", []).append(kwargs["json"])
            return ""
        if method == "POST" and path == "workflow":
            assert not flow
            flow.update(
                workflowId="wf1",
                workflowName=kwargs["json"]["name"],
                workflowVersion=kwargs["json"]["version"],
                status="RUNNING",
                correlationId=kwargs["json"]["correlationId"],
                input=kwargs["json"]["input"],
                tasks=[],
            )
            return "wf1"
        if method == "GET" and path.startswith("workflow/document/correlated"):
            return [deepcopy(flow)]
        if method == "GET" and path == "workflow/wf1":
            return deepcopy(flow)
        if method == "GET" and path == "tasks/poll/work_item":
            return dict(workflowInstanceId="wf1") if flow else None
        if method == "POST" and path == "tasks":
            task = flow["tasks"][-1]
            assert kwargs["json"]["taskId"] == task["taskId"]
            assert task["status"] == "IN_PROGRESS"
            task.update(
                status=kwargs["json"]["status"], outputData=kwargs["json"]["outputData"]
            )
            return task["taskId"]
        if method == "DELETE" and path == "workflow/wf1":
            flow.update(status="TERMINATED")
            return ""
        raise AssertionError((method, path))

    monkeypatch.setattr(conductor, "_api", api)
    return app, database, config, flow, sent


def claim(flow, name):
    tid = uuid4().hex
    flow["tasks"].append(
        dict(
            taskId=tid,
            taskType="work_item",
            referenceTaskName=name,
            status="IN_PROGRESS",
            outputData={},
        )
    )
    return tid


def test_adapter(adapter):
    app, db, c, flow, sent = adapter
    assert (
        app.post(BASE + "list", json=START).json()["templates"][0]["name"] == "document"
    )
    original = app.post(BASE + "start", json=START).raise_for_status().json()
    assert app.post(BASE + "start", json=START).json() == original
    assert (
        app.post(BASE + "start", json=dict(START, brief="different")).status_code == 409
    )
    app = TestClient(create_app(c, db), headers=HEADERS)
    for step, owner, outcome in [
        ("draft__1", "maker", "completed"),
        ("check__1", "requester", "failed"),
        ("draft__2", "maker", "completed"),
        ("check__2", "requester", "completed"),
        ("file", "requester", "completed"),
    ]:
        tid = claim(flow, step)
        conductor.tick(db, c, recover=True)
        conductor.tick(db, c, recover=False)
        assert len(sent) == len(flow["tasks"])
        event = sent[-1]["event"]
        assert event["id"] == tid and sent[-1]["external_id"] == owner
        if step == "draft__2":
            assert event["data"]["previous"] == dict(
                outcome="failed", owner_id="requester", evidence="check__1"
            )
        report = dict(
            actor_id=owner,
            workflow_id="wf1",
            task_id=tid,
            evidence=step,
            outcome=outcome,
        )
        assert (
            app.post(
                BASE + "report", json=dict(report, actor_id="observer")
            ).status_code
            == 403
        )
        for pending in ("blocked", "needs_approval"):
            response = app.post(
                BASE + "report", json=dict(report, outcome=pending)
            ).raise_for_status()
            assert response.json()["steps"][-1]["outcome"] == pending
            assert flow["tasks"][-1]["status"] == "IN_PROGRESS"
        done = app.post(BASE + "report", json=report).raise_for_status().json()
        assert done["steps"][-1]["outcome"] == outcome
        assert app.post(BASE + "report", json=report).json() == done
        assert (
            app.post(BASE + "report", json=dict(report, evidence="changed")).status_code
            == 409
        )


def test_isolation_and_cancel(adapter):
    app, db, c, flow, sent = adapter
    assert (
        app.post(
            BASE + "start", json=START, headers={"Authorization": "Bearer admin"}
        ).status_code
        == 401
    )
    assert (
        app.post(BASE + "start", json=dict(START, actor_id="maker")).status_code == 403
    )
    assert (
        app.post(
            "/hooks/generic/adapter",
            headers={"Authorization": "Bearer ingress"},
            json={},
        ).status_code
        == 404
    )
    app.post(BASE + "start", json=START).raise_for_status()
    assert (
        app.post(
            BASE + "status", json=dict(actor_id="other", workflow_id="wf1")
        ).status_code
        == 403
    )
    assert (
        app.post(
            BASE + "cancel", json=dict(actor_id="maker", workflow_id="wf1")
        ).status_code
        == 403
    )
    claim(flow, "draft__1")
    app.post(
        BASE + "cancel", json=dict(actor_id="requester", workflow_id="wf1")
    ).raise_for_status()
    conductor.tick(db, c, recover=True)
    assert not sent


@pytest.mark.parametrize("matches", [0, 1, 2])
def test_start_reconciles_lost_response_once(adapter, monkeypatch, matches):
    app, _, _, flow, _ = adapter
    calls = []
    original = conductor._api

    def lost(c, method, path, **kwargs):
        calls.append((method, path))
        response = original(c, method, path, **kwargs)
        if method == "POST":
            raise httpx.ReadTimeout("lost")
        return response * matches

    monkeypatch.setattr(conductor, "_api", lost)
    result = app.post(BASE + "start", json=START)
    assert calls == [
        ("POST", "workflow"),
        ("GET", f"workflow/document/correlated/{flow['correlationId']}"),
    ]
    if matches == 1:
        assert result.raise_for_status().json()["workflow_id"] == "wf1"
    else:
        assert result.status_code == 409
        assert result.json()["code"] == "start_unconfirmed"
    monkeypatch.setattr(conductor, "_api", original)
    assert app.post(BASE + "start", json=START).json()["workflow_id"] == "wf1"


def test_lost_start_and_unconfirmed_delivery(adapter, monkeypatch):
    app, db, c, flow, sent = adapter
    orig = conductor._api

    def lose(*args, **kwargs):
        orig(*args, **kwargs)
        raise httpx.ReadTimeout("lost")

    monkeypatch.setattr(conductor, "_api", lose)
    assert app.post(BASE + "start", json=START).status_code == 503
    monkeypatch.setattr(conductor, "_api", orig)
    app.post(BASE + "start", json=START).raise_for_status()
    tid = claim(flow, "draft__1")
    monkeypatch.setattr(rerun, "lookup", lambda *args: dict(state="unknown"))
    conductor.tick(db, c, recover=True)
    report = dict(
        actor_id="maker",
        workflow_id="wf1",
        task_id=tid,
        evidence="ok",
        outcome="completed",
    )
    assert app.post(BASE + "report", json=report).status_code == 409
    assert flow["tasks"][-1]["status"] == "IN_PROGRESS"
    assert len(sent) == 1


def test_cancel_before_delivery_retry(adapter, monkeypatch):
    app, db, c, flow, _ = adapter
    app.post(BASE + "start", json=START).raise_for_status()
    claim(flow, "draft__1")
    calls = []

    def reject(_, body):
        calls.append(body)
        return {"state": "rejected"}

    monkeypatch.setattr(rerun, "send", reject)
    conductor.tick(db, c, recover=False)
    assert len(calls) == 1
    app.post(
        BASE + "cancel", json=dict(actor_id="requester", workflow_id="wf1")
    ).raise_for_status()
    later = recovery.clock() + 60
    monkeypatch.setattr(recovery, "clock", lambda: later)
    dispatch.sweep(db, c)
    assert len(calls) == 1


def test_no_template_or_owner_injection(adapter):
    app, db, c, flow, sent = adapter
    assert (
        app.post(BASE + "start", json=dict(START, name="unrelated")).status_code == 403
    )
    assert (
        app.post(BASE + "start", json=dict(START, assignee_id="other")).status_code
        == 403
    )
    app.post(BASE + "start", json=START).raise_for_status()
    assert flow["input"]["assignee_id"] == "maker"
    claim(flow, "draft__1")
    flow["input"]["brief"] = "another request"
    with pytest.raises(conductor.Error, match="workflow_not_found"):
        conductor.tick(db, c, recover=False)
    assert not sent


def test_missing_instance_does_not_stop_recovery(adapter, monkeypatch):
    from wakoba.store import transaction

    app, db, c, flow, sent = adapter
    with transaction(db, True) as conn:
        conn.execute("INSERT INTO workflow_starts VALUES ('old','old','missing',1)")
    app.post(BASE + "start", json=START).raise_for_status()
    claim(flow, "draft")
    original = conductor._api

    def api(c, method, path, **kwargs):
        if path == "workflow/missing":
            request = httpx.Request("GET", "http://127.0.0.1:9090/api/workflow/missing")
            httpx.Response(404, request=request).raise_for_status()
        if path.startswith("tasks/poll/"):
            return None
        return original(c, method, path, **kwargs)

    monkeypatch.setattr(conductor, "_api", api)
    conductor.tick(db, c, recover=True)
    assert len(sent) == 1
    assert sent[0]["external_id"] == "maker"


def save(app, name, steps, **extra):
    data = dict(name=name, description="Example", steps=steps, actor_id="observer")
    data.update(extra)
    return app.post(BASE + "save", json=data, headers={"Idempotency-Key": uuid4().hex})


def test_restricted_template_versions(adapter):
    app, _, config, _, _ = adapter
    step = dict(name="write", role="assignee", instruction="Draft a report")
    child = dict(name="attach", role="subworkflow", workflow="report")
    assert save(app, "report", [step], actor_id="maker").status_code == 403
    assert save(app, "document", [step]).status_code == 403
    for steps in (
        [step, step],
        [dict(step, script="ignored")],
        [dict(step, role="HTTP")],
        [child],
    ):
        assert save(app, "report", steps).status_code == 422
    assert (
        save(app, "report", [step])
        .raise_for_status()
        .json()["templates"][-1]["version"]
        == 1
    )
    assert save(app, "report", [step]).status_code == 409
    assert save(app, "report", [step], version=2).status_code == 409
    save(app, "receipt", [child]).raise_for_status()
    save(app, "report", [dict(step, role="requester")], version=1).raise_for_status()
    assert save(app, "folder", [dict(child, workflow="receipt")]).status_code == 422
    first, parent, update = config["_definitions"]
    assert first["tasks"][0]["type"] == "SIMPLE" and update["version"] == 2
    assert parent["tasks"][0]["subWorkflowParam"] == dict(name="report", version=1)


@pytest.mark.parametrize("approved", [True, False])
def test_approval_uses_trusted_decision(adapter, approved):
    app, db, config, flow, sent = adapter
    config["conductor"]["assignees"] = ["other", "requester"]
    actor = {"actor_id": "requester"}
    assert app.post(BASE + "list", json=actor).json()["participants"] == [
        dict(id="other", name="other")
    ]
    save(
        app, "notice", [dict(name="consent", role="approval", instruction="Ask first")]
    ).raise_for_status()
    request = dict(START, name="notice", assignee_id="other")
    for owner in ("maker", "requester"):
        assert (
            app.post(BASE + "start", json=dict(request, assignee_id=owner)).status_code
            == 403
        )
    app.post(BASE + "start", json=request).raise_for_status()
    save(
        app, "notice", [dict(name="some_change", role="assignee")], version=1
    ).raise_for_status()
    assert app.post(BASE + "start", json=request).json()["version"] == 1
    tid = claim(flow, "consent")
    conductor.tick(db, config, recover=True)
    assert sent[0]["external_id"] == "requester"
    assert sent[0]["event"]["data"]["instruction"] == "Ask first"
    assert sent[0]["event"]["data"]["role"] == "approval"
    report = dict(
        **actor,
        workflow_id="wf1",
        task_id=tid,
        evidence="decision",
        outcome="completed" if approved else "failed",
    )
    for value in (None, "true", 1, not approved):
        assert (
            app.post(
                BASE + "report", json=dict(report, human_approved=value)
            ).status_code
            == 403
        )
    app.post(
        BASE + "report", json=dict(report, outcome="needs_approval")
    ).raise_for_status()
    assert flow["tasks"][0]["status"] == "IN_PROGRESS"
    result = (
        app.post(BASE + "report", json=dict(report, human_approved=approved))
        .raise_for_status()
        .json()
    )
    step = result["steps"][0]
    assert step["outcome"] == ("approved" if approved else "declined")
    assert step["status"] == ("COMPLETED" if approved else "FAILED_WITH_TERMINAL_ERROR")


def test_only_bound_child_can_dispatch(adapter, monkeypatch):
    app, db, config, flow, sent = adapter
    save(app, "drafting", [dict(name="write", role="assignee")]).raise_for_status()
    save(
        app, "notice", [dict(name="prepare", role="subworkflow", workflow="drafting")]
    ).raise_for_status()
    app.post(BASE + "start", json=dict(START, name="notice")).raise_for_status()
    child = dict(
        flow,
        workflowId="kid",
        workflowName="drafting",
        parentWorkflowId="wf1",
        parentWorkflowTaskId="nested",
        tasks=[],
    )
    claim(child, "write")
    flow["tasks"] = [
        dict(
            taskType="SUB_WORKFLOW",
            taskId="nested",
            referenceTaskName="prepare",
            status="IN_PROGRESS",
            subWorkflowId="kid",
        )
    ]
    original = conductor._api

    def get(c, method, path, **kwargs):
        if path == "workflow/kid":
            return deepcopy(child)
        if path == "tasks/poll/work_item":
            return None
        return original(c, method, path, **kwargs)

    monkeypatch.setattr(conductor, "_api", get)
    child["parentWorkflowTaskId"] = "wrong"
    assert (
        app.post(
            BASE + "status", json=dict(actor_id="maker", workflow_id="kid")
        ).status_code
        == 403
    )
    child["parentWorkflowTaskId"] = "nested"
    for _ in range(2):
        conductor.tick(db, config, recover=True)
    assert len(sent) == 1 and sent[0]["event"]["data"]["workflow_id"] == "kid"
    assert (
        app.post(
            BASE + "report",
            json=dict(
                actor_id="requester",
                workflow_id="wf1",
                task_id="nested",
                outcome="completed",
                evidence="ok",
            ),
        ).status_code
        == 403
    )


@pytest.mark.parametrize("mismatch", ["none", "role", "extra_task", "changed_target"])
def test_recover_existing_definition_without_overwrite(adapter, monkeypatch, mismatch):
    app, _, _, _, _ = adapter
    saved = {}

    def api(c, method, path, **kwargs):
        if method == "POST":
            if not saved:
                saved.update(deepcopy(kwargs["json"]))
                # Simulate a process crash after the create, before journaling.
                raise RuntimeError("crashed")
            request = httpx.Request(
                "POST", "http://127.0.0.1:9090/api/metadata/workflow"
            )
            httpx.Response(409, request=request).raise_for_status()
        assert path == "metadata/workflow/notice" and kwargs["params"] == {"version": 1}
        return saved

    monkeypatch.setattr(conductor, "_api", api)
    steps = [dict(name="check", role="approval")]
    with pytest.raises(RuntimeError, match="crashed"):
        save(app, "notice", steps)
    saved.update(createTime=123, updateTime=0, restartable=True)
    saved["tasks"][0]["optional"] = False
    if mismatch == "role":
        steps[0]["role"] = "requester"
    elif mismatch == "extra_task":
        saved["tasks"].append(saved["tasks"][0])
    elif mismatch == "changed_target":
        saved["tasks"][0]["name"] = "different"
    result = save(app, "notice", steps)
    if mismatch == "none":
        assert result.raise_for_status().json()["templates"][-1]["name"] == "notice"
    else:
        assert (
            result.status_code == 409 and result.json()["code"] == "definition_conflict"
        )
        assert len(app.post(BASE + "list", json=START).json()["templates"]) == 1
