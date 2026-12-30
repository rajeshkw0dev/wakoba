"""Exercise the adapter through authenticated REST with disposable runtime state."""

import hashlib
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
        lambda *args, **kwargs: dict(
            state="started", started_at=now(), runtime_run_id="run"
        ),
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


@pytest.mark.parametrize("outcome", ["blocked", "needs_approval"])
def test_handback_is_once_and_does_not_advance(adapter, outcome):
    app, db, config, flow, sent = adapter
    app.post(BASE + "start", json=START).raise_for_status()
    tid = claim(flow, "draft__1")
    conductor.tick(db, config, recover=True)
    report = dict(
        actor_id="maker",
        workflow_id="wf1",
        task_id=tid,
        outcome=outcome,
        evidence="A signature is missing",
    )
    for _ in range(2):
        app.post(BASE + "report", json=report).raise_for_status()
        conductor.tick(db, config, recover=True)
        dispatch.sweep(db, config)
    assert flow["tasks"][0]["status"] == "IN_PROGRESS"
    assert [r["external_id"] for r in sent] == ["maker", "requester"]
    event = sent[-1]["event"]
    assert event["data"]["role"] == "handback"
    assert event["data"]["evidence"] == report["evidence"]
    assert conductor.active(db, config, "adapter", event, "requester")
    assert not conductor.active(db, config, "adapter", event, "maker")
    app.post(BASE + "report", json=dict(report, outcome="completed")).raise_for_status()
    assert not conductor.active(db, config, "adapter", event, "requester")


@pytest.mark.parametrize("status", ["COMPLETED", "FAILED", "TERMINATED"])
def test_recovery_returns_terminal_outcome_once_except_cancel(adapter, status):
    app, db, config, flow, sent = adapter
    app.post(BASE + "start", json=START).raise_for_status()
    claim(flow, "draft__1")
    flow["status"] = status
    flow["tasks"][0].update(status=status, outputData={"evidence": "result"})
    for _ in range(2):
        conductor.tick(db, config, recover=True)
        dispatch.sweep(db, config)
    if status == "TERMINATED":
        assert not sent
        return
    assert len(sent) == 1 and sent[0]["external_id"] == "requester"
    data = sent[0]["event"]["data"]
    assert data["root_workflow_id"] == "wf1"
    assert data["outcome"] == status.lower()
    assert data["evidence"] == "result"


@pytest.mark.parametrize("linked", [True, False])
def test_only_bound_terminal_returns_are_handled_locally(adapter, linked):
    app, db, config, flow, sent = adapter
    calls = []

    def handles_return(conn, run):
        assert conn.in_transaction
        calls.append(run["workflowId"])
        return linked

    config["conductor"]["handles_terminal_return"] = handles_return
    app.post(BASE + "start", json=START).raise_for_status()
    claim(flow, "draft__1")
    flow["status"] = "COMPLETED"
    flow["tasks"][0].update(status="COMPLETED", outputData={"evidence": "result"})
    for _ in range(2):
        conductor.tick(db, config, recover=True)
        dispatch.sweep(db, config)
    assert calls == ["wf1"]
    assert len(sent) == (0 if linked else 1)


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
    monkeypatch.setattr(rerun, "lookup", lambda *args, **kwargs: dict(state="unknown"))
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


@pytest.fixture
def assigned_step(adapter):
    app, db, config, flow, _ = adapter
    save(
        app,
        "notice",
        [dict(name="draft", role="assignee"), dict(name="file", role="requester")],
    ).raise_for_status()
    app.post(BASE + "start", json=dict(START, name="notice")).raise_for_status()
    tid = claim(flow, "draft")
    conductor.tick(db, config, recover=True)
    return dict(
        actor_id="maker", workflow_id="wf1", task_id=tid, evidence="Missing attachment"
    )


@pytest.mark.parametrize("outcome", ["blocked", "failed"])
def test_repair_returns_once_to_owner_and_resumes_same_task(
    adapter, assigned_step, outcome
):
    app, db, config, flow, sent = adapter
    report = dict(assigned_step, outcome=outcome)
    result = app.post(BASE + "report", json=report).raise_for_status().json()
    assert result["status"] == "RUNNING"
    (step,) = result["steps"]
    assert step["status"] == "IN_PROGRESS" and step["outcome"] == "blocked"
    assert step["role"] == "repair"
    assert step["owner_id"] == "maker" and step["task_id"] == report["task_id"]
    assert step["evidence"] == report["evidence"]

    # Restart between reporting and delivery, then replay the original report.
    app = TestClient(create_app(config, db), headers=HEADERS)
    for _ in range(2):
        app.post(BASE + "report", json=report).raise_for_status()
        conductor.tick(db, config, recover=True)
        dispatch.sweep(db, config)
    assert [s["external_id"] for s in sent] == ["maker", "maker"]
    repair = sent[-1]["event"]
    assert repair["id"] != report["task_id"]
    assert repair["data"]["role"] == "repair"
    assert repair["data"]["task_id"] == report["task_id"]
    assert repair["data"]["workflow_id"] == report["workflow_id"]
    assert conductor.active(db, config, "adapter", repair, "maker")
    assert not conductor.active(db, config, "adapter", repair, "requester")

    # A differently worded blocker must not create an endless repair loop.
    app.post(
        BASE + "report", json=dict(report, evidence="Still missing")
    ).raise_for_status()
    dispatch.sweep(db, config)
    assert sum(s["event"]["data"]["role"] == "repair" for s in sent) == 1
    fixed = dict(report, outcome="completed", evidence="Attachment verified")
    assert (
        app.post(BASE + "report", json=dict(fixed, actor_id="requester")).status_code
        == 403
    )
    app.post(BASE + "report", json=fixed).raise_for_status()
    app.post(BASE + "report", json=fixed).raise_for_status()
    assert not conductor.active(db, config, "adapter", repair, "maker")
    assert flow["tasks"][0]["status"] == "COMPLETED"
    before = len(sent)
    next_id = claim(flow, "file")
    for _ in range(2):
        conductor.tick(db, config, recover=True)
        dispatch.sweep(db, config)
    assert len(sent) == before + 1 and sent[-1]["external_id"] == "requester"
    data = sent[-1]["event"]["data"]
    assert (
        data["task_id"] == next_id and data["previous"]["evidence"] == fixed["evidence"]
    )


@pytest.mark.parametrize("rejection", [None, "Still incorrect", "Attachment supplied"])
def test_repair_by_another_owner_requires_original_owner_to_recheck(
    adapter, assigned_step, rejection, monkeypatch
):
    app, db, config, flow, sent = adapter
    config["conductor"]["repair_roles"] = {"notice": {"draft": "requester"}}
    failed = dict(assigned_step, outcome="failed")
    app.post(BASE + "report", json=failed).raise_for_status()
    dispatch.sweep(db, config)
    assert [entry["external_id"] for entry in sent] == ["maker", "requester"]
    repair = sent[-1]["event"]
    assert repair["data"]["role"] == "repair"
    assert repair["data"]["task_id"] == assigned_step["task_id"]
    checked = dict(assigned_step, outcome="completed", evidence="Attachment checked")
    assert app.post(BASE + "report", json=checked).status_code in (403, 409)

    # Fixing the input is not acceptance of the work.
    fixed = dict(checked, actor_id="requester", evidence="Attachment supplied")
    app.post(BASE + "report", json=fixed).raise_for_status()
    assert flow["tasks"][0]["status"] == "IN_PROGRESS"
    assert not conductor.active(db, config, "adapter", repair, "requester")
    assert app.post(BASE + "report", json=checked).status_code in (403, 409)
    for _ in range(2):
        conductor.tick(db, config, recover=True)
        dispatch.sweep(db, config)
    assert [entry["external_id"] for entry in sent] == ["maker", "requester", "maker"]
    recheck = sent[-1]["event"]
    assert recheck["data"]["task_id"] == assigned_step["task_id"]
    assert recheck["data"]["role"] == "recheck"
    assert recheck["id"].startswith("recheck-")
    assert recheck["data"]["evidence"] == fixed["evidence"]
    assert conductor.active(db, config, "adapter", recheck, "maker")
    assert flow["tasks"][0]["status"] == "IN_PROGRESS"
    assert app.post(
        BASE + "report", json=dict(fixed, evidence="Self-approved")
    ).status_code in (403, 409)
    if rejection:
        app.post(
            BASE + "report", json=dict(failed, evidence=rejection)
        ).raise_for_status()
        ended(monkeypatch)
        for _ in range(2):
            conductor.tick(db, config, recover=True)
            dispatch.sweep(db, config)
        assert flow["tasks"][0]["status"] == "IN_PROGRESS"
        assert [item["event"]["data"]["role"] for item in sent[3:]] == ["handback"]
        return
    app.post(BASE + "report", json=checked).raise_for_status()
    assert not conductor.active(db, config, "adapter", recheck, "maker")
    assert flow["tasks"][0]["status"] == "COMPLETED"
    assert flow["tasks"][0]["outputData"]["evidence"] == checked["evidence"]
    dispatch.sweep(db, config)
    assert len(sent) == 3


@pytest.mark.parametrize("delivery", ["accepted", "pending", "rejected"])
def test_approval_does_not_reset_repair_limit(
    adapter, assigned_step, delivery, monkeypatch
):
    app, db, config, flow, sent = adapter
    for outcome, evidence in (
        ("blocked", "Missing attachment"),
        ("needs_approval", "Permission required"),
        ("blocked", "Attachment still missing"),
    ):
        report = dict(assigned_step, outcome=outcome, evidence=evidence)
        result = app.post(BASE + "report", json=report).raise_for_status().json()
        if delivery == "rejected" and outcome == "needs_approval":
            with monkeypatch.context() as patch:
                patch.setattr(rerun, "send", lambda *_: {"state": "rejected"})
                dispatch.sweep(db, config)
        elif delivery == "accepted" or evidence == "Missing attachment":
            dispatch.sweep(db, config)
    dispatch.sweep(db, config)

    assert flow["tasks"][0]["status"] == "IN_PROGRESS"
    assert result["steps"][0]["outcome"] == "blocked"
    assert result["steps"][0]["evidence"] == "Attachment still missing"
    expected = ["assignee", "repair"]
    if delivery == "accepted":
        expected.append("handback")
        assert sent[2]["event"]["data"]["outcome"] == "needs_approval"
    assert [s["event"]["data"]["role"] for s in sent] == expected + ["handback"]
    notice = sent[-1]["event"]["data"]
    assert notice["outcome"] == "blocked"
    assert notice["evidence"] == "Attachment still missing"


def test_changed_blockers_return_once_per_transition(adapter, assigned_step):
    app, db, config, flow, sent = adapter
    for outcome, evidence in [
        ("blocked", "Initial problem"),
        ("blocked", "Missing file"),
        ("blocked", "Missing file"),
        ("blocked", "Access required"),
        ("needs_approval", "Access required"),
        ("needs_approval", "Access required"),
        ("blocked", "Access required"),
        ("blocked", "Missing file"),
    ]:
        report = dict(assigned_step, outcome=outcome, evidence=evidence)
        app.post(BASE + "report", json=report).raise_for_status()
        dispatch.sweep(db, config)
    assert flow["tasks"][0]["status"] == "IN_PROGRESS"
    assert [x["external_id"] for x in sent] == ["maker", "maker"] + ["requester"] * 5
    assert [
        (d["outcome"], d["evidence"]) for d in (x["event"]["data"] for x in sent[2:])
    ] == [
        ("blocked", "Missing file"),
        ("blocked", "Access required"),
        ("needs_approval", "Access required"),
        ("blocked", "Access required"),
        ("blocked", "Missing file"),
    ]
    assert not conductor.active(db, config, "adapter", sent[2]["event"], "requester")
    assert conductor.active(db, config, "adapter", sent[-1]["event"], "requester")


def test_sweep_recovers_latest_suppressed_blocker_once(adapter, assigned_step):
    from wakoba.store import transaction

    app, db, config, flow, sent = adapter
    for evidence in ["Initial problem", "Old blocker"]:
        report = dict(assigned_step, outcome="blocked", evidence=evidence)
        app.post(BASE + "report", json=report).raise_for_status()
        dispatch.sweep(db, config)

    # A previous version updated the note but kept the first accepted notice.
    tid = assigned_step["task_id"]
    with transaction(db, True) as conn:
        note = conductor._note(conn, tid)
        note["evidence"] = "Latest blocker"
        conductor._save_note(conn, tid, note)
    conductor.step_activity(db, config, flow["tasks"][0], {"role": "assignee"}, "maker")
    dispatch.sweep(db, config)
    assert len(sent) == 3
    for _ in range(2):
        conductor.tick(db, config, recover=True)
        dispatch.sweep(db, config)
    assert [x["external_id"] for x in sent] == [
        "maker",
        "maker",
        "requester",
        "requester",
    ]
    assert sent[-1]["event"]["data"]["evidence"] == "Latest blocker"
    assert flow["tasks"][0]["status"] == "IN_PROGRESS"


@pytest.mark.parametrize("change", ["cancel", "completed", "needs_approval"])
def test_queued_repair_is_rechecked_before_dispatch(adapter, assigned_step, change):
    app, db, config, _, sent = adapter
    app.post(
        BASE + "report", json=dict(assigned_step, outcome="blocked")
    ).raise_for_status()
    if change == "cancel":
        app.post(
            BASE + "cancel", json=dict(actor_id="requester", workflow_id="wf1")
        ).raise_for_status()
    else:
        app.post(
            BASE + "report", json=dict(assigned_step, outcome=change)
        ).raise_for_status()
    dispatch.sweep(db, config)
    assert [s["event"]["data"]["role"] for s in sent] == (
        ["assignee", "handback"] if change == "needs_approval" else ["assignee"]
    )
    if change == "needs_approval":
        assert sent[-1]["external_id"] == "requester"
        assert sent[-1]["event"]["data"]["outcome"] == "needs_approval"


def test_restricted_template_versions(adapter):
    app, _, config, _, _ = adapter
    step = dict(name="write", role="assignee", instruction="Draft a report")
    child = dict(name="attach", role="subworkflow", workflow="report")
    assert save(app, "report", [step], actor_id="maker").status_code == 403
    assert save(app, "document", [step]).status_code == 409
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
    save(app, "folder", [dict(child, workflow="receipt")]).raise_for_status()
    first, parent, update, outer = config["_definitions"]
    assert outer["tasks"][0]["subWorkflowParam"] == dict(name="receipt", version=1)
    # A cycle through an older pinned version of the same name is still a cycle.
    assert (
        save(app, "report", [dict(child, workflow="folder")], version=2).status_code
        == 422
    )
    assert first["tasks"][0]["type"] == "SIMPLE" and update["version"] == 2
    assert parent["tasks"][0]["subWorkflowParam"] == dict(name="report", version=1)


def test_wait_requires_a_preceding_report(adapter):
    app, _, config, _, _ = adapter
    send = dict(name="send", role="requester")
    wait = dict(name="receipt", role="wait", event="document_received")
    for steps in (
        [wait],
        [dict(send, role="approval"), wait],
        [send, wait, dict(wait, name="again")],
        [send, dict(wait, event="not valid")],
        [send, dict(wait, workflow="document")],
        [send, dict(wait, instruction="Do something")],
        [dict(send, event="other")],
    ):
        assert save(app, "letters", steps).status_code == 422
    assert "_definitions" not in config


@pytest.mark.parametrize(
    "role,actor", [("assignee", "maker"), ("requester", "requester")]
)
def test_external_wait_survives_restart_without_participant_dispatch(
    adapter, role, actor
):
    app, db, config, flow, sent = adapter
    steps = [
        dict(name="send", role=role),
        dict(name="receipt", role="wait", event="document_received"),
        dict(name="file", role="requester"),
    ]
    save(app, "letters", steps).raise_for_status()
    assert config["_definitions"][0]["tasks"][1] == dict(
        name="wait",
        taskReferenceName="receipt",
        type="WAIT",
        inputParameters=dict(event="document_received", watch="${send.output.watch}"),
    )
    app.post(BASE + "start", json=dict(START, name="letters")).raise_for_status()
    work = claim(flow, "send")
    conductor.tick(db, config, recover=True)
    assert sent[0]["event"]["data"]["wait_event"] == "document_received"
    report = dict(
        actor_id=actor,
        workflow_id="wf1",
        task_id=work,
        evidence="Sent",
        outcome="completed",
    )
    assert app.post(BASE + "report", json=report).status_code == 422
    for bad in (
        {},
        {"id": True},
        {"id": {}},
        {"id": " "},
        {"id": "x" * 257},
        {"id": 2**53},
    ):
        assert (
            app.post(BASE + "report", json=dict(report, watch=bad)).status_code == 422
        )
    watch = {"document": "letter", "revision": 3}
    report["watch"] = watch
    app.post(BASE + "report", json=report).raise_for_status()
    assert flow["tasks"][0]["outputData"]["watch"] == watch
    app.post(BASE + "report", json=report).raise_for_status()
    tid = claim(flow, "receipt")
    flow["tasks"][-1]["taskType"] = "WAIT"
    app = TestClient(create_app(config, db), headers=HEADERS)
    conductor.tick(db, config, recover=True)
    assert len(sent) == 1
    status = dict(actor_id=actor, workflow_id="wf1")
    current = app.post(BASE + "status", json=status).raise_for_status().json()
    assert current["steps"][-1] == dict(
        **steps[1],
        task_id=tid,
        owner_id="conductor",
        owner_name="Conductor",
        status="IN_PROGRESS",
    )
    for who in ("maker", "requester", "observer"):
        assert (
            app.post(
                BASE + "report", json=dict(report, task_id=tid, actor_id=who)
            ).status_code
            == 403
        )
    output = dict(outcome="completed", evidence="Signed receipt")
    flow["tasks"][-1].update(status="COMPLETED", outputData=output)
    final = claim(flow, "file")
    conductor.tick(db, config, recover=True)
    assert len(sent) == 2
    assert sent[-1]["event"]["data"]["previous"] == output
    assert (
        app.post(
            BASE + "report", json=dict(report, actor_id="requester", task_id=final)
        ).status_code
        == 422
    )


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
    dispatch.sweep(db, config)
    assert [item["event"]["data"]["role"] for item in sent] == ["approval"]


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

    # A generated child stays nested while its owner repairs it.
    app.post(
        BASE + "report",
        json=dict(
            actor_id="maker",
            workflow_id="kid",
            task_id=child["tasks"][0]["taskId"],
            outcome="blocked",
            evidence="Missing attachment",
        ),
    ).raise_for_status()
    dispatch.sweep(db, config)
    assert [entry["external_id"] for entry in sent] == ["maker", "maker"]
    repair = sent[-1]["event"]
    assert repair["data"]["role"] == "repair"
    assert repair["data"]["workflow_id"] == "kid"
    assert repair["data"]["root_workflow_id"] == "wf1"
    status = (
        app.post(BASE + "status", json=dict(actor_id="requester", workflow_id="wf1"))
        .raise_for_status()
        .json()
    )
    assert status["steps"][0]["outcome"] == "blocked"
    assert status["steps"][0]["evidence"] == "Missing attachment"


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


def test_configured_version_replays_legacy_start_and_recovers_only_root(
    adapter, monkeypatch
):
    app, db, config, flow, sent = adapter
    original = conductor._api

    def interrupted(c, method, path, **kwargs):
        result = original(c, method, path, **kwargs)
        if method == "POST" and path == "workflow":
            raise httpx.ReadTimeout("lost")
        if "/correlated/" in path:
            raise httpx.ConnectError("unavailable")
        return result

    monkeypatch.setattr(conductor, "_api", interrupted)
    assert app.post(BASE + "start", json=START).status_code == 503

    def recovered(c, method, path, **kwargs):
        if "/correlated/" in path:
            return [
                dict(flow, workflowId="child", parentWorkflowId="wf1"),
                deepcopy(flow),
            ]
        return original(c, method, path, **kwargs)

    monkeypatch.setattr(conductor, "_api", recovered)
    save(
        app, "document", [dict(name="new_step", role="requester")], version=1
    ).raise_for_status()
    assert app.post(BASE + "list", json=START).json()["templates"][0]["version"] == 2
    assert (
        app.post(BASE + "start", json=START).raise_for_status().json()["version"] == 1
    )
    claim(flow, "draft__2")
    conductor.tick(db, config, recover=True)
    assert sent[0]["external_id"] == "maker"
    assert sent[0]["event"]["data"]["step"] == "draft"
    with monkeypatch.context() as patch:
        patch.setitem(flow, "correlationId", "wrong")
        assert app.post(BASE + "start", json=START).status_code == 409
    flow["workflowVersion"] = 2
    assert app.post(BASE + "start", json=START).status_code == 404


def test_configured_name_new_version_uses_generated_step_names(adapter):
    app, db, config, flow, sent = adapter
    save(
        app, "document", [dict(name="draft__2", role="requester")], version=1
    ).raise_for_status()
    assert (
        app.post(BASE + "start", json=START).raise_for_status().json()["version"] == 2
    )
    claim(flow, "draft__2")
    conductor.tick(db, config, recover=True)
    assert sent[0]["external_id"] == "requester"
    assert sent[0]["event"]["data"]["step"] == "draft__2"


def test_nested_template_depth_includes_configured_leaf(adapter):
    app, _, config, _, _ = adapter
    previous = "document"
    for depth in range(2, 8):
        name = f"level_{depth}"
        response = save(
            app, name, [dict(name="inner", role="subworkflow", workflow=previous)]
        )
        if depth <= 6:
            response.raise_for_status()
        else:
            assert response.status_code == 422
        previous = name
    assert len(config["_definitions"]) == 5


def claimed_descendants(monkeypatch, root, middle_name, leaf_step):
    flows = {"wf1": root}
    parent = root
    for wid, name, ref in [
        ("middle", middle_name, "inner"),
        ("leaf", "document", leaf_step),
    ]:
        tid = claim(parent, ref)
        parent["tasks"][-1].update(taskType="SUB_WORKFLOW", subWorkflowId=wid)
        flows[wid] = dict(
            deepcopy(root),
            workflowId=wid,
            workflowName=name,
            parentWorkflowId=parent["workflowId"],
            parentWorkflowTaskId=tid,
            tasks=[],
        )
        parent = flows[wid]
    claim(parent, "draft__1")
    original = conductor._api

    def nested(c, method, path, **kwargs):
        if path.startswith("workflow/"):
            return deepcopy(flows[path.split("/")[1]])
        if path.startswith("tasks/poll/"):
            return None
        return original(c, method, path, **kwargs)

    monkeypatch.setattr(conductor, "_api", nested)
    return flows["middle"], flows["leaf"]


def test_native_grandchild_requires_every_ancestor(adapter, monkeypatch):
    app, db, config, root, sent = adapter
    for name, child in [("folder", "document"), ("bundle", "folder")]:
        save(
            app, name, [dict(name="inner", role="subworkflow", workflow=child)]
        ).raise_for_status()
    for name in ("document", "folder"):
        save(
            app, name, [dict(name="changed", role="requester")], version=1
        ).raise_for_status()
    app.post(BASE + "start", json=dict(START, name="bundle")).raise_for_status()
    middle, parent = claimed_descendants(monkeypatch, root, "folder", "inner")
    for item, field, bad in (
        (root, "status", "TERMINATED"),
        (root["tasks"][0], "status", "COMPLETED"),
        (root["tasks"][0], "subWorkflowId", "wrong"),
        (root["tasks"][0], "workflowInstanceId", "wrong"),
        (middle, "parentWorkflowTaskId", "wrong"),
        (middle, "parentWorkflowId", "leaf"),
        (middle, "workflowVersion", 2),
        (middle, "correlationId", "different"),
        (middle["input"], "requester_id", "other"),
        (parent, "workflowVersion", 2),
        (parent["input"], "brief", "changed"),
    ):
        with monkeypatch.context() as patch:
            patch.setitem(item, field, bad)
            with pytest.raises(conductor.Error):
                conductor._read(db, config["conductor"], "leaf")
    assert not sent
    bound = conductor._read(db, config["conductor"], "leaf")
    assert bound["_root_id"] == "wf1"
    for _ in range(2):
        conductor.tick(db, config, recover=True)
    assert len(sent) == 1 and sent[0]["external_id"] == "maker"
    assert sent[0]["event"]["data"]["workflow_id"] == "leaf"
    report = dict(
        actor_id="maker",
        workflow_id="leaf",
        task_id=parent["tasks"][0]["taskId"],
        outcome="blocked",
        evidence="Input needed",
    )
    app.post(BASE + "report", json=report).raise_for_status()
    dispatch.sweep(db, config)
    assert len(sent) == 2 and sent[-1]["external_id"] == "requester"
    assert sent[-1]["event"]["data"]["root_workflow_id"] == "wf1"
    status = app.post(
        BASE + "status", json=dict(actor_id="requester", workflow_id="wf1")
    ).json()
    assert status["steps"][0]["outcome"] == "blocked"
    assert status["steps"][0]["evidence"] == "Input needed"


@pytest.mark.parametrize("local", [False, True])
def test_bound_route_uses_only_the_selected_child(adapter, monkeypatch, local):
    app, db, config, root, sent = adapter
    c = config["conductor"]
    c["assignees"] = ["maker", "other", "missing", "requester"]
    step = dict(
        name="proof",
        role="subworkflow",
        workflow="document",
        when="full",
        assignee="editor",
        requester="assignee",
    )
    for bad in (
        dict(step, when="bad key"),
        dict(step, assignee="bad key"),
        dict(step, requester="other"),
        {k: v for k, v in step.items() if k != "assignee"},
        dict(name="direct", role="requester", when="full"),
    ):
        assert save(app, "choice", [bad]).status_code == 422
    save(
        app,
        "choice",
        [
            step,
            dict(name="quick", role="subworkflow", workflow="document", when="short"),
        ],
    ).raise_for_status()
    save(
        app, "packet", [dict(name="inner", role="subworkflow", workflow="choice")]
    ).raise_for_status()
    switch = config["_definitions"][0]["tasks"][0]
    assert switch["type"] == "SWITCH" and switch["evaluatorType"] == "value-param"
    assert switch["inputParameters"] == {"route": "${workflow.input.route}"}
    sub = switch["decisionCases"]["full"][0]
    assert sub["type"] == "SUB_WORKFLOW"
    assert sub["inputParameters"] == dict(
        brief="${workflow.input.brief}",
        acceptance="${workflow.input.acceptance}",
        requester_id="${workflow.input.assignee_id}",
        assignee_id="${workflow.input.bindings.editor}",
    )
    data = dict(START, name="packet", route="full", bindings={"editor": "other"})
    assert app.post(BASE + "start", json=data).status_code == 403
    c["requesters"].append("maker")
    for bad in (
        dict(START, name="packet"),
        dict(data, route="other"),
        dict(data, route="short"),
        dict(data, bindings={}),
        dict(data, bindings={"editor": 123}),
    ):
        assert app.post(BASE + "start", json=bad).status_code == 422
    for invalid in ("maker", "requester", "missing", "unknown"):
        assert (
            app.post(
                BASE + "start", json=dict(data, bindings={"editor": invalid})
            ).status_code
            == 403
        )
    assert not root
    response = app.post(BASE + "start", json=data).raise_for_status().json()
    assert app.post(BASE + "start", json=data).json() == response
    assert (
        app.post(
            BASE + "start", json=dict(data, route="short", bindings={})
        ).status_code
        == 409
    )
    middle, leaf = claimed_descendants(monkeypatch, root, "choice", "proof")
    middle["tasks"].insert(
        0, dict(taskId="route", taskType="SWITCH", status="COMPLETED")
    )
    leaf["input"] = dict(
        requester_id="maker",
        assignee_id="other",
        brief=data["brief"],
        acceptance=data["acceptance"],
    )
    for item, field, bad in (
        (middle["tasks"][-1], "referenceTaskName", "quick"),
        (middle["input"], "route", "short"),
        (leaf["input"], "assignee_id", "requester"),
        (leaf["input"], "requester_id", "requester"),
        (leaf["input"], "route", "full"),
    ):
        with monkeypatch.context() as patch:
            patch.setitem(item, field, bad)
            with pytest.raises(conductor.Error, match="unbound_child"):
                conductor._read(db, c, "leaf")
    bound = conductor._read(db, c, "leaf")
    assert bound["_root_requester"] == "requester"
    assert bound["_parent"]["workflowId"] == "middle"
    conductor.tick(db, config, recover=True)
    assert [entry["external_id"] for entry in sent] == ["other"]
    if local:
        c["child_notice_templates"] = ["document"]
    recipient = "maker" if local else "requester"
    assert conductor._notice_recipient(config, bound, "stalled") == recipient
    assert conductor._notice_recipient(config, bound, "needs_approval") == "requester"
    blocked = dict(
        actor_id="other",
        workflow_id="leaf",
        task_id=leaf["tasks"][0]["taskId"],
        outcome="blocked",
        evidence="Missing file",
    )
    app.post(BASE + "report", json=blocked).raise_for_status()
    dispatch.sweep(db, config)
    assert [entry["external_id"] for entry in sent] == ["other", recipient]
    event = sent[-1]["event"]
    assert conductor.active(db, config, "adapter", event, recipient)
    c["child_notice_templates"] = [] if local else ["document"]
    assert not conductor.active(db, config, "adapter", event, recipient)
    assert (
        app.post(
            BASE + "cancel", json=dict(actor_id="maker", workflow_id="leaf")
        ).status_code
        == 403
    )


def test_route_does_not_require_unused_binding_or_allow_shared_ids(adapter):
    app, _, config, flow, _ = adapter
    c = config["conductor"]
    c["assignees"] = ["maker", "other"]
    step = dict(
        name="first",
        role="subworkflow",
        workflow="document",
        when="full",
        assignee="first",
    )
    save(
        app,
        "choice",
        [
            step,
            dict(step, name="second", assignee="second"),
            dict(name="short", role="subworkflow", workflow="document", when="short"),
        ],
    ).raise_for_status()
    data = dict(
        START,
        name="choice",
        route="full",
        bindings={"first": "other", "second": "other"},
    )
    assert app.post(BASE + "start", json=data).status_code == 403
    app.post(
        BASE + "start", json=dict(START, name="choice", route="short")
    ).raise_for_status()
    assert flow["input"]["route"] == "short"


def test_route_cannot_silently_skip_all_steps_in_a_selected_child(adapter):
    app, _, _, flow, sent = adapter
    step = dict(name="part", role="subworkflow", workflow="document", when="new")
    save(app, "chapter", [step]).raise_for_status()
    save(app, "book", [dict(step, workflow="chapter", when="edit")]).raise_for_status()
    response = app.post(BASE + "start", json=dict(START, name="book", route="edit"))
    assert response.status_code == 422
    assert not flow and not sent


def ended(monkeypatch, state="completed", age=65):
    finished = recovery.timestamp(recovery.clock() - age)
    monkeypatch.setattr(
        rerun,
        "lookup",
        lambda _, who, rid, **kwargs: dict(
            state=state,
            started_at=finished,
            finished_at=finished,
            runtime_run_id=rid,
            receipt_id=rid,
        ),
    )


@pytest.mark.parametrize("state", ["completed", "failed"])
def test_silent_task_reminds_once_then_returns_to_requester(
    adapter, monkeypatch, state
):
    app, db, config, flow, sent = adapter
    save(app, "review", [dict(name="approval", role="assignee")]).raise_for_status()
    app.post(BASE + "start", json=dict(START, name="review")).raise_for_status()
    tid = claim(flow, "approval")
    conductor.tick(db, config, recover=True)
    assert "worker review" in sent[0]["event"]["data"]["instruction"]
    ended(monkeypatch, state)
    assert conductor.step_activity(
        db, config, flow["tasks"][0], {"role": "assignee"}, "maker"
    ) == ("stalled", "maker")
    dispatch.sweep(db, config)
    assert len(sent) == 1  # Reading status never dispatches work.
    for _ in range(4):
        app = TestClient(create_app(config, db), headers=HEADERS)
        conductor.tick(db, config, recover=True)
        dispatch.sweep(db, config)
    assert [s["external_id"] for s in sent] == ["maker", "maker", "requester"]
    reminder = sent[1]["event"]
    assert reminder["id"] != tid and reminder["data"]["task_id"] == tid
    assert reminder["data"]["role"] == "assignee" and reminder["data"]["reminder"]
    assert "workflow_report" in reminder["data"]["instruction"]
    handback = sent[2]["event"]
    assert handback["data"]["role"] == "handback"
    assert handback["data"]["outcome"] == "stalled"
    assert conductor.active(db, config, "adapter", handback, "requester")
    assert flow["tasks"][0]["status"] == "IN_PROGRESS"
    result = (
        app.post(BASE + "status", json=dict(actor_id="requester", workflow_id="wf1"))
        .raise_for_status()
        .json()
    )
    assert result["steps"][0]["outcome"] == "stalled"
    assert result["steps"][0]["evidence"] == handback["data"]["evidence"]


@pytest.mark.parametrize(
    "state,age,expected",
    [
        ("started", 300, "working"),
        ("completed", 10, "waiting"),
        ("unknown", 600, "waiting"),
        ("cancelled", 600, "blocked"),
    ],
)
def test_no_reminder_from_age_alone(
    adapter, assigned_step, monkeypatch, state, age, expected
):
    _, db, config, flow, sent = adapter
    ended(monkeypatch, state, age)
    assert conductor.step_activity(
        db, config, flow["tasks"][0], {"role": "assignee"}, "maker"
    ) == (expected, "maker")
    conductor.tick(db, config, recover=True)
    dispatch.sweep(db, config)
    assert len(sent) == 1


@pytest.mark.parametrize("change", ["cancel", "completed", "needs_approval", "blocked"])
def test_late_report_or_cancel_suppresses_queued_reminder(
    adapter, assigned_step, monkeypatch, change
):
    app, db, config, _, sent = adapter
    ended(monkeypatch)
    conductor.tick(db, config, recover=True)
    if change == "cancel":
        app.post(
            BASE + "cancel", json=dict(actor_id="requester", workflow_id="wf1")
        ).raise_for_status()
    else:
        app.post(
            BASE + "report", json=dict(assigned_step, outcome=change)
        ).raise_for_status()
    dispatch.sweep(db, config)
    assert not any(s["event"]["data"].get("reminder") for s in sent)


def test_repaired_task_retains_its_owner_and_recheck(
    adapter, assigned_step, monkeypatch
):
    app, db, config, flow, sent = adapter
    config["conductor"]["repair_roles"] = {"notice": {"draft": "requester"}}
    app.post(
        BASE + "report", json=dict(assigned_step, outcome="failed")
    ).raise_for_status()
    dispatch.sweep(db, config)
    ended(monkeypatch)
    conductor.tick(db, config, recover=True)
    dispatch.sweep(db, config)
    assert [s["external_id"] for s in sent] == ["maker", "requester", "requester"]
    assert sent[-1]["event"]["data"]["role"] == "repair"
    fixed = dict(assigned_step, outcome="completed", evidence="Fixed")
    assert app.post(BASE + "report", json=fixed).status_code == 403
    app.post(BASE + "report", json=dict(fixed, actor_id="requester")).raise_for_status()
    dispatch.sweep(db, config)
    assert sent[-1]["event"]["data"]["role"] == "recheck"
    assert flow["tasks"][0]["status"] == "IN_PROGRESS"
    conductor.tick(db, config, recover=True)
    dispatch.sweep(db, config)
    assert sent[-1]["event"]["data"]["reminder"]
    assert sent[-1]["external_id"] == "maker"
    app.post(BASE + "report", json=fixed).raise_for_status()
    assert flow["tasks"][0]["status"] == "COMPLETED"


@pytest.mark.parametrize("repeat", [False, True])
def test_explicit_blocker_is_not_silent(adapter, assigned_step, monkeypatch, repeat):
    app, db, config, flow, sent = adapter
    report = dict(assigned_step, outcome="blocked")
    app.post(BASE + "report", json=report).raise_for_status()
    dispatch.sweep(db, config)
    if not repeat:
        report["evidence"] = "The dependency is missing"
    app.post(BASE + "report", json=dict(report, run_id="run")).raise_for_status()
    ended(monkeypatch)
    conductor.tick(db, config, recover=True)
    dispatch.sweep(db, config)
    assert conductor.step_activity(
        db, config, flow["tasks"][0], {"role": "assignee"}, "maker"
    ) == ("blocked", "maker")
    assert [s["event"]["data"]["role"] for s in sent] == [
        "assignee",
        "repair",
        "handback",
    ]


def test_human_decision_is_not_a_missing_report(adapter, monkeypatch):
    app, db, config, flow, sent = adapter
    save(app, "consent", [dict(name="review", role="approval")]).raise_for_status()
    app.post(BASE + "start", json=dict(START, name="consent")).raise_for_status()
    claim(flow, "review")
    conductor.tick(db, config, recover=True)
    ended(monkeypatch)
    conductor.tick(db, config, recover=True)
    dispatch.sweep(db, config)
    assert len(sent) == 1
    assert conductor.step_activity(
        db, config, flow["tasks"][0], {"role": "approval"}, "requester"
    ) == ("needs_you", "requester")


@pytest.mark.parametrize("repair", [False, True])
def test_reminder_can_report_after_original_run_errored(
    adapter, assigned_step, monkeypatch, repair
):
    app, db, config, flow, sent = adapter
    # The original lookup records a failed execution. Its reminder receives a
    # different run ID and must pass its own receipt check.
    ended(monkeypatch, "failed")
    later = recovery.clock() + 45
    monkeypatch.setattr(recovery, "clock", lambda: later)
    dispatch.sweep(db, config)
    conductor.tick(db, config, recover=True)

    def send(_, body):
        sent.append(body)
        run = "reminded" if len(sent) == 2 else "repair"
        return dict(state="accepted", runtime_run_id=run, receipt_id=run)

    monkeypatch.setattr(rerun, "send", send)
    dispatch.sweep(db, config)
    assert len(sent) == 2
    assert sent[-1]["event"]["data"]["reminder"]
    report = dict(
        assigned_step, outcome="completed", evidence="Verified existing result"
    )
    assert app.post(BASE + "report", json=report).status_code == 409
    ended(monkeypatch)
    if repair:
        blocked = dict(
            report, run_id="reminded", outcome="blocked", evidence="Missing input"
        )
        app.post(BASE + "report", json=blocked).raise_for_status()
        dispatch.sweep(db, config)
        assert sent[-1]["event"]["data"]["role"] == "repair"
        report["run_id"] = "repair"
    app.post(BASE + "report", json=report).raise_for_status()
    assert flow["tasks"][0]["status"] == "COMPLETED"
    conductor.tick(db, config, recover=True)
    dispatch.sweep(db, config)
    assert len(sent) == (3 if repair else 2)


def test_wait_can_remind_a_repair_owner_but_never_replay_the_wait(adapter, monkeypatch):
    app, db, config, flow, sent = adapter
    steps = [
        dict(name="send", role="assignee"),
        dict(name="receipt", role="wait", event="document_received"),
    ]
    save(app, "letters", steps).raise_for_status()
    app.post(BASE + "start", json=dict(START, name="letters")).raise_for_status()
    claim(flow, "send")
    flow["tasks"][0]["status"] = "COMPLETED"
    tid = claim(flow, "receipt")
    task = flow["tasks"][-1]
    task.update(taskType="WAIT", inputData={"watch": {"revision": 1}})
    conductor.tick(db, config, recover=True)
    assert not sent

    c = config["conductor"]
    bound = conductor._read(db, c, "wf1")
    c["replace_watch"] = lambda event, old, new: new["revision"] > old["revision"]
    conductor.request_wait_repair(db, config, bound, task, "Returned")
    dispatch.sweep(db, config)
    ended(monkeypatch)
    conductor.tick(db, config, recover=True)
    dispatch.sweep(db, config)
    assert [s["external_id"] for s in sent] == ["maker", "maker"]
    reminder = sent[-1]["event"]["data"]
    assert reminder["reminder"] and reminder["role"] == "repair"
    assert reminder["task_id"] == tid and reminder["wait_event"] == "document_received"
    report = dict(
        actor_id="maker",
        workflow_id="wf1",
        task_id=tid,
        outcome="completed",
        evidence="Resent",
    )
    assert app.post(BASE + "report", json=report).status_code == 422
    app.post(
        BASE + "report", json=dict(report, watch={"revision": 2})
    ).raise_for_status()
    conductor.tick(db, config, recover=True)
    dispatch.sweep(db, config)
    assert len(sent) == 2
    assert task["status"] == "IN_PROGRESS"
    assert conductor.current_watch(db, task) == {"revision": 2}


@pytest.fixture
def resolution(adapter, assigned_step, monkeypatch):
    """Simulate Conductor's inline start and task updates, retaining the real ledger."""
    _, _, config, _, _ = adapter
    config["conductor"]["assignees"] = ["maker", "requester", "other"]
    original = conductor._api
    child = {}

    def api(c, method, path, **kwargs):
        body = kwargs.get("json", {})
        if method == "POST" and path == "workflow":
            assert not child, "a repeated report started another workflow"
            definition = body["workflowDef"]
            assert body["name"] == definition["name"] == "resolve_blocker"
            assert body["input"] == dict(
                source_workflow="wf1", source_task=assigned_step["task_id"]
            )
            child.update(
                workflowId="resolution",
                workflowName=definition["name"],
                workflowVersion=definition["version"],
                status="RUNNING",
                correlationId=body["correlationId"],
                input=body["input"],
                tasks=[],
            )
            tasks = definition["tasks"]
            if len(tasks) > 1:
                fork, join = tasks
                assert fork["type"] == "FORK_JOIN"
                assert all(len(branch) == 1 for branch in fork["forkTasks"])
                tasks = [branch[0] for branch in fork["forkTasks"]]
                assert join["type"] == "JOIN"
                assert join["joinOn"] == [t["taskReferenceName"] for t in tasks]
            for task in tasks:
                claim(child, task["taskReferenceName"])
                if task["type"] == "HUMAN":
                    child["tasks"][-1]["taskType"] = "HUMAN"
                else:
                    assert task["type"] == "SIMPLE" and task["name"] == c["task"]
            return child["workflowId"]
        if method == "GET" and path == "workflow/resolution":
            return deepcopy(child)
        if (
            method == "POST"
            and path == "tasks"
            and body["workflowInstanceId"] == "resolution"
        ):
            task = next(t for t in child["tasks"] if t["taskId"] == body["taskId"])
            assert task["status"] == "IN_PROGRESS"
            task.update(status=body["status"], outputData=body["outputData"])
            if task["status"] == "FAILED_WITH_TERMINAL_ERROR":
                child["status"] = "FAILED"
            elif all(t["status"] == "COMPLETED" for t in child["tasks"]):
                child["status"] = "COMPLETED"
            return task["taskId"]
        return original(c, method, path, **kwargs)

    monkeypatch.setattr(conductor, "_api", api)
    return child


def test_parallel_blockers_resume_the_same_owner_once(
    adapter, assigned_step, resolution
):
    app, db, config, flow, sent = adapter
    owners = ["requester", "other"]
    report = dict(
        assigned_step,
        outcome="blocked",
        dependencies=[
            dict(owner_id=owner, instruction="Supply " + owner + " copy")
            for owner in owners
        ],
    )
    for _ in range(2):
        step = (
            app.post(BASE + "report", json=report).raise_for_status().json()["steps"][0]
        )
        assert step["child_workflow_id"] == "resolution"
        conductor.tick(db, config, recover=True)
    assert [s["external_id"] for s in sent] == ["maker", *owners]
    done = dict(assigned_step, outcome="completed", evidence="All verified")
    for owner, task in zip(owners, resolution["tasks"], strict=True):
        assert app.post(BASE + "report", json=done).status_code == 409
        answer = dict(
            workflow_id="resolution",
            task_id=task["taskId"],
            actor_id=owner,
            outcome="completed",
            evidence=owner + " copy",
        )
        assert (
            app.post(BASE + "report", json=dict(answer, actor_id="maker")).status_code
            == 403
        )
        app.post(BASE + "report", json=answer).raise_for_status()
        if owner == "requester":
            conductor.tick(db, config, recover=True)
            dispatch.sweep(db, config)
            assert len(sent) == 3
    app = TestClient(create_app(config, db), headers=HEADERS)
    for _ in range(2):
        conductor.tick(db, config, recover=True)
        dispatch.sweep(db, config)
    assert [s["external_id"] for s in sent] == ["maker", *owners, "maker"]
    resume = sent[-1]["event"]["data"]
    assert (
        resume["task_id"] == assigned_step["task_id"] and resume["workflow_id"] == "wf1"
    )
    assert all(owner + " copy" in resume["evidence"] for owner in owners)
    assert app.post(BASE + "report", json=answer).status_code == 403
    assert flow["tasks"][0]["status"] == "IN_PROGRESS"
    app.post(BASE + "report", json=done).raise_for_status()
    assert flow["tasks"][0]["status"] == "COMPLETED"


@pytest.mark.parametrize("approved", [True, False])
def test_resolution_requires_a_verified_human_decision(
    adapter, assigned_step, resolution, approved
):
    app, db, config, flow, sent = adapter
    report = dict(assigned_step, outcome="needs_approval", request_decision=True)
    app.post(BASE + "report", json=report).raise_for_status()
    conductor.tick(db, config, recover=True)
    (task,) = resolution["tasks"]
    assert (
        task["taskType"] == "HUMAN" and sent[-1]["event"]["data"]["role"] == "approval"
    )
    answer = dict(
        actor_id="maker",
        workflow_id="resolution",
        task_id=task["taskId"],
        outcome="completed" if approved else "failed",
        evidence="Admin decision",
    )
    assert app.post(BASE + "report", json=answer).status_code == 403
    assert (
        app.post(
            BASE + "report", json=dict(answer, human_approved=not approved)
        ).status_code
        == 403
    )
    app.post(
        BASE + "report", json=dict(answer, human_approved=approved)
    ).raise_for_status()
    for _ in range(2):
        conductor.tick(db, config, recover=True)
        dispatch.sweep(db, config)
    source = flow["tasks"][0]
    if approved:
        assert source["status"] == "IN_PROGRESS"
        assert (
            len(sent) == 3 and sent[-1]["event"]["data"]["task_id"] == source["taskId"]
        )
        assert "Admin decision" in sent[-1]["event"]["data"]["evidence"]
    else:
        assert source["status"] == "FAILED_WITH_TERMINAL_ERROR"
        assert source["outputData"]["outcome"] == "declined" and len(sent) == 2


def test_blockers_require_distinct_eligible_peers(adapter, assigned_step, resolution):
    app, _, config, _, _ = adapter
    config["conductor"]["admins"].append("other")
    for owners in ([], ["unknown"], ["maker"], ["requester", "requester"], ["other"]):
        report = dict(
            assigned_step,
            outcome="blocked",
            dependencies=[dict(owner_id=o, instruction="Send a copy") for o in owners],
        )
        assert app.post(BASE + "report", json=report).status_code == 422
    assert not resolution


def test_resolution_recovers_a_lost_start_response(
    adapter, assigned_step, resolution, monkeypatch
):
    app, db, config, _, sent = adapter
    api = conductor._api

    def lost(c, method, path, **kwargs):
        if path.startswith("workflow/resolve_blocker/correlated/"):
            assert path.endswith(resolution["correlationId"])
            return [deepcopy(resolution)]
        result = api(c, method, path, **kwargs)
        if method == "POST" and path == "workflow":
            raise httpx.ReadTimeout("lost response")
        return result

    monkeypatch.setattr(conductor, "_api", lost)
    report = dict(
        assigned_step,
        outcome="blocked",
        dependencies=[dict(owner_id="other", instruction="Confirm availability")],
    )
    assert app.post(BASE + "report", json=report).status_code == 503
    for _ in range(2):
        conductor.tick(db, config, recover=True)
        app.post(BASE + "report", json=report).raise_for_status()
    assert [s["external_id"] for s in sent] == ["maker", "other"]
    answer = dict(
        actor_id="other",
        workflow_id="resolution",
        task_id=resolution["tasks"][0]["taskId"],
        outcome="blocked",
        evidence="Not available yet",
    )
    app.post(BASE + "report", json=answer).raise_for_status()
    conductor.tick(db, config, recover=True)
    dispatch.sweep(db, config)
    assert sent[-1]["external_id"] == "maker"
    assert "(blocked)" in sent[-1]["event"]["data"]["evidence"]


def test_cancel_stops_pending_decision(adapter, assigned_step, resolution, monkeypatch):
    app, db, config, _, sent = adapter
    api = conductor._api

    def cancel(c, method, path, **kwargs):
        if method == "DELETE" and path == "workflow/resolution":
            resolution["status"] = "TERMINATED"
            return ""
        return api(c, method, path, **kwargs)

    monkeypatch.setattr(conductor, "_api", cancel)
    app.post(
        BASE + "report",
        json=dict(assigned_step, outcome="needs_approval", request_decision=True),
    ).raise_for_status()
    app.post(
        BASE + "cancel", json=dict(actor_id="requester", workflow_id="wf1")
    ).raise_for_status()
    conductor.tick(db, config, recover=True)
    assert resolution["status"] == "TERMINATED" and len(sent) == 1


@pytest.fixture
def pending_decision(adapter, assigned_step, resolution, monkeypatch):
    app, db, config, _, _ = adapter
    report = dict(assigned_step, outcome="needs_approval", request_decision=True)
    app.post(BASE + "report", json=report).raise_for_status()
    conductor.tick(db, config, recover=True)
    at = recovery.clock() + 31
    monkeypatch.setattr(recovery, "clock", lambda: at)
    dispatch.sweep(db, config)
    api = conductor._api

    def cancel(c, method, path, **kwargs):
        if method == "DELETE" and path == "workflow/resolution":
            assert resolution["status"] == "RUNNING"
            resolution["status"] = "TERMINATED"
            resolution["tasks"][0]["status"] = "CANCELED"
            return ""
        return api(c, method, path, **kwargs)

    monkeypatch.setattr(conductor, "_api", cancel)
    return dict(
        workflow_id="wf1",
        task_id=report["task_id"],
        decision_id=resolution["tasks"][0]["taskId"],
        expected_sha256=hashlib.sha256(report["evidence"].encode()).hexdigest(),
        reason="The requester verified an existing signed copy. Receipt A17.",
    )


@pytest.mark.parametrize("lost_reply", [False, True])
def test_withdraw_only_dynamic_request_and_resume_once(
    adapter, assigned_step, resolution, pending_decision, monkeypatch, lost_reply
):
    app, db, config, flow, sent = adapter
    expected = dict(
        workflow_id="resolution", task_id=pending_decision["decision_id"], run_id="run"
    )
    if lost_reply:
        api = conductor._api

        def disconnect(c, method, path, **kwargs):
            value = api(c, method, path, **kwargs)
            if method == "DELETE":
                raise httpx.ReadTimeout("lost response")
            return value

        monkeypatch.setattr(conductor, "_api", disconnect)
        with pytest.raises(httpx.ReadTimeout):
            conductor.withdraw_approval(db, config, **pending_decision)
        conductor.tick(db, config, recover=True)
    else:
        assert conductor.withdraw_approval(db, config, **pending_decision) == expected
    assert conductor.withdraw_approval(db, config, **pending_decision) == expected
    assert resolution["status"] == "TERMINATED"
    assert not resolution["tasks"][0]["outputData"]
    assert flow["tasks"][0]["status"] == "IN_PROGRESS"
    done = dict(
        assigned_step,
        outcome="completed",
        evidence="Verified copy",
        withdrawn_approval={"run_id": "forged"},
    )
    assert app.post(BASE + "report", json=done).status_code == 409
    for _ in range(2):
        conductor.tick(db, config, recover=True)
        dispatch.sweep(db, config)
    assert len(sent) == 3 and sent[-1]["external_id"] == "maker"
    event = sent[-1]["event"]["data"]
    view = app.post(BASE + "status", json=assigned_step).raise_for_status().json()
    assert (
        event["withdrawn_approval"]
        == view["steps"][0]["withdrawn_approval"]
        == expected
    )
    assert event["evidence"] == pending_decision["reason"]
    assert "no approval granted" in event["instruction"]
    assert assigned_step["evidence"] not in event["instruction"]
    ended(monkeypatch)
    conductor.tick(db, config, recover=True)
    dispatch.sweep(db, config)
    reminder = sent[-1]["event"]["data"]
    assert reminder["reminder"] and "withdrawn_approval" not in reminder
    app.post(BASE + "report", json=done).raise_for_status()
    assert flow["tasks"][0]["status"] == "COMPLETED"
    assert "withdrawn_approval" not in flow["tasks"][0]["outputData"]


@pytest.mark.parametrize(
    "problem",
    [
        "wrong_id",
        "evidence",
        "paused",
        "parent_paused",
        "answered",
        "no_receipt",
        "bad_reason",
        "unrelated_termination",
    ],
)
def test_withdraw_refuses_unverified_decision(
    adapter, resolution, pending_decision, problem
):
    _, db, config, flow, sent = adapter
    if problem == "wrong_id":
        pending_decision["decision_id"] = "other"
    elif problem == "evidence":
        pending_decision["expected_sha256"] = "0" * 64
    elif problem == "paused":
        resolution["status"] = "PAUSED"
    elif problem == "parent_paused":
        flow["status"] = "PAUSED"
    elif problem == "answered":
        resolution["tasks"][0]["outputData"] = {"outcome": "declined"}
    elif problem == "no_receipt":
        with conductor.transaction(db, True) as conn:
            conn.execute(
                "UPDATE deliveries SET execution=NULL WHERE action=?",
                (pending_decision["decision_id"],),
            )
    elif problem == "bad_reason":
        pending_decision["reason"] = " "
    else:
        resolution["status"] = "TERMINATED"
    before = deepcopy(resolution)
    with pytest.raises(conductor.Error):
        conductor.withdraw_approval(db, config, **pending_decision)
    assert resolution == before and len(sent) == 2
    with conductor.transaction(db) as conn:
        assert (
            "withdrawal"
            not in conductor._note(conn, pending_decision["task_id"])["resolution"]
        )


def test_real_decline_wins_withdrawal_race(
    adapter, resolution, pending_decision, monkeypatch
):
    _, db, config, flow, sent = adapter
    api = conductor._api

    def decline(c, method, path, **kwargs):
        if method == "DELETE":
            resolution["status"] = "FAILED"
            resolution["tasks"][0].update(
                status="FAILED_WITH_TERMINAL_ERROR",
                outputData=dict(
                    outcome="declined", owner_id="maker", evidence="Declined"
                ),
            )
            return ""
        return api(c, method, path, **kwargs)

    monkeypatch.setattr(conductor, "_api", decline)
    with pytest.raises(conductor.Error):
        conductor.withdraw_approval(db, config, **pending_decision)
    conductor.tick(db, config, recover=True)
    dispatch.sweep(db, config)
    assert flow["tasks"][0]["outputData"]["outcome"] == "declined"
    assert len(sent) == 2
