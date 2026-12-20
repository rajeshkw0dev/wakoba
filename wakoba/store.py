"""One database per workspace. Registry snapshots are versioned separately from the ledger."""

import json
import sqlite3
from contextlib import contextmanager

from .common import now, uid

DDL = """
CREATE TABLE IF NOT EXISTS alert_state (
    source TEXT, scope TEXT, org TEXT, fingerprint TEXT, started TEXT,
    resolved INTEGER, quiet_until REAL, muted TEXT,
    PRIMARY KEY(source,scope,org,fingerprint));
CREATE TABLE IF NOT EXISTS migration (singleton INTEGER PRIMARY KEY CHECK(singleton=1));
CREATE TABLE IF NOT EXISTS shadow (
    source TEXT, family TEXT, version INTEGER, incoming TEXT, fingerprint TEXT,
    receipt TEXT, action TEXT, data TEXT, at TEXT, PRIMARY KEY(source,family,version,incoming));
CREATE TABLE IF NOT EXISTS predecessor (
    source TEXT, family TEXT, action TEXT, disposition TEXT,
    PRIMARY KEY(source,family,action));
CREATE TABLE IF NOT EXISTS boundaries (
    source TEXT, family TEXT, mode TEXT, at TEXT, digest TEXT, handoff TEXT, rollback TEXT,
    PRIMARY KEY(source,family));
CREATE TABLE IF NOT EXISTS registry (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1), version INTEGER, data TEXT);
CREATE TABLE IF NOT EXISTS events (
    id TEXT PRIMARY KEY, source TEXT, origin TEXT, incoming TEXT, fingerprint TEXT,
    event TEXT, decision TEXT, UNIQUE(source,origin,incoming));
CREATE TABLE IF NOT EXISTS deliveries (
    id TEXT PRIMARY KEY, event_id TEXT, source TEXT, action TEXT, agent TEXT,
    data TEXT, execution TEXT, UNIQUE(source,action,agent));
CREATE INDEX IF NOT EXISTS event_deliveries ON deliveries(event_id);
CREATE TABLE IF NOT EXISTS mutations (
    principal TEXT, key TEXT, fingerprint TEXT, result TEXT, PRIMARY KEY(principal,key));
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY, mode TEXT, due REAL, deadline REAL, lease REAL DEFAULT 0,
    fence INTEGER DEFAULT 0, transport TEXT, ack TEXT, visited TEXT, parent TEXT,
    original TEXT, reserved TEXT, binding TEXT);
CREATE INDEX IF NOT EXISTS scheduled ON jobs(due) WHERE due IS NOT NULL;
CREATE TABLE IF NOT EXISTS observations (
    delivery TEXT, at REAL, outcome TEXT, attempt INTEGER, revisions TEXT);
CREATE INDEX IF NOT EXISTS evidence ON observations(delivery);
CREATE TABLE IF NOT EXISTS incidents (delivery TEXT PRIMARY KEY, at REAL, reason TEXT);
CREATE INDEX IF NOT EXISTS unevaluated ON events(id) WHERE decision IS NULL;
CREATE TABLE IF NOT EXISTS evaluations (id TEXT PRIMARY KEY, due REAL, deadline REAL);
CREATE TABLE IF NOT EXISTS audit (data TEXT);
"""


@contextmanager
def transaction(database, write=False):
    db = sqlite3.connect(database, timeout=5)
    db.row_factory = sqlite3.Row
    try:
        with db:
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield db
    finally:
        db.close()


def initialize(database):
    with transaction(database, True) as db:
        db.executescript(DDL)
        db.execute(
            "INSERT OR IGNORE INTO registry VALUES (1,0,?)",
            (json.dumps({"agents": {}, "subscriptions": {}}),),
        )


def snapshot(db):
    row = db.execute("SELECT version,data FROM registry").fetchone()
    return row["version"], json.loads(row["data"])


def audit(db, actor, action, outcome, resource=None, revision=None):
    entry = dict(
        id=uid("aud"),
        time=now(),
        principal_id=actor["id"],
        action=action,
        outcome=outcome,
        resource_id=resource,
        revision=revision,
    )
    db.execute("INSERT INTO audit VALUES (?)", (json.dumps(entry),))
