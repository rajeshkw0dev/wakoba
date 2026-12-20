"""Shared synthetic predecessor. Expectations are independent of router output."""

import hashlib

import pytest

from wakoba import migration


@pytest.fixture
def switch_family():
    def switch(db, source, family, action, ownership="unclaimed"):
        digest = hashlib.sha256(action.encode()).hexdigest()
        baseline = [
            dict(
                action=digest,
                decision="route",
                reason="matched",
                recipients=["ash"],
                acknowledgements={"ash": "execution_started"},
            )
        ]
        handoff = dict(
            source=source,
            family=family,
            checkpoint="point1",
            previous_stopped=True,
            actions={digest: ownership},
        )
        args = db, source, family, baseline, handoff
        report = migration.plan(*args)
        assert report["matched"] == 1 and not report["blockers"]
        migration.plan(*args, approval=report["approval_digest"])

    return switch
