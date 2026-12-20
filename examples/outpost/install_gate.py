"""Generate a receiver overlay from the deployed source. Refuse drifted anchors."""

import sys
from pathlib import Path


def install(source, reviewer):
    def replace(old, new):
        nonlocal source
        if source.count(old) != 1:
            raise ValueError("Unexpected receiver version")
        source = source.replace(old, new)

    replace(
        "import hashlib\n",
        f"import hashlib\nimport wakoba_review_gate as gate\nREVIEWER = {reviewer!r}\n",
    )
    replace(
        "            return mentions.fresh(event, lookup_comment)",
        """            def checked_lookup(repo, suffix):
                comment = lookup_comment(repo, suffix)
                nonlocal review
                review = gate.review_id(event, REVIEWER, comment.get('body') or '')
                return comment
            review = None
            if not mentions.fresh(event, checked_lookup):
                return False
            return (True, review)""",
    )
    replace(
        "        if not current:",
        """        if isinstance(current, tuple):
            current, review = current
        else:
            review = gate.review_id(event, REVIEWER)
        if not current:""",
    )
    replace(
        "        try:\n            result = send(current if isinstance(current, dict) else event)",
        """        if review:
            with self.connect() as db:
                action = gate.claim(db, event, review, run_acked)
            if action == 'superseded':
                self._finish(key, 'stale', {'reason': 'superseded'}, prior, 'review_coalesced')
            elif action == 'unconfirmed':
                self._alarm(key, event, prior, alarm, 'review_unconfirmed')
            if action != 'send':
                return True
        try:
            result = send(current if isinstance(current, dict) else event)""",
    )
    compile(source, "receiver.py", "exec")
    return source


if __name__ == "__main__":
    print(install(Path(sys.argv[1]).read_text(), sys.argv[2]), end="")
