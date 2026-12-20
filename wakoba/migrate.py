"""Private operator CLI. No cutover command is exposed through the network."""

import argparse
import json
import os
from pathlib import Path

from . import mappings, migration, store
from .common import Error


def load(path):
    def unique(pairs):
        if len(dict(pairs)) != len(pairs):
            raise Error(422, "duplicate_field")
        return dict(pairs)

    return json.loads(Path(path).read_text(), object_pairs_hook=unique)


def run(args):
    db = args.db
    if args.command == "import":
        config = load(args.config)
        manifest = load(args.manifest)
        if config.get("migration") is not True:
            raise Error(403, "migration_disabled")
        store.initialize(db)
        return mappings.import_mappings(db, config, manifest)
    if not Path(db).is_file():
        raise Error(404, "missing_ledger")
    scope = db, args.source, args.family
    if args.command == "rows":
        return migration.rows(*scope)
    if args.command == "rollback":
        return migration.rollback(*scope, args.approve)
    return migration.plan(
        *scope,
        load(args.baseline),
        load(args.handoff),
        approval=getattr(args, "approve", None),
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True)
    commands = parser.add_subparsers(dest="command", required=True)
    bootstrap = commands.add_parser("import")
    bootstrap.add_argument("config")
    bootstrap.add_argument("manifest")
    for name in ("rows", "plan", "activate", "rollback"):
        cmd = commands.add_parser(name)
        cmd.add_argument("source")
        families = ["ci", "mentions", "generic"]
        if name == "rows":
            families.append("grafana")
        cmd.add_argument("family", choices=families)
        if name in ("plan", "activate"):
            cmd.add_argument("baseline")
            cmd.add_argument("handoff")
        if name in ("activate", "rollback"):
            cmd.add_argument("--approve", required=True)
    args = parser.parse_args(argv)
    try:
        result = run(args)
    except Error as exc:
        parser.error(exc.code)
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        parser.error("invalid migration input")
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    os.umask(0o077)
    main()
