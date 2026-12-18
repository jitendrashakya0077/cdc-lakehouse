"""Command line: ingest, rebuild, verify, demo."""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path

from .pipeline import checksums, ingest, rebuild, verify


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(prog="cdc", description=__doc__)
    sub = ap.add_subparsers(dest="command", required=True)

    i = sub.add_parser("ingest", help="land one batch file and merge it")
    i.add_argument("--root", default="data")
    i.add_argument("--batch-file", required=True)
    i.add_argument("--batch-id", default=None)
    i.add_argument("--no-checkpoint", action="store_true",
                   help="replay every bronze event instead of only new ones")

    r = sub.add_parser("rebuild", help="replay all bronze into a fresh silver and gold")
    r.add_argument("--root", default="data")

    v = sub.add_parser("verify", help="check the invariants; non-zero exit on failure")
    v.add_argument("--root", default="data")
    v.add_argument("--json", action="store_true")

    d = sub.add_parser("demo", help="generate events, ingest three batches, show the state")
    d.add_argument("--root", default="data")
    return ap


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    root = Path(args.root)

    if args.command == "demo":
        return _demo(root)

    if args.command == "ingest":
        summary = ingest(root, args.batch_file, args.batch_id,
                         use_checkpoint=not args.no_checkpoint)
        print(json.dumps(summary, indent=2, default=str))
        return 0

    if args.command == "rebuild":
        summary = rebuild(root)
        print(json.dumps(summary, indent=2, default=str))
        return 0

    if args.command == "verify":
        results = verify(root)
        failed = [r for r in results if not r[1]]
        if args.json:
            print(json.dumps([{"check": n, "ok": ok, "detail": d} for n, ok, d in results],
                             indent=2))
        else:
            for name, ok, detail in results:
                print(f"{'PASS' if ok else 'FAIL'}  {name:<38} {detail}")
            print(f"\n{len(results) - len(failed)} passed, {len(failed)} failed")
        return 1 if failed else 0
    return 2


def _demo(root: Path) -> int:
    repo = Path(__file__).resolve().parents[2]
    print("== generating three batches of change events", flush=True)
    subprocess.run([sys.executable, str(repo / "scripts" / "generate_changes.py"),
                    "--out", str(root / "landing")], check=True)

    for batch in (1, 2, 3):
        path = root / "landing" / f"batch_{batch}.jsonl"
        print(f"\n== ingest {path.name}")
        summary = ingest(root, path, f"batch_{batch}")
        for table, counts in summary["silver"].items():
            print(f"   silver.{table:<10} rows={counts['rows']:<5} deleted={counts['deleted']}")
        print(f"   gold: " + ", ".join(f"{k}={v}" for k, v in summary["gold"].items()))
        if summary["rejected"]:
            print(f"   rejected {summary['rejected']} events: {summary['rejected_detail']}")

    before = checksums(root)
    print("\n== rebuilding from bronze only")
    rebuild(root)
    after = checksums(root)

    print("\n== incremental state vs rebuilt state")
    for name in sorted(before):
        same = before[name] == after[name]
        print(f"   {'identical' if same else 'DIFFERENT':<10} {name:<24} "
              f"rows={before[name][0]}")

    print("\n== verify")
    results = verify(root)
    for name, ok, detail in results:
        print(f"   {'PASS' if ok else 'FAIL'}  {name:<38} {detail}")

    failed = [r for r in results if not r[1]]
    print(f"\n{len(results) - len(failed)} passed, {len(failed)} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
