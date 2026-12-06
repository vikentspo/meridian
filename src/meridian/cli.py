"""Command line. `demo` is the offline path a reviewer can run immediately."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import uuid

from meridian import __version__
from meridian.briefing.assemble import assemble
from meridian.briefing.render import render_html, render_markdown
from meridian.config import load_settings, make_settings
from meridian.ingest.fixture import group_sources
from meridian.ingest.http_source import HttpSource, token_from_env
from meridian.ingest.http_source import HttpResponse
from meridian.ops.accept import accept
from meridian.pipeline.run import execute
from meridian.storage.db import Store
from meridian.synthetic import SAMPLE_NOW, dump_jsonl, generate, load_jsonl
from meridian.util import parse_time


def _sources(settings, records):
    sources = group_sources(records, settings.page_size)
    if settings.http_enabled:
        sources.append(HttpSource(
            "http",
            "listing",
            settings.http_base_url,
            token_from_env(settings.http_token_env),
            _urllib_transport,
        ))
    return sources


def _urllib_transport(url: str, headers: dict) -> HttpResponse:
    import urllib.error
    import urllib.request
    request = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return HttpResponse(response.status, response.read())
    except urllib.error.HTTPError as exc:
        return HttpResponse(exc.code, exc.read())


def _records_for(settings):
    if settings.fixture_path is not None and not settings.sample:
        return load_jsonl(settings.fixture_path)
    return generate()


def _fresh_db(path: Path) -> None:
    for candidate in (path, Path(str(path) + "-wal"), Path(str(path) + "-shm")):
        if candidate.exists():
            candidate.unlink()


def run_demo(out: Path) -> dict:
    out.mkdir(parents=True, exist_ok=True)
    settings = make_settings(out, deadline_seconds=60)
    _fresh_db(settings.storage_path)
    store = Store(settings.storage_path)
    try:
        records = generate()
        sources = _sources(settings, records)
        now = parse_time(SAMPLE_NOW)
        first = execute(store, sources, settings, run_id="demo-initial", now=now)
        second = execute(store, sources, settings, run_id="demo-incremental", now=now)
        brief = assemble(store, second, settings.handoff_display)
        markdown = render_markdown(brief)
        html = render_html(brief)
        (out / "briefing.md").write_text(markdown, encoding="utf-8")
        (out / "briefing.html").write_text(html, encoding="utf-8")
        verdict = None
        if second.snapshot_path is not None:
            verdict = accept(second.snapshot_path, store, datetime.now(timezone.utc))
        return {
            "first": first,
            "second": second,
            "brief": brief,
            "acceptance": verdict,
            "markdown_path": out / "briefing.md",
            "html_path": out / "briefing.html",
        }
    finally:
        store.close()


def _print_demo(result: dict) -> int:
    second = result["second"]
    brief = result["brief"]
    names = ", ".join(row.symbol for row in brief["qualified"])
    print(f"Meridian {__version__} demo")
    print(f"status: {second.status}")
    print(f"observations: {second.identity['count'] if second.identity else 0}")
    print(f"first pass inserted: {result['first'].inserted}")
    print(f"second pass inserted: {second.inserted}")
    print(f"qualified ({brief['qualified_count']}): {names}")
    print(f"held back: {len(brief['held_back'])}")
    print(f"inbox cards: {len(brief['cards'])}")
    print(f"briefing: {result['html_path']}")
    if result["acceptance"] is None:
        print("acceptance: no snapshot")
        return 1
    print(f"acceptance: {'ok' if result['acceptance'].ok else 'blocked'}")
    if not result["acceptance"].ok:
        print("blockers: " + ", ".join(result["acceptance"].blockers))
        return 1
    if second.status == "failed":
        return 1
    return 0


def _cmd_run(args) -> int:
    settings = load_settings(Path(args.config))
    store = Store(settings.storage_path)
    try:
        report = execute(
            store,
            _sources(settings, _records_for(settings)),
            settings,
            run_id="run-" + uuid.uuid4().hex[:12],
            now=parse_time(SAMPLE_NOW) if settings.sample else datetime.now(timezone.utc),
        )
    finally:
        store.close()
    print(json.dumps({
        "run_id": report.run_id,
        "status": report.status,
        "inserted": report.inserted,
        "snapshot": None if report.snapshot_path is None else str(report.snapshot_path),
        "gaps": report.gaps,
    }, indent=2))
    return 0 if report.status != "failed" else 1


def _cmd_query(args) -> int:
    settings = load_settings(Path(args.config))
    store = Store(settings.storage_path)
    try:
        if args.kind == "heat":
            from meridian.derive.heat import rank_heat
            from meridian.pipeline.run import _heats_from_cache
            rows = [row for row in rank_heat(_heats_from_cache(store)) if row.qualified]
            for row in rows[: args.limit]:
                flags = ",".join(row.flags) if row.flags else "-"
                print(f"{row.symbol}\t{row.score}\t{row.coverage}\t{flags}")
        else:
            for row in store.enrolments():
                print(f"{row['asset_key']}\t{row['role']}\t{row['reason']}")
    finally:
        store.close()
    return 0


def _cmd_review(args) -> int:
    settings = load_settings(Path(args.config))
    store = Store(settings.storage_path)
    try:
        if args.action == "decide" and not args.card:
            raise SystemExit("review decide requires --card")
        if args.action == "list":
            after_priority = None if args.after is None else int(args.after.split(":", 1)[0])
            after_id = None if args.after is None else args.after.split(":", 1)[1]
            for card in store.cards(state=args.state, after_priority=after_priority, after_id=after_id, limit=args.limit):
                print(f"{card['priority']}:{card['card_id']}\t{card['state']}\t{card['title']}")
        else:
            store.set_card_state(args.card, args.state, args.note or "", datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
            print(args.card)
    finally:
        store.close()
    return 0


def _cmd_check(args) -> int:
    store = Store(Path(args.db))
    try:
        verdict = accept(Path(args.snapshot), store, datetime.now(timezone.utc))
    finally:
        store.close()
    print(json.dumps({"ok": verdict.ok, "blockers": verdict.blockers, "warnings": verdict.warnings}, indent=2))
    return 0 if verdict.ok else 1


def _cmd_sample(args) -> int:
    dump_jsonl(Path(args.out))
    print(args.out)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="meridian", description="Local-first crypto market evidence pipeline")
    parser.add_argument("--version", action="version", version=__version__)
    sub = parser.add_subparsers(dest="command", required=True)

    demo = sub.add_parser("demo", help="run the synthetic sample twice and write a briefing")
    demo.add_argument("--out", default="var/demo", type=Path)
    demo.set_defaults(func=lambda args: _print_demo(run_demo(args.out)))

    run = sub.add_parser("run", help="ingest the sample or a JSONL fixture from a config file")
    run.add_argument("--config", default="config/example.toml", type=Path)
    run.set_defaults(func=_cmd_run)

    query = sub.add_parser("query", help="print qualified heat or cohort rows")
    query.add_argument("kind", choices=("heat", "cohort"))
    query.add_argument("--config", default="config/example.toml", type=Path)
    query.add_argument("--limit", type=int, default=20)
    query.set_defaults(func=_cmd_query)

    review = sub.add_parser("review", help="list or decide inbox cards")
    review.add_argument("action", choices=("list", "decide"))
    review.add_argument("--config", default="config/example.toml", type=Path)
    review.add_argument("--state", default="inbox")
    review.add_argument("--after", help="priority:card_id cursor from a previous list row")
    review.add_argument("--limit", type=int, default=20)
    review.add_argument("--card")
    review.add_argument("--note", default="")
    review.set_defaults(func=_cmd_review)

    check = sub.add_parser("check", help="accept a sealed snapshot against a store")
    check.add_argument("snapshot", type=Path)
    check.add_argument("--db", required=True, type=Path)
    check.set_defaults(func=_cmd_check)

    sample = sub.add_parser("sample", help="write the synthetic world as JSONL")
    sample.add_argument("--out", default="samples/world.jsonl", type=Path)
    sample.set_defaults(func=_cmd_sample)

    bench = sub.add_parser("bench", help="measure batch storage against per-file and per-row layouts")
    bench.add_argument("--n", type=int, default=8000)
    bench.add_argument("--assets", type=int, default=400)
    bench.add_argument("--repeats", type=int, default=3)
    bench.add_argument("--out", type=Path)
    bench.set_defaults(func=lambda args: _cmd_bench(args))
    return parser


def _cmd_bench(args) -> int:
    from meridian.bench import run_bench
    result = run_bench(args.n, args.assets, args.repeats)
    text = json.dumps(result, indent=2)
    print(text)
    if args.out is not None:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text + "\n", encoding="utf-8")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return args.func(args)
