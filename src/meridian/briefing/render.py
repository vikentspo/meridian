"""Markdown and a single-file HTML briefing. Both escape untrusted sample text."""

from __future__ import annotations

from html import escape

from meridian.briefing.assemble import component_text
from meridian.derive.labels import ENDPOINTS


def _md_cell(value) -> str:
    return str(value).replace("|", "\\|").replace("\n", " ")


def render_markdown(brief: dict) -> str:
    lines = [
        f"# Meridian briefing {brief['run_id']}",
        "",
        "Screening evidence for a synthetic market. This is not a forecast and not a trade instruction.",
        "",
        f"- Status: `{brief['status']}`",
        f"- Data clock: `{brief['data_clock']}`",
        f"- Run window: `{brief['started_at']}` → `{brief['finished_at']}`",
        f"- Observations sealed: `{brief['identity']['count'] if brief.get('identity') else 0}`",
        f"- Identity root: `{brief['identity']['root'] if brief.get('identity') else ''}`",
        f"- Snapshot sha256: `{brief.get('snapshot_sha256') or ''}`",
        "",
        "## Coverage",
        "",
    ]
    if not brief["gaps"]:
        lines.append("No source gaps in this run.")
    else:
        for gap in brief["gaps"]:
            lines.append(f"- `{gap['source']}` `{gap['code']}` — {gap['detail']}")
    lines.extend(["", "## Qualified heat", ""])
    lines.append(f"{brief['qualified_count']} assets qualified. Showing {len(brief['qualified'])}.")
    lines.append("")
    lines.append("| Symbol | Score | Coverage | Cap | Liquidity | Flags | Listing |")
    lines.append("| --- | --- | --- | --- | --- | --- | --- |")
    for row in brief["qualified"]:
        flags = ", ".join(row.flags) if row.flags else "—"
        lines.append("| " + " | ".join([
            _md_cell(row.symbol),
            "—" if row.score is None else str(row.score),
            str(row.coverage),
            "—" if row.market_cap is None else str(row.market_cap),
            "—" if row.liquidity is None else str(row.liquidity),
            _md_cell(flags),
            _md_cell(row.observed_at),
        ]) + " |")
    lines.extend(["", "Held back:", ""])
    for row in brief["held_back"]:
        lines.append(f"- `{row.symbol}`: {', '.join(row.reasons) or 'unspecified'}")
    lines.extend(["", "## Cohort labels", ""])
    lines.append("Names on the reading list carry a week-over-week listing count. `unknown` means neither ISO week has a listing.")
    lines.append("")
    lines.append("| Asset | Role | Reason | " + " | ".join(ENDPOINTS) + " |")
    lines.append("| --- | --- | --- | " + " | ".join("---" for _ in ENDPOINTS) + " |")
    for row in brief["enrolments"]:
        lab = brief["labels"].get(row["asset_key"], {})
        lines.append("| " + " | ".join([
            _md_cell(row["asset_key"]),
            row["role"],
            row["reason"],
            *[lab.get(endpoint, "—") for endpoint in ENDPOINTS],
        ]) + " |")
    lines.extend(["", "## Wallet activity", ""])
    lines.append("Counts of sample flows. Concentrated means one asset is at least 80% of four or more events. This is not profit.")
    lines.append("")
    for row in brief["wallets"]:
        mark = "concentrated" if row["concentrated"] else "mixed"
        lines.append(
            f"- `{row['wallet']}` {row['events']} events, {row['buys']} buys, {row['sells']} sells, "
            f"{row['assets']} assets, top `{row['top_asset']}` ({row['top_share']}), {mark}"
        )
    lines.extend(["", "## Notes", ""])
    for item in brief["news"]:
        lines.append(f"- {item['title']} ({item['observed_at']})")
        if item["summary"]:
            lines.append(f"  {item['summary']}")
    lines.extend(["", "## Inbox", ""])
    if not brief["cards"]:
        lines.append("Inbox is empty.")
    for card in brief["cards"]:
        lines.append(f"- `{card['card_id']}` P{card['priority']} {card['title']}")
    if brief["qualified"]:
        lines.extend(["", "## Score components (first qualified row)", "", component_text(brief["qualified"][0].components)])
    lines.append("")
    return "\n".join(lines)


def render_html(brief: dict) -> str:
    gaps = "".join(
        f"<li><code>{escape(gap['source'])}</code> <code>{escape(gap['code'])}</code> {escape(gap['detail'])}</li>"
        for gap in brief["gaps"]
    ) or "<li>No source gaps in this run.</li>"
    heat_rows = []
    for row in brief["qualified"]:
        flags = ", ".join(row.flags) if row.flags else "—"
        heat_rows.append(
            "<tr>"
            f"<td>{escape(row.symbol)}<span>{escape(row.name)}</span></td>"
            f"<td class='num'>{'—' if row.score is None else escape(str(row.score))}</td>"
            f"<td class='num'>{escape(str(row.coverage))}</td>"
            f"<td class='num'>{'—' if row.market_cap is None else escape(str(row.market_cap))}</td>"
            f"<td>{escape(flags)}</td>"
            f"<td class='num'>{escape(row.observed_at)}</td>"
            "</tr>"
        )
    held = "".join(
        f"<li><strong>{escape(row.symbol)}</strong> {escape(', '.join(row.reasons))}</li>"
        for row in brief["held_back"]
    )
    cohort = []
    for row in brief["enrolments"]:
        lab = brief["labels"].get(row["asset_key"], {})
        cells = "".join(f"<td>{escape(lab.get(endpoint, '—'))}</td>" for endpoint in ENDPOINTS)
        cohort.append(
            "<tr>"
            f"<td>{escape(row['asset_key'])}</td>"
            f"<td>{escape(row['role'])}</td>"
            f"<td>{escape(row['reason'])}</td>"
            f"{cells}"
            "</tr>"
        )
    wallets = "".join(
        "<li><code>{wallet}</code> {events} events · {buys} buys · {sells} sells · {assets} assets · "
        "top <code>{top}</code> · {mark}</li>".format(
            wallet=escape(row["wallet"]),
            events=row["events"],
            buys=row["buys"],
            sells=row["sells"],
            assets=row["assets"],
            top=escape(row["top_asset"]),
            mark="concentrated flow" if row["concentrated"] else "mixed flow",
        )
        for row in brief["wallets"]
    )
    notes = "".join(
        f"<article><h3>{escape(item['title'])}</h3><p>{escape(item['summary'])}</p>"
        f"<time>{escape(item['observed_at'])}</time></article>"
        for item in brief["news"]
    )
    inbox = "".join(
        f"<li><code>{escape(card['card_id'])}</code> {escape(card['title'])}</li>"
        for card in brief["cards"]
    ) or "<li>Inbox is empty.</li>"
    identity = brief.get("identity") or {"count": 0, "root": ""}
    status = escape(str(brief["status"]))
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Meridian {escape(str(brief['run_id']))}</title>
<style>
:root {{ color-scheme: light; --ink:#1c1915; --muted:#5c564c; --line:#d9d2c5; --paper:#f6f3ec; --card:#fffdf8; --rust:#9a3412; --ok:#1f6b4a; }}
* {{ box-sizing: border-box; }}
body {{ margin:0; background:var(--paper); color:var(--ink); font:16px/1.5 "Iowan Old Style", Palatino, Georgia, serif; }}
main {{ max-width:1080px; margin:0 auto; padding:40px 24px 80px; }}
header {{ display:flex; justify-content:space-between; gap:24px; align-items:flex-end; border-bottom:1px solid var(--ink); padding-bottom:18px; }}
h1 {{ font-size:42px; line-height:1; margin:0 0 8px; font-weight:600; letter-spacing:-0.03em; }}
h2 {{ font-size:22px; margin:36px 0 12px; }}
h3 {{ margin:0 0 6px; font-size:18px; }}
p, li {{ color:var(--ink); }}
.lede {{ max-width:62ch; color:var(--muted); margin:0; }}
.pill {{ border:1px solid var(--ink); padding:4px 10px; border-radius:999px; font-family:ui-monospace, Menlo, Consolas, monospace; font-size:12px; letter-spacing:0.04em; text-transform:uppercase; }}
.pill.complete {{ color:var(--ok); border-color:var(--ok); }}
.pill.partial, .pill.failed {{ color:var(--rust); border-color:var(--rust); }}
.meta {{ display:grid; grid-template-columns:repeat(2, minmax(0, 1fr)); gap:8px 24px; margin-top:18px; font-family:ui-monospace, Menlo, Consolas, monospace; font-size:12px; color:var(--muted); }}
.meta div {{ overflow-wrap:anywhere; }}
section.gaps {{ border-left:3px solid var(--rust); padding:8px 0 8px 14px; }}
table {{ width:100%; border-collapse:collapse; background:var(--card); }}
th, td {{ text-align:left; padding:8px 10px; border-bottom:1px solid var(--line); vertical-align:top; font-size:14px; }}
th {{ font-family:ui-monospace, Menlo, Consolas, monospace; font-size:11px; letter-spacing:0.06em; text-transform:uppercase; color:var(--muted); }}
td span {{ display:block; color:var(--muted); font-size:12px; }}
.num {{ font-family:ui-monospace, Menlo, Consolas, monospace; font-variant-numeric:tabular-nums; }}
.notes {{ display:grid; grid-template-columns:1fr 1fr; gap:12px; }}
article {{ background:var(--card); border:1px solid var(--line); padding:14px 16px; }}
time {{ display:block; margin-top:8px; color:var(--muted); font-family:ui-monospace, Menlo, Consolas, monospace; font-size:12px; }}
footer {{ margin-top:40px; color:var(--muted); font-size:13px; }}
@media (max-width:800px) {{ header, .notes, .meta {{ display:block; }} h1 {{ font-size:32px; }} }}
</style>
</head>
<body>
<main>
<header>
  <div>
    <h1>Meridian</h1>
    <p class="lede">Local briefing from sealed sample evidence. Missing measurements stay unknown. This page is not a forecast and not a trade instruction.</p>
  </div>
  <div class="pill {status}">{status}</div>
</header>
<div class="meta">
  <div>run {escape(str(brief['run_id']))}</div>
  <div>data clock {escape(str(brief['data_clock']))}</div>
  <div>observations {identity['count']}</div>
  <div>root {escape(str(identity['root']))}</div>
</div>
<h2>Coverage</h2>
<section class="gaps"><ul>{gaps}</ul></section>
<h2>Qualified heat</h2>
<p>{brief['qualified_count']} qualified. {len(brief['qualified'])} shown, ordered by score.</p>
<table>
<thead><tr><th>Asset</th><th>Score</th><th>Coverage</th><th>Cap</th><th>Flags</th><th>Listing</th></tr></thead>
<tbody>{''.join(heat_rows) or '<tr><td colspan="6">No qualified assets.</td></tr>'}</tbody>
</table>
<h2>Held back</h2>
<ul>{held or '<li>None.</li>'}</ul>
<h2>Cohort labels</h2>
<p>Names on the reading list. Week pace compares listing counts in the data clock's ISO week with the previous ISO week. <code>unknown</code> means neither week has a listing.</p>
<table>
<thead><tr><th>Asset</th><th>Role</th><th>Reason</th>{''.join(f'<th>{escape(name.replace("_", " ").title())}</th>' for name in ENDPOINTS)}</tr></thead>
<tbody>{''.join(cohort)}</tbody>
</table>
<h2>Wallet activity</h2>
<p>Sample flows only. Concentration is a mix statistic, not a profit number.</p>
<ul>{wallets}</ul>
<h2>Notes</h2>
<div class="notes">{notes}</div>
<h2>Review inbox</h2>
<ul>{inbox}</ul>
<footer>Snapshot {escape(str(brief.get('snapshot_sha256') or ''))}. Unmatched mentions: {brief['unmatched_mentions']}.</footer>
</main>
</body>
</html>
"""
