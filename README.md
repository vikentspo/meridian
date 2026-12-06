# 子午线 Meridian

子午线（Meridian）是一套可在本地离线运行的加密市场证据流水线。它把行情、社媒提及、链上流水和笔记收成带缺口说明的简报：缺测保持未知，不把未知写成零。仓库只含合成样本和占位配置，不含真实密钥、账户或持仓。屏幕上的分数是筛查证据，不是预测，也不是交易指令。

Meridian is a local-first pipeline for crypto market evidence. It collects listings, social mentions, wallet flows, and notes, then screens them into a briefing a reviewer can check offline. Missing measurements stay unknown. The sample data is synthetic. Scores are screening evidence, not a forecast and not a trade instruction.

## Run it

Python 3.11 or newer. No third-party packages.

```bash
python3 -m venv .venv
.venv/bin/pip install -e .
meridian demo
```

Without an install:

```bash
PYTHONPATH=src python3 -m meridian demo
PYTHONPATH=src python3 -m unittest discover -s tests -v
```

`meridian demo` loads the built-in sample, runs the pipeline twice, and writes:

- `var/demo/briefing.html` — open this in a browser
- `var/demo/briefing.md`
- `var/demo/meridian.sqlite` (rows and raw payloads) and `var/demo/snapshots/`

The second pass inserts nothing new. That is the incremental cursor doing its job.

Docker, if you have it:

```bash
docker compose run --rm meridian
```

The briefing is written to `var/docker-demo/`.

Other commands:

```bash
meridian run --config config/example.toml
meridian query heat --limit 8
meridian query cohort
meridian review list
meridian review decide --card CARD_ID --state accepted --note "checked"
meridian check var/demo/snapshots/demo-incremental.json --db var/demo/meridian.sqlite
meridian sample --out samples/world.jsonl
make test
make bench
```

`config/example.toml` is safe to publish. The optional HTTP source reads `MERIDIAN_MARKET_TOKEN` from the environment and stays off unless `http.enabled` is true. A missing token records `missing_credential` and does not invent an empty market.

To feed your own rows, set `sample = false` and `fixture_path` to a JSONL file in the shape of `samples/world.jsonl`.

## What the system does

One run moves through six stages: **ingest → screen → label → heat → handoff → seal**.

```mermaid
flowchart LR
  sources[Sources] --> queue[Bounded page queue]
  queue --> writer[Single writer]
  writer --> obs[(Observations)]
  writer --> latest[(Latest listing)]
  writer --> payloads[(Payload bytes)]
  obs --> screen[Enrolment]
  latest --> heat[Heat cache]
  screen --> labels[Three-state labels]
  heat --> cards[Review cards]
  labels --> cards
  cards --> seal[Sealed snapshot]
```

Sources are read-only adapters. The demo uses an in-memory fixture. A fetch thread per source pulls pages under a worker cap and a request budget. Pages sit on a bounded queue; when the queue is full, fetchers wait. One writer thread commits each page and advances that source's cursor in the same transaction. A failed page rolls back and later pages are not applied.

After ingest:

- **Screen** rebuilds a reading list from evidence inside a trailing window. A name can enter or leave on the next run.
- **Label** compares how many listings fell in the data clock's ISO week with the previous ISO week.
- **Heat** adds points for a shorter trailing window. The row is cached.
- **Handoff** upserts review cards with stable ids. Accepting a card survives the next run. The inbox is read with a keyset cursor (`priority:card_id`), not with page offsets.
- **Seal** writes a canonical JSON snapshot and a sha256 sidecar. `meridian check` recomputes the hash of the sealed id prefix and checks every payload in that prefix against its digest.

A run is `complete`, `partial`, or `failed`. Gaps (budget, deadline, auth, retries, a source that is not ready) are listed. A stage that never starts is named `not_started_deadline` or `not_started_write_failure`. A failed write does not seal.

## Storage

SQLite (WAL, `synchronous=NORMAL`) holds normalized rows and the raw payload bytes. Payloads are keyed by sha256. Identical payloads are stored once, inside the database, so a run does not create one file per observation.

The latest listing per asset is maintained when a row is inserted. Heat reads that row plus listings, notes, and wallet events inside its own trailing window. A later run recomputes heat only for assets touched since the cache was built, and only when the data clock and the notes-coverage flag are unchanged. Otherwise it recomputes the board.

Point-in-time fields on the latest row come from the newest reading, including an explicit empty reading. The high-water market cap is the max of known caps and is not cleared by an older print or by a later reading that omitted the field.

Cursors are forward-only strings. A cursor that moves backwards aborts the page.

Request spend is a per-run ceiling and a durable daily ledger. Each attempt, including a retry, reserves one unit. The ledger updates in the same transaction as a successful page. Auth failures and exhausted retries are recorded and not treated as an empty result.

## Screening, heat, and labels

The data clock is the latest observation time. Each run rebuilds the reading list from the trailing 21 days ending at that clock. A name can enter or leave on the next run. Only assets with a listing in that window are considered.

A candidate needs at least 3 of these 4 evidence types inside the window: a listing, a mention, a wallet event, and a news item whose project key equals the symbol. Candidates are ordered by how many types they have, then by the newest listing, then by asset id. The first 7 are `listed`. Further candidates are `list_overflow`. A listing with fewer than 3 types stays off the list as `thin_packet`, with the reason `types_1` or `types_2`.

Heat uses a shorter window, the trailing 10 days. The score is the **sum** of measured point values, on a 0–100 scale. A missing input adds nothing and stays unknown. A confirmed absence adds zero. No measured pieces means no score.

| Component | Points |
| --- | --- |
| `listing_points` | 45 when the newest listing in the window is within 36 hours, otherwise 20 when any listing falls in the window |
| `note_points` | 35 when a news row's project key matches the symbol, otherwise 0 when the news lane finished |
| `flow_points` | 20 when the window has both a buy and a sell, 8 when it has only one side |

A row is **qualified** when a listing falls inside the 10-day window. `note_unknown` and `flow_unknown` stay visible. They do not by themselves remove a row. No wallet rows in the window is `flow_unknown`, not a one-sided reading. A listing inside the 21-day reading window but outside the 10-day heat window can sit on the reading list and still be held off the heat board.

Labels are written only for `listed` names. `week_pace` counts listings in the ISO week that contains the data clock, and listings in the previous ISO week:

| Outcome | When |
| --- | --- |
| `busier` | This week has more listings than last week, and last week had at least one |
| `quieter` | This week has fewer listings than last week |
| `started` | Last week had none and this week has at least one |
| `level` | Both weeks have the same count, and that count is at least one |
| `unknown` | Neither week has a listing |

These rules are a screening contract for this sample. They are not a fitted trading model, and the sample was built so the boundaries are easy to see.

Wallet rows are activity counts. "Concentrated" means one asset is at least 80% of four or more events. That is not a profit figure.

## Layout

```
src/meridian/
  cli.py            demo, run, query, review, check, bench
  synthetic.py      fixed sample world
  config.py
  storage/          SQLite schema, batched writes, digest-keyed payloads
  ingest/           budgets, retries, bounded queue, fixture and HTTP sources
  derive/           reading list, labels, heat, review cards
  pipeline/         stage machine and snapshot seal
  briefing/         markdown and one-file HTML
  ops/accept.py     snapshot checks
  bench.py          storage microbenchmark
config/example.toml
samples/world.jsonl
tests/
```

## Performance

The hot path is "persist N listings and resolve the latest listing per asset." `make bench` compares three layouts on this machine and writes `docs/bench-result.json`. The method, hardware, and the numbers from the run that produced this repository are in [docs/PERFORMANCE.md](docs/PERFORMANCE.md). Re-run the command before quoting them. The ratio there is that microbenchmark only.

What the design changes, regardless of the ratio:

- one transaction per batch instead of one commit or one file per row
- a maintained latest-listing row instead of scanning listing history
- heat recomputed for touched assets when the data clock has not moved
- payload bytes in the same database, keyed by digest, instead of one file per observation
- keyset review pages, so removing a card does not renumber the rest
- cursors and ledgers updated in the same transaction as the rows they acknowledge

## Sample

`src/meridian/synthetic.py` is the source of the demo. Asset ids look like `ethereum:sample:nwrd`. Wallet ids look like `sample:wallet:desk-1`. Nothing in the sample is a live address. `samples/world.jsonl` is the same world exported as JSONL.

The label clock inside the demo is fixed at `2026-12-06T12:00:00Z`, so the briefing does not change when the wall clock does. The snapshot's `sealed_at` is the wall clock of the process that wrote it.

## Publishing checklist

Before this tree is made public, search it for tokens, live addresses, account ids, and hostnames. `tests/test_public_surface.py` fails if a tracked text file contains a common token prefix or a 40-nibble hex address. Example config uses `example.invalid` and `MERIDIAN_MARKET_TOKEN`. `var/` is gitignored because it holds local databases.
