# Storage microbenchmark

This is one measurement of the persist-and-resolve path. It is not a claim about an end-to-end collector, and it is not a comparison against any other product.

## Method

`make bench` runs `python3 -m meridian bench --n 8000 --assets 400 --repeats 3`. Each repeat builds 8,000 listing records spread across 400 assets. The reported time is the median of the three repeats.

Three layouts:

| Arm | What it does |
| --- | --- |
| `json_files` | One JSON file per listing, then a directory scan that folds the latest listing per asset in Python. Writes are not fsynced. |
| `sqlite_row` | One SQLite transaction per listing. The payload bytes are stored in the same database. After the write, the arm reads `asset_latest`, and also times a full scan of the listing table. |
| `sqlite_batch` | The same database, committed 200 listings at a time. Same two reads. |

SQLite uses WAL and `synchronous=NORMAL`. The database file is deleted before every SQLite repeat. The JSON directory is deleted before every JSON repeat.

The checked-in result is `docs/bench-result.json`, from the run below. Re-run `make bench` before quoting the numbers. They move with the machine.

## Hardware

Recorded by the benchmark process. No hostname is included.

- Python 3.12.3
- Linux 6.12.115+, x86_64, glibc 2.39
- CPU: Intel(R) Xeon(R) Processor, 4 logical CPUs
- MemTotal: 16,387,320 kB

## Result

Seconds, median of 3 repeats. 8,000 listings, 400 assets.

| Arm | Write | Read latest | Rescan all listing rows | Directory scan |
| --- | --- | --- | --- | --- |
| JSON files | 0.261 |  |  | 0.096 |
| SQLite, one commit per row | 1.027 | 0.0014 | 0.032 |  |
| SQLite, 200 rows per commit | 0.432 | 0.0015 | 0.032 |  |

Derived from those medians:

- A 200-row commit wrote the batch about 2.4× faster than one commit per row (1.027 s vs 0.432 s). The batch arm inserted about 18,500 rows per second.
- Reading `asset_latest` was about 21× faster than rescanning the listing table (0.0015 s vs 0.032 s), and about 63× faster than scanning the 8,000 JSON files (0.0015 s vs 0.096 s).
- Adding the write to the matching read, the unfsynced JSON layout was faster than the batched SQLite layout on this size: 0.357 s versus 0.433 s. `json_over_batch_write_plus_read` in the JSON result is 0.82, which is the JSON total divided by the batched SQLite total. The JSON arm is doing less durable work.

The read result is why the latest-listing row exists. The write result is why commits are batched, and why the numbers are not a blanket speedup. `synchronous=NORMAL` still syncs; the JSON files in this comparison do not.
