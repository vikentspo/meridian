"""Fetch pages concurrently, write them on one thread, and block producers when the writer falls behind."""

from __future__ import annotations

from dataclasses import dataclass, field
import queue
import threading

from meridian.errors import FatalRequest, Retryable
from meridian.ingest.budget import Budget
from meridian.ingest.retry import RetryPolicy
from meridian.models import Page
from meridian.storage.db import Store
from meridian.util import iso


class _End:
    def __init__(self, source: str, completed: bool):
        self.source = source
        self.completed = completed


@dataclass
class _PageMsg:
    source: str
    lane: str
    page: Page
    spent: int


@dataclass
class _GapMsg:
    source: str
    code: str
    detail: str
    spent: int


@dataclass
class _ErrorMsg:
    exc: BaseException


@dataclass
class SourceReport:
    source: str
    completed: bool
    pages: int = 0
    inserted: int = 0
    spent: int = 0
    gaps: list[dict] = field(default_factory=list)
    touched: set[str] = field(default_factory=set)


@dataclass
class IngestReport:
    sources: dict[str, SourceReport]
    inserted: int
    touched: set[str]
    failed: bool
    error: str | None = None

    @property
    def gaps(self) -> list[dict]:
        rows = []
        for report in self.sources.values():
            rows.extend(report.gaps)
        return rows


def run_ingest(
    store: Store,
    sources: list,
    budget: Budget,
    *,
    day: str,
    at,
    policy: RetryPolicy,
    queue_size: int = 2,
    workers: int = 4,
    sleep=None,
    jitter=None,
    writer_gate: threading.Event | None = None,
    stop_event: threading.Event | None = None,
    expired=None,
) -> IngestReport:
    if sleep is None:
        import time
        sleep = time.sleep
    if jitter is None:
        jitter = lambda: 1.0  # noqa: E731 — tests pass a deterministic jitter
    positions = {source.name: store.get_cursor(source.name, source.lane) for source in sources}
    mailbox: queue.Queue = queue.Queue(maxsize=queue_size)
    stop = stop_event or threading.Event()
    reports = {
        source.name: SourceReport(source=source.name, completed=False)
        for source in sources
    }
    errors: list[BaseException] = []

    def writer() -> None:
        if writer_gate is not None:
            writer_gate.wait()
        remaining = len(sources)
        stop_writes = False
        while remaining:
            message = mailbox.get()
            if isinstance(message, _End):
                reports[message.source].completed = message.completed
                remaining -= 1
                continue
            if isinstance(message, _ErrorMsg):
                errors.append(message.exc)
                continue
            if isinstance(message, _GapMsg):
                report = reports[message.source]
                report.gaps.append({"source": message.source, "code": message.code, "detail": message.detail})
                report.spent += message.spent
                if message.spent:
                    store.add_spend_only(day, message.source, message.spent)
                continue
            if isinstance(message, _PageMsg):
                if stop_writes:
                    continue
                report = reports[message.source]
                try:
                    applied = store.apply_page(
                        message.page.records,
                        source=message.source,
                        lane=message.lane,
                        next_position=message.page.next_position,
                        day=day,
                        spent=message.spent,
                        at=iso(at),
                    )
                except Exception as exc:  # fail closed: do not apply later pages
                    stop.set()
                    stop_writes = True
                    report.gaps.append({
                        "source": message.source,
                        "code": "write_failed",
                        "detail": type(exc).__name__,
                    })
                    errors.append(exc)
                    continue
                report.pages += 1
                report.inserted += applied["inserted"]
                report.spent += message.spent
                report.touched.update(applied["touched"])

    def drive(source) -> None:
        completed = False
        try:
            if stop.is_set():
                return
            if not source.ready():
                mailbox.put(_GapMsg(source.name, "missing_credential", "source is not ready", 0))
                return
            position = positions[source.name]
            attempts_this_page = 0
            while not stop.is_set():
                if expired is not None and expired():
                    mailbox.put(_GapMsg(
                        source.name, "deadline", "stopped before the next request", attempts_this_page,
                    ))
                    return
                if not budget.try_reserve(source.name):
                    mailbox.put(_GapMsg(
                        source.name, "budget", "run or daily request cap reached", attempts_this_page,
                    ))
                    return
                attempts_this_page += 1
                try:
                    page = source.fetch(position)
                except Retryable as exc:
                    if attempts_this_page >= policy.max_attempts:
                        mailbox.put(_GapMsg(source.name, "retries_exhausted", str(exc), attempts_this_page))
                        return
                    sleep(policy.delay(attempts_this_page, jitter))
                    continue
                except FatalRequest as exc:
                    mailbox.put(_GapMsg(source.name, type(exc).__name__, str(exc), attempts_this_page))
                    return
                mailbox.put(_PageMsg(source.name, source.lane, page, attempts_this_page))
                attempts_this_page = 0
                if page.done or not page.records:
                    completed = True
                    return
                position = page.next_position
        except Exception as exc:
            mailbox.put(_ErrorMsg(exc))
        finally:
            mailbox.put(_End(source.name, completed))

    writer_thread = threading.Thread(target=writer, name="meridian-writer")
    writer_thread.start()
    semaphore = threading.Semaphore(max(1, workers))

    def guarded(source) -> None:
        with semaphore:
            drive(source)

    threads = [threading.Thread(target=guarded, args=(source,), name=f"meridian-fetch-{source.name}") for source in sources]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    writer_thread.join()

    error = errors[0] if errors else None
    touched: set[str] = set()
    inserted = 0
    for report in reports.values():
        inserted += report.inserted
        touched.update(report.touched)
    return IngestReport(
        sources=reports,
        inserted=inserted,
        touched=touched,
        failed=error is not None or any(any(gap["code"] == "write_failed" for gap in report.gaps) for report in reports.values()),
        error=None if error is None else f"{type(error).__name__}: {error}",
    )
