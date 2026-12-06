"""Optional HTTP source. Disabled unless a token is present. Tests inject the transport."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
import json
import os

from meridian.errors import classify_http_status
from meridian.models import Page, Record


@dataclass(frozen=True)
class HttpResponse:
    status: int
    body: bytes


Transport = Callable[[str, dict], HttpResponse]


@dataclass
class HttpSource:
    """One page endpoint. The server returns `{records, next, done}`."""

    name: str
    lane: str
    base_url: str
    token: str
    transport: Transport

    def ready(self) -> bool:
        return bool(self.token)

    def fetch(self, position: str | None) -> Page:
        query = "" if not position else "?after=" + position
        response = self.transport(
            self.base_url + query,
            {"Authorization": "Bearer " + self.token, "Accept": "application/json"},
        )
        if response.status != 200:
            raise classify_http_status(response.status)
        payload = json.loads(response.body.decode("utf-8"))
        records = tuple(Record.from_json(item) for item in payload.get("records", []))
        return Page(records, payload.get("next"), bool(payload.get("done", not records)))


def token_from_env(name: str) -> str:
    return os.environ.get(name, "")
