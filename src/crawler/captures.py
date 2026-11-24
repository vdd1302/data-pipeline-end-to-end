"""What one browser capture returns to the pipeline (frozen records, no behaviour)."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True)
class ListingCapture:
    page_url: str
    page_html: str
    items: list[dict]
    captured_at: datetime
    rejected_cards: tuple[dict, ...] = ()
    http_status: int | None = None


@dataclass(frozen=True)
class DetailCapture:
    job_url: str
    detail_html: str
    parsed: dict
    captured_at: datetime
    http_status: int | None = None
