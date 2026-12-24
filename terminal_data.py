"""Normalize NEPSE provider payloads for the local terminal UI."""

from __future__ import annotations

from datetime import date
import math
from typing import Any


def _number(value: Any) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def normalize_companies(records: Any) -> list[dict[str, str]]:
    if not isinstance(records, list):
        return []
    companies = []
    for record in records:
        if not isinstance(record, dict):
            continue
        symbol = record.get("symbol")
        if not isinstance(symbol, str) or not symbol.strip():
            continue
        companies.append(
            {
                "symbol": symbol.strip().upper(),
                "name": str(record.get("securityName") or record.get("companyName") or symbol).strip(),
                "sector": str(record.get("sectorName") or "").strip(),
            }
        )
    return sorted(companies, key=lambda company: company["symbol"])


def normalize_quotes(records: Any) -> list[dict[str, Any]]:
    if not isinstance(records, list):
        return []
    quotes = []
    for record in records:
        if not isinstance(record, dict):
            continue
        symbol = record.get("symbol")
        price = _number(record.get("lastTradedPrice") or record.get("ltp"))
        if not isinstance(symbol, str) or price is None:
            continue
        previous_close = _number(record.get("previousClose"))
        change_percent = _number(record.get("percentageChange"))
        if change_percent is None and previous_close:
            change_percent = (price - previous_close) / previous_close * 100
        quotes.append(
            {
                "symbol": symbol.strip().upper(),
                "name": str(record.get("securityName") or record.get("companyName") or symbol).strip(),
                "price": price,
                "change_percent": change_percent,
                "previous_close": previous_close,
                "volume": _number(record.get("totalTradeQuantity") or record.get("totalTradedQuantity")),
                "as_of": record.get("lastUpdatedDateTime"),
            }
        )
    return quotes


def normalize_history(records: Any) -> list[dict[str, Any]]:
    """Return dated close observations; missing prices are never synthesized."""
    if isinstance(records, dict):
        records = records.get("content") or records.get("results") or []
    if not isinstance(records, list):
        return []

    observations = []
    for record in records:
        if not isinstance(record, dict):
            continue
        raw_date = record.get("businessDate") or record.get("date") or record.get("time")
        close = _number(record.get("closePrice") or record.get("closingPrice") or record.get("close"))
        if not isinstance(raw_date, str) or close is None:
            continue
        try:
            day = date.fromisoformat(raw_date[:10]).isoformat()
        except ValueError:
            continue
        observations.append(
            {
                "time": day,
                "value": close,
                "high": _number(record.get("highPrice") or record.get("high")),
                "low": _number(record.get("lowPrice") or record.get("low")),
                "volume": _number(record.get("totalTradedQuantity") or record.get("volume")),
            }
        )
    return sorted(observations, key=lambda observation: observation["time"])


def normalize_summary(records: Any) -> list[dict[str, Any]]:
    if isinstance(records, dict):
        return [{"label": str(label), "value": value} for label, value in records.items()]
    if not isinstance(records, list):
        return []
    return [
        {"label": str(record["detail"]), "value": record.get("value")}
        for record in records
        if isinstance(record, dict) and record.get("detail") is not None
    ]


def normalize_indices(records: Any) -> list[dict[str, Any]]:
    if isinstance(records, dict):
        records = list(records.values())
    if not isinstance(records, list):
        return []
    indices = []
    for record in records:
        if not isinstance(record, dict):
            continue
        name = record.get("index") or record.get("indexName") or record.get("name")
        if not name:
            continue
        indices.append(
            {
                "name": str(name),
                "value": _number(record.get("close") or record.get("currentValue")),
                "change_percent": _number(record.get("percentageChange")),
            }
        )
    return indices
