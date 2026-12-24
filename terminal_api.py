"""Local terminal endpoints backed by the repository's NEPSE provider."""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable

from fastapi import APIRouter, HTTPException, Query

from terminal_data import (
    normalize_companies,
    normalize_history,
    normalize_indices,
    normalize_quotes,
    normalize_summary,
)
from validator import validate_stock_symbol

logger = logging.getLogger(__name__)

PROVIDER = "NEPSE unofficial API"
_cache: dict[str, tuple[float, str, Any]] = {}


def create_terminal_router(provider: Any) -> APIRouter:
    router = APIRouter(prefix="/terminal", tags=["local terminal"])

    async def fetch(key: str, request: Callable[[], Awaitable[Any]], ttl: int) -> dict[str, Any]:
        now = time.monotonic()
        cached = _cache.get(key)
        if cached and cached[0] > now:
            return {"data": cached[2], "retrieved_at": cached[1], "stale": False}
        try:
            payload = await asyncio.wait_for(request(), timeout=15)
        except Exception as error:
            logger.warning("NEPSE terminal request %s failed: %s", key, error)
            if cached:
                return {"data": cached[2], "retrieved_at": cached[1], "stale": True}
            raise HTTPException(
                status_code=502,
                detail={
                    "provider": PROVIDER,
                    "message": f"Market data is unavailable: {error}",
                },
            ) from error
        retrieved_at = datetime.now(timezone.utc).isoformat()
        _cache[key] = (now + ttl, retrieved_at, payload)
        return {"data": payload, "retrieved_at": retrieved_at, "stale": False}

    def valid_symbol(symbol: str) -> str:
        result = validate_stock_symbol(symbol)
        if not result["valid"]:
            raise HTTPException(status_code=404, detail=result["error"])
        return result["symbol"]

    @router.get("/health")
    async def terminal_health() -> dict[str, str]:
        return {"status": "ready", "provider": PROVIDER}

    @router.get("/market")
    async def market_snapshot() -> dict[str, Any]:
        requests = {
            "summary": (provider.getSummary, 20),
            "indices": (provider.getNepseIndex, 20),
        }
        result: dict[str, Any] = {
            "provider": PROVIDER,
            "classification": "provider_snapshot",
            "summary": [],
            "indices": [],
            "retrieved_at": datetime.now(timezone.utc).isoformat(),
            "stale": False,
            "errors": [],
        }
        responses = await asyncio.gather(
            *(
                fetch(f"market:{name}", request, ttl)
                for name, (request, ttl) in requests.items()
            ),
            return_exceptions=True,
        )
        for (name, _), response in zip(requests.items(), responses):
            if isinstance(response, BaseException):
                if not isinstance(response, HTTPException):
                    raise response
                detail = response.detail
                message = detail.get("message", str(detail)) if isinstance(detail, dict) else str(detail)
                result["errors"].append({"section": name, "message": message})
                continue
            result["stale"] = result["stale"] or response["stale"]
            result["retrieved_at"] = min(result["retrieved_at"], response["retrieved_at"])
            result[name] = (
                normalize_summary(response["data"])
                if name == "summary"
                else normalize_indices(response["data"])
            )
        if len(result["errors"]) == len(requests):
            raise HTTPException(
                status_code=502,
                detail={"provider": PROVIDER, "message": "Market summary and index data are unavailable."},
            )
        return result

    @router.get("/symbols")
    async def search_symbols(q: str = Query(default="", max_length=60)) -> dict[str, Any]:
        response = await fetch("symbols", provider.getCompanyList, 900)
        companies = normalize_companies(response["data"])
        query = q.strip().casefold()
        matches = [
            company
            for company in companies
            if not query
            or query in company["symbol"].casefold()
            or query in company["name"].casefold()
        ][:20]
        return {
            "provider": PROVIDER,
            "retrieved_at": response["retrieved_at"],
            "stale": response["stale"],
            "results": matches,
        }

    @router.get("/quotes")
    async def get_quotes(symbols: str = Query(..., min_length=1, max_length=300)) -> dict[str, Any]:
        requested = list(dict.fromkeys(valid_symbol(value.strip()) for value in symbols.split(",") if value.strip()))
        if not requested or len(requested) > 30:
            raise HTTPException(status_code=422, detail="Provide between 1 and 30 valid symbols.")
        response = await fetch("quotes", provider.getPriceVolume, 15)
        by_symbol = {quote["symbol"]: quote for quote in normalize_quotes(response["data"])}
        return {
            "provider": PROVIDER,
            "retrieved_at": response["retrieved_at"],
            "stale": response["stale"],
            "quotes": [by_symbol[symbol] for symbol in requested if symbol in by_symbol],
            "unavailable_symbols": [symbol for symbol in requested if symbol not in by_symbol],
        }

    @router.get("/history/{symbol}")
    async def get_history(symbol: str) -> dict[str, Any]:
        symbol = valid_symbol(symbol)
        response = await fetch(
            f"history:{symbol}",
            lambda: provider.getCompanyPriceVolumeHistory(symbol),
            3600,
        )
        return {
            "symbol": symbol,
            "provider": PROVIDER,
            "classification": "historical",
            "retrieved_at": response["retrieved_at"],
            "stale": response["stale"],
            "observations": normalize_history(response["data"]),
        }

    return router
