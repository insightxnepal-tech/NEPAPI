"""Bounded, TLS-verified adapter for terminal market-data requests."""

from __future__ import annotations

import asyncio

import httpx
from nepse import AsyncNepse
from nepse.Errors import NepseTokenExpired
from nepse.TokenUtils import AsyncTokenManager


class TerminalAsyncTokenManager(AsyncTokenManager):
    def __init__(self, nepse: AsyncNepse) -> None:
        super().__init__(nepse)
        self._update_lock = asyncio.Lock()

    async def _setToken(self) -> None:
        async with self._update_lock:
            if self.isTokenValid():
                return
            self.update_started.set()
            self.update_completed.clear()
            try:
                json_response = await self._getTokenHttpRequest()
                (
                    self.access_token,
                    self.refresh_token,
                    self.token_time_stamp,
                    self.salts,
                ) = self._getValidTokenFromJSON(json_response)
            finally:
                self.update_completed.set()
                self.update_started.clear()


class TerminalNepseProvider(AsyncNepse):
    def __init__(self) -> None:
        super().__init__()
        self.token_manager = TerminalAsyncTokenManager(self)

    def init_client(self, tls_verify: bool) -> None:
        self.client = httpx.AsyncClient(
            verify=tls_verify,
            http2=False,
            timeout=httpx.Timeout(6.0, connect=2.0),
        )

    async def requestGETAPI(self, url: str, include_authorization_headers: bool = True):
        token_refreshed = False
        for attempt in range(3):
            try:
                response = await self.client.get(
                    self.get_full_url(api_url=url),
                    headers=(
                        await self.getAuthorizationHeaders()
                        if include_authorization_headers
                        else self.headers
                    ),
                )
                return self.handle_response(response)
            except NepseTokenExpired:
                if not include_authorization_headers:
                    raise
                if token_refreshed:
                    raise
                await self.token_manager.update()
                token_refreshed = True
            except httpx.TransportError:
                if attempt == 2:
                    raise
                await asyncio.sleep(0.25 * (2**attempt))
        raise RuntimeError("NEPSE request retry limit reached.")
