import asyncio
import time
import unittest
from unittest.mock import AsyncMock, Mock, patch

import httpx

from terminal_provider import TerminalAsyncTokenManager, TerminalNepseProvider


class TerminalProviderTests(unittest.TestCase):
    def test_connection_retries_are_bounded_with_backoff(self):
        provider = TerminalNepseProvider()
        asyncio.run(provider.client.aclose())
        provider.client = Mock()
        provider.client.get = AsyncMock(
            side_effect=[
                httpx.ConnectError("offline"),
                httpx.ConnectError("offline"),
                httpx.ConnectError("offline"),
            ]
        )
        provider.headers = {}

        with patch("terminal_provider.asyncio.sleep", new_callable=AsyncMock) as sleep:
            with self.assertRaises(httpx.ConnectError):
                asyncio.run(provider.requestGETAPI("/api/example", include_authorization_headers=False))

        self.assertEqual(provider.client.get.await_count, 3)
        self.assertEqual([call.args[0] for call in sleep.await_args_list], [0.25, 0.5])

    def test_failed_token_update_releases_waiters_for_a_later_attempt(self):
        manager = TerminalAsyncTokenManager(Mock())
        manager._getTokenHttpRequest = AsyncMock(
            side_effect=[RuntimeError("offline"), {"token": "available"}]
        )
        manager._getValidTokenFromJSON = Mock(
            return_value=("access", "refresh", int(time.time()), [1, 2, 3, 4, 5])
        )

        async def update_twice():
            with self.assertRaisesRegex(RuntimeError, "offline"):
                await manager.update()
            self.assertFalse(manager.update_started.is_set())
            self.assertTrue(manager.update_completed.is_set())
            await manager.update()

        asyncio.run(update_twice())

        self.assertEqual(manager.access_token, "access")
        self.assertEqual(manager._getTokenHttpRequest.await_count, 2)
