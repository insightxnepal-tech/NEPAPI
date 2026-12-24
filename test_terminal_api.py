import unittest

from fastapi import FastAPI
from fastapi.testclient import TestClient

from terminal_api import _cache, create_terminal_router


class FakeProvider:
    async def getSummary(self):
        return [
            {"detail": "Total Turnover Rs:", "value": 1250000},
            {"detail": "Total Transactions", "value": 42},
        ]

    async def getNepseIndex(self):
        return [{"index": "NEPSE Index", "close": 2800.5, "percentageChange": 0.6}]

    async def getCompanyList(self):
        return [{"symbol": "NABIL", "securityName": "Nabil Bank", "sectorName": "Commercial Bank"}]

    async def getPriceVolume(self):
        return [
            {
                "symbol": "NABIL",
                "securityName": "Nabil Bank",
                "lastTradedPrice": 500,
                "previousClose": 490,
                "totalTradeQuantity": 300,
            }
        ]

    async def getCompanyPriceVolumeHistory(self, symbol):
        return [{"businessDate": "2025-02-01", "closePrice": 499}]


class TerminalApiTests(unittest.TestCase):
    def setUp(self):
        _cache.clear()
        app = FastAPI()
        app.include_router(create_terminal_router(FakeProvider()))
        self.client = TestClient(app)

    def tearDown(self):
        self.client.close()

    def test_search_quotes_and_history_return_provider_values(self):
        search = self.client.get("/terminal/symbols?q=nabil")
        quotes = self.client.get("/terminal/quotes?symbols=NABIL")
        history = self.client.get("/terminal/history/NABIL")

        self.assertEqual(search.status_code, 200)
        self.assertEqual(search.json()["results"][0]["symbol"], "NABIL")
        self.assertEqual(quotes.json()["quotes"][0]["price"], 500)
        self.assertEqual(quotes.json()["quotes"][0]["change_percent"], 2.0408163265306123)
        self.assertEqual(history.json()["observations"][0]["value"], 499)
        self.assertEqual(history.json()["classification"], "historical")

    def test_market_reports_summary_and_index_snapshot(self):
        response = self.client.get("/terminal/market")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["summary"][0]["value"], 1250000)
        self.assertEqual(response.json()["indices"][0]["name"], "NEPSE Index")
        self.assertFalse(response.json()["stale"])

    def test_expired_cached_market_data_is_marked_stale_on_provider_failure(self):
        _cache["market:summary"] = (0, "2025-01-01T00:00:00+00:00", [{"detail": "Cached", "value": 10}])

        class PartialFailureProvider(FakeProvider):
            async def getSummary(self):
                raise RuntimeError("upstream timeout")

        app = FastAPI()
        app.include_router(create_terminal_router(PartialFailureProvider()))
        response = TestClient(app).get("/terminal/market")

        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.json()["stale"])
        self.assertEqual(response.json()["summary"][0]["label"], "Cached")


if __name__ == "__main__":
    unittest.main()
