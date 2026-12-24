import unittest

from terminal_data import normalize_companies, normalize_history, normalize_quotes


class TerminalDataTests(unittest.TestCase):
    def test_history_is_sorted_and_invalid_or_missing_prices_are_excluded(self):
        rows = [
            {"businessDate": "2025-02-02", "closePrice": "103.5", "totalTradedQuantity": 50},
            {"businessDate": "2025-02-01", "closePrice": 101},
            {"businessDate": "not-a-date", "closePrice": 99},
            {"businessDate": "2025-02-03"},
        ]

        self.assertEqual(
            normalize_history(rows),
            [
                {"time": "2025-02-01", "value": 101.0, "high": None, "low": None, "volume": None},
                {"time": "2025-02-02", "value": 103.5, "high": None, "low": None, "volume": 50.0},
            ],
        )

    def test_quotes_compute_change_only_when_previous_close_is_available(self):
        quotes = normalize_quotes(
            [
                {"symbol": "nabil", "lastTradedPrice": 110, "previousClose": 100},
                {"symbol": "TEST", "lastTradedPrice": 8},
                {"symbol": "INVALID", "lastTradedPrice": "NaN"},
            ]
        )

        self.assertEqual(quotes[0]["change_percent"], 10.0)
        self.assertIsNone(quotes[1]["change_percent"])
        self.assertEqual([quote["symbol"] for quote in quotes], ["NABIL", "TEST"])

    def test_company_search_data_requires_a_real_symbol(self):
        self.assertEqual(
            normalize_companies(
                [
                    {"symbol": "nabil", "securityName": "Nabil Bank"},
                    {"securityName": "Missing symbol"},
                ]
            ),
            [{"symbol": "NABIL", "name": "Nabil Bank", "sector": ""}],
        )


if __name__ == "__main__":
    unittest.main()
