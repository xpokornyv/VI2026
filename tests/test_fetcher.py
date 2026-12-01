import logging
import unittest
from unittest.mock import patch

import requests

from config import CrawlerConfig
from crawler.fetcher import FetchError, HTTPFetcher
from main import non_negative_float, positive_int


class FakeResponse:
    def __init__(self, status_code=200, content=b"ok", headers=None):
        self.status_code = status_code
        self.content = content
        self.text = content.decode("utf-8", errors="replace")
        self.headers = headers or {}

    @property
    def is_redirect(self):
        return 300 <= self.status_code < 304

    @property
    def is_permanent_redirect(self):
        return self.status_code in {308}

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(response=self)


class FakeSession:
    def __init__(self, outcomes):
        self.outcomes = iter(outcomes)
        self.calls = []
        self.headers = {}

    def get(self, url, **kwargs):
        self.calls.append((url, kwargs))
        outcome = next(self.outcomes)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


def fetcher_with(outcomes, retries=3):
    fetcher = HTTPFetcher(
        CrawlerConfig(max_retries=retries, backoff_factor=0, max_redirects=3),
        logging.getLogger("test-fetcher"),
    )
    fetcher.session = FakeSession(outcomes)
    return fetcher


class FetcherTests(unittest.TestCase):
    def test_permanent_404_is_not_retried(self):
        fetcher = fetcher_with([FakeResponse(404)])
        with self.assertRaises(FetchError):
            fetcher.fetch("https://example.test/missing")
        self.assertEqual(len(fetcher.session.calls), 1)

    def test_5xx_is_retried(self):
        fetcher = fetcher_with([FakeResponse(503), FakeResponse(200)])
        with patch("crawler.fetcher.time.sleep"):
            self.assertEqual(fetcher.fetch("https://example.test/retry"), "ok")
        self.assertEqual(len(fetcher.session.calls), 2)

    def test_429_stops_without_retry(self):
        fetcher = fetcher_with([FakeResponse(429), FakeResponse(200)])
        with self.assertRaises(FetchError):
            fetcher.fetch("https://example.test/rate-limited")
        self.assertEqual(len(fetcher.session.calls), 1)

    def test_redirect_destination_is_guarded(self):
        fetcher = fetcher_with([
            FakeResponse(302, headers={"Location": "/allowed"}),
            FakeResponse(200),
        ])
        checked = []

        def guard(url):
            checked.append(url)
            if url.endswith("/blocked"):
                raise PermissionError("robots disallow redirect")

        self.assertEqual(fetcher.fetch("https://example.test/start", request_guard=guard), "ok")
        self.assertEqual(checked, ["https://example.test/start", "https://example.test/allowed"])
        self.assertTrue(all(call[1]["allow_redirects"] is False for call in fetcher.session.calls))

    def test_cli_value_validation(self):
        self.assertEqual(non_negative_float("0"), 0)
        self.assertEqual(positive_int("10"), 10)
        with self.assertRaises(Exception):
            non_negative_float("-1")
        with self.assertRaises(Exception):
            positive_int("0")


if __name__ == "__main__":
    unittest.main()
