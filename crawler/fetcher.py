import logging
import time
from typing import Callable, Optional
from urllib.parse import urljoin

import requests

from config import CrawlerConfig


class FetchError(RuntimeError):
    pass


class HTTPFetcher:
    def __init__(self, config: CrawlerConfig, logger: Optional[logging.Logger] = None) -> None:
        self.config = config
        self.logger = logger or logging.getLogger(__name__)
        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": config.user_agent,
            "Accept": config.accept_header,
        })

    def _get(self, url: str, request_guard: Optional[Callable[[str], None]] = None) -> requests.Response:
        current_url = url
        redirects = 0
        for attempt in range(1, self.config.max_retries + 1):
            try:
                while True:
                    if request_guard:
                        request_guard(current_url)
                    response = self.session.get(
                        current_url,
                        timeout=self.config.timeout_seconds,
                        allow_redirects=False,
                    )
                    if response.is_redirect or response.is_permanent_redirect:
                        location = response.headers.get("Location")
                        if not location:
                            raise FetchError(f"Redirect without Location header for {current_url}")
                        redirects += 1
                        if redirects > self.config.max_redirects:
                            raise FetchError(f"Too many redirects for {url}")
                        current_url = urljoin(current_url, location)
                        continue
                    break
                if response.status_code == 429:
                    self.logger.error("HTTP 429 received for %s; stopping this request", current_url)
                    raise FetchError("HTTP 429 rate limit received")
                response.raise_for_status()
                self.logger.info("Downloaded %s (%d bytes)", current_url, len(response.content))
                return response
            except requests.RequestException as exc:
                status_code = getattr(exc.response, "status_code", None)
                retryable = (
                    isinstance(exc, (requests.Timeout, requests.ConnectionError))
                    or status_code is not None and 500 <= status_code <= 599
                )
                if not retryable or attempt == self.config.max_retries:
                    self.logger.error("Request failed for %s: %s", url, exc)
                    raise FetchError(str(exc)) from exc
                delay = self.config.backoff_factor ** (attempt - 1)
                self.logger.warning("Temporary request failure for %s; retry %d/%d in %.1fs", url, attempt, self.config.max_retries, delay)
                time.sleep(delay)
        raise FetchError(f"Unable to fetch {url}")

    def fetch(self, url: str, request_guard: Optional[Callable[[str], None]] = None) -> str:
        return self._get(url, request_guard).text

    def fetch_bytes(self, url: str, request_guard: Optional[Callable[[str], None]] = None) -> bytes:
        return self._get(url, request_guard).content
