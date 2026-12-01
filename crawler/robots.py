import logging
import urllib.robotparser
from typing import Dict, List
from urllib.parse import urlsplit

import requests


class RobotsPolicy:
    """Fail-closed robots.txt checker: unavailable or invalid policies deny crawling."""

    def __init__(self, session: requests.Session, user_agent: str, timeout: float, logger: logging.Logger) -> None:
        self.session = session
        self.user_agent = user_agent
        self.timeout = timeout
        self.logger = logger
        self._parsers: Dict[str, urllib.robotparser.RobotFileParser] = {}
        self._raw_text: Dict[str, str] = {}

    def _parser_for(self, url: str) -> urllib.robotparser.RobotFileParser:
        parts = urlsplit(url)
        origin = f"{parts.scheme}://{parts.netloc}"
        if origin in self._parsers:
            return self._parsers[origin]
        robots_url = f"{origin}/robots.txt"
        try:
            response = self.session.get(
                robots_url,
                timeout=self.timeout,
                headers={"User-Agent": self.user_agent},
                allow_redirects=False,
            )
            if response.is_redirect or response.is_permanent_redirect:
                raise PermissionError(f"robots.txt redirected for {origin}")
            response.raise_for_status()
            parser = urllib.robotparser.RobotFileParser()
            parser.set_url(robots_url)
            parser.parse(response.text.splitlines())
            self._raw_text[origin] = response.text
        except (requests.RequestException, ValueError) as exc:
            self.logger.error("robots.txt unavailable for %s: %s", origin, exc)
            raise PermissionError(f"Cannot reliably interpret robots.txt for {origin}") from exc
        self._parsers[origin] = parser
        return parser

    def can_fetch(self, url: str) -> bool:
        parser = self._parser_for(url)
        allowed = parser.can_fetch(self.user_agent, url)
        if not allowed:
            self.logger.warning("robots.txt disallows crawling: %s", url)
        return allowed

    def crawl_delay(self, url: str):
        return self._parser_for(url).crawl_delay(self.user_agent)

    def policy_summary(self, url: str) -> Dict[str, object]:
        parts = urlsplit(url)
        origin = f"{parts.scheme}://{parts.netloc}"
        self._parser_for(url)
        lines = self._raw_text.get(origin, "").splitlines()
        user_agent = False
        disallow: List[str] = []
        sitemaps: List[str] = []
        crawl_delay = None
        request_rate = None
        for raw_line in lines:
            line = raw_line.split("#", 1)[0].strip()
            if not line:
                continue
            name, separator, value = line.partition(":")
            if not separator:
                continue
            name = name.strip().lower()
            value = value.strip()
            if name == "user-agent":
                user_agent = value == "*" or value.lower() in self.user_agent.lower()
            elif user_agent and name == "disallow":
                disallow.append(value)
            elif user_agent and name == "crawl-delay":
                crawl_delay = value
            elif user_agent and name == "request-rate":
                request_rate = value
            elif name == "sitemap":
                sitemaps.append(value)
        return {
            "crawl_delay": crawl_delay,
            "request_rate": request_rate,
            "disallow": disallow,
            "sitemaps": sitemaps,
        }
