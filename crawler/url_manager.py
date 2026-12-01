from collections import deque
from typing import Iterable, Optional
from urllib.parse import urlsplit, urlunsplit


def normalize_url(url: str) -> str:
    parts = urlsplit(url.strip())
    scheme = parts.scheme.lower()
    hostname = (parts.hostname or "").lower()
    if not scheme or not hostname:
        raise ValueError(f"Invalid URL: {url!r}")
    port = parts.port
    netloc = hostname
    if port and not ((scheme == "http" and port == 80) or (scheme == "https" and port == 443)):
        netloc = f"{hostname}:{port}"
    path = parts.path or "/"
    return urlunsplit((scheme, netloc, path, parts.query, ""))


class URLManager:
    def __init__(self, seeds: Optional[Iterable[str]] = None) -> None:
        self.queue = deque()
        self.queued = set()
        self.visited = set()
        for seed in seeds or []:
            self.add(seed)

    def add(self, url: str) -> bool:
        normalized = normalize_url(url)
        if normalized in self.queued or normalized in self.visited:
            return False
        self.queue.append(normalized)
        self.queued.add(normalized)
        return True

    def pop(self) -> Optional[str]:
        if not self.queue:
            return None
        url = self.queue.popleft()
        self.queued.discard(url)
        self.visited.add(url)
        return url

    def __len__(self) -> int:
        return len(self.queue)
