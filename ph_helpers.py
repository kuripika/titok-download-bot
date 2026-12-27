"""PornHub extraction helpers for bot.py.

Provides browser impersonation (via curl-cffi, when available),
age-verification cookies, retries with backoff, and alternate-host
fallback for cases such as HTTP 410 from a hosting egress IP.
"""

import re
import time
import urllib.parse

_last_error = None


def impersonate_target(log):
    """Return a Chrome impersonation target, or None if unavailable."""
    try:
        from yt_dlp.networking.impersonate import ImpersonateTarget

        return ImpersonateTarget.from_str("chrome")
    except Exception as exc:
        log.warning("PornHub impersonation unavailable: %s", exc)
        return None


def headers(user_agent):
    return {
        "User-Agent": user_agent,
        "Referer": "https://www.pornhub.com/",
        "Cookie": "age_verified=1; platform=pc",
    }


def variants(url):
    """Original URL first, then pornhub.com and www.pornhub.org hosts."""
    parsed = urllib.parse.urlparse(url)
    result = []
    for host in (parsed.hostname, "pornhub.com", "www.pornhub.org"):
        if not host:
            continue
        candidate = urllib.parse.urlunparse(parsed._replace(netloc=host))
        if candidate not in result:
            result.append(candidate)
    return result or [url]


def reason(exc):
    match = re.search(r"HTTP(?: Error)?\s+(\d{3})", str(exc))
    return f"HTTP {match.group(1)}" if match else type(exc).__name__


def last_error():
    return _last_error


def last_reason():
    return reason(_last_error) if _last_error is not None else "unknown"


class RetryingYoutubeDL:
    """Drop-in wrapper: 3 tries on the original host, then alternates."""

    def __init__(self, yt_dlp, log, opts):
        self.yt_dlp = yt_dlp
        self.log = log
        self.opts = opts

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def extract_info(self, url, download=True):
        global _last_error
        hosts = variants(url)
        attempts = [hosts[0]] * 3 + hosts[1:]
        last = None
        for index, candidate in enumerate(attempts):
            try:
                with self.yt_dlp.YoutubeDL(dict(self.opts)) as ydl:
                    info = ydl.extract_info(candidate, download=download)
                _last_error = None
                return info
            except Exception as exc:
                last = exc
                _last_error = exc
                self.log.warning(
                    "PornHub extraction attempt %s/%s host=%s failed: %s",
                    index + 1,
                    len(attempts),
                    urllib.parse.urlparse(candidate).hostname,
                    exc,
                )
                if index + 1 < len(attempts):
                    time.sleep(min(2 ** index, 8))
        self.log.error("PornHub extraction failed after retries: %s", last)
        raise last
