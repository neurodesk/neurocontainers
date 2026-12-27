from __future__ import annotations

import hashlib
import http.client
import ipaddress
import os
import re
import shutil
import socket
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

from .http_challenge import PREFIX_SIZE, AntiBotChallenge, reject_challenge

DEFAULT_USER_AGENT = (
    "NeuroContainers-builder (+https://github.com/neurodesk/neurocontainers)"
)
DEFAULT_RETRIES = 2
DEFAULT_TIMEOUT_SECONDS = 60
DEFAULT_BACKOFF_SECONDS = 1.0
MAX_BACKOFF_SECONDS = 30.0
RETRYABLE_HTTP_CODES = {403, 408, 425, 429, 500, 502, 503, 504}


def sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def normalize_sha256(value: str) -> str:
    if not isinstance(value, str) or re.fullmatch(r"[0-9a-fA-F]{64}", value) is None:
        raise ValueError("sha256 must contain exactly 64 hexadecimal characters")
    return value.lower()


def download_cache_key(url: str, sha256: str | None = None) -> str:
    if sha256 is None:
        return sha256_text(url)
    return sha256_text(f"{url}\0sha256:{normalize_sha256(sha256)}")


def get_guest_filename(name: str, url: str | None = None) -> str:
    if url:
        parsed = urllib.parse.urlparse(url)
        basename = os.path.basename(urllib.parse.unquote(parsed.path))
        if basename not in {"", ".", ".."}:
            return basename
    return name


def link_or_copy(source: Path, destination: Path) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.exists():
        try:
            if source.samefile(destination):
                return
        except OSError:
            pass
        destination.unlink()
    try:
        os.link(source, destination)
    except OSError:
        shutil.copy2(source, destination)


_STDLIB_URLOPEN = urllib.request.urlopen


def _is_blocked_ip(
    addr: ipaddress.IPv4Address | ipaddress.IPv6Address, *, allow_private_hosts: bool
) -> bool:
    if addr.is_link_local or addr.is_multicast or addr.is_unspecified:
        return True
    if not allow_private_hosts and (
        addr.is_private or addr.is_loopback or addr.is_reserved
    ):
        return True
    return False


def validate_remote_url(url: str, *, allow_private_hosts: bool = False) -> str:
    """Validate that a rendered download URL uses HTTP(S) and does not target local/metadata hosts."""
    if not isinstance(url, str) or not url.strip():
        raise DownloadError("download URL cannot be empty")
    if any(ch in url for ch in ("\r", "\n", "\x00")):
        raise DownloadError(f"download URL contains control characters: {url!r}")
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme not in {"http", "https"}:
        raise DownloadError(
            f"unsupported URL scheme {parsed.scheme!r} for {url!r}; only http/https are allowed"
        )
    if parsed.username or parsed.password:
        raise DownloadError(f"URL credentials are not allowed: {url!r}")
    host = (parsed.hostname or "").strip().lower()
    if not host:
        raise DownloadError(f"download URL is missing a hostname: {url!r}")
    if not allow_private_hosts and host in {
        "localhost",
        "localhost.localdomain",
        "metadata.google.internal",
    }:
        raise DownloadError(f"blocked download host {host!r}")
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        ip = None
    if ip is not None:
        if _is_blocked_ip(ip, allow_private_hosts=allow_private_hosts):
            raise DownloadError(f"blocked download IP address {host!r}")
    return url


def _validate_resolved_host(url: str, *, allow_private_hosts: bool = False) -> None:
    parsed = urllib.parse.urlsplit(url)
    host = (parsed.hostname or "").strip().lower()
    if not host:
        return
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        ip = None
    if ip is not None:
        if _is_blocked_ip(ip, allow_private_hosts=allow_private_hosts):
            raise DownloadError(f"blocked download IP address {host!r}")
        return
    try:
        infos = socket.getaddrinfo(
            host,
            parsed.port or (443 if parsed.scheme == "https" else 80),
            type=socket.SOCK_STREAM,
        )
    except OSError:
        return
    for info in infos:
        sockaddr = info[4]
        if not sockaddr:
            continue
        try:
            resolved_ip = ipaddress.ip_address(sockaddr[0])
        except ValueError:
            continue
        if _is_blocked_ip(resolved_ip, allow_private_hosts=allow_private_hosts):
            raise DownloadError(
                f"download host {host!r} resolved to blocked IP {resolved_ip}"
            )


class _SafeRedirectHandler(urllib.request.HTTPRedirectHandler):
    def __init__(self, *, allow_private_hosts: bool = False) -> None:
        super().__init__()
        self._allow_private_hosts = allow_private_hosts

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        resolved = urllib.parse.urljoin(req.full_url, newurl)
        validate_remote_url(resolved, allow_private_hosts=self._allow_private_hosts)
        _validate_resolved_host(resolved, allow_private_hosts=self._allow_private_hosts)
        return super().redirect_request(req, fp, code, msg, headers, resolved)


def safe_urlopen(
    request: urllib.request.Request,
    *,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
    allow_private_hosts: bool = False,
):
    """Open an HTTP(S) request using an opener without FileHandler/FTPHandler and safe redirects."""
    url = request.full_url
    validate_remote_url(url, allow_private_hosts=allow_private_hosts)
    if urllib.request.urlopen is not _STDLIB_URLOPEN:
        return urllib.request.urlopen(request, timeout=timeout)
    _validate_resolved_host(url, allow_private_hosts=allow_private_hosts)
    opener = urllib.request.OpenerDirector()
    for handler in (
        urllib.request.ProxyHandler(),
        urllib.request.UnknownHandler(),
        urllib.request.HTTPHandler(),
        urllib.request.HTTPDefaultErrorHandler(),
        _SafeRedirectHandler(allow_private_hosts=allow_private_hosts),
        urllib.request.HTTPErrorProcessor(),
        urllib.request.HTTPSHandler(),
    ):
        opener.add_handler(handler)
    return opener.open(request, timeout=timeout)


class DownloadError(RuntimeError):
    pass


def _verify_checksum(path: Path, expected: str, label: str) -> None:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    actual = digest.hexdigest()
    if actual != expected:
        raise DownloadError(
            f"SHA-256 mismatch for {label}: expected {expected}, got {actual}"
        )


def _is_retryable_download_error(exc: BaseException) -> bool:
    if isinstance(exc, urllib.error.HTTPError):
        return exc.code in RETRYABLE_HTTP_CODES
    if isinstance(
        exc, (urllib.error.URLError, TimeoutError, OSError, http.client.IncompleteRead)
    ):
        return True
    return False


def _format_download_error(exc: BaseException) -> str:
    if isinstance(exc, urllib.error.HTTPError):
        reason = getattr(exc, "reason", None) or getattr(exc, "msg", "")
        return f"HTTP {exc.code}: {reason}"
    if isinstance(exc, urllib.error.URLError):
        return f"URL error: {exc.reason}"
    return f"{type(exc).__name__}: {exc}"


def _download_label(file_name: str | None) -> str:
    if file_name:
        return f"declared file {file_name!r}"
    return "declared URL"


class HttpCache:
    def __init__(self, root: Path, *, allow_private_hosts: bool = False):
        self.root = root
        self.allow_private_hosts = allow_private_hosts
        self.root.mkdir(parents=True, exist_ok=True)

    def path_for(self, url: str, *, sha256: str | None = None) -> Path:
        return self.root / download_cache_key(url, sha256)

    def get(
        self,
        url: str,
        *,
        download: bool = True,
        file_name: str | None = None,
        retry: int | None = None,
        sha256: str | None = None,
    ) -> Path:
        expected = normalize_sha256(sha256) if sha256 is not None else None
        path = self.path_for(url, sha256=expected)
        label = f"{_download_label(file_name)} from {url}"
        if path.exists():
            if expected is not None:
                _verify_checksum(path, expected, f"cached {label}")
                return path
            if path.stat().st_size > 0:
                return path
        if not download:
            return path
        validate_remote_url(url, allow_private_hosts=self.allow_private_hosts)
        retries = DEFAULT_RETRIES if retry is None else max(0, retry)
        attempts = retries + 1
        last_error: BaseException | None = None

        with tempfile.NamedTemporaryFile(
            dir=self.root, prefix=f".{path.name}.", suffix=".tmp", delete=False
        ) as handle:
            tmp = Path(handle.name)
        total: int | None = None
        validator: str | None = None
        try:
            for attempt in range(1, attempts + 1):
                offset = (
                    tmp.stat().st_size
                    if (validator or expected) and total is not None
                    else 0
                )
                headers = {"User-Agent": DEFAULT_USER_AGENT}
                if offset:
                    headers["Range"] = f"bytes={offset}-"
                    if validator:
                        headers["If-Range"] = validator
                request = urllib.request.Request(url, headers=headers)
                try:
                    with (
                        safe_urlopen(
                            request,
                            timeout=DEFAULT_TIMEOUT_SECONDS,
                            allow_private_hosts=self.allow_private_hosts,
                        ) as response,
                        tmp.open("r+b") as handle,
                    ):
                        content_length = response.headers.get("Content-Length")
                        length = (
                            int(content_length) if content_length is not None else None
                        )
                        etag = response.headers.get("ETag")
                        if getattr(response, "status", None) == 206:
                            expected_range = (
                                f"bytes {offset}-{total - 1}/{total}"
                                if total is not None
                                else None
                            )
                            if (
                                not offset
                                or total is None
                                or response.headers.get("Content-Range")
                                != expected_range
                                or (validator is not None and etag != validator)
                                or length != total - offset
                            ):
                                raise OSError("Invalid response to resumed download")
                            handle.seek(offset)
                        else:
                            handle.seek(0)
                            handle.truncate()
                            offset = 0
                            total = length
                            validator = (
                                etag
                                if etag and re.fullmatch(r'"[^"\r\n]*"', etag)
                                else None
                            )
                        try:
                            reject_challenge(response.headers)
                            prefix = response.read(PREFIX_SIZE)
                            reject_challenge(response.headers, prefix)
                        except AntiBotChallenge as exc:
                            raise DownloadError(f"{exc} for {label}") from exc
                        handle.write(prefix)
                        shutil.copyfileobj(response, handle)
                        received = handle.tell() - offset
                        if length is not None and received != length:
                            raise OSError(
                                f"Content-Length mismatch: expected {length} bytes, "
                                f"received {received}"
                            )
                    if expected is not None:
                        _verify_checksum(tmp, expected, label)
                    tmp.chmod(0o644)
                    tmp.replace(path)
                    return path
                except (
                    urllib.error.HTTPError,
                    urllib.error.URLError,
                    TimeoutError,
                    OSError,
                    http.client.IncompleteRead,
                ) as exc:
                    last_error = exc
                    if attempt >= attempts or not _is_retryable_download_error(exc):
                        break
                    delay = min(
                        DEFAULT_BACKOFF_SECONDS * (2 ** (attempt - 1)),
                        MAX_BACKOFF_SECONDS,
                    )
                    time.sleep(delay)
        finally:
            tmp.unlink(missing_ok=True)

        assert last_error is not None
        raise DownloadError(
            f"failed to download {_download_label(file_name)} from {url} "
            f"after {attempt} attempt(s): {_format_download_error(last_error)}"
        ) from last_error
