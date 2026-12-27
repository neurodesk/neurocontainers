"""Reject HTTP success responses that contain an anti-bot challenge."""

import re
from collections.abc import Iterable, Iterator, Mapping

PREFIX_SIZE = 8192
_ANUBIS_COOKIE = re.compile(
    r"(?:^|,)\s*techaro\.lol-anubis-cookie-verification(?:-|=)", re.IGNORECASE
)
_ANUBIS_PAGE = re.compile(
    rb"""<script\b[^>]*\sid\s*=\s*["']anubis_challenge["']"""
    rb"|<title>\s*making sure you(?:'|&#39;|&apos;)re not a bot!\s*</title>",
    re.IGNORECASE,
)


class AntiBotChallenge(ValueError):
    """The server requires an interactive challenge before granting access."""


def reject_challenge(headers: Mapping[str, str], body: bytes | str = b"") -> None:
    """Check specific signals, since HTML itself can be a valid download."""
    html = False
    # urllib preserves repeated Set-Cookie fields. requests combines them.
    for name, value in headers.items():
        name = name.lower()
        if name == "set-cookie" and _ANUBIS_COOKIE.search(value):
            raise AntiBotChallenge("Server returned an Anubis anti-bot challenge")
        if name == "cf-mitigated" and value.lower() == "challenge":
            raise AntiBotChallenge("Server returned a Cloudflare anti-bot challenge")
        if name == "content-type":
            html = value.partition(";")[0].strip().lower() in {
                "text/html",
                "application/xhtml+xml",
            }

    prefix = body[:PREFIX_SIZE]
    if isinstance(prefix, str):
        prefix = prefix.encode("utf-8")
    if (html or prefix.lstrip().startswith(b"<")) and _ANUBIS_PAGE.search(prefix):
        raise AntiBotChallenge("Server returned an Anubis anti-bot challenge")


def checked_chunks(
    headers: Mapping[str, str], chunks: Iterable[bytes]
) -> Iterator[bytes]:
    """Inspect a bounded prefix even when a marker spans multiple chunks."""
    reject_challenge(headers)
    stream = iter(chunks)
    prefix = b""
    for chunk in stream:
        if not chunk:
            continue
        sample = prefix + chunk[: PREFIX_SIZE - len(prefix)]
        reject_challenge(headers, sample)
        if len(sample) == PREFIX_SIZE:
            if prefix:
                yield prefix
            yield chunk
            yield from stream
            return
        prefix = sample
    if prefix:
        yield prefix
