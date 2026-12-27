"""Successful HTTP status codes must not turn challenge pages into artifacts."""

import hashlib
import io
from unittest.mock import Mock

import pytest
import requests

from builder.cache import DownloadError, HttpCache
from builder.update_bundles import read_matlab_artifact
from builder.update_http_cache import stream_sha256
from builder.update_observations import observe_source

URL = "https://vendor.example/downloads/tool.zip"
HTML = {"Content-Type": "text/html; charset=utf-8"}
SCRIPT = b'<script type="application/json" id="anubis_challenge">'
TITLE = b"<title>Making sure you're not a bot!</title>"


@pytest.fixture(
    params=[
        (
            {**HTML, "set-cookie": "techaro.lol-anubis-cookie-verification-x=1"},
            b"<html>",
        ),
        (HTML, b"<!doctype html>" + TITLE),
        ({}, b"<html>" + SCRIPT),
    ],
    ids=["cookie", "title", "script-without-content-type"],
)
def challenge(request):
    return request.param


def response(headers, body):
    result = requests.Response()
    result.status_code = 200
    result.url = URL
    result.headers.update(headers)
    result.raw = io.BytesIO(body)
    return result


@pytest.mark.parametrize("sha256", [None, "0" * 64])
def test_download_rejects_challenge_without_retry_or_cache(
    tmp_path, monkeypatch, challenge, sha256
):
    headers, body = challenge
    stream = io.BytesIO(body)
    stream.headers = headers
    opener = Mock(return_value=stream)
    monkeypatch.setattr("builder.cache.safe_urlopen", opener)
    with pytest.raises(DownloadError, match="Anubis anti-bot challenge"):
        HttpCache(tmp_path).get(URL, retry=2, sha256=sha256)
    opener.assert_called_once()
    assert not list(tmp_path.iterdir())


def test_digest_rejects_fragmented_challenge_without_caching(
    tmp_path, monkeypatch, challenge
):
    monkeypatch.setenv("AUTO_UPDATE_HTTP_CACHE", str(tmp_path))
    headers, body = challenge
    result = response({**headers, "ETag": '"blocked"'}, body)

    def fragments():
        for i in range(0, len(body), 3):
            yield body[i : i + 3]
        pytest.fail("read past the challenge")

    result.iter_content = Mock(return_value=fragments())
    session = Mock()
    session.get.return_value = result
    with pytest.raises(ValueError, match="Anubis anti-bot challenge"):
        stream_sha256(session, URL)
    assert result.raw.closed
    assert not list(tmp_path.iterdir())


def test_explicit_challenge_header_stops_before_reading(tmp_path, monkeypatch):
    stream = io.BytesIO()
    stream.headers = {"cf-mitigated": "challenge"}
    stream.read = Mock(side_effect=AssertionError("unexpected body read"))
    monkeypatch.setattr("builder.cache.safe_urlopen", Mock(return_value=stream))
    with pytest.raises(DownloadError, match="Cloudflare anti-bot challenge"):
        HttpCache(tmp_path).get(URL)


@pytest.mark.parametrize("method", ["artifact_listing", "webpage"])
def test_version_discovery_rejects_challenge_before_matching(
    monkeypatch, challenge, method
):
    headers, body = challenge
    page = response(headers, body + b'<a href="tool-9.9.zip">Download</a>')
    get = Mock(return_value=page)
    monkeypatch.setattr(requests.Session, "get", get)
    config = {
        "method": method,
        "url": "https://vendor.example/",
        "version_regex": r"tool-(?P<version>\d+\.\d+)\.zip",
    }
    if method == "artifact_listing":
        config["download_base"] = config["url"]
    with pytest.raises(ValueError, match="Anubis anti-bot challenge"):
        observe_source(config, Mock())
    get.assert_called_once()


def test_archive_rejects_challenge_before_unpacking(challenge):
    session = Mock()
    session.get.return_value = response(*challenge)
    with pytest.raises(ValueError, match="Anubis anti-bot challenge"):
        read_matlab_artifact(session, URL, "readme.txt")


@pytest.mark.parametrize(
    "headers, body",
    [
        (HTML, b"<html><title>Anubis releases</title>anubis_challenge</html>"),
        ({"Content-Type": "application/zip"}, b"PK\x03\x04" + SCRIPT + b"x" * 1100000),
    ],
    ids=["ordinary-html", "multi-chunk-binary"],
)
def test_legitimate_downloads_preserve_every_byte(tmp_path, monkeypatch, headers, body):
    monkeypatch.setenv("AUTO_UPDATE_HTTP_CACHE", str(tmp_path / "validators"))
    stream = io.BytesIO(body)
    stream.headers = {**headers, "Content-Length": str(len(body))}
    monkeypatch.setattr("builder.cache.safe_urlopen", Mock(return_value=stream))
    expected = hashlib.sha256(body).hexdigest()
    cached = HttpCache(tmp_path).get(URL, sha256=expected)
    assert cached.read_bytes() == body

    session = Mock()
    session.get.return_value = response(headers, body)
    assert stream_sha256(session, URL) == (expected, len(body), URL)
