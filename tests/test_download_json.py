"""
Unit tests for World Bank request logging and retries.

"""

import logging
from types import SimpleNamespace

import pytest
from hdx.utilities.downloader import DownloadError

from hdx.scraper.worldbank.pipeline import REQUEST_TIMEOUT, download_json

URL = "http://papa/v2/en/country"


class FakeDownload:
    """Fails the given number of times, then returns a response"""

    def __init__(self, failures=0, history=()):
        self.failures = failures
        self.history = history
        self.calls = []

    def download(self, url, timeout=None):
        self.calls.append((url, timeout))
        if len(self.calls) <= self.failures:
            raise DownloadError("Failed!") from ValueError("too many 429s")
        return SimpleNamespace(
            status_code=200,
            raw=SimpleNamespace(retries=SimpleNamespace(history=self.history)),
            json=lambda: ["ok"],
        )


class TestDownloadJson:
    @pytest.fixture
    def waits(self, monkeypatch):
        waits = []
        monkeypatch.setattr(download_json.retry, "sleep", waits.append)
        return waits

    def test_failed_request_is_retried(self, waits, caplog):
        downloader = FakeDownload(failures=1)
        with caplog.at_level(logging.WARNING):
            assert download_json(downloader, URL) == ["ok"]
        assert downloader.calls == [(URL, REQUEST_TIMEOUT)] * 2
        assert waits == [60]
        assert "too many 429s" in caplog.text

    def test_persistent_failure_raises(self, waits):
        downloader = FakeDownload(failures=100)
        with pytest.raises(DownloadError):
            download_json(downloader, URL)
        assert len(downloader.calls) == 7
        assert waits == [60, 120, 240, 480, 960, 1800]

    def test_logging(self, waits, caplog):
        history = (
            SimpleNamespace(status=429, error=None),
            SimpleNamespace(status=None, error=TimeoutError("slow")),
        )
        with caplog.at_level(logging.INFO):
            download_json(FakeDownload(), URL)
            assert caplog.text == ""
            download_json(FakeDownload(history=history), URL)
        assert "2 retries [429, \"TimeoutError('slow')\"]" in caplog.text
        assert waits == []
