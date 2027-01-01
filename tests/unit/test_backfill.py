import io
import json
import tempfile
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from urllib.error import HTTPError

from energy.ingestion.backfill import backfill, fetch, retry_delay, windows

D = date.fromisoformat
BODY = b'{"metadata":{"datasets":["ATL"]},"data":[]}'


class Response(io.BytesIO):
    pass


class BackfillTests(unittest.TestCase):
    def test_windows_and_dst_dates(self):
        self.assertEqual(list(windows(D("2025-03-28"), D("2025-04-06"))), [(D("2025-03-28"), D("2025-04-04")), (D("2025-04-04"), D("2025-04-06"))])
        with self.assertRaises(ValueError):
            list(windows(D("2025-01-01"), D("2025-01-01")))

    def test_429_retry_after_then_success(self):
        calls, delays = [], []
        def opener(request, timeout):
            calls.append(request.full_url)
            if len(calls) == 1:
                raise HTTPError(request.full_url, 429, "rate limited", {"Retry-After": "3"}, None)
            return Response(BODY)
        self.assertEqual(fetch(D("2025-01-01"), D("2025-01-02"), opener=opener, sleep=delays.append), BODY)
        self.assertEqual(delays, [3])
        self.assertIn("format=json", calls[0])

    def test_http_date_retry_after(self):
        self.assertEqual(retry_delay("Wed, 01 Jan 2025 00:00:05 GMT", 0, datetime(2025, 1, 1, tzinfo=timezone.utc)), 5)

    def test_5xx_exhausts_retries(self):
        calls, delays = [], []
        def unavailable(request, timeout):
            calls.append(1)
            raise HTTPError(request.full_url, 503, "unavailable", {}, None)
        with self.assertRaises(HTTPError):
            fetch(D("2025-01-01"), D("2025-01-02"), attempts=3, opener=unavailable, sleep=delays.append)
        self.assertEqual(len(calls), 3)
        self.assertEqual(len(delays), 2)

    def test_wrong_dataset_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "dataset"):
            fetch(D("2025-01-01"), D("2025-01-02"), opener=lambda *a, **kw: Response(b'{"metadata":{"datasets":["INDO"]},"data":[]}'))

    def test_failed_request_records_error_without_advancing_checkpoint(self):
        def fail(*args):
            raise TimeoutError("sensitive details should not be stored")
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            with self.assertRaises(TimeoutError):
                backfill(D("2025-01-01"), D("2025-01-02"), root, fetcher=fail)
            failure = json.loads(next((root / "failures").rglob("*.json")).read_text())
            self.assertEqual(failure["error_type"], "TimeoutError")
            self.assertNotIn("sensitive", json.dumps(failure))
            self.assertFalse((root / "checkpoints").exists())

    def test_400_not_retried_and_invalid_schema_rejected(self):
        calls = []
        def bad(request, timeout):
            calls.append(1)
            raise HTTPError(request.full_url, 400, "bad", {}, None)
        with self.assertRaises(HTTPError):
            fetch(D("2025-01-01"), D("2025-01-02"), opener=bad, sleep=lambda _: None)
        self.assertEqual(len(calls), 1)
        with self.assertRaises(ValueError):
            fetch(D("2025-01-01"), D("2025-01-02"), opener=lambda *a, **kw: Response(b'{"data":{}}'))

    def test_idempotence_refresh_and_corrupt_checkpoint_recovery(self):
        calls = []
        def acquire(*args):
            calls.append(args)
            return BODY if len(calls) < 2 else b'{"data":[{"quantity":1}]}'
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            args = (D("2025-01-01"), D("2025-01-02"), root)
            self.assertEqual(backfill(*args, fetcher=acquire)[0]["status"], "stored")
            self.assertEqual(backfill(*args, fetcher=acquire)[0]["status"], "skipped")
            backfill(*args, fetcher=acquire, refresh=True)
            self.assertEqual(len(list((root / "raw").rglob("*.json"))), 2)
            checkpoint = next((root / "checkpoints").glob("*.json"))
            raw = root / json.loads(checkpoint.read_text())["raw_path"]
            raw.unlink()
            self.assertEqual(backfill(*args, fetcher=acquire)[0]["status"], "stored")
            self.assertEqual(len(calls), 3)
            checkpoint.write_text("{broken")
            self.assertEqual(backfill(*args, fetcher=acquire)[0]["status"], "stored")
            self.assertEqual(len(calls), 4)


if __name__ == "__main__":
    unittest.main()
