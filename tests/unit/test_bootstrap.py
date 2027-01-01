import pytest

from energy.bootstrap import BUCKETS, ensure_buckets


class Client:
    def __init__(self):
        self.names = set()

    def bucket_exists(self, name):
        return name in self.names

    def make_bucket(self, name):
        self.names.add(name)


def test_empty_storage_is_initialized_once_without_data():
    client = Client()
    assert ensure_buckets(client) == list(BUCKETS)
    assert ensure_buckets(client) == []
    assert client.names == set(BUCKETS)


def test_storage_failure_is_propagated():
    client = Client()
    def fail(name):
        raise RuntimeError("storage unavailable")
    client.make_bucket = fail
    with pytest.raises(RuntimeError):
        ensure_buckets(client)
