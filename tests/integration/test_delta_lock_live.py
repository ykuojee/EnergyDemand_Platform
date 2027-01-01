"""Opt-in test verifies contention across independent PostgreSQL sessions."""
import os
import pytest

from energy.processing.delta_lock import delta_writer_lock


@pytest.mark.skipif(os.getenv("RUN_POSTGRES_TEST") != "1", reason="requires local PostgreSQL")
def test_independent_sessions_exclude_concurrent_writers():
    with delta_writer_lock():
        with pytest.raises(RuntimeError, match="another Delta writer"):
            with delta_writer_lock():
                pytest.fail("lock must not be acquired twice")
    with delta_writer_lock():
        pass


@pytest.mark.skipif(os.getenv("RUN_POSTGRES_TEST") != "1", reason="requires local PostgreSQL")
def test_lock_is_released_after_task_failure():
    with pytest.raises(ValueError, match="synthetic failure"):
        with delta_writer_lock():
            raise ValueError("synthetic failure")
    with delta_writer_lock():
        pass
