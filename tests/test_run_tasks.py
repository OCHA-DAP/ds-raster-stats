import os
import signal
import time
from concurrent.futures.process import BrokenProcessPool

import pandas as pd
import pytest

from run_raster_stats import run_tasks

DATES = list(pd.date_range("2000-01-01", periods=2, freq="MS"))


def touch(dates, path):
    path.touch()


def die(dates):
    os.kill(os.getpid(), signal.SIGKILL)


def sleep_or_fail(dates, fail):
    if fail:
        raise ValueError("task failed")
    time.sleep(60)


@pytest.fixture(autouse=True)
def time_limit():
    # With multiprocessing.Pool these runs hang instead of failing: fail the
    # test after 30 s rather than hang the suite
    def on_alarm(signum, frame):
        raise TimeoutError("run_tasks did not return within 30 s")

    previous = signal.signal(signal.SIGALRM, on_alarm)
    signal.alarm(30)
    yield
    signal.alarm(0)
    signal.signal(signal.SIGALRM, previous)


def test_every_task_runs(tmp_path):
    paths = [tmp_path / str(i) for i in range(4)]

    run_tasks(touch, [(DATES, path) for path in paths], num_processes=2)

    assert all(path.exists() for path in paths)


def test_a_killed_worker_fails_the_run():
    with pytest.raises(BrokenProcessPool):
        run_tasks(die, [(DATES,)], num_processes=2)


def test_a_failing_task_stops_the_other_workers():
    start = time.time()

    with pytest.raises(ValueError, match="task failed"):
        run_tasks(
            sleep_or_fail, [(DATES, False), (DATES, True)], num_processes=2
        )

    # the other task sleeps for 60 s unless its worker is stopped
    assert time.time() - start < 20
