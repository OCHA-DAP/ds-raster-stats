import pandas as pd

from run_raster_stats import drop_completed

CHUNK_1 = list(pd.date_range("1981-01-01", periods=24, freq="MS"))
CHUNK_2 = list(pd.date_range("1983-01-01", periods=24, freq="MS"))


def countries(*iso3s):
    return pd.DataFrame({"iso3": list(iso3s), "max_adm_level": 1})


def test_only_countries_with_every_date_of_the_task_are_dropped():
    existing = {
        "AFG": set(CHUNK_1),
        # rows for the first year only, as from a trial run with other
        # chunks: not finished, so it must be rerun
        "BRA": set(CHUNK_1[:12]),
    }
    tasks = [(CHUNK_1, countries("AFG", "BRA", "CAF"))]

    remaining, n_dropped = drop_completed(tasks, existing)

    assert n_dropped == 1
    assert len(remaining) == 1
    dates, df = remaining[0]
    assert dates == CHUNK_1
    assert list(df["iso3"]) == ["BRA", "CAF"]


def test_a_task_with_every_country_finished_is_dropped():
    existing = {"AFG": set(CHUNK_1), "BRA": set(CHUNK_1)}
    tasks = [
        (CHUNK_1, countries("AFG", "BRA")),
        # AFG finished chunk 1, not chunk 2
        (CHUNK_2, countries("AFG", "BRA")),
    ]

    remaining, n_dropped = drop_completed(tasks, existing)

    assert n_dropped == 2
    assert len(remaining) == 1
    dates, df = remaining[0]
    assert dates == CHUNK_2
    assert list(df["iso3"]) == ["AFG", "BRA"]
