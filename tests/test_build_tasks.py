from collections import Counter

import pandas as pd

from run_raster_stats import build_tasks

CHUNK_1 = list(pd.date_range("1981-01-01", periods=24, freq="MS"))
CHUNK_2 = list(pd.date_range("1983-01-01", periods=24, freq="MS"))
ISO3S = [f"C{i:02d}" for i in range(25)]


def countries():
    return pd.DataFrame({"iso3": ISO3S, "max_adm_level": 1})


def test_max_countries_caps_tasks_and_keeps_every_country_once_per_chunk():
    tasks = build_tasks(
        [CHUNK_1, CHUNK_2], countries(), num_processes=6, max_countries=10
    )

    assert all(len(df) <= 10 for _, df in tasks)
    for chunk in (CHUNK_1, CHUNK_2):
        iso3s = Counter(
            iso3
            for dates, df in tasks
            if dates == chunk
            for iso3 in df["iso3"]
        )
        assert iso3s == Counter(ISO3S)


def test_without_max_countries_the_split_is_unchanged():
    # 6 processes over 2 chunks: 3 groups per chunk, as before the cap
    tasks = build_tasks([CHUNK_1, CHUNK_2], countries(), num_processes=6)

    assert len(tasks) == 6
    assert sorted(len(df) for _, df in tasks) == [8, 8, 8, 8, 9, 9]
