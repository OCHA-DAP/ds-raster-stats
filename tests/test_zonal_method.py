import subprocess
import sys
import textwrap
from pathlib import Path
from unittest.mock import MagicMock, patch

import geopandas as gpd
import numpy as np
import pandas as pd
import pytest
import rioxarray  # noqa: F401
import xarray as xr
from shapely.geometry import Polygon, box

import run_raster_stats
from src.config.settings import (
    config_pipeline,
    get_zonal_method,
    load_pipeline_config,
)
from src.utils.raster_utils import fast_zonal_stats_runner, prep_raster

REPO_ROOT = Path(__file__).resolve().parents[1]

# The method each table was computed with. A table must hold one method
# only, so a change here has to come with a full recomputation of that
# dataset's table.
METHODS = {
    "era5": "legacy",
    "seas5": "legacy",
    "imerg": "legacy",
    "floodscan": "legacy",
    "seas5_t2m": "weighted",
}


@pytest.mark.parametrize("dataset", sorted(METHODS))
def test_each_dataset_keeps_the_method_its_table_was_computed_with(dataset):
    config = load_pipeline_config(dataset)
    assert config["zonal_method"] == METHODS[dataset]
    assert get_zonal_method(config) == METHODS[dataset]


def test_every_dataset_config_is_pinned():
    configs = {p.stem for p in (REPO_ROOT / "src" / "config").glob("*.yml")}
    assert configs == set(METHODS)


def test_a_config_without_zonal_method_is_refused():
    with pytest.raises(ValueError, match="must set zonal_method"):
        get_zonal_method({})
    with pytest.raises(ValueError, match="zonal_method"):
        get_zonal_method({"zonal_method": None})


@pytest.mark.parametrize("dataset", sorted(METHODS))
def test_a_test_run_keeps_the_dataset_method(dataset):
    # The `test:` section of a config has no zonal_method of its own
    config = config_pipeline(
        dataset,
        test=True,
        update=False,
        mode="dev",
        backfill=False,
        engine=None,
    )
    assert config["zonal_method"] == METHODS[dataset]


def test_unknown_zonal_method_is_refused():
    with pytest.raises(ValueError, match="zonal_method"):
        get_zonal_method({"zonal_method": "exact"})
    with pytest.raises(ValueError, match="zonal_method"):
        run_raster_stats.stats_functions("exact")


def test_legacy_uses_the_functions_main_used():
    prepare, runner, validate = run_raster_stats.stats_functions("legacy")
    assert prepare is prep_raster
    assert runner is fast_zonal_stats_runner
    assert validate is None


def test_weighted_uses_zonal_utils():
    from src.utils import zonal_utils

    prepare, runner, validate = run_raster_stats.stats_functions("weighted")
    assert prepare is zonal_utils.clip_raster
    assert runner is zonal_utils.zonal_stats_runner
    assert validate is zonal_utils.validate_stats_df


def test_legacy_path_runs_without_exactextract():
    """The Databricks jobs for the legacy datasets don't install
    exactextract, so neither importing the run script nor the legacy
    stats may need it."""
    script = textwrap.dedent(
        """
        import sys

        # Make `import exactextract` and `import scipy` fail, as on a job
        # whose library list has neither (scipy is only there because the
        # Databricks runtime happens to ship it)
        sys.modules["exactextract"] = None
        sys.modules["scipy"] = None

        import geopandas as gpd
        import numpy as np
        import pandas as pd
        import rioxarray  # noqa: F401
        import xarray as xr
        from shapely.geometry import box

        import run_raster_stats

        prepare, runner, validate = run_raster_stats.stats_functions("legacy")
        data = np.arange(2 * 10 * 10, dtype=float).reshape(2, 10, 10)
        da = xr.DataArray(
            data,
            dims=("date", "y", "x"),
            coords={
                "date": ["2021-01-01", "2021-01-02"],
                "x": -5 + np.arange(10) + 0.5,
                "y": 5 - np.arange(10) - 0.5,
            },
        ).rio.write_crs("EPSG:4326")
        gdf = gpd.GeoDataFrame(
            {
                "geometry": [box(-5, -5, 0, 5), box(0, -5, 5, 5)],
                "ADM1_PCODE": ["LEFT", "RIGHT"],
            },
            crs="EPSG:4326",
        )
        df = runner(prepare(da, gdf), gdf, 1, "TST")
        assert len(df) == 4, df
        assert df["count"].gt(0).all(), df
        assert "src.utils.zonal_utils" not in sys.modules

        try:
            run_raster_stats.stats_functions("weighted")
        except ImportError:
            pass
        else:
            raise AssertionError("weighted should need exactextract")
        print("ok")
        """
    )
    result = subprocess.run(
        [sys.executable, "-c", script],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip().endswith("ok")


def iso3s(n):
    return pd.DataFrame(
        {"iso3": [f"C{i:02d}" for i in range(n)], "max_adm_level": 1}
    )


def test_legacy_runs_one_task_per_date_chunk_with_every_country():
    chunks = [[pd.Timestamp("2026-12-01")]]
    df_iso3s = iso3s(5)
    tasks = run_raster_stats.build_tasks(
        chunks, df_iso3s, num_processes=2, split_countries=False
    )
    assert len(tasks) == 1
    dates, group = tasks[0]
    assert dates == chunks[0]
    pd.testing.assert_frame_equal(group, df_iso3s)


def test_weighted_splits_countries_when_there_are_few_chunks():
    chunks = [[pd.Timestamp("2026-12-01")]]
    tasks = run_raster_stats.build_tasks(
        chunks, iso3s(5), num_processes=2, split_countries=True
    )
    assert len(tasks) == 2
    countries = sorted(c for _, g in tasks for c in g["iso3"])
    assert countries == sorted(iso3s(5)["iso3"])


def test_no_countries_is_refused_for_both_methods():
    for split in (True, False):
        with pytest.raises(ValueError, match="No countries"):
            run_raster_stats.build_tasks(
                [[pd.Timestamp("2026-12-01")]],
                iso3s(0),
                num_processes=2,
                split_countries=split,
            )


def test_process_args_carry_the_method_and_split_only_for_weighted():
    df_iso3s = iso3s(5)
    for method, n_tasks in (("legacy", 1), ("weighted", 2)):
        config = {
            "zonal_method": method,
            "forecast": True,
            "date_chunks": [[pd.Timestamp("2026-12-01")]],
        }
        process_args = run_raster_stats.build_process_args(
            config, df_iso3s, "seas5", "prod", "url", 100, num_processes=2
        )
        assert len(process_args) == n_tasks
        for args in process_args:
            dates, dataset, mode, group, url, chunksize, forecast, zm = args
            assert (dataset, mode, url, chunksize, forecast, zm) == (
                "seas5",
                "prod",
                "url",
                100,
                True,
                method,
            )


@pytest.fixture
def country(tmp_path):
    """A country with boundaries that don't follow the pixel grid, so the
    two methods give different numbers."""
    tri = Polygon([(-4.3, -4.1), (0.2, 4.7), (3.9, -2.2)])
    levels = {
        0: ([tri], ["AA"]),
        1: (
            [
                tri.intersection(box(-5, -5, 0, 5)),
                tri.intersection(box(0, -5, 5, 5)),
            ],
            ["AA01", "AA02"],
        ),
    }
    gdfs = {}
    for level, (geoms, pcodes) in levels.items():
        gdf = gpd.GeoDataFrame(
            {f"ADM{level}_PCODE": pcodes, "geometry": geoms}, crs="EPSG:4326"
        )
        gdf.to_file(tmp_path / f"aaa_adm{level}.shp")
        gdfs[level] = gpd.read_file(tmp_path / f"aaa_adm{level}.shp")
    rng = np.random.default_rng(0)
    da = xr.DataArray(
        rng.gamma(2.0, 3.0, size=(2, 40, 40)).astype("float32"),
        dims=("date", "y", "x"),
        coords={
            "date": ["2021-01-01", "2021-01-02"],
            "x": -5 + 0.25 * np.arange(40) + 0.125,
            "y": 5 - 0.25 * np.arange(40) - 0.125,
        },
    ).rio.write_crs("EPSG:4326")
    return tmp_path, gdfs, da


def run_process_chunk(country, method, monkeypatch):
    """Run process_chunk with blob, boundaries and database faked; return
    the frames it writes and the errors it logs."""
    from src.utils import zonal_utils

    shp_dir, _, da = country
    monkeypatch.setattr(
        zonal_utils, "WEIGHTS_CACHE_DIR", str(shp_dir / "weights")
    )
    written, qa = [], []

    def fake_to_sql(self, name, con=None, **kwargs):
        written.append((name, self.copy()))

    def fake_qa(iso3, adm_level, dataset, error, stack_trace, engine):
        qa.append((iso3, adm_level, repr(error)))

    with patch.object(
        run_raster_stats, "create_engine", return_value=MagicMock()
    ), patch.object(
        run_raster_stats, "stack_cogs", return_value=da
    ), patch.object(
        run_raster_stats, "load_shp_cached", return_value=str(shp_dir)
    ), patch.object(
        run_raster_stats, "insert_qa_table", side_effect=fake_qa
    ), patch.object(
        pd.DataFrame, "to_sql", fake_to_sql
    ):
        run_raster_stats.process_chunk(
            [pd.Timestamp("2021-01-01")],
            "tst",
            "dev",
            pd.DataFrame({"iso3": ["AAA"], "max_adm_level": [1]}),
            "sqlite://",
            1000,
            False,
            method,
        )
    return written, qa


def test_process_chunk_legacy_writes_the_legacy_stats(country, monkeypatch):
    _, gdfs, da = country
    written, qa = run_process_chunk(country, "legacy", monkeypatch)
    assert qa == []
    ((table, df),) = written
    assert table == "tst"
    ds_prepared = prep_raster(da, gdfs[0])
    expected = pd.concat(
        [
            fast_zonal_stats_runner(ds_prepared, gdfs[level], level, "AAA")
            for level in (0, 1)
        ],
        ignore_index=True,
    )
    pd.testing.assert_frame_equal(df, expected)


def test_process_chunk_weighted_writes_the_weighted_stats(
    country, monkeypatch
):
    from src.utils.zonal_utils import clip_raster, zonal_stats_runner

    _, gdfs, da = country
    written, qa = run_process_chunk(country, "weighted", monkeypatch)
    assert qa == []
    ((table, df),) = written
    ds_clipped = clip_raster(da, gdfs[0])
    expected = pd.concat(
        [
            zonal_stats_runner(ds_clipped, gdfs[level], level, "AAA")
            for level in (0, 1)
        ],
        ignore_index=True,
    )
    pd.testing.assert_frame_equal(df, expected)

    # and the two methods really do differ here, so the tests above can
    # tell them apart
    legacy, _ = run_process_chunk(country, "legacy", monkeypatch)
    assert not np.allclose(
        legacy[0][1]["mean"].to_numpy(), df["mean"].to_numpy()
    )


def test_process_chunk_validates_weighted_rows(country, monkeypatch):
    from src.utils import zonal_utils

    real_runner = zonal_utils.zonal_stats_runner

    def bad_runner(*args, **kwargs):
        df = real_runner(*args, **kwargs)
        df["min"] = df["max"] + 1
        return df

    monkeypatch.setattr(zonal_utils, "zonal_stats_runner", bad_runner)
    written, qa = run_process_chunk(country, "weighted", monkeypatch)
    assert written == []
    assert len(qa) == 1 and "min > max" in qa[0][2]
