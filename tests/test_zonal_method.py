import subprocess
import sys
import textwrap
from pathlib import Path

import pandas as pd
import pytest

import run_raster_stats
from src.config.settings import get_zonal_method, load_pipeline_config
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


def test_zonal_method_defaults_to_legacy():
    assert get_zonal_method({}) == "legacy"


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

        # Make `import exactextract` fail, as on a job without it
        sys.modules["exactextract"] = None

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
