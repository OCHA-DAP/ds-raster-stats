from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import geopandas as gpd
import numpy as np
import pandas as pd
import pytest
import rioxarray  # noqa: F401
import xarray as xr
from shapely.geometry import box
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateTable

from src.config.settings import (
    generate_date_series,
    get_update_dates,
    load_pipeline_config,
)
from src.utils.cog_utils import stack_cogs
from src.utils.database_utils import dataset_table
from src.utils.general_utils import parse_extra_dims
from src.utils.metadata_utils import get_available_datasets
from src.utils.raster_utils import fast_zonal_stats_runner

EXISTING_DATASETS = ["seas5", "era5", "imerg", "floodscan"]
PREFIX = "seas5-t2m/monthly/processed/t2m_em_i"


def fake_cog(value, year_valid, month_valid, leadtime):
    """A 4x4 single-band raster shaped like a COG read by rioxarray."""
    da = xr.DataArray(
        np.full((1, 4, 4), value, dtype=np.float32),
        dims=["band", "y", "x"],
        coords={
            "band": [1],
            "x": np.linspace(-0.75, 0.75, 4),
            "y": np.linspace(0.75, -0.75, 4),
        },
    )
    da.rio.write_crs("EPSG:4326", inplace=True)
    da.attrs = {
        "year_valid": year_valid,
        "month_valid": month_valid,
        "leadtime": leadtime,
    }
    return da


# Two issues. January 2026 has three lead times, February 2026 only one, as
# happens while the archive has not yet released the later forecast months.
# Values are below zero on purpose: temperature is in degrees Celsius.
COGS = {
    f"{PREFIX}2026-01-01_lt0.tif": fake_cog(-10.0, 2026, 1, 0),
    f"{PREFIX}2026-01-01_lt1.tif": fake_cog(-5.0, 2026, 2, 1),
    f"{PREFIX}2026-01-01_lt2.tif": fake_cog(1.5, 2026, 3, 2),
    f"{PREFIX}2026-02-01_lt0.tif": fake_cog(-4.0, 2026, 2, 0),
    # An issue outside the requested dates, which must not be read
    f"{PREFIX}2025-12-01_lt0.tif": fake_cog(99.0, 2025, 12, 0),
}


def stack_fake_cogs(dates, dataset="seas5_t2m"):
    container = MagicMock()
    container.list_blobs.return_value = [
        SimpleNamespace(name=name) for name in COGS
    ]
    with patch(
        "src.utils.cog_utils.get_container_client", return_value=container
    ), patch(
        "src.utils.cog_utils.get_cog_da",
        side_effect=lambda name, mode: COGS[name],
    ):
        ds = stack_cogs(dates, dataset, "dev")
    return ds, container


def test_seas5_t2m_is_stacked_by_valid_date_and_leadtime():
    dates = [pd.Timestamp("2026-01-01"), pd.Timestamp("2026-02-01")]
    da, container = stack_fake_cogs(dates)

    # Only the temperature prefix is listed, so precipitation COGs under
    # `seas5/` can never be picked up
    container.list_blobs.assert_called_once_with(name_starts_with=PREFIX)

    assert set(da.dims) == {"date", "leadtime", "y", "x"}
    assert list(da.date.values) == ["2026-01-01", "2026-02-01", "2026-03-01"]
    assert list(da.leadtime.values) == [0, 1, 2]

    def value(date, leadtime):
        return da.sel(date=date, leadtime=leadtime).values

    assert (value("2026-01-01", 0) == -10.0).all()
    assert (value("2026-02-01", 1) == -5.0).all()
    assert (value("2026-03-01", 2) == 1.5).all()
    assert (value("2026-02-01", 0) == -4.0).all()
    # A valid month and lead time with no COG is empty, not filled
    assert np.isnan(value("2026-03-01", 0)).all()
    # The December 2025 issue was not asked for
    assert not (da == 99.0).any()


def test_seas5_t2m_stats_keep_negative_values_and_skip_missing_leadtimes():
    dates = [pd.Timestamp("2026-01-01"), pd.Timestamp("2026-02-01")]
    da, _ = stack_fake_cogs(dates)
    gdf = gpd.GeoDataFrame(
        {"geometry": [box(-1, -1, 1, 1)], "ADM1_PCODE": ["TST01"]}
    )

    df = fast_zonal_stats_runner(
        ds=da, gdf=gdf, adm_level=1, iso3="TST", save_to_database=False
    )

    # One row per COG that was read: no row for a lead time not yet released
    rows = {
        (r.issued_date, r.valid_date, int(r.leadtime)): r.mean
        for r in df.itertuples()
    }
    assert rows == {
        ("2026-01-01", "2026-01-01", 0): -10.0,
        ("2026-01-01", "2026-02-01", 1): -5.0,
        ("2026-01-01", "2026-03-01", 2): 1.5,
        ("2026-02-01", "2026-02-01", 0): -4.0,
    }
    assert (df["min"] == df["max"]).all()
    assert (df["count"] == 16).all()


def test_stack_cogs_refuses_a_dataset_without_a_loader():
    # A config file exists but nothing says how to read its COGs
    with patch(
        "src.utils.cog_utils.load_pipeline_config",
        return_value={"blob_prefix": PREFIX},
    ):
        with pytest.raises(ValueError, match="No COG loader"):
            stack_fake_cogs([pd.Timestamp("2026-01-01")], dataset="new")


def test_update_dates_default_is_the_most_recent_date_only():
    most_recent = pd.Timestamp("2026-11-01")
    assert get_update_dates(most_recent) == (most_recent, None)
    assert get_update_dates(most_recent, None) == (most_recent, None)
    assert generate_date_series(most_recent, None, "M") == [[most_recent]]


def test_update_dates_with_lookback_cover_issues_still_gaining_leadtimes():
    most_recent = pd.Timestamp("2026-11-01")
    start, end = get_update_dates(most_recent, 7)
    assert (start, end) == (pd.Timestamp("2026-04-01"), most_recent)

    dates = generate_date_series(start, end, "M")
    assert dates == [
        list(pd.date_range("2026-04-01", "2026-11-01", freq="MS"))
    ]

    # Across a year boundary
    start, _ = get_update_dates(pd.Timestamp("2026-03-01"), 7)
    assert start == pd.Timestamp("2025-08-01")


def test_seas5_t2m_config():
    config = load_pipeline_config("seas5_t2m")
    assert config["blob_prefix"] == PREFIX
    assert config["forecast"] is True
    assert config["frequency"] == "M"
    assert config["extra_dims"] == [{"leadtime": "int"}]
    assert config["update_lookback_months"] == 7
    # The test run must stay inside what the dev blob holds
    assert config["test"]["iso3s"] == ["AFG"]
    assert str(config["test"]["start_date"]) == "2016-01-01"
    assert str(config["test"]["end_date"]) == "2017-12-01"
    # Must not be a prefix of, or prefixed by, the precipitation COGs
    seas5_prefix = load_pipeline_config("seas5")["blob_prefix"]
    assert not seas5_prefix.startswith(config["blob_prefix"])
    assert not config["blob_prefix"].startswith(
        seas5_prefix.split("/")[0] + "/"
    )


@pytest.mark.parametrize("dataset", EXISTING_DATASETS)
def test_existing_datasets_are_not_changed(dataset):
    config = load_pipeline_config(dataset)
    assert "update_lookback_months" not in config
    assert "polygon_metadata" not in config


def test_polygon_metadata_datasets_are_the_existing_ones():
    # `seas5_t2m` has no columns in the `polygon` table, so including it in
    # an `--update-metadata` run would fail the insert for every dataset
    assert sorted(get_available_datasets()) == sorted(EXISTING_DATASETS)


def unique_key(dataset):
    config = load_pipeline_config(dataset)
    table = dataset_table(
        dataset, config["forecast"], parse_extra_dims(config)
    )
    ddl = str(CreateTable(table).compile(dialect=postgresql.dialect()))
    (line,) = [x for x in ddl.splitlines() if "UNIQUE" in x]
    return table, line.strip().rstrip(",")


def test_seas5_t2m_table_is_keyed_by_leadtime():
    # Without `leadtime` in the key, each lead time written for a valid month
    # would replace the one before it
    table, key = unique_key("seas5_t2m")
    assert key == (
        "CONSTRAINT seas5_t2m_valid_date_leadtime_pcode_key "
        "UNIQUE NULLS NOT DISTINCT (valid_date, pcode, leadtime)"
    )
    assert [c.name for c in table.columns] == [
        "iso3",
        "pcode",
        "valid_date",
        "issued_date",
        "leadtime",
        "adm_level",
        "mean",
        "median",
        "min",
        "max",
        "count",
        "sum",
        "std",
    ]


def test_table_keys_of_other_datasets():
    assert unique_key("era5")[1].endswith("(valid_date, pcode)")
    assert unique_key("imerg")[1].endswith("(valid_date, pcode)")
    assert unique_key("floodscan")[1].endswith("(valid_date, pcode, band)")
    assert unique_key("seas5")[1].endswith("(valid_date, pcode, leadtime)")


def test_sql_file_matches_the_table_the_code_defines():
    # The table is created by hand from helpers/seas5_t2m.sql, because the
    # pipeline's write role cannot create tables. If the file and the code
    # disagree, for example on the name of the unique key, every insert fails.
    sql = (
        Path(__file__).parents[1].joinpath("helpers/seas5_t2m.sql").read_text()
    )
    statements = [
        " ".join(
            line for line in s.splitlines() if not line.startswith("--")
        ).split()
        for s in sql.split(";")
    ]
    create, grant = [s for s in statements if s]

    table, _ = unique_key("seas5_t2m")
    ddl = str(CreateTable(table).compile(dialect=postgresql.dialect()))
    expected = ddl.replace("TABLE seas5_t2m", "TABLE public.seas5_t2m").split()
    assert create == expected
    assert " ".join(grant) == (
        'GRANT INSERT, UPDATE ON public.seas5_t2m TO :"write_role"'
    )
