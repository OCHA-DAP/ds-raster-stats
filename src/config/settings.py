import logging
import os
from datetime import date, timedelta

import coloredlogs
import pandas as pd
import yaml
from dotenv import load_dotenv

from src.utils.general_utils import (
    get_missing_dates,
    get_most_recent_date,
    parse_extra_dims,
)

load_dotenv()


UPSAMPLED_RESOLUTION = 0.05
LOG_LEVEL = "DEBUG"
# Each worker stacks and persists its own COGs, so this multiplies peak
# memory. 2 matches the previous behaviour; raise it with --num-processes
# or $NUM_PROCESSES where memory allows.
NUM_PROCESSES = int(os.getenv("NUM_PROCESSES", "2"))
AZURE_DB_UID_DEV = os.getenv("DSCI_AZ_DB_DEV_UID_WRITE")
AZURE_DB_UID_PROD = os.getenv("DSCI_AZ_DB_PROD_UID_WRITE")
AZURE_DB_PW_DEV = os.getenv("DSCI_AZ_DB_DEV_PW_WRITE")
AZURE_DB_PW_PROD = os.getenv("DSCI_AZ_DB_PROD_PW_WRITE")
# The host comes from the same DSCI_AZ_DB_*_HOST variables ocha-stratus uses
# (injected by the Databricks Job Compute policy). The servers are reachable
# only through their private endpoints, which have no DNS name, so the secret
# holds the endpoint IP; the FQDN fallback only covers local .env files that
# predate the HOST variables.
AZURE_DB_HOST_DEV = os.getenv(
    "DSCI_AZ_DB_DEV_HOST", "chd-rasterstats-dev.postgres.database.azure.com"
)
AZURE_DB_HOST_PROD = os.getenv(
    "DSCI_AZ_DB_PROD_HOST", "chd-rasterstats-prod.postgres.database.azure.com"
)
DATABASES = {
    "local": "sqlite:///chd-rasterstats-local.db",
    "dev": f"postgresql+psycopg2://{AZURE_DB_UID_DEV}:{AZURE_DB_PW_DEV}@{AZURE_DB_HOST_DEV}/postgres",  # noqa
    "prod": f"postgresql+psycopg2://{AZURE_DB_UID_PROD}:{AZURE_DB_PW_PROD}@{AZURE_DB_HOST_PROD}/postgres",  # noqa
}


logger = logging.getLogger(__name__)
coloredlogs.install(level=LOG_LEVEL, logger=logger)


# How zonal stats are computed. "legacy" upsamples each raster to
# UPSAMPLED_RESOLUTION and rasterizes the admin units; "weighted" uses
# exact coverage fractions at native resolution (src/utils/zonal_utils.py).
# A dataset's table must hold one method only, so each dataset's config
# sets `zonal_method` to the method its whole table was computed with.
# Changing it for an existing dataset means recomputing that table in full.
# Every dataset config must set it.
ZONAL_METHODS = ("legacy", "weighted")


def get_zonal_method(config):
    """
    The zonal-stats method a dataset config sets.

    Raises ValueError if the config doesn't set one, or sets another value.
    There is no default: a dataset whose config forgot the key would
    otherwise be computed with whichever method the default named, with no
    error, whatever method its table holds.
    """
    if "zonal_method" not in config:
        raise ValueError(
            "The dataset's config must set zonal_method to one of "
            f"{ZONAL_METHODS}: the method its whole table is computed with"
        )
    zonal_method = config["zonal_method"]
    if zonal_method not in ZONAL_METHODS:
        raise ValueError(
            f"zonal_method must be one of {ZONAL_METHODS}, "
            f"not `{zonal_method}`"
        )
    return zonal_method


def load_pipeline_config(pipeline_name):
    config_path = os.path.join(
        os.path.dirname(__file__), f"{pipeline_name}.yml"
    )
    with open(config_path, "r") as config_file:
        config = yaml.safe_load(config_file)
    return config


def config_pipeline(dataset, test, update, mode, backfill, engine):
    """
    Configure pipeline parameters based on dataset configuration and runtime flags.
    Also logs an overall summary of the pipeline run.

    Parameters
    ----------
    dataset : str
        Name of the dataset to process
    test : bool
        If True, use test configuration parameters
    update : bool
        If True, start from most recent date
    mode : str
        Pipeline execution mode
    backfill : bool
        If True, include missing dates in processing
    engine : SQLEngine
        Database connection for retrieving missing dates

    Returns
    -------
    dict
        Dictionary containing
            dates : list of list of datetime.date
                Chunked list of dates to process
            forecast : dict
                Forecast configuration parameters
            sel_iso3s : list or None
                Selected ISO3 country codes, if any
            extra_dims : dict
                Additional dimension parameters
            zonal_method : str
                "legacy" or "weighted"; see ZONAL_METHODS
    """
    config = load_pipeline_config(dataset)
    config_section = config["test"] if test else config

    output_config = {}
    output_config["forecast"] = config["forecast"]
    output_config["zonal_method"] = get_zonal_method(config)
    output_config["extra_dims"] = parse_extra_dims(config)
    output_config["sel_iso3s"] = config_section.get("iso3s")

    start_date = config_section["start_date"]
    end_date = config_section.get("end_date")
    frequency = config["frequency"]

    # Now work on getting the dates to process
    if not end_date:
        end_date = date.today() - timedelta(days=1)
    missing_dates = None
    if backfill:
        missing_dates = get_missing_dates(
            engine,
            dataset,
            start_date,
            end_date,
            frequency,
            config["forecast"],
            config.get("complete_leadtimes"),
        )

    # TODO: Updating by getting the most recent COG is a bit of a shortcut...
    if update:
        start_date = get_most_recent_date(mode, config["blob_prefix"])
        end_date = None

    dates = generate_date_series(
        start_date, end_date, frequency, missing_dates
    )
    output_config["date_chunks"] = dates

    # Configuration report
    logger.info("=" * 50)
    logger.info("Pipeline Configuration Summary:")
    logger.info("=" * 50)
    logger.info(f"Dataset: {dataset.upper()}")
    logger.info(f"Mode: {mode}")
    logger.info(f"Zonal method: {output_config['zonal_method']}")
    if update:
        logger.info(
            f"Run: Updating latest stats -- {start_date.strftime('%Y-%m-%d')}"
        )
    else:
        logger.info(
            f"Run: Archival update from {start_date.strftime('%Y-%m-%d')} to {end_date.strftime('%Y-%m-%d')}"
        )
    logger.info(f"Total Date Chunks: {len(dates)}")
    logger.info(f"Total Dates: {sum(len(chunk) for chunk in dates)}")
    logger.info(f"Checked for missing dates: {backfill}")
    if backfill:
        logger.info(f"{len(missing_dates)} missing dates found")
        for date_ in missing_dates:
            logger.info(f" - {date_.strftime('%Y-%m-%d')}")
    if output_config["sel_iso3s"]:
        sel_iso3s = output_config["sel_iso3s"]
        logger.info(f"Filtering for ISO3 codes: {sel_iso3s}")

    logger.info("=" * 50)

    return output_config


def generate_date_series(
    start_date, end_date, frequency="D", missing_dates=None, chunk_size=100
):
    """Generate a sorted list of dates partitioned into chunks.

    Parameters
    ----------
    start_date : str or datetime
        Start date in 'YYYY-MM-DD' format if string
    end_date : str or datetime
        End date in 'YYYY-MM-DD' format if string, or None for single date
    frequency : str, default='D'
        Date frequency, either 'D' for daily or 'M' for monthly
    missing_dates : list, optional
        Additional dates to include in the series
    chunk_size : int, default=100
        Maximum number of dates per chunk

    Returns
    -------
    list of list of datetime.date
        List of date chunks, where each chunk contains up to chunk_size dates,
        sorted in ascending order with duplicates removed
    """
    if not end_date:
        dates = [start_date]
    else:
        dates = list(
            pd.date_range(
                start_date,
                end_date,
                freq="MS" if frequency == "M" else frequency,
            )
        )
    if missing_dates:
        dates.extend(missing_dates)
    dates = sorted(list(set(dates)))
    return [
        dates[i : i + chunk_size] for i in range(0, len(dates), chunk_size)
    ]
