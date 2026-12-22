import logging

import coloredlogs
import rioxarray as rxr
import tqdm
import xarray as xr

from src.config.settings import LOG_LEVEL, load_pipeline_config
from src.utils.cloud_utils import get_cog_url, get_container_client
from src.utils.general_utils import parse_date

logger = logging.getLogger(__name__)
coloredlogs.install(level=LOG_LEVEL, logger=logger)


def process_imerg(cog_name, mode):
    """
    Processes an IMERG Cloud Optimized GeoTIFF (COG) file
    and prepares it to be stacked.

    Parameters
    ----------
    cog_name : str
        The name of the IMERG COG file
    mode : str
        Storage mode from where to access the data. local/dev/prod

    Returns
    -------
    xarray.DataArray
        A data array with the contents of the IMERG COG file, with an additional 'date' dimension
        based on the filename. The data array is persisted in memory for efficient access.
    """
    da_in = get_cog_da(cog_name, mode)

    year_valid = da_in.attrs["year_valid"]
    month_valid = str(da_in.attrs["month_valid"]).zfill(2)
    date_valid = str(da_in.attrs["date_valid"]).zfill(2)
    date_in = f"{year_valid}-{month_valid}-{date_valid}"

    da_in = da_in.squeeze(drop=True)
    da_in["date"] = date_in
    da_in = da_in.expand_dims(["date"])

    da_in = da_in.persist()
    return da_in


def process_era5(cog_name, mode):
    """
    Processes an ERA5 Cloud Optimized GeoTIFF (COG) file
    and prepares it to be stacked.

    Parameters
    ----------
    cog_name : str
        The name of the ERA5 COG file
    mode : str
        Storage mode from where to access the data. local/dev/prod

    Returns
    -------
    xarray.DataArray
        A data array with the contents of the ERA5 COG file, with an additional 'date' dimension
        based on the filename. The data array is persisted in memory for efficient access.
    """
    da_in = get_cog_da(cog_name, mode)

    year_valid = da_in.attrs["year_valid"]
    month_valid = str(da_in.attrs["month_valid"]).zfill(2)
    date_in = f"{year_valid}-{month_valid}-01"

    da_in = da_in.squeeze(drop=True)
    da_in["date"] = date_in
    da_in = da_in.expand_dims(["date"])

    da_in = da_in.persist()
    return da_in


def process_seas5(cog_name, mode):
    """
    Processes a SEAS5 Cloud Optimized GeoTIFF (COG) file
    and prepares it to be stacked.

    Parameters
    ----------
    cog_name : str
        The name of the SEAS5 COG file
    mode : str
        Storage mode from where to access the data. local/dev/prod

    Returns
    -------
    xarray.DataArray
        A data array with the contents of the SEAS5 COG file, with an additional 'date' dimension
        based on the filename. The data array is persisted in memory for efficient access.
    """
    da_in = get_cog_da(cog_name, mode)

    year_valid = da_in.attrs["year_valid"]
    month_valid = str(da_in.attrs["month_valid"]).zfill(2)
    date_in = f"{year_valid}-{month_valid}-01"

    da_in = da_in.squeeze(drop=True)
    da_in["date"] = date_in
    da_in["leadtime"] = da_in.attrs["leadtime"]
    da_in = da_in.expand_dims(["date", "leadtime"])
    return da_in


def get_cog_da(cog_name, mode):
    cog_url = get_cog_url(mode, cog_name)
    da_in = rxr.open_rasterio(cog_url, chunks="auto")
    return da_in


def process_floodscan(cog_name, mode):
    da_in = get_cog_da(cog_name, mode)

    year_valid = da_in.attrs["year_valid"]
    month_valid = str(da_in.attrs["month_valid"]).zfill(2)
    date_valid = str(da_in.attrs["date_valid"]).zfill(2)
    date_in = f"{year_valid}-{month_valid}-{date_valid}"

    da_in = da_in.squeeze(drop=True)
    da_in["date"] = date_in
    da_in = da_in.expand_dims(["date"])

    da_in = da_in.persist()
    return da_in


def stack_cogs(dates, dataset, mode="dev"):
    """
    Stack Cloud Optimized GeoTIFFs (COGs) for a specified date range into an xarray Dataset.

    This function retrieves and stacks COGs from a cloud storage container for a given dataset and
    list of dates, and returns the stacked data as an `xarray.Dataset`. The data is accessed remotely
    and processed into a single `Dataset` with the dimension `date` as the stacking dimension.

    Parameters
    ----------
    dates : list
        The list of dates for which we want to load in COGs
    dataset : str, optional
        The name of the dataset to retrieve COGs from. Options include "floodscan", "era5", "imerg", and "seas5".
    mode : str, optional
        The environment mode to use when accessing the cloud storage container. May be "dev", "prod", or "local".

    Returns
    -------
    xarray.Dataset
        A Dataset containing the stacked COG data, with time as the stacking dimension.
    """
    # We don't have data stored locally, so will read from dev
    if mode == "local":
        logger.info(
            "Retrieving data from `dev` Azure blob when running in `local` mode."
        )
        mode = "dev"

    container_client = get_container_client(mode, "raster")

    try:
        config = load_pipeline_config(dataset)
        prefix = config["blob_prefix"]
    except Exception:
        logger.error(
            "Input `dataset` must be one of `floodscan`, `era5`, `seas5`, or `imerg`."
        )

    cogs_list = [
        x.name
        for x in container_client.list_blobs(name_starts_with=prefix)
        if (parse_date(x.name) in (dates))
    ]

    logger.debug(f"Processing {len(cogs_list)} cog(s):")
    for cog in cogs_list:
        logger.debug(f" - {cog}")

    if len(cogs_list) != len(dates):
        logger.warning("Not all COGs available, given input dates")
    if len(cogs_list) == 0:
        raise Exception(f"No COGs found to process for dates: {dates}")

    process_fns = {
        "era5": process_era5,
        "seas5": process_seas5,
        "seas5_t2m": process_seas5,
        "imerg": process_imerg,
        "floodscan": process_floodscan,
    }
    if dataset not in process_fns:
        raise ValueError(f"No COG loader for dataset `{dataset}`")
    process_fn = process_fns[dataset]

    # Opens are lazy (`chunks="auto"` reads metadata only), so the bulk
    # transfer happens later, per country, in prep/clip. Threading these
    # opens measured no gain on either a home connection or Azure-internal
    # job compute, so they stay serial.
    # Only show progress bar if running in interactive mode (ie. locally)
    cogs_iter = tqdm.tqdm(cogs_list) if mode == "local" else cogs_list
    das = [process_fn(cog, mode) for cog in cogs_iter]

    # Note that we're dropping all attributes here
    ds = xr.combine_by_coords(das, combine_attrs="drop")
    return ds


# TODO: Might not scale well as we get more files in the blob
def get_most_recent_date(mode, name_prefix, dataset):
    """
    Find files with the most recent date in their filename from Azure blob storage.

    This function searches through Azure blob storage for files that start with the
    given prefix and match the date pattern for the specified dataset. It returns
    all files that match the most recent date found.

    Parameters
    ----------
    mode : str
        The mode in which the database is being accessed (e.g., 'local', 'dev').
    name_prefix : str
        The prefix of the filename before the date portion.
        For example, 'seas5/monthly/processed/precip_em_i'.
    dataset : str
        Type of dataset. Must be one of: 'imerg', 'era5', 'seas5'.
        This determines how the date is extracted from the filename.

    Returns
    -------
    list of str
        Names of all files that match the most recent date. Empty list if no
        matching files are found.
    """
    container_client = get_container_client(mode, "raster")
    blobs = container_client.list_blobs(name_starts_with=name_prefix)
    file_dates = {}

    for blob in blobs:
        try:
            date = parse_date(blob.name)
            file_dates[blob.name] = date
        except (ValueError, IndexError) as e:
            print(f"Skipping {blob.name}: {str(e)}")
            continue

    if not file_dates:
        return []

    most_recent_date = max(file_dates.values())

    return most_recent_date
