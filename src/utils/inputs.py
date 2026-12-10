import argparse


def positive_int(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError(f"must be 1 or more, got {value}")
    return number


def cli_args():
    """
    Sets the CLI arguments for running the raster stats data pipeline
    """
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "dataset",
        help="Dataset for which to calculate raster stats",
        choices=["seas5", "seas5_t2m", "era5", "imerg", "floodscan"],
        default=None,
        nargs="?",
    )
    parser.add_argument(
        "--mode",
        "-m",
        help="Run the pipeline in 'local', 'dev', or 'prod' mode.",
        type=str,
        choices=["local", "dev", "prod"],
        default="local",
    )
    parser.add_argument(
        "--test",
        help="""Processes a smaller subset of the source data. Use to test the pipeline.""",
        action="store_true",
    )
    parser.add_argument(
        "--update-stats",
        help="""Calculate stats against the latest COG for a given dataset.""",
        action="store_true",
    )
    parser.add_argument(
        "--update-metadata",
        help="Update the iso3 and polygon metadata tables.",
        action="store_true",
    )
    parser.add_argument(
        "--chunksize",
        help="Limit the SQL insert batches to an specific chunksize.",
        type=int,
        default=100000,
    )
    parser.add_argument(
        "--backfill",
        action="store_true",
        help="Whether to check and backfill for any missing dates",
    )
    parser.add_argument(
        "--processes",
        help="""Number of date chunks to process at the same time. Each process
        holds one chunk of rasters in memory.""",
        type=positive_int,
        default=2,
    )
    parser.add_argument(
        "--date-chunksize",
        help="""Number of dates in each chunk. Smaller chunks use less memory
        per process and give more chunks to run in parallel.""",
        type=positive_int,
        default=100,
    )
    return parser.parse_args()
