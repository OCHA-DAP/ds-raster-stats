import ctypes
import logging
import multiprocessing
import sys
import traceback
from concurrent.futures import ProcessPoolExecutor, as_completed
from multiprocessing import active_children, current_process

import coloredlogs
import geopandas as gpd
import pandas as pd
from sqlalchemy import create_engine

from src.config.settings import (
    LOG_LEVEL,
    NUM_PROCESSES,
    UPSAMPLED_RESOLUTION,
    config_pipeline,
)
from src.utils.cog_utils import stack_cogs
from src.utils.database_utils import (
    create_dataset_table,
    create_qa_table,
    db_engine_url,
    insert_qa_table,
    postgres_upsert,
)
from src.utils.inputs import cli_args
from src.utils.iso3_utils import create_iso3_df, get_iso3_data, load_shp_cached
from src.utils.metadata_utils import process_polygon_metadata
from src.utils.raster_utils import fast_zonal_stats_runner, prep_raster

logger = logging.getLogger(__name__)
coloredlogs.install(level=LOG_LEVEL, logger=logger)


def setup_logger(name, level=logging.INFO):
    """Function to setup a logger that prints to console"""
    logger = logging.getLogger(name)
    logger.setLevel(level)
    coloredlogs.install(level=level, logger=logger)

    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        formatter = logging.Formatter(
            "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)

    return logger


def release_freed_memory():
    """
    Return the memory freed since the last call to the operating system.

    On Linux, glibc keeps the memory that the stats steps free instead of
    returning it, so a worker's memory grows with every country it
    processes (about 0.3 GB per country in a test on Databricks, see
    ds-raster-stats#55) until a long run is killed for running out of
    memory. ``malloc_trim(0)`` returns it. macOS returns freed memory on
    its own and has no ``malloc_trim``.
    """
    if sys.platform.startswith("linux"):
        ctypes.CDLL("libc.so.6").malloc_trim(0)


def stats_functions(zonal_method):
    """
    The raster-preparation, stats and validation functions for a method.

    "legacy" upsamples to 0.05 degrees and rasterizes each admin unit
    (``raster_utils``), validating each row as it goes, so it needs no
    separate validation step. "weighted" computes stats at native
    resolution from exact coverage fractions (``zonal_utils``).

    ``zonal_utils`` is imported only for "weighted". It needs exactextract,
    which the Databricks jobs for the legacy datasets don't install, so a
    top-level import would make those jobs fail at start-up.
    """
    if zonal_method == "weighted":
        from src.utils.zonal_utils import (
            clip_raster,
            validate_stats_df,
            zonal_stats_runner,
        )

        return clip_raster, zonal_stats_runner, validate_stats_df
    if zonal_method == "legacy":
        return prep_raster, fast_zonal_stats_runner, None
    raise ValueError(f"Unknown zonal_method `{zonal_method}`")


def process_chunk(
    dates,
    dataset,
    mode,
    df_iso3s,
    engine_url,
    chunksize,
    forecast,
    zonal_method,
):
    prepare_raster, stats_runner, validate = stats_functions(zonal_method)
    process_name = current_process().name
    logger = setup_logger(f"{process_name}: {dataset}_{dates[0]}")
    logger.info(
        f"""
        Starting processing for {len(dates)} dates for {dataset}
        between {dates[0].strftime('%Y-%m-%d')} to {dates[-1].strftime('%Y-%m-%d')}
        """
    )

    engine = create_engine(engine_url)
    ds = stack_cogs(dates, dataset, mode)

    try:
        for _, row in df_iso3s.iterrows():
            iso3 = row["iso3"]
            max_adm = row["max_adm_level"]

            # Coverage check for specific datasets
            if dataset in df_iso3s.keys():
                if not row[dataset]:
                    logger.info(f"Skipping {iso3}...")
                    continue
            release_freed_memory()
            logger.info(f"Processing data for {iso3}...")

            shp_dir = load_shp_cached(iso3, mode)
            gdf = gpd.read_file(f"{shp_dir}/{iso3.lower()}_adm0.shp")
            try:
                ds_clipped = prepare_raster(ds, gdf, logger=logger)
            except Exception as e:
                logger.error(f"Error preparing raster for {iso3}: {e}")
                stack_trace = traceback.format_exc()
                insert_qa_table(iso3, None, dataset, e, stack_trace, engine)
                continue

            try:
                all_results = []
                for adm_level in range(max_adm + 1):
                    gdf = gpd.read_file(
                        f"{shp_dir}/{iso3.lower()}_adm{adm_level}.shp"
                    )
                    logger.debug(f"Computing stats for adm{adm_level}...")
                    df_results = stats_runner(
                        ds_clipped,
                        gdf,
                        adm_level,
                        iso3,
                        logger=logger,
                    )
                    if df_results is not None:
                        all_results.append(df_results)
                if not all_results:
                    continue
                df_all_results = pd.concat(all_results, ignore_index=True)
                if validate is not None:
                    validate(df_all_results, forecast)
                logger.debug(
                    f"Writing {len(df_all_results)} rows to database..."
                )
                df_all_results.to_sql(
                    f"{dataset}",
                    con=engine,
                    if_exists="append",
                    index=False,
                    chunksize=chunksize,
                    method=postgres_upsert,
                )
            except Exception as e:
                logger.error(f"Error calculating stats for {iso3}: {e}")
                stack_trace = traceback.format_exc()
                insert_qa_table(
                    iso3, adm_level, dataset, e, stack_trace, engine
                )
                continue
            # Clear memory
            del ds_clipped

    finally:
        engine.dispose()


def build_tasks(date_chunks, df_iso3s, num_processes, split_countries=True):
    """
    Build (dates, df_iso3s) work items for the process pool.

    Date chunks are the primary unit of parallelism. When there are
    fewer chunks than workers (e.g. the daily/monthly update runs,
    which have a single date), countries are also split across workers
    so the run still parallelizes.

    With ``split_countries=False`` there is one task per date chunk, each
    with every country, as before the weighted method. The legacy method
    uses that: splitting would run two workers at once on a daily update,
    each holding its own upsampled rasters, where today one does the work.
    """
    if not len(df_iso3s):
        # never a valid production state: a typo'd sel_iso3s or the wrong
        # DB would otherwise look identical to a completed run
        raise ValueError(
            "No countries selected -- check public.iso3 and any "
            "configured iso3s filter"
        )
    if not date_chunks:
        logger.warning("No dates to process; nothing to do")
        return []
    if not split_countries:
        return [(dates, df_iso3s) for dates in date_chunks]
    n_groups = min(
        -(-num_processes // len(date_chunks)),  # ceil division
        len(df_iso3s),
    )
    iso3_groups = [
        df_iso3s.iloc[i::n_groups].reset_index(drop=True)
        for i in range(n_groups)
    ]
    tasks = []
    for i, dates in enumerate(date_chunks):
        for group in iso3_groups:
            # Rotate the country order per chunk so concurrent workers
            # start on different countries -- this spreads out boundary
            # downloads and weight-matrix builds instead of having
            # every worker compute the same country at the same time
            offset = (i * max(1, len(group) // num_processes)) % max(
                1, len(group)
            )
            rotated = pd.concat(
                [group.iloc[offset:], group.iloc[:offset]]
            ).reset_index(drop=True)
            tasks.append((dates, rotated))
    return tasks


def build_process_args(
    config, df_iso3s, dataset, mode, engine_url, chunksize, num_processes
):
    """
    The arguments of each ``process_chunk`` call, one tuple per task.

    The dataset's ``zonal_method`` goes to every task, and decides how the
    tasks are built: only "weighted" runs split countries across workers.
    """
    zonal_method = config["zonal_method"]
    tasks = build_tasks(
        config["date_chunks"],
        df_iso3s,
        num_processes,
        split_countries=zonal_method == "weighted",
    )
    return [
        (
            dates,
            dataset,
            mode,
            df_iso3s_group,
            engine_url,
            chunksize,
            config["forecast"],
            zonal_method,
        )
        for dates, df_iso3s_group in tasks
    ]


def run_tasks(func, process_args, num_processes):
    """
    Run ``func(*args)`` for each ``args`` in ``process_args`` in
    ``num_processes`` worker processes, and fail as soon as one task fails.

    Not ``multiprocessing.Pool``: when a worker dies (e.g. the kernel kills
    it for running out of memory), ``Pool`` starts a new worker and waits
    forever for the lost task, so the run hangs until the job's timeout.
    ``ProcessPoolExecutor`` raises ``BrokenProcessPool`` instead. On any
    failure the other workers are stopped too, so the run fails now rather
    than after the remaining tasks finish.

    The workers are forked explicitly. Spawned and forkserver workers
    import ``__main__`` again to find ``func``, and Databricks runs this
    script with no ``__main__.__file__``, so they can't find it. Python
    3.14 makes forkserver the default on Linux.

    The first element of each ``args`` is the task's list of dates, which
    the error message names.
    """
    context = multiprocessing.get_context("fork")
    with ProcessPoolExecutor(num_processes, mp_context=context) as executor:
        futures = {
            executor.submit(func, *args): args[0] for args in process_args
        }
        for future in as_completed(futures):
            try:
                future.result()
            except Exception as e:
                logger.error(
                    f"{type(e).__name__} in the task for dates from "
                    f"{futures[future][0]:%Y-%m-%d}, stopping all workers"
                )
                executor.shutdown(wait=False, cancel_futures=True)
                for process in active_children():
                    process.terminate()
                raise


if __name__ == "__main__":
    args = cli_args()

    engine_url = db_engine_url(args.mode)
    engine = create_engine(engine_url)

    if args.update_metadata:
        logger.info("Updating metadata in Postgres database...")
        create_iso3_df(engine)
        process_polygon_metadata(
            engine,
            args.mode,
            upsampled_resolution=UPSAMPLED_RESOLUTION,
            sel_iso3s=None,
        )
        sys.exit(0)

    dataset = args.dataset
    logger.info("Determining pipeline configuration...")

    create_qa_table(engine)
    config = config_pipeline(
        dataset,
        args.test,
        args.update_stats,
        args.mode,
        args.backfill,
        engine,
    )
    create_dataset_table(
        dataset, engine, config["forecast"], config["extra_dims"]
    )
    df_iso3s = get_iso3_data(config["sel_iso3s"], engine)
    engine.dispose()
    date_chunks = config["date_chunks"]

    # Fail here, before any worker starts, if the method's dependencies
    # are missing (exactextract for "weighted")
    stats_functions(config["zonal_method"])

    num_processes = args.num_processes or NUM_PROCESSES
    process_args = build_process_args(
        config,
        df_iso3s,
        dataset,
        args.mode,
        engine_url,
        args.chunksize,
        num_processes,
    )
    logger.info(
        f"Processing {len(date_chunks)} date chunks "
        f"({len(process_args)} tasks) with {num_processes} processes, "
        f"zonal_method={config['zonal_method']}"
    )

    run_tasks(process_chunk, process_args, num_processes)

    logger.info("Done calculating and saving stats.")
