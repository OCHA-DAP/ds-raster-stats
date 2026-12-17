import faulthandler
import logging
import resource
import sys
import traceback
from concurrent.futures import ProcessPoolExecutor, as_completed
from multiprocessing import active_children, current_process

import coloredlogs
import geopandas as gpd
import pandas as pd
from sqlalchemy import create_engine, text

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
from src.utils.zonal_utils import (
    clip_raster,
    validate_stats_df,
    zonal_stats_runner,
)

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


def process_chunk(
    dates, dataset, mode, df_iso3s, engine_url, chunksize, forecast
):
    # Print a traceback if a C extension crashes the worker (otherwise it
    # dies without a trace)
    faulthandler.enable()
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
            # ru_maxrss is in kilobytes on Linux, bytes on macOS
            peak_gb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / (
                1e9 if sys.platform == "darwin" else 1e6
            )
            logger.info(
                f"Processing data for {iso3}... "
                f"(worker peak memory so far {peak_gb:.2f} GB)"
            )

            shp_dir = load_shp_cached(iso3, mode)
            gdf = gpd.read_file(f"{shp_dir}/{iso3.lower()}_adm0.shp")
            try:
                ds_clipped = clip_raster(ds, gdf, logger=logger)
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
                    df_results = zonal_stats_runner(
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
                validate_stats_df(df_all_results, forecast)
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


def build_tasks(date_chunks, df_iso3s, num_processes, max_countries=None):
    """
    Build (dates, df_iso3s) work items for the process pool.

    Date chunks are the primary unit of parallelism. When there are
    fewer chunks than workers (e.g. the daily/monthly update runs,
    which have a single date), countries are also split across workers
    so the run still parallelizes. With ``max_countries``, countries are
    also split so that no task has more than that many.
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
    n_groups = min(
        -(-num_processes // len(date_chunks)),  # ceil division
        len(df_iso3s),
    )
    if max_countries:
        n_groups = max(n_groups, -(-len(df_iso3s) // max_countries))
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


def drop_completed(tasks, existing_dates):
    """
    For --resume: drop the countries that already have rows for every
    date of their task, and the tasks left with no countries.

    A country's rows for a task are written in a single transaction
    (pandas ``to_sql``), so rows for every date of the task mean the
    country finished it. A country with rows for only some of the dates
    (e.g. from an earlier run with different chunks) is kept.

    Parameters
    ----------
    tasks : list of (dates, pandas.DataFrame)
        Work items from ``build_tasks``.
    existing_dates : dict
        Maps iso3 to the set of dates (``pd.Timestamp``) that it already
        has rows for.

    Returns
    -------
    tuple of (list, int)
        The remaining tasks, and the number of (task, country) pairs
        dropped.
    """
    remaining, n_dropped = [], 0
    for dates, df_iso3s in tasks:
        needed = set(pd.to_datetime(dates))
        done = df_iso3s["iso3"].map(
            lambda iso3: needed <= existing_dates.get(iso3, set())
        )
        n_dropped += int(done.sum())
        if not done.all():
            remaining.append((dates, df_iso3s[~done].reset_index(drop=True)))
    return remaining, n_dropped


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
    date_chunks = config["date_chunks"]

    num_processes = args.num_processes or NUM_PROCESSES
    tasks = build_tasks(
        date_chunks, df_iso3s, num_processes, args.max_countries_per_task
    )
    if args.resume:
        date_col = "issued_date" if config["forecast"] else "valid_date"
        with engine.connect() as con:
            df_existing = pd.read_sql_query(
                text(
                    f"SELECT iso3, {date_col} FROM {dataset} "
                    f"GROUP BY iso3, {date_col}"
                ),
                con,
            )
        existing_dates = {
            iso3: set(pd.to_datetime(group[date_col]))
            for iso3, group in df_existing.groupby("iso3")
        }
        n_pairs = sum(len(group) for _, group in tasks)
        tasks, n_dropped = drop_completed(tasks, existing_dates)
        logger.info(
            f"--resume: skipping {n_dropped} of {n_pairs} (task, country) "
            f"pairs that are already in `{dataset}`"
        )
    logger.info(
        f"Processing {len(date_chunks)} date chunks "
        f"({len(tasks)} tasks) with {num_processes} processes"
    )

    process_args = [
        (
            dates,
            dataset,
            args.mode,
            df_iso3s_group,
            engine_url,
            args.chunksize,
            config["forecast"],
        )
        for dates, df_iso3s_group in tasks
    ]

    # The worker processes are forked and each opens its own connections.
    # Close the ones this process holds first: a connection shared across the
    # fork is closed by every worker, which breaks it for the others.
    engine.dispose()

    # Run the tasks in rounds of num_processes, each round with newly forked
    # workers that exit when it ends. A worker's memory grows with every
    # country it processes (about 0.25 GB each on Databricks), so workers
    # that live for a whole backfill run out of memory; ending them after
    # each round returns their memory to the system. With
    # --max-countries-per-task this caps each worker's memory. (The
    # executor's max_tasks_per_child would recycle per task, but it needs
    # spawned workers, and on Databricks those can't find functions defined
    # in this script.)
    #
    # Not multiprocessing.Pool: when a worker dies (e.g. the kernel kills it
    # for running out of memory), Pool replaces it and waits forever for the
    # lost task, so the run hangs until its timeout. The executor raises
    # BrokenProcessPool instead. On any failure, stop the other workers too,
    # so the run fails now rather than after the remaining tasks finish.
    n_rounds = -(-len(process_args) // num_processes)
    for i in range(n_rounds):
        round_args = process_args[i * num_processes : (i + 1) * num_processes]
        logger.info(
            f"Round {i + 1} of {n_rounds}: {len(round_args)} tasks"
        )
        with ProcessPoolExecutor(len(round_args)) as executor:
            futures = {
                executor.submit(process_chunk, *task_args): task_args[0]
                for task_args in round_args
            }
            for future in as_completed(futures):
                try:
                    future.result()
                except Exception as e:
                    logger.error(
                        f"{type(e).__name__} in the task for dates from "
                        f"{futures[future][0]:%Y-%m-%d}; stopping all workers"
                    )
                    executor.shutdown(wait=False, cancel_futures=True)
                    for process in active_children():
                        process.terminate()
                    raise

    logger.info("Done calculating and saving stats.")
