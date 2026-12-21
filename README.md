# Raster Statistics Pipelines

This repo contains code to calculate raster (or zonal) statistics from internal stores of gridded datasets.

## Methodology

There are two methods, and each dataset's config (`src/config/*.yml`)
chooses one with `zonal_method`:

| `zonal_method` | Datasets | How |
|---|---|---|
| `legacy` | `era5`, `seas5`, `imerg`, `floodscan` | Upsample each raster to 0.05° and include whole upsampled pixels by centroid (`src/utils/raster_utils.py`) |
| `weighted` | `seas5_t2m` | Exact coverage fractions at native resolution (`src/utils/zonal_utils.py`) |

**A table holds one method only.** The values of the two methods differ
slightly (see the [method-change page](https://ocha-dap.github.io/ds-raster-stats/method-change/)),
and nothing in a row records which method made it, so a table that mixed
them could not be compared with its own history. So `zonal_method` is
set in each dataset's config, where it records the method the whole table
was computed with, and there is no command-line option for it. Every
dataset config must set it: a run refuses a config without it.

Moving an existing dataset to `weighted` means recomputing its table in
full. A dataset always writes to the table named after it, so the order
matters: pause the dataset's job, rename its table to `{dataset}_legacy`
(and its unique constraint `{dataset}_valid_date_leadtime_pcode_key` and
any indexes, whose names Postgres doesn't change with the table's and
which the fresh table would clash with), merge the `zonal_method` change, run the full archive (which creates a
fresh table), then resume the job. Merging the config change while the
job still runs on the old table would upsert `weighted` rows into it.

**`weighted`:** for each (country, admin level) a sparse weight matrix is
built once with [`exactextract`](https://github.com/isciences/exactextract)
— entry `(admin, pixel)` is the fraction of the pixel's area covered by
the admin polygon — and all statistics for every date (and
leadtime/band) slice are then computed at once from that matrix.
`mean`/`sum`/`std`/`median` are coverage-weighted; `min`/`max` are taken
over all pixels with any coverage; `count`/`sum` are scaled to the
equivalent number of 0.05° pixels for continuity with the `legacy`
values. The weight matrices are cached under the system temp dir
(configurable via `WEIGHTS_CACHE_DIR`) and are reused across date
chunks, worker processes, and runs on the same machine. A Databricks job
for a `weighted` dataset needs `exactextract==0.3.0` in its library list;
jobs for `legacy` datasets don't. `requirements.txt` also pins
`scipy==1.15.3` and `affine==2.3.1`, for the Python 3.10 reasons given
there; on a Python 3.11 runtime adding them to the job is a precaution.

`--update-metadata` always uses the `legacy` code.

## Usage

This pipeline can be run from the command line by calling `python run_raster_stats.py` with appropriate input args:

```
usage: run_raster_stats.py [-h] [--mode {local,dev,prod}] [--test] {seas5,seas5_t2m,era5,imerg,floodscan}

positional arguments:
  {seas5,seas5_t2m,era5,imerg,floodscan}    Dataset for which to calculate raster stats

options:
  -h, --help            show this help message and exit
  --mode {local,dev,prod}, -m {local,dev,prod}
                        Run the pipeline in 'local', 'dev', or 'prod' mode.
  --update-stats        Calculate stats against the latest COG for a given dataset.
  --backfill            Whether to check and backfill for any missing dates.
  --update-metadata     Update the iso3 and polygon metadata tables.
  --test                Processes a smaller subset of the source data. Use to test the pipeline.
  --num-processes       Number of worker processes (default: NUM_PROCESSES env var, or 2).
                        Each worker persists its own COG stack, so this drives peak memory.
```

Work is parallelized across date chunks. For `weighted` datasets it is
also split across countries when there are fewer chunks than workers
(e.g. the daily / monthly update runs); `legacy` datasets keep one task
per date chunk.

## Development Setup

1. Clone this repository and create a virtual Python (3.12.4) environment:

```
git clone https://github.com/OCHA-DAP/ds-raster-stats.git
python3 -m venv venv
source venv/bin/activate
```

2. Install Python dependencies:

```
pip install -r requirements.txt
pip install -r requirements-dev.txt
pip install -e .
```

3. Create a local `.env` file with the following environment variables:

```
# Connection to Azure blob storage
DSCI_AZ_BLOB_DEV_SAS=<provided-on-request>
DSCI_AZ_BLOB_DEV_SAS_WRITE=<provided-on-request>
DSCI_AZ_BLOB_PROD_SAS=<provided-on-request>
DSCI_AZ_BLOB_PROD_SAS_WRITE=<provided-on-request>

# Connection to the rasterstats Postgres databases
DSCI_AZ_DB_DEV_UID_WRITE=<provided-on-request>
DSCI_AZ_DB_DEV_PW_WRITE=<provided-on-request>
DSCI_AZ_DB_DEV_HOST=<provided-on-request>
DSCI_AZ_DB_PROD_HOST=<provided-on-request>
DSCI_AZ_DB_PROD_UID_WRITE=<provided-on-request>
DSCI_AZ_DB_PROD_PW_WRITE=<provided-on-request>
```

The scheduled runs are the `Raster Stats {FLOODSCAN,IMERG,ERA5,SEAS5}` Databricks
jobs (chained from the `Run *` jobs in ds-raster-pipelines); they run on the
shared Job Compute policy, which injects all of the variables above from the
`dsci` secret scope.

### Pre-Commit

All code is formatted according to black and flake8 guidelines. The repo is set-up to use pre-commit. Before you start developing in this repository, you will need to run

```
pre-commit install
```

You can run all hooks against all your files using

```
pre-commit run --all-files
```

### Table constraints
The table constraints are added automatically to new tables when they are created, however if an existing table needs to be updated then the scripts available in `tables_constraints.sql` can be run in order to have the constraints added. For dev and production this update requires permission to update table as admin.

### New tables
The pipeline creates the table for a new dataset on its first run, if the role it writes with has `CREATE` on the `public` schema. Where it does not, a role that can has to create the table once and grant the write role `INSERT` and `UPDATE` on it. `helpers/seas5_t2m.sql` records the table for `seas5_t2m`, and the `(iso3, adm_level)` index to create after the first full load, which no code creates.

### `sum` for temperature
Every table has the same statistics columns. For temperature (`seas5_t2m`) `sum` is the sum of pixel values in degrees Celsius, which has no physical meaning. Use `mean`.
