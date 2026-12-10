from unittest.mock import patch

import pandas as pd
import pytest

from src.config.settings import generate_date_series
from src.utils.inputs import cli_args


def parse(*argv):
    with patch("sys.argv", ["run_raster_stats.py", *argv]):
        return cli_args()


def test_parallelism_defaults_are_what_the_pipeline_always_used():
    # Existing jobs pass neither option and must run as before
    args = parse("seas5")
    assert args.processes == 2
    assert args.date_chunksize == 100


def test_parallelism_options_are_read():
    args = parse("seas5_t2m", "--processes", "8", "--date-chunksize", "35")
    assert args.processes == 8
    assert args.date_chunksize == 35


@pytest.mark.parametrize("option", ["--processes", "--date-chunksize"])
def test_zero_is_refused(option):
    # Zero processes or an empty chunk would process nothing
    with pytest.raises(SystemExit):
        parse("seas5", option, "0")


def test_smaller_date_chunks_cover_every_date_once():
    dates = list(pd.date_range("1981-01-01", "2026-11-01", freq="MS"))
    default = generate_date_series("1981-01-01", "2026-11-01", "M")
    small = generate_date_series(
        "1981-01-01", "2026-11-01", "M", chunk_size=35
    )
    assert [len(c) for c in default] == [100] * 5 + [51]
    assert [len(c) for c in small] == [35] * 15 + [26]
    assert [d for chunk in small for d in chunk] == dates
