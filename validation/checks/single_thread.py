"""Holds the libraries of the checks to one thread each.

The stages of a run share the processors out between them, so no check may take more than its
own. But DuckDB starts a thread for every processor when it is imported, and again for each
connection that is opened without a limit, and Arrow and Polars start theirs when they first
need them. A check imports this module, and through it DuckDB, before Polars.
"""

import os

os.environ["POLARS_MAX_THREADS"] = "1"  # read when Polars is imported
# DuckDB takes the count of processors that a SLURM job has, if this names one.
os.environ["SLURM_CPUS_ON_NODE"] = "1"

import duckdb  # noqa: E402
import pyarrow  # noqa: E402

pyarrow.set_cpu_count(1)
pyarrow.set_io_thread_count(1)


def connect():
    """A DuckDB connection with one thread."""
    return duckdb.connect(config={"threads": 1})
