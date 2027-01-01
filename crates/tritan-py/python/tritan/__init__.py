"""TritanDB: a fast, compact time-series database, embedded in Python.

    import tritan
    with tritan.connect("data/", precision="ms") as db:
        db.write_lp("weather,station=KLAS temp=23.4 1767225600000000000")
        db.sql("SELECT avg(temp) FROM weather").to_pandas()

Results are Arrow streams: pass them to pyarrow, pandas or Polars without copying.
"""

from ._native import (
    Agg,
    CorruptError,
    DatabaseError,
    DataError,
    Db,
    Error,
    IntegrityError,
    InterfaceError,
    InternalError,
    InvalidError,
    IoError,
    LockedError,
    NotSupportedError,
    OperationalError,
    PoisonedError,
    ProgrammingError,
    Query,
    Result,
    SqlError,
    Warning,
    Writer,
    avg,
    connect,
    count,
    first,
    histogram_avg,
    histogram_count,
    histogram_fraction,
    histogram_quantile,
    histogram_sum,
    increase,
    last,
    m4,
    max,
    min,
    rate,
    sum,
    time_weighted_avg,
)

__all__ = [
    "Agg", "CorruptError", "DatabaseError", "DataError", "Db", "Error", "IntegrityError",
    "InterfaceError", "InternalError", "InvalidError", "IoError", "LockedError",
    "NotSupportedError", "OperationalError", "PoisonedError", "ProgrammingError", "Query",
    "Result", "SqlError", "Warning", "Writer", "avg", "connect", "count", "first",
    "histogram_avg", "histogram_count", "histogram_fraction", "histogram_quantile",
    "histogram_sum", "increase", "last", "m4", "max", "min", "rate", "sum", "time_weighted_avg",
]
