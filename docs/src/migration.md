# Migrating from 0.8

Parquet.jl 1.0 is a new implementation. It reads files that 0.8 cannot, such as
pyarrow 25's, writes every common Parquet type, and has a smaller, namespaced API. Only
`read_parquet` and `write_parquet` are still exported; they forward to the new functions
with a deprecation warning and will be removed in 2.0. `read_parquet` still takes 0.8's
`rows` (a range of rows), `use_threads`, and `batchsize` (ignored).

## Names

| 0.8 | 1.0 |
|:--|:--|
| `read_parquet(path)` | `Parquet.Table(path)` (a file or a dataset directory) |
| `read_parquet(path; rows=a:b, batchsize, use_threads)` | `Parquet.Table(path; offset=a - 1, limit=length(a:b), ntasks)`; `Parquet.File(path)` iterates row groups |
| `write_parquet(path, table; compression_codec="SNAPPY")` | `Parquet.write(path, table; compress=:snappy)` |
| `Parquet.File(path)` with `nrows`, `ncols`, `colnames`, `schema` | `Parquet.File(path)` with `DataAPI.nrow`, `Tables.columnnames`, `Tables.schema`; `Parquet.metadata` for the footer |
| `rowgroups`, `columns`, `pages`, `bytes`, `values` | `for table in Parquet.File(path)` (one table per row group) |
| `RecordCursor` | `Tables.rows(Parquet.Table(path))` |
| `BatchedColumnsCursor` | `for table in Parquet.File(path)` |
| `logical_timestamp`, `logical_string` | not needed: timestamps and strings read as typed values |
| `is_par_file(path)` | none; `Parquet.File(path)` throws `Parquet.FormatError` for a file that is not Parquet |
| `Parquet.use_mmap(false)` | none; `Parquet.Table` reads a path and releases it before returning |

## Datasets and filters

In 0.8, a dataset's `filter` function selected file paths. In 1.0, `filter` takes a
Tables.jl expression and selects rows. Use a glob pattern or pass a vector of paths
to select files before opening the dataset.

```@example migration
using Parquet
lake = mktempdir()
Parquet.write(lake, (id=1:3, year=[2024, 2025, 2025]); partitionby=:year)
paths = [joinpath(lake, "year=2025", "part-0.parquet")]
Parquet.Table(paths).id
```

To read a partition using its values, filter on the Hive column. The dataset reads
all file footers to establish the schema. It can skip data in other partitions.

```@example migration
Parquet.Table(lake; filter=Parquet.colcmp(==, Parquet.col(:year), 2025)).id
```

Dataset directories need at least one data file. Names beginning with `_` or `.`,
including `_metadata` and `_common_metadata`, are skipped. If a filter excludes
every file, the result still has typed, empty columns. Hive keys now supply partition
columns automatically. To supply other generated columns, add them to the result
in your sink. See [Datasets](@ref) for the type and path rules.

## Writing changes

- `Parquet.write` returns the sink and writes any Tables.jl table: every type in the
  [type mapping](@ref "Type mapping") table, nested columns, `missing` anywhere, and
  pooled columns as dictionaries. 0.8 wrote `Bool`, `Int32`, `Int64`, `Float32`,
  `Float64`, and `String` columns.
- Files are written with pyarrow's defaults (snappy, dictionary encoding with a PLAIN
  fallback, statistics, and row groups of 1,048,576 rows) and page indexes, which
  pyarrow leaves out by default. 0.8 wrote no dictionaries or page indexes.
- `compression_codec="ZSTD"` is now `compress=:zstd`, and `compresslevel` sets the level.
- `Parquet.Writer` appends tables to one file, and `partitionby` writes a Hive-partitioned
  dataset; see [Writing](@ref).
- `DateTime` columns write as TIMESTAMP(MILLIS) not adjusted to UTC and read back as
  `Durations.Timestamp{Millisecond}`, which compares equal to the `DateTime`.

## Reading changes

- Strings read as `DataStrings.DataString`, timestamps as `Durations.Timestamp{P}` or
  `Durations.ZonedTimestamp{P,Z}`, INT96 as `Durations.Timestamp{Nanosecond}`, decimals as
  `DataDecimals.Decimal`, and INTERVAL as `Durations.Duration`.
- Logical types are decoded automatically. For `String` columns, pass
  `stringtype=String`. For other custom conversions previously made with
  `map_logical_types`, convert the resulting columns in your sink.
- Lists read as `AbstractVector` rows, structs as `NamedTuple` rows, and maps as
  read-only `AbstractDict` rows that keep the file's entry order (`row[key]` looks a key
  up; `Dict(row)` copies the row into a dictionary).
- Files written by 0.8 read as they are. 0.8 stored a page CRC of 0; reads check page
  CRCs only with `checksum=true`, which skips the zeros in files 0.8 wrote.
- `Parquet.Table` reads eagerly and releases the file before returning; `close` is not
  needed. `Parquet.read(path, DataFrame)` hands the columns to a sink without a copy.
