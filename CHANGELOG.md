# Release notes

## 1.0.0

Parquet.jl has a new reader and writer built around Tables.jl. The package name and
UUID are unchanged. See [Migrating from 0.8](docs/src/migration.md) for examples.

### Breaking changes

- Julia 1.10 or later and Tables.jl 1.14 or later in the 1.x series are required.
- Use `Parquet.Table(source)` for an eager read, `Parquet.read(source, sink)` to
  load a table into a sink, and `Parquet.write(sink, table)` to write one.
  Only `read_parquet` and `write_parquet` remain exported. Both are deprecated.
- `Parquet.File` and `Parquet.Dataset` iterate row groups. Code using the 0.8
  cursor or page interfaces needs to switch to the new APIs.
- Dataset filters are row expressions. To restrict the files opened, pass a glob or
  a list of paths. Hive directory names supply partition values.
- Strings, decimals and timestamps use DataStrings, DataDecimals and Durations
  by default. See the [type mapping](docs/src/types.md) for conversion options.

### Reading and writing

- Read nested lists, structs and maps, unsigned integers, decimals, dates and
  timestamps. Select or rename columns, filter rows, and apply offsets and limits.
- Read files, datasets, byte vectors and streams. Optional integrations include
  CloudStore, FilePathsBase, ArrowTypes, TimeZones and SentinelArrays.
- Write batches with `Parquet.Writer` or create Hive datasets with `partitionby`.
  Regular file writes replace the target only after a complete write. Dataset
  writes commit individual files.
- Use page indexes, statistics, dictionaries and optional bloom filters to reduce
  reads. Configure memory and metadata limits with `Parquet.Limits`.

Encryption, LZO and external column chunks are unsupported. See
[format support and limits](docs/src/limits.md) for details.
