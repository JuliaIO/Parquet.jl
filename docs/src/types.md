# Type mapping

## Parquet to Julia

A column's element type comes from its Parquet type and annotation. An optional column's
elements are `Union{Missing,T}`.

| Parquet type | Julia element type |
|:--|:--|
| BOOLEAN, INT32, INT64, FLOAT, DOUBLE | `Bool`, `Int32`, `Int64`, `Float32`, `Float64` |
| INT(8-64, signed or not), FLOAT16 | `Int8`-`UInt64`, `Float16` |
| STRING, ENUM | `DataStrings.DataString` (the column is a `DataStrings.StringVector`) |
| BYTE_ARRAY | `DataStrings.DataBytes` (the column is a `DataStrings.BytesVector`) |
| FIXED_LEN_BYTE_ARRAY(N) | `NTuple{N,UInt8}`; `DataStrings.DataBytes` when N > 256 |
| FIXED_LEN_BYTE_ARRAY(16) that the ARROW:schema calls a 128-bit integer (Polars, Parquet.jl, Arrow.jl) | `Int128`, `UInt128` |
| UUID | `UUIDs.UUID` |
| DECIMAL(p, s), p <= 76 | `DataDecimals.Decimal{p,s,T}`, stored in `Int32`, `Int64`, `Int128`, or `DataDecimals.Int256` |
| DECIMAL(p, s), p > 76 | [`Parquet.Decimal`](@ref) |
| DATE, TIME(unit) | `Dates.Date`, `Dates.Time` |
| TIMESTAMP(unit) | `Durations.Timestamp{unit}` (`Millisecond`, `Microsecond`, `Nanosecond`) |
| TIMESTAMP(unit), adjusted to UTC | `Durations.ZonedTimestamp{unit,:UTC}`, or the time zone the ARROW:schema gives |
| INT64 that the ARROW:schema calls a duration | `Dates.Second`, `Millisecond`, `Microsecond`, or `Nanosecond` |
| INT96 | `Durations.Timestamp{Nanosecond}`, or the resolution `int96` gives |
| INTERVAL | `Durations.Duration` |
| JSON, BSON | [`Parquet.JSONValue`](@ref), [`Parquet.BSONValue`](@ref) |
| UNKNOWN (a null column) | `Missing` |
| VARIANT, GEOMETRY, GEOGRAPHY | their storage: VARIANT's `metadata` and `value` bytes (and any shredded `typed_value`), WKB bytes |
| LIST, MAP, groups | list, map, and struct rows ([Nested columns](@ref)) |

- An annotation the physical type cannot carry, such as UUID on an INT32 column, is
  ignored, as the parquet-testing corpus asks: the column reads as its physical type, its
  statistics are reported absent and never prune a filter, and rewriting the table drops
  the annotation.
- A `DataString` refers to the column's decoded bytes rather than to a copy per value;
  `String(value)` makes one. Strings of up to 12 bytes are stored in the value itself.
- pyarrow, Polars, and other Arrow-based writers store their Arrow schema in the file's
  `ARROW:schema` metadata. A read takes the time zones of UTC-adjusted timestamps and the
  units of durations from it, including inside nested columns; the Parquet schema decides
  everything else, and an `ARROW:schema` that does not match the file is ignored.
- A `Durations.Timestamp` compares with `Dates.DateTime`, so
  `Parquet.colcmp(>=, Parquet.col(:pickup), DateTime(2025, 1, 1))` filters on it. A
  filter also compares such a literal with a UTC timestamp column, as a UTC time
  ([Choose columns and rows](@ref)).
- INT96 values (Spark, Hive, and Impala write them by default) are not adjusted to UTC, as
  pyarrow reads them. A value outside the nanosecond range (years 1677 to 2262), such as
  Spark's `9999-12-31` placeholder, throws `Parquet.UnsupportedFeatureError`; read such
  files with `int96=Dates.Microsecond`, Spark's own precision.
- A DECIMAL value with more digits than its precision, which some writers store, reads
  as stored, as pyarrow and DuckDB read it, when the column's storage integer holds it: a
  DECIMAL(10, 2) column on INT64 holds any INT64. A value its storage integer cannot
  hold, such as 10^12 in a DECIMAL(9, 2) column on INT64 (stored in `Int32`), throws
  `Parquet.UnsupportedFeatureError`; `drop` the column to read the rest. Writes keep such
  values when the column's Parquet type holds them, as pyarrow does, so a file read and
  written again keeps them; a value it cannot hold is an `ArgumentError` naming the column.
- An INTERVAL value with more than 2^31 - 1 months or days throws
  `Parquet.UnsupportedFeatureError`, and so does a TIME of 24:00:00, which `Dates.Time`
  cannot hold; `drop` the column to read the rest.
- Parquet has no union type: Arrow writers refuse to store Arrow unions in Parquet, so a
  file never holds one.
- Parquet has no 128-bit integers either. Their statistics order the stored bytes, so
  they do not prune reads. pyarrow, Polars, and DuckDB read the columns as 16-byte binary
  (Polars warns that it does not know the `JuliaLang.Int128` extension).
- With Arrow.jl loaded, `Arrow.write` stores a `Parquet.JSONValue` column as Arrow's
  canonical `arrow.json` extension, which Arrow.jl reads back as strings, and a
  `Parquet.BSONValue` column as binary.
- Constructing timestamps or decimals yourself, as the example below does for a
  decimal, takes Durations.jl or DataDecimals.jl in your environment; reading needs
  neither, and filters compare timestamp columns with `DateTime` and `Date` values.

```@example types
using Parquet, Tables, Dates, DataDecimals

io = IOBuffer()
Parquet.write(io, (when=[DateTime(2025, 1, 1, 12)], day=[Date(2025, 1, 1)],
    price=[DataDecimals.Decimal{9,2}("12.50")], tag=["a"]))
table = Parquet.Table(take!(io))
Tables.schema(table)
```

## Julia to Parquet

Each column's element type decides its Parquet type. Values read back as the same type
unless the table says otherwise.

| Julia element type | Parquet column | Reads back as |
|:--|:--|:--|
| `Bool`, `Int8`-`Int64`, `UInt8`-`UInt64`, `Float16`, `Float32`, `Float64` | BOOLEAN, INT32/INT64 (with an INT annotation below 32 bits and for unsigned types), FLOAT16, FLOAT, DOUBLE | the same type |
| `AbstractString`, `Symbol`, `Char`, `@enum` values (their names) | STRING | `DataStrings.DataString` |
| `Vector{UInt8}`, `DataStrings.DataBytes` | BYTE_ARRAY | `DataStrings.DataBytes` |
| `NTuple{N,UInt8}` | FIXED_LEN_BYTE_ARRAY(N) | `NTuple{N,UInt8}`; `DataStrings.DataBytes` when N > 256 |
| `Int128`, `UInt128` | FIXED_LEN_BYTE_ARRAY(16), little-endian; the ARROW:schema calls it `JuliaLang.Int128` or `JuliaLang.UInt128`, as Arrow.jl does | the same type |
| `UUID` | UUID | `UUID` |
| `Date`, `Time` | DATE, TIME(NANOS) | `Date`, `Time` |
| `DateTime` | TIMESTAMP(MILLIS) | `Durations.Timestamp{Millisecond}` |
| `Durations.Timestamp{P}` | TIMESTAMP in unit `P` (`Second` as milliseconds) | `Durations.Timestamp{P}`; `Millisecond` for `Second` |
| `Durations.ZonedTimestamp{P,Z}` | TIMESTAMP in unit `P` (`Second` as milliseconds) adjusted to UTC; the zone goes in the ARROW:schema | `Durations.ZonedTimestamp{P,Z}`; `Millisecond` for `Second` |
| `TimeZones.ZonedDateTime` (with TimeZones loaded), one zone per column | TIMESTAMP(MILLIS) adjusted to UTC; the zone goes in the ARROW:schema | `Durations.ZonedTimestamp{Millisecond,Z}` |
| `Nanosecond`-`Second`; `Minute`-`Week` | INT64 count of the unit; of seconds | the same type; `Second` |
| `Month`, `Year`, `Durations.Duration` | INTERVAL | `Durations.Duration` |
| `DataDecimals.Decimal{P,S,T}` | DECIMAL(P,S) on INT32, INT64, or FIXED_LEN_BYTE_ARRAY | `DataDecimals.Decimal{P,S}`, in the default storage integer for `P` |
| `PooledArray`, `CategoricalArray` values | the type of the pool's values, dictionary encoded from the pool | plain values |
| `AbstractVector`, `NTuple` | LIST | `AbstractVector` rows |
| `NamedTuple` | group | `NamedTuple` rows |
| `AbstractDict`, `AbstractVector{<:Pair}` | MAP | [`Parquet.MapValue`](@ref) rows (read-only `AbstractDict`s in entry order) |
| `Missing` only | a null column | `Missing` |

Parquet's TIMESTAMP has no unit of seconds, so `Second` timestamps are stored in
milliseconds and read back as `Millisecond` ones, as pyarrow does with `timestamp[s]`.

STRING and ENUM values must be valid UTF-8: a string that is not fails the write with an
error naming its column and row. Write binary data as `Vector{UInt8}` values instead.

Nested values nest in any combination, with `missing` allowed at every level: a missing
list, an empty list, and a list holding `missing` stay distinct. Map keys cannot be
missing. A tuple's elements need one type up to `missing`; use a `NamedTuple` for a
struct of mixed types. Maps keep their entries in order, duplicate keys included. A table
read by `Parquet.Table` writes back without copying its nested rows.

A column whose element type is abstract or a `Union` of several types, such as a
`Vector{Any}`, is written as the one type its values share: numbers are promoted when
every value converts exactly, strings become STRING, and containers are promoted element
by element. So is a column of containers that leave their element types open, such as
`[[1, 2], []]` (a `Vector{Vector{Any}}`) or `Dict{String,Any}` rows. Other mixes,
`nothing` values, and `BigInt` columns are errors that name the column.
`Parquet.LogicalColumn` selects an annotation a Julia type cannot say, such as ENUM or a
TIME unit.

A `Durations.Duration` is written as INTERVAL when its components are nonnegative, its
time component is a whole number of milliseconds, and each component fits UInt32. INT96
is not written (the format deprecates it): rewriting a `Parquet.Table` that has an INT96
column stores it as an INT64 TIMESTAMP, not adjusted to UTC, in the unit the table was
read with (nanoseconds, or the `int96` resolution).

Other readers do not read every column this package writes. pyarrow 25.0.1 refuses a
file with a DECIMAL wider than 76 digits ([`Parquet.Decimal`](@ref)), and Polars 1.43.2
one wider than 38. DuckDB 1.5.5 reads a DECIMAL wider than 38 digits as a DOUBLE, which
keeps about 16 digits and is wrong unless the column's byte width is a multiple of 8
(most are not). DuckDB 1.5.5 also refuses a file with a BSON column.

## Rewriting a table

Writing a `Parquet.Table` keeps the stored scalar annotations its columns read with, and
its file key-value metadata. A Tables.jl copy of its columns has only their Julia types,
so some annotations change on the way back, while the values stay exact:

- An ENUM column reads as strings and is written back as STRING.
- A millisecond or microsecond TIME column reads as `Dates.Time` and is written back as
  TIME with nanosecond units.
- A `Vector{UInt8}` column is written as BYTE_ARRAY; a list of `UInt8` elements is
  written as a LIST of 8-bit integers.

[`Parquet.LogicalColumn`](@ref) selects the exact annotation when it matters, and supplies
a schema for empty and all-null columns. [`Parquet.JSONValue`](@ref) and
[`Parquet.BSONValue`](@ref) keep encoded documents as they are (`string(value)` is a JSON
document's text), and [`Parquet.Decimal`](@ref) holds DECIMAL values wider than 76
digits.

```@example types
io = IOBuffer()
Parquet.write(io, (level=Parquet.LogicalColumn(["low", "high"], :enum),
    at=Parquet.LogicalColumn([Time(9), Time(17)], :time; unit=:millis, adjusted=false)))
md = Parquet.metadata(take!(io))
[(element.name, element.converted_type) for element in md.schema[2:end]]
```
