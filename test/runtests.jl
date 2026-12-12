using Parquet
using Test
import Dates
include("corpus.jl")

# The Durations value of a Parquet TIMESTAMP holding `ticks` units since 1970.
function pqstamp(ticks::Integer, unit::Symbol, adjusted::Bool)
    P = unit === :millis ? Dates.Millisecond : unit === :micros ? Dates.Microsecond :
        Dates.Nanosecond
    local_ = Parquet.Durations.Timestamp{P}(Dates.UTInstant(P(ticks)))
    return adjusted ? Parquet.Durations.ZonedTimestamp{P,:UTC}(local_, Dates.UTC) : local_
end

# Whether the test data at `path` (a corpus file or directory) exists. Missing data fails
# the run on CI, so a corpus pin bump that renames a file cannot drop tests unnoticed;
# elsewhere it warns and records a skipped test.
function hastestdata(path::AbstractString)
    ispath(path) && return true
    get(ENV, "CI", "") == "true" && error("test data is missing: $path")
    @warn "test data is missing; skipping the tests that need it" path
    @test_skip ispath(path)
    return false
end

include("api.jl")
include("invalidations.jl")
include("limits.jl")
include("nested_vectors.jl")
include("source.jl")
include("footer.jl")
include("plain.jl")
include("rle.jl")
include("checksum.jl")
include("thrift.jl")
include("generator.jl")
include("metadata.jl")
include("schema.jl")
include("nested_schema.jl")
include("logical.jl")
include("logical_temporal.jl")
include("logical_json.jl")
include("logical_bson.jl")
include("logical_binary.jl")
include("logical_decimal.jl")
include("sharedvalues.jl")
include("statistics.jl")
include("logical_corpus.jl")
include("delta.jl")
include("bss.jl")
include("page.jl")
include("codecs.jl")
include("column.jl")
include("nested_reader.jl")
include("nested_table.jl")
include("write.jl")
include("write_statistics.jl")
include("write_encoding_paths.jl")
include("write_logical.jl")
include("write_types.jl")
include("writer.jl")
include("write_partitioned.jl")
include("bloom.jl")
include("logical_column.jl")
include("write_nested.jl")
include("write_provenance.jl")
include("write_splitting.jl")
include("write_offset_index.jl")
include("dictionary.jl")
include("table.jl")
include("handles.jl")
include("pushdown.jl")
include("dataset.jl")
include("compat.jl")
include("arrow_schema.jl")
include("cloudstore.jl")
include("filepaths.jl")
include("entrypoints.jl")
include("conformance/n5/corpus.jl")
include("conformance/n5/model/runtests.jl")
include("conformance/n5/external.jl")
