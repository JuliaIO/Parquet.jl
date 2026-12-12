using Test
using Dates
using Random
import Tables
import DataAPI
using PooledArrays, CategoricalArrays
import SentinelArrays

const WRMD = Parquet.Metadata

@enum WRColor wrred wrgreen wrblue

function wrmetadata(bytes::Vector{UInt8})
    file = Parquet.File(bytes)
    try
        return Parquet.Thrift.decode(copy(file.footer.bytes), WRMD.FileMetaData)
    finally
        close(file)
    end
end

function wrcolumn(bytes::Vector{UInt8}, name::Symbol)
    table = Parquet.Table(bytes)
    try
        return collect(Tables.getcolumn(Tables.columns(table), name))
    finally
        close(table)
    end
end

# Partitions that declare their schema, as an Arrow.Table's record batches do.
struct WRDeclaredParts
    parts::Vector{NamedTuple}
    schema::Tables.Schema
end
WRDeclaredParts(parts) = WRDeclaredParts(parts, Tables.schema(first(parts)))
Tables.istable(::Type{WRDeclaredParts}) = true
Tables.partitions(table::WRDeclaredParts) = table.parts
Tables.schema(table::WRDeclaredParts) = table.schema

# Bytes a compiled single-task write of `table` allocates.
function wrallocated(table; kw...)
    Parquet.write(IOBuffer(), table; ntasks=1, kw...)
    return @allocated Parquet.write(IOBuffer(), table; ntasks=1, kw...)
end

# A table with DataAPI file and column metadata.
struct WRMetaTable
    columns::NamedTuple
    metadata::Dict{String,String}
    colmetadata::Dict{Symbol,Dict{String,String}}
end
Tables.istable(::Type{WRMetaTable}) = true
Tables.columnaccess(::Type{WRMetaTable}) = true
Tables.columns(table::WRMetaTable) = table.columns
DataAPI.metadatasupport(::Type{WRMetaTable}) = (read=true, write=false)
DataAPI.metadatakeys(table::WRMetaTable) = keys(table.metadata)
DataAPI.metadata(table::WRMetaTable, key::AbstractString; style::Bool=false) =
    table.metadata[key]
DataAPI.colmetadatasupport(::Type{WRMetaTable}) = (read=true, write=false)
DataAPI.colmetadatakeys(table::WRMetaTable, column::Symbol) =
    keys(get(table.colmetadata, column, Dict{String,String}()))
DataAPI.colmetadata(table::WRMetaTable, column::Symbol, key::AbstractString;
    style::Bool=false) = table.colmetadata[column][key]

mutable struct WRFailingClose <: IO
    io::IOStream
    fail::Bool
end
Base.unsafe_write(io::WRFailingClose, pointer::Ptr{UInt8}, count::UInt) =
    Base.unsafe_write(io.io, pointer, count)
function Base.close(io::WRFailingClose)
    close(io.io)
    if io.fail
        io.fail = false
        error("close failed")
    end
end

@testset "Writer appends tables as row groups" begin
    io = IOBuffer()
    writer = Parquet.Writer(io; rowgroupsize=2)
    @test Parquet.write(writer, (id=[1, 2, 3], name=["a", "b", "c"])) === writer
    # Later tables convert exactly; columns are nullable by default.
    Parquet.write(writer, (id=Int32[4], name=[missing]))
    @test occursin("4 rows in 3 row groups", sprint(show, writer))
    close(writer)
    close(writer)
    bytes = take!(io)
    metadata = wrmetadata(bytes)
    @test [group.num_rows for group in metadata.row_groups] == [2, 1, 1]
    @test all(element -> element.repetition_type == WRMD.FieldRepetitionType.OPTIONAL,
        metadata.schema[2:end])
    @test wrcolumn(bytes, :id) == [1, 2, 3, 4]
    @test isequal(wrcolumn(bytes, :name), ["a", "b", "c", missing])
    @test_throws "closed" Parquet.write(writer, (id=[5], name=["e"]))
    @test_throws "Int64(1.5)" Parquet.Writer(IOBuffer()) do w
        Parquet.write(w, (id=[1],))
        Parquet.write(w, (id=[1.5],))
    end
    # Widening is exact: an Int64 that a Float64 cannot hold, or a Float64 that a
    # Float32 cannot, is an error rather than a rounded value.
    @test_throws "convert(Float64, 9007199254740993)" Parquet.Writer(IOBuffer()) do w
        Parquet.write(w, (x=[1.5],))
        Parquet.write(w, (x=[2^53 + 1],))
    end
    @test_throws "convert(Float32, 0.1)" Parquet.Writer(IOBuffer()) do w
        Parquet.write(w, (x=Float32[1],))
        Parquet.write(w, (x=[0.1],))
    end
    widened = take!(Parquet.Writer(IOBuffer()) do w
        Parquet.write(w, (x=[1.5], y=Float32[1], z=[1]))
        Parquet.write(w, (x=Int32[2, 3], y=[0.5, NaN], z=Int8[3, 4]))
    end)
    @test isequal(wrcolumn(widened, :x), [1.5, 2.0, 3.0])
    @test isequal(wrcolumn(widened, :y), Float32[1, 0.5, NaN])
    @test wrcolumn(widened, :z) == [1, 3, 4]
    @test_throws "but the file's column 1 is" Parquet.Writer(IOBuffer()) do w
        Parquet.write(w, (id=[1],))
        Parquet.write(w, (other=[1],))
    end
    @test_throws "no schema" close(Parquet.Writer(IOBuffer()))
    # nullable=false keeps the first table's nullability.
    @test_throws "missing values but its Parquet field is required" Parquet.Writer(
            IOBuffer(); nullable=false) do w
        Parquet.write(w, (id=[1],))
        Parquet.write(w, (id=[missing],))
    end
end

@testset "Writer to a path replaces the file only when it closes" begin
    mktempdir() do directory
        path = joinpath(directory, "out.parquet")
        write(path, "previous")
        @test Parquet.Writer(path) do writer
            Parquet.write(writer, (value=[1, 2],))
            @test read(path, String) == "previous"
        end == path
        @test wrcolumn(read(path), :value) == [1, 2]
        @test_throws ErrorException Parquet.Writer(path) do writer
            Parquet.write(writer, (value=[3],))
            error("stop")
        end
        @test wrcolumn(read(path), :value) == [1, 2]
        @test readdir(directory) == ["out.parquet"]
    end
end

@testset "path sinks never replace a directory and keep the file they replace" begin
    mktempdir() do directory
        treefiles(root) = sort([joinpath(dir, file) for (dir, _, files) in walkdir(root)
            for file in files])
        lake = joinpath(directory, "lake")
        Parquet.write(lake, (year=[2023, 2024], v=[1, 2]); partitionby=:year)
        files = treefiles(lake)
        @test_throws "is a directory. To write a partitioned dataset into it, pass " *
            "partitionby" Parquet.write(lake, (v=[3],))
        @test_throws "is a directory" Parquet.Writer(lake)
        @test treefiles(lake) == files
        # A missing directory is reported for the path given, not the temporary file.
        missingdir = joinpath(directory, "nope", "x.parquet")
        err = try
            Parquet.write(missingdir, (a=[1],))
            nothing
        catch error
            error
        end
        @test err isa SystemError
        @test occursin(repr(missingdir), sprint(showerror, err))
        @test !occursin(".partial", sprint(showerror, err))
        # A read-only file is refused as open(path, "w") refuses it (root can write it).
        frozen = joinpath(directory, "frozen.parquet")
        Parquet.write(frozen, (v=[1],))
        chmod(frozen, 0o444)
        if Sys.iswindows() || ccall(:getuid, UInt32, ()) != 0
            @test_throws SystemError Parquet.write(frozen, (v=[2],))
            @test wrcolumn(read(frozen), :v) == [1]
        end
        chmod(frozen, 0o644)
        if !Sys.iswindows()
            # A symlink is written through, and the replaced file keeps its mode.
            target = joinpath(directory, "data.parquet")
            Parquet.write(target, (v=[1],))
            chmod(target, 0o640)
            link = joinpath(directory, "latest.parquet")
            symlink(target, link)
            Parquet.write(link, (v=[2],))
            @test islink(link)
            @test wrcolumn(read(target), :v) == [2]
            @test filemode(target) & 0o777 == 0o640
            # Devices are written in place.
            @test Parquet.write("/dev/null", (v=[1],)) == "/dev/null"
            @test ischardev("/dev/null")
        end
        @test !any(endswith(".partial"), readdir(directory))
    end
end

@testset "writers reject incomplete output" begin
    table = (v=fill("repeated", 256),)
    options = (; bloomfilter=true, ntasks=1)
    bytes = take!(Parquet.write(IOBuffer(), table; options...))
    n = length(bytes)
    chunk = only(only(wrmetadata(bytes).row_groups).columns)
    meta = chunk.meta_data
    # The header, dictionary, data, bloom filter, indexes, footer, length and trailer.
    for capacity in (2, meta.dictionary_page_offset + 1, meta.data_page_offset + 1,
            meta.bloom_filter_offset + 1, chunk.column_index_offset + 1,
            chunk.offset_index_offset + 1, n - 9, n - 6, n - 1)
        io = IOBuffer(maxsize=capacity)
        writer = Parquet.Writer(io; nullable=false, options...)
        @test_throws Base.IOError begin
            Parquet.write(writer, table)
            close(writer)
        end
        @test writer.closed && isopen(io)
        @test position(io) == capacity
        @test_throws "closed" Parquet.write(writer, table)
    end
    @test_throws Base.IOError Parquet.write(IOBuffer(maxsize=n - 1), table; options...)
    @test take!(Parquet.write(IOBuffer(maxsize=n), table; options...)) == bytes
end

@testset "abandoned and failed writers discard temporary files" begin
    mktempdir() do directory
        path = joinpath(directory, "out.parquet")
        write(path, "previous")
        writer = Parquet.Writer(path)
        Parquet.write(writer, (value=[1],))
        finalize(writer)
        @test writer.closed
        @test read(path, String) == "previous"
        @test readdir(directory) == ["out.parquet"]

        temporary = joinpath(directory, ".out.partial")
        io = WRFailingClose(open(temporary, "w"), true)
        writer = Parquet._newwriter(io, path, path, temporary, Parquet._writeoptions())
        Parquet.write(writer, (value=[1],))
        @test_throws "close failed" close(writer)
        @test writer.closed
        @test read(path, String) == "previous"
        @test readdir(directory) == ["out.parquet"]

        target = joinpath(directory, "new.parquet")
        writer = Parquet.Writer(target)
        Parquet.write(writer, (value=[1],))
        mkdir(target)
        @test_throws "could not replace" close(writer)
        @test isdir(target)
        @test sort(readdir(directory)) == ["new.parquet", "out.parquet"]
    end
end

@testset "writer temporary names are independent of the input path and RNG" begin
    mktempdir() do directory
        path = joinpath(directory, "out.parquet")
        first, second = fetch(@async begin
            Random.seed!(1234)
            first = Parquet.Writer(path)
            Random.seed!(1234)
            second = Parquet.Writer(path)
            (first, second)
        end)
        try
            @test first.temporary != second.temporary
            Parquet.write(first, (value=[1],))
            Parquet.write(second, (value=[2, 3],))
            close(first)
            @test wrcolumn(read(path), :value) == [1]
            close(second)
            @test wrcolumn(read(path), :value) == [2, 3]
        finally
            Parquet._abandon!(first)
            Parquet._abandon!(second)
        end
        @test readdir(directory) == ["out.parquet"]
        if !Sys.iswindows()
            long = joinpath(directory, repeat("x", 240))
            @test Parquet.write(long, (value=[1],)) == long
            @test wrcolumn(read(long), :value) == [1]
        end
    end
end

# The schema and top-level field metadata in a file's ARROW:schema.
function wrarrowmetadata(bytes::Vector{UInt8})
    metadata = wrmetadata(bytes)
    text = only(entry.value for entry in metadata.key_value_metadata
        if entry.key == "ARROW:schema")
    schema = Parquet._arrowschematable(text, Parquet.Limits())
    pairs(table, slot) = [Parquet._fbstring(entry, 0) => Parquet._fbstring(entry, 1)
        for entry in Parquet._fbtables(table, slot, Parquet.Limits())]
    fields = Dict(Parquet._fbstring(field, 0) => pairs(field, 6)
        for field in Parquet._fbtables(schema, 1, Parquet.Limits()))
    return pairs(schema, 2), fields
end

@testset "file and column metadata are in the ARROW:schema too" begin
    # pyarrow takes a file's schema and field metadata from its ARROW:schema.
    bytes = take!(Parquet.write(IOBuffer(), (v=[1.5], w=[1]);
        metadata=Dict("owner" => "me"), colmetadata=Dict(:v => Dict("unit" => "m"))))
    schema, fields = wrarrowmetadata(bytes)
    @test schema == ["owner" => "me"]
    @test fields == Dict("v" => ["unit" => "m"], "w" => Pair{String,String}[])
    footer = wrmetadata(bytes)
    @test [(entry.key, entry.value) for entry in footer.key_value_metadata
        if entry.key != "ARROW:schema"] == [("owner", "me")]
end

@testset "unknown write keywords and pyarrow's spellings" begin
    @test_throws "unknown write keyword `compression` (use `compress`). The keywords are" Parquet.write(
        IOBuffer(), (a=[1],); compression=:zstd)
    @test_throws "`row_group_size` (use `rowgroupsize`), `color`" Parquet.Writer(IOBuffer();
        row_group_size=10, color=:red)
    @test wrcolumn(take!(Parquet.write(IOBuffer(), (a=[1],); compress=:none)), :a) == [1]
end

@testset "write metadata keywords and DataAPI defaults" begin
    table = WRMetaTable((id=[1, 2], name=["a", "b"]),
        Dict("source" => "test", "ARROW:schema" => "stale"),
        Dict(:name => Dict("unit" => "none")))
    metadata = wrmetadata(take!(Parquet.write(IOBuffer(), table)))
    @test [(item.key, item.value) for item in metadata.key_value_metadata[1:1]] ==
        [("source", "test")]
    @test [item.key for item in metadata.key_value_metadata] == ["source", "ARROW:schema"]
    chunks = metadata.row_groups[1].columns
    @test chunks[1].meta_data.key_value_metadata === nothing
    @test [(item.key, item.value) for item in chunks[2].meta_data.key_value_metadata] ==
        [("unit", "none")]
    explicit = wrmetadata(take!(Parquet.write(IOBuffer(), (id=[1],);
        metadata=Dict("a" => 1), colmetadata=(id=("b" => "c",),))))
    @test [(item.key, item.value) for item in explicit.key_value_metadata[1:1]] ==
        [("a", "1")]
    @test [(item.key, item.value) for item in
        explicit.row_groups[1].columns[1].meta_data.key_value_metadata] == [("b", "c")]
    @test_throws "reserved" Parquet.write(IOBuffer(), (id=[1],);
        metadata=Dict("ARROW:schema" => "x"))
    @test_throws "not a column" Parquet.write(IOBuffer(), (id=[1],);
        colmetadata=(other=("b" => "c",),))
end

@testset "pooled columns write dictionary pages from their pool" begin
    pooled = PooledArray(repeat(["b", "a", missing, "c"], 50))
    category = categorical(repeat(["red", missing, "blue"], 67)[1:200])
    integers = PooledArray(repeat([30, 10, 20, 10], 50))
    bytes = take!(Parquet.write(IOBuffer(), (pooled=pooled, category=category,
        integers=integers)))
    @test isequal(wrcolumn(bytes, :pooled), collect(pooled))
    @test isequal(wrcolumn(bytes, :category),
        [ismissing(value) ? missing : String(value) for value in category])
    @test wrcolumn(bytes, :integers) == collect(integers)
    metadata = wrmetadata(bytes)
    for (chunk, (lo, hi)) in zip(metadata.row_groups[1].columns,
            (("a", "c"), ("blue", "red"), (10, 30)))
        meta = chunk.meta_data
        @test meta.dictionary_page_offset !== nothing
        @test WRMD.Encoding.RLE_DICTIONARY in meta.encodings
        bounds = (meta.statistics.min_value, meta.statistics.max_value)
        if lo isa Integer
            @test reinterpret(Int64, bounds[1])[1] == lo
            @test reinterpret(Int64, bounds[2])[1] == hi
        else
            @test String(copy(bounds[1])) == lo && String(copy(bounds[2])) == hi
        end
    end
    # Pooled columns follow `dictionary` and explicit encodings like any other.
    plain = wrmetadata(take!(Parquet.write(IOBuffer(), (pooled=pooled,); dictionary=false)))
    @test plain.row_groups[1].columns[1].meta_data.dictionary_page_offset === nothing
    # A pool far larger than a row group (small row groups over a high-cardinality column)
    # is written from its values, at about the cost of the plain column.
    strings = [string("p", i) for i in 1:200_000]
    pool = PooledArray(strings)
    @test wrcolumn(take!(Parquet.write(IOBuffer(), (p=pool,); rowgroupsize=1_000)), :p) ==
        strings
    @test wrallocated((p=pool,); rowgroupsize=1_000) <=
        3 * wrallocated((p=strings,); rowgroupsize=1_000)
end

@testset "deprecated write keyword names" begin
    table = (value=[1, 2, 3],)
    @test (@test_deprecated Parquet.write(IOBuffer(), table; codec=:zstd)) isa IOBuffer
    @test wrmetadata(take!(Parquet.write(IOBuffer(), table; codec=:zstd,
        compressionlevel=5))).row_groups[1].columns[1].meta_data.codec ==
        WRMD.CompressionCodec.ZSTD
end

# Every page's ColumnIndex bounds and null counts agree with the page's rows.
function wrcheckcolumnindex(bytes::Vector{UInt8}, values::AbstractVector, column::Int,
        decode)
    file = Parquet.File(bytes)
    metadata = Parquet.Thrift.decode(copy(file.footer.bytes), WRMD.FileMetaData)
    offset = 0
    for group in metadata.row_groups
        chunk = group.columns[column]
        index = Parquet.Thrift.decode(bytes[(chunk.column_index_offset + 1):(chunk.column_index_offset + chunk.column_index_length)], WRMD.ColumnIndex)
        locations = Parquet.Thrift.decode(bytes[(chunk.offset_index_offset + 1):(chunk.offset_index_offset + chunk.offset_index_length)], WRMD.OffsetIndex).page_locations
        starts = [location.first_row_index for location in locations]
        stops = vcat(starts[2:end], group.num_rows)
        for (page, (start, stop)) in enumerate(zip(starts, stops))
            rows = values[(offset + start + 1):(offset + stop)]
            present = filter(value -> !ismissing(value) &&
                !(value isa AbstractFloat && isnan(value)), rows)
            @test index.null_counts[page] == count(ismissing, rows)
            @test index.null_pages[page] == all(ismissing, rows)
            isempty(present) && continue
            @test decode(index.min_values[page]) == minimum(present)
            @test decode(index.max_values[page]) == maximum(present)
        end
        offset += group.num_rows
    end
    close(file)
    return
end

@testset "ColumnIndex bounds match each page" begin
    rows = 50_000
    integers = [isodd(row) ? missing : (row * 7919) % 1000 - 500 for row in 1:rows]
    floats = [row % 9 == 0 ? NaN : sin(row) for row in 1:rows]
    strings = ["s$(lpad(row % 997, 4, '0'))" for row in 1:rows]
    sorted = collect(1:rows)
    table = (integers=integers, floats=floats, strings=strings, sorted=sorted)
    for options in ((;), (pageversion=:v2, compress=:zstd), (dictionary=false,
            rowgroupsize=17_000))
        bytes = take!(Parquet.write(IOBuffer(), table; options...))
        int(bytes) = reinterpret(Int64, bytes)[1]
        wrcheckcolumnindex(bytes, integers, 1, int)
        wrcheckcolumnindex(bytes, floats, 2, bytes -> reinterpret(Float64, bytes)[1])
        wrcheckcolumnindex(bytes, strings, 3, bytes -> String(copy(bytes)))
        wrcheckcolumnindex(bytes, sorted, 4, int)
        metadata = wrmetadata(bytes)
        file = Parquet.File(bytes)
        chunk = metadata.row_groups[1].columns[4]
        index = Parquet.Thrift.decode(bytes[(chunk.column_index_offset + 1):(chunk.column_index_offset + chunk.column_index_length)], WRMD.ColumnIndex)
        @test index.boundary_order == WRMD.BoundaryOrder.ASCENDING
        close(file)
    end
end

@testset "hybrid streams round trip at every bit width" begin
    for bitwidth in 1:32, count in (1, 7, 8, 9, 100, 1001)
        limit = bitwidth == 32 ? typemax(UInt32) : UInt32(1) << bitwidth - 1
        # Random values with some runs long enough for RLE.
        values = UInt32[]
        while length(values) < count
            value = rand(UInt32(0):limit)
            append!(values, fill(value, rand((1, 1, 1, 3, 12))))
        end
        resize!(values, count)
        bytes = Parquet._encodehybrid!(UInt8[], values, bitwidth)
        decoded, position = Parquet.decode_hybrid(bytes, count, bitwidth)
        @test decoded == values
        @test position == length(bytes) + 1
    end
    # An all-present page's definition levels are one RLE run.
    run = Parquet._encodelevelrun!(UInt8[], 20, UInt16(1), 1, true)
    @test run == Parquet._encodelevels!(UInt8[], fill(UInt16(1), 20), 1, true)
end

@testset "dictionary probe keeps repeated values and skips distinct ones" begin
    rows = 20_000
    encodings(values) = only(wrmetadata(take!(Parquet.write(IOBuffer(), (v=values,))
        )).row_groups).columns[1].meta_data.encodings
    distinct = collect(1:rows) .* 7919
    @test !(WRMD.Encoding.RLE_DICTIONARY in encodings(distinct))
    @test WRMD.Encoding.RLE_DICTIONARY in encodings([distinct[mod1(i, 2500)] for i in 1:rows])
    @test WRMD.Encoding.RLE_DICTIONARY in encodings([distinct[cld(i, 4)] for i in 1:rows])
    @test !(WRMD.Encoding.RLE_DICTIONARY in encodings(["s$i" for i in distinct]))
    @test WRMD.Encoding.RLE_DICTIONARY in encodings(["s$(i % 3000)" for i in 1:rows])
    # Values that cycle slower than a page's first few thousand rows still take the
    # dictionary, far below their PLAIN size; a sorted unique id column still does not.
    chunk(values) = only(wrmetadata(take!(Parquet.write(IOBuffer(), (v=values,);
        compress=nothing))).row_groups).columns[1].meta_data
    cycling = chunk([string("v", i % 5000) for i in 1:50_000])
    @test WRMD.Encoding.RLE_DICTIONARY in cycling.encodings
    @test cycling.total_compressed_size < (50_000 * (4 + 5)) ÷ 2
    ids = chunk(collect(Int64, 1:50_000))
    @test !(WRMD.Encoding.RLE_DICTIONARY in ids.encodings)
    @test ids.total_compressed_size < 50_000 * 8 + 1_000
end

@testset "the generated ARROW:schema carries time zones and durations" begin
    P = Dates.Microsecond
    zone = Symbol("America/New_York")
    stamps(Z) = [Parquet.Durations.ZonedTimestamp{P,Z}(
        Parquet.Durations.Timestamp{P}(Dates.UTInstant(P(1_700_000_000_000_000 + i))),
        Dates.UTC) for i in 1:3]
    table = (ny=stamps(zone), utc=stamps(:UTC), ms=Dates.Millisecond.(1:3),
        lists=[stamps(zone)[1:i] for i in 1:3], plain=[1, 2, 3])
    bytes = take!(Parquet.write(IOBuffer(), table; metadata=Dict("k" => "v")))
    @test [item.key for item in wrmetadata(bytes).key_value_metadata] ==
        ["k", "ARROW:schema"]
    readback = Parquet.Table(bytes)
    # The reader turns the entry into column types instead of user metadata.
    @test DataAPI.metadatakeys(readback) == ["k"]
    @test "ARROW:schema" in [item.key for item in
        Parquet.metadata(readback).key_value_metadata]
    @test eltype(readback.ny) == Parquet.Durations.ZonedTimestamp{P,zone}
    @test readback.ny == table.ny
    @test eltype(readback.utc) == Parquet.Durations.ZonedTimestamp{P,:UTC}
    @test eltype(readback.ms) == Dates.Millisecond
    @test collect(readback.lists[3]) == table.lists[3]
    @test eltype(readback.plain) == Int64
    # A Table rewrite generates the schema again rather than copying it.
    rewritten = Parquet.Table(take!(Parquet.write(IOBuffer(), readback)))
    @test eltype(rewritten.ny) == Parquet.Durations.ZonedTimestamp{P,zone}
    @test collect(rewritten.lists[2]) == table.lists[2]
    @test eltype(rewritten.ms) == Dates.Millisecond
end

@testset "a map without values is a list of keys in the ARROW:schema" begin
    corpus = get(ENV, "PARQUET_TESTING_DIR", joinpath(@__DIR__, "parquet-testing"))
    source = Parquet.Table(joinpath(corpus, "data", "map_no_value.parquet"))
    bytes = take!(Parquet.write(IOBuffer(), source))
    entry = last(wrmetadata(bytes).key_value_metadata)
    @test entry.key == "ARROW:schema"
    fields = Parquet._decodearrowschema(entry.value, Parquet.Limits())
    types = Dict(field.name => field.type for field in fields)
    # pyarrow reads such a map as list<key>; an Arrow Map would need a value field.
    @test types["my_map_no_v"] == 0x0c
    @test types["my_map"] == 0x11
    @test isequal(collect(Parquet.Table(bytes).my_map_no_v), collect(source.my_map_no_v))
end

@testset "0.8 read_parquet and write_parquet forward with a deprecation" begin
    mktempdir() do directory
        path = joinpath(directory, "old.parquet")
        @test (@test_deprecated write_parquet(path, (a=[1, 2],);
            compression_codec="ZSTD")) == path
        table = @test_deprecated read_parquet(path)
        @test table.a == [1, 2]
        # 0.8's keywords: a range of rows, use_threads, and batchsize (ignored).
        rows = @test_deprecated read_parquet(path; rows=2:2, use_threads=false,
            batchsize=10)
        @test rows.a == [2]
        file = Parquet.File(path)
        @test only(only(Parquet.metadata(file).row_groups).columns
            ).meta_data.codec == WRMD.CompressionCodec.ZSTD
        close(file)
    end
end

@testset "STRING and ENUM values must be UTF-8" begin
    bad = String(UInt8[0x61, 0xff])
    sink() = IOBuffer()
    invalid(column, row) = "column \"$column\" has a string at row $row that is not valid UTF-8"
    errors = try
        Parquet.write(sink(), (s=[bad],); ntasks=1)
        Any[]
    catch
        [entry.exception for entry in current_exceptions()]
    end
    @test length(errors) == 1
    @test only(errors) isa ArgumentError
    @test_throws invalid("s", 3) Parquet.write(sink(), (s=["a", "b", bad],))
    @test_throws "write binary data as Vector{UInt8} values" Parquet.write(sink(), (s=[bad],))
    @test_throws invalid("s", 3) Parquet.write(sink(),
        (s=Union{Missing,String}["a", missing, bad],))
    @test_throws invalid("s", 5) Parquet.write(sink(), (s=["a", "b", "c", "d", bad],);
        rowgroupsize=2)
    @test_throws invalid("s", 10) Parquet.write(sink(), (s=[fill("ok", 9); bad],);
        pagesize=10)
    @test_throws invalid("s", 3) Parquet.write(sink(), (s=repeat(["a", "b", bad], 1000),))
    @test_throws invalid("s", 2) Parquet.write(sink(), (s=PooledArray(["a", bad, "a"]),))
    @test_throws invalid("s", 4) Parquet.write(sink(),
        (s=SentinelArrays.ChainedVector([["a", "b"], ["c", bad]]),))
    @test_throws invalid("s", 2) Parquet.write(sink(), (s=[:a, Symbol(bad)],))
    @test_throws invalid("s", 2) Parquet.write(sink(), (s=['a', '\xff'],))
    @test_throws invalid("value", 2) Parquet.write(sink(),
        (value=Parquet.LogicalColumn(String["ok", bad], :enum),))
    @test_throws "column \"s\" (field \"s.list.element\") has a string at row 2" Parquet.write(
        sink(), (s=[["a"], ["b", bad]],))
    @test_throws "column \"s\" (field \"s.x\") has a string at row 2" Parquet.write(sink(),
        (s=[(x="a",), (x=bad,)],))
    @test_throws "column \"s\" (field \"s.key_value.key\") has a string at row 2" Parquet.write(
        sink(), (s=[Dict("a" => 1), Dict(bad => 2)],))
    # Rows count from the start of the table given to this call, across its partitions.
    writer = Parquet.Writer(sink())
    Parquet.write(writer, (s=["a", "b"],))
    @test_throws invalid("s", 2) Parquet.write(writer, (s=["c", bad],))
    @test_throws invalid("s", 4) Parquet.write(sink(),
        Tables.partitioner([(s=["a", "b"],), (s=["c", bad],)]))
    mktempdir() do directory
        @test_throws invalid("s", 4) Parquet.write(joinpath(directory, "data"),
            (k=[1, 2, 1, 2], s=["a", "b", "c", bad]); partitionby=:k)
    end
    text = [repeat("é", 200), "ü"^3, "abc", ""]
    # A 200-byte value's length prefix has its high bit set.
    ascii = [repeat("x", 200), "abc", "", "d"]
    table = Parquet.Table(take!(Parquet.write(sink(),
        (s=text, a=ascii, p=PooledArray(text)))))
    try
        @test table.s == text
        @test table.a == ascii
        @test table.p == text
    finally
        close(table)
    end
end

@testset "rows without a schema, non-tables, zero columns, and @enum values" begin
    generator = (row for row in [(a=1, b="x"), (a=2, b="y")] if row.a > 1)
    @test wrcolumn(take!(Parquet.write(IOBuffer(), generator)), :b) == ["y"]
    dicts = [Dict(:a => 1), Dict(:a => 2)]
    @test wrcolumn(take!(Parquet.write(IOBuffer(), dicts)), :a) == [1, 2]
    @test_throws "Parquet.write needs a Tables.jl table" Parquet.write(IOBuffer(), [1, 2])
    @test_throws "got Int64" Parquet.write(IOBuffer(), 1)
    @test_throws "pass Tables.partitioner(tables)" Parquet.write(IOBuffer(),
        [Tables.table([1 2]), Tables.table([3 4])])
    for empty in (NamedTuple(), Tables.partitioner([NamedTuple(), NamedTuple()]))
        table = Parquet.Table(take!(Parquet.write(IOBuffer(), empty)))
        @test isempty(Tables.columnnames(table))
        @test Parquet._tablerows(table) == 0
    end
    bytes = take!(Parquet.write(IOBuffer(), (c=[wrred, wrblue],
        o=Union{Missing,WRColor}[missing, wrgreen])))
    @test wrcolumn(bytes, :c) == ["wrred", "wrblue"]
    @test isequal(wrcolumn(bytes, :o), [missing, "wrgreen"])
    # STRING, which pyarrow reads as strings (it reads ENUM as binary).
    @test wrmetadata(bytes).schema[2].logicalType.STRING !== nothing
end

@testset "later tables convert exactly, so integers never become Bool values" begin
    @test_throws "column \"a\" holds Int64 values but the file's column holds Bool values" Parquet.Writer(IOBuffer()) do writer
        Parquet.write(writer, (a=[true],))
        Parquet.write(writer, (a=[1],))
    end
    parts = Tables.partitioner([(a=[true],), (a=[1],)])
    @test_throws "holds Bool values" Parquet.write(IOBuffer(), parts)
    bytes = take!(Parquet.Writer(IOBuffer()) do writer
        Parquet.write(writer, (a=[true],))
        Parquet.write(writer, (a=Union{Missing,Bool}[missing, false],))
    end)
    @test isequal(wrcolumn(bytes, :a), [true, missing, false])
end

@testset "a column that is only missing takes its type from a later table" begin
    bytes = take!(Parquet.Writer(IOBuffer()) do writer
        Parquet.write(writer, (id=[1, 2], note=[missing, missing], t=[missing, missing]))
        Parquet.write(writer, (id=[3], note=["late"], t=[DateTime(2024)]))
        Parquet.write(writer, (id=[4], note=[missing], t=[missing]))
    end)
    @test isequal(wrcolumn(bytes, :note), [missing, missing, "late", missing])
    @test isequal(wrcolumn(bytes, :t), [missing, missing, Parquet.Durations.Timestamp{
        Millisecond}(DateTime(2024)), missing])
    metadata = wrmetadata(bytes)
    @test all(group.columns[2].meta_data.type_ == WRMD.Type.BYTE_ARRAY
        for group in metadata.row_groups)
    # The same through the partitions of one source.
    parts = Tables.partitioner([(id=[1], note=[missing]), (id=[2], note=["x"])])
    @test isequal(wrcolumn(take!(Parquet.write(IOBuffer(), parts)), :note), [missing, "x"])
    # An all-missing column later typed Int64 is an integer column, not a duration: the
    # ARROW:schema gets no hint for it.
    function nohints(bytes)
        file = Parquet.File(bytes)
        return isempty(Parquet._arrowhints(file.metadata, Parquet.Schema(file.metadata),
            Parquet.Limits()))
    end
    bytes = take!(Parquet.write(IOBuffer(), Tables.partitioner([(a=[missing],), (a=[1],)])))
    @test isequal(wrcolumn(bytes, :a), [missing, 1]) && nohints(bytes)
    @test eltype(wrcolumn(bytes, :a)) === Union{Missing,Int64}
    bytes = take!(Parquet.Writer(IOBuffer()) do writer
        Parquet.write(writer, (a=Any[missing, missing], b=[1.5, 2.5]))
        Parquet.write(writer, (a=[3, 4], b=[3.5, 4.5]))
    end)
    @test isequal(wrcolumn(bytes, :a), [missing, missing, 3, 4]) && nohints(bytes)
    @test eltype(wrcolumn(bytes, :a)) === Union{Missing,Int64}
    # A null column cannot become nested once null pages are written.
    @test_throws "cannot become nested" Parquet.Writer(IOBuffer()) do writer
        Parquet.write(writer, (note=[missing],))
        Parquet.write(writer, (note=[[1]],))
    end
end

@testset "partitioned sources that declare a schema keep required columns" begin
    parts = [(id=[1, 2], x=Union{Missing,Float64}[1.5, missing]),
        (id=[3], x=Union{Missing,Float64}[2.5])]
    table = Parquet.Table(take!(Parquet.write(IOBuffer(), WRDeclaredParts(parts))))
    @test Tables.schema(table).types == (Int64, Union{Missing,Float64})
    @test table.id == 1:3 && isequal(table.x, [1.5, missing, 2.5])
    # Without a declared schema a later partition can hold missing, so every column is
    # nullable.
    undeclared = Parquet.Table(take!(Parquet.write(IOBuffer(), Tables.partitioner(parts))))
    @test Tables.schema(undeclared).types == (Union{Missing,Int64}, Union{Missing,Float64})
    mktempdir() do lake
        Parquet.write(lake, WRDeclaredParts([(k=[1, 2], id=[1, 2]), (k=[1], id=[3])]);
            partitionby=:k)
        @test Tables.schema(Parquet.Table(lake)).types == (Int64, Int64)
    end
    @test_throws "field is required" Parquet.write(IOBuffer(),
        WRDeclaredParts([(id=[1],), (id=[missing],)]))
end

@testset "partition nullability comes from the whole source" begin
    batches = NamedTuple[
        (k=[1], id=[1], price=[2.5], tags=[missing]),
        (k=[2], id=[2], price=[missing], tags=[[1, 2]]),
        (k=[2], id=[3], price=[3.0], tags=[missing])]
    types = (Int, Int, Union{Missing,Float64}, Union{Missing,Vector{Int}})
    source = WRDeclaredParts(batches, Tables.Schema((:k, :id, :price, :tags), types))
    function check(table)
        @test eltype(table.id) === Int
        @test eltype(table.price) === Union{Missing,Float64}
        @test isequal(table.price, [2.5, missing, 3.0])
        @test isequal(table.tags, [missing, [1, 2], missing])
        @test eltype(table.tags[2]) === Int
    end
    check(Parquet.Table(take!(Parquet.write(IOBuffer(), source))))
    mktempdir() do lake
        Parquet.write(lake, source; partitionby=:k)
        check(Parquet.Table(lake))
    end
    # A names-only schema gives no guarantees about later batches.
    namesonly = WRDeclaredParts([(a=[1],), (a=[missing],)], Tables.Schema((:a,), nothing))
    @test isequal(Parquet.Table(take!(Parquet.write(IOBuffer(), namesonly))).a, [1, missing])
    emptyfirst = WRDeclaredParts([(a=Missing[],), (a=[1],)], Tables.Schema((:a,), (Int,)))
    result = Parquet.Table(take!(Parquet.write(IOBuffer(), emptyfirst)))
    @test result.a == [1] && eltype(result.a) === Int
end
