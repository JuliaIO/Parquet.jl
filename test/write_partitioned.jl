using Dates
using Tables

function wpfiles(root)
    files = String[]
    for (directory, _, names) in walkdir(root), name in names
        push!(files, replace(relpath(joinpath(directory, name), root), '\\' => '/'))
    end
    return sort!(files)
end

struct WPShiftedVector{T} <: AbstractVector{T}
    values::Vector{T}
    start::Int
end
Base.size(column::WPShiftedVector) = size(column.values)
Base.axes(column::WPShiftedVector) =
    (column.start:(column.start + length(column.values) - 1),)
Base.getindex(column::WPShiftedVector, index::Int) = column.values[index - column.start + 1]

@testset "wide Hive writes keep field order" begin
    mktempdir() do directory
        names = [Symbol("c", i) for i in 1:1024]
        matrix = reshape(1:2048, 2, 1024)
        Parquet.write(directory, Tables.table(matrix; header=names); partitionby=:c2)
        table = Parquet.Table(directory)
        @test collect(Tables.columnnames(table)) == [names[1]; names[3:end]; :c2]
        @test table.c1 == [1, 2] && table.c2 == [3, 4] && table.c1024 == [2047, 2048]
    end
end

@testset "partition names stay within the dataset" begin
    mktempdir() do directory
        root = joinpath(directory, "lake")
        outside = joinpath(directory, "outside", "k=1")
        mkpath(outside)
        write(joinpath(outside, "keep.txt"), "previous")
        name = Symbol("../outside/k")
        table = NamedTuple{(name, :value)}(([1], [2]))
        Parquet.write(root, table; partitionby=name, existing=:delete_matching)
        @test read(joinpath(outside, "keep.txt"), String) == "previous"
        @test readdir(outside) == ["keep.txt"]
        @test wpfiles(root) == ["%2E.%2Foutside%2Fk=1/part-0.parquet"]
        @test Tables.getcolumn(Parquet.Table(root), name) == [1]
        for name in (:_key, Symbol(".key"), Symbol("a=b"), Symbol("a\\b"), Symbol("é/δ"))
            root = joinpath(directory, string(length(readdir(directory))))
            table = NamedTuple{(name, :value)}(([1, 2], [10, 20]))
            Parquet.write(root, table; partitionby=name)
            @test Tables.getcolumn(Parquet.Table(root), name) == [1, 2]
        end
        @test_throws "nonempty name" Parquet.write(joinpath(directory, "empty"),
            NamedTuple{(Symbol(""), :v)}(([1], [2])); partitionby=Symbol(""))
        @test_throws "reserved Hive null value" Parquet.write(joinpath(directory, "null"),
            (key=["__HIVE_DEFAULT_PARTITION__"], v=[1]); partitionby=:key)
        if !Sys.iswindows()
            root = joinpath(directory, "links")
            mkpath(root)
            symlink(dirname(outside), joinpath(root, "a=1"))
            @test_throws "symbolic link" Parquet.write(root,
                (a=[1], k=[1], value=[3]); partitionby=[:a, :k], existing=:delete_matching)
            @test read(joinpath(outside, "keep.txt"), String) == "previous"
            @test readdir(outside) == ["keep.txt"]
        end
    end
end

@testset "Hive partition spellings identify distinct directories" begin
    mktempdir() do directory
        # Check the target volume, since case sensitivity varies on the same OS.
        mkdir(joinpath(directory, "Gold"))
        distinct = !isdir(joinpath(directory, "gold"))
        rows = (id=[1, 2], k=["Gold", "gold"], n=[1, 2])
        parts = Tables.partitioner([(id=[1], k=["Gold"]), (id=[2], k=["gold"])])
        for (name, input, keys) in (("single", rows, :k), ("nested", rows, [:k, :n]),
                ("stream", parts, :k))
            root = joinpath(directory, name)
            if distinct
                Parquet.write(root, input; partitionby=keys)
                table = Parquet.Table(root)
                @test table.k[sortperm(table.id)] == rows.k
            else
                @test_throws "same directory" Parquet.write(root, input; partitionby=keys)
                @test isempty(wpfiles(root))
            end
        end
        root = joinpath(directory, "replacement")
        Parquet.write(root, (id=[1], k=["Gold"]); partitionby=:k)
        firstfile = joinpath(root, "k=Gold", "part-0.parquet")
        original = read(firstfile)
        if distinct
            Parquet.write(root, (id=[2], k=["gold"]); partitionby=:k, existing=:delete_matching)
            @test sort(collect(Parquet.Table(root).id)) == [1, 2]
        else
            @test_throws "same directory" Parquet.write(root, (id=[2], k=["gold"]);
                partitionby=:k, existing=:delete_matching)
        end
        @test read(firstfile) == original
        file = joinpath(root, "k=other")
        write(file, "keep")
        @test_throws "not a directory" Parquet.write(root, (id=[3], k=["other"]);
            partitionby=:k, existing=:delete_matching)
        @test read(file, String) == "keep"
        dots = joinpath(directory, "dots")
        values = ["name", "name.", "name..", "."]
        Parquet.write(dots, (id=1:4, k=values); partitionby=:k)
        table = Parquet.Table(dots)
        @test table.k[sortperm(table.id)] == values
    end
end

@testset "partitioned writes validate all column lengths before replacement" begin
    mktempdir() do directory
        Parquet.write(directory, (k=[1], value=[10]); partitionby=:k)
        original = read(joinpath(directory, "k=1", "part-0.parquet"))
        for table in ((k=[1], value=[20, 30]), (k=[1, 2], value=[20]),
                (k=[1], other=[2, 3], value=[20]))
            @test_throws "different lengths" Parquet.write(directory, table;
                partitionby=:k, existing=:delete_matching)
            @test read(joinpath(directory, "k=1", "part-0.parquet")) == original
        end
    end
    mktempdir() do directory
        Parquet.write(directory, (k=WPShiftedVector([1, 2, 1], -1),
            other=WPShiftedVector([true, false, true], 4),
            value=WPShiftedVector([10, 20, 30], 8)); partitionby=[:k, :other])
        @test Parquet.Table(joinpath(directory, "k=1", "other=true", "part-0.parquet")).value ==
            [10, 30]
        @test Parquet.Table(joinpath(directory, "k=2", "other=false", "part-0.parquet")).value ==
            [20]
    end
end

# A stream of tables that must be written partition by partition, never as a whole.
struct WPStream
    parts::Vector{Any}
end
Tables.istable(::Type{WPStream}) = true
Tables.partitions(stream::WPStream) = stream.parts
Tables.columns(::WPStream) = error("the stream was read as one table")

wpsorted(table) = (order = sortperm(collect(table.id)); map(c -> collect(c)[order],
    NamedTuple{Tuple(Tables.columnnames(table))}(Tuple(Tables.getcolumn(table, n)
        for n in Tables.columnnames(table)))))

@testset "partitioned writes" begin
    root = mktempdir()
    data = (id=collect(1:8), value=[i / 2 for i in 1:8],
        s=["a/b c", "a/b c", "%=", "é", "", missing, "~x_.y-", "a/b c"],
        flag=[true, false, true, false, missing, true, false, true],
        day=[Date(2024, 1, i % 2 + 1) for i in 1:8],
        n=[1, 2, 1, 2, 1, 2, 1, 2])
    dir = joinpath(root, "escapes")
    @test Parquet.write(dir, data; partitionby=[:s, :flag]) == dir
    # Values are percent-encoded like pyarrow's: everything but A-Z a-z 0-9 - . _ ~.
    @test wpfiles(dir) == [
        "s=%25%3D/flag=true/part-0.parquet",
        "s=/flag=__HIVE_DEFAULT_PARTITION__/part-0.parquet",
        "s=__HIVE_DEFAULT_PARTITION__/flag=true/part-0.parquet",
        "s=a%2Fb%20c/flag=false/part-0.parquet",
        "s=a%2Fb%20c/flag=true/part-0.parquet",
        "s=~x_.y-/flag=false/part-0.parquet",
        "s=%C3%A9/flag=false/part-0.parquet",
    ] |> sort
    # The key columns live only in the paths.
    file = Parquet.Table(joinpath(dir, "s=a%2Fb%20c/flag=true/part-0.parquet"))
    @test Tables.columnnames(file) == (:id, :value, :day, :n)
    @test file.id == [1, 8]
    back = wpsorted(Parquet.Table(dir))
    @test back.id == data.id && back.value == data.value && back.day == data.day
    # An empty string round-trips, as in pyarrow, Polars, and DuckDB.
    @test isequal(back.s, data.s)
    @test isequal(back.flag, data.flag)

    typed = joinpath(root, "typed")
    Parquet.write(typed, data; partitionby=(:day, :n))
    @test "day=2024-01-02/n=1/part-0.parquet" in wpfiles(typed)
    back = wpsorted(Parquet.Table(typed))
    @test back.day == data.day && back.n == data.n && isequal(back.s, data.s)
    floats = joinpath(root, "floats")
    Parquet.write(floats, (id=[1, 2], f=[1.0, 2.5]); partitionby=:f)
    @test wpfiles(floats) == ["f=1.0/part-0.parquet", "f=2.5/part-0.parquet"]
    @test wpsorted(Parquet.Table(floats)).f == [1.0, 2.5]

    # A non-empty directory is an error unless the matching partitions may be replaced.
    @test_throws "not empty" Parquet.write(typed, data; partitionby=[:day, :n])
    Parquet.write(typed, (id=[100], s=["new"], day=[Date(2024, 1, 2)], n=[1]);
        partitionby=[:day, :n], existing=:delete_matching)
    @test readdir(joinpath(typed, "day=2024-01-02", "n=1")) == ["part-0.parquet"]
    back = Parquet.Table(typed)
    @test sort(collect(back.id)) == [2, 4, 6, 8, 100]
    @test_throws "existing must be" Parquet.write(joinpath(root, "x"), data;
        partitionby=:n, existing=:overwrite)
    @test_throws "only to partitioned" Parquet.write(joinpath(root, "y.parquet"), data;
        existing=:delete_matching)
    @test_throws "must be a path" Parquet.write(IOBuffer(), data; partitionby=:n)
    @test_throws "not a column" Parquet.write(joinpath(root, "z"), data;
        partitionby=:missingcolumn)
    @test_throws "every column" Parquet.write(joinpath(root, "z"), (n=[1],);
        partitionby=:n)
    @test_throws "partition by integer" Parquet.write(joinpath(root, "z"),
        (id=[1], t=[Time(1)]); partitionby=:t)
    @test !isdir(joinpath(root, "z")) || isempty(wpfiles(joinpath(root, "z")))

    # Partitions of the input stream into the same files, every column nullable. Past
    # the open-file limit the oldest file is finished, so with more keys than the limit
    # in every input partition each key continues in a new file.
    stream = joinpath(root, "stream")
    keys = Parquet._MAX_OPEN_PARTITIONS + 6
    parts = [(id=collect(1:keys) .+ keys * (p - 1), k=collect(1:keys),
        l=[[i, i] for i in 1:keys]) for p in 1:2]
    Parquet.write(stream, Tables.partitioner(parts); partitionby=:k, rowgroupsize=1)
    files = wpfiles(stream)
    @test count(endswith("part-1.parquet"), files) == keys
    @test length(files) == 2keys
    back = wpsorted(Parquet.Table(stream))
    @test back.id == collect(1:2keys)
    @test back.l == [[i, i] for i in vcat(1:keys, 1:keys)]
    file = Parquet.File(joinpath(stream, "k=70", "part-0.parquet"))
    @test Missing <: Tables.schema(file).types[1]
    close(file)

    streamed = joinpath(root, "streamed")
    Parquet.write(streamed, WPStream(Any[(k=[1, 2], v=[1, 2]), (k=[1], v=[3])]);
        partitionby=:k)
    @test sort(collect(Parquet.Table(streamed).v)) == [1, 2, 3]

    # File metadata comes from the input; partition columns have no column metadata.
    meta = joinpath(root, "meta")
    Parquet.write(meta, data; partitionby=:n, metadata=["origin" => "test"],
        colmetadata=(n=["unit" => "count"], id=["unit" => "row"]))
    file = Parquet.File(joinpath(meta, "n=1", "part-0.parquet"))
    @test Parquet.DataAPI.metadata(file, "origin") == "test"
    @test Parquet.DataAPI.colmetadata(file, :id, "unit") == "row"
    close(file)
end

@testset "partitioned writes by timestamp keys" begin
    # Directory names as pyarrow writes them, with the key's unit; they read as strings.
    root = mktempdir()
    stamp(P, ticks) = Parquet.Durations.Timestamp{P}(Dates.UTInstant(P(ticks)))
    Parquet.write(joinpath(root, "naive"), (k=[DateTime(2024, 1, 1, 12, 30),
        DateTime(2024, 1, 1, 0, 0, 0, 123)], v=[1, 2]); partitionby=:k)
    @test wpfiles(joinpath(root, "naive")) == [
        "k=2024-01-01%2000%3A00%3A00.123/part-0.parquet",
        "k=2024-01-01%2012%3A30%3A00.000/part-0.parquet"]
    Parquet.write(joinpath(root, "micros"), (k=[stamp(Microsecond, 1_704_067_200_000_123)],
        v=[1]); partitionby=:k)
    @test wpfiles(joinpath(root, "micros")) ==
        ["k=2024-01-01%2000%3A00%3A00.000123/part-0.parquet"]
    utc = Parquet.Durations.ZonedTimestamp{Millisecond,:UTC}(
        stamp(Millisecond, 1_704_112_200_000), Dates.UTC)
    Parquet.write(joinpath(root, "utc"), (k=[utc], v=[1]); partitionby=:k)
    @test wpfiles(joinpath(root, "utc")) == ["k=2024-01-01%2012%3A30%3A00.000Z/part-0.parquet"]
    table = Parquet.Table(joinpath(root, "naive"))
    @test sort(collect(table.k)) == ["2024-01-01 00:00:00.123", "2024-01-01 12:30:00.000"]
end
