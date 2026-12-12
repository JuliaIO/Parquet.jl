using Test
import Tables

# `value` with the fields in `changes` replaced.
epwith(value; changes...) = typeof(value)((get(() -> getfield(value, name), changes, name)
    for name in fieldnames(typeof(value)))...)

@testset "Parquet.read gives a sink nested columns it can grow and reorder" begin
    mktempdir() do directory
        path = joinpath(directory, "nested.parquet")
        tags = [["a", "b"], String[], ["c"]]
        points = [(x=1, y=2.0), (x=3, y=4.0), (x=5, y=6.0)]
        attrs = [Dict("k" => 1), Dict{String,Int}(), Dict("m" => 2)]
        Parquet.write(path, (; tags, points, attrs))
        columns = Parquet.read(path, Tables.columntable)
        @test columns.tags isa Vector && columns.points isa Vector && columns.attrs isa Vector
        @test columns.tags == tags && columns.points == points && columns.attrs == attrs
        push!(columns.tags, columns.tags[1])
        reverse!(columns.points)
        @test columns.tags == [tags; [["a", "b"]]]
        @test columns.points == reverse(points)
    end
end

@testset "a Dataset is a Tables.jl source" begin
    mktempdir() do directory
        root = joinpath(directory, "data")
        Parquet.write(root, (x=[1, 2, 3], part=["a", "a", "b"]); partitionby=[:part])
        dataset = Parquet.Dataset(root)
        @test Tables.istable(dataset)
        @test Tables.columnnames(dataset) == (:x, :part)
        @test Tables.columntable(dataset) == (x=[1, 2, 3], part=["a", "a", "b"])
        @test Tables.columntable(Parquet.Dataset(root; filter=Parquet.col(:x) > 1)) ==
            (x=[2, 3], part=["a", "b"])
    end
end

@testset "dataset filters on a column that one file lacks" begin
    mktempdir() do directory
        paths = [joinpath(directory, "a.parquet"), joinpath(directory, "b.parquet")]
        Parquet.write(paths[1], (x=[1, 2, 3], b=[1, missing, 3]))
        Parquet.write(paths[2], (x=[4, 5, 6],))
        # The second file's rows read with b missing.
        b = Parquet.col(:b)
        for (filter, x) in ((Parquet.isnull(b), [2, 4, 5, 6]), (!Parquet.isnull(b), [1, 3]),
                (b < 2, [1]), ((b < 2) | (Parquet.col(:x) > 4), [1, 5, 6]))
            @test Parquet.Table(paths; filter).x == x
            @test Tables.columntable(Parquet.Dataset(paths; filter)).x == x
        end
    end
end

@testset "an invalid value in a nested column names the column" begin
    # INTERVAL holds whole milliseconds.
    bad = Parquet.Durations.Duration(0, 0, 5)
    for table in ((spans=[[Parquet.Durations.Duration(1, 0, 0)], [bad]],),
            (spans=[(span=bad,)],), (spans=[Dict("a" => bad)],))
        @test_throws ArgumentError Parquet.write(IOBuffer(), table)
        @test_throws "field \"spans\"" Parquet.write(IOBuffer(), table)
    end
end

@testset "Parquet.Writer rejects a later table with other columns" begin
    for later in ((a=[3], b=[4], c=[5]), (a=[3],))
        Parquet.Writer(IOBuffer()) do writer
            Parquet.write(writer, (a=[1], b=[2]))
            error = try
                Parquet.write(writer, later)
            catch err
                err
            end
            @test error isa ArgumentError && occursin("[\"a\", \"b\"]", error.msg)
        end
    end
end

@testset "a null struct map key in a file is a FormatError" begin
    # Declaring a written map's struct key optional, with its pages unchanged, makes
    # every present key read as a null one.
    bytes = take!(Parquet.write(IOBuffer(),
        (m=Union{Missing,Dict{@NamedTuple{a::Int},Int}}[Dict((a=1,) => 10), missing],)))
    metadata = Parquet.metadata(Parquet.File(bytes))
    schema = [element.name == "key" ? epwith(element;
        repetition_type=Parquet.Metadata.FieldRepetitionType.OPTIONAL) : element
        for element in metadata.schema]
    footer = Parquet.Thrift.encode(epwith(metadata; schema))
    footerlength = Int(ltoh(reinterpret(UInt32, bytes[(end - 7):(end - 4)])[1]))
    hostile = vcat(bytes[1:(end - 8 - footerlength)], footer,
        reinterpret(UInt8, [htol(UInt32(length(footer)))]), b"PAR1")
    @test_throws Parquet.FormatError Parquet.Table(hostile)
    @test_throws "null map key" Parquet.Table(hostile)
end
