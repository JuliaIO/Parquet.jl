using Dates
using Tables
import DataAPI

# ARROW:schema values written by pyarrow 25.0.1 and Polars 1.43.2. pyarrow's schema:
# ts_ny timestamp[us, America/New_York], ts_off timestamp[ms, +05:30], ts_utc
# timestamp[ns, UTC], ts_naive timestamp[s], dur_s/ms/us/ns duration, big large_string,
# dict dictionary<string>, st struct<t timestamp[us, Europe/Paris], d duration[ms]>,
# lst list<timestamp[ms, Asia/Tokyo]>. Polars': ts datetime[us, America/New_York],
# d duration[ms], naive datetime[ns].
const ARROW_SCHEMA_PYARROW = "/////9ADAAAQAAAAAAAKAA4ABgAFAAgACgAAAAABBAAQAAAAAAAKAAwAAAAEAAgACgAAADwAAAAEAAAAAQAAAAwAAAAIAAwABAAIAAgAAAAUAAAABAAAAAcAAABweWFycm93AAYAAABvcmlnaW4AAAwAAAAQAwAAwAIAAIQCAABQAgAAHAIAAPABAADAAQAAkAEAAGgBAAAUAQAAcAAAAAQAAAAw/f//AAABDBQAAAAYAAAABAAAAAEAAAAQAAAAAwAAAGxzdADQ/f//WP3//wAAAQoQAAAAGAAAAAQAAAAAAAAABAAAAGl0ZW0AAAAASP3//wAAAQAEAAAACgAAAEFzaWEvVG9reW8AAJj9//8AAAENGAAAABwAAAAEAAAAAgAAADgAAAAQAAAAAgAAAHN0AAA8/v//xP3//wAAARIQAAAAFAAAAAQAAAAAAAAAAQAAAGQAAABg/v//6P3//wAAAQoQAAAAFAAAAAQAAAAAAAAAAQAAAHQAAADU/f//AAACAAQAAAAMAAAARXVyb3BlL1BhcmlzAAAAABAAGAAIAAYABwAMABAAFAAQAAAAAAABBRQAAABAAAAAIAAAAAQAAAAAAAAABAAAAGRpY3QAAAAACAAIAAAABAAIAAAADAAAAAgADAAIAAcACAAAAAAAAAEgAAAAAP///4j+//8AAAEUEAAAABQAAAAEAAAAAAAAAAMAAABiaWcAJP///6z+//8AAAESEAAAABgAAAAEAAAAAAAAAAYAAABkdXJfbnMAAIL///8AAAMA2P7//wAAARIQAAAAGAAAAAQAAAAAAAAABgAAAGR1cl91cwAArv///wAAAgAE////AAABEhAAAAAYAAAABAAAAAAAAAAGAAAAZHVyX21zAACk////LP///wAAARIQAAAAHAAAAAQAAAAAAAAABQAAAGR1cl9zAAYACAAGAAYAAAAAAAAAXP///wAAAQoQAAAAIAAAAAQAAAAAAAAACAAAAHRzX25haXZlAAAAAAQABAAEAAAAjP///wAAAQoQAAAAGAAAAAQAAAAAAAAABgAAAHRzX3V0YwAAfP///wAAAwAEAAAAAwAAAFVUQwDE////AAABChAAAAAYAAAABAAAAAAAAAAGAAAAdHNfb2ZmAAC0////AAABAAQAAAAGAAAAKzA1OjMwAAAQABQACAAGAAcADAAAABAAEAAAAAAAAQoQAAAAIAAAAAQAAAAAAAAABQAAAHRzX255AAAACAAMAAYACAAIAAAAAAACAAQAAAAQAAAAQW1lcmljYS9OZXdfWW9yawAAAAAAAAAA"
const ARROW_SCHEMA_POLARS = "/////+8AAAAEAAAA8v///xQAAAAEAAEAAAAKAAsACAAKAAQA+P///wwAAAAIAAgAAAAEAAMAAABkAAAAOAAAAAQAAACU////IAAAABAAAAAIAAAAAQoAAAAAAAD6////AwAGAAYABAAFAAAAbmFpdmUAAADE////HAAAABAAAAAIAAAAARIAAAAAAAD8////BAAEAAEAAABkAAAA7P///1AAAAAgAAAAGAAAAAEKAAAQABIABAAQABEACAAAAAwAAAAAAPT///8QAAAAAgAAAAgACgAIAAQAEAAAAEFtZXJpY2EvTmV3X1lvcmsAAAAAAgAAAHRzAA=="

DS = Parquet.Durations

# `bytes` with its key-value metadata replaced by an ARROW:schema of `text`.
function witharrowschema(bytes::Vector{UInt8}, text)
    metadata = Parquet.Thrift.decode(copy(Parquet.readfooter(Parquet.source(bytes)).bytes),
        Parquet.Metadata.FileMetaData)
    return tablerewritefooter(bytes, tablereplace(metadata; key_value_metadata=
        [Parquet.Metadata.KeyValue(key="ARROW:schema", value=text)]))
end

zoned(P, ticks) = DS.ZonedTimestamp{P,:UTC}(DS.Timestamp{P}(Dates.UTInstant(P(ticks))), Dates.UTC)

# An ARROW:schema of `depth` nested fields in which each field lists the next one
# `fanout` times and every field's name is the one string `name`: a message of a few
# hundred bytes whose offsets, followed one by one, reach fanout^depth fields.
function repeatedoffsetschema(depth, fanout, name)
    b = UInt8[]
    put(x) = (append!(b, reinterpret(UInt8, [htol(x)])); length(b) - sizeof(x))
    point(at, to) = (b[(at + 1):(at + 4)] = reinterpret(UInt8, [htol(UInt32(to - at))]))
    table(vtable) = put(Int32(length(b) - vtable))
    root = put(UInt32(0))
    # Vtables: Message {header_type, header}, Schema {fields}, Field {name, children}.
    vmessage = length(b); foreach(put, UInt16[10, 12, 0, 4, 8])
    point(root, table(vmessage)); put(UInt32(1)); header = put(UInt32(0))
    vschema = length(b); foreach(put, UInt16[8, 8, 0, 4])
    point(header, table(vschema)); fields = put(UInt32(0))
    vfield = length(b); foreach(put, UInt16[16, 12, 4, 0, 0, 0, 0, 8])
    point(fields, put(UInt32(1))); slots = [put(UInt32(0))]
    names = Int[]
    for level in 1:depth
        field = table(vfield); push!(names, put(UInt32(0))); children = put(UInt32(0))
        foreach(slot -> point(slot, field), slots)
        count = level < depth ? fanout : 0
        point(children, put(UInt32(count))); slots = [put(UInt32(0)) for _ in 1:count]
    end
    text = put(UInt32(sizeof(name))); append!(b, codeunits(name)); push!(b, 0x00)
    foreach(slot -> point(slot, text), names)
    return Parquet.Base64.base64encode(vcat(reinterpret(UInt8, htol.(UInt32[0xffffffff,
        length(b)])), b))
end

@testset "ARROW:schema decoding" begin
    fields = Parquet._decodearrowschema(ARROW_SCHEMA_PYARROW, Parquet.Limits())
    @test [field.name for field in fields] == ["ts_ny", "ts_off", "ts_utc", "ts_naive",
        "dur_s", "dur_ms", "dur_us", "dur_ns", "big", "dict", "st", "lst"]
    @test fields[1].type == Parquet._ARROW_TIMESTAMP && fields[1].unit == 2 &&
        fields[1].timezone == "America/New_York"
    @test fields[2].timezone == "+05:30" && fields[4].timezone === nothing
    @test [field.type for field in fields[5:8]] == fill(Parquet._ARROW_DURATION, 4)
    @test [field.unit for field in fields[5:8]] == 0:3
    @test [child.name for child in fields[11].children] == ["t", "d"]
    @test fields[11].children[1].timezone == "Europe/Paris"
    @test only(fields[12].children).timezone == "Asia/Tokyo"
    @test all(field -> field.nullable, fields)

    for text in ("not base64!", ARROW_SCHEMA_PYARROW[1:40], "AAAA",
            Parquet.Base64.base64encode(UInt8[0xff, 0xff, 0xff, 0xff, 0x10, 0x00, 0x00, 0x00]))
        @test_throws Parquet.FormatError Parquet._decodearrowschema(text, Parquet.Limits())
    end

    # A zone name with a NUL byte (a corrupt footer) is ignored; the column reads as UTC.
    bytes = Parquet._encodefile((ts=[zoned(Microsecond, 5)],))
    schema = Parquet.Schema(Parquet.File(bytes).metadata)
    text = Parquet._arrowschema(schema; hints=Dict{Vector{String},Any}(["ts"] => "Bad\0Zone"))
    table = Parquet.Table(witharrowschema(bytes, text))
    @test only(table.ts) == zoned(Microsecond, 5)
end

@testset "ARROW:schema offsets that repeat" begin
    # Shared tables (2^18 fields) and a shared 100 KB string (1,001 copies) stop decoding
    # once they cost twice the message; the file opens without the ARROW:schema.
    bytes = Parquet._encodefile((x=[1, 2, 3],))
    for (depth, fanout, name) in ((18, 2, ""), (2, 1000, "x"^100_000))
        text = repeatedoffsetschema(depth, fanout, name)
        @test_throws Parquet.FormatError Parquet._decodearrowschema(text, Parquet.Limits())
        file = witharrowschema(bytes, text)
        Parquet.File(file)
        @test (@allocated Parquet.File(file)) < 16 * 2^20
        @test Parquet.Table(file).x == [1, 2, 3]
    end
    fields = Parquet._decodearrowschema(repeatedoffsetschema(3, 2, "f"), Parquet.Limits())
    @test only(fields).name == "f" && length(only(fields).children) == 2
end

@testset "ARROW:schema Bool bytes" begin
    # A FlatBuffers Bool is a byte, and any byte but 0 is true: here nullable and the
    # signedness of a 128-bit integer.
    field = Parquet._arrowfieldobject("x", 0x02,
        (Parquet._ARROW_INT, Parquet._fbobject(Int32(128), 0x02)), Parquet._FBObject[])
    flat = Parquet._fbbuffer(Parquet._fbobject(Int16(4), Parquet._ARROW_SCHEMA_HEADER,
        Parquet._fbobject(Int16(0), [field], nothing, nothing), nothing, nothing))
    text = Parquet.Base64.base64encode(vcat(reinterpret(UInt8,
        htol.(UInt32[0xffffffff, length(flat)])), flat))
    decoded = only(Parquet._decodearrowschema(text, Parquet.Limits()))
    @test decoded.nullable === true && decoded.signed === true
    @test Parquet._int128type(decoded) === Int128
end

@testset "ARROW:schema read types" begin
    # A Julia file shaped like Polars' (UTC timestamps, an INT64 count, a local
    # timestamp) reads with the zone and duration unit Polars recorded.
    bytes = Parquet._encodefile((ts=[zoned(Microsecond, 1_700_000_000_000_000)],
        d=Int64[1500], naive=[DS.Timestamp{Nanosecond}(Dates.UTInstant(Nanosecond(1)))]))
    table = Parquet.Table(witharrowschema(bytes, ARROW_SCHEMA_POLARS))
    @test eltype(table.ts) == DS.ZonedTimestamp{Microsecond,Symbol("America/New_York")}
    @test table.ts[1].utc == zoned(Microsecond, 1_700_000_000_000_000).utc
    @test table.d == [Millisecond(1500)]
    @test eltype(table.naive) == DS.Timestamp{Nanosecond}
    # Without the ARROW:schema, or with one that does not match, the Parquet types stand.
    for text in ("not base64!", ARROW_SCHEMA_PYARROW)
        plain = Parquet.Table(witharrowschema(bytes, text))
        @test eltype(plain.ts) == DS.ZonedTimestamp{Microsecond,:UTC}
        @test plain.d == [1500]
    end

    # Nested fields: struct children, list elements, and map values, from a schema this
    # package generates; pyarrow 25.0.1 and Polars 1.43.2 read these schemas too.
    nested = Parquet._encodefile((
        st=[(t=zoned(Microsecond, 7), d=Int64(2))],
        lst=[[zoned(Millisecond, 3), zoned(Millisecond, 4)]],
        m=[Dict("k" => Int64(9))]))
    schema = Parquet.Schema(Parquet.File(nested).metadata)
    hints = Dict{Vector{String},Any}(["st", "t"] => "Europe/Paris", ["st", "d"] => Int16(1),
        ["lst", "list", "element"] => "Asia/Tokyo", ["m", "key_value", "value"] => Int16(3))
    text = Parquet._arrowschema(schema; hints, metadata=["origin" => "julia"])
    fields = Parquet._decodearrowschema(text, Parquet.Limits())
    @test [field.name for field in fields] == ["st", "lst", "m"]
    @test Parquet._arrowhints(Parquet.File(witharrowschema(nested, text)).metadata, schema,
        Parquet.Limits()) == hints
    table = Parquet.Table(witharrowschema(nested, text))
    @test table.st[1].t isa DS.ZonedTimestamp{Microsecond,Symbol("Europe/Paris")}
    @test table.st[1].d == Millisecond(2)
    @test eltype(table.lst[1]) == DS.ZonedTimestamp{Millisecond,Symbol("Asia/Tokyo")}
    @test last(only(table.m[1])) == Nanosecond(9)

    # A table read with zones and durations writes them back: the writer's generated
    # ARROW:schema carries the same hints.
    rewritten = Parquet.Table(take!(Parquet.write(IOBuffer(), table)))
    @test rewritten.st[1].t == zoned(Microsecond, 7)
    @test rewritten.st[1].t isa DS.ZonedTimestamp{Microsecond,Symbol("Europe/Paris")}
    @test eltype(rewritten.lst[1]) == DS.ZonedTimestamp{Millisecond,Symbol("Asia/Tokyo")}
    @test last(only(rewritten.m[1])) == Nanosecond(9)
end

@testset "ARROW:schema metadata joins the file metadata" begin
    @test Parquet._decodearrowschemametadata(ARROW_SCHEMA_PYARROW, Parquet.Limits()) ==
        ["origin" => "pyarrow"]
    @test isempty(Parquet._decodearrowschemametadata(ARROW_SCHEMA_POLARS, Parquet.Limits()))
    # Parquet.write stores the metadata in the footer and in the ARROW:schema. Keep only
    # the ARROW:schema's copy of "owner", and give "shared" another value in the footer.
    bytes = take!(Parquet.write(IOBuffer(), (a=[1, 2],);
        metadata=["owner" => "me", "shared" => "arrow"], colmetadata=Dict(:a => ["unit" => "m"])))
    n = length(bytes)
    start = n - 8 - Int(Parquet._readu32le(bytes, n - 7))
    metadata = Parquet.Thrift.decode(view(bytes, (start + 1):(n - 8)),
        Parquet.Metadata.FileMetaData)
    entries = [entry for entry in metadata.key_value_metadata if entry.key == "ARROW:schema"]
    push!(entries, Parquet.Metadata.KeyValue(key="shared", value="footer"))
    footer = Parquet.Thrift.encode(Parquet._withfields(metadata; key_value_metadata=entries))
    edited = vcat(bytes[1:start], footer, reinterpret(UInt8, [htol(UInt32(length(footer)))]),
        b"PAR1")
    expected = Dict("owner" => "me", "shared" => "footer")
    table = Parquet.Table(edited)
    @test DataAPI.metadata(table) == expected && DataAPI.metadata(Parquet.File(edited)) == expected
    @test DataAPI.metadata(table, "owner") == "me" && DataAPI.colmetadata(table, :a) == Dict("unit" => "m")
    @test DataAPI.metadata(Parquet.Dataset([edited])) == expected
    # A rewrite keeps it, now in the footer too.
    back = take!(Parquet.write(IOBuffer(), table))
    @test DataAPI.metadata(Parquet.Table(back)) == expected
    stored = Parquet.metadata(Parquet.File(back)).key_value_metadata
    @test any(entry -> entry.key == "owner" && entry.value == "me", stored)
end
