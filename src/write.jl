import Tables

struct _WriteEncodingChoice
    encoding::Union{Nothing,Metadata.Encoding.T}
    dictionary::Bool
end

function _writevalueerror(path::AbstractString, err)
    message = err isa ArgumentError ? err.msg : sprint(showerror, err)
    return ArgumentError("cannot write a value of field $(repr(String(path))): $message")
end

_writecolumnname(name) = name isa Union{Symbol,AbstractString} ? String(name) :
    throw(ArgumentError("Parquet column names must be Symbols or strings, got $(typeof(name))"))

function _validatewritecolumnnames(names)
    normalized = String[]
    sizehint!(normalized, length(names)::Int)
    seen = Set{String}()
    for raw in names
        name = _writecolumnname(raw)::String
        name in seen && throw(ArgumentError(
            "Parquet column names must be unique"))
        push!(normalized, name)
        push!(seen, name)
    end
    return normalized
end

Base.@noinline function _writerownamedtupleschema(T::Type)
    Base.@nospecialize T
    return fieldnames(T), fieldtypes(T)
end

Base.@noinline function _preflightwriteroweltype(rows, limits::Limits)
    Base.@nospecialize rows
    Base.IteratorEltype(typeof(rows)) isa Base.HasEltype || return nothing
    T = eltype(rows)
    isconcretetype(T) || return nothing
    if T <: Union{NamedTuple,Tuple}
        _checklimit(:container_elements, fieldcount(T),
            limits.max_container_elements)
        T <: NamedTuple && return T
    end
    return nothing
end

Base.@noinline function _writerowschema(rows, limits::Limits)
    Base.@nospecialize rows
    declared = _preflightwriteroweltype(rows, limits)
    schema = Tables.schema(rows)
    if schema === nothing
        # The caller collects such rows into columns instead.
        declared === nothing && return nothing
        return _writerownamedtupleschema(declared)
    end
    names = schema.names
    types = schema.types
    names === nothing && throw(ArgumentError(
        "row-oriented Tables sources must declare column names"))
    types === nothing && throw(ArgumentError(
        "row-oriented Tables sources must declare column types"))
    _checklimit(:container_elements, length(names),
        limits.max_container_elements)
    length(names) == length(types) || throw(ArgumentError(
        "row-oriented Tables schema has different name and type counts"))
    return names, types
end

function _writerowcount(rows, limits::Limits)
    Base.haslength(typeof(rows)) || return nothing
    count = length(rows)
    _checklimit(:container_elements, count,
        limits.max_container_elements)
    return count
end

function _preflightwriterowtypes(names::Vector{String}, types,
        limits::Limits)
    for (name, T) in zip(names, types)
        T isa Type || throw(ArgumentError(
            "row-oriented Tables schemas must contain Julia types"))
        # Abstract and Union column types are narrowed from the collected values.
        _writedeclared(T) && _nestedwriteshape(name, T, nothing, limits)
    end
    return
end

function _writerowarrays(types, count::Int)
    columns = AbstractVector[]
    sizehint!(columns, length(types))
    for T in types
        push!(columns, Vector{T}(undef, count))
    end
    return columns
end

# Checked as rows are collected, so a value over a limit fails before later rows are read.
function _checkwriterowvalue(value, limits::Limits, depth::Int=1)
    _checklimit(:metadata_depth, depth, limits.max_metadata_depth)
    (ismissing(value) || isbits(value)) && return
    if value isa Union{JSONValue,BSONValue}
        _checklimit(:string_bytes, length(value.bytes), limits.max_string_bytes)
    elseif value isa Decimal
        _checklimit(:decimal_bytes, _twoscomplementwidth(value.unscaled),
            limits.max_decimal_bytes)
    elseif value isa AbstractString
        _checklimit(:string_bytes, ncodeunits(value), limits.max_string_bytes)
    elseif value isa AbstractVector
        _checklimit(:container_elements, length(value),
            limits.max_container_elements)
        for item in value
            _checkwriterowvalue(item, limits, depth + 1)
        end
    elseif value isa NamedTuple
        for item in values(value)
            _checkwriterowvalue(item, limits, depth + 1)
        end
    elseif value isa Pair
        _checkwriterowvalue(first(value), limits, depth + 1)
        _checkwriterowvalue(last(value), limits, depth + 1)
    elseif value isa AbstractDict
        _checklimit(:container_elements, length(value),
            limits.max_container_elements)
        for (key, item) in value
            _checkwriterowvalue(key, limits, depth + 1)
            _checkwriterowvalue(item, limits, depth + 1)
        end
    end
    return
end

function _fillwriterowarrays!(columns::Vector{AbstractVector}, rows,
        count::Int, limits::Limits)
    position = 0
    for row in rows
        position += 1
        position <= count || throw(ArgumentError(
            "row-oriented Tables source yielded more rows than declared"))
        for index in eachindex(columns)
            value = Tables.getcolumn(row, index)
            _checkwriterowvalue(value, limits)
            columns[index][position] = value
        end
    end
    position == count || throw(ArgumentError(
        "row-oriented Tables source yielded $position rows but declared $count"))
    return columns
end

function _knownwriterowcolumns(rows, types, count::Int, limits::Limits)
    columns = _writerowarrays(types, count)
    _fillwriterowarrays!(columns, rows, count, limits)
    return columns, count
end

function _pushwriterow!(columns::Vector{AbstractVector}, row, limits::Limits)
    for index in eachindex(columns)
        value = Tables.getcolumn(row, index)
        _checkwriterowvalue(value, limits)
        push!(columns[index], value)
    end
    return
end

function _unknownwriterowcolumns(rows, types, limits::Limits)
    columns = _writerowarrays(types, 0)
    count = 0
    for row in rows
        requested = try
            Base.checked_add(count, 1)
        catch err
            err isa OverflowError || rethrow()
            throw(LimitError(:container_elements, typemax(Int64),
                limits.max_container_elements))
        end
        _checklimit(:container_elements, requested,
            limits.max_container_elements)
        _pushwriterow!(columns, row, limits)
        count = requested
    end
    return columns, count
end

Base.@nospecializeinfer function _writeinputrowcolumns(table, limits::Limits)
    Base.@nospecialize table
    rowsource = Tables.rows(table)
    schema = _writerowschema(rowsource, limits)
    schema === nothing && return _collectrows(table, rowsource, limits)
    names, types = schema
    normalized = _validatewritecolumnnames(names)
    _preflightwriterowtypes(normalized, types, limits)
    count = _writerowcount(rowsource, limits)
    columns, rowcount = count === nothing ?
        _unknownwriterowcolumns(rowsource, types, limits) :
        _knownwriterowcolumns(rowsource, types, count, limits)
    output = Pair{String,AbstractVector}[]
    sizehint!(output, length(columns))
    for index in eachindex(normalized)
        push!(output, normalized[index] => columns[index])
    end
    return output, rowcount
end

function _checkrowkeys(row, index, expected, found)
    key(name) = repr(row isa AbstractDict{<:AbstractString} ? String(name) : name)
    hint = "Use the same keys in every row and missing for a null value."
    remaining = Set(expected)
    for name in found
        name in remaining || throw(ArgumentError(
            "row $index adds column $(key(name)). $hint"))
        delete!(remaining, name)
    end
    isempty(remaining) || throw(ArgumentError(
        "row $index has no entry for column $(key(first(remaining))). $hint"))
    return
end

# For a source without a schema, check the keys before collecting each row. Keep
# mixed values in their original types for _narrowwritecolumn to check exactness.
# Promoting while collecting could round a large integer before that check.
function _collectrowvalues(rows, limits::Limits)
    expected = _writerowcount(rows, limits)
    columns = Pair{String,AbstractVector}[]
    names = nothing
    count = 0
    for row in rows
        count += 1
        _checklimit(:container_elements, count, limits.max_container_elements)
        expected === nothing || count <= expected || throw(ArgumentError(
            "row-oriented Tables source yielded more rows than declared"))
        found = Tables.columnnames(row)
        if names === nothing
            _checklimit(:container_elements, length(found), limits.max_container_elements)
            names = found isa Tuple ? found : collect(found)
            # Tuples use integer positions. Tables.columns names those columns "1", "2", ...
            normalized = _validatewritecolumnnames([n isa Int ? Symbol(n) : n for n in names])
            for (key, name) in zip(names, normalized)
                value = Tables.getcolumn(row, key)
                _checkwriterowvalue(value, limits)
                push!(columns, name => [value])
            end
        else
            names == found || _checkrowkeys(row, count, names, found)
            for (index, key) in enumerate(names)
                value = Tables.getcolumn(row, key)
                _checkwriterowvalue(value, limits)
                name, values = columns[index]
                if !(value isa eltype(values))
                    values = convert(Vector{Any}, values)
                    columns[index] = name => values
                end
                push!(values, value)
            end
        end
    end
    expected === nothing || count == expected || throw(ArgumentError(
        "row-oriented Tables source yielded $count rows but declared $expected"))
    if count == 0 && Base.IteratorEltype(rows) isa Base.HasEltype
        # Infer empty tuple or struct columns exactly as Tables does without
        # restarting a one-pass iterator. A dictionary's fields are not its keys.
        T = eltype(rows)
        isconcretetype(T) && !(T <: AbstractDict) &&
            return _writecolumnvectors(Tables.columns(T[]), limits)
    end
    return columns, count
end

function _collectrows(table, rows, limits::Limits)
    Base.@nospecialize table
    message = "Parquet.write needs a Tables.jl table, such as a DataFrame, a NamedTuple " *
        "of vectors, or a vector of NamedTuples; got $(typeof(table))"
    # A vector of DataFrames, for example, holds tables rather than rows.
    Base.IteratorEltype(typeof(table)) isa Base.HasEltype && eltype(table) !== Any &&
        Tables.istable(eltype(table)) && throw(ArgumentError(message * ", which holds " *
            "tables; pass Tables.partitioner(tables) to write them into one file"))
    try
        return _collectrowvalues(rows, limits)
    catch err
        err isa ArgumentError && occursin("AbstractRow", err.msg) || rethrow()
        throw(ArgumentError(message))
    end
end

Base.@nospecializeinfer function _inputvectors(table, limits::Limits)
    Base.@nospecialize table
    Tables.columnaccess(table) && return _writecolumnvectors(Tables.columns(table), limits)
    return _barrier(_writeinputrowcolumns, table,
        limits)::Tuple{Vector{Pair{String,AbstractVector}},Int}
end

Base.@nospecializeinfer function _writeinputcolumns(table, limits::Limits)
    Base.@nospecialize table
    output, rows = _inputvectors(table, limits)
    for index in eachindex(output)
        name, values = output[index]
        output[index] = name => _barrier(_writeinputcolumn, name, values)
    end
    return output, rows
end

# Validate the complete column table before either a file or a partitioned write begins.
Base.@nospecializeinfer function _writecolumnvectors(columns, limits::Limits)
    Base.@nospecialize columns
    raw = Tables.columnnames(columns)
    _checklimit(:container_elements, length(raw), limits.max_container_elements)
    names = collect(raw)
    normalized = _validatewritecolumnnames(names)
    output = Pair{String,AbstractVector}[]
    sizehint!(output, length(names)::Int)
    rows = nothing
    for (raw, name) in zip(names, normalized)
        values = Tables.getcolumn(columns, raw)
        values isa AbstractVector || throw(ArgumentError(
            "Parquet columns must be vectors"))
        if rows === nothing
            rows = length(values)
            _checklimit(:container_elements, rows,
                limits.max_container_elements)
        end
        length(values) == rows || throw(ArgumentError(
            "Parquet columns have different lengths"))
        push!(output, name => values)
    end
    return output, something(rows, 0)
end

# A column whose element type is abstract, a Union of several types, or a wrapper such
# as CategoricalValue is narrowed from its values to one concrete element type. Pooled
# columns (PooledArray, CategoricalArray) stay pooled so their pool becomes the
# dictionary.
function _writeinputcolumn(name::String, values::AbstractVector)
    pooled = _pooledcolumn(values)
    pooled === nothing || return pooled
    # Compiled only for the columns that need it, not with every column type's write.
    _writedeclared(eltype(values)) || (values = _barrier(_narrowwritecolumn, name, values))
    # Extensions add methods for their packages' column types.
    return _barrier(_writeextensioncolumn, name, values)::AbstractVector
end

# Extensions convert columns of their packages' types to types this package writes
# (ParquetTimeZonesExt: ZonedDateTime to Durations.ZonedTimestamp).
_writeextensioncolumn(name::String, values::AbstractVector) = values

"""
    _PooledColumn{T}

A pooled column (`DataAPI.refpool` is not `nothing`) seen through `DataAPI.unwrap`, with
element type `T`: the unwrapped values, and `Missing` when the pool holds `missing`.
"""
struct _PooledColumn{T,V<:AbstractVector,R<:AbstractVector,P} <: AbstractVector{T}
    values::V
    refs::R
    pool::P
end

Base.size(column::_PooledColumn) = size(column.values)
Base.IndexStyle(::Type{<:_PooledColumn}) = IndexLinear()
Base.@propagate_inbounds Base.getindex(column::_PooledColumn{T}, index::Int) where {T} =
    DataAPI.unwrap(column.pool[column.refs[index]])::T

function _pooledcolumn(values::AbstractVector)
    values isa _PooledColumn && return values
    pool = DataAPI.refpool(values)
    pool === nothing && return nothing
    refs = DataAPI.refarray(values)
    refs === values && return nothing
    T = Union{}
    nulls = false
    for ref in axes(pool, 1)
        value = DataAPI.unwrap(pool[ref])
        value === missing ? (nulls = true) : (T = typejoin(T, typeof(value)))
    end
    T === Union{} && return nothing
    (isconcretetype(T) && _writemap(T) !== nothing) || return nothing
    nulls |= Missing <: eltype(values)
    E = nulls ? Union{Missing,T} : T
    return _PooledColumn{E,typeof(values),typeof(refs),typeof(pool)}(values, refs, pool)
end

function _writedeclared(T::Type)
    T === Missing && return true
    S = Base.nonmissingtype(T)
    # A tuple type is abstract when a field may be missing; it still writes as a list.
    S isa DataType && S <: Tuple && !isempty(S.parameters) &&
        !Base.isvarargtype(S.parameters[end]) &&
        return all(F -> F === Missing || _writedeclared(F), fieldtypes(S))
    S !== Union{} && isconcretetype(S) || return false
    _writemap(S) === nothing || return true
    _writevaluescanned(S) && return true
    # Containers are checked field by field when their schema is inferred; one that
    # leaves element types open is narrowed from its values first.
    return S <: Union{AbstractVector,NamedTuple,AbstractDict,ListValue,StructValue,
        MapValue} && _writesettled(S)
end

function _narrowwritecolumn(name::String, values::AbstractVector)
    T = Union{}
    nulls = false
    seen = Union{}  # a value type whose values are all of that type, already in T
    for value in values
        if ismissing(value)
            nulls = true
        else
            item = DataAPI.unwrap(value)
            typeof(item) === seen && continue
            V = _writevaluetype(item, name)
            V === typeof(item) && (seen = V)
            T = _writepromote(T, V, name)
        end
    end
    T === Union{} && return Vector{Missing}(missing, length(values))
    _writesettled(T) || throw(ArgumentError("column $(repr(name)) holds only empty " *
        "containers in some field, so their element type is unknown; declare it, for " *
        "example Vector{Int}[] for empty lists of integers"))
    output = Vector{nulls ? Union{Missing,T} : T}(undef, length(values))
    for (index, value) in enumerate(values)
        output[index] = ismissing(value) ? missing :
            _writenarrowed(T, DataAPI.unwrap(value), name)
    end
    return output
end

# The type `value` writes as. A container whose type leaves its element types open (an
# empty `[]` is a `Vector{Any}`) takes the type its elements share, Union{} if it has none.
# Compiled and inferred once: values of every type pass through here.
Base.@nospecializeinfer function _writevaluetype(@nospecialize(value), name::String)
    T = typeof(value)
    _writesettled(T) && return T
    # A tuple writes as a list, so its elements take the one type they share.
    value isa Tuple && !isempty(value) &&
        return NTuple{length(value),_writeelementtype(value, name)}
    value isa AbstractVector && return Vector{_writeelementtype(value, name)}
    # A map row keeps its entries' order and duplicate keys, which a `Dict` would not.
    value isa MapValue && return Vector{Pair{_writeelementtype(keys(value), name),
        _writeelementtype(values(value), name)}}
    value isa AbstractDict && return Dict{_writeelementtype(keys(value), name),
        _writeelementtype(values(value), name)}
    value isa Pair && return Pair{_writevaluetype(value.first, name),
        _writevaluetype(value.second, name)}
    value isa NamedTuple && return NamedTuple{keys(value),
        Tuple{(_writevaluetype(field, name) for field in value)...}}
    value isa Tuple && return Tuple{(_writevaluetype(field, name) for field in value)...}
    return T
end

function _writeelementtype(items, name::String)
    T = Union{}
    for item in items
        T = _writepromote(T, _writevaluetype(item, name), name)
    end
    return T
end

# Whether type T fixes the write type of all of its values, element types included.
# Inferred once, not for each column type it is asked about.
Base.@nospecializeinfer function _writesettled(@nospecialize(T::Type))
    T === Missing && return true
    S = Base.nonmissingtype(T)
    # A tuple type is abstract when a field may be missing. It writes as a list, so it is
    # settled when its fields have one type.
    S isa DataType && S <: Tuple && !any(Base.isvarargtype, S.parameters) &&
        return allequal(S.parameters) && all(_writesettled, S.parameters)
    isconcretetype(S) || return false
    S <: StructValue && return true
    # Packages define these for their own types, so they are looked up at run time.
    S <: AbstractVector && return _writesettled(_barrier(eltype, S))
    S <: AbstractDict &&
        return _writesettled(_barrier(keytype, S)) && _writesettled(_barrier(valtype, S))
    S <: Union{NamedTuple,Pair} && return all(_writesettled, fieldtypes(S))
    return true
end

# The one element type that holds values of types A and B exactly.
function _writepromote(A::Type, B::Type, name::String)
    A === Union{} && return B
    B === Union{} && return A
    A === B && return A
    Nothing in (A, B) && throw(ArgumentError("column $(repr(name)) contains " *
        "nothing; use missing for null values"))
    A === Missing && return Union{Missing,B}
    B === Missing && return Union{Missing,A}
    # Removing Missing from an abstract type such as Any leaves it unchanged.
    S, U = Base.nonmissingtype(A), Base.nonmissingtype(B)
    (S, U) == (A, B) || return Union{Missing,_writepromote(S, U, name)}
    A <: AbstractString && B <: AbstractString && return String
    if A <: NamedTuple && B <: NamedTuple && fieldnames(A) == fieldnames(B)
        types = map((a, b) -> _writepromote(a, b, name), fieldtypes(A), fieldtypes(B))
        return NamedTuple{fieldnames(A),Tuple{types...}}
    end
    if A <: AbstractVector && B <: AbstractVector
        return Vector{_writepromote(eltype(A), eltype(B), name)}
    end
    if A <: Tuple && B <: Tuple && fieldcount(A) == fieldcount(B)
        return Tuple{map((a, b) -> _writepromote(a, b, name), fieldtypes(A),
            fieldtypes(B))...}
    end
    if A <: Pair && B <: Pair
        return Pair{_writepromote(fieldtype(A, 1), fieldtype(B, 1), name),
            _writepromote(fieldtype(A, 2), fieldtype(B, 2), name)}
    end
    if A <: Dict && B <: Dict
        return Dict{_writepromote(keytype(A), keytype(B), name),
            _writepromote(valtype(A), valtype(B), name)}
    end
    promoted = promote_type(A, B)
    numeric = A <: Real && B <: Real && !(A <: Bool) && !(B <: Bool)
    (numeric || promoted <: Durations.Timestamp) && isconcretetype(promoted) &&
        return promoted
    throw(ArgumentError("column $(repr(name)) mixes values of types $A and $B; " *
        "convert it to one element type"))
end

function _writenarrowed(::Type{T}, value, name::String) where {T}
    converted = try
        convert(T, value)
    catch err
        err isa InexactError || rethrow()
        _notexact(T, value, name)
    end
    # A container conversion also promotes its children. Check the whole value
    # so an inexact numeric conversion inside a list, struct or map cannot pass.
    converted === value || isequal(converted, value) || _notexact(T, value, name)
    return converted
end

@noinline _notexact(T, value, name) = throw(ArgumentError("column $(repr(name)) value " *
    "$value does not convert to $T exactly, the one type its values promote to, so its " *
    "values have no common type; convert the column to one element type first"))

"""
    _bloomleaves(leaves, bloomfilter) -> Vector{Bool}

Which leaves get bloom filters: all but BOOLEAN leaves for `true`, none for `false`, or
the leaves a selector or collection of selectors names (see `_selectleaf`).
"""
function _bloomleaves(leaves::Vector{SchemaNode}, bloomfilter)
    bloomfilter isa Bool && return Bool[bloomfilter &&
        leaf.element.type_ != Metadata.Type.BOOLEAN for leaf in leaves]
    selectors = bloomfilter isa Union{Symbol,AbstractString,Integer} ? (bloomfilter,) :
        bloomfilter isa Union{AbstractVector,AbstractSet,Tuple} ? bloomfilter :
        throw(ArgumentError("bloomfilter must be a Bool, a column selector, or a " *
            "collection of selectors, got $(typeof(bloomfilter))"))
    flags = fill(false, length(leaves))
    for selector in selectors
        index = _barrier(_selectleaf, leaves, selector, "bloomfilter")::Int
        leaves[index].element.type_ == Metadata.Type.BOOLEAN && throw(ArgumentError(
            "bloom filters are not written for BOOLEAN columns; $(repr(selector)) is one"))
        flags[index] = true
    end
    return flags
end

# The leaf that `selector` names in the `keyword` argument (encoding or bloomfilter): a
# column name as a Symbol or string (a flat column, else the one leaf of that top-level
# field), a tuple of leaf path names, or a leaf ordinal.
function _selectleaf(leaves::Vector{SchemaNode}, selector, keyword::String)
    if selector isa Union{Symbol,AbstractString}
        name = String(selector)
        matches = findall(leaf -> leaf.path == [name], leaves)
        isempty(matches) && (matches = findall(leaf -> !isempty(leaf.path) &&
            first(leaf.path) == name, leaves))
        kind = "column"
    elseif selector isa Tuple
        !isempty(selector) && all(s -> s isa Union{Symbol,AbstractString}, selector) ||
            throw(ArgumentError("a leaf path in $keyword must be a tuple of Symbols or " *
                "strings, got $(repr(selector))"))
        path = String[String(segment) for segment in selector]
        matches = findall(leaf -> leaf.path == path, leaves)
        kind = "leaf path"
    elseif selector isa Integer && !(selector isa Bool)
        selector > 0 || throw(ArgumentError(
            "a leaf ordinal in $keyword must be positive, got $selector"))
        matches = findall(leaf -> leaf.column_index == selector, leaves)
        kind = "leaf ordinal"
    else
        throw(ArgumentError("a column selector in $keyword must be a name (Symbol or " *
            "string), a tuple of leaf path names, or a leaf ordinal, got $(typeof(selector))"))
    end
    isempty(matches) && throw(ArgumentError("unknown $kind $(repr(selector)) in $keyword"))
    length(matches) == 1 || throw(ArgumentError("$kind $(repr(selector)) in $keyword " *
        "names $(length(matches)) leaves; use a leaf path tuple or a leaf ordinal"))
    return only(matches)
end

# Scalar element types the flat column writer maps exactly as the nested writer does.
function _flatwritetype(::Type{T}) where {T}
    T === Missing && return true
    S = Base.nonmissingtype(T)
    (S === Union{} || !isconcretetype(S)) && return false
    _writemap(S) === nothing || return true
    return _writevaluescanned(S)
end

function _flatwritable(values::AbstractVector)
    values isa LogicalColumn && return true
    return _flatwritetype(eltype(values))
end

# The encodings `encoding=` may name, by their lowercase names.
const _WRITE_ENCODINGS = Dict(:plain => Metadata.Encoding.PLAIN,
    :delta_binary_packed => Metadata.Encoding.DELTA_BINARY_PACKED,
    :delta_length_byte_array => Metadata.Encoding.DELTA_LENGTH_BYTE_ARRAY,
    :delta_byte_array => Metadata.Encoding.DELTA_BYTE_ARRAY,
    :byte_stream_split => Metadata.Encoding.BYTE_STREAM_SPLIT, :rle => Metadata.Encoding.RLE)

# The choice an `encoding=` value names: `:dictionary`, or one of _WRITE_ENCODINGS as a
# Symbol, string, or `Metadata.Encoding` value (case does not matter).
function _writeencodingchoice(encoding)
    encoding isa Union{Symbol,AbstractString,Metadata.Encoding.T} || throw(ArgumentError(
        "a Parquet encoding must be a Symbol, string, or Encoding value, got " *
        (encoding === nothing ? "nothing (omit the column instead)" : string(typeof(encoding)))))
    name = encoding isa Metadata.Encoding.T ? something(Thrift.name(encoding), :unknown) :
        Symbol(encoding)
    name = Symbol(lowercase(String(name)))
    name === :dictionary && return _WriteEncodingChoice(nothing, true)
    name in (:plain_dictionary, :rle_dictionary) && throw(ArgumentError(
        "dictionary encodings cannot be selected directly; use :dictionary"))
    name === :bit_packed && throw(ArgumentError(
        "deprecated BIT_PACKED encoding is read-only"))
    value = get(_WRITE_ENCODINGS, name, nothing)
    value === nothing && throw(ArgumentError("unknown Parquet value encoding " *
        "$(repr(encoding)); use :dictionary, :plain, :delta_binary_packed, " *
        ":delta_length_byte_array, :delta_byte_array, :byte_stream_split, or :rle"))
    return _WriteEncodingChoice(value, false)
end

# One choice per leaf from the `encoding=` keyword: `nothing` (dictionary by default), one
# encoding for every leaf, or `selector => encoding` pairs (a Pair, NamedTuple, or
# dictionary) that override the default for the leaves they select.
function _writeencodingchoices(leaves::Vector{SchemaNode}, encoding, dictionary::Bool)
    default = _WriteEncodingChoice(nothing, dictionary)
    encoding === nothing && return fill(default, length(leaves))
    if encoding isa Union{Symbol,AbstractString,Metadata.Encoding.T}
        # An explicit encoding takes precedence over the dictionary default.
        choice = _writeencodingchoice(encoding)
        foreach(leaf -> _validatewriteencoding(leaf.element, choice), leaves)
        return fill(choice, length(leaves))
    end
    entries = encoding isa Pair ? (encoding,) :
        encoding isa Union{NamedTuple,AbstractDict} ? pairs(encoding) :
        throw(ArgumentError("encoding must be nothing, an encoding name, or " *
            "`column => encoding` pairs as a Pair, NamedTuple, or dictionary, got " *
            "$(typeof(encoding))"))
    choices = fill(default, length(leaves))
    assigned = fill(false, length(leaves))
    for (selector, value) in entries
        # Selectors and encodings from a dictionary are untyped: compiled per run-time type.
        index = _barrier(_selectleaf, leaves, selector, "encoding")::Int
        assigned[index] && throw(ArgumentError("encoding names leaf " *
            "$(repr(join(leaves[index].path, '.'))) more than once ($(repr(selector)))"))
        assigned[index] = true
        choices[index] = _validatewriteencoding(leaves[index].element,
            _barrier(_writeencodingchoice, value)::_WriteEncodingChoice)
    end
    return choices
end

# The encodings each physical type can be written with; returns `choice`.
function _validatewriteencoding(column::Metadata.SchemaElement, choice::_WriteEncodingChoice)
    encoding = choice.encoding
    physical = column.type_
    encoding === nothing && return choice
    encoding == Metadata.Encoding.PLAIN && return choice
    encoding == Metadata.Encoding.DELTA_BINARY_PACKED &&
        physical in (Metadata.Type.INT32, Metadata.Type.INT64) && return choice
    encoding in (Metadata.Encoding.DELTA_LENGTH_BYTE_ARRAY, Metadata.Encoding.DELTA_BYTE_ARRAY) &&
        physical == Metadata.Type.BYTE_ARRAY && return choice
    encoding == Metadata.Encoding.DELTA_BYTE_ARRAY &&
        physical == Metadata.Type.FIXED_LEN_BYTE_ARRAY && return choice
    encoding == Metadata.Encoding.BYTE_STREAM_SPLIT &&
        physical in (Metadata.Type.INT32, Metadata.Type.INT64, Metadata.Type.FLOAT,
            Metadata.Type.DOUBLE, Metadata.Type.FIXED_LEN_BYTE_ARRAY) && return choice
    encoding == Metadata.Encoding.RLE && physical == Metadata.Type.BOOLEAN && return choice
    throw(ArgumentError(
        "Parquet value encoding $encoding is not valid for column $(repr(column.name)) " *
        "with physical type $physical"))
end

function _writecodec(codec::Metadata.CompressionCodec.T)
    codecwritable(codec) || _unwritablecodec(codec)
    return codec
end

function _writecodec(codec::Symbol)
    name = Symbol(lowercase(String(codec)))
    name in (:uncompressed, :none) && return Metadata.CompressionCodec.UNCOMPRESSED
    name === :snappy && return Metadata.CompressionCodec.SNAPPY
    name === :gzip && return Metadata.CompressionCodec.GZIP
    name === :brotli && return Metadata.CompressionCodec.BROTLI
    name === :zstd && return Metadata.CompressionCodec.ZSTD
    name === :lz4_raw && return Metadata.CompressionCodec.LZ4_RAW
    name === :lz4 && return Metadata.CompressionCodec.LZ4_RAW
    name === :lzo && return _writecodec(Metadata.CompressionCodec.LZO)
    throw(ArgumentError("unknown Parquet compression codec :$codec; use :snappy, " *
        ":zstd, :gzip, :lz4, :brotli, or nothing"))
end

function _writecodec(codec::AbstractString)
    return _writecodec(Symbol(codec))
end

function _writecodec(codec)
    throw(ArgumentError("Parquet compression codec must be a Symbol, string, or CompressionCodec value"))
end

function _writepageversion(pageversion::Symbol)
    version = Symbol(lowercase(String(pageversion)))
    version === :v1 && return version
    version === :v2 && return version
    throw(ArgumentError("Parquet page version must be :v1 or :v2"))
end

function _writepageversion(pageversion::AbstractString)
    return _writepageversion(Symbol(pageversion))
end

function _writepageversion(pageversion)
    throw(ArgumentError("Parquet page version must be :v1 or :v2"))
end

function _writeschemaleafcount(node::SchemaNode)
    node.element.type_ !== nothing && return 1
    total = 0
    for child in node.children
        total = Base.checked_add(total, _writeschemaleafcount(child))
    end
    return total
end

# Counts the encoded footer first so max_footer_bytes is checked before it is allocated.
function _writeencodefooter(value, limits::Limits)
    try
        exact = Thrift._encodedsize(value)
        exact <= typemax(UInt32) || throw(ArgumentError(
            "Parquet footer exceeds UInt32 bytes"))
        _checklimit(:footer_bytes, exact, limits.max_footer_bytes)
        bytes = Vector{UInt8}(undef, Int(exact))
        Thrift._encodefixed!(bytes, value)
        return bytes
    catch err
        err isa Thrift._WriteCountOverflow && throw(ArgumentError(
            "Parquet footer exceeds UInt32 bytes"))
        rethrow()
    end
end

function _writekeyvaluemetadata(table, ::Limits)
    Base.@nospecialize table
    return nothing
end

# Key-value entries that describe the source file's schema. A rewrite of a selected or
# renamed table would carry them stale (Polars then reads the wrong columns), so they
# are never copied from the input.
const _SOURCE_SCHEMA_KEYS = ("ARROW:schema", "pandas",
    "org.apache.spark.sql.parquet.row.metadata")

function _rewritekeyvaluemetadata(entries::Vector{Metadata.KeyValue}, limits::Limits)
    kept = Metadata.KeyValue[item for item in entries
        if !(item.key in _SOURCE_SCHEMA_KEYS)]
    _checklimit(:container_elements, length(kept), limits.max_container_elements)
    for item in kept
        _checklimit(:string_bytes, ncodeunits(item.key), limits.max_string_bytes)
        item.value === nothing || _checklimit(:string_bytes,
            ncodeunits(item.value), limits.max_string_bytes)
    end
    return isempty(kept) ? nothing : kept
end

function _createdby()
    return "Parquet.jl version $(pkgversion(@__MODULE__))"
end

# The flattened schema elements of each top-level field.
function _writetopfields(elements::Vector{Metadata.SchemaElement})
    fields = Vector{Metadata.SchemaElement}[]
    index = 2
    while index <= length(elements)
        start = index
        pending = 1
        while pending > 0
            pending += something(elements[index].num_children, Int32(0)) - 1
            index += 1
        end
        push!(fields, elements[start:(index - 1)])
    end
    return fields
end
