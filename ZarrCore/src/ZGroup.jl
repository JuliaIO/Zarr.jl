struct ZGroup{S <: AbstractStore}
    storage::S
    path::String
    arrays::Dict{String, ZArray}
    groups::Dict{String, ZGroup}
    attrs::Dict{String, <:Any}
    writeable::Bool
    zarr_format::ZarrFormat
end

# path can also be a SubString{String}
ZGroup(storage, path::AbstractString, arrays, groups, attrs, writeable, zarr_format) =
    ZGroup(storage, String(path), arrays, groups, attrs, writeable, zarr_format)

zname(g::ZGroup) = zname(g.path)


#Open an existing ZGroup
function ZGroup(s::T, mode = "r", path = "", zarr_format = :auto; fill_as_missing = false) where {T <: AbstractStore}
    arrays = Dict{String, ZArray}()
    groups = Dict{String, ZGroup}()
    zv = if zarr_format == :auto
        ZarrFormat(s, path)
    else
        ZarrFormat(zarr_format)
    end
    for d in subdirs(s, path)
        dshort = split(d, '/')[end]
        subpath = _concatpath(path, dshort)
        if is_zarray(zv, s, subpath)
            m = zopen_noerr(s, mode, zv, path = _concatpath(path, dshort), fill_as_missing = fill_as_missing)
            arrays[dshort] = m
        elseif is_zgroup(zv, s, subpath)
            m = zopen_noerr(s, mode, zv, path = _concatpath(path, dshort), fill_as_missing = fill_as_missing)
            groups[dshort] = m
        end
    end
    attrs = Dict{String, Any}(getattrs(zv, s, path))
    startswith(path, "/") && error("Paths should never start with a leading '/'")
    return ZGroup(s, path, arrays, groups, attrs, mode == "w", zv)
end

#Function to guess a Zarr format from a store and a path, useful for guessing format when trying to open a group/array
ZarrFormat(s::AbstractStore, path) = is_zarr2(s, path) ? ZarrFormat(2) :
    is_zarr3(s, path) ? ZarrFormat(3) :
    throw(ArgumentError("Specified store $s in path $(path) is neither a ZArray nor a ZGroup in a recognized zarr format."))


"""
    zopen_noerr(AbstractStore, mode = "r"; consolidated = false)

Works like `zopen` with the single difference that no error is thrown when 
the path or store does not point to a valid zarr array or group, but nothing 
is returned instead.
"""
function zopen_noerr(
        s::AbstractStore, mode, zv::ZarrFormat;
        consolidated = false,
        path = "",
        fill_as_missing = false
    )

    consolidated && return zopen(ConsolidatedStore(s, path), mode, path = path, fill_as_missing = fill_as_missing)
    if is_zarray(zv, s, path)
        return ZArray(s, mode, path, zv; fill_as_missing = fill_as_missing)
    elseif is_zgroup(zv, s, path)
        return ZGroup(s, mode, path, zv; fill_as_missing = fill_as_missing)
    else
        return nothing
    end
end

function Base.show(io::IO, g::ZGroup)
    print(io, "ZarrGroup at ", g.storage, " and path ", g.path)
    !isempty(g.arrays) && print(io, "\nVariables: ", map(i -> string(zname(i), " "), values(g.arrays))...)
    !isempty(g.groups) && print(io, "\nGroups: ", map(i -> string(zname(i), " "), values(g.groups))...)
    return nothing
end
Base.haskey(g::ZGroup, k) = haskey(g.groups, k) || haskey(g.arrays, k)


function Base.getindex(g::ZGroup, k)
    if haskey(g.groups, k)
        return g.groups[k]
    elseif haskey(g.arrays, k)
        return g.arrays[k]
    else
        throw(KeyError("Zarr Dataset does not contain $k"))
    end
end


"""
    zopen(s::AbstractStore, mode="r"; consolidated = false, path = "")

Opens a zarr Array or Group at Store `s`. If `consolidated` is set to "true",
Zarr will search for a consolidated metadata field as created by the python zarr
`consolidate_metadata` function. This can substantially speed up metadata parsing
of large zarr groups. The expected zarr version
can be supplied through `zarr_format` and defaults to `:auto` which tries to detect 
if the zarr version is v2 or v3.
"""
function zopen(
        s::AbstractStore, mode = "r";
        zarr_format = :auto,
        consolidated = false,
        path = "",
        fill_as_missing = false
    )

    zarr_format = if zarr_format == :auto
        ZarrFormat(s, path)
    else
        ZarrFormat(zarr_format)
    end
    # add interfaces to Stores later
    r = zopen_noerr(s, mode, zarr_format; consolidated = consolidated, path = path, fill_as_missing = fill_as_missing)
    if r === nothing
        throw(ArgumentError("Specified store $s in path $(path) is neither a ZArray nor a ZGroup"))
    else
        return r
    end
end

"""
    zopen(p::String, mode="r"; zarr_format=:auto, consolidated=false, fill_as_missing=false, store_kw...)

Open a zarr Array or group at disc path or URL p. Remaining keywords
`store_kw` are passed to the store constructor, e.g. `headers` for an HTTPStore.
"""
function zopen(s::String, mode = "r"; zarr_format = :auto, consolidated = false, fill_as_missing = false, store_kw...)
    store, path = storefromstring(s, false; store_kw...)
    return zopen(store, mode; zarr_format, consolidated, path, fill_as_missing)
end

function storefromstring(s, create = true; kw...)
    for (r, t) in storageregexlist
        if match(r, s) !== nothing
            return storefromstring(t, s, create; kw...)
        end
    end
    if create || isdir(s)
        return DirectoryStore(s; kw...), ""
    else
        throw(ArgumentError("Path $s is not a directory."))
    end
end

"""
    zgroup(s::AbstractStore; attrs=Dict())

Create a new zgroup in the store `s`
"""
function zgroup(s::AbstractStore, path::String = "", zarr_format = ZarrFormat(2); attrs = Dict(), indent_json::Bool = false)
    zv = zarr_format isa ZarrFormat ? zarr_format : ZarrFormat(zarr_format)
    attrs = Dict{String, Any}(attrs)
    isemptysub(s, path) || error("Store is not empty")
    write_group_metadata(zv, s, path, attrs; indent_json = indent_json)
    return ZGroup(s, path, Dict{String, ZArray}(), Dict{String, ZGroup}(), attrs, true, zv)
end

function write_group_metadata(::ZarrFormat{2}, s::AbstractStore, path, attrs; indent_json::Bool = false)
    d = Dict("zarr_format" => 2)
    b = IOBuffer()
    indent_json ? JSON.print(b, d, 4) : JSON.print(b, d)
    s[path, ".zgroup"] = take!(b)
    return writeattrs(ZarrFormat(Val(2)), s, path, attrs, indent_json = indent_json)
end

function write_group_metadata(::ZarrFormat{3}, s::AbstractStore, path, attrs; indent_json::Bool = false)
    d = Dict{String, Any}("zarr_format" => 3, "node_type" => "group")
    if !isempty(attrs)
        d["attributes"] = attrs
    end
    b = IOBuffer()
    indent_json ? JSON.print(b, d, 4) : JSON.print(b, d)
    return s[path, "zarr.json"] = take!(b)
end

zgroup(s::String; kwargs...) = zgroup(storefromstring(s, true)...; kwargs...)

"Create a subgroup of the group g"
function zgroup(g::ZGroup, name; attrs = Dict())
    g.writeable || throw(ArgumentError("This Zarr group is not writeable. Please re-open in write mode to create an array"))
    subpath = _concatpath(g.path, name)
    return g.groups[name] = zgroup(g.storage, subpath, g.zarr_format; attrs = attrs)
end

"Create a new subarray of the group g"
function zcreate(::Type{T}, g::ZGroup, name::AbstractString, addargs...; kwargs...) where {T}
    g.writeable || throw(ArgumentError("This Zarr group is not writeable. Please re-open in write mode to create an array"))
    name = string(name)
    create_kwargs = haskey(kwargs, :zarr_format) ? kwargs : (; kwargs..., zarr_format = g.zarr_format)
    z = zcreate(T, g.storage, addargs...; path = _concatpath(g.path, name), create_kwargs...)
    g.arrays[name] = z
    return z
end

# `HTTP.serve(::Union{ZArray,ZGroup}, ...)` lives in ZarrHTTP, together with the
# `AbstractStore` method it forwards to and the rest of the HTTP backend.
function consolidate_metadata(z::Union{ZArray, ZGroup})
    z.writeable || throw(ArgumentError("This Zarr group is not writeable. Please re-open in write mode to create an array"))
    # Zarr v3 defines consolidated metadata only for groups, arrays keep the v2 layout
    return z isa ZGroup ? consolidate_metadata(z.storage, z.path, zarr_format(z)) : consolidate_metadata(z.storage, z.path)
end

zarr_format(zgroup::ZGroup) = zgroup.zarr_format

"""
  zaddattributes!(zobject::Union{ZArray, ZGroup}, newattributes; replace=false, indent_json=false)
Add the attributes in `newattributes` to the attributes of the `zobject` persistently 
in both the in-memory representation as well as the storage backend.
`newattributes` is assumed to be a dictionary of new values.
Overlapping keys between the new and the old attributes are only changed if `replace` is set to true.
Otherwise they are silently ignored.
The `indent_json` keyword is forwarded to `writeattrs`
"""
function zaddattributes!(zobject::Union{ZArray, ZGroup}, newattributes; replace = false, indent_json = false)
    zobject.writeable || throw(ArgumentError("Cannot change attributes of a read-only zarr object."))
    if replace
        merge!(zobject.attrs, newattributes)
    else
        diffattrs = Dict((k, v) for (k, v) in newattributes if !in(k, keys(zobject.attrs)))
        merge!(zobject.attrs, diffattrs)
    end
    return writeattrs(zarr_format(zobject), zobject.storage, zobject.path, zobject.attrs; indent_json)
end

"""
 zdeleteattribute!(zobject::Union{ZArray, ZGroup}, keytodelete;indent_json=false)
Delete the key `keytodelete` from the attributes of the `zobject` persistently.
The key is deleted from the in-memory representation as well as the attributes in the storage.
"""
function zdeleteattribute!(zobject::Union{ZArray, ZGroup}, keytodelete; indent_json = false)
    zobject.writeable || throw(ArgumentError("Cannot change attributes of a read-only zarr object."))
    delete!(zobject.attrs, keytodelete)
    return writeattrs(zarr_format(zobject), zobject.storage, zobject.path, zobject.attrs; indent_json)
end
function zparent(zobject)
    isempty(zobject.path) && return nothing
    newpath = splitpath(zobject.path)[begin:(end - 1)]
    mode = zobject.writeable ? "w" : "r"
    return if isempty(newpath)
        zopen_noerr(zobject.storage, mode, zobject.zarr_format)
    else
        zopen(zobject.storage, mode, path = joinpath(newpath))
    end
end

Base.:(==)(g1::ZGroup, g2::ZGroup) = isequal(g1.storage, g2.storage) && isequal(g1.path, g2.path)
Base.hash(zg::ZGroup, h::UInt) = hash(zg.storage, hash(zg.path, h))
