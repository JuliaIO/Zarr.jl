"""
A store that wraps any other AbstractStore but has access to the consolidated metadata
stored in the .zmetadata key. Whenever data attributes or metadata are accessed, the
data will be read from the dictionary instead.
"""
struct ConsolidatedStore{P, D <: AbstractDict{String, Any}} <: AbstractStore
    parent::P
    path::String
    cons::D
end

function ConsolidatedStore(s::AbstractStore, p, ::ZarrFormat{2})
    d = s[p, ".zmetadata"]
    isnothing(d) && throw(ArgumentError("Missing .zmetadata at $p"))
    root = JSON.parse(String(copy(d)); dicttype = Dict{String, Any})
    metadata = get(root, "metadata", nothing)
    isnothing(metadata) && throw(ArgumentError("Invalid .zmetadata: missing metadata field"))
    return ConsolidatedStore(s, String(p), metadata)
end
function ConsolidatedStore(s::AbstractStore, p, ::ZarrFormat{3})
    z = s[p, "zarr.json"]
    isnothing(z) && throw(ArgumentError("Missing zarr.json at $p"))
    root = JSON.parse(String(copy(z)); dicttype = OrderedDict{String, Any})
    cm = get(root, "consolidated_metadata", nothing)
    isnothing(cm) && throw(ArgumentError("Missing consolidated_metadata in zarr.json"))
    metadata = get(cm, "metadata", nothing)
    isnothing(metadata) && throw(ArgumentError("Missing metadata in consolidated_metadata"))
    return ConsolidatedStore(s, String(p), cm)
end

function ConsolidatedStore(s::AbstractStore, p)
    z_fmt = ZarrFormat(s, p)
    return ConsolidatedStore(s, p, z_fmt)
end

function Base.show(io::IO, d::ConsolidatedStore)
    b = IOBuffer()
    show(b, d.parent)
    return print(io, "Consolidated ", String(take!(b)))
end

storagesize(d::ConsolidatedStore, p) = storagesize(d.parent, p)
function Base.getindex(d::ConsolidatedStore, i::String)
    return d.parent[i]
end
function getmetadata(::ZarrFormat{2}, d::ConsolidatedStore, p, fill_as_missing)
    return Metadata(d.cons[_unconcpath(d, p, ".zarray")], fill_as_missing)
end
function _to_dict(x::AbstractDict)
    return Dict{String, Any}(k => _to_dict(v) for (k, v) in x)
end
function _to_dict(x::AbstractVector)
    return [_to_dict(v) for v in x]
end
_to_dict(x) = x

function getmetadata(::ZarrFormat{3}, d::ConsolidatedStore, p, fill_as_missing)
    node = d.cons["metadata"][_unconcpath(d, p)]
    return Metadata(_to_dict(node), fill_as_missing, ZarrFormat(3))
end
function getattrs(::ZarrFormat{2}, d::ConsolidatedStore, p)
    return get(d.cons, _unconcpath(d, p, ".zattrs"), Dict{String, Any}())
end

function getattrs(::ZarrFormat{3}, d::ConsolidatedStore, p)
    key = _unconcpath(d, p)
    isempty(key) && return getattrs(ZarrFormat(3), d.parent, p)
    node_meta = get(d.cons["metadata"], key, nothing)
    isnothing(node_meta) && return Dict{String, Any}()
    return _to_dict(get(node_meta, "attributes", Dict{String, Any}()))
end
function _unconcpath(d, p)
    startswith(p, d.path) || error("Requested key is not in consolidated path")
    return lstrip(replace(p, d.path => "", count = 1), '/')
end
_unconcpath(d, p, s) = _concatpath(_unconcpath(d, p), s)
is_zarray(::ZarrFormat{2}, d::ConsolidatedStore, p) = haskey(d.cons, _unconcpath(d, p, ".zarray"))
is_zgroup(::ZarrFormat{2}, d::ConsolidatedStore, p) = haskey(d.cons, _unconcpath(d, p, ".zgroup"))
function is_zarray(::ZarrFormat{3}, d::ConsolidatedStore, p)
    key = _unconcpath(d, p)
    if haskey(d.cons["metadata"], key)
        return get(d.cons["metadata"][key], "node_type", "") == "array"
    else
        return false
    end
end
function is_zgroup(::ZarrFormat{3}, d::ConsolidatedStore, p)
    key = _unconcpath(d, p)
    if haskey(d.cons["metadata"], key)
        return get(d.cons["metadata"][key], "node_type", "") == "group"
    else
        return is_zgroup(ZarrFormat(Val(3)), d.parent, p)
    end
end

ZarrFormat(d::ConsolidatedStore, path) = ZarrFormat(d.parent, path)  # detect format from parent, not cons
check_consolidated_write(i::String) = split(i, '/')[end] in (".zattrs", ".zarray", ".zgroup", "zarr.json") &&
    throw(ArgumentError("Can not modify consolidated metadata, please re-open the dataset with `consolidated=false`"))
function _pdict(d::ConsolidatedStore, p)
    zv = ZarrFormat(d.parent, d.path)
    flat = zv isa ZarrFormat{3} ? d.cons["metadata"] : d.cons
    p2 = (isempty(p) || endswith(p, '/')) ? p : p * '/'
    return filter(((k, v),) -> startswith(k, p2), flat)
end
function subdirs(d::ConsolidatedStore, p)
    p2 = _unconcpath(d, p)
    d2 = _pdict(d, p2)
    zv = ZarrFormat(d.parent, p)
    return if zv isa ZarrFormat{3}
        _searchsubdict(d2, p2, (sp, lp) -> length(sp) == lp + 1)
    else
        _searchsubdict(d2, p2, (sp, lp) -> length(sp) > lp + 1)
    end
end

function subkeys(d::ConsolidatedStore, p)
    return subkeys(d.parent, p)
end

function Base.setindex!(d::ConsolidatedStore, v, i::String)
    #Here we check that we don't overwrite consolidated information
    check_consolidated_write(i)
    return d.parent[i] = v
end
function Base.delete!(d::ConsolidatedStore, i::String)
    check_consolidated_write(i)
    return delete!(d.parent, i)
end

store_read_strategy(s::ConsolidatedStore) = store_read_strategy(s.parent)
has_configurable_missing_chunks(s::ConsolidatedStore) = has_configurable_missing_chunks(s.parent)
missing_chunk_return_code!(s::ConsolidatedStore, code) = missing_chunk_return_code!(s.parent, code)

function consolidate_metadata(s::AbstractStore, d, store_path, metadata_path)
    for k in (".zattrs", ".zarray", ".zgroup")
        v = s[store_path, k]
        if v !== nothing
            d[_concatpath(metadata_path, k)] = JSON.parse(String(copy(v)); dicttype = Dict{String, Any})
        end
    end
    # An array folder holds only chunks, never another node
    haskey(d, _concatpath(metadata_path, ".zarray")) && return d
    foreach(subdirs(s, store_path)) do subpath
        # Some backends return store-relative paths for children.
        subname = last(split(subpath, '/'))
        consolidate_metadata(s, d, _concatpath(store_path, subname), _concatpath(metadata_path, subname))
    end
    return d
end
function consolidate_metadata_v3(s::AbstractStore, d, prefix, root_prefix)
    zj = s[prefix, "zarr.json"]
    if zj !== nothing
        parsed = JSON.parse(String(copy(zj)); dicttype = Dict{String, Any})
        rel_key = lstrip(replace(prefix, root_prefix => "", count = 1), '/')
        rel_key = rstrip(rel_key, '/')
        if !isempty(rel_key)
            if get(parsed, "node_type", "") == "group"
                if !haskey(parsed, "consolidated_metadata")
                    parsed["consolidated_metadata"] = _empty_consolidated_metadata()
                end
            elseif get(parsed, "node_type", "") == "array"
                if !haskey(parsed, "storage_transformers")
                    parsed["storage_transformers"] = []
                end
            end
            d[rel_key] = parsed
        end
        # An array folder holds only chunks or shards, never another node
        get(parsed, "node_type", "") == "array" && return d
    end
    foreach(subdirs(s, prefix)) do subname
        consolidate_metadata_v3(s, d, _concatpath(prefix, subname), root_prefix)
    end
    return d
end
function _empty_consolidated_metadata()
    return OrderedDict{String, Any}(
        "kind" => "inline",
        "must_understand" => false,
        "metadata" => Dict{String, Any}(),
    )
end
function consolidate_metadata(s::AbstractStore, p)
    d = consolidate_metadata(s, Dict{String, Any}(), p, "")
    buf = IOBuffer()
    JSON.print(buf, Dict("metadata" => d, "zarr_consolidated_format" => 1), 4)
    s[p, ".zmetadata"] = take!(buf)
    return ConsolidatedStore(s, p, d)
end
consolidate_metadata(s::AbstractStore, p, ::ZarrFormat{2}) = consolidate_metadata(s, p)
function consolidate_metadata(s::AbstractStore, p, ::ZarrFormat{3})
    d = consolidate_metadata_v3(s, Dict{String, Any}(), p, p)
    # sort: by depth first, then case-folded name, like in https://github.com/zarr-developers/zarr-python/pull/3288
    sorted_d = OrderedDict{String, Any}(
        sort(
            collect(d),
            by = kv -> (count(c -> c == '/', kv[1]), Unicode.normalize(kv[1], compose = true, compat = true, stable = true, casefold = true))
        )
    )
    zj = s[p, "zarr.json"]
    if !isnothing(zj)
        root = JSON.parse(String(copy(zj)); dicttype = Dict{String, Any})
    else
        root = Dict{String, Any}()
    end
    root["consolidated_metadata"] = OrderedDict{String, Any}(
        "kind" => "inline",
        "must_understand" => false,
        "metadata" => sorted_d,
    )
    buf = IOBuffer()
    JSON.print(buf, root, 4)
    s[p, "zarr.json"] = take!(buf)
    return ConsolidatedStore(s, p, root["consolidated_metadata"])
end

consolidate_metadata(s) = consolidate_metadata(zopen(s, "w"))
