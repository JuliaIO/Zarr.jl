module ZarrConventions
using ..ZarrCore: ZGroup, ZArray 
using ..ZarrCore: writeattrs, zaddattributes!, zarr_format,zparent
"""
    checkconvention(attrs, target)
Check whether the zarr convention `target` is defined in the "zarr_conventions" entry of `attrs`.
"""
function checkconvention(attrs, target)
    conventionlist = get(attrs, "zarr_conventions", nothing)
    isnothing(conventionlist) && return false
    for conv in conventionlist
        get(conv, "uuid", nothing) == target["uuid"] && return true
        get(conv, "schema_url", nothing) == target["schema_url"] && return true
        get(conv, "spec_url", nothing) == target["spec_url"] && return true
    end
    return false
end

checkconvention(zgroup::ZGroup, target) = checkconvention(zgroup, target, target.groupinheritance)
checkconvention(zarray::ZArray, target) = checkconvention(zarray, target, target.arrayinheritance)

function checkconvention(zobject::Union{ZGroup, ZArray}, target, inheritance)
    checkconvention(zobject.attrs, target.conv) && return true
    if inheritance && !isnothing(zparent(zobject))
        checkconvention(zparent(zobject), target)
    else
        false
    end
end

"""
    setconvention(zobject, target)
Append the info for the zarr convention `target` to the attributes of the `zobject` in  the "zarr_conventions" key.
This will keep all other conventions defined on `zobject` intact.
"""
function setconvention(zobject::Union{ZGroup, ZArray}, target)
    checkconvention(zobject, target) && return
    zarrconvs = if haskey(zobject.attrs, "zarr_conventions")
        convs = zobject.attrs["zarr_conventions"]
        push!(convs, target.conv)
    else
        [target.conv]
    end
    zaddattributes!(zobject, Dict("zarr_conventions"=>zarrconvs), replace=true)
end

module ZarrSpatialConvention 
    using ZarrCore

    const spatialconvention = (;conv=Dict(
        "schema_url"  => "https://raw.githubusercontent.com/zarr-conventions/spatial/refs/tags/v0.1/schema.json",
        "spec_url"    => "https://github.com/zarr-conventions/spatial/blob/v0.1/README.md",
        "uuid"        => "689b58e2-cf7b-45e0-9fff-9cfc0883d6b4",
        "name"        => "spatial",
        "description" => "Spatial coordinate information"
    ), groupinheritance=false, arrayinheritance=true)
    """
         Spatial keys that we would like for in the zarr metadata
    """
    const spatialkeys = [
        "spatial:dimensions",
        "spatial:bbox",
        "spatial:transform_type",
        "spatial:transform",
        "spatial:shape", 
        "spatial:registration",
    ]


    """
        Retrieve the spatial information of the zarr object z.
        Returns nothing if not present.
    """
    function getspatialinfo(zobject)
        attrs = getspatialattrs(zobject)
        dimensions = attrs["spatial:dimensions"]
        bbox = attrs["spatial:bbox"]
        spatialdimnum = 
        transform = parse_transform(attrs["spatial:transform"])
        return nt
    end

    function getspatialattrs(zobject)
        checkconvention(zobject, spatialconvention) || return nothing
        arrattrs = filter(x-> startswith(first(x),"spatial:"), zobject.attrs)
        attrkeys = keys(arrattrs)
        groupattrs = if !isempty(zobject.path)
            getspatialattrs(zopen(zobject.storage))
        else 
            Dict()
        end
        for key in spatialkeys
            if !in(key, attrkeys)
                arrattrs[key] = get(groupattrs, key, nothing)
            end
        end

    arrattrs
    end
    #=
    function setspatialinfo(z; bbox=nothing, dimensions=(:x, :y), registration=:pixel)

    end
    =#
    function parse_transform(transform)
        firstrange = if transform[2] == 0
            range(transform[3], length = size(arr, 1), step = transform[1])
        else
            throw(ArgumentError("Rotation is currently not supported"))
        end
        secrange = if transform[4] == 0
            range(transform[6], length = size(arr, 2), step = transform[5])
        else
            throw(ArgumentError("Rotation is currently not supported"))
        end
        return firstrange, secrange
    end
    
 
end
module ZarrMultiscalesConvention 
    function getoverview(base, levelnumber; create=false) 
    
    end
    
    function getmultiscalesinfo(zobject)

    end

end

module ZarrProjConvention
using ZarrCore: ZGroup, ZArray, zparent
using ..ZarrConventions: checkconvention, setconvention
projconvention = (;conv= Dict(
    "schema_url"  => "https://raw.githubusercontent.com/zarr-conventions/proj/refs/tags/v0.1/schema.json",
    "spec_url"    => "https://github.com/zarr-conventions/proj/blob/v0.1/README.md",
    "uuid"        => "f17cb550-5864-4468-aeb7-f3180cfb622f",
    "name"        => "proj",
    "description" => "Coordinate reference system information for geospatial data"
), groupinheritance=false, arrayinheritance=true)



const projkeys = [
    "proj:code",
    "proj:wkt2",
    "proj:projjson"
]
"""
    getprojinfo(zobject)
Get the projection related information for the zobject. 
This follows the inheritance rules of the proj zarr convention.
This returns a dictionary with the proj: keys found in the attributes of the zobject or the overlaying group for arrays.
"""
getprojinfo(zgroup::ZGroup) = checkconvention(zgroup, projconvention) ? filter(x-> startswith(first(x),"proj:"), zgroup.attrs) : nothing

function getprojinfo(zarray::ZArray)
    projattrs = if checkconvention(zarray, projconvention)
        filter(x-> startswith(first(x),"proj:"), zarray.attrs)
    else
        Dict{String, String}()
    end
    isempty(projattrs) || return projattrs
    zp = zparent(zarray)
    if !isnothing(zp)
    groupattrs = getprojinfo(zparent(zarray))
        for key in projkeys
            if !in(key, keys(projattrs))
                projattrs[key] = get(groupattrs, key, nothing)
            end
        end
    end
    hasproj = false
    for key in projkeys
        if !isnothing(get(projattrs, key, nothing))
            hasproj = true
        end
    end
    hasproj || error("Have not found proj attributes.")
    return projattrs
end
end
end