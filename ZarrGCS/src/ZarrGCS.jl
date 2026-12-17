"""
    ZarrGCS

Google Cloud Storage support.
"""
module ZarrGCS

using HTTP: HTTP
using URIs: URI
import JSON

# Qualify methods that extend ZarrCore generics.
import ZarrCore
using ZarrCore: AbstractStore, ConcurrentRead, concurrent_io_tasks,
    storageregexlist

const GOOGLE_STORAGE_API = "https://storage.googleapis.com"
const GOOGLE_STORAGE_REST_API = GOOGLE_STORAGE_API * "/storage/v1"
const GOOGLE_STORAGE_CREDENTIALS = Dict{String, String}()

"""
    gcs_credentials(user_project,access_token,token_type)

Set credentials for Google Cloud Storage requests.
"""
function gcs_credentials(user_project, access_token, token_type)
    GOOGLE_STORAGE_CREDENTIALS["user_project"] = user_project
    GOOGLE_STORAGE_CREDENTIALS["access_token"] = access_token
    GOOGLE_STORAGE_CREDENTIALS["token_type"] = token_type
    return nothing
end

"""
    gcs_credentials(; metadata_url = "http://metadata.google.internal/computeMetadata/v1/")

Load Google Cloud Storage credentials from a metadata server.
"""
function gcs_credentials(; metadata_url = "http://metadata.google.internal/computeMetadata/v1/")
    headers = Dict("Metadata-Flavor" => "Google")

    url = joinpath(metadata_url, "project", "project-id")
    user_project = String(HTTP.get(url, headers = headers).body)

    url = joinpath(metadata_url, "instance", "service-accounts", "default", "token")
    auth = JSON.parse(String(HTTP.get(url, headers).body); dicttype = Dict)

    return gcs_credentials(user_project, auth["access_token"], auth["token_type"])
end


function _gcs_request_headers()
    headers = Dict{String, String}()
    if haskey(GOOGLE_STORAGE_CREDENTIALS, "user_project")
        headers["x-goog-user-project"] = GOOGLE_STORAGE_CREDENTIALS["user_project"]
    end

    if haskey(GOOGLE_STORAGE_CREDENTIALS, "token_type") &&
            haskey(GOOGLE_STORAGE_CREDENTIALS, "access_token")

        headers["Authorization"] = string(
            GOOGLE_STORAGE_CREDENTIALS["token_type"], " ",
            GOOGLE_STORAGE_CREDENTIALS["access_token"]
        )
    end

    return headers
end

"""
    GCStore(url::String)

A read-only store for a Google Cloud Storage bucket. `url` may be either a
`gs://bucket/path` URL or an `https://storage.googleapis.com/bucket/path` one.
"""
struct GCStore <: AbstractStore
    bucket::String

    function GCStore(url::String)
        uri = URI(url)

        if uri.scheme == "gs"
            bucket = uri.host
        else
            parts = split(uri.path, '/', limit = 3)
            bucket = parts[2]
        end
        @debug "GCS bucket: $bucket"
        return new(bucket)
    end
end


function Base.getindex(s::GCStore, k::String)
    url = string(GOOGLE_STORAGE_API, "/", s.bucket, "/", k)
    headers = _gcs_request_headers()
    r = HTTP.request("GET", url, headers, status_exception = false)
    return if r.status >= 300
        if r.status == 404
            @debug "get: $url: not found"
            nothing
        else
            error("Error connecting to $url :", String(r.body))
        end
    else
        @debug "get: $url"
        r.body
    end
end

function ZarrCore.cloud_list_objects(s::GCStore, p)
    prefix = (isempty(p) || endswith(p, "/")) ? p : string(p, "/")

    url = string(GOOGLE_STORAGE_REST_API, "/b/", s.bucket, "/o")

    @debug "call: $url"
    headers = _gcs_request_headers()
    params = Dict("prefix" => prefix, "delimiter" => "/")
    r = JSON.parse(
        String(
            HTTP.get(
                url, headers,
                query = params
            ).body
        ); dicttype = Dict
    )

    return r
end

function ZarrCore.storagesize(s::GCStore, p)
    r = ZarrCore.cloud_list_objects(s, p)
    items = r["items"]
    datafiles = filter(entry -> !any(filename -> endswith(entry["name"], filename), [".zattrs", ".zarray", ".zgroup"]), items)
    return if isempty(datafiles)
        0
    else
        sum(datafiles) do f
            parse(Int, f["size"])
        end
    end
end

function ZarrCore.subkeys(s::GCStore, p)
    r = ZarrCore.cloud_list_objects(s, p)
    keys = map(item -> String(split(item["name"], '/')[end]), r["items"])
    return keys
end

function ZarrCore.subdirs(s::GCStore, p)
    r = ZarrCore.cloud_list_objects(s, p)
    dirs = map(prefix -> String(split(prefix, '/')[end - 1]), r["prefixes"])
    return dirs
end

function ZarrCore.storefromstring(::Type{<:GCStore}, url, _)
    uri = URI(url)
    if uri.scheme == "gs"
        p = lstrip(uri.path, '/')
    else
        parts = split(uri.path, '/', limit = 2, keepempty = false)
        p = (length(parts) == 2 ? parts[2] : "")
    end

    @debug "path: $p"
    return GCStore(url), p
end

ZarrCore.store_read_strategy(::GCStore) = ConcurrentRead(concurrent_io_tasks[])

# Register after precompilation; GCS URLs outrank generic HTTP URLs.
function __init__()
    return ZarrCore.should_register_at_init() && register!()
end

"""
    ZarrGCS.register!()

Register the `https://storage.googleapis.com`,
`http://storage.googleapis.com`, and `gs://` URL schemes with ZarrCore.
Registration runs automatically by default according to the ZarrCore
`RegisterAtInit` preference. Call `ZarrGCS.register!()` explicitly when
automatic registration is disabled.
"""
function register!()
    push!(storageregexlist, r"^https://storage.googleapis.com" => GCStore)
    push!(storageregexlist, r"^http://storage.googleapis.com" => GCStore)
    return push!(storageregexlist, r"^gs://" => GCStore)
end

export GCStore
@static if VERSION >= v"1.11"
    include("public_names_gcs.jl")
end

end # module
