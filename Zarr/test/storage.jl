@testset "Zarr error" begin
    @test_throws ErrorException S3Store("test")
end

using AWSS3

@testset "Path Normalization" begin
    mixed_path = ".\\\\path///to\\a\\place/..\\///"
    norm_path = "path/to/a"
    @test ZarrCore.normalize_path(mixed_path) == norm_path
    @test Zarr.DirectoryStore(mixed_path).folder == norm_path
    @test ZarrCore.normalize_path("/") == "/"
    @test ZarrCore.normalize_path("/a/") == "/a"
    @test ZarrCore.normalize_path("/path/to/a") == "/path/to/a"
end

@testset "Version and Dimension Separator" begin
    dot_noprefix = Zarr.ChunkKeyEncoding('.', false)
    dot_prefix = Zarr.ChunkKeyEncoding('.', true)
    slash_noprefix = Zarr.ChunkKeyEncoding('/', false)
    slash_prefix = Zarr.ChunkKeyEncoding('/', true)
    let ci = CartesianIndex()
        @test Zarr.citostring(dot_noprefix, ci) == "0"
        @test Zarr.citostring(dot_prefix, ci) == "c.0"
        @test Zarr.citostring(slash_noprefix, ci) == "0"
        @test Zarr.citostring(slash_prefix, ci) == "c/0"
    end
    let ci = CartesianIndex(1, 1, 1)
        @test Zarr.citostring(dot_noprefix, ci) == "0.0.0"
        @test Zarr.citostring(dot_prefix, ci) == "c.0.0.0"
        @test Zarr.citostring(slash_noprefix, ci) == "0/0/0"
        @test Zarr.citostring(slash_prefix, ci) == "c/0/0/0"
    end
    let ci = CartesianIndex(1, 3, 5)
        @test Zarr.citostring(dot_noprefix, ci) == "4.2.0"
        @test Zarr.citostring(dot_prefix, ci) == "c.4.2.0"
        @test Zarr.citostring(slash_noprefix, ci) == "4/2/0"
        @test Zarr.citostring(slash_prefix, ci) == "c/4/2/0"
    end
end

"""
Function to test the interface of AbstractStore. Every complete implementation should pass this test.
"""
function test_store_common(ds::Zarr.AbstractStore)
    V = ZarrCore.DV
    enc = Zarr.ChunkKeyEncoding(ZarrCore.default_sep(V), ZarrCore.default_prefix(V))

    @test !ZarrCore.is_zgroup(V, ds, "")
    ds[".zgroup"] = rand(UInt8, 50)
    @test haskey(ds, ".zgroup")

    @test ZarrCore.is_zgroup(V, ds, "")
    @test !ZarrCore.is_zarray(V, ds, "")

    @test isempty(Zarr.subdirs(ds, ""))
    @test sort(collect(Zarr.subkeys(ds, ""))) == [".zgroup"]

    #Create a subgroup
    @test !ZarrCore.is_zarray(V, ds, "bar")
    ds["bar/.zarray"] = rand(UInt8, 50)

    @test ZarrCore.is_zarray(V, ds, "bar")
    @test Zarr.subdirs(ds, "") == ["bar"]
    @test Zarr.subdirs(ds, "bar") == String[]
    #Test getindex and setindex
    data = rand(UInt8, 50)

    first_ci_str = Zarr.citostring(enc, CartesianIndex(1, 1, 1))
    second_ci_str = Zarr.citostring(enc, CartesianIndex(2, 1, 1))
    ds["bar/" * first_ci_str] = data
    @test ds["bar/0.0.0"] == data
    @test Zarr.storagesize(ds, "bar") == 50
    @test Zarr.isinitialized(ds, "bar/" * first_ci_str)
    @test !Zarr.isinitialized(ds, "bar/" * second_ci_str)
    ZarrCore.writeattrs(V, ds, "bar", Dict("a" => "b"))
    @test ZarrCore.getattrs(V, ds, "bar") == Dict("a" => "b")
    delete!(ds, "bar/" * first_ci_str)
    @test !ZarrCore.store_isinitialized(ds, "bar", CartesianIndex((1, 1, 1)), enc)
    @test !Zarr.isinitialized(ds, "bar/" * first_ci_str)
    ds["bar/" * first_ci_str] = data
    @test !ZarrCore.store_isinitialized(ds, "bar", CartesianIndex(0, 0, 0), enc)
    @test ZarrCore.store_isinitialized(ds, "bar", CartesianIndex(1, 1, 1), enc)
    #Add tests for empty storage
    @test ZarrCore.isemptysub(ds, "ba")
    @test ZarrCore.isemptysub(ds, "ba/")
    @test !ZarrCore.isemptysub(ds, "bar")
    return @test !ZarrCore.isemptysub(ds, "bar/")
end

"""
Function to test the interface of a read only AbstractStore. Every complete implementation should pass this test.

`converter` is a function that takes a Zarr.DictStore, and converts it to a read only store.

`closer` is a function that gets called to close the read only store.
"""
function test_read_only_store_common(converter, closer = Returns(nothing))
    V = ZarrCore.DV
    enc = Zarr.ChunkKeyEncoding(ZarrCore.default_sep(V), ZarrCore.default_prefix(V))
    ds = Zarr.DictStore()
    rs = converter(ds)
    @test !ZarrCore.is_zgroup(V, rs, "")

    closer(rs)
    ds[".zgroup"] = rand(UInt8, 50)
    rs = converter(ds)

    @test haskey(rs, ".zgroup")

    @test ZarrCore.is_zgroup(V, rs, "")
    @test !ZarrCore.is_zarray(V, rs, "")

    @test isempty(Zarr.subdirs(rs, ""))
    @test sort(collect(Zarr.subkeys(rs, ""))) == [".zgroup"]

    #Create a subgroup
    @test !ZarrCore.is_zarray(V, rs, "bar")

    closer(rs)
    ds["bar/.zarray"] = rand(UInt8, 50)
    rs = converter(ds)

    @test ZarrCore.is_zarray(V, rs, "bar")
    @test Zarr.subdirs(rs, "") == ["bar"]
    @test Zarr.subdirs(rs, "bar") == String[]
    #Test getindex and setindex
    data = rand(UInt8, 50)

    closer(rs)
    ds["bar/0.0.0"] = data
    rs = converter(ds)

    @test rs["bar/0.0.0"] == data
    @test Zarr.storagesize(rs, "bar") == 50
    @test Zarr.isinitialized(rs, "bar/0.0.0")
    @test !Zarr.isinitialized(rs, "bar/0.0.1")

    closer(rs)
    ZarrCore.writeattrs(V, ds, "bar", Dict("a" => "b"))
    rs = converter(ds)

    @test ZarrCore.getattrs(V, rs, "bar") == Dict("a" => "b")

    closer(rs)
    delete!(ds, "bar/0.0.0")
    rs = converter(ds)

    @test !ZarrCore.store_isinitialized(rs, "bar", CartesianIndex((0, 0, 0)), enc)
    @test !Zarr.isinitialized(rs, "bar/0.0.0")

    closer(rs)
    ds["bar/0.0.0"] = data
    rs = converter(ds)

    #Add tests for empty storage
    @test ZarrCore.isemptysub(rs, "ba")
    @test ZarrCore.isemptysub(rs, "ba/")
    @test !ZarrCore.isemptysub(rs, "bar")
    @test !ZarrCore.isemptysub(rs, "bar/")
    return closer(rs)
end

@testset "DirectoryStore" begin
    A = fill(1.0, 30, 20)
    chunks = (5, 10)
    metadata = ZarrCore.Metadata(A, chunks; fill_value = -1.5)
    p = tempname()
    mkpath(joinpath(p, "foo"))
    ds = Zarr.DirectoryStore(joinpath(p, "foo"))
    test_store_common(ds)
    @test isdir(joinpath(p, "foo"))
    @test isfile(joinpath(p, "foo", ".zgroup"))
    @test isdir(joinpath(p, "foo", "bar"))
    @test isfile(joinpath(p, "foo", "bar", "0.0.0"))
    @test isfile(joinpath(p, "foo", "bar", ".zarray"))
    #Test that error is thrown when path does not exist and no folder is created
    @test_throws ArgumentError zopen("thisfolderdoesnotexist")
    @test !isdir("thisfolderdoesnotexist")
end

@testset "DictStore" begin
    A = fill(1.0, 30, 20)
    chunks = (5, 10)
    metadata = ZarrCore.Metadata(A, chunks; fill_value = -1.5)
    ds = Zarr.DictStore()
    test_store_common(ds)
    @test haskey(ds.a, ".zgroup")
    @test ds.a["bar/.zattrs"] == UInt8[0x7b, 0x22, 0x61, 0x22, 0x3a, 0x22, 0x62, 0x22, 0x7d]
    @test sort(collect(keys(ds.a))) == [".zgroup", "bar/.zarray", "bar/.zattrs", "bar/0.0.0"]
end


@testset "Minio S3 storage" begin
    @info "Testing Minio S3 storage"
    A = fill(1.0, 30, 20)
    chunks = (5, 10)
    metadata = ZarrCore.Metadata(A, chunks; fill_value = -1.5)
    using Minio
    if !isnothing(Minio.minio())
        s = Minio.Server(joinpath("./", tempname()), address = "localhost:9001")
        run(s, wait = false)
        cfg = MinioConfig("http://localhost:9001")
        ds = AWSS3.AWS.with_aws_config(cfg) do
            AWSS3.S3.create_bucket("zarrdata")
            S3Store("zarrdata")
        end
        test_store_common(ds)
        @test startswith(sprint(show, ds), "S3 Object Storage")

        @testset "Pagination" begin
            @info "Testing pagination with Minio S3 storage"
            AWSS3.AWS.with_aws_config(cfg) do
                AWSS3.S3.create_bucket("zarrpagination")
            end
            ds_page = AWSS3.AWS.with_aws_config(cfg) do
                S3Store("zarrpagination")
            end
            for i in 1:1100
                ds_page["dir$(lpad(i, 4, '0'))/.zgroup"] = rand(UInt8, 10)
            end
            dirs = Zarr.subdirs(ds_page, "")
            @test length(dirs) == 1100
        end

        kill(s)
    else
        @warn "Skipping Minio Tests, because the package was not built correctly"
    end
end

@testset "AWS S3 Storage" begin
    V = ZarrCore.DV
    @info "Testing AWS S3 storage"
    S3, p = AWSS3.AWS.with_aws_config(AWSS3.AWS.AWSConfig(creds = nothing, region = "us-west-2")) do
        Zarr.storefromstring("s3://mur-sst/zarr-v1")
    end
    @test ZarrCore.is_zgroup(V, S3, p)
    @test storagesize(S3, p) == 10551
    S3group = zopen(S3, path = p)
    S3Array = S3group["time"]
    @test eltype(S3Array) == Int64
    @test storagesize(S3Array) == 72184
    @test S3Array[1:5] == [0, 1, 2, 3, 4]

    # test with S3Path
    s3_path = S3Path("s3://mur-sst/zarr-v1", config = AWSS3.AWS.AWSConfig(creds = nothing, region = "us-west-2"))
    S3group2 = zopen(s3_path)
    S3Array2 = S3group2["time"]
    @test eltype(S3Array2) == Int64
    @test storagesize(S3Array2) == 72184
    @test S3Array2[1:5] == [0, 1, 2, 3, 4]
end

@testset "GCS Storage" begin
    @info "Testing GCS storage"
    for s in (
            "gs://cmip6/CMIP6/HighResMIP/CMCC/CMCC-CM2-HR4/highresSST-present/r1i1p1f1/6hrPlev/psl/gn/v20170706",
            "https://storage.googleapis.com/cmip6/CMIP6/HighResMIP/CMCC/CMCC-CM2-HR4/highresSST-present/r1i1p1f1/6hrPlev/psl/gn/v20170706",
            "http://storage.googleapis.com/cmip6/CMIP6/HighResMIP/CMCC/CMCC-CM2-HR4/highresSST-present/r1i1p1f1/6hrPlev/psl/gn/v20170706",
        )
        cmip6, p = Zarr.storefromstring(s)
        @test cmip6 isa Zarr.GCStore
        @test p == "CMIP6/HighResMIP/CMCC/CMCC-CM2-HR4/highresSST-present/r1i1p1f1/6hrPlev/psl/gn/v20170706"
        @test storagesize(cmip6, p) == 16098
        g = zopen(cmip6, path = p)
        arr = g["psl"]
        @test size(arr) == (288, 192, 97820)
        @test eltype(arr) == Float32
        lat = g["lat"]
        @test size(lat) == (192,)
        @test eltype(lat) == Float64
        @test lat[1:4] == [-90.0, -89.05759162303664, -88.1151832460733, -87.17277486910994]
    end
end

@testset "HTTP Storage" begin
    @info "Testing HTTP Storage"
    s = Zarr.DictStore()
    g = zgroup(s, attrs = Dict("groupatt" => 5))
    a = zcreate(Int, g, "a1", 10, 20, chunks = (5, 5), attrs = Dict("arratt" => 2.5))
    a .= reshape(1:200, 10, 20)
    using Zarr.ZarrHTTP.HTTP: HTTP
    server = HTTP.serve!(g, "127.0.0.1", 0)
    port = server.bound_port
    g2 = zopen("http://127.0.0.1:$port")
    @test g2.attrs == Dict("groupatt" => 5)
    @test g2["a1"].attrs == Dict("arratt" => 2.5)
    @test g2["a1"][:, :] == reshape(1:200, 10, 20)

    close(server)

    @testset "HTTP.serve and HTTP.serve! overloads" begin
        # Test HTTP.serve! with (ZGroup, port), (ZGroup, host), and (ZGroup)
        srv_gp = HTTP.serve!(g, 0)
        @test srv_gp isa HTTP.Server
        close(srv_gp)
        srv_ghost = HTTP.serve!(g, "127.0.0.1"; listenany = true)
        @test srv_ghost isa HTTP.Server
        close(srv_ghost)
        srv_gzero = HTTP.serve!(g; listenany = true)
        @test srv_gzero isa HTTP.Server
        close(srv_gzero)

        # Test HTTP.serve! with (ZArray, host, port), (ZArray, port), and (ZArray)
        srv_a = HTTP.serve!(a, "127.0.0.1", 0)
        @test srv_a isa HTTP.Server
        close(srv_a)
        srv_ap = HTTP.serve!(a, 0)
        @test srv_ap isa HTTP.Server
        close(srv_ap)
        srv_azero = HTTP.serve!(a; listenany = true)
        @test srv_azero isa HTTP.Server
        close(srv_azero)

        # Test HTTP.serve! directly on AbstractStore with various argument shapes
        srv_sp = HTTP.serve!(g.storage, g.path, "127.0.0.1", 0)
        @test srv_sp isa HTTP.Server
        close(srv_sp)
        srv_shost = HTTP.serve!(g.storage, g.path, "127.0.0.1"; listenany = true)
        @test srv_shost isa HTTP.Server
        close(srv_shost)
        srv_sport = HTTP.serve!(g.storage, g.path, 0)
        @test srv_sport isa HTTP.Server
        close(srv_sport)
        srv_szero = HTTP.serve!(g.storage, g.path; listenany = true)
        @test srv_szero isa HTTP.Server
        close(srv_szero)
    end
    @testset "Serving a DirectoryStore" begin
        mktempdir() do dir
            write(joinpath(dir, "secret.txt"), "secret")
            ds = Zarr.DirectoryStore(joinpath(dir, "store"))
            gd = zgroup(ds, attrs = Dict("groupatt" => 5))
            ad = zcreate(Int, gd, "a1", 10, 20, chunks = (5, 5))
            ad .= reshape(1:200, 10, 20)
            srv = HTTP.serve!(gd, "127.0.0.1", 0)
            try
                g3 = zopen("http://127.0.0.1:$(srv.bound_port)")
                @test g3.attrs == Dict("groupatt" => 5)
                @test g3["a1"][:, :] == reshape(1:200, 10, 20)
            finally
                close(srv)
            end
            # Call the handler directly, since HTTP clients normalize ".." away.
            handler = Zarr.ZarrHTTP.zarr_req_handler(ds, "")
            @test handler(HTTP.Request("GET", "/.zgroup")).status == 200
            for target in ("/../secret.txt", "/a1/../../secret.txt", "/..\\secret.txt")
                r = handler(HTTP.Request("GET", target))
                @test r.status == 400
                @test occursin("\"..\" path segments", String(r.body))
            end
            # The DirectoryStore check resolves the path instead of inspecting the key
            reason = Zarr.ZarrHTTP.invalid_key_reason
            @test reason(ds, "", "a1/.zarray") === nothing
            @test reason(ds, "a1", ".zarray") === nothing
            @test reason(ds, "", "") === nothing
            @test occursin("outside the served directory", reason(ds, "", abspath(dir, "secret.txt")))
            # Wrapper stores defer to the store that reads the files
            cs = Zarr.ConsolidatedStore(ds, "")
            @test occursin("outside", reason(cs, "", abspath(dir, "secret.txt")))
            @test reason(cs, "", "a1/.zarray") === nothing
            # ".." inside a key name is not a traversal
            @test handler(HTTP.Request("GET", "/a1/0..0")).status == 404

            # Directory links use junctions on Windows and need no symlink privilege.
            outside = joinpath(dir, "outside")
            mkpath(outside)
            write(joinpath(outside, "secret.txt"), "outside fixture")
            symlink(outside, joinpath(ds.folder, "escape"); dir_target = true)
            symlink(outside, joinpath(ds.folder, "a1", "escape"); dir_target = true)
            symlink(joinpath(ds.folder, "a1"), joinpath(ds.folder, "inside"); dir_target = true)
            @test handler(HTTP.Request("GET", "/escape/secret.txt")).status == 400
            array_handler = Zarr.ZarrHTTP.zarr_req_handler(ds, "a1")
            @test array_handler(HTTP.Request("GET", "/escape/secret.txt")).status == 400
            @test handler(HTTP.Request("GET", "/inside/.zarray")).body == ds["a1/.zarray"]
            @test handler(HTTP.Request("GET", "/escape/missing")).status == 404
            @test reason(cs, "", "escape/secret.txt") !== nothing
            @test reason(cs, "", "inside/.zarray") === nothing
            # A served directory may itself be reached through a directory link.
            symlink(ds.folder, joinpath(dir, "linked-store"); dir_target = true)
            linked_store = Zarr.DirectoryStore(joinpath(dir, "linked-store"))
            @test reason(linked_store, "", "a1/.zarray") === nothing
            @test reason(linked_store, "", "escape/secret.txt") !== nothing

            safe = Zarr.DirectoryStore(joinpath(dir, "safe"))
            zgroup(safe)
            for cached in (Zarr.CachingStore(ds, safe), Zarr.CachingStore(safe, ds))
                @test reason(cached, "", "escape/secret.txt") !== nothing
                @test reason(cached, "", ".zgroup") === nothing
            end
        end
        # Metadata generation must not copy attributes through an outside link.
        mktempdir() do dir
            ds = Zarr.DirectoryStore(joinpath(dir, "store"))
            gd = zgroup(ds)
            zgroup(gd, "child", attrs = Dict("inside" => true))
            outside = Zarr.DirectoryStore(joinpath(dir, "outside"))
            zgroup(outside, attrs = Dict("outside-marker" => true))
            symlink(outside.folder, joinpath(ds.folder, "escape"); dir_target = true)
            handler = Zarr.ZarrHTTP.zarr_req_handler(ds, "")
            response = handler(HTTP.Request("GET", "/.zmetadata"))
            @test response.status == 200
            metadata = JSON.parse(String(response.body))["metadata"]
            @test metadata["child/.zattrs"] == Dict("inside" => true)
            @test !haskey(metadata, "escape/.zattrs")
            @test !haskey(metadata, "escape/.zgroup")
            @test handler(HTTP.Request("GET", "/escape/.zattrs")).status == 400
        end
    end
    @testset "HTTPStore construction and show" begin
        hs = Zarr.HTTPStore("http://example.com")
        @test hs.url == "http://example.com"
        @test hs.allowed_codes == Set((404,))
        @test sprint(show, hs) == "HTTP Storage"
        # ConsolidatedStore wrapping an HTTPStore should compose correctly
        cs = Zarr.ConsolidatedStore(hs, "", Dict{String, Any}())
        @test sprint(show, cs) == "Consolidated HTTP Storage"
        @test isempty(hs.headers)
    end
    @testset "HTTPStore headers" begin
        sh = Zarr.DictStore()
        gh = zgroup(sh)
        ah = zcreate(Int, gh, "a", 4, 4)
        ah .= reshape(1:16, 4, 4)
        handler = Zarr.ZarrHTTP.zarr_req_handler(sh, gh.path)
        authed = req -> HTTP.header(req, "Authorization") == "Bearer secret" ?
            handler(req) : HTTP.Response(401, "unauthorized")
        serverh = HTTP.serve!(authed, "127.0.0.1", 0)
        urlh = "http://127.0.0.1:$(serverh.bound_port)"
        @test_throws "Received error code 401" Zarr.HTTPStore(urlh)[".zmetadata"]
        hsh = Zarr.HTTPStore(urlh; headers = ["Authorization" => "Bearer secret"])
        gh2 = zopen(Zarr.ConsolidatedStore(hsh, ""))
        @test gh2["a"][:, :] == reshape(1:16, 4, 4)
        # Headers can hold credentials, so show must not print them
        @test sprint(show, hsh) == "HTTP Storage"
        # Headers pass through the URL string constructors
        gh3 = zopen(urlh; headers = ["Authorization" => "Bearer secret"])
        @test gh3["a"][:, :] == reshape(1:16, 4, 4)
        cache_dirh = mktempdir()
        ch = Zarr.CachingStore(urlh, cache_dirh; headers = ["Authorization" => "Bearer secret"])
        @test ch.remote.parent.headers == ["Authorization" => "Bearer secret"]
        gh4 = zopen(Zarr.ConsolidatedStore(ch, ""))
        @test gh4["a"][:, :] == reshape(1:16, 4, 4)
        rm(cache_dirh, recursive = true)
        # Stores without the keyword reject it rather than ignoring it
        @test_throws MethodError zopen(mktempdir(); headers = ["a" => "b"])
        close(serverh)
    end

    @testset "missing_chunk_return_code! on HTTPStore" begin
        hs = Zarr.HTTPStore("http://example.com")
        @test 403 ∉ hs.allowed_codes
        Zarr.missing_chunk_return_code!(hs, 403)
        @test 403 ∈ hs.allowed_codes
        # Vector form
        Zarr.missing_chunk_return_code!(hs, [410, 451])
        @test 410 ∈ hs.allowed_codes
        @test 451 ∈ hs.allowed_codes
    end

    @testset "missing_chunk_return_code! delegates through ConsolidatedStore" begin
        hs = Zarr.HTTPStore("http://example.com")
        # Build a ConsolidatedStore wrapping the HTTPStore directly
        cs = Zarr.ConsolidatedStore(hs, "", Dict{String, Any}())
        Zarr.missing_chunk_return_code!(cs, 403)
        @test 403 ∈ hs.allowed_codes
    end

    @testset "store_read_strategy and has_configurable_missing_chunks" begin
        hs = Zarr.HTTPStore("http://example.com")
        @test Zarr.store_read_strategy(hs) isa Zarr.ConcurrentRead
        @test ZarrCore.has_configurable_missing_chunks(hs) == true
        # ConsolidatedStore delegates both to parent
        cs = Zarr.ConsolidatedStore(hs, "", Dict{String, Any}())
        @test Zarr.store_read_strategy(cs) isa Zarr.ConcurrentRead
        @test ZarrCore.has_configurable_missing_chunks(cs) == true
    end

    @testset "storefromstring HTTP/HTTPS regex" begin
        # storefromstring dispatches on the regex list; just check the type comes back right.
        # We use a live local server so the ConsolidatedStore path can succeed.
        s2 = Zarr.DictStore()
        g2 = zgroup(s2)
        server2 = HTTP.serve!(g2, "127.0.0.1", 0)
        port2 = server2.bound_port
        store, path = Zarr.storefromstring("http://127.0.0.1:$port2")
        @test store isa Zarr.ConsolidatedStore
        @test store.parent isa Zarr.HTTPStore
        @test path == ""
        close(server2)
    end

    @testset "storefromstring falls back gracefully without consolidated metadata" begin
        # A server without .zmetadata warns and returns a bare HTTPStore.
        server3 = HTTP.serve!(req -> HTTP.Response(404, "not found"), "127.0.0.1", 0)
        port3 = server3.bound_port
        store, path = @test_warn r"Could not load consolidated HTTP metadata" Zarr.storefromstring("http://127.0.0.1:$port3")
        @test store isa Zarr.HTTPStore
        @test path == ""
        close(server3)
    end

    @testset "zarr_req_handler default 404 path" begin
        s3 = Zarr.DictStore()
        g3 = zgroup(s3, attrs = Dict("x" => 1))
        a3 = zcreate(Int, g3, "b", 4, 4, chunks = (2, 2))
        a3 .= reshape(1:16, 4, 4)
        # zarr_req_handler with default notfound=404
        server4 = HTTP.serve!(Zarr.ZarrHTTP.zarr_req_handler(s3, g3.path), "127.0.0.1", 0)
        port4 = server4.bound_port
        g4 = zopen("http://127.0.0.1:$port4")
        @test g4.attrs == Dict("x" => 1)
        @test g4["b"][:, :] == reshape(1:16, 4, 4)
        # A missing key should return nothing (404 is in the default allowed set)
        hs4 = Zarr.HTTPStore("http://127.0.0.1:$port4")
        @test hs4["nonexistent/chunk"] === nothing
        close(server4)
    end

    @testset "HTTPStore getindex error on unexpected status" begin
        # Server that always returns 500
        server5 = HTTP.serve!(req -> HTTP.Response(500, "internal error"), "127.0.0.1", 0)
        port5 = server5.bound_port
        hs5 = Zarr.HTTPStore("http://127.0.0.1:$port5")
        @test_throws ErrorException hs5["any/key"]
        close(server5)
    end

    #Test server that returns 403 instead of 404 for missing chunks
    @testset "403 missing chunk workaround" begin
        s6 = Zarr.DictStore()
        g6 = zgroup(s6, attrs = Dict("groupatt" => 5))
        a6 = zcreate(Int, g6, "a", 10, 20, chunks = (5, 5), attrs = Dict("arratt" => 2.5), fill_value = -1)
        server6 = HTTP.serve!(Zarr.ZarrHTTP.zarr_req_handler(s6, g6.path, 403), "127.0.0.1", 0)
        port6 = server6.bound_port
        httpstore6 = Zarr.HTTPStore("http://127.0.0.1:$port6")
        @test_throws "Received error code 403" Zarr.ConsolidatedStore(httpstore6, "")
        Zarr.missing_chunk_return_code!(httpstore6, 403)
        g7 = zopen(Zarr.ConsolidatedStore(httpstore6, ""))
        @test all(==(-1), g7["a"][:, :])
        close(server6)
    end
end

@testset "Zip Storage" begin
    @info "Testing Zip Storage"
    s = Zarr.DictStore()
    g = zgroup(s, attrs = Dict("groupatt" => 5))
    a = zcreate(Int, g, "a1", 10, 20, chunks = (5, 5), attrs = Dict("arratt" => 2.5))
    a .= reshape(1:200, 10, 20)
    io = IOBuffer()
    Zarr.writezip(io, g)
    data = take!(io)
    ds = Zarr.ZipStore(data)
    @test sprint(show, ds) == "Read Only Zip Storage"
    g2 = zopen(ds)
    @test g2.attrs == Dict("groupatt" => 5)
    @test g2["a1"].attrs == Dict("arratt" => 2.5)
    @test g2["a1"][:, :] == reshape(1:200, 10, 20)

    test_read_only_store_common() do ds
        # This converts a DictStore to a read only ZipStore
        io = IOBuffer()
        Zarr.writezip(io, ds)
        Zarr.ZipStore(take!(io))
    end
    @info "Finished testing ZipStore"
end

@testset "Caching Storage" begin
    # Create source data
    s = Zarr.DictStore()
    g = zgroup(s, attrs = Dict("groupatt" => 5))
    a = zcreate(Int, g, "a1", 10, 20, chunks = (5, 5), attrs = Dict("arratt" => 2.5))
    a .= reshape(1:200, 10, 20)

    # Start HTTP server
    using Zarr.ZarrHTTP.HTTP: HTTP
    server = HTTP.serve!(g, "127.0.0.1", 0)
    port = server.bound_port

    # Create caching store with temp cache directory
    cache_dir = mktempdir()
    caching_store = Zarr.CachingStore("http://127.0.0.1:$port", cache_dir)

    # Wrap in ConsolidatedStore (like HTTPStore requires)
    consolidated = Zarr.ConsolidatedStore(caching_store, "")

    # Open and read data
    g2 = zopen(consolidated)
    @test g2.attrs == Dict("groupatt" => 5)
    @test g2["a1"].attrs == Dict("arratt" => 2.5)
    @test g2["a1"][:, :] == reshape(1:200, 10, 20)

    # Verify data is cached locally
    @test isfile(joinpath(cache_dir, ".zmetadata"))

    # Test show method
    @test sprint(show, caching_store) == "Caching Storage"

    # Groups list their arrays from the remote, without a ConsolidatedStore
    g4 = zopen(Zarr.CachingStore("http://127.0.0.1:$port", mktempdir()))
    @test collect(keys(g4.arrays)) == ["a1"]
    remote_dir = mktempdir()
    gd = zgroup(remote_dir)
    zcreate(Int, gd, "a2", 2, 2)
    g5 = zopen(Zarr.CachingStore(DirectoryStore(remote_dir), DirectoryStore(mktempdir())))
    @test collect(keys(g5.arrays)) == ["a2"]

    # Stop server
    close(server)

    # The cache directory is itself a (consolidated) zarr store — open it directly.
    g3 = zopen(cache_dir, consolidated = true)
    @test g3.attrs == Dict("groupatt" => 5)
    @test g3["a1"][:, :] == reshape(1:200, 10, 20)

    # Cleanup
    rm(cache_dir, recursive = true)
end

# A store identical to DictStore but advertising the ConcurrentRead strategy
# (as S3Store does), to exercise the concurrent write path.
struct ConcurrentDictStore <: Zarr.AbstractStore
    inner::Zarr.DictStore
end
ConcurrentDictStore() = ConcurrentDictStore(Zarr.DictStore())
Base.getindex(s::ConcurrentDictStore, i::AbstractString) = s.inner[i]
Base.setindex!(s::ConcurrentDictStore, v, i::AbstractString) = (s.inner[i] = v)
Base.delete!(s::ConcurrentDictStore, i::AbstractString) = delete!(s.inner, i)
Zarr.subdirs(s::ConcurrentDictStore, p) = Zarr.subdirs(s.inner, p)
Zarr.subkeys(s::ConcurrentDictStore, p) = Zarr.subkeys(s.inner, p)
Zarr.storagesize(s::ConcurrentDictStore, p) = Zarr.storagesize(s.inner, p)
Zarr.store_read_strategy(::ConcurrentDictStore) = Zarr.ConcurrentRead(4)

@testset "ConcurrentRead stores persist chunk writes" begin
    data = reshape(collect(Float32, 1:12), 3, 4)
    store = ConcurrentDictStore()
    g = zgroup(store)
    a = zcreate(Float32, g, "x", 3, 4; chunks = (3, 4))
    a[:, :] = data
    @test haskey(store.inner.a, "x/0.0")   # chunk data actually written, not just metadata
    @test a[:, :] == data                  # round-trips through the store
end
