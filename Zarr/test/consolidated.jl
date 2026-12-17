using CondaPkg: CondaPkg, PkgSpec
using JSON
using PythonCall
using Zarr
import Zarr: ZarrCore

CondaPkg.add(
    [
        PkgSpec("numpy"; version = ">=2.3.3,<3"),
        PkgSpec("zarr"; version = "3.*"),
        PkgSpec("numcodecs"),
    ]
)

pyzarr = pyimport("zarr")
pystorage = pyimport("zarr.storage")
pyjson = pyimport("json")

path_v3_python = joinpath(@__DIR__, "v3_python", "data.zarr")
path_v3_julia = joinpath(@__DIR__, "v3_julia", "data.zarr")

@testset "Consolidated Metadata" begin

    @testset "round-trip Julia vs Python consolidated metadata" begin
        path_py = joinpath(path_v3_python, "consolidated")
        path_jl = joinpath(path_v3_julia, "consolidated")

        # Read Python-written store with Python
        store_py_from_py = pystorage.LocalStore(path_py)
        group_py_from_py = pyzarr.open_consolidated(store_py_from_py)
        py_from_py_str = pyconvert(String, pyjson.dumps(group_py_from_py.metadata.consolidated_metadata.to_dict()))
        py_from_py = JSON.parse(py_from_py_str)

        # Read Julia-written store with Python
        store_py_from_jl = pystorage.LocalStore(path_jl)
        group_py_from_jl = pyzarr.open_consolidated(store_py_from_jl)
        py_from_jl_str = pyconvert(String, pyjson.dumps(group_py_from_jl.metadata.consolidated_metadata.to_dict()))
        py_from_jl = JSON.parse(py_from_jl_str)

        # Read Python-written store with Julia
        consolidated_group_jl_from_py = zopen(path_py, consolidated = true)
        jl_from_py = JSON.parse(JSON.json(consolidated_group_jl_from_py.storage.cons))

        # Read Julia-written store with Julia
        consolidated_group_jl_from_jl = zopen(path_jl, consolidated = true)
        jl_from_jl = JSON.parse(JSON.json(consolidated_group_jl_from_jl.storage.cons))

        @testset "Python-written, read by Python vs Julia" begin
            @test py_from_py == jl_from_py
        end
        @testset "Julia-written, read by Python vs Julia" begin
            @test py_from_jl == jl_from_jl
        end
        @testset "Python-written vs Julia-written, read by Python" begin
            @test py_from_py == py_from_jl
        end
        @testset "Python-written vs Julia-written, read by Julia" begin
            @test jl_from_py == jl_from_jl
        end
    end

    @testset "round-trip Julia vs Python attributes of a consolidated group" begin
        path_py = joinpath(path_v3_python, "consolidated.attrs")
        path_jl = joinpath(path_v3_julia, "consolidated.attrs")

        # attributes of the group, the subgroup and the array
        function attrs_read_by_python(path)
            g = pyzarr.open_consolidated(pystorage.LocalStore(path))
            nodes = pylist([g, g["nested"], g["nested/1d.i2"]])
            JSON.parse(pyconvert(String, pyjson.dumps(pylist([n.attrs.asdict() for n in nodes]))))
        end
        function attrs_read_by_julia(path)
            g = zopen(path, consolidated = true)
            [g.attrs, g["nested"].attrs, g["nested"]["1d.i2"].attrs]
        end

        py_from_py = attrs_read_by_python(path_py)
        @test attrs_read_by_julia(path_py) == py_from_py
        @test attrs_read_by_python(path_jl) == py_from_py
        @test attrs_read_by_julia(path_jl) == py_from_py
    end

    @testset "consolidate_metadata_v3 array branch" begin
        # exercises the storage_transformers injection for arrays
        path_jl = joinpath(path_v3_julia, "consolidated")
        cs = zopen(path_jl, consolidated = true)
        # arrays must have storage_transformers in the consolidated metadata
        meta = cs.storage.cons["metadata"]
        @test haskey(meta["1d.chunked.i2"], "storage_transformers")
        @test meta["1d.chunked.i2"]["storage_transformers"] == []
    end

    @testset "ConsolidatedStore v3 constructor error paths" begin
        s = Zarr.DictStore()
        # missing zarr.json
        @test_throws ArgumentError Zarr.ConsolidatedStore(s, "", ZarrCore.ZarrFormat(3))
        # zarr.json present but no consolidated_metadata
        s["zarr.json"] = Vector{UInt8}("""{"zarr_format":3,"node_type":"group"}""")
        @test_throws ArgumentError Zarr.ConsolidatedStore(s, "", ZarrCore.ZarrFormat(3))
        # consolidated_metadata present but no metadata subkey
        s["zarr.json"] = Vector{UInt8}("""{"zarr_format":3,"consolidated_metadata":{"kind":"inline"}}""")
        @test_throws ArgumentError Zarr.ConsolidatedStore(s, "", ZarrCore.ZarrFormat(3))
    end

    @testset "getmetadata v3 on ConsolidatedStore" begin
        path_jl = joinpath(path_v3_julia, "consolidated")
        cs = zopen(path_jl, consolidated = true)
        # getmetadata v3 reads from cons["metadata"][key]
        meta = ZarrCore.getmetadata(ZarrCore.ZarrFormat(3), cs.storage, "1d.chunked.i2", false)
        @test eltype(meta) == Int16
        @test meta.chunks == (2,)
    end

    @testset "is_zarray / is_zgroup v3 on ConsolidatedStore" begin
        path_jl = joinpath(path_v3_julia, "consolidated")
        cs = zopen(path_jl, consolidated = true)
        s = cs.storage  # the ConsolidatedStore
        V3 = ZarrCore.ZarrFormat(3)
        @test  ZarrCore.is_zarray(V3, s, "1d.chunked.i2")
        @test !ZarrCore.is_zarray(V3, s, "nested")
        @test !ZarrCore.is_zarray(V3, s, "nonexistent")
        @test  ZarrCore.is_zgroup(V3, s, "nested")
        @test !ZarrCore.is_zgroup(V3, s, "1d.chunked.i2")
        @test !ZarrCore.is_zgroup(V3, s, "nonexistent")
    end

    @testset "subdirs v3 on ConsolidatedStore" begin
        ds = Zarr.DirectoryStore(joinpath(path_v3_julia, "consolidated"))
        cs = Zarr.ConsolidatedStore(ds, "", ZarrCore.ZarrFormat(3))
        # v3 subdirs returns only immediate children (length(sp) == lp + 1)
        dirs = Zarr.subdirs(cs, "")
        @test sort(dirs) == ["1d.chunked.i2", "2d.contiguous.i2", "nested"]
        # nested's immediate child
        nested_dirs = Zarr.subdirs(cs, "nested")
        @test nested_dirs == ["1d.i2"]
    end

    @testset "v2 consolidate_metadata writes .zmetadata" begin
        s = Zarr.DictStore()
        g = zgroup(s, attrs = Dict("root" => 1))
        zcreate(Int, g, "arr", 10, chunks = (5,), attrs = Dict("x" => 2))
        sub = zgroup(g, "sub", attrs = Dict("y" => 3))
        zcreate(Float32, sub, "nested", 4, chunks = (2,))

        cs = Zarr.consolidate_metadata(s, "")
        @test cs isa Zarr.ConsolidatedStore

        raw = s.a[".zmetadata"]
        @test raw !== nothing
        parsed = JSON.parse(String(copy(raw)))
        m = parsed["metadata"]
        @test haskey(m, ".zgroup")
        @test haskey(m, ".zattrs")           # root attrs
        @test haskey(m, "arr/.zarray")
        @test haskey(m, "arr/.zattrs")
        @test haskey(m, "sub/.zgroup")
        @test haskey(m, "sub/nested/.zarray")
        @test parsed["zarr_consolidated_format"] == 1
        # cons dict is the metadata subdict, not the whole root
        @test cs.cons === nothing || cs.cons isa Dict
        @test haskey(cs.cons, ".zgroup")
    end

    @testset "v2 ConsolidatedStore auto-detect constructor" begin
        s = Zarr.DictStore()
        g = zgroup(s)
        Zarr.consolidate_metadata(s, "")
        # auto-detect: reads .zmetadata, detects v2
        cs = Zarr.ConsolidatedStore(s, "")
        @test cs isa Zarr.ConsolidatedStore
    end

    @testset "v2 ConsolidatedStore constructor errors" begin
        # Missing .zmetadata
        s = Zarr.DictStore()
        zgroup(s)
        @test_throws ArgumentError Zarr.ConsolidatedStore(s, "", ZarrCore.ZarrFormat(2))

        # .zmetadata present but missing "metadata" field
        s2 = Zarr.DictStore()
        s2[".zmetadata"] = Vector{UInt8}("""{"zarr_consolidated_format":1}""")
        @test_throws ArgumentError Zarr.ConsolidatedStore(s2, "", ZarrCore.ZarrFormat(2))
    end

    @testset "v3 ConsolidatedStore constructor errors" begin
        # Missing zarr.json
        s = Zarr.DictStore()
        @test_throws ArgumentError Zarr.ConsolidatedStore(s, "", ZarrCore.ZarrFormat(3))

        # zarr.json present but no consolidated_metadata
        s2 = Zarr.DictStore()
        s2["zarr.json"] = Vector{UInt8}("""{"zarr_format":3,"node_type":"group"}""")
        @test_throws ArgumentError Zarr.ConsolidatedStore(s2, "", ZarrCore.ZarrFormat(3))

        # consolidated_metadata present but no metadata subkey
        s3 = Zarr.DictStore()
        s3["zarr.json"] = Vector{UInt8}("""{"zarr_format":3,"consolidated_metadata":{"kind":"inline"}}""")
        @test_throws ArgumentError Zarr.ConsolidatedStore(s3, "", ZarrCore.ZarrFormat(3))
    end

    @testset "auto-detect constructor errors when no format found" begin
        s = Zarr.DictStore()   # empty store, no .zmetadata or zarr.json
        @test_throws ArgumentError Zarr.ConsolidatedStore(s, "")
    end

    @testset "v2 getattrs" begin
        s = Zarr.DictStore()
        g = zgroup(s, attrs = Dict("a" => 1))
        zcreate(Int, g, "arr", 4, chunks = (2,), attrs = Dict("b" => 2))
        zgroup(g, "sub")   # group with no attrs
        cs = Zarr.consolidate_metadata(s, "")
        V2 = ZarrCore.ZarrFormat(2)
        @test ZarrCore.getattrs(V2, cs, "") == Dict("a" => 1)
        @test ZarrCore.getattrs(V2, cs, "arr") == Dict("b" => 2)
        # No .zattrs written for sub → returns empty dict
        @test ZarrCore.getattrs(V2, cs, "sub") == Dict{String, Any}()
        @test ZarrCore.getattrs(V2, cs, "nonexistent") == Dict{String, Any}()
    end

    @testset "v2 is_zarray / is_zgroup" begin
        s = Zarr.DictStore()
        g = zgroup(s)
        zgroup(g, "sub")
        zcreate(Float64, g, "data", 8, chunks = (4,))
        cs = Zarr.consolidate_metadata(s, "")
        V2 = ZarrCore.ZarrFormat(2)
        @test  ZarrCore.is_zgroup(V2, cs, "")
        @test !ZarrCore.is_zarray(V2, cs, "")
        @test  ZarrCore.is_zgroup(V2, cs, "sub")
        @test !ZarrCore.is_zarray(V2, cs, "sub")
        @test  ZarrCore.is_zarray(V2, cs, "data")
        @test !ZarrCore.is_zgroup(V2, cs, "data")
        @test !ZarrCore.is_zarray(V2, cs, "nonexistent")
        @test !ZarrCore.is_zgroup(V2, cs, "nonexistent")
    end

    @testset "v2 subdirs" begin
        s = Zarr.DictStore()
        g = zgroup(s)
        zgroup(g, "child1")
        zgroup(g, "child2")
        zcreate(Int, g, "arr", 4, chunks = (2,))
        cs = Zarr.consolidate_metadata(s, "")
        dirs = Zarr.subdirs(cs, "")
        @test sort(dirs) == ["arr", "child1", "child2"]
        @test Zarr.subdirs(cs, "child1") == String[]
    end

    @testset "v2 getmetadata" begin
        s = Zarr.DictStore()
        g = zgroup(s)
        a = zcreate(Int32, g, "arr", 10, 20, chunks = (5, 5), fill_value = -1)
        cs = Zarr.consolidate_metadata(s, "")
        V2 = ZarrCore.ZarrFormat(2)
        meta = ZarrCore.getmetadata(V2, cs, "arr", false)
        @test meta.dtype == Int32 || eltype(meta) == Int32
        @test meta.chunks == (5, 5)
    end

    @testset "v3 getattrs" begin
        # canonical: attributes under "attributes" subkey
        cons = Dict{String, Any}(
            "metadata" => Dict{String, Any}(
                "sub" => Dict{String, Any}(
                    "node_type" => "group", "zarr_format" => 3,
                    "attributes" => Dict{String, Any}("foo" => "bar")
                )
            )
        )
        cs = Zarr.ConsolidatedStore(Zarr.DictStore(), "", cons)
        @test ZarrCore.getattrs(ZarrCore.ZarrFormat(3), cs, "sub") == Dict("foo" => "bar")

        # zarr.json present but no "attributes"
        cs2 = Zarr.ConsolidatedStore(
            Zarr.DictStore(), "",
            Dict{String, Any}("metadata" => Dict{String, Any}("sub" => Dict{String, Any}("node_type" => "group")))
        )
        @test ZarrCore.getattrs(ZarrCore.ZarrFormat(3), cs2, "sub") == Dict{String, Any}()

        # zarr.json key absent entirely
        cs3 = Zarr.ConsolidatedStore(Zarr.DictStore(), "", Dict{String, Any}("metadata" => Dict{String, Any}()))
        @test ZarrCore.getattrs(ZarrCore.ZarrFormat(3), cs3, "sub") == Dict{String, Any}()
    end

    @testset "v3 attributes through a consolidated open" begin
        s = Zarr.DictStore()
        g = zgroup(s, "", ZarrCore.ZarrFormat(3), attrs = Dict("root" => 1))
        zgroup(g, "sub", attrs = Dict("subatt" => 2))
        zcreate(Int16, g, "arr", 4, chunks = (2,), attrs = Dict("arratt" => 3), compressor = Zarr.NoCompressor())
        cs = Zarr.consolidate_metadata(g)
        for g2 in (zopen(cs), zopen(s, consolidated = true))
            @test g2.attrs == Dict("root" => 1)
            @test g2.groups["sub"].attrs == Dict("subatt" => 2)
            @test g2["arr"].attrs == Dict("arratt" => 3)
        end
    end

    @testset "v3 is_zarray / is_zgroup on ConsolidatedStore (unit)" begin
        # cons is the consolidated_metadata dict: has "metadata" subkey
        # is_zarray: looks up _unconcpath(d, p) directly in cons["metadata"]
        # is_zgroup: looks up _unconcpath(d, p) directly in cons["metadata"]
        meta = Dict{String, Any}(
            "group1" => Dict{String, Any}("node_type" => "group", "zarr_format" => 3),
            "group1/arr" => Dict{String, Any}("node_type" => "array", "zarr_format" => 3),
        )
        cons = Dict{String, Any}(
            "kind" => "inline",
            "must_understand" => false,
            "metadata" => meta,
        )
        s = Zarr.DictStore()
        s["zarr.json"] = Vector{UInt8}("""{"zarr_format":3,"node_type":"group"}""")
        cs = Zarr.ConsolidatedStore(s, "", cons)
        V3 = ZarrCore.ZarrFormat(3)
        # is_zarray: key = "group1/arr" (no suffix)
        @test  ZarrCore.is_zarray(V3, cs, "group1/arr")
        @test !ZarrCore.is_zarray(V3, cs, "group1")        # "group1" is a group
        @test !ZarrCore.is_zarray(V3, cs, "nonexistent")
        # is_zgroup: key = "group1" (no suffix)
        @test  ZarrCore.is_zgroup(V3, cs, "group1")
        @test !ZarrCore.is_zgroup(V3, cs, "group1/arr")    # "group1/arr" is an array
        @test !ZarrCore.is_zgroup(V3, cs, "nonexistent")
    end

    @testset "is_zgroup v3 fallback to parent" begin
        # exercises the else branch: is_zgroup(ZarrFormat(Val(3)), d.parent, p)
        # when the key is not in cons["metadata"], falls back to parent store
        meta = Dict{String, Any}()  # empty — nothing in consolidated metadata
        cons = Dict{String, Any}("kind" => "inline", "must_understand" => false, "metadata" => meta)
        s = Zarr.DictStore()
        # write a real group zarr.json to the parent so the fallback succeeds
        s["zarr.json"] = Vector{UInt8}("""{"zarr_format":3,"node_type":"group"}""")
        cs = Zarr.ConsolidatedStore(s, "", cons)
        V3 = ZarrCore.ZarrFormat(3)
        # not in cons["metadata"], falls back to parent — parent has zarr.json with node_type=group
        @test ZarrCore.is_zgroup(V3, cs, "")
        # not in cons["metadata"], fallback finds nothing → false
        @test !ZarrCore.is_zgroup(V3, cs, "nonexistent")
    end

    @testset "consolidate_metadata v3 adds consolidated_metadata when missing" begin
        tmp = mktempdir()
        try
            ds = Zarr.DirectoryStore(tmp)
            g = zgroup(ds, "", ZarrCore.ZarrFormat(3))
            zcreate(Int16, g, "arr", 4, chunks = (2,), compressor = Zarr.NoCompressor())

            zj_path = joinpath(tmp, "zarr.json")
            # ensure valid zarr.json WITHOUT consolidated_metadata
            root = JSON.parsefile(zj_path; dicttype = Dict{String, Any})
            @test !haskey(root, "consolidated_metadata")

            open(zj_path, "w") do io
                JSON.print(io, root, 4)
            end
            # act
            cs = Zarr.consolidate_metadata(ds, "", ZarrCore.ZarrFormat(3))
            # type check
            @test cs isa Zarr.ConsolidatedStore
            # reload file
            updated = JSON.parsefile(zj_path; dicttype = Dict{String, Any})
            # core contract checks
            @test haskey(updated, "consolidated_metadata")
            cm = updated["consolidated_metadata"]
            @test haskey(cm, "metadata")
            @test cm["kind"] == "inline"
            @test cm["must_understand"] == false

        finally
            rm(tmp, recursive = true)
        end
    end

    @testset "consolidate_metadata v3 from the store root" begin
        for s in (Zarr.DirectoryStore(mktempdir()), Zarr.DictStore())
            g = zgroup(s, "", ZarrCore.ZarrFormat(3))
            sub = zgroup(g, "sub", attrs = Dict("subatt" => 1))
            zcreate(Int16, sub, "arr", 4, chunks = (2,), compressor = Zarr.NoCompressor())
            cs = Zarr.consolidate_metadata(s, "", ZarrCore.ZarrFormat(3))
            @test collect(keys(cs.cons["metadata"])) == ["sub", "sub/arr"]
            @test cs.cons["metadata"]["sub"]["attributes"] == Dict("subatt" => 1)
            @test cs.cons["metadata"]["sub/arr"]["node_type"] == "array"
        end
    end

    @testset "consolidation does not descend into arrays" begin
        # A node below an array folder is never a real node, so finding it means the walk listed the chunks
        for s in (Zarr.DirectoryStore(mktempdir()), Zarr.DictStore())
            g = zgroup(s, "")
            zcreate(Int16, g, "arr", 4, chunks = (2,))
            s["arr/decoy/.zgroup"] = Vector{UInt8}("{\"zarr_format\": 2}")
            cs = Zarr.consolidate_metadata(s, "")
            @test haskey(cs.cons, "arr/.zarray")
            @test !haskey(cs.cons, "arr/decoy/.zgroup")
        end
        for s in (Zarr.DirectoryStore(mktempdir()), Zarr.DictStore())
            g = zgroup(s, "", ZarrCore.ZarrFormat(3))
            zcreate(Int16, g, "arr", 4, chunks = (2,), compressor = Zarr.NoCompressor())
            s["arr/decoy/zarr.json"] = Vector{UInt8}("{\"zarr_format\": 3, \"node_type\": \"group\"}")
            cs = Zarr.consolidate_metadata(s, "", ZarrCore.ZarrFormat(3))
            @test collect(keys(cs.cons["metadata"])) == ["arr"]
        end
    end

    @testset "consolidate_metadata of a v3 group" begin
        dir = mktempdir()
        g = zgroup(Zarr.DirectoryStore(dir), "", ZarrCore.ZarrFormat(3))
        zcreate(Int16, g, "arr", 4, chunks = (2,), compressor = Zarr.NoCompressor())
        cs = Zarr.consolidate_metadata(g)
        @test cs isa Zarr.ConsolidatedStore
        @test !isfile(joinpath(dir, ".zmetadata"))
        root = JSON.parsefile(joinpath(dir, "zarr.json"))
        @test collect(keys(root["consolidated_metadata"]["metadata"])) == ["arr"]
        g2 = zopen(dir, consolidated = true)
        @test g2["arr"] isa ZArray
    end

    @testset "write protection" begin
        s = Zarr.DictStore()
        g = zgroup(s)
        cs = Zarr.consolidate_metadata(s, "")
        for key in (".zgroup", "arr/.zarray", "arr/.zattrs")
            @test_throws ArgumentError cs[key] = rand(UInt8, 10)
            @test_throws ArgumentError delete!(cs, key)
        end
        # Chunk data writes are allowed
        @test_nowarn (cs["arr/0"] = rand(UInt8, 10))
        @test_nowarn delete!(cs, "arr/0")
    end

    @testset "show" begin
        s = Zarr.DictStore()
        zgroup(s)
        cs = Zarr.consolidate_metadata(s, "")
        shown = sprint(show, cs)
        @test startswith(shown, "Consolidated ")
        @test occursin("Dict", shown)
    end

    @testset "storagesize and getindex delegate to parent" begin
        s = Zarr.DictStore()
        g = zgroup(s)
        a = zcreate(Int, g, "arr", 10, chunks = (5,))
        a .= 1:10
        cs = Zarr.consolidate_metadata(s, "")
        @test Zarr.storagesize(cs, "arr") == Zarr.storagesize(s, "arr")
        @test cs[".zmetadata"] == s.a[".zmetadata"]
    end

    @testset "subkeys delegates to parent" begin
        s = Zarr.DictStore()
        g = zgroup(s)
        zcreate(Int, g, "arr", 4, chunks = (2,))
        cs = Zarr.consolidate_metadata(s, "")
        @test sort(collect(Zarr.subkeys(cs, ""))) == sort(collect(Zarr.subkeys(s, "")))
    end

    @testset "ZarrFormat detection delegates to parent" begin
        s = Zarr.DictStore()
        zgroup(s)
        cs = Zarr.consolidate_metadata(s, "")
        @test ZarrCore.ZarrFormat(cs, "") == ZarrCore.ZarrFormat(s, "")
    end

    @testset "_unconcpath" begin
        s = Zarr.DictStore()
        cs = Zarr.ConsolidatedStore(s, "a/b", Dict{String, Any}())
        @test ZarrCore._unconcpath(cs, "a/b/c/d") == "c/d"
        @test ZarrCore._unconcpath(cs, "a/b") == ""
        @test_throws ErrorException ZarrCore._unconcpath(cs, "x/y")
        # with suffix
        @test ZarrCore._unconcpath(cs, "a/b/c", ".zarray") == "c/.zarray"
    end

    @testset "store_read_strategy and has_configurable_missing_chunks delegate" begin
        s = Zarr.DictStore()
        zgroup(s)
        cs = Zarr.consolidate_metadata(s, "")
        @test Zarr.store_read_strategy(cs) == Zarr.store_read_strategy(s)
        @test ZarrCore.has_configurable_missing_chunks(cs) == ZarrCore.has_configurable_missing_chunks(s)
    end

    @testset "v2 full data round-trip through ConsolidatedStore" begin
        s = Zarr.DictStore()
        g = zgroup(s, attrs = Dict("groupatt" => 5))
        a = zcreate(Int, g, "a1", 10, 20, chunks = (5, 5), attrs = Dict("arratt" => 2.5))
        a .= reshape(1:200, 10, 20)
        cs = Zarr.consolidate_metadata(s, "")
        g2 = zopen(cs)
        @test g2.attrs == Dict("groupatt" => 5)
        @test g2["a1"].attrs == Dict("arratt" => 2.5)
        @test g2["a1"][:, :] == reshape(1:200, 10, 20)
    end

    @testset "resize! through a ConsolidatedStore changes nothing" begin
        # v2
        dir = joinpath(mktempdir(), "v2.zarr")
        g = zgroup(dir)
        a = zcreate(Int, g, "a", 4, 6, chunks = (2, 3), fill_value = 0)
        a[:, :] = reshape(1:24, 4, 6)
        Zarr.consolidate_metadata(g)
        chunkfiles = sort(readdir(joinpath(dir, "a")))
        z = zopen(dir, "w", consolidated = true)["a"]
        @test_throws ArgumentError resize!(z, 2, 6)
        @test_throws ArgumentError resize!(z, 6, 6)
        @test size(z) == (4, 6)
        @test sort(readdir(joinpath(dir, "a"))) == chunkfiles
        @test zopen(dir)["a"][:, :] == reshape(1:24, 4, 6)

        # v3: the array's own zarr.json must not drift from the consolidated copy
        dir = joinpath(mktempdir(), "v3.zarr")
        cp(joinpath(path_v3_julia, "consolidated"), dir)
        name = "1d.chunked.i2"
        before = zopen(dir)[name][:]
        z = zopen(dir, "w", consolidated = true)[name]
        @test_throws ArgumentError resize!(z, length(before) - 2)
        @test_throws ArgumentError resize!(z, length(before) + 4)
        @test size(z) == size(before)
        @test zopen(dir)[name][:] == before
        @test zopen(dir, consolidated = true)[name][:] == before
    end

end
