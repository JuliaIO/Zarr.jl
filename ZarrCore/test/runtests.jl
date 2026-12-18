using ZarrCore
using Test

@testset "Attributes API" begin
    using ZarrCore: zaddattributes!, zdeleteattribute!, zzeros
    z = zzeros(Int, 10, 10)
    @test isempty(z.attrs)
    zaddattributes!(z, Dict("someatt" => 5))
    @test z.attrs["someatt"] == 5
    zaddattributes!(z, Dict("someatt" => 6), replace = true)
    @test z.attrs["someatt"] == 6
    zaddattributes!(z, Dict("someatt" => 7, "newatt" => "new"), replace = false)
    @test z.attrs["someatt"] == 6
    @test z.attrs["newatt"] == "new"
    zdeleteattribute!(z, "someatt")
    @test !haskey(z.attrs, "someatt")

    #DictStore
    s = ZarrCore.DictStore()
    g = zgroup(s, attrs = Dict("groupatt" => 5))
    a = zcreate(Int, g, "a1", 10, 20, chunks = (5, 5), attrs = Dict("arratt" => 2.5))
    zaddattributes!(a, Dict("arratt" => "new", "newatt" => 2))
    zaddattributes!(g, Dict("groupatt" => "new", "newgroupatt" => 2))
    @test a.attrs["arratt"] == 2.5
    @test a.attrs["newatt"] == 2
    @test g.attrs["groupatt"] == 5
    @test g.attrs["newgroupatt"] == 2
    zaddattributes!(a, Dict("arratt" => "new", "newnew" => 4), replace = true)
    @test a.attrs["arratt"] == "new"
    zaddattributes!(g, Dict("groupatt" => "new", "newnew" => 3), replace = true)
    @test g.attrs["groupatt"] == "new"
    p = zopen(s)
    @test p.attrs["groupatt"] == "new"
    @test p.attrs["newgroupatt"] == 2

    zdeleteattribute!(g, "groupatt")
    @test !haskey(g.attrs, "groupatt")
    zdeleteattribute!(a, "arratt")
    pd = zopen(s)
    @test !haskey(pd.attrs, "groupatt")
    @test !haskey(pd["a1"].attrs, "arratt")


    storepath = tempname() * ".zarr"
    s = ZarrCore.DirectoryStore(storepath)
    g = zgroup(s, attrs = Dict("groupatt" => 5))
    a = zcreate(Int, g, "a1", 10, 20, chunks = (5, 5), attrs = Dict("arratt" => 2.5))
    zaddattributes!(a, Dict("arratt" => "new", "newatt" => 2))
    zaddattributes!(g, Dict("groupatt" => "new", "newgroupatt" => 2))
    @test a.attrs["arratt"] == 2.5
    @test a.attrs["newatt"] == 2
    @test g.attrs["groupatt"] == 5
    @test g.attrs["newgroupatt"] == 2
    zaddattributes!(a, Dict("arratt" => "new", "newnew" => 4), replace = true)
    @test a.attrs["arratt"] == "new"
    zaddattributes!(g, Dict("groupatt" => "new", "newnew" => 3), replace = true)
    @test g.attrs["groupatt"] == "new"

    gopen = zopen(storepath)
    @test gopen.attrs["groupatt"] == "new"
    @test gopen.attrs["newgroupatt"] == 2
    gopen["a1"].attrs["arratt"] == "new"
    gopen["a1"].attrs["newatt"] == 2
    @test_throws "Cannot change" zaddattributes!(gopen, Dict("something" => 1))
    @test_throws "Cannot change" zdeleteattribute!(gopen, "something")

    zdeleteattribute!(g, "groupatt")
    zdeleteattribute!(a, "arratt")
    @test !haskey(g.attrs, "groupatt")
    @test !haskey(a.attrs, "arratt")

    gopendel = zopen(storepath)
    @test !haskey(gopendel.attrs, "groupatt")
    @test !haskey(gopendel["a1"].attrs, "arratt")

end

@testset "Consolidate v2 metadata below the store root" begin
    mktempdir() do directory
        store = DirectoryStore(directory)
        group = zgroup(store, "outer/nested.zarr", 2; attrs = Dict("answer" => 42))
        sub = zgroup(group, "sub")
        array = zcreate(Int32, sub, "a", 4; chunks = (2,))
        values = Int32[1, 2, 3, 4]
        array[:] = values

        @testset "Path $(repr(path))" for path in ("outer/nested.zarr", "outer/nested.zarr/")
            ZarrCore.consolidate_metadata(store, path)
            metadata = ZarrCore.JSON.parse(String(store[path, ".zmetadata"]))["metadata"]
            @test Set(keys(metadata)) == Set(
                [
                    ".zgroup", ".zattrs", "sub/.zgroup", "sub/.zattrs",
                    "sub/a/.zarray", "sub/a/.zattrs",
                ]
            )

            reopened = zopen(store; path, consolidated = true)
            @test reopened.attrs["answer"] == 42
            @test reopened["sub"]["a"][:] == values
        end
    end
end
