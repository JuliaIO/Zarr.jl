using ZarrCore
using Test

@testset "addattributes" begin
    using ZarrCore: addzattributes!, zparent, zzeros
    z = zzeros(Int, 10,10)
    @test isempty(z.attrs)
    addzattributes!(z, Dict("someatt" => 5))
    @test z.attrs["someatt"] == 5

    #DictStore
    s = ZarrCore.DictStore()
    g = zgroup(s, attrs = Dict("groupatt"=>5))
    a = zcreate(Int, g, "a1", 10, 20, chunks=(5,5), attrs=Dict("arratt"=>2.5))
    addzattributes!(a, Dict("arratt"=> "new", "newatt" => 2))
    addzattributes!(g, Dict("groupatt"=>"new", "newgroupatt" => 2))
    @test a.attrs["arratt"] == "new"
    @test a.attrs["newatt"] == 2
    @test g.attrs["groupatt"] == "new"
    @test g.attrs["newgroupatt"] == 2
    p = zparent(a)
    @test p.attrs["groupatt"] == "new"
    @test p.attrs["newgroupatt"] == 2

    storepath = tempname() * ".zarr"
    s = ZarrCore.DirectoryStore(storepath)
    g = zgroup(s, attrs = Dict("groupatt"=>5))
    a = zcreate(Int, g, "a1", 10, 20, chunks=(5,5), attrs=Dict("arratt"=>2.5))
    addzattributes!(a, Dict("arratt"=> "new", "newatt" => 2))
    addzattributes!(g, Dict("groupatt"=>"new", "newgroupatt" => 2))
    @test a.attrs["arratt"] == "new"
    @test a.attrs["newatt"] == 2
    @test g.attrs["groupatt"] == "new"
    @test g.attrs["newgroupatt"] == 2
    p = zparent(a)
    @test p.attrs["groupatt"] == "new"
    @test p.attrs["newgroupatt"] == 2
    gopen = zopen(storepath)
    @test gopen.attrs["groupatt"] == "new"
    @test gopen.attrs["newgroupatt"] == 2
    gopen["a1"].attrs["arratt"] == "new"
    gopen["a1"].attrs["newatt"] == 2
    @test_throws ArgumentError "Cannot change" addzattributes!(gopen, Dict("something"=> 1))
end