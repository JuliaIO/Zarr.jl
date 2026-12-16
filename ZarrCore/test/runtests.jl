using ZarrCore
using Test

@testset "Attributes API" begin
    using ZarrCore: zaddattributes!, zdeleteattribute!, zzeros
    z = zzeros(Int, 10,10)
    @test isempty(z.attrs)
    zaddattributes!(z, Dict("someatt" => 5))
    @test z.attrs["someatt"] == 5
    zaddattributes!(z, Dict("someatt" => 6), replace=true)
    @test z.attrs["someatt"] == 6
    zaddattributes!(z, Dict("someatt" => 7, "newatt" => "new"), replace=false)
    @test z.attrs["someatt"] == 6
    @test z.attrs["newatt"] == "new"
    zdeleteattribute!(z, "someatt")
    @test !haskey(z.attrs, "someatt")

    #DictStore
    s = ZarrCore.DictStore()
    g = zgroup(s, attrs = Dict("groupatt"=>5))
    a = zcreate(Int, g, "a1", 10, 20, chunks=(5,5), attrs=Dict("arratt"=>2.5))
    zaddattributes!(a, Dict("arratt"=> "new", "newatt" => 2))
    zaddattributes!(g, Dict("groupatt"=>"new", "newgroupatt" => 2))
    @test a.attrs["arratt"] == 2.5
    @test a.attrs["newatt"] == 2
    @test g.attrs["groupatt"] == 5
    @test g.attrs["newgroupatt"] == 2
    zaddattributes!(a, Dict("arratt" => "new", "newnew" => 4), replace=true)
    @test a.attrs["arratt"] == "new"
    zaddattributes!(g, Dict("groupatt" => "new", "newnew" => 3), replace=true)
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
    g = zgroup(s, attrs = Dict("groupatt"=>5))
    a = zcreate(Int, g, "a1", 10, 20, chunks=(5,5), attrs=Dict("arratt"=>2.5))
    zaddattributes!(a, Dict("arratt"=> "new", "newatt" => 2))
    zaddattributes!(g, Dict("groupatt"=>"new", "newgroupatt" => 2))
    @test a.attrs["arratt"] == 2.5
    @test a.attrs["newatt"] == 2
    @test g.attrs["groupatt"] == 5
    @test g.attrs["newgroupatt"] == 2
    zaddattributes!(a, Dict("arratt" => "new", "newnew" => 4), replace=true)
    @test a.attrs["arratt"] == "new"
    zaddattributes!(g, Dict("groupatt" => "new", "newnew" => 3), replace=true)
    @test g.attrs["groupatt"] == "new"

    gopen = zopen(storepath)
    @test gopen.attrs["groupatt"] == "new"
    @test gopen.attrs["newgroupatt"] == 2
    gopen["a1"].attrs["arratt"] == "new"
    gopen["a1"].attrs["newatt"] == 2
    @test_throws ArgumentError "Cannot change" zaddattributes!(gopen, Dict("something"=> 1))
    @test_throws ArgumentError "Cannot change" zdeleteattribute!(gopen, "something")

    zdeleteattribute!(g, "groupatt")
    zdeleteattribute!(a, "arratt")
    @test !haskey(g.attrs, "groupatt")
    @test !haskey(a.attrs, "arratt")

    gopendel = zopen(storepath)
    @test !haskey(gopendel.attrs, "groupatt")
    @test !haskey(gopendel["a1"].attrs, "arratt")

end

@testset "Check Conventions" begin
    using ZarrCore.ZarrConventions
    projconv = ZarrConventions.ZarrProjConvention.projconvention
    attrs = Dict()
    @test ZarrConventions.checkconvention(attrs, projconv) == false
    ZarrConventions.setconvention(attrs, projconv)
    @test ZarrConventions.checkconvention(attrs, projconv)
    attrs2 = deepcopy(attrs)
    ZarrConventions.setconvention(attrs, projconv)
    @test attrs == attrs2
    spatialconv = ZarrConventions.ZarrSpatialConventions.spatialconvention
    @test ZarrConventions.checkconvention(attrs, spatialconv) == false
    ZarrConventions.setconvention(attrs, spatialconv)
    @test ZarrConventions.checkconvention(attrs, spatialconv)
end

@testset "ZarrProjConventions" begin
    using ZarrCore.ZarrConventions.ZarrProjConvention: projconvention, getprojinfo
    using ZarrCore: ZarrConventions
    using ZarrCore.ZarrConventions: setconvention, checkconvention

    z = zzeros(Int, 10,10)
    @test_throws ErrorException getprojinfo(z)
    z = zzeros(Int, 10,10;attrs=Dict("proj:code"=>4326))
    setconvention(z, projconvention)
    projattrs = getprojinfo(z)
    @test projattrs["proj:code"] == 4326
    s = ZarrCore.DictStore()
    g = zgroup(s, attrs = Dict("groupatt"=>5))
    a = zcreate(Int, g, "a1", 10, 20, chunks=(5,5), attrs=Dict("arratt"=>2.5))
    a .= reshape(1:200., 10, 20)
    setconvention(g, projconvention)
    @test checkconvention(g, projconvention)
    @test checkconvention(a, projconvention)
end
end