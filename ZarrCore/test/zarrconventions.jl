

@testset "ZarrProjConventions" begin

    using ZarrCore.ZarrConventions.ZarrProjConvention: projconvention, getprojinfo
    using ZarrCore: ZarrConventions
    using ZarrCore.ZarrConventions: setconvention, checkconvention

    z = zzeros(Int, 10,10)
    @test_throws ErrorException getprojinfo(z)
    z = zzeros(Int, 10,10;attrs=Dict("proj:code"=> "EPSG:4326"))
    setconvention(z, projconvention)
    projattrs = getprojinfo(z)
    @test projattrs["proj:code"] == "EPSG:4326"
    s = ZarrCore.DictStore()
    g = zgroup(s, attrs = Dict("groupatt"=>5))
    a = zcreate(Int, g, "a1", 10, 20, chunks=(5,5), attrs=Dict("arratt"=>2.5))
    a .= reshape(1:200., 10, 20)
    setconvention(g, projconvention)
    @test checkconvention(g, projconvention)
    @test checkconvention(a, projconvention)
    zaddattributes!(g, Dict("proj:code"=> "EPSG:1234", "proj:wkt2"=>"broken wkt2"))
    projgroup = getprojinfo(g)
    projarr = getprojinfo(a)
    @test projgroup["proj:code"] == "EPSG:1234"
    @test projarr["proj:code"] == "EPSG:1234"
    @test projarr["proj:wkt2"] == "broken wkt2"
    zaddattributes!(a, Dict("proj:code"=> "EPSG:32210"))
    projarr_2 = getprojinfo(a)
    @test projarr_2["proj:code"] == "EPSG:32210"
    @test !haskey(projarr_2, "proj:wkt2")
end