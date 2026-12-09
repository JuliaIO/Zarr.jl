using ZarrCore
using Test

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
    attrs = Dict()
    ZarrConventions.setconvention(attrs, projconvention)

    z = zzeros(Int, 10,10;attrs)
    @test_throws ErrorException getprojinfo(z)
    attrs["proj:code"] = 4326
    projattrs = getprojinfo(z)
    @test projattrs["proj:code"] == 4326
    s = ZarrCore.DictStore()
    g = zgroup(s, attrs = Dict("groupatt"=>5))
    a = zcreate(Int, g, "a1", 10, 20, chunks=(5,5), attrs=Dict("arratt"=>2.5))
    a .= reshape(1:200., 10, 20)
    ZarrConventions.setconvention(g, projconvention)
end