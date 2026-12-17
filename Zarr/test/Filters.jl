using Test
using DateTimes64: DateTime64 # for datetime reinterpret

using Zarr: zencode, zdecode
using Zarr: Fletcher32Filter, FixedScaleOffsetFilter, ShuffleFilter, QuantizeFilter, DeltaFilter
import Zarr: ZarrCore

@testset "Fletcher32Filter" begin
    # These tests are copied exactly from the [`numcodecs`](https://github.com/zarr-developers/numcodecs/) Python package,
    # specifically [this file](https://github.com/zarr-developers/numcodecs/blob/main/numcodecs/tests/test_fletcher32.py).

    bit_data = vcat(
        b"w\x07\x00\x00\x00\x00\x00\x00\x85\xf6\xff\xff\xff\xff\xff\xff",
        b"i\x07\x00\x00\x00\x00\x00\x00\x94\xf6\xff\xff\xff\xff\xff\xff",
        b"\x88\t\x00\x00\x00\x00\x00\x00i\x03\x00\x00\x00\x00\x00\x00",
        b"\x93\xfd\xff\xff\xff\xff\xff\xff\xc3\xfc\xff\xff\xff\xff\xff\xff",
        b"'\x02\x00\x00\x00\x00\x00\x00\xba\xf7\xff\xff\xff\xff\xff\xff",
        b"\xfd%\x86d",
    )
    expected = [1911, -2427, 1897, -2412, 2440, 873, -621, -829, 551, -2118]
    @test reinterpret(Int64, zdecode(bit_data, Fletcher32Filter())) == expected
    @test zencode(expected, Fletcher32Filter()) == bit_data

    for Typ in (UInt8, Int32, Float32, Float64)
        arr = rand(Typ, 100)
        @test reinterpret(Typ, zdecode(zencode(arr, Fletcher32Filter()), Fletcher32Filter())) == arr
    end

    data = rand(100)
    enc = zencode(data, Fletcher32Filter())
    # Corrupt the checksum by modifying a byte (handle overflow safely)
    enc[begin] = UInt8((enc[begin] + 1) % 256)
    @test_throws "Checksum mismatch in Fletcher32 decoding" zdecode(enc, Fletcher32Filter())
end

@testset "FixedScaleOffsetFilter" begin
    arrays = [
        LinRange{Float64}(1000, 1001, 1000),
        randn(1000) .+ 1000,
        reshape(LinRange{Float64}(1000, 1001, 1000), (100, 10)),
        reshape(LinRange{Float64}(1000, 1001, 1000), (10, 10, 10)),
    ]

    codecs = [
        FixedScaleOffsetFilter(offset = 1000, scale = 1, T = Float64, Tenc = Int8),
        FixedScaleOffsetFilter(offset = 1000, scale = 10^2, T = Float64, Tenc = Int16),
        FixedScaleOffsetFilter(offset = 1000, scale = 10^6, T = Float64, Tenc = Int32),
        FixedScaleOffsetFilter(offset = 1000, scale = 10^12, T = Float64, Tenc = Int64),
        FixedScaleOffsetFilter(offset = 1000, scale = 10^12, T = Float64),
    ]

    for array in arrays
        for codec in codecs
            encoded = Zarr.zencode(array, codec)
            decoded = Zarr.zdecode(encoded, codec)
            decimal = round(log10(codec.scale))
            @test decoded ≈ array rtol = 1.5 * 10^(-decimal)
        end
    end
end

@testset "ShuffleFilter" begin
    using DateTimes64: DateTime64

    codecs = [
        ShuffleFilter(),
        ShuffleFilter(elementsize = 0),
        ShuffleFilter(elementsize = 4),
        ShuffleFilter(elementsize = 8),
    ]

    arrays = [
        Int32.(collect(1:1000)),                                                        # equivalent to np.arange(1000, dtype='i4')
        LinRange(1000, 1001, 1000),                                                     # equivalent to np.linspace(1000, 1001, 1000, dtype='f8')
        reshape(randn(1000) .* 1 .+ 1000, (100, 10)),                                   # equivalent to np.random.normal(loc=1000, scale=1, size=(100, 10))
        reshape(rand(Bool, 1000), (10, 100)),                                           # equivalent to np.random.randint(0, 2, size=1000, dtype=bool).reshape(100, 10, order='F')
        reshape(rand(ZarrCore.MaxLengthString{3, UInt8}["a", "bb", "ccc"], 1000), (10, 10, 10)), # equivalent to np.random.choice([b'a', b'bb', b'ccc'], size=1000).reshape(10, 10, 10)
        reinterpret(DateTime64{Dates.Nanosecond}, rand(UInt64(0):(UInt64(2^60) - 1), 1000)), # equivalent to np.random.randint(0, 2**60, size=1000, dtype='u8').view('M8[ns]')
        Nanosecond.(rand(UInt64(0):UInt64(2^60 - 1), 1000)),                              # equivalent to np.random.randint(0, 2**60, size=1000, dtype='u8').view('m8[ns]')
        reinterpret(DateTime64{Dates.Minute}, rand(UInt64(0):UInt64(2^25 - 1), 1000)),    # equivalent to np.random.randint(0, 2**25, size=1000, dtype='u8').view('M8[m]')
        Minute.(rand(UInt64(0):UInt64(2^25 - 1), 1000)),                                  # equivalent to np.random.randint(0, 2**25, size=1000, dtype='u8').view('m8[m]')
        reinterpret(DateTime64{Dates.Nanosecond}, rand(Int64(-(2^63)):Int64(-(2^63) + 20), 1000)),    # equivalent to np.random.randint(-(2**63), -(2**63) + 20, size=1000, dtype='i8').view('M8[ns]')
        Nanosecond.(rand(Int64(-(2^63)):Int64(-(2^63) + 20), 1000)),                      # equivalent to np.random.randint(-(2**63), -(2**63) + 20, size=1000, dtype='i8').view('m8[ns]')
        reinterpret(DateTime64{Dates.Minute}, rand(Int64(-(2^63)):Int64(-(2^63) + 20), 1000)),    # equivalent to np.random.randint(-(2**63), -(2**63) + 20, size=1000, dtype='i8').view('M8[m]')
        Minute.(rand(Int64(-(2^63)):Int64(-(2^63) + 20), 1000)),                          # equivalent to np.random.randint(-(2**63), -(2**63) + 20, size=1000, dtype='i8').view('m8[m]')
    ]

    for codec in codecs
        for array in arrays
            encoded = Zarr.zencode(array, codec)
            decoded = reshape(reinterpret(eltype(array), Zarr.zdecode(encoded, codec)), size(array))
            @test decoded == array
        end
    end
end


@testset "QuantizeFilter" begin

    codecs = [
        QuantizeFilter{Float64, Float16}(digits = -1),
        QuantizeFilter{Float64, Float16}(digits = 0),
        QuantizeFilter{Float64, Float16}(digits = 1),
        QuantizeFilter{Float64, Float32}(digits = 5),
        QuantizeFilter{Float64, Float64}(digits = 12),
    ]

    arrays = [
        LinRange(100, 200, 1000),                         # np.linspace(100, 200, 1000, dtype='<f8')
        randn(1000) .+ 0,                                 # np.random.normal(loc=0, scale=1, size=1000).astype('<f8')
        reshape(LinRange(100, 200, 1000), (100, 10)),     # np.linspace(100, 200, 1000, dtype='<f8').reshape(100, 10)
        permutedims(reshape(LinRange(100, 200, 1000), (10, 100))),  # np.linspace(100, 200, 1000, dtype='<f8').reshape(100, 10, order='F')
        reshape(LinRange(100, 200, 1000), (10, 10, 10)),  # np.linspace(100, 200, 1000, dtype='<f8').reshape(10, 10, 10)
    ]

    # No need to test encoding accuracy - decoding is a no op.

    @testset "Decode is a no-op" begin
        for codec in codecs
            @testset "$(codec.digits) digits" begin
                for array in arrays
                    encoded = Zarr.zencode(array, codec)
                    decoded = Zarr.zdecode(encoded, codec)
                    @test decoded === encoded
                end
            end
        end
    end
end

@testset "DeltaFilter" begin

    arrays = [
        Int32.(collect(0:999)),  # np.arange(1000, dtype='<i4')
        Float32.(reshape(LinRange(1000, 1001, 1000), (100, 10))),  # np.linspace(1000, 1001, 1000, dtype='<f4').reshape(100, 10)
        Float64.(reshape(randn(1000) .* 1 .+ 1000, (10, 10, 10))),  # np.random.normal(loc=1000, scale=1, size=(10, 10, 10)).astype('<f8')
        permutedims(reshape(rand(UInt16, 1000) .% 200, (100, 10))),  # np.random.randint(0, 200, size=1000, dtype='u2').astype('<u2').reshape(100, 10, order='F')
        Int8[-128, 127],
    ]

    for array in arrays
        encoded = Zarr.zencode(array, DeltaFilter{eltype(array)}())
        decoded = reshape(reinterpret(eltype(array), Zarr.zdecode(encoded, DeltaFilter{eltype(array)}())), size(array))
        @test decoded == array
    end

    @testset "integer wraparound" begin
        for T in (Int8, UInt8, Int16, UInt16, Int32, UInt32, Int64, UInt64, Int128, UInt128)
            array = T[typemin(T), typemax(T), typemin(T), zero(T)]
            filter = DeltaFilter{T}()
            @test Zarr.zdecode(Zarr.zencode(array, filter), filter) == array
        end
    end

    @testset "integer wraparound through stored chunks" begin
        array = Int8[typemin(Int8), typemax(Int8), typemin(Int8), zero(Int8)]
        z = zcreate(
            Int8, Zarr.DictStore(), length(array);
            chunks = (2,), compressor = Zarr.NoCompressor(), filters = (DeltaFilter{Int8}(),)
        )
        z[:] = array
        @test z[:] == array
    end

    @testset "first value and empty decoding" begin
        for T in (Float16, Float32, Float64)
            filter = DeltaFilter{T}()
            @test isequal(Zarr.zdecode(Zarr.zencode(T[-0.0], filter), filter), T[-0.0])
            @test Zarr.zdecode(T[], filter) == T[]
        end
    end

    @testset "DeltaFilter with different dtypes" begin
        dtype = Int64
        astype = Int32
        codec = Zarr.DeltaFilter{dtype, astype}()
        arr = collect(Int64, 10:19)
        expect = Int32[10; fill(1, 9)]
        actual = Zarr.zencode(arr, codec)
        @test Int64.(expect) == Int64.(actual)
        @test eltype(actual) == astype
        @test Zarr.zdecode(actual, codec) == arr
        boundary = Int64[typemax(Int32) - 1, typemax(Int32), Int64(typemax(Int32)) + 1]
        @test Zarr.zdecode(Zarr.zencode(boundary, codec), codec) == boundary
    end
end

@testset "Array round trip through a bytes-to-bytes filter" begin
    # `shuffle` and `fletcher32` have `desttype` `UInt8`, so decoding a chunk
    # yields its bytes rather than its elements. Exercising them only through
    # `zencode`/`zdecode` cannot catch a failure to reinterpret those bytes
    # back to a wider element type, so go through a real array here.
    for T in (UInt8, Int32, Int64, Float32, Float64)
        @testset "$T" begin
            data = T[1:10;]

            for (name, filters) in (
                    "shuffle" => (ShuffleFilter(sizeof(T)),),
                    "fletcher32" => (Fletcher32Filter(),),
                    "shuffle then fletcher32" => (ShuffleFilter(sizeof(T)), Fletcher32Filter()),
                )
                @testset "$name" begin
                    z = zcreate(
                        T, Zarr.DictStore(), length(data);
                        chunks = (length(data),), compressor = Zarr.NoCompressor(),
                        filters = filters,
                    )
                    z[:] = data
                    @test z[:] == data
                end
            end
        end
    end
end
