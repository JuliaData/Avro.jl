@testset "1.x deprecation shims" begin
    @test Avro.read !== Base.read

    leg = joinpath(@__DIR__, "fixtures", "generated", "legacy1x", "avrojl112-null.avro")
    t = @test_deprecated Avro.readtable(leg)                              # a real 1.1.2 file, little-endian decimals included
    @test t isa Avro.Table && length(t) == 2
    @test Tables.getcolumn(t, :a) == [1, 2] && Tables.getcolumn(t, :b) == ["x", "yy"]
    @test Tables.getcolumn(t, :dec) == [Avro.Decimal(12345, 2), Avro.Decimal(-123, 2)]
    # A rewrite preserves the synthetic fixed name, but now stores standard big-endian values.
    rewritten = take!(Avro.tobuffer(t))
    modern = Avro.Table(rewritten)
    @test modern.dec == t.dec
    @test (@test_deprecated Avro.readtable(rewritten)).dec == t.dec
    @test Avro.Table(leg; legacy=:avrojl1, reader_schema=Avro.schema(t)).dec == t.dec
    @test Avro.Table(leg; legacy=:avrojl1, reader_schema=Avro.schema(modern)).dec == t.dec
    @test Avro.Table(rewritten; legacy=:avrojl1, reader_schema=Avro.schema(t)).dec == t.dec
    amount = Avro.FixedSchema("Amount", 16; aliases=["_avrojl1_fixed_1"], logical=Avro.DecimalLogical(10, 2))
    aliased = Avro.RecordSchema(Avro.fullname(Avro.schema(t)); fields=[Avro.Field("dec", amount)])
    @test Avro.Table(leg; legacy=:avrojl1, reader_schema=aliased).dec == t.dec
    @test Avro.Table(rewritten; legacy=:avrojl1, reader_schema=aliased).dec == t.dec
    decimal = Avro.parseschema("""{"type":"record","name":"Prices","fields":[
        {"name":"variable","type":{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}},
        {"name":"small","type":{"type":"fixed","name":"Small","size":4,"logicalType":"decimal","precision":9,"scale":2}},
        {"name":"large","type":{"type":"fixed","name":"Large","size":16,"logicalType":"decimal","precision":38,"scale":2}}]}""")
    prices = [Avro.Decimal(12345, 2), Avro.Decimal(-123, 2)]
    priceio = IOBuffer()
    @test_deprecated Avro.writetable(priceio, (variable=prices, small=prices, large=prices); schema=decimal)
    restored = @test_deprecated Avro.readtable(take!(priceio))
    @test restored.variable == restored.small == restored.large == prices
    io = IOBuffer()
    @test_deprecated Avro.writetable(io, [(x=Int64(i),) for i in 1:5]; compress=:zstd)   # :zstd maps
    seekstart(io)
    Avro.Reader(io) do r
        @test Avro.codec(r) === :zstandard
    end
    seekstart(io)
    t2 = @test_deprecated Avro.readtable(io)
    @test Tables.getcolumn(t2, :x) == 1:5                                  # shim round trip
    io2 = IOBuffer()
    @test_deprecated Avro.writetable(io2, [(x=Int64(1),)])                 # no compression → null
    seekstart(io2)
    Avro.Reader(io2) do r
        @test Avro.codec(r) === :null
    end

    bytes = @test_deprecated Avro.write(Int64(-4))
    @test bytes == Avro.encode(Int64(-4))
    limits = Avro.Limits(max_depth=1)
    @test_throws Avro.LimitError Avro.write([[1]]; limits=limits)
    @test_throws Avro.LimitError Avro.write([[1]]; schema=Vector{Vector{Int}}, limits=limits)
    @test_deprecated Avro.read(bytes, Int64) === Int64(-4)
    datum_schema = Avro.parseschema("\"long\"")
    schema_bytes = @test_deprecated Avro.write(Int32(7); schema=datum_schema)
    @test_deprecated Avro.read(IOBuffer(schema_bytes), datum_schema) === Int64(7)
    union_type = Union{Int64,String}
    union_bytes = @test_deprecated Avro.write("legacy"; schema=union_type)
    @test_deprecated Avro.read(union_bytes, union_type) == "legacy"
    e = try
        Avro.write(IOBuffer(), Int64(1))
        nothing
    catch err
        err
    end
    @test e isa ArgumentError
    @test occursin("Avro.encode!", sprint(showerror, e))

    partitioned = Tables.partitioner([[(x=Int64(1),)], [(x=Int64(2),)]])
    partitioned_io = Avro.tobuffer(partitioned)
    @test Tables.getcolumn(Avro.Table(partitioned_io), :x) == [1, 2]

    streamed = joinpath(@__DIR__, "fixtures", "generated", "roots", "long-fastavro-null.avro")
    Avro.Reader(streamed; mmap=false) do reader
        @test Avro.codec(reader) === :null
        @test !isempty(collect(Avro.eachdatum(reader)))
    end
end
