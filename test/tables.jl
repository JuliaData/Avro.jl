import DataAPI

# A column table with a name that is neither a Symbol nor a string.
struct TablesIntName
    a::Vector{Int64}
end
Tables.istable(::Type{TablesIntName}) = true
Tables.columnaccess(::Type{TablesIntName}) = true
Tables.columns(t::TablesIntName) = t
Tables.columnnames(::TablesIntName) = Any[:a, 1]
Tables.getcolumn(t::TablesIntName, ::Symbol) = t.a
Tables.getcolumn(t::TablesIntName, ::Int) = t.a

@testset "Tables integration" begin
    P = Avro.parseschema
    rows = [(a=Int64(i), b="r$i", c=i % 3 == 0 ? missing : i / 2, e=isodd(i) ? "X" : "Y") for i in 1:250]
    s = P("{\"type\":\"record\",\"name\":\"T\",\"namespace\":\"t\",\"fields\":[{\"name\":\"a\",\"type\":\"long\"},{\"name\":\"b\",\"type\":\"string\"},{\"name\":\"c\",\"type\":[\"null\",\"double\"]},{\"name\":\"e\",\"type\":{\"type\":\"enum\",\"name\":\"XY\",\"symbols\":[\"X\",\"Y\"]}}]}")
    function buf()
        return Avro.tobuffer(rows; schema=s, codec=:deflate, block_bytes=128,
                             metadata=Dict("k" => Vector{UInt8}("v")))
    end

    @testset "Table basics, Tables and DataAPI interfaces" begin
        t = Avro.Table(buf())
        @test length(t) == 250
        @test Tables.istable(typeof(t)) && Tables.columnaccess(typeof(t))
        @test Tables.columnnames(t) == [:a, :b, :c, :e]
        ts = Tables.schema(t)
        @test ts isa Tables.Schema{nothing,nothing}                            # stored: nothing in type parameters
        @test collect(ts.names) == [:a, :b, :c, :e]
        @test collect(ts.types) == [Int64, Avro.DataString, Union{Missing,Float64}, Avro.EnumValue]
        @test Tables.getcolumn(t, 1) == 1:250 && Tables.getcolumn(t, :a) isa Vector{Int64}
        @test Tables.getcolumn(t, :b) == ["r$i" for i in 1:250]
        @test t.a === t[:a] === t[1] === Tables.getcolumn(t, :a)
        @test propertynames(t) == Tables.columnnames(t)
        @test_throws ArgumentError t[:unknown]
        @test_throws BoundsError t[0]
        @test isequal(Tables.getcolumn(t, :c), [i % 3 == 0 ? missing : i / 2 for i in 1:250])
        @test Tables.getcolumn(t, :c) isa Vector{Union{Missing,Float64}}
        @test Tables.getcolumn(t, :e) isa Vector{Avro.EnumValue} && String(Tables.getcolumn(t, :e)[1]) == "X"
        @test Avro.schema(t) isa Avro.RecordSchema && Avro.fullname(Avro.schema(t)) == "t.T"
        @test Avro.codec(t) === :deflate && Avro.writerschema(t) === Avro.schema(t)
        @test only(Tables.partitions(t)) === t
        @test DataAPI.metadatasupport(Avro.Table) == (read=true, write=false)
        @test "k" in collect(DataAPI.metadatakeys(t))
        @test DataAPI.metadata(t, "k") == "v"
        @test DataAPI.metadata(t, "k"; style=true) == ("v", :default)
        @test DataAPI.metadata(t, "nope", 42) == 42
        @test_throws KeyError DataAPI.metadata(t, "nope")
        @test occursin("250 rows", sprint(show, t))
        arrio = IOBuffer()
        w = Avro.Writer(arrio, P("\"long\""))
        push!(w, 1)
        close(w)
        seekstart(arrio)
        @test_throws Avro.SchemaError Avro.Table(arrio)
    end
    @testset "column access does not shadow table metadata accessors" begin
        columns = NamedTuple{(:schema, :writerschema, :metadata, :columns, :names, :nrows)}(([1], [2], [3], [4], [5], [6]))
        collision = Avro.Table(Avro.tobuffer(columns))
        for name in keys(columns)
            @test getproperty(collision, name) == columns[name]
            @test collision[name] === getproperty(collision, name)
        end
        @test length(collision) == 1
        @test Avro.schema(collision) isa Avro.RecordSchema
        @test Avro.writerschema(collision) isa Avro.RecordSchema
        @test Avro.metadata(collision) isa AbstractDict
        @test Tables.columntable(collision) == columns
        @test Tables.columntable(Avro.Table(Avro.tobuffer(collision))) == columns
    end
    @testset "Rows partitions and Table agree, including on a block over max_bytes" begin
        data = take!(Avro.tobuffer([(x=Int64(1),)]))
        expected = Tables.columntable(Avro.Table(data))
        Avro.Rows(data) do stream
            @test Tables.columntable(only(Tables.partitions(stream))) == expected
        end
        many = take!(Avro.tobuffer([(x=repeat("a", 64),) for _ in 1:1_000]))   # a first block of about 64 KiB
        bounded = Avro.Limits(max_bytes=1024)
        failure(f) = try
            f()
            nothing
        catch err
            err
        end
        for err in (failure(() -> Avro.Rows(stream -> first(Tables.partitions(stream)), many; limits=bounded)),
                    failure(() -> Avro.Table(many; limits=bounded)))
            @test err isa Avro.LimitError
            if err isa Avro.LimitError
                @test err.limit === :max_bytes && err.value == 1024 && err.observed > 1024
            end
        end
    end
    @testset "Table == columntable(Rows); the three Rows modes" begin
        t = Avro.Table(buf())
        r = Avro.Rows(buf())
        @test Tables.istable(r) && Tables.rowaccess(r) && Tables.rows(r) === r
        ct = Tables.columntable(r)
        close(r)
        @test collect(keys(ct)) == [:a, :b, :c, :e]
        for k in (:a, :b, :c, :e)
            @test isequal(collect(ct[k]), Tables.getcolumn(t, k))
        end
        r2 = Avro.Rows(buf())
        row1, _ = iterate(r2)
        @test row1 isa Avro.Record && row1.a === Int64(1) && Tables.getcolumn(row1, :b) == "r1" && Tables.getcolumn(row1, 2) == "r1"
        @test Tables.columnnames(row1) == [:a, :b, :c, :e]
        @test Avro.schema(row1) == Avro.schema(t) && Avro.fullname(Avro.schema(row1)) == "t.T"
        close(r2)
        rec = Avro.decode(s, Avro.encode(s, rows[1]))
        @test rec isa Tables.AbstractRow && rec.a === Int64(1)
        rt = Avro.Rows(buf(), NamedTuple{(:a, :b, :c, :e),Tuple{Int64,String,Union{Missing,Float64},String}})
        @test !Tables.istable(rt)
        vals = collect(rt)
        close(rt)
        @test length(vals) == 250 && vals[1].a == 1 && vals[1].e == "X" && vals[2].e == "Y"
        rt2 = Avro.Rows(buf(), NamedTuple{(:a,),Tuple{Int64}})
        @test_throws ArgumentError Tables.partitions(rt2)
        @test_throws ArgumentError Tables.columns(rt2)
        close(rt2)
        arrio = IOBuffer()
        w = Avro.Writer(arrio, P("\"long\""))
        push!(w, 1)
        push!(w, 2)
        close(w)
        seekstart(arrio)
        rn = Avro.Rows(arrio)
        @test !Tables.istable(rn)
        @test_throws ArgumentError Tables.columns(rn)
        @test collect(rn) == [1, 2]
        close(rn)
        rp = Avro.Rows(buf())
        pts = collect(Tables.partitions(rp))
        close(rp)
        @test sum(length, pts) == 250 && all(p -> p isa Avro.Table, pts) && length(pts) > 1
        string_schema = P("{\"type\":\"record\",\"name\":\"StringBlocks\",\"fields\":[{\"name\":\"x\",\"type\":\"string\"}]}")
        string_io = IOBuffer()
        string_writer = Avro.Writer(string_io, string_schema)
        string_values = [repeat("a", 1024), repeat("b", 1024), repeat("c", 1024)]
        for x in string_values
            push!(string_writer, (; x))
            flush(string_writer)
        end
        close(string_writer)
        string_data = take!(string_io)
        string_rows = Avro.Rows(string_data)
        string_parts = Avro.Table[]
        partitions = Tables.partitions(string_rows)
        state = false
        for _ in string_values
            part, state = iterate(partitions, state)
            push!(string_parts, part)
        end
        @test iterate(partitions, state) === nothing
        @test [only(Tables.getcolumn(part, :x)) for part in string_parts] == string_values
        close(string_rows)
        string_column_rows = Avro.Rows(string_data)
        string_table = Tables.columns(string_column_rows)
        @test Tables.getcolumn(string_table, :x) == string_values
        close(string_column_rows)
        fixed_tuple_schema = P("""{"type":"record","name":"FixedTupleLimit","fields":[
            {"name":"f","type":{"type":"fixed","name":"FixedTupleLimitValue","size":4}}]}""")
        fixed_tuple_data = take!(Avro.tobuffer([(f=UInt8[1, 2, 3, 4],)];
                                               schema=fixed_tuple_schema, codec=:null))
        FixedTupleRow = @NamedTuple{f::NTuple{4,UInt8}}
        fixed_tuple_rows = Avro.Rows(fixed_tuple_data, FixedTupleRow)
        @test collect(fixed_tuple_rows) == [(f=(0x01, 0x02, 0x03, 0x04),)]
        close(fixed_tuple_rows)
        @test Avro.Rows(rr -> sum(row.a for row in rr), buf()) == sum(1:250)
    end
    @testset "select= projection" begin
        t = Avro.Table(buf())
        full = Tables.columntable(t)
        for sel in ((:e, :a), (:b,), (:a, :b, :c, :e), ())
            pt = Avro.Table(buf(); select=sel)
            @test Tables.columnnames(pt) == collect(sel)
            @test length(pt) == 250
            for k in sel
                @test isequal(Tables.getcolumn(pt, k), full[k])
                @test typeof(Tables.getcolumn(pt, k)) == typeof(full[k])
            end
            ps = Avro.schema(pt)
            @test [f.name for f in ps.fields] == [String(k) for k in sel]
            if !isempty(sel)
                io = IOBuffer()
                Avro.write(io, pt)
                seekstart(io)
                t2 = Avro.Table(io)
                @test Avro.json(Avro.schema(t2)) == Avro.json(ps)               # projected tables round-trip their derived schema
                for k in sel
                    @test isequal(Tables.getcolumn(t2, k), Tables.getcolumn(pt, k))
                end
            end
        end
        @test_throws Avro.SchemaError Avro.Table(buf(); select=(:nope,))
        @test_throws ArgumentError Avro.Table(buf(); select=(:a, :a))
        longselector = repeat("x", 100_000)
        for selector in (longselector, SubString("p" * longselector, 2), Symbol(longselector))
            @test_throws Avro.SchemaError Avro.Table(buf(); select=(selector,))   # no such field
        end
        pr = Avro.Rows(buf(); select=(:e, :a))
        row1, _ = iterate(pr)
        @test Tables.columnnames(row1) == [:e, :a] && row1.a === Int64(1) && String(row1.e) == "X"
        close(pr)
        @test Tables.getcolumn(Avro.Table(buf(); select=(:a,)), :a) == 1:250
    end
    @testset "reader_schema through Table and Rows" begin
        rdr = P("{\"type\":\"record\",\"name\":\"T\",\"namespace\":\"t\",\"fields\":[{\"name\":\"a\",\"type\":\"double\"},{\"name\":\"b\",\"type\":\"string\"},{\"name\":\"z\",\"type\":\"int\",\"default\":7}]}")
        t = Avro.Table(buf(); reader_schema=rdr)
        @test Tables.columnnames(t) == [:a, :b, :z]
        @test Tables.getcolumn(t, :a) isa Vector{Float64} && Tables.getcolumn(t, :a)[3] == 3.0
        @test Tables.getcolumn(t, :z) == fill(Int32(7), 250)
        @test Avro.writerschema(t) !== Avro.schema(t)
        r = Avro.Rows(buf(); reader_schema=rdr)
        row1, _ = iterate(r)
        @test row1.z === Int32(7) && row1.a === 1.0
        close(r)
        t2 = Avro.Table(buf(); reader_schema=rdr, select=(:z, :b))
        @test Tables.columnnames(t2) == [:z, :b] && Tables.getcolumn(t2, :b)[1] == "r1" && Tables.getcolumn(t2, :z)[1] === Int32(7)
    end
    @testset "retained schemas on write; ownership" begin
        io = IOBuffer()
        rsrc = Avro.Rows(buf())
        Avro.write(io, rsrc)
        close(rsrc)
        seekstart(io)
        t2 = Avro.Table(io)
        @test Avro.schema(t2).fields[4].schema isa Avro.EnumSchema             # the named enum survives Rows → write
        @test isequal(Tables.getcolumn(t2, :c), Tables.getcolumn(Avro.Table(buf()), :c))
        arrio = IOBuffer()
        w = Avro.Writer(arrio, P("{\"type\":\"array\",\"items\":\"long\"}"))
        push!(w, [1, 2])
        push!(w, Int64[])
        close(w)
        seekstart(arrio)
        rn = Avro.Rows(arrio)
        out = IOBuffer()
        Avro.write(out, rn)                                                     # non-record rows write datum-wise under the retained schema
        close(rn)
        seekstart(out)
        @test isequal(Avro.Reader(rr -> collect(Avro.eachdatum(rr)), out), Any[[1, 2], Int64[]])
        src = buf()
        mark0 = position(src)
        Avro.Table(src)
        @test isopen(src) && position(src) == mark0                             # the caller's IO is untouched
    end
    @testset "resolved little-endian decimals through tables (legacy fixture)" begin
        leg = joinpath(@__DIR__, "fixtures", "generated", "legacy1x", "avrojl112-null.avro")
        rdr = P("{\"type\":\"record\",\"name\":\"Record_5380612083211919099\",\"fields\":[{\"name\":\"a\",\"type\":\"double\"},{\"name\":\"dec\",\"type\":{\"type\":\"fixed\",\"name\":\"_avrojl1_fixed_1\",\"size\":16,\"logicalType\":\"decimal\",\"precision\":10,\"scale\":2}},{\"name\":\"z\",\"type\":\"int\",\"default\":7}]}")
        t = @test_logs (:warn, r"legacy") match_mode=:any Avro.Table(leg; reader_schema=rdr, legacy=:avrojl1)
        @test Tables.columnnames(t) == [:a, :dec, :z]
        @test Tables.getcolumn(t, :a) == [1.0, 2.0]                              # PromotePlan under the little rewrite
        @test Tables.getcolumn(t, :dec) == [Avro.Decimal(12345, 2), Avro.Decimal(-123, 2)]
        @test Tables.getcolumn(t, :z) == Int32[7, 7]
        rl = Avro.Rows(leg; reader_schema=rdr, legacy=:avrojl1, select=(:dec,))
        got = @test_logs (:warn, r"legacy") match_mode=:any [Tables.getcolumn(row, :dec) for row in rl]
        close(rl)
        @test got == [Avro.Decimal(12345, 2), Avro.Decimal(-123, 2)]
    end
    @testset "Tables.rows of a Table has a column path" begin
        t = Avro.Table(Avro.tobuffer([(a=1, b="x"), (a=2, b="y")]))
        @test isequal(Tables.columntable(Tables.rows(t)), Tables.columntable(t))
    end

    @testset "map and multi-branch union columns" begin
        ms = P("""{"type":"record","name":"MU","fields":[{"name":"m","type":{"type":"map","values":"long"}},
            {"name":"u","type":["long","string"]}]}""")
        mt = Avro.Table(Avro.tobuffer([(m=Dict("k" => 1), u=Avro.UnionValue(1, 2)), (m=Dict{String,Int}(), u="s")]; schema=ms))
        @test collect(Tables.schema(mt).types) == [Dict{String,Int64}, Any]
        @test Tables.getcolumn(mt, :m) == [Dict("k" => 1), Dict{String,Int64}()] && Tables.getcolumn(mt, :m) isa Vector{Dict{String,Int64}}
        @test Tables.getcolumn(mt, :u) == Any[Int64(2), "s"]
    end

    @testset "string columns whose later rows outgrow the first" begin
        strs = Union{Missing,String}[i % 7 == 0 ? missing : repeat("x", i == 1 ? 0 : i % 97) for i in 1:2000]
        for codec in (:null, :zstandard)
            t = Avro.Table(Avro.tobuffer((id=Int32.(1:2000), s=strs); codec=codec))
            @test isequal(Tables.getcolumn(t, :s), strs)
        end
    end

    @testset "wide tables under default limits" begin
        header = [Symbol("x", i) for i in 1:2000]                  # x1, x2, … is not byte order
        src = Tables.table(reshape(collect(1:4000), 2, 2000); header=header)
        t = Avro.Table(Avro.tobuffer(src))
        @test Tables.columnnames(t) == header && Tables.getcolumn(t, :x1999) == [3997, 3998]
        sel = Tuple(reverse(header[1001:2000]))
        p = Avro.Table(Avro.tobuffer(src); select=sel)
        @test collect(Tables.columnnames(p)) == collect(sel) && Tables.getcolumn(p, :x2000) == [3999, 4000]
    end


    @testset "column tables write through aligned rows or by name" begin
        cols = (id=collect(1:5), x=[1.5, missing, 2.5, missing, 3.5], s=["a", "b", missing, "d", "e"])
        back = Tables.columntable(Avro.Table(Avro.tobuffer(cols)))       # columns in schema order
        @test all(isequal(back[k], cols[k]) for k in keys(cols))
        reordered = Avro.parseschema("""{"type":"record","name":"Reordered","fields":[
            {"name":"s","type":["null","string"]},{"name":"id","type":"long"},{"name":"x","type":["null","double"]}]}""")
        byname = Tables.columntable(Avro.Table(Avro.tobuffer(cols; schema=reordered)))  # matched by name
        @test keys(byname) == (:s, :id, :x) && all(isequal(byname[k], cols[k]) for k in keys(cols))
        @test_throws ArgumentError Avro.tobuffer((a=[1, 2], b=[1]))
        repeated = Tables.table(Int64[1 2; 3 4]; header=[:a, :a])           # the first column of a repeated name
        along = Avro.parseschema("""{"type":"record","name":"A","fields":[{"name":"a","type":"long"}]}""")
        @test Avro.Table(Avro.tobuffer(repeated; schema=along)).a == [1, 3]
        @test_throws "columns [Symbol(\"1\")] that record A lacks" Avro.tobuffer(TablesIntName([1, 2]); schema=along)
    end

    @testset "wide and reordered column tables write the same bytes as their rows" begin
        n = 300
        colfor(k) = k % 4 == 0 ? [isodd(i) ? missing : i * k for i in 1:n] :
                    k % 4 == 1 ? ["r$(i)c$k" for i in 1:n] :
                    k % 4 == 2 ? [i / k for i in 1:n] : [isodd(i + k) for i in 1:n]
        cols = NamedTuple{Tuple(Symbol("c", k) for k in 1:40)}(Tuple(colfor(k) for k in 1:40))
        ws = Avro.schema(Tables.schema(cols))
        rs = Avro.RecordSchema("Reversed"; fields=reverse(collect(ws.fields)))
        sync = UInt8.(1:16)
        function rowwise(schema, table)                    # every row through the generic row path
            io = IOBuffer()
            Avro.Writer(io, schema; sync=sync, block_bytes=4096) do w
                for row in Tables.rows(table)
                    push!(w, row)
                end
            end
            return take!(io)
        end
        # A NamedTuple of vectors writes through its row type; another wide table, through one cell per column.
        for src in (cols, Tables.dictcolumntable(cols)), schema in (ws, rs)
            bytes = take!(Avro.tobuffer(src; schema=schema, sync=sync, block_bytes=4096))
            @test bytes == rowwise(schema, cols)
            back = Tables.columntable(Avro.Table(bytes))
            @test all(isequal(back[k], cols[k]) for k in keys(cols))
        end
        bad = merge(cols, (c2=Union{Missing,Float64}[i == 200 ? missing : i / 2 for i in 1:n],))
        failure(f) = try
            f()
            nothing
        catch err
            err
        end
        rowerror = failure(() -> rowwise(ws, bad))
        @test rowerror isa Avro.EncodeError && rowerror.path == "\$.c2"
        for src in (bad, Tables.dictcolumntable(bad))
            err = failure(() -> Avro.tobuffer(src; schema=ws))
            @test err isa Avro.EncodeError && err.msg == rowerror.msg && err.path == rowerror.path
        end
        # rows cost no allocations per cell (no boxed Record per row)
        floats(rows) = NamedTuple{Tuple(Symbol("f", k) for k in 1:50)}(Tuple(collect(1.0:rows) for _ in 1:50))
        f2, f4 = floats(2000), floats(4000)
        for (a, b) in ((f2, f4), (Tables.dictcolumntable(f2), Tables.dictcolumntable(f4)))
            Avro.tobuffer(a)
            @test @allocations(Avro.tobuffer(b)) - @allocations(Avro.tobuffer(a)) < 1_000
        end
    end

    @testset "zero rows, zero columns, empty records" begin
        e0 = Avro.tobuffer(rows[1:0]; schema=s)
        t0 = Avro.Table(e0)
        @test length(t0) == 0 && Tables.columnnames(t0) == [:a, :b, :c, :e] && isempty(Tables.getcolumn(t0, :a))
        er = P("{\"type\":\"record\",\"name\":\"E\",\"fields\":[]}")
        io = IOBuffer()
        w = Avro.Writer(io, er)
        for _ in 1:5
            push!(w, (;))
        end
        close(w)
        seekstart(io)
        te = Avro.Table(io)
        @test length(te) == 5 && isempty(Tables.columnnames(te))
        @test Tables.rowtable(te) == fill((;), 5)
        t00 = Avro.Table(buf(); select=())
        @test length(t00) == 250 && isempty(Tables.columnnames(t00))
        @test Tables.rowtable(t00) == fill((;), 250)
        @test collect(Tables.namedtupleiterator(t00)) == fill((;), 250)
        mktemp() do _, stream
            Avro.write(stream, rows; schema=s)
            seekstart(stream)
            Avro.Rows(stream; select=()) do emptyrows
                @test iterate(emptyrows) !== nothing
                @test Tables.rowtable(emptyrows) == fill((;), length(rows) - 1)
                @test isempty(Tables.rowtable(emptyrows))
            end
        end
    end

    @testset "Rows length via the byte-source pre-scan" begin
        bytes = take!(Avro.tobuffer([(a=Int64(i),) for i in 1:250]; block_bytes=128))
        rl = Avro.Rows(IOBuffer(bytes))
        @test Base.IteratorSize(typeof(rl)) === Base.SizeUnknown()   # the count is the headers' claim
        @test length(rl) == 250
        @test count(Returns(true), rl) == 250                        # the pre-scan count matches iteration
        @test length(rl) == 0
        @test isempty(collect(rl))
        close(rl)
        partial = Avro.Rows(bytes)
        @test first(iterate(partial)).a == 1
        @test length(partial) == 249
        @test [row.a for row in collect(partial)] == collect(2:250)
        @test length(partial) == 0
        close(partial)
        partitioned = Avro.Rows(bytes)
        firstpart, _ = iterate(Tables.partitions(partitioned))
        @test length(partitioned) == 250 - length(firstpart)
        rest = Tables.columns(partitioned)
        @test length(rest) == 250 - length(firstpart)
        @test length(partitioned) == 0
        @test isempty(collect(partitioned))
        close(partitioned)
        p = joinpath(mktempdir(), "rows.avro")
        write(p, bytes)
        rs = Avro.Rows(open(p))                                      # a streamed source stays SizeUnknown
        @test Base.IteratorSize(typeof(rs)) === Base.SizeUnknown()
        @test count(Returns(true), rs) == 250
        close(rs)
        cut = bytes[1:end - 3]                                       # a structural tail: SizeUnknown, error at the block
        rc = Avro.Rows(IOBuffer(cut))
        @test Base.IteratorSize(typeof(rc)) === Base.SizeUnknown()
        @test_throws Avro.DataError collect(rc)
        close(rc)
    end

    @testset "typed tables" begin
        bytes = take!(buf())
        g = Avro.Table(bytes)
        R = @NamedTuple{c::Union{Missing,Float64}, a::Int64, e::String}
        for src in (bytes, IOBuffer(bytes)), nt in (1, 4)
            t = Avro.Table(src isa IOBuffer ? IOBuffer(bytes) : src, R; ntasks=nt)
            @test t isa Avro.Table{R,Tuple{Vector{Union{Missing,Float64}},Vector{Int64},Vector{String}}}
            @test Tables.columnnames(t) == (:c, :a, :e) && length(t) == 250
            @test isequal(t.c, g.c) && t.a == g.a && t.e == g.e
            @test Tables.schema(t) == Tables.Schema((:c, :a, :e), (Union{Missing,Float64}, Int64, String))
        end
        column(t) = t.a
        @test (@inferred column(Avro.Table(bytes, R))) isa Vector{Int64}
        @test Avro.metadata(Avro.Table(bytes, R))["k"] == Vector{UInt8}("v")
        # an evolved file reads as `Avro.Rows(src, T)` reads it
        widened = P("{\"type\":\"record\",\"name\":\"T\",\"namespace\":\"t\",\"fields\":[{\"name\":\"a\",\"type\":\"long\"},{\"name\":\"z\",\"type\":\"long\",\"default\":7}]}")
        @test Avro.Table(bytes, @NamedTuple{z::Int64, a::Int64}; reader_schema=widened).z == fill(7, 250)
        # bounded rows, from bytes and from a stream
        for src in (bytes, IOBuffer(bytes))
            b = Avro.Table(src isa IOBuffer ? IOBuffer(bytes) : src, R; offset=120, limit=17)
            @test b.a == 121:137 && length(b) == 17
        end
        @test length(Avro.Table(bytes, R; offset=300)) == 0 && length(Avro.Table(bytes, R; limit=0)) == 0
        @test_throws ArgumentError Avro.Table(bytes, R; limit=-1)
        @test_throws ArgumentError Avro.Table(bytes, Int)
        @test_throws ArgumentError Avro.Table(bytes, NamedTuple)
        # written back, its schema derives from its columns
        back = Avro.Table(Avro.tobuffer(Avro.Table(bytes, R)))
        @test Tables.columnnames(back) == [:c, :a, :e] && back.a == g.a && back.e == g.e
    end

    @testset "string columns" begin
        long(i) = "row $i " * "x"^(i % 40)
        strs = [(s=long(i), short="s$(i % 9)", n=isodd(i) ? missing : long(i)) for i in 1:60_000]
        ss = P("{\"type\":\"record\",\"name\":\"S\",\"fields\":[{\"name\":\"s\",\"type\":\"string\"},{\"name\":\"short\",\"type\":\"string\"},{\"name\":\"n\",\"type\":[\"null\",\"string\"]}]}")
        bytes = take!(Avro.tobuffer(strs; schema=ss, block_bytes=4096))
        for src in (bytes, IOBuffer(bytes)), nt in (1, 4)                   # more than a megabyte of long strings
            t = Avro.Table(src isa IOBuffer ? IOBuffer(bytes) : src; ntasks=nt)
            @test t.s isa Avro.DataStrings.StringVector{Avro.DataString}
            @test t.n isa Avro.DataStrings.StringVector{Union{Missing,Avro.DataString}}
            @test t.s == [r.s for r in strs] && t.short == [r.short for r in strs] && isequal(t.n, [r.n for r in strs])
            @test length(t.s.buffers) > 2
        end
        @test collect(Tables.schema(Avro.Table(bytes)).types) == [Avro.DataString, Avro.DataString, Union{Missing,Avro.DataString}]
        @test collect(Tables.schema(Avro.Rows(bytes)).types) == [String, String, Union{Missing,String}]   # rows hold Strings
        @test first(Avro.Rows(bytes)).s isa String
        rewritten = take!(Avro.tobuffer(Avro.Table(bytes)))
        @test Avro.Table(rewritten).s == [r.s for r in strs]
        parts = collect(Tables.partitions(Avro.Rows(bytes)))
        @test length(parts) > 1 && reduce(vcat, [collect(p.s) for p in parts]) == [r.s for r in strs]
        # a reader default fills a string column
        extra = P("{\"type\":\"record\",\"name\":\"S\",\"fields\":[{\"name\":\"s\",\"type\":\"string\"},{\"name\":\"d\",\"type\":\"string\",\"default\":\"a default longer than twelve bytes\"}]}")
        defaulted = Avro.Table(bytes; reader_schema=extra).d
        @test defaulted == fill("a default longer than twelve bytes", length(strs))
        @test sum(length, defaulted.buffers) < 1000                       # stored once per decoding task, not per row
        bad = copy(bytes)
        bad[findfirst(==(UInt8('x')), bad)] = 0xff
        @test_throws Avro.DataError Avro.Table(bad)
    end

    @testset "scans equal Tables.scan over the whole table" begin
        bytes = take!(Avro.tobuffer(rows; schema=s, block_bytes=256))
        whole = Avro.Table(bytes)
        col = Tables.col
        scans = [Tables.Scan(limit=10), Tables.Scan(offset=245), Tables.Scan(offset=100, limit=77), Tables.Scan(offset=900),
                 Tables.Scan(limit=0), Tables.Scan(select=(:c, :a), limit=5, offset=3), Tables.Scan(filter=col(:a) > 200),
                 Tables.Scan(select=(:b,), filter=col(:c) > 50.0, limit=7, offset=2), Tables.Scan(select=(:a => :key, :b), filter=Tables.isnull(col(:c))),
                 Tables.Scan(select=(:a, :a => :a2), limit=3), Tables.Scan(select=Tables.Not(:b), offset=249), Tables.Scan(select=(), limit=10),
                 Tables.Scan(filter=Tables.colcmp(==, col(:e), "X") & (col(:a) < 30))]
        for sc in scans, src in (bytes, IOBuffer(bytes)), nt in (1, 4)
            want = Tables.scan(whole, sc)
            t = Avro.Table(src isa IOBuffer ? IOBuffer(bytes) : src; scan=sc, ntasks=nt)
            @test collect(Tables.columnnames(t)) == collect(Tables.columnnames(want))
            @test length(t) == Tables.rowcount(Tables.columns(want))
            for nm in Tables.columnnames(want)
                @test isequal(collect(Tables.getcolumn(t, nm)), collect(Tables.getcolumn(want, nm)))
            end
        end
        @test Avro.Table(bytes; limit=3).a == [1, 2, 3]
        @test Avro.Table(bytes; select=:b, offset=248).b == ["r249", "r250"]
        @test Avro.Table(bytes; filter=Tables.colcmp(==, col(:e), "Y"), limit=2).a == [2, 4]
        @test [f.name for f in Avro.schema(Avro.Table(bytes; scan=Tables.Scan(select=(:a => :key,)))).fields] == ["key"]
        @test_throws ArgumentError Avro.Table(bytes; scan=Tables.Scan(), limit=1)
        @test_throws ArgumentError Avro.Table(bytes; scan=Tables.Scan(select=(:a => Float64,)))
        @test_throws ArgumentError Avro.Table(bytes; scan=Tables.Scan(select=(:a => Symbol("not a name"),)))
        @test_throws Avro.SchemaError Avro.Table(bytes; select=:nope, limit=1)
        @test Avro.Table(bytes; offset=typemax(Int)).a == Int64[] && Avro.Table(bytes; limit=typemax(UInt64)).a == 1:250
        @test_throws ArgumentError Avro.Table(bytes, @NamedTuple{a::Int64}; select=:a)
        # a repeated or renamed field leaves its aliases out, so they cannot collide
        aliased = P("{\"type\":\"record\",\"name\":\"A\",\"fields\":[{\"name\":\"a\",\"type\":\"long\",\"aliases\":[\"olda\"]},{\"name\":\"b\",\"type\":\"long\"}]}")
        ab = take!(Avro.tobuffer([(a=i, b=10i) for i in 1:5]; schema=aliased))
        for sc in (Tables.Scan(select=(:a, :a => :a2)), Tables.Scan(select=(:a, :b => :olda)))
            @test Tables.columntable(Avro.Table(ab; scan=sc)) == Tables.columntable(Tables.scan(Avro.Table(ab), sc))
        end
        @test Avro.schema(Avro.Table(ab; select=:a)).fields[1].aliases == ["olda"]
        # a record that refers back to itself keeps every field once, under its own name
        node = P("{\"type\":\"record\",\"name\":\"N\",\"fields\":[{\"name\":\"a\",\"type\":\"long\"},{\"name\":\"b\",\"type\":\"long\"},{\"name\":\"n\",\"type\":[\"null\",\"N\"]}]}")
        nb = take!(Avro.tobuffer([(a=1, b=2, n=(a=3, b=4, n=missing))]; schema=node))
        for sel in ((:a, :a => :a2, :n), (:a => :x, :b, :n), (:a => :b, :b => :a, :n), (:a, :n))
            @test_throws ArgumentError Avro.Table(nb; scan=Tables.Scan(select=sel))
        end
        @test Tables.columnnames(Avro.Table(nb; scan=Tables.Scan(select=(:n, :b, :a)))) == [:n, :b, :a]
        # a field name holding a NUL byte, read under allow_invalid_names, selects as itself
        zs = P("{\"type\":\"record\",\"name\":\"Z\",\"fields\":[{\"name\":\"axxxxxxb\",\"type\":\"long\"},{\"name\":\"c\",\"type\":\"long\"}]}")
        zb = take!(Avro.tobuffer([(axxxxxxb=1, c=2)]; schema=zs))
        zb[findfirst(codeunits("axxxxxxb"), zb)] = codeunits("a\\u0000b")
        nul = first(Tables.columnnames(Avro.Table(zb; allow_invalid_names=true)))
        @test Avro.Table(zb; allow_invalid_names=true, select=nul)[1] == [1]
        # a zero-column table still has rows for Tables.jl
        @test Tables.rowcount(Avro.Table(bytes; select=())) == 250
        @test Tables.rowcount(Tables.scan(Avro.Table(bytes; select=()), Tables.Scan(limit=3))) == 3
    end

    @testset "scans hold only the rows they keep, and meet only the blocks they read" begin
        many = [(id=Int64(i), s="a string longer than twelve bytes, row $i") for i in 1:20_000]
        ms = P("{\"type\":\"record\",\"name\":\"M\",\"fields\":[{\"name\":\"id\",\"type\":\"long\"},{\"name\":\"s\",\"type\":\"string\"}]}")
        data = take!(Avro.tobuffer(many; schema=ms, block_bytes=1 << 20))
        whole = Base.summarysize(Avro.Table(data))
        @test Base.summarysize(Avro.Table(data; filter=Tables.colcmp(==, Tables.col(:id), 7))) < whole ÷ 100
        @test Base.summarysize(Avro.Table(data; limit=10)) < whole ÷ 100
        # damage blocks the scan does not read: a snappy checksum in the first block, the sync marker after the last
        sn = take!(Avro.tobuffer(many; schema=ms, codec=:snappy, block_bytes=4096))
        entries = Avro.prescanblocks(Avro.Reader(sn)).entries
        first1, last1 = entries[1], entries[end]
        sn[first1.offset + first1.size - 1] ⊻= 0xff
        sn[last1.offset + last1.size] ⊻= 0xff
        skip, stop = first1.count + 3, last1.rowstart - 10
        for src in (() -> sn, () -> IOBuffer(sn)), (label, read) in (("generic", s -> Avro.Table(s; offset=skip, limit=5).id),
                                                                      ("typed", s -> Avro.Table(s, @NamedTuple{id::Int64}; offset=skip, limit=5).id))
            @test read(src()) == skip + 1:skip + 5
        end
        @test Avro.Table(sn; offset=skip, limit=stop - skip).id == skip + 1:stop
        @test Avro.Table(IOBuffer(sn); offset=skip, limit=stop - skip).id == skip + 1:stop
        @test_throws Avro.CodecError Avro.Table(sn)
        @test_throws Avro.CodecError Avro.Table(IOBuffer(sn))
        for src in (sn, IOBuffer(sn))                                 # limit=0 reads nothing
            @test length(Avro.Table(src; limit=0)) == 0
            src isa IOBuffer && seekstart(src)
            @test length(Avro.Table(src, @NamedTuple{id::Int64}; limit=0)) == 0
        end
    end
end
