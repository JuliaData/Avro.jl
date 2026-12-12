# Avro

[![Stable](https://img.shields.io/badge/docs-stable-blue.svg)](https://juliadata.github.io/Avro.jl/stable)
[![Dev](https://img.shields.io/badge/docs-dev-blue.svg)](https://juliadata.github.io/Avro.jl/dev)
[![CI](https://github.com/JuliaData/Avro.jl/workflows/CI/badge.svg)](https://github.com/JuliaData/Avro.jl/actions?query=workflow%3ACI)
[![codecov](https://codecov.io/gh/JuliaData/Avro.jl/branch/main/graph/badge.svg)](https://codecov.io/gh/JuliaData/Avro.jl)

A pure-Julia implementation of the [Apache Avro](https://avro.apache.org/docs/current/specification/)
data format: schemas, binary and JSON encodings, schema resolution, sort order, single-object encoding,
and object container files — with a Tables.jl interface, parallel decoding, and input-proportional
resource limits so untrusted files fail predictably instead of exhausting memory.

The package implements the Avro *data format*; Avro RPC is out of scope.

## Installation

Avro.jl 2 requires Julia 1.10 or later and Tables.jl 1.14 or later. For changes from 1.x,
see the [migration guide](https://juliadata.github.io/Avro.jl/stable/migration/).

```julia
using Pkg; Pkg.add("Avro")
```

## Quick start

```julia
using Avro

# Any Tables.jl source (DataFrame, CSV.File, a vector of NamedTuples, …) or a vector of structs
rows = [(id=1, name="alice", score=9.5), (id=2, name="bob", score=7.0)]

# Write an object container file (the schema derives from the source and travels with the data)
Avro.write("data.avro", rows; codec=:zstandard)

# Read it back as a column table (Tables.jl-compatible: DataFrame(t), CSV.write(io, t), …)
t = Avro.Table("data.avro")

# Or stream it row by row with bounded memory
for row in Avro.Rows("data.avro")
    @show row.id, row.name
end

# Datum encoding without a container (schema supplied out of band)
s = Avro.parseschema("""{"type":"record","name":"P","fields":[
    {"name":"id","type":"long"},{"name":"name","type":"string"}]}""")
bytes = Avro.encode(s, (id=1, name="alice"))
value = Avro.decode(s, bytes)
```

## Highlights

* **Broad format support**: every primitive, named and complex type; all Avro 1.12 logical types except
  `big-decimal`, which is preserved as an unknown annotation and deferred; schema evolution
  (`reader_schema=` on `Avro.decode`, `Avro.DatumReader`, `Avro.decodesingle`, `Avro.Table`, and
  `Avro.Rows`; both union-resolution policies); canonical form and fingerprints; the Avro sort order
  (`Avro.compare`/`Avro.comparebytes`); single-object encoding with schema stores and prepared
  readers; schema `references=` for types shared across files; the JSON encoding
  (`Avro.tojson`/`Avro.fromjson`).
* **Object container files**: `Avro.write`/`Avro.Table`/`Avro.Rows`/`Avro.Reader` with the
  `null`, `deflate`, `snappy`, `zstandard` codecs built in and `bzip2`/`xz` as package extensions;
  atomic file replacement on write; `append=true` to add to a file; `Avro.inspect` for diagnosing files.
* **Tables.jl**: `Avro.Table` is a column table (with DataAPI metadata); `Avro.Rows` streams `Avro.Record`s, which are Tables.jl rows; `select=` is projection
  pushdown that skips unselected fields, and `filter=`, `limit=`, `offset=` or a whole `Tables.Scan` decode only
  what the scan keeps; typed decoding into your own structs via StructUtils. Access columns as `table.name` or
  `table[:name]`. `Avro.Table(src, T)` reads typed columns, one per field of `T`, and string columns are compact
  `DataStrings.StringVector`s.
* **Natural values**: maps are `Dict`s, nullable unions are `Union{Missing,T}`, other unions decode to
  the bare branch value, enum values are strings, fixed values are byte vectors, and timestamps are exact
  Durations.jl date-times (`Durations.ZonedTimestamp{P,:UTC}` for instants, `Durations.Timestamp{P}` for
  local times) that round-trip through Arrow.jl 3 natively. Nested records write as Arrow struct columns typed
  by their schema, and `TimeZones.ZonedDateTime` reads and writes as an instant.
* **Parallel decoding**: `Avro.Table(src; ntasks=…)` decodes blocks straight into preallocated columns;
  results and errors match `ntasks=1`.
* **Safety by default**: claimed lengths and counts are checked against the input before allocation,
  each container block's decompressed size is capped, nesting depth and the number of values per input
  byte are bounded, and input is validated as it is decoded. Raise any limit with `Avro.Limits` for
  trusted bulk workloads.
* **Interoperability**: files are round-tripped against the Java (avro-tools 1.12.2) and Python
  (fastavro 1.12.2) implementations in CI, over every codec and every root schema kind.

## Reading Avro.jl 1.x files

Files written by Avro.jl ≤ 1.1.2 have known defects (padded null-codec blocks, the `zstd` codec name,
native-endian decimals, unnamed fixed schemas). Read them with `legacy=:avrojl1` and rewrite them once:

```julia
Avro.write("clean.avro", Avro.Rows("old.avro"; legacy=:avrojl1); codec=:zstandard)
```

`Avro.inspect("old.avro")` reports header and framing issues, including the legacy `zstd` codec name,
and diagnoses legacy null-codec padding. It does not infer decimal byte order. `writetable` and
`readtable` still work as deprecated shims.

## Documentation

The [manual](https://juliadata.github.io/Avro.jl/stable) covers schemas, encodings, container files,
Tables.jl integration, schema evolution, logical types, sort order, single-object encoding,
performance, and the limits/security model.

## Acknowledgements

The test suite vendors fixtures from the [Apache Avro](https://github.com/apache/avro) repository
(`test/fixtures/apache`, Apache License 2.0; see the included `LICENSE` and `NOTICE` files).
