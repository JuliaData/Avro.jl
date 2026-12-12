# Migration from 1.x

Avro.jl 2.0 requires Julia 1.10 or later and Tables.jl 1.14 or later. `Avro.readtable`,
`Avro.writetable`, `Avro.read`, and `Avro.write(x)` keep working as deprecated shims until 3.0.

## Tables API

| 1.x | 2.0 |
|---|---|
| `Avro.writetable("f.avro", tbl; compress=:zstd)` | `Avro.write("f.avro", tbl; codec=:zstandard)` |
| `Avro.readtable("f.avro")` | `Avro.Table("f.avro")` (columns; add `legacy=:avrojl1` for 1.x-written files — the shim does) |
| — | `Avro.Rows("f.avro")` for streaming |

`readtable` returned lazily materialised records; `Avro.Table` returns plain columns. Wrap with
`Tables.rows`/`DataFrame` as needed.

## Datum API

| 1.x | 2.0 |
|---|---|
| `Avro.write(x)` / `Avro.write(io, x)` (datum) | `Avro.encode(x)` / `Avro.encode!(io, s, x)` |
| `Avro.read(buf, T)` | `Avro.DatumReader(Avro.schema(T), T)(buf)` or `Avro.decode(s, buf)` |
| `Avro.schematype(T)` | `Avro.schema(T)` |
| `Avro.parseschema("schema.avsc")` | `open(Avro.parseschema, "schema.avsc")` |

`Avro.parseschema` takes JSON text, a byte vector or an open stream. A string is always schema JSON.
`Avro.write(dst, x)` writes a container file from a Tables.jl source or a collection of datums, such as a
vector of structs.

## Optional packages

Avro.jl works without Arrow. To use both packages together, install Arrow.jl 3 and ArrowTypes 2.4
or a compatible later version. Arrow.jl 2 drops the scale of decimals inside records, even with
ArrowTypes 2.4. Keep projects that still need Arrow.jl 2 on Avro.jl 1.x.

To enable bzip2 and xz compression, load `CodecBzip2` and `CodecXz`, respectively.

## Value model changes

* Enums decode as `Avro.EnumValue`, a string (was `Avro.Enum{names}`), fixed as `Avro.Fixed`, a byte vector, nested records as
  `Avro.Record` (was `Avro.Record{names,T,N}`; now a `Tables.AbstractRow`), maps as `Dict{String,V}`.
  Values of unions other than `["null", T]` decode to the bare value of the branch that was written.
  Positions are 1-based; `Avro.ordinal` is the wire index.
* Timestamps decode as exact Durations.jl values: `Avro.Timestamp{P}` (`Durations.ZonedTimestamp{P,:UTC}`)
  for `timestamp-*` and `Avro.LocalTimestamp{P}` (`Durations.Timestamp{P}`) for `local-timestamp-*`;
  `DateTime(x)` is an explicit, range-checked conversion (or decode typed with a `DateTime` field).
* `Avro.Decimal` is an alias for `DataDecimals.DecimalValue{Int128}`. It carries its scale at runtime
  and reads big-endian per the specification (1.x wrote native-endian; see below). `Avro.Duration`
  fields are `UInt32`.
* Customisation moved from StructTypes to StructUtils (field tags: `&(avro=(name="…", default=…),)`).

## Behaviour changes

* Every value is validated as it is decoded; unselected fields are skipped by their recorded size.
* Tables sources without a `Tables.schema` derive their schema from the values they hold.
* Julia-derived names that are invalid Avro names are errors (1.x silently emitted them).
* Every operation runs under a few input-proportional resource limits; see
  [Limits and security](manual/limits-and-security.md).

## Files written by Avro.jl ≤ 1.1.2

1.x wrote files with defects the strict reader rejects: null-codec blocks padded with garbage bytes,
the non-standard codec name `zstd`, unnamed fixed schemas, and `decimal` values written
**native-endian** as fixed-16. `Avro.inspect(file)` reports header and framing issues, including the
codec name, and diagnoses null-codec padding; it cannot infer decimal byte order. Read such files with `legacy=:avrojl1`, which tolerates
all four defects:

```julia
t = Avro.Table("old.avro"; legacy=:avrojl1)
```

and rewrite once to clean 2.0 output:

```julia
Avro.write("clean.avro", Avro.Rows("old.avro"; legacy=:avrojl1); codec=:zstandard)
```

In legacy mode, only unnamed fixed-16 decimals use little-endian byte order. Named fixed decimals
and bytes decimals use standard big-endian byte order, including when `Avro.readtable` reads a
file rewritten by 2.0.

## Shared values

The writer accepts `DataDecimals.AbstractDecimal` values with an explicit decimal
schema. Fixed-scale decimal types can also infer their precision and scale.
`Avro.WideDecimal` remains the arbitrary-precision fallback for large schemas.

The writer accepts `Durations.Duration` for the duration logical type when all
components are nonnegative, the time component is an exact number of milliseconds,
and all three wire fields fit UInt32. `Avro.Duration` preserves the full unsigned
wire range on reads. `Durations.Duration(x::Avro.Duration)` checks the narrower
signed month/day range.
