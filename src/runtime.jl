# Calls `juliac --trim` cannot follow statically: run-time dispatch for the routes trimmed programs leave
# out, stream I/O, and the static call edges and finalizer registration that let it compile code which
# only the runtime calls.

# `f(args...)` dispatched when called. `juliac --trim` neither compiles nor verifies such a call, so the code
# it reaches stays out of trimmed programs, where it raises a `MethodError` for `f` instead (`notcompiled`).
# Constant propagation into it gains nothing, and with an argument inference knows field by field (a freshly
# built encoder, say) it trips an assertion in JET's inference cache.
Base.@constprop :none Base.@nospecializeinfer function runtimecall(f, @nospecialize(args...))
    argv = Vector{Any}(undef, length(args))
    for i in eachindex(argv)
        argv[i] = args[i]
    end
    return GC.@preserve argv ccall(:jl_apply_generic, Any, (Any, Ptr{Any}, UInt32), f, pointer(argv), UInt32(length(argv)))
end

function notcompiled(err, f)
    return err isa MethodError && err.f === f
end

# `f(io, args...)` for the stream types programs mostly read and write (files and in-memory buffers); other
# `IO` types dispatch at run time.
@inline function streamcall(f::F, io::IO, args...) where {F}
    io isa IOStream && return f(io, args...)
    io isa IOBuffer && return f(io, args...)
    return runtimecall(f, io, args...)
end

# A bounded stream can accept only a prefix without throwing. Check the count for both single
# framing bytes and bulk payloads before reporting a successful write.
function sinkwrite(@nospecialize(io::IO), x)
    streamcall(writechecked, io, x)
    return nothing
end

function writechecked(io::IO, x::Union{UInt8,AbstractVector{UInt8}})
    expected = x isa UInt8 ? 1 : length(x)
    written = Base.write(io, x)
    written == expected || throw(Base.IOError("Avro output accepted $written of $expected bytes", 0))
    return nothing
end

# Never true and not foldable. `juliac --trim` compiles a task body or finalizer only through a static call to it.
const TRIM_CALL_EDGE = Ref(false)

# Run `job()` on a thread of the default pool. `Threads.@spawn` would wrap `job` in a closure that the call edge
# cannot reach. `job`'s call method must be `@noinline`, so that the task runs its compiled method.
function spawntask(job::F) where {F}
    TRIM_CALL_EDGE[] && job()
    task = Task(job)
    task.sticky = false
    Threads._spawn_set_thrpool(task, :default)
    schedule(task)
    return task
end

# Run `f(x)` when `x` is collected. `Base.finalizer` takes its function `@nospecialize`, which `juliac --trim`
# cannot resolve, so this registers it with the runtime directly. `f` must be `@noinline`: the runtime calls
# its compiled method, which an inlined call edge would not leave behind.
function addfinalizer(f::F, x) where {F}
    TRIM_CALL_EDGE[] && f(x)
    ccall(:jl_gc_add_finalizer_th, Cvoid, (Ptr{Cvoid}, Any, Any), Core.getptls(), x, f)
    return x
end
