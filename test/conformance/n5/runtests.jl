using Parquet
using Test
include("../../corpus.jl")

@testset "N5 nested conformance" begin
    include("corpus.jl")
    include("model/runtests.jl")
    include("external.jl")
end
