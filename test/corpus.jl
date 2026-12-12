using LazyArtifacts

const PARQUET_TESTING_COMMIT = "09f3cdbde45302f0f0c689c950e465e98a9df960"

# CI checks out the pinned repository. A fresh Pkg.test() can use its archive
# without Git, and an explicit local checkout always takes precedence.
const PARQUET_TESTING_DIR = let
    checkout = get(ENV, "PARQUET_TESTING_DIR", joinpath(@__DIR__, "parquet-testing"))
    if haskey(ENV, "PARQUET_TESTING_DIR") || isdir(checkout)
        isdir(checkout) || error("missing parquet-testing checkout at $checkout")
        revision = readchomp(`git -C $checkout rev-parse HEAD`)
        revision == PARQUET_TESTING_COMMIT || error(
            "expected parquet-testing at $PARQUET_TESTING_COMMIT, found $revision in $checkout")
        abspath(checkout)
    else
        joinpath(artifact"parquet_testing", "parquet-testing-$PARQUET_TESTING_COMMIT")
    end
end

corpuspath(parts...) = joinpath(PARQUET_TESTING_DIR, parts...)
