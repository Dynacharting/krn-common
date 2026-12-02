# bench_atomic_functions: benchmarks/AtomicFunctionsBench.cpp, imported verbatim
# from krn at ca544ec (purity SPEC D17); path mapping: identity.
# Google Benchmark at the engine's own tag (krn CMakeLists.txt).
# Included from the root CMakeLists.txt when KRN_COMMON_BUILD_BENCHMARKS is ON.

include(FetchContent)
FetchContent_Declare(
  googlebenchmark
  GIT_REPOSITORY https://github.com/google/benchmark.git
  GIT_TAG        v1.8.3
)
set(BENCHMARK_ENABLE_TESTING OFF CACHE BOOL "" FORCE)
set(BENCHMARK_ENABLE_GTEST_TESTS OFF CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(googlebenchmark)

add_executable(bench_atomic_functions
  "${PROJECT_SOURCE_DIR}/benchmarks/AtomicFunctionsBench.cpp")
target_link_libraries(bench_atomic_functions PRIVATE
  krn_connector_market krn::krn_engine benchmark::benchmark)

# bench_itch_replay (ENC-1888): the live ITCH path timed over a recorded feed
# replay; no Google Benchmark (it reports a per-run distribution itself).
# Results: benchmarks/results/.
add_executable(bench_itch_replay
  "${PROJECT_SOURCE_DIR}/benchmarks/ItchReplayBench.cpp")
target_link_libraries(bench_itch_replay PRIVATE
  krn_connector_market krn::krn_engine)

set(_kcb_expected
  "${PROJECT_SOURCE_DIR}/benchmarks/AtomicFunctionsBench.cpp"
  "${PROJECT_SOURCE_DIR}/benchmarks/ItchReplayBench.cpp")
file(GLOB _kcb_on_disk LIST_DIRECTORIES false "${PROJECT_SOURCE_DIR}/benchmarks/*.cpp")
list(SORT _kcb_on_disk)
if (NOT _kcb_on_disk STREQUAL _kcb_expected)
  message(FATAL_ERROR
    "krn-common: benchmarks/*.cpp on disk [${_kcb_on_disk}] differs from "
    "[${_kcb_expected}]")
endif()
message(STATUS "krn-common: bench_atomic_functions, bench_itch_replay from benchmarks/")
