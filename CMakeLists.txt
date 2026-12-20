cmake_minimum_required(VERSION 3.16)
project(fast_compare C CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

option(NKDIFF_NATIVE "Compile for the build machine's CPU (AVX2/AVX-512 auto-vectorization); off for portable release builds" OFF)
option(FASTCMP_BUILD_APP "Build the fastcmp command-line tool (needs Arrow C++, yaml-cpp, CLI11, nlohmann-json)" ON)
option(NKDIFF_SANITIZE "Build with address and undefined-behaviour sanitizers" OFF)

add_library(nkdiff
  src/types.cpp
  src/hash.cpp
  src/encode.cpp
  src/fingerprint.cpp
  src/cancel.cpp
  src/sink.cpp
  src/diff.cpp
  src/spill_diff.cpp
  src/keyed_diff.cpp
  src/report.cpp
  third_party/lz4/lz4.c)
target_include_directories(nkdiff PUBLIC include PRIVATE third_party/lz4)
set_source_files_properties(third_party/lz4/lz4.c PROPERTIES COMPILE_OPTIONS "-O3")
target_compile_options(nkdiff PRIVATE -Wall -Wextra -O3)
if(NKDIFF_NATIVE)
  target_compile_options(nkdiff PRIVATE -march=native)
endif()

find_package(Threads REQUIRED)
target_link_libraries(nkdiff PUBLIC Threads::Threads)

if(NKDIFF_SANITIZE)
  target_compile_options(nkdiff PUBLIC -fsanitize=address,undefined -fno-omit-frame-pointer)
  target_link_options(nkdiff PUBLIC -fsanitize=address,undefined)
endif()

enable_testing()
add_executable(nkdiff_tests tests/test_main.cpp)
target_link_libraries(nkdiff_tests PRIVATE nkdiff)
target_compile_options(nkdiff_tests PRIVATE -Wall -Wextra)
add_test(NAME nkdiff_tests COMMAND nkdiff_tests)
add_executable(nkdiff_keyed_tests tests/test_keyed.cpp)
target_link_libraries(nkdiff_keyed_tests PRIVATE nkdiff)
target_compile_options(nkdiff_keyed_tests PRIVATE -Wall -Wextra)
add_test(NAME nkdiff_keyed_tests COMMAND nkdiff_keyed_tests)

add_executable(nkdiff_bench bench/bench.cpp)
target_link_libraries(nkdiff_bench PRIVATE nkdiff)
target_compile_options(nkdiff_bench PRIVATE -O3)

if(FASTCMP_BUILD_APP)
  # Arrow C++: either an installed Arrow (find_package) or a prebuilt tree given by
  # ARROW_INCLUDE_DIR + ARROW_LIB_DIR (e.g. the libraries shipped in a pyarrow wheel,
  # handy for development).
  if(ARROW_INCLUDE_DIR AND ARROW_LIB_DIR)
    add_library(fastcmp_arrow INTERFACE)
    target_include_directories(fastcmp_arrow SYSTEM INTERFACE ${ARROW_INCLUDE_DIR})
    target_link_directories(fastcmp_arrow INTERFACE ${ARROW_LIB_DIR})
    target_link_libraries(fastcmp_arrow INTERFACE parquet arrow_compute arrow)
    # Arrow 20+ builds S3 support as its own library (older releases have it in libarrow).
    if(EXISTS "${ARROW_LIB_DIR}/libarrow_s3.so")
      target_link_libraries(fastcmp_arrow INTERFACE arrow_s3)
    endif()
    target_link_options(fastcmp_arrow INTERFACE "-Wl,-rpath,${ARROW_LIB_DIR}")
  else()
    find_package(Arrow CONFIG REQUIRED)
    find_package(Parquet CONFIG REQUIRED)
    find_package(ArrowCompute CONFIG REQUIRED)
    add_library(fastcmp_arrow INTERFACE)
    target_link_libraries(fastcmp_arrow INTERFACE Parquet::parquet_shared ArrowCompute::arrow_compute_shared Arrow::arrow_shared)
    find_package(ArrowS3 CONFIG QUIET)  # Arrow 20+: S3 support is a separate library
    if(ArrowS3_FOUND)
      target_link_libraries(fastcmp_arrow INTERFACE ArrowS3::arrow_s3_shared)
    endif()
  endif()
  find_package(yaml-cpp REQUIRED)
  find_package(CLI11 CONFIG REQUIRED)
  find_package(nlohmann_json CONFIG REQUIRED)
  add_executable(fastcmp app/main.cpp app/config.cpp app/source.cpp app/align.cpp app/engine.cpp app/storage.cpp app/delta.cpp app/outcol.cpp)
  target_compile_options(fastcmp PRIVATE -Wall -Wextra -O2)
  target_link_libraries(fastcmp PRIVATE nkdiff fastcmp_arrow yaml-cpp::yaml-cpp CLI11::CLI11 nlohmann_json::nlohmann_json)
endif()
