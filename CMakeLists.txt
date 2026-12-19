cmake_minimum_required(VERSION 3.16)
project(nkdiff CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

option(NKDIFF_NATIVE "Compile for the build machine's CPU (enables AVX2/AVX-512 auto-vectorization)" ON)
option(NKDIFF_SANITIZE "Build with address and undefined-behaviour sanitizers" OFF)

add_library(nkdiff
  src/types.cpp
  src/hash.cpp
  src/encode.cpp
  src/fingerprint.cpp
  src/cancel.cpp
  src/sink.cpp
  src/diff.cpp)
target_include_directories(nkdiff PUBLIC include)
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

add_executable(nkdiff_bench bench/bench.cpp)
target_link_libraries(nkdiff_bench PRIVATE nkdiff)
target_compile_options(nkdiff_bench PRIVATE -O3 -march=native)
