cmake_minimum_required(VERSION 3.16)
project(fast_compare VERSION 0.1.0 LANGUAGES C CXX)
# Release builds pass -DFASTCMP_VERSION=<tag without the v>; the default is the project version.
set(FASTCMP_VERSION "${PROJECT_VERSION}" CACHE STRING "version string printed by fastcmp version")

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

option(NKDIFF_NATIVE "Compile for the build machine's CPU (AVX2/AVX-512 auto-vectorization); off for portable release builds" OFF)
option(FASTCMP_BUILD_APP "Build the fastcmp command-line tool (needs Arrow C++, yaml-cpp, CLI11, nlohmann-json)" ON)
option(NKDIFF_SANITIZE "Build with address and undefined-behaviour sanitizers" OFF)
option(FASTCMP_BUNDLE_ARROW "install: copy the Arrow libraries from ARROW_LIB_DIR next to fastcmp (lib/) for a self-contained package" OFF)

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
    # pyarrow wheels ship only versioned names (libarrow.so.2000); give the linker full paths.
    file(GLOB _fc_arrow_main "${ARROW_LIB_DIR}/libarrow.so*")
    if(NOT _fc_arrow_main)
      message(FATAL_ERROR "no libarrow.so* in ARROW_LIB_DIR=${ARROW_LIB_DIR}")
    endif()
    set(FASTCMP_ARROW_LIBS)
    # Arrow 21+ moved compute kernels to libarrow_compute; Arrow 20+ builds S3 as libarrow_s3.
    foreach(_lib parquet arrow_compute arrow_s3 arrow)
      file(GLOB _found "${ARROW_LIB_DIR}/lib${_lib}.so" "${ARROW_LIB_DIR}/lib${_lib}.so.[0-9]*")
      list(SORT _found)
      if(_found)
        list(GET _found 0 _first)
        list(APPEND FASTCMP_ARROW_LIBS "${_first}")
      endif()
    endforeach()
    target_link_libraries(fastcmp_arrow INTERFACE ${FASTCMP_ARROW_LIBS})
  else()
    find_package(Arrow CONFIG REQUIRED)
    find_package(Parquet CONFIG REQUIRED)
    add_library(fastcmp_arrow INTERFACE)
    target_link_libraries(fastcmp_arrow INTERFACE Parquet::parquet_shared Arrow::arrow_shared)
    if(Arrow_VERSION VERSION_GREATER_EQUAL 21)
      find_package(ArrowCompute CONFIG REQUIRED)  # Arrow 21+: compute kernels are a separate library
      target_link_libraries(fastcmp_arrow INTERFACE ArrowCompute::arrow_compute_shared)
    endif()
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
  target_compile_definitions(fastcmp PRIVATE FASTCMP_VERSION="${FASTCMP_VERSION}")
  include(GNUInstallDirs)
  install(TARGETS fastcmp RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR})
  if(ARROW_INCLUDE_DIR AND ARROW_LIB_DIR)
    # Run from the build tree against ARROW_LIB_DIR; once installed, look in ../lib first.
    set_target_properties(fastcmp PROPERTIES
      BUILD_RPATH "${ARROW_LIB_DIR}"
      INSTALL_RPATH "$ORIGIN/../${CMAKE_INSTALL_LIBDIR};${ARROW_LIB_DIR}")
    if(FASTCMP_BUNDLE_ARROW)
      set_target_properties(fastcmp PROPERTIES INSTALL_RPATH "$ORIGIN/../${CMAKE_INSTALL_LIBDIR}")
      # Every Arrow library fastcmp loads, directly or through another Arrow library.
      file(GLOB _fc_bundle
        "${ARROW_LIB_DIR}/libarrow.so.[0-9]*" "${ARROW_LIB_DIR}/libarrow_compute.so.[0-9]*"
        "${ARROW_LIB_DIR}/libarrow_s3.so.[0-9]*" "${ARROW_LIB_DIR}/libparquet.so.[0-9]*")
      install(FILES ${_fc_bundle} DESTINATION ${CMAKE_INSTALL_LIBDIR})
    endif()
  endif()
endif()
