# Cross-compile for Linux aarch64 from an x86-64 host:
#   cmake -S . -B build-arm64 -DCMAKE_TOOLCHAIN_FILE=cmake/aarch64-linux-gnu.cmake
# Run the results with qemu-aarch64 -L /usr/aarch64-linux-gnu (CMAKE_CROSSCOMPILING_EMULATOR
# below makes ctest do that).
set(CMAKE_SYSTEM_NAME Linux)
set(CMAKE_SYSTEM_PROCESSOR aarch64)
set(CROSS_GCC_VERSION "14" CACHE STRING "suffix of aarch64-linux-gnu-g++-<version>")
set(CMAKE_C_COMPILER aarch64-linux-gnu-gcc-${CROSS_GCC_VERSION})
set(CMAKE_CXX_COMPILER aarch64-linux-gnu-g++-${CROSS_GCC_VERSION})
list(APPEND CMAKE_FIND_ROOT_PATH /usr/aarch64-linux-gnu)  # add your own dependency prefixes with -DCMAKE_FIND_ROOT_PATH=...
set(CMAKE_FIND_ROOT_PATH_MODE_PROGRAM NEVER)
set(CMAKE_FIND_ROOT_PATH_MODE_LIBRARY ONLY)
set(CMAKE_FIND_ROOT_PATH_MODE_INCLUDE ONLY)
set(CMAKE_FIND_ROOT_PATH_MODE_PACKAGE ONLY)
set(CMAKE_CROSSCOMPILING_EMULATOR qemu-aarch64;-L;/usr/aarch64-linux-gnu)
