cmake_minimum_required(VERSION 3.14)
project(hisparse_onload LANGUAGES CXX)

# Standalone developer build of the HiSparse onload client library:
#   cmake -S client/hisparse_onload -B client/hisparse_onload/build-cmake && cmake --build client/hisparse_onload/build-cmake
# The repository's top-level CMake does not include this directory yet; `make test` in this directory is the
# verified build. CUDA kernels are built separately by tests/real_env (nvcc -shared).

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release)
endif()
set(HISPARSE_ONLOAD_PROF OFF CACHE BOOL "Compile the profiling scopes of the transfer and queue paths")

file(GLOB SOURCES src/*.cc)
add_library(hisparse_onload SHARED ${SOURCES})
target_include_directories(hisparse_onload PUBLIC include)
target_compile_options(hisparse_onload PRIVATE -Wall -Wextra -fPIC)
target_compile_definitions(hisparse_onload PRIVATE HISPARSE_ONLOAD_USE_GTEST=0)
if(HISPARSE_ONLOAD_PROF)
    target_compile_definitions(hisparse_onload PRIVATE HISPARSE_ONLOAD_PROF)
endif()
find_package(Threads REQUIRED)
target_link_libraries(hisparse_onload PRIVATE Threads::Threads)

include(CTest)
if(BUILD_TESTING)
    file(GLOB TEST_SOURCES tests/*_test.cc tests/main.cc)
    add_executable(onload_tests ${TEST_SOURCES})
    target_include_directories(onload_tests PRIVATE include tests .)
    target_compile_definitions(onload_tests PRIVATE HISPARSE_ONLOAD_USE_GTEST=0)
    target_link_libraries(onload_tests PRIVATE hisparse_onload)
    add_test(NAME onload_tests COMMAND onload_tests)
endif()
