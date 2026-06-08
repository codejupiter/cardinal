cmake_minimum_required(VERSION 3.16)
project(carde LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

add_compile_options(-Wall -Wextra)

# -DSANITIZE=address|undefined|thread  (used by CI for the safety matrix)
if(SANITIZE)
  add_compile_options(-fsanitize=${SANITIZE} -fno-omit-frame-pointer -g)
  add_link_options(-fsanitize=${SANITIZE})
endif()

include_directories(${CMAKE_CURRENT_SOURCE_DIR}/include)

add_library(carde_core STATIC
  src/compression.cpp
  src/wal.cpp
  src/engine.cpp
  src/shmring.cpp
  src/simd.cpp)

find_package(Threads REQUIRED)

# Daemon
add_executable(carded src/daemon.cpp)
target_link_libraries(carded carde_core Threads::Threads)

# Benchmark
add_executable(carde_bench bench/bench_compression.cpp)
target_link_libraries(carde_bench carde_core)

# Tests
enable_testing()
foreach(t test_compression test_wal test_engine test_shmring test_simd)
  add_executable(${t} tests/${t}.cpp)
  target_include_directories(${t} PRIVATE tests)
  target_link_libraries(${t} carde_core Threads::Threads)
  add_test(NAME ${t} COMMAND ${t})
endforeach()
