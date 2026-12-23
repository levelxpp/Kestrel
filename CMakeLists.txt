cmake_minimum_required(VERSION 3.16)
project(kestrel LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

add_compile_options(-Wall -Wextra -Wpedantic)

find_package(Threads REQUIRED)

add_library(kestrel
  src/crc32.cpp
  src/protocol.cpp
  src/record_codec.cpp
  src/net.cpp
  src/segment.cpp
  src/partition.cpp
  src/log_manager.cpp
  src/offset_store.cpp
  src/server.cpp
  src/broker.cpp
  src/cluster.cpp
  src/client.cpp
)
target_include_directories(kestrel PUBLIC include)
target_link_libraries(kestrel PUBLIC Threads::Threads)

foreach(tool broker produce consume bench failover)
  add_executable(kestrel_${tool} tools/kestrel_${tool}.cpp)
  target_link_libraries(kestrel_${tool} PRIVATE kestrel)
  set_target_properties(kestrel_${tool} PROPERTIES OUTPUT_NAME kestrel-${tool})
endforeach()

enable_testing()
add_executable(kestrel_tests
  tests/test_main.cpp
  tests/test_protocol.cpp
  tests/test_storage.cpp
  tests/test_e2e.cpp
  tests/test_features.cpp
  tests/test_cluster.cpp
)
target_link_libraries(kestrel_tests PRIVATE kestrel)
add_test(NAME kestrel_tests COMMAND kestrel_tests)
