cmake_minimum_required(VERSION 3.18)
project(keel LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
add_compile_options(-Wall -Wextra -Wpedantic)

include(CTest)

find_package(Protobuf REQUIRED)
find_package(gRPC CONFIG REQUIRED)

find_path(HIREDIS_INCLUDE_DIR hiredis/hiredis.h)
find_library(HIREDIS_LIBRARY hiredis)

if(NOT HIREDIS_INCLUDE_DIR OR NOT HIREDIS_LIBRARY)
  message(FATAL_ERROR "hiredis was not found. Install libhiredis-dev.")
endif()

set(PROTO_FILE ${CMAKE_CURRENT_SOURCE_DIR}/proto/keel.proto)
set(GENERATED_DIR ${CMAKE_CURRENT_BINARY_DIR}/generated)
file(MAKE_DIRECTORY ${GENERATED_DIR})

find_program(PROTOC protoc REQUIRED)
find_program(GRPC_CPP_PLUGIN grpc_cpp_plugin REQUIRED)

add_custom_command(
  OUTPUT
    ${GENERATED_DIR}/keel.pb.cc
    ${GENERATED_DIR}/keel.pb.h
    ${GENERATED_DIR}/keel.grpc.pb.cc
    ${GENERATED_DIR}/keel.grpc.pb.h
  COMMAND ${PROTOC}
  ARGS
    --proto_path=${CMAKE_CURRENT_SOURCE_DIR}/proto
    --cpp_out=${GENERATED_DIR}
    --grpc_out=${GENERATED_DIR}
    --plugin=protoc-gen-grpc=${GRPC_CPP_PLUGIN}
    ${PROTO_FILE}
  DEPENDS ${PROTO_FILE}
)

add_library(keel_proto
  ${GENERATED_DIR}/keel.pb.cc
  ${GENERATED_DIR}/keel.grpc.pb.cc
)

target_include_directories(keel_proto PUBLIC ${GENERATED_DIR})
target_link_libraries(keel_proto PUBLIC gRPC::grpc++ protobuf::libprotobuf)

add_library(keel_core
  src/redis_store.cpp
  src/task_print.cpp
  src/metrics.cpp
)

target_include_directories(keel_core PUBLIC include ${HIREDIS_INCLUDE_DIR})
target_link_libraries(keel_core PUBLIC ${HIREDIS_LIBRARY} keel_proto)

add_executable(keel_server src/server.cpp)
target_link_libraries(keel_server PRIVATE keel_core)

add_executable(keel_worker src/worker.cpp)
target_link_libraries(keel_worker PRIVATE keel_core)

add_executable(keel_client src/client.cpp)
target_link_libraries(keel_client PRIVATE keel_core)

add_executable(keel_bench src/bench.cpp)
target_link_libraries(keel_bench PRIVATE keel_proto)

if(BUILD_TESTING)
  add_executable(scheduler_policy_test tests/scheduler_policy_test.cpp)
  target_include_directories(scheduler_policy_test PRIVATE include)
  add_test(NAME scheduler_policy_test COMMAND scheduler_policy_test)

  # Needs a Redis on KEEL_TEST_REDIS_PORT (default 6399); skipped otherwise.
  add_executable(store_test tests/store_test.cpp)
  target_link_libraries(store_test PRIVATE keel_core)
  add_test(NAME store_test COMMAND store_test)
  set_tests_properties(store_test PROPERTIES SKIP_RETURN_CODE 77)
endif()
