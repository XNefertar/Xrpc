add_definitions(-DTHREADED)

set(XRPC_GENERATED_DIR ${CMAKE_CURRENT_BINARY_DIR}/generated)
set(XRPC_GENERATED_PROTO_DIR ${XRPC_GENERATED_DIR}/xrpc/protocol)
file(MAKE_DIRECTORY ${XRPC_GENERATED_PROTO_DIR})

set(XRPC_PROTO_SRC_DIR ${CMAKE_CURRENT_SOURCE_DIR}/protocol)
set(XRPC_PROTO_GENERATED_SRCS
    ${XRPC_GENERATED_PROTO_DIR}/rpc_header.pb.cc
    ${XRPC_GENERATED_PROTO_DIR}/xrpc_protocol.pb.cc
)
set(XRPC_PROTO_GENERATED_HDRS
    ${XRPC_GENERATED_PROTO_DIR}/rpc_header.pb.h
    ${XRPC_GENERATED_PROTO_DIR}/xrpc_protocol.pb.h
)

add_custom_command(
    OUTPUT ${XRPC_PROTO_GENERATED_SRCS} ${XRPC_PROTO_GENERATED_HDRS}
    COMMAND ${CMAKE_COMMAND} -E make_directory ${XRPC_GENERATED_PROTO_DIR}
    COMMAND ${Protobuf_PROTOC_EXECUTABLE}
            --proto_path=${XRPC_PROTO_SRC_DIR}
            --cpp_out=${XRPC_GENERATED_PROTO_DIR}
            ${XRPC_PROTO_SRC_DIR}/rpc_header.proto
            ${XRPC_PROTO_SRC_DIR}/xrpc_protocol.proto
    DEPENDS
        ${XRPC_PROTO_SRC_DIR}/rpc_header.proto
        ${XRPC_PROTO_SRC_DIR}/xrpc_protocol.proto
    VERBATIM
)

file(GLOB CODEC_SRCS ${CMAKE_CURRENT_SOURCE_DIR}/codec/*.cc)
file(GLOB COMMON_SRCS ${CMAKE_CURRENT_SOURCE_DIR}/common/*.cc)
file(GLOB MONITOR_SRCS ${CMAKE_CURRENT_SOURCE_DIR}/monitor/*.cc)
file(GLOB REGISTRY_SRCS ${CMAKE_CURRENT_SOURCE_DIR}/registry/*.cc)
file(GLOB RPC_SRCS ${CMAKE_CURRENT_SOURCE_DIR}/rpc/*.cc)
list(REMOVE_ITEM RPC_SRCS ${CMAKE_CURRENT_SOURCE_DIR}/rpc/server.cc)
set(SERVER_SRCS ${CMAKE_CURRENT_SOURCE_DIR}/rpc/server.cc)

set(SRC_FILES
    ${CODEC_SRCS}
    ${COMMON_SRCS}
    ${MONITOR_SRCS}
    ${REGISTRY_SRCS}
    ${RPC_SRCS}
    ${XRPC_PROTO_GENERATED_SRCS}
)

add_library(xrpc_core STATIC ${SRC_FILES})
target_link_libraries(xrpc_core PUBLIC
    protobuf
    Threads::Threads
    ${ZOOKEEPER_MT_LIBRARY}
)
target_include_directories(xrpc_core PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/include
    ${XRPC_GENERATED_DIR}
    ${Protobuf_INCLUDE_DIRS}
)
target_compile_options(xrpc_core PRIVATE -Wall -Wextra -Wpedantic ${XRPC_COMMON_DEFINES})
target_compile_definitions(xrpc_core PUBLIC THREADED)

add_library(xrpc_server_core STATIC ${SERVER_SRCS})
target_link_libraries(xrpc_server_core PUBLIC
    xrpc_core
    ${MUDUO_NET_LIBRARY}
    ${MUDUO_BASE_LIBRARY}
    ${ZOOKEEPER_MT_LIBRARY}
    Threads::Threads
)
target_include_directories(xrpc_server_core PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/include
    ${MUDUO_INCLUDE_DIR}
    ${Protobuf_INCLUDE_DIRS}
)
target_compile_options(xrpc_server_core PRIVATE -Wall -Wextra -Wpedantic ${XRPC_COMMON_DEFINES})
