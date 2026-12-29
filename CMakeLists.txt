cmake_minimum_required(VERSION 3.16)
project(xrpc LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

option(XRPC_BUILD_TESTS "Build Xrpc tests" ON)
option(XRPC_ENABLE_ASAN "Enable AddressSanitizer" OFF)
option(XRPC_ENABLE_UBSAN "Enable UndefinedBehaviorSanitizer" OFF)
option(XRPC_ENABLE_TSAN "Enable ThreadSanitizer" OFF)

find_package(Protobuf REQUIRED)
find_package(Threads REQUIRED)

find_path(MUDUO_INCLUDE_DIR muduo/net/TcpServer.h
    PATHS /usr/local/include /usr/include)
find_library(MUDUO_NET_LIBRARY NAMES muduo_net
    PATHS /usr/local/lib /usr/lib /usr/lib/x86_64-linux-gnu)
find_library(MUDUO_BASE_LIBRARY NAMES muduo_base
    PATHS /usr/local/lib /usr/lib /usr/lib/x86_64-linux-gnu)
find_library(ZOOKEEPER_MT_LIBRARY NAMES zookeeper_mt
    PATHS /usr/local/lib /usr/lib /usr/lib/x86_64-linux-gnu)

set(XRPC_COMMON_DEFINES)
if(XRPC_ENABLE_ASAN)
    set(XRPC_COMMON_DEFINES ${XRPC_COMMON_DEFINES} -fsanitize=address -fno-omit-frame-pointer)
    add_link_options(-fsanitize=address)
endif()
if(XRPC_ENABLE_UBSAN)
    set(XRPC_COMMON_DEFINES ${XRPC_COMMON_DEFINES} -fsanitize=undefined -fno-omit-frame-pointer)
    add_link_options(-fsanitize=undefined)
endif()
if(XRPC_ENABLE_TSAN)
    set(XRPC_COMMON_DEFINES ${XRPC_COMMON_DEFINES} -fsanitize=thread -fno-omit-frame-pointer)
    add_link_options(-fsanitize=thread)
endif()

set(CLIENT_LIBS
    protobuf
    Threads::Threads
    ${ZOOKEEPER_MT_LIBRARY}
    ${MUDUO_NET_LIBRARY}
    ${MUDUO_BASE_LIBRARY}
)

set(SERVER_LIBS
    protobuf
    Threads::Threads
    ${ZOOKEEPER_MT_LIBRARY}
    ${MUDUO_NET_LIBRARY}
    ${MUDUO_BASE_LIBRARY}
)

add_subdirectory(src)
add_subdirectory(example)

if(XRPC_BUILD_TESTS)
    enable_testing()
    add_subdirectory(tests)
endif()
