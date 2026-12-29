set(Client_SRCS ${CMAKE_CURRENT_SOURCE_DIR}/client.cc)
set(BenchClient_SRCS ${CMAKE_CURRENT_SOURCE_DIR}/bench_client.cc)

add_executable(client ${Client_SRCS})
target_link_libraries(client xrpc_core user_proto ${CLIENT_LIBS})
target_compile_options(client PRIVATE -std=c++17 -Wall -Wextra)
set_target_properties(client PROPERTIES
    RUNTIME_OUTPUT_DIRECTORY ${PROJECT_SOURCE_DIR}/bin)

add_executable(bench_client ${BenchClient_SRCS})
target_link_libraries(bench_client xrpc_core user_proto ${CLIENT_LIBS})
target_compile_options(bench_client PRIVATE -std=c++17 -Wall -Wextra)
set_target_properties(bench_client PROPERTIES
    RUNTIME_OUTPUT_DIRECTORY ${PROJECT_SOURCE_DIR}/bin)
