file(GLOB SERVER_SRCS ${CMAKE_CURRENT_SOURCE_DIR}/*.cc)

add_executable(server ${SERVER_SRCS})
target_link_libraries(server xrpc_server_core xrpc_core user_proto ${SERVER_LIBS})
target_compile_options(server PRIVATE -std=c++17 -Wall -Wextra)
set_target_properties(server PROPERTIES
    RUNTIME_OUTPUT_DIRECTORY ${PROJECT_SOURCE_DIR}/bin)
