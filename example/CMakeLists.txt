set(EXAMPLE_GENERATED_DIR ${CMAKE_CURRENT_BINARY_DIR}/generated)
file(MAKE_DIRECTORY ${EXAMPLE_GENERATED_DIR})
set(EXAMPLE_PROTO_SRC ${EXAMPLE_GENERATED_DIR}/user.pb.cc)
set(EXAMPLE_PROTO_HDR ${EXAMPLE_GENERATED_DIR}/user.pb.h)

add_custom_command(
    OUTPUT ${EXAMPLE_PROTO_SRC} ${EXAMPLE_PROTO_HDR}
    COMMAND ${Protobuf_PROTOC_EXECUTABLE}
            --proto_path=${CMAKE_CURRENT_SOURCE_DIR}
            --cpp_out=${EXAMPLE_GENERATED_DIR}
            ${CMAKE_CURRENT_SOURCE_DIR}/user.proto
    DEPENDS ${CMAKE_CURRENT_SOURCE_DIR}/user.proto
    VERBATIM
)

add_library(user_proto STATIC ${EXAMPLE_PROTO_SRC})
target_link_libraries(user_proto PUBLIC protobuf)
target_include_directories(user_proto PUBLIC ${EXAMPLE_GENERATED_DIR} ${Protobuf_INCLUDE_DIRS})

add_subdirectory(callee)
add_subdirectory(caller)
