add_executable(test_codec test_codec.cc)
target_link_libraries(test_codec xrpc_core)
target_compile_options(test_codec PRIVATE -std=c++17 -Wall -Wextra)
add_test(NAME codec COMMAND test_codec)

add_executable(test_controller test_controller.cc)
target_link_libraries(test_controller xrpc_core)
target_compile_options(test_controller PRIVATE -std=c++17 -Wall -Wextra)
add_test(NAME controller COMMAND test_controller)

add_executable(test_channel test_channel.cc)
target_link_libraries(test_channel xrpc_core user_proto)
target_compile_options(test_channel PRIVATE -std=c++17 -Wall -Wextra)
add_test(NAME channel_timeout COMMAND test_channel)
