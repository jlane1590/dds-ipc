find_package(GTest REQUIRED)

add_executable(serializer_test serializer_test.cpp)
target_link_libraries(serializer_test PRIVATE beams_ipc::beams_ipc gtest::gtest)
add_test(NAME serializer_test COMMAND serializer_test)

add_executable(participant_test participant_test.cpp)
target_link_libraries(participant_test PRIVATE beams_ipc::beams_ipc gtest::gtest)
add_test(NAME participant_test COMMAND participant_test)

add_executable(pubsub_test pubsub_test.cpp)
target_link_libraries(pubsub_test PRIVATE beams_ipc::beams_ipc gtest::gtest)
add_test(NAME pubsub_test COMMAND pubsub_test)
set_tests_properties(pubsub_test PROPERTIES TIMEOUT 30)

add_executable(rpc_test rpc_test.cpp)
target_link_libraries(rpc_test PRIVATE beams_ipc::beams_ipc gtest::gtest)
add_test(NAME rpc_test COMMAND rpc_test)
set_tests_properties(rpc_test PROPERTIES TIMEOUT 30)

add_executable(transport_test transport_test.cpp)
target_link_libraries(transport_test PRIVATE beams_ipc::beams_ipc gtest::gtest)
add_test(NAME transport_test COMMAND transport_test)
set_tests_properties(transport_test PROPERTIES TIMEOUT 30)

# This target deliberately does not pick up the project-internal include path
# (``${PROJECT_SOURCE_DIR}/src``); it must build using only the public API as
# any downstream consumer would. If the abstraction boundary leaks, this
# target will fail to compile.
add_executable(api_isolation_test api_isolation_test.cpp)
target_link_libraries(api_isolation_test PRIVATE beams_ipc::beams_ipc gtest::gtest)
add_test(NAME api_isolation_test COMMAND api_isolation_test)
