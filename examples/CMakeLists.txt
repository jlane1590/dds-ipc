add_executable(talker_listener talker_listener.cpp)
target_link_libraries(talker_listener PRIVATE dds_ipc::dds_ipc)

add_executable(add_two_ints_service add_two_ints_service.cpp)
target_link_libraries(add_two_ints_service PRIVATE dds_ipc::dds_ipc)
