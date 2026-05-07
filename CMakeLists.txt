cmake_minimum_required(VERSION 3.20)
project(dds_ipc
    VERSION 0.1.0
    DESCRIPTION "C++ IPC library backed by DDS; public API hides the DDS implementation"
    LANGUAGES CXX
)

option(BEAMS_IPC_BUILD_TESTS "Build unit and integration tests" ON)
option(BEAMS_IPC_BUILD_EXAMPLES "Build example programs" ON)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_POSITION_INDEPENDENT_CODE)
    set(CMAKE_POSITION_INDEPENDENT_CODE ON)
endif()

include(GNUInstallDirs)
include(CMakePackageConfigHelpers)

# ---- Dependencies -----------------------------------------------------------
# Fast-DDS is an implementation detail; it is linked PRIVATE so it never
# propagates to consumers of dds_ipc.
find_package(fastdds REQUIRED)
find_package(fastcdr REQUIRED)

# ---- Library ----------------------------------------------------------------
add_library(dds_ipc
    src/error.cpp
    src/fastdds/callback_group.cpp
    src/fastdds/opaque_topic_type.cpp
    src/fastdds/participant.cpp
    src/fastdds/publisher.cpp
    src/fastdds/qos_translate.cpp
    src/fastdds/service_client.cpp
    src/fastdds/service_server.cpp
    src/fastdds/subscription.cpp
)

add_library(dds_ipc::dds_ipc ALIAS dds_ipc)

target_include_directories(dds_ipc
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
    PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_CURRENT_SOURCE_DIR}/src
)

target_compile_features(dds_ipc PUBLIC cxx_std_20)

target_compile_options(dds_ipc PRIVATE
    -Wall -Wextra -Wpedantic -Wconversion -Wshadow
)

# Fast-DDS / Fast-CDR are PRIVATE: the abstraction boundary.
target_link_libraries(dds_ipc PRIVATE fastdds fastcdr)

set_target_properties(dds_ipc PROPERTIES
    VERSION   ${PROJECT_VERSION}
    SOVERSION ${PROJECT_VERSION_MAJOR}
    CXX_VISIBILITY_PRESET hidden
    VISIBILITY_INLINES_HIDDEN ON
)

# ---- Install ---------------------------------------------------------------
install(TARGETS dds_ipc
    EXPORT dds_ipcTargets
    LIBRARY  DESTINATION ${CMAKE_INSTALL_LIBDIR}
    ARCHIVE  DESTINATION ${CMAKE_INSTALL_LIBDIR}
    RUNTIME  DESTINATION ${CMAKE_INSTALL_BINDIR}
    INCLUDES DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
)

install(DIRECTORY include/dds_ipc
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
)

install(EXPORT dds_ipcTargets
    FILE dds_ipcTargets.cmake
    NAMESPACE dds_ipc::
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/dds_ipc
)

configure_package_config_file(
    cmake/dds_ipcConfig.cmake.in
    ${CMAKE_CURRENT_BINARY_DIR}/dds_ipcConfig.cmake
    INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/dds_ipc
)

write_basic_package_version_file(
    ${CMAKE_CURRENT_BINARY_DIR}/dds_ipcConfigVersion.cmake
    VERSION ${PROJECT_VERSION}
    COMPATIBILITY SameMajorVersion
)

install(FILES
    ${CMAKE_CURRENT_BINARY_DIR}/dds_ipcConfig.cmake
    ${CMAKE_CURRENT_BINARY_DIR}/dds_ipcConfigVersion.cmake
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/dds_ipc
)

# ---- Tests / examples ------------------------------------------------------
if(BEAMS_IPC_BUILD_TESTS)
    enable_testing()
    if(EXISTS ${CMAKE_CURRENT_SOURCE_DIR}/tests/CMakeLists.txt)
        add_subdirectory(tests)
    endif()
endif()

if(BEAMS_IPC_BUILD_EXAMPLES)
    if(EXISTS ${CMAKE_CURRENT_SOURCE_DIR}/examples/CMakeLists.txt)
        add_subdirectory(examples)
    endif()
endif()
