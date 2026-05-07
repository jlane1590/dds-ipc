cmake_minimum_required(VERSION 3.20)
project(beams_ipc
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
# propagates to consumers of beams_ipc.
find_package(fastdds REQUIRED)
find_package(fastcdr REQUIRED)

# ---- Library ----------------------------------------------------------------
add_library(beams_ipc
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

add_library(beams_ipc::beams_ipc ALIAS beams_ipc)

target_include_directories(beams_ipc
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
    PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_CURRENT_SOURCE_DIR}/src
)

target_compile_features(beams_ipc PUBLIC cxx_std_20)

target_compile_options(beams_ipc PRIVATE
    -Wall -Wextra -Wpedantic -Wconversion -Wshadow
)

# Fast-DDS / Fast-CDR are PRIVATE: the abstraction boundary.
target_link_libraries(beams_ipc PRIVATE fastdds fastcdr)

set_target_properties(beams_ipc PROPERTIES
    VERSION   ${PROJECT_VERSION}
    SOVERSION ${PROJECT_VERSION_MAJOR}
    CXX_VISIBILITY_PRESET hidden
    VISIBILITY_INLINES_HIDDEN ON
)

# ---- Install ---------------------------------------------------------------
install(TARGETS beams_ipc
    EXPORT beams_ipcTargets
    LIBRARY  DESTINATION ${CMAKE_INSTALL_LIBDIR}
    ARCHIVE  DESTINATION ${CMAKE_INSTALL_LIBDIR}
    RUNTIME  DESTINATION ${CMAKE_INSTALL_BINDIR}
    INCLUDES DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
)

install(DIRECTORY include/beams_ipc
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
)

install(EXPORT beams_ipcTargets
    FILE beams_ipcTargets.cmake
    NAMESPACE beams_ipc::
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/beams_ipc
)

configure_package_config_file(
    cmake/beams_ipcConfig.cmake.in
    ${CMAKE_CURRENT_BINARY_DIR}/beams_ipcConfig.cmake
    INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/beams_ipc
)

write_basic_package_version_file(
    ${CMAKE_CURRENT_BINARY_DIR}/beams_ipcConfigVersion.cmake
    VERSION ${PROJECT_VERSION}
    COMPATIBILITY SameMajorVersion
)

install(FILES
    ${CMAKE_CURRENT_BINARY_DIR}/beams_ipcConfig.cmake
    ${CMAKE_CURRENT_BINARY_DIR}/beams_ipcConfigVersion.cmake
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/beams_ipc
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
