cmake_minimum_required(VERSION 3.25)

find_package(Thallium REQUIRED)

#------------------------------------------------------------------------------
# Client driven line by line from stdin, used by
# tests/integration/visor_restart_test.sh to hold stories across visor restarts
#------------------------------------------------------------------------------
add_executable(visor_restart_probe
    visor_restart_probe.cpp
)

target_include_directories(visor_restart_probe PRIVATE
    ${CMAKE_BINARY_DIR}/client/cpp/include
    ${CMAKE_SOURCE_DIR}/client/cpp/include
    ${CMAKE_SOURCE_DIR}/client/cpp/src
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
)

target_link_libraries(visor_restart_probe
    PRIVATE
        chronolog_client
        chrono_common
        chrono_rpc
        thallium
        pthread
        rt
)

set_target_properties(visor_restart_probe PROPERTIES
    OUTPUT_NAME chronolog-test-visor-restart-probe
    BUILD_WITH_INSTALL_RPATH TRUE
    SKIP_BUILD_RPATH TRUE
)
