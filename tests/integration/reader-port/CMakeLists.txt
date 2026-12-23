cmake_minimum_required(VERSION 3.25)

# Writer and reader used by tests/integration/reader_port_test.sh.
# The writer leaves the chronicle and story in place. The reader prints
# every replayed record. Neither belongs in the examples tree.
add_executable(reader_port_probe
    reader_port_probe.cpp
)

target_include_directories(reader_port_probe PRIVATE
    ${CMAKE_BINARY_DIR}/client/cpp/include
)

target_link_libraries(reader_port_probe
    PRIVATE
        chronolog_client
        pthread
        rt
)

set_target_properties(reader_port_probe PROPERTIES
    OUTPUT_NAME chronolog-test-reader-port
    BUILD_WITH_INSTALL_RPATH TRUE
    SKIP_BUILD_RPATH TRUE
)
