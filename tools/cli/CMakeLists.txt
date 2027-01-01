cmake_minimum_required(VERSION 3.25)

find_package(PkgConfig REQUIRED)
pkg_check_modules(MARGO REQUIRED margo)

#------------------------------------------------------------------------------
# Client CLI Tool (interactive shell)
#------------------------------------------------------------------------------
add_executable(client_cli
    client_cli.cpp
)

target_include_directories(client_cli PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/client/cpp/include
    ${MARGO_INCLUDE_DIRS}
)

target_link_directories(client_cli PRIVATE
    ${MARGO_LIBRARY_DIRS}
)

target_link_libraries(client_cli PRIVATE
    chronolog_client
    ${MARGO_LIBRARIES}
)

set_target_properties(client_cli PROPERTIES
    OUTPUT_NAME chrono-client-cli
    BUILD_WITH_INSTALL_RPATH TRUE
    SKIP_BUILD_RPATH TRUE
)

find_package(Thallium REQUIRED)
pkg_check_modules(CLAIM_JSON REQUIRED IMPORTED_TARGET json-c)

add_executable(claim_cli claim_cli.cpp ClaimCommand.cpp ClaimRun.cpp)
target_include_directories(claim_cli PRIVATE ${CMAKE_SOURCE_DIR}/client/cpp/src
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include ${MARGO_INCLUDE_DIRS})
target_link_directories(claim_cli PRIVATE ${MARGO_LIBRARY_DIRS})
target_link_libraries(claim_cli PRIVATE chronolog_client thallium ${MARGO_LIBRARIES} PkgConfig::CLAIM_JSON)
set_target_properties(claim_cli PROPERTIES OUTPUT_NAME chronolog-claim)

configure_file(
    ${CMAKE_SOURCE_DIR}/conf/default_conf.json.in
    ${CMAKE_CURRENT_BINARY_DIR}/default_conf.json
    COPYONLY
)

#------------------------------------------------------------------------------
# Install binary
#------------------------------------------------------------------------------
chronolog_install_target(client_cli DESTINATION cli)
chronolog_install_target(claim_cli DESTINATION cli)

# Client configuration file is installed by client/cpp to avoid duplication
