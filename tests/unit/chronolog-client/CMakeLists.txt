cmake_minimum_required(VERSION 3.25)

find_package(GTest REQUIRED)
find_package(Thallium REQUIRED)
include(GoogleTest)

#------------------------------------------------------------------------------
# chronolog_client unit tests (GTest)
#------------------------------------------------------------------------------

# ClientIdentity pack/unpack
add_executable(chronolog_client_identity_test
    chronolog_client_identity_test.cpp
)

target_include_directories(chronolog_client_identity_test PRIVATE
    ${CMAKE_SOURCE_DIR}/client/cpp/include
)

target_link_libraries(chronolog_client_identity_test PRIVATE
    GTest::gtest_main
    chronolog_client
)

set_target_properties(chronolog_client_identity_test PROPERTIES OUTPUT_NAME chronolog-test-client-identity)
gtest_discover_tests(chronolog_client_identity_test TEST_PREFIX "Unit_ChronologClient_")
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(chronolog_client_identity_test DESTINATION tests)
endif()

# EventOrderPoint (a point in event order) and HoldingBack; header-only
add_executable(chronolog_client_event_order_test
    event_order_test.cpp
)

target_include_directories(chronolog_client_event_order_test PRIVATE
    ${CMAKE_SOURCE_DIR}/client/cpp/include
)

target_link_libraries(chronolog_client_event_order_test PRIVATE
    GTest::gtest_main
)

set_target_properties(chronolog_client_event_order_test PROPERTIES OUTPUT_NAME chronolog-test-client-event-order)
gtest_discover_tests(chronolog_client_event_order_test TEST_PREFIX "Unit_ChronologClient_")
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(chronolog_client_event_order_test DESTINATION tests)
endif()

# Event fields block codec; header-only
add_executable(chronolog_client_event_fields_test
    event_fields_test.cpp
    event_copy_test.cpp
)

target_include_directories(chronolog_client_event_fields_test PRIVATE
    ${CMAKE_SOURCE_DIR}/client/cpp/include
)

target_link_libraries(chronolog_client_event_fields_test PRIVATE
    GTest::gtest_main
)

set_target_properties(chronolog_client_event_fields_test PROPERTIES OUTPUT_NAME chronolog-test-client-event-fields)
gtest_discover_tests(chronolog_client_event_fields_test TEST_PREFIX "Unit_ChronologClient_")
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(chronolog_client_event_fields_test DESTINATION tests)
endif()

# Event predicate matcher and Thallium wire form
add_executable(chronolog_client_event_predicate_test event_predicate_test.cpp)
target_include_directories(chronolog_client_event_predicate_test PRIVATE
    ${CMAKE_SOURCE_DIR}/client/cpp/include
)
target_link_libraries(chronolog_client_event_predicate_test PRIVATE GTest::gtest_main thallium)
set_target_properties(chronolog_client_event_predicate_test PROPERTIES OUTPUT_NAME chronolog-test-client-event-predicate)
gtest_discover_tests(chronolog_client_event_predicate_test TEST_PREFIX "Unit_ChronologClient_")
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(chronolog_client_event_predicate_test DESTINATION tests)
endif()

# TailPosition: a resume position in event order. Header-only; cereal comes
# from thallium. ChronologEvent.h is the only client type the header needs.
add_executable(chronolog_client_tail_position_test
    chronolog_client_tail_position_test.cpp
)

target_include_directories(chronolog_client_tail_position_test PRIVATE
    ${CMAKE_SOURCE_DIR}/client/cpp/include
)

target_link_libraries(chronolog_client_tail_position_test PRIVATE
    GTest::gtest_main
    chronolog_client
    thallium
)

set_target_properties(chronolog_client_tail_position_test PROPERTIES OUTPUT_NAME chronolog-test-client-tail-position)
gtest_discover_tests(chronolog_client_tail_position_test TEST_PREFIX "Unit_ChronologClient_")
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(chronolog_client_tail_position_test DESTINATION tests)
endif()

# Address a reader-mode client's query service listens on
add_executable(chronolog_client_query_service_address_test
    query_service_address_test.cpp
)

target_include_directories(chronolog_client_query_service_address_test PRIVATE
    ${CMAKE_SOURCE_DIR}/client/cpp/include
    ${CMAKE_SOURCE_DIR}/client/cpp/src
)

target_link_libraries(chronolog_client_query_service_address_test PRIVATE
    GTest::gtest_main
    chronolog_client
)

set_target_properties(chronolog_client_query_service_address_test PROPERTIES OUTPUT_NAME chronolog-test-client-query-service-address)
gtest_discover_tests(chronolog_client_query_service_address_test TEST_PREFIX "Unit_ChronologClient_")
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(chronolog_client_query_service_address_test DESTINATION tests)
endif()

# PlaybackQueryRpcClient lifetime (GTest, #707): deleting one player's route
# leaves the other routes of the client context working. Fake playback services
# over ofi+sockets on 127.0.0.1.
add_executable(chronolog_client_playback_query_rpc_client_lifetime_test
    playback_query_rpc_client_lifetime_test.cpp
)

target_include_directories(chronolog_client_playback_query_rpc_client_lifetime_test PRIVATE
    ${CMAKE_SOURCE_DIR}/client/cpp/include
    ${CMAKE_SOURCE_DIR}/client/cpp/src
)

target_link_libraries(chronolog_client_playback_query_rpc_client_lifetime_test PRIVATE
    GTest::gtest_main
    chronolog_client
    chrono_rpc
    thallium
)

set_target_properties(chronolog_client_playback_query_rpc_client_lifetime_test PROPERTIES
    OUTPUT_NAME chronolog-test-client-playback-query-rpc-client-lifetime)
gtest_discover_tests(chronolog_client_playback_query_rpc_client_lifetime_test TEST_PREFIX "Unit_ChronologClient_"
    PROPERTIES TIMEOUT 60)
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(chronolog_client_playback_query_rpc_client_lifetime_test DESTINATION tests)
endif()

# User name a client logs at start, with or without a controlling terminal
add_executable(chronolog_client_login_name_test
    client_login_name_test.cpp
)

target_include_directories(chronolog_client_login_name_test PRIVATE
    ${CMAKE_SOURCE_DIR}/client/cpp/include
    ${CMAKE_SOURCE_DIR}/client/cpp/src
)

target_link_libraries(chronolog_client_login_name_test PRIVATE
    GTest::gtest_main
    chronolog_client
)

set_target_properties(chronolog_client_login_name_test PROPERTIES OUTPUT_NAME chronolog-test-client-login-name)
gtest_discover_tests(chronolog_client_login_name_test TEST_PREFIX "Unit_ChronologClient_")
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(chronolog_client_login_name_test DESTINATION tests)
endif()

add_executable(chronolog_rpc_policy_test rpc_policy_test.cpp)
target_include_directories(chronolog_rpc_policy_test PRIVATE ${CMAKE_SOURCE_DIR}/client/cpp/include ${CMAKE_SOURCE_DIR}/client/cpp/src)
target_link_libraries(chronolog_rpc_policy_test PRIVATE GTest::gtest_main chronolog_client)
gtest_discover_tests(chronolog_rpc_policy_test TEST_PREFIX "Unit_ChronologRpc_")
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(chronolog_rpc_policy_test DESTINATION tests)
endif()

add_executable(chronolog_timer_test chronolog_timer_test.cpp)
target_include_directories(chronolog_timer_test PRIVATE ${CMAKE_SOURCE_DIR}/client/cpp/include ${CMAKE_SOURCE_DIR}/client/cpp/src)
target_link_libraries(chronolog_timer_test PRIVATE GTest::gtest_main chronolog_client chrono_rpc thallium)
set_target_properties(chronolog_timer_test PROPERTIES OUTPUT_NAME chronolog-test-client-timer)
gtest_discover_tests(chronolog_timer_test TEST_PREFIX "Unit_ChronologClient_" PROPERTIES TIMEOUT 30)
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(chronolog_timer_test DESTINATION tests)
endif()

add_executable(metadata_operation_state_test metadata_operation_state_test.cpp)
target_include_directories(metadata_operation_state_test PRIVATE ${CMAKE_SOURCE_DIR}/client/cpp/src)
target_link_libraries(metadata_operation_state_test PRIVATE GTest::gtest_main chronolog_client)
gtest_discover_tests(metadata_operation_state_test TEST_PREFIX "Unit_ChronologClient_")

# Native peers live in a child so the real client owns cold ABT startup.
add_executable(client_native_peer ${CMAKE_SOURCE_DIR}/tests/support/client_native_peer.cpp)
target_include_directories(client_native_peer PRIVATE ${CMAKE_SOURCE_DIR}/tests/support ${CMAKE_SOURCE_DIR}/src/chrono-common/include ${CMAKE_SOURCE_DIR}/client/cpp/include)
target_compile_definitions(client_native_peer PRIVATE CHRONOLOG_NATIVE_PEER_PATH="unused")
target_link_libraries(client_native_peer PRIVATE chronolog_client thallium)
target_include_directories(chronolog_timer_test PRIVATE ${CMAKE_SOURCE_DIR}/tests/support)
target_compile_definitions(chronolog_timer_test PRIVATE CHRONOLOG_NATIVE_PEER_PATH="$<TARGET_FILE:client_native_peer>")
add_dependencies(chronolog_timer_test client_native_peer)

add_executable(append_deadline_test append_deadline_test.cpp)
target_link_libraries(append_deadline_test PRIVATE GTest::gtest_main chronolog_client)
gtest_discover_tests(append_deadline_test TEST_PREFIX "Unit_ChronologClient_")

add_executable(tail_deadline_test tail_deadline_test.cpp)
target_include_directories(tail_deadline_test PRIVATE ${CMAKE_SOURCE_DIR}/client/cpp/src ${CMAKE_SOURCE_DIR}/tests/support)
target_compile_definitions(tail_deadline_test PRIVATE CHRONOLOG_NATIVE_PEER_PATH="$<TARGET_FILE:client_native_peer>")
target_link_libraries(tail_deadline_test PRIVATE GTest::gtest_main chronolog_client chrono_rpc thallium)
add_dependencies(tail_deadline_test client_native_peer)
# This fixture and its child native peer bind only 127.0.0.1.
gtest_discover_tests(tail_deadline_test TEST_PREFIX "Unit_ChronologClient_"
    PROPERTIES TIMEOUT 30 ENVIRONMENT "FI_TCP_IFACE=lo")

add_executable(replay_deadline_test replay_deadline_test.cpp)
target_include_directories(replay_deadline_test PRIVATE ${CMAKE_SOURCE_DIR}/client/cpp/src)
target_link_libraries(replay_deadline_test PRIVATE GTest::gtest_main chronolog_client chrono_rpc thallium)
gtest_discover_tests(replay_deadline_test TEST_PREFIX "Unit_ChronologClient_" PROPERTIES TIMEOUT 30)

add_executable(replay_info_test replay_info_test.cpp)
target_include_directories(replay_info_test PRIVATE
    ${CMAKE_SOURCE_DIR}/client/cpp/src
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/tests/support)
target_compile_definitions(replay_info_test PRIVATE CHRONOLOG_NATIVE_PEER_PATH="$<TARGET_FILE:client_native_peer>")
target_link_libraries(replay_info_test PRIVATE GTest::gtest_main chronolog_client chrono_rpc thallium)
add_dependencies(replay_info_test client_native_peer)
# This fixture and its child native peer bind only 127.0.0.1.
gtest_discover_tests(replay_info_test TEST_PREFIX "Unit_ChronologClient_"
    PROPERTIES TIMEOUT 60 ENVIRONMENT "FI_TCP_IFACE=lo")

add_executable(chronolog_client_tail_story_test chronolog_client_tail_story_test.cpp)
target_include_directories(chronolog_client_tail_story_test PRIVATE
    ${CMAKE_SOURCE_DIR}/client/cpp/src
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/tests/support)
target_compile_definitions(chronolog_client_tail_story_test PRIVATE CHRONOLOG_NATIVE_PEER_PATH="$<TARGET_FILE:client_native_peer>")
target_link_libraries(chronolog_client_tail_story_test PRIVATE GTest::gtest_main chronolog_client chrono_rpc thallium)
add_dependencies(chronolog_client_tail_story_test client_native_peer)
set_target_properties(chronolog_client_tail_story_test PROPERTIES OUTPUT_NAME chronolog-test-client-tail-story)
# This fixture and its child native peer bind only 127.0.0.1.
gtest_discover_tests(chronolog_client_tail_story_test TEST_PREFIX "Unit_ChronologClient_"
    PROPERTIES TIMEOUT 60 ENVIRONMENT "FI_TCP_IFACE=lo")

# Reader query service port 0 (ephemeral), fixed port, and bind-failure (-32) handling (#719)
add_executable(chronolog_client_reader_port_test reader_port_test.cpp)
target_include_directories(chronolog_client_reader_port_test PRIVATE
    ${CMAKE_SOURCE_DIR}/client/cpp/src
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/tests/support)
target_compile_definitions(chronolog_client_reader_port_test PRIVATE
    CHRONOLOG_NATIVE_PEER_PATH="$<TARGET_FILE:client_native_peer>"
    CHRONOLOG_DEFAULT_CLIENT_CONF_TEMPLATE="${CMAKE_SOURCE_DIR}/conf/default_client_conf.json.in")
target_link_libraries(chronolog_client_reader_port_test PRIVATE GTest::gtest chronolog_client chrono_rpc thallium)
add_dependencies(chronolog_client_reader_port_test client_native_peer)
set_target_properties(chronolog_client_reader_port_test PROPERTIES OUTPUT_NAME chronolog-test-client-reader-port)
# This fixture and its child native peer bind only 127.0.0.1.
gtest_discover_tests(chronolog_client_reader_port_test TEST_PREFIX "Unit_ChronologClient_"
    PROPERTIES TIMEOUT 60 ENVIRONMENT "FI_TCP_IFACE=lo")

# Durability error codes
add_executable(chronolog_client_errcode_durability_test
    client_errcode_durability_test.cpp
)

target_include_directories(chronolog_client_errcode_durability_test PRIVATE
    ${CMAKE_SOURCE_DIR}/client/cpp/include
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
)

target_link_libraries(chronolog_client_errcode_durability_test PRIVATE
    GTest::gtest_main
    chronolog_client
)

set_target_properties(chronolog_client_errcode_durability_test PROPERTIES OUTPUT_NAME chronolog-test-client-errcode-durability)
gtest_discover_tests(chronolog_client_errcode_durability_test TEST_PREFIX "Unit_ChronologClient_")
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(chronolog_client_errcode_durability_test DESTINATION tests)
endif()

# Visor error codes
add_executable(chronolog_client_errcode_visor_test
    client_errcode_visor_test.cpp
)

target_include_directories(chronolog_client_errcode_visor_test PRIVATE
    ${CMAKE_SOURCE_DIR}/client/cpp/include
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
)

target_link_libraries(chronolog_client_errcode_visor_test PRIVATE
    GTest::gtest_main
    chronolog_client
)

set_target_properties(chronolog_client_errcode_visor_test PROPERTIES OUTPUT_NAME chronolog-test-client-errcode-visor)
gtest_discover_tests(chronolog_client_errcode_visor_test TEST_PREFIX "Unit_ChronologClient_")
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(chronolog_client_errcode_visor_test DESTINATION tests)
endif()

# StoryHandle::log_event(record, options, event_time) and LogEventOptions
add_executable(chronolog_client_log_event_options_test
    client_log_event_options_test.cpp
)

target_include_directories(chronolog_client_log_event_options_test PRIVATE
    ${CMAKE_SOURCE_DIR}/client/cpp/include
)

target_link_libraries(chronolog_client_log_event_options_test PRIVATE
    GTest::gtest_main
    chronolog_client
)

set_target_properties(chronolog_client_log_event_options_test PROPERTIES OUTPUT_NAME chronolog-test-client-log-event-options)
gtest_discover_tests(chronolog_client_log_event_options_test TEST_PREFIX "Unit_ChronologClient_")
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(chronolog_client_log_event_options_test DESTINATION tests)
endif()

# StoryHandle::log_event(record, options, event_time) through the owned RPC
# runtime, against a keeper in the child native peer.
add_executable(durable_deadline_test durable_deadline_test.cpp)
target_include_directories(durable_deadline_test PRIVATE ${CMAKE_SOURCE_DIR}/client/cpp/src ${CMAKE_SOURCE_DIR}/tests/support)
target_compile_definitions(durable_deadline_test PRIVATE CHRONOLOG_NATIVE_PEER_PATH="$<TARGET_FILE:client_native_peer>")
target_link_libraries(durable_deadline_test PRIVATE GTest::gtest_main chronolog_client chrono_rpc thallium)
add_dependencies(durable_deadline_test client_native_peer)
# This fixture and its child native peer bind only 127.0.0.1.
gtest_discover_tests(durable_deadline_test TEST_PREFIX "Unit_ChronologClient_"
    PROPERTIES TIMEOUT 30 ENVIRONMENT "FI_TCP_IFACE=lo")

add_executable(append_fields_test append_fields_test.cpp)
target_include_directories(append_fields_test PRIVATE ${CMAKE_SOURCE_DIR}/client/cpp/src ${CMAKE_SOURCE_DIR}/tests/support)
target_compile_definitions(append_fields_test PRIVATE CHRONOLOG_NATIVE_PEER_PATH="$<TARGET_FILE:client_native_peer>")
target_link_libraries(append_fields_test PRIVATE GTest::gtest_main chronolog_client chrono_rpc thallium)
add_dependencies(append_fields_test client_native_peer)
gtest_discover_tests(append_fields_test TEST_PREFIX "Unit_ChronologClient_"
    PROPERTIES TIMEOUT 30 ENVIRONMENT "FI_TCP_IFACE=lo")

# Client handling of keeper ingest-window refusals (-14 / -15) across
# append_event, log_event(record) and log_event(record, options, event_time).
add_executable(ingest_window_client_test ingest_window_client_test.cpp)
target_include_directories(ingest_window_client_test PRIVATE ${CMAKE_SOURCE_DIR}/client/cpp/src ${CMAKE_SOURCE_DIR}/tests/support)
target_compile_definitions(ingest_window_client_test PRIVATE CHRONOLOG_NATIVE_PEER_PATH="$<TARGET_FILE:client_native_peer>")
target_link_libraries(ingest_window_client_test PRIVATE GTest::gtest_main chronolog_client chrono_rpc thallium)
add_dependencies(ingest_window_client_test client_native_peer)
# This fixture and its child native peer bind only 127.0.0.1.
gtest_discover_tests(ingest_window_client_test TEST_PREFIX "Unit_ChronologClient_"
    PROPERTIES TIMEOUT 30 ENVIRONMENT "FI_TCP_IFACE=lo")

# Lease renewal from Connect to Disconnect, against a Visor in the child native
# peer.
add_executable(client_lease_renewal_test client_lease_renewal_test.cpp)
target_include_directories(client_lease_renewal_test PRIVATE ${CMAKE_SOURCE_DIR}/client/cpp/src ${CMAKE_SOURCE_DIR}/tests/support)
target_compile_definitions(client_lease_renewal_test PRIVATE CHRONOLOG_NATIVE_PEER_PATH="$<TARGET_FILE:client_native_peer>")
target_link_libraries(client_lease_renewal_test PRIVATE GTest::gtest_main chronolog_client chrono_rpc thallium)
add_dependencies(client_lease_renewal_test client_native_peer)
# This fixture and its child native peer bind only 127.0.0.1.
gtest_discover_tests(client_lease_renewal_test TEST_PREFIX "Unit_ChronologClient_"
    PROPERTIES TIMEOUT 60 ENVIRONMENT "FI_TCP_IFACE=lo")

add_executable(task_claim_client_test task_claim_client_test.cpp)
target_include_directories(task_claim_client_test PRIVATE ${CMAKE_SOURCE_DIR}/client/cpp/src ${CMAKE_SOURCE_DIR}/tests/support)
target_compile_definitions(task_claim_client_test PRIVATE CHRONOLOG_NATIVE_PEER_PATH="$<TARGET_FILE:client_native_peer>")
target_link_libraries(task_claim_client_test PRIVATE GTest::gtest_main chronolog_client chrono_rpc thallium)
add_dependencies(task_claim_client_test client_native_peer)
gtest_discover_tests(task_claim_client_test TEST_PREFIX "Unit_ChronologClient_"
    PROPERTIES TIMEOUT 30 ENVIRONMENT "FI_TCP_IFACE=lo")

# Python binding of Durability, LogEventOptions and log_event(record, options)
if(TARGET py_chronolog_client)
    find_package(Python COMPONENTS Interpreter REQUIRED)
    add_test(NAME Unit_PyClient_DurableBinding
        COMMAND ${Python_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/py_client_durable_binding_test.py)
    set(py_client_test_environment "PYTHONPATH=$<TARGET_FILE_DIR:py_chronolog_client>")
    # In an AddressSanitizer build the module needs the ASan runtime loaded
    # first, because the Python interpreter is not built with it. It needs
    # libstdc++ preloaded too: Python does not link libstdc++, and without it
    # the runtime finds no __cxa_throw to intercept. Leak checking is off for
    # this test only: CPython leaves objects allocated at exit by design, so
    # the report would be about the interpreter, not the binding.
    if(CMAKE_CXX_FLAGS MATCHES "-fsanitize=address")
        execute_process(COMMAND ${CMAKE_CXX_COMPILER} -print-file-name=libasan.so
            OUTPUT_VARIABLE py_client_asan_runtime OUTPUT_STRIP_TRAILING_WHITESPACE)
        execute_process(COMMAND ${CMAKE_CXX_COMPILER} -print-file-name=libstdc++.so
            OUTPUT_VARIABLE py_client_cxx_runtime OUTPUT_STRIP_TRAILING_WHITESPACE)
        # -print-file-name returns the bare name when it finds no such
        # library (clang names its runtime libclang_rt.asan); the test then
        # runs without the preload and fails to load the module.
        if(IS_ABSOLUTE "${py_client_asan_runtime}" AND IS_ABSOLUTE "${py_client_cxx_runtime}")
            list(APPEND py_client_test_environment "LD_PRELOAD=${py_client_asan_runtime}:${py_client_cxx_runtime}"
                 "ASAN_OPTIONS=detect_leaks=0")
        else()
            message(WARNING "Unit_PyClient_DurableBinding: ${CMAKE_CXX_COMPILER} has no libasan.so or "
                            "libstdc++.so; the test will not load the ASan-built module")
        endif()
    endif()
    set_tests_properties(Unit_PyClient_DurableBinding PROPERTIES
        ENVIRONMENT "${py_client_test_environment}")

    add_executable(py_client_fake_keeper_host py_client_fake_keeper_host.cpp)
    target_include_directories(py_client_fake_keeper_host PRIVATE
        ${CMAKE_SOURCE_DIR}/client/cpp/include
        ${CMAKE_SOURCE_DIR}/tests/support
    )
    target_compile_definitions(py_client_fake_keeper_host PRIVATE
        CHRONOLOG_NATIVE_PEER_PATH="$<TARGET_FILE:client_native_peer>"
    )
    add_dependencies(py_client_fake_keeper_host client_native_peer)

    add_test(NAME Unit_PyClient_IngestWindow
        COMMAND ${Python_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/py_client_ingest_window_test.py
                $<TARGET_FILE:py_client_fake_keeper_host>)
    set_tests_properties(Unit_PyClient_IngestWindow PROPERTIES
        TIMEOUT 30
        ENVIRONMENT "${py_client_test_environment};FI_TCP_IFACE=lo")

    # Python binding of Client.ReplayStoryInfo against the fake player in
    # py_client_fake_keeper_host. The old ReplayStory binding is called on the
    # same replies.
    add_test(NAME Unit_PyClient_ReplayStoryInfo
        COMMAND ${Python_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/py_client_replay_story_info_test.py
                $<TARGET_FILE:py_client_fake_keeper_host>)
    set_tests_properties(Unit_PyClient_ReplayStoryInfo PROPERTIES
        TIMEOUT 60
        ENVIRONMENT "${py_client_test_environment};FI_TCP_IFACE=lo")

    # Python binding of TailStory and StoryTail against the fake player in
    # py_client_fake_keeper_host.
    add_test(NAME Unit_PyClient_TailStory
        COMMAND ${Python_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/py_client_tail_test.py
                $<TARGET_FILE:py_client_fake_keeper_host>)
    set_tests_properties(Unit_PyClient_TailStory PROPERTIES
        TIMEOUT 60
        ENVIRONMENT "${py_client_test_environment};FI_TCP_IFACE=lo")

    add_test(NAME Unit_PyClient_TaskClaim
        COMMAND ${Python_EXECUTABLE} -B ${CMAKE_CURRENT_SOURCE_DIR}/py_client_task_claim_test.py
                $<TARGET_FILE:py_client_fake_keeper_host>)
    set_tests_properties(Unit_PyClient_TaskClaim PROPERTIES
        TIMEOUT 60
        ENVIRONMENT "${py_client_test_environment};FI_TCP_IFACE=lo")

    add_test(NAME Unit_PyClient_TaskHelper
        COMMAND ${Python_EXECUTABLE} -B ${CMAKE_CURRENT_SOURCE_DIR}/py_client_task_helper_test.py
                $<TARGET_FILE:py_client_fake_keeper_host>)
    set_tests_properties(Unit_PyClient_TaskHelper PROPERTIES
        TIMEOUT 180
        ENVIRONMENT "${py_client_test_environment};FI_TCP_IFACE=lo")

    add_test(NAME Unit_ClaimCLI
        COMMAND ${Python_EXECUTABLE} -B ${CMAKE_CURRENT_SOURCE_DIR}/claim_cli_test.py
                $<TARGET_FILE:claim_cli> $<TARGET_FILE:py_client_fake_keeper_host>)
    set_tests_properties(Unit_ClaimCLI PROPERTIES
        TIMEOUT 180
        ENVIRONMENT "${py_client_test_environment};FI_TCP_IFACE=lo")

    add_test(NAME Unit_ClaimRun
        COMMAND ${Python_EXECUTABLE} -B ${CMAKE_CURRENT_SOURCE_DIR}/claim_run_test.py
                $<TARGET_FILE:claim_cli> $<TARGET_FILE:py_client_fake_keeper_host>)
    set_tests_properties(Unit_ClaimRun PROPERTIES
        TIMEOUT 600
        ENVIRONMENT "${py_client_test_environment};FI_TCP_IFACE=lo")

    # GIL released around each blocking Python client call, against a delayed
    # answer from py_client_fake_keeper_host. Also checks TailPosition fields.
    add_test(NAME Unit_PyClient_GilRelease
        COMMAND ${Python_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/py_client_gil_test.py
                $<TARGET_FILE:py_client_fake_keeper_host>)
    set_tests_properties(Unit_PyClient_GilRelease PROPERTIES
        TIMEOUT 60
        ENVIRONMENT "${py_client_test_environment};FI_TCP_IFACE=lo")

    add_test(NAME Unit_PyClient_EventFields
        COMMAND ${Python_EXECUTABLE} -B ${CMAKE_CURRENT_SOURCE_DIR}/py_client_event_fields_test.py
                $<TARGET_FILE:py_client_fake_keeper_host>)
    set_tests_properties(Unit_PyClient_EventFields PROPERTIES
        TIMEOUT 60
        ENVIRONMENT "${py_client_test_environment};FI_TCP_IFACE=lo")

    add_test(NAME Unit_PyClient_Predicate
        COMMAND ${Python_EXECUTABLE} -B ${CMAKE_CURRENT_SOURCE_DIR}/py_client_predicate_test.py
                $<TARGET_FILE:py_client_fake_keeper_host>)
    set_tests_properties(Unit_PyClient_Predicate PROPERTIES
        TIMEOUT 60
        ENVIRONMENT "${py_client_test_environment};FI_TCP_IFACE=lo")

    # tail_gapfree_reader.py's retry after CL_ERR_RPC_CAPACITY, against a
    # stand-in py_chronolog_client module.
    add_test(NAME Unit_PyClient_TailGapfreeReader
        COMMAND ${Python_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/py_tail_gapfree_reader_test.py
                ${CMAKE_SOURCE_DIR}/client/python/examples/tail_gapfree_reader.py)
    set_tests_properties(Unit_PyClient_TailGapfreeReader PROPERTIES TIMEOUT 30)

    # The comparison of task claims with lock files: its bookkeeping and the two
    # lock file ways on /tmp, and the task claim way against the fake visor.
    add_test(NAME Unit_PyClient_LockFileComparison
        COMMAND ${Python_EXECUTABLE} -B ${CMAKE_CURRENT_SOURCE_DIR}/py_lock_file_comparison_test.py
                ${CMAKE_SOURCE_DIR}/client/python/examples/lock_file_comparison.py
                $<TARGET_FILE:py_client_fake_keeper_host>)
    set_tests_properties(Unit_PyClient_LockFileComparison PROPERTIES
        TIMEOUT 300
        ENVIRONMENT "${py_client_test_environment};FI_TCP_IFACE=lo")

    # The chrono-mcp fake-backend suite. It does not import the binding, so it
    # does not use py_client_test_environment. The build interpreter usually
    # has no mcp package; the runner exits 77 and ctest skips it.
    add_test(NAME Unit_ChronoMCP_FakeBackend
        COMMAND ${Python_EXECUTABLE}
                ${CMAKE_SOURCE_DIR}/plugins/chrono-mcp/ctest_entry.py
                ${CMAKE_SOURCE_DIR}/plugins/chrono-mcp)
    set_tests_properties(Unit_ChronoMCP_FakeBackend PROPERTIES
        SKIP_RETURN_CODE 77
        TIMEOUT 120)
endif()

add_executable(find_links_test find_links_test.cpp)
target_include_directories(find_links_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/tests/support)
target_compile_definitions(find_links_test PRIVATE CHRONOLOG_NATIVE_PEER_PATH="$<TARGET_FILE:client_native_peer>")
target_link_libraries(find_links_test PRIVATE GTest::gtest_main chronolog_client chrono_rpc thallium)
add_dependencies(find_links_test client_native_peer)
gtest_discover_tests(find_links_test TEST_PREFIX "Unit_ChronologClient_"
    PROPERTIES TIMEOUT 60 ENVIRONMENT "FI_TCP_IFACE=lo")

add_executable(chronolog_client_task_claim_test task_claim_test.cpp)
target_include_directories(chronolog_client_task_claim_test PRIVATE
    ${CMAKE_SOURCE_DIR}/client/cpp/include
    ${JSON-C_INCLUDE_DIRS}
)
target_link_libraries(chronolog_client_task_claim_test PRIVATE GTest::gtest_main thallium)
set_target_properties(chronolog_client_task_claim_test PROPERTIES OUTPUT_NAME chronolog-test-client-task-claim)
gtest_discover_tests(chronolog_client_task_claim_test TEST_PREFIX "Unit_ChronologClient_")
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(chronolog_client_task_claim_test DESTINATION tests)
endif()

find_package(PkgConfig REQUIRED)
pkg_check_modules(TASK_NAME_JSON REQUIRED IMPORTED_TARGET json-c)
add_executable(chronolog_client_task_name_test task_name_test.cpp)
target_compile_definitions(chronolog_client_task_name_test PRIVATE
    TASK_NAME_CASES_PATH="${CMAKE_CURRENT_SOURCE_DIR}/task_name_cases.json")
target_link_libraries(chronolog_client_task_name_test PRIVATE
    GTest::gtest_main chronolog_client PkgConfig::TASK_NAME_JSON)
set_target_properties(chronolog_client_task_name_test PROPERTIES OUTPUT_NAME chronolog-test-client-task-name)
gtest_discover_tests(chronolog_client_task_name_test TEST_PREFIX "Unit_ChronologClient_")
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(chronolog_client_task_name_test DESTINATION tests)
endif()

add_executable(task_claims_helper_test task_claims_helper_test.cpp)
target_include_directories(task_claims_helper_test PRIVATE
    ${CMAKE_SOURCE_DIR}/client/cpp/src
    ${CMAKE_SOURCE_DIR}/tests/support)
target_compile_definitions(task_claims_helper_test PRIVATE CHRONOLOG_NATIVE_PEER_PATH="$<TARGET_FILE:client_native_peer>")
target_link_libraries(task_claims_helper_test PRIVATE GTest::gtest_main chronolog_client chrono_rpc thallium)
add_dependencies(task_claims_helper_test client_native_peer)
gtest_discover_tests(task_claims_helper_test TEST_PREFIX "Unit_ChronologClient_"
    PROPERTIES TIMEOUT 30 ENVIRONMENT "FI_TCP_IFACE=lo")
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(task_claims_helper_test DESTINATION tests)
endif()
