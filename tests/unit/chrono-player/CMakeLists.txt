cmake_minimum_required(VERSION 3.25)

find_package(Thallium REQUIRED)
find_package(HDF5 REQUIRED COMPONENTS C CXX)

#------------------------------------------------------------------------------
# ChronoPlayer unit tests
#------------------------------------------------------------------------------

add_executable(hdf5_archive_reader_test
    chrono_player_hdf5_archive_reader_test.cpp
    ${CMAKE_SOURCE_DIR}/src/chrono-player/src/ChronoPlayerConfiguration.cpp
    ${CMAKE_SOURCE_DIR}/src/chrono-player/src/HDF5ArchiveReadingAgent.cpp
)

target_include_directories(hdf5_archive_reader_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-player/include
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/client/cpp/include
)

target_link_directories(hdf5_archive_reader_test PRIVATE ${HDF5_LIBRARY_DIRS})
target_link_libraries(hdf5_archive_reader_test PRIVATE
    chrono_common
    chronolog_client
    thallium
    ${HDF5_LIBRARIES}
)

set_target_properties(hdf5_archive_reader_test PROPERTIES
    OUTPUT_NAME chronolog-test-player-hdf5-archive-reader
    BUILD_WITH_INSTALL_RPATH TRUE
    SKIP_BUILD_RPATH TRUE
)

add_test(NAME Unit_ChronoPlayer_HDF5ArchiveReadingAgent COMMAND hdf5_archive_reader_test)
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(hdf5_archive_reader_test DESTINATION tests)
endif()

#------------------------------------------------------------------------------

# HotRangeSplit (GTest) — the replay split between archive and keepers;
# header-only, no network needed
find_package(GTest REQUIRED)
include(GoogleTest)

add_executable(hot_range_split_test
    chrono_player_hot_range_split_test.cpp
)

target_include_directories(hot_range_split_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-player/include
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/client/cpp/include
)

target_link_libraries(hot_range_split_test PRIVATE
    GTest::gtest_main
    chronolog_client
    thallium
)

set_target_properties(hot_range_split_test PROPERTIES OUTPUT_NAME chronolog-test-player-hot-range-split)
gtest_discover_tests(hot_range_split_test TEST_PREFIX "Unit_ChronoPlayer_")
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(hot_range_split_test DESTINATION tests)
endif()

#------------------------------------------------------------------------------

# ReplayCoverage (GTest) — each keeper's bound in event order, the story bound,
# complete_through and the keepers holding it back; header-only, no network
add_executable(replay_coverage_test
    chrono_player_replay_coverage_test.cpp
)

target_include_directories(replay_coverage_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-player/include
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/client/cpp/include
)

target_link_libraries(replay_coverage_test PRIVATE
    GTest::gtest_main
    chronolog_client
    thallium
)

set_target_properties(replay_coverage_test PROPERTIES OUTPUT_NAME chronolog-test-player-replay-coverage)
gtest_discover_tests(replay_coverage_test TEST_PREFIX "Unit_ChronoPlayer_" PROPERTIES TIMEOUT 120)
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(replay_coverage_test DESTINATION tests)
endif()

#------------------------------------------------------------------------------

# TailCut (GTest) — a tail's archive read, delivery bound, cut at max_events
# and next, with a brute-force property test; header-only, no network
add_executable(tail_cut_test
    chrono_player_tail_cut_test.cpp
)

target_include_directories(tail_cut_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-player/include
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/client/cpp/include
)

target_link_libraries(tail_cut_test PRIVATE
    GTest::gtest_main
    chronolog_client
    thallium
)

set_target_properties(tail_cut_test PROPERTIES OUTPUT_NAME chronolog-test-player-tail-cut)
gtest_discover_tests(tail_cut_test TEST_PREFIX "Unit_ChronoPlayer_" PROPERTIES TIMEOUT 120)
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(tail_cut_test DESTINATION tests)
endif()

#------------------------------------------------------------------------------

# KeeperHotFetchClient (GTest) — the hot fetch against the keeper's real
# recording service and against a keeper that never answers, over
# ofi+sockets on 127.0.0.1
add_executable(keeper_hot_fetch_client_test
    chrono_player_keeper_hot_fetch_client_test.cpp
    ${CMAKE_SOURCE_DIR}/src/chrono-keeper/src/AdmissionWindow.cpp
    ${CMAKE_SOURCE_DIR}/src/chrono-player/src/PlaybackService.cpp
    ${CMAKE_SOURCE_DIR}/src/chrono-player/src/PlayerDataStore.cpp
    ${CMAKE_SOURCE_DIR}/src/chrono-player/src/QueryResponseTransferAgent.cpp
)

target_include_directories(keeper_hot_fetch_client_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-rpc/include
    ${CMAKE_SOURCE_DIR}/src/chrono-player/include
    ${CMAKE_SOURCE_DIR}/src/chrono-keeper/include
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/client/cpp/include
)

target_link_libraries(keeper_hot_fetch_client_test PRIVATE
    GTest::gtest_main
    chrono_common
    chronolog_client
    thallium
)

set_target_properties(keeper_hot_fetch_client_test PROPERTIES OUTPUT_NAME chronolog-test-player-keeper-hot-fetch-client)
gtest_discover_tests(keeper_hot_fetch_client_test TEST_PREFIX "Unit_ChronoPlayer_" PROPERTIES TIMEOUT 60 RUN_SERIAL TRUE ENVIRONMENT "FI_TCP_IFACE=lo")
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(keeper_hot_fetch_client_test DESTINATION tests)
endif()

#------------------------------------------------------------------------------

# Client ids in the HDF5 archive (GTest): written and read back at full width,
# and files with the old 32-bit layout still readable
add_executable(archive_client_id_test
    chrono_player_archive_client_id_test.cpp
    ${CMAKE_SOURCE_DIR}/src/chrono-player/src/HDF5ArchiveReadingAgent.cpp
)

target_include_directories(archive_client_id_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-player/include
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/client/cpp/include
    ${HDF5_INCLUDE_DIRS}
)

target_link_directories(archive_client_id_test PRIVATE ${HDF5_LIBRARY_DIRS})
target_link_libraries(archive_client_id_test PRIVATE
    GTest::gtest_main
    chrono_common
    chronolog_client
    thallium
    ${HDF5_LIBRARIES}
)

set_target_properties(archive_client_id_test PROPERTIES OUTPUT_NAME chronolog-test-player-archive-client-id)
gtest_discover_tests(archive_client_id_test TEST_PREFIX "Unit_ChronoPlayer_" PROPERTIES TIMEOUT 60)
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(archive_client_id_test DESTINATION tests)
endif()

#------------------------------------------------------------------------------

# Archive request reply (GTest): an archive read the reading agent cannot use
# still sends the query's response, marked incomplete (#741). Runs a fake
# client query service, a QueryResponseAgent and an ArchiveReadingAgent over
# ofi+sockets on 127.0.0.1.
add_executable(archive_request_reply_test
    chrono_player_archive_request_reply_test.cpp
    ${CMAKE_SOURCE_DIR}/src/chrono-player/src/ArchiveReadingAgent.cpp
    ${CMAKE_SOURCE_DIR}/src/chrono-player/src/HDF5ArchiveReadingAgent.cpp
    ${CMAKE_SOURCE_DIR}/src/chrono-player/src/QueryResponseTransferAgent.cpp
)

target_include_directories(archive_request_reply_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-player/include
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/client/cpp/include
    ${HDF5_INCLUDE_DIRS}
)

target_link_directories(archive_request_reply_test PRIVATE ${HDF5_LIBRARY_DIRS})
target_link_libraries(archive_request_reply_test PRIVATE
    GTest::gtest_main
    chrono_common
    chronolog_client
    chrono_rpc
    thallium
    ${HDF5_LIBRARIES}
)

set_target_properties(archive_request_reply_test PROPERTIES OUTPUT_NAME chronolog-test-player-archive-request-reply)
gtest_discover_tests(archive_request_reply_test TEST_PREFIX "Unit_ChronoPlayer_" PROPERTIES TIMEOUT 60)
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(archive_request_reply_test DESTINATION tests)
endif()

#------------------------------------------------------------------------------

# Archive reader wait (GTest): a request is read as soon as a reader is free, an
# idle agent wakes for nothing and shutdown wakes every reader
add_executable(archive_reader_wait_test
    chrono_player_archive_reader_wait_test.cpp
    ${CMAKE_SOURCE_DIR}/src/chrono-player/src/ArchiveReadingAgent.cpp
    ${CMAKE_SOURCE_DIR}/src/chrono-player/src/HDF5ArchiveReadingAgent.cpp
    ${CMAKE_SOURCE_DIR}/src/chrono-player/src/QueryResponseTransferAgent.cpp
)

target_include_directories(archive_reader_wait_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-player/include
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/client/cpp/include
    ${HDF5_INCLUDE_DIRS}
)

target_link_directories(archive_reader_wait_test PRIVATE ${HDF5_LIBRARY_DIRS})
target_link_libraries(archive_reader_wait_test PRIVATE
    GTest::gtest_main
    chrono_common
    chronolog_client
    chrono_rpc
    thallium
    ${HDF5_LIBRARIES}
)

set_target_properties(archive_reader_wait_test PROPERTIES OUTPUT_NAME chronolog-test-player-archive-reader-wait)
gtest_discover_tests(archive_reader_wait_test TEST_PREFIX "Unit_ChronoPlayer_" PROPERTIES TIMEOUT 60)
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(archive_reader_wait_test DESTINATION tests)
endif()

#------------------------------------------------------------------------------

# Archive visibility (GTest): a replay made after the grapher writes a chunk
# but before the player has seen the new archive file still returns the
# chunk's events. Uses the keeper's real retention store, the replay split, the
# archive reader and the merge.
add_executable(archive_visibility_test
    chrono_player_archive_visibility_test.cpp
    ${CMAKE_SOURCE_DIR}/src/chrono-player/src/HDF5ArchiveReadingAgent.cpp
)

target_include_directories(archive_visibility_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-player/include
    ${CMAKE_SOURCE_DIR}/src/chrono-keeper/include
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/client/cpp/include
    ${HDF5_INCLUDE_DIRS}
)

target_link_directories(archive_visibility_test PRIVATE ${HDF5_LIBRARY_DIRS})
target_link_libraries(archive_visibility_test PRIVATE
    GTest::gtest_main
    chrono_common
    chronolog_client
    thallium
    ${HDF5_LIBRARIES}
)

set_target_properties(archive_visibility_test PROPERTIES OUTPUT_NAME chronolog-test-player-archive-visibility)
gtest_discover_tests(archive_visibility_test TEST_PREFIX "Unit_ChronoPlayer_" PROPERTIES TIMEOUT 60)
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(archive_visibility_test DESTINATION tests)
endif()

#------------------------------------------------------------------------------

# ReplayEventMerge (GTest) — merging archive and keeper events into one replay
# response; header-only, no network needed
add_executable(replay_event_merge_test
    chrono_player_replay_event_merge_test.cpp
)

target_include_directories(replay_event_merge_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-player/include
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/client/cpp/include
)

target_link_libraries(replay_event_merge_test PRIVATE
    GTest::gtest_main
    chronolog_client
    thallium
)

set_target_properties(replay_event_merge_test PROPERTIES OUTPUT_NAME chronolog-test-player-replay-event-merge)
gtest_discover_tests(replay_event_merge_test TEST_PREFIX "Unit_ChronoPlayer_")
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(replay_event_merge_test DESTINATION tests)
endif()

#------------------------------------------------------------------------------

# Numbered archive files (GTest): a replay reads every write of a window, the
# .vlen.N.h5 files as well as the first one
add_executable(archive_numbered_files_test
    chrono_player_archive_numbered_files_test.cpp
    ${CMAKE_SOURCE_DIR}/src/chrono-player/src/HDF5ArchiveReadingAgent.cpp
)

target_include_directories(archive_numbered_files_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-player/include
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/client/cpp/include
    ${HDF5_INCLUDE_DIRS}
)

target_link_directories(archive_numbered_files_test PRIVATE ${HDF5_LIBRARY_DIRS})
target_link_libraries(archive_numbered_files_test PRIVATE
    GTest::gtest_main
    chrono_common
    chronolog_client
    thallium
    ${HDF5_LIBRARIES}
)

set_target_properties(archive_numbered_files_test PROPERTIES OUTPUT_NAME chronolog-test-player-archive-numbered-files)
gtest_discover_tests(archive_numbered_files_test TEST_PREFIX "Unit_ChronoPlayer_" PROPERTIES TIMEOUT 60)
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(archive_numbered_files_test DESTINATION tests)
endif()

#------------------------------------------------------------------------------

# Player ArchiveReaders conf (GTest): where the archive is
add_executable(player_reader_conf_test
    chrono_player_reader_conf_test.cpp
    ${CMAKE_SOURCE_DIR}/src/chrono-player/src/ChronoPlayerConfiguration.cpp
)

target_include_directories(player_reader_conf_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-player/include
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/client/cpp/include
)

target_link_libraries(player_reader_conf_test PRIVATE
    GTest::gtest_main
    chrono_common
    chronolog_client
)

set_target_properties(player_reader_conf_test PROPERTIES OUTPUT_NAME chronolog-test-player-reader-conf)
gtest_discover_tests(player_reader_conf_test TEST_PREFIX "Unit_ChronoPlayer_")
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(player_reader_conf_test DESTINATION tests)
endif()

#------------------------------------------------------------------------------

# Archive manifest index (GTest): a replay finds files through the graphers'
# manifest logs, and the flat files of an archive from before the manifest
add_executable(archive_manifest_index_test
    chrono_player_archive_manifest_index_test.cpp
    ${CMAKE_SOURCE_DIR}/src/chrono-player/src/HDF5ArchiveReadingAgent.cpp
)

target_include_directories(archive_manifest_index_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-player/include
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/client/cpp/include
    ${HDF5_INCLUDE_DIRS}
)

target_link_directories(archive_manifest_index_test PRIVATE ${HDF5_LIBRARY_DIRS})
target_link_libraries(archive_manifest_index_test PRIVATE
    GTest::gtest_main
    chrono_common
    chronolog_client
    thallium
    ${HDF5_LIBRARIES}
)

set_target_properties(archive_manifest_index_test PROPERTIES OUTPUT_NAME chronolog-test-player-archive-manifest-index)
gtest_discover_tests(archive_manifest_index_test TEST_PREFIX "Unit_ChronoPlayer_" PROPERTIES TIMEOUT 60)
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(archive_manifest_index_test DESTINATION tests)
endif()

#------------------------------------------------------------------------------

# Bounded archive reads (GTest): reads a story's archived ranges in start-time
# order up to max_events and returns the next unread start time
add_executable(archive_bounded_read_test
    chrono_player_archive_bounded_read_test.cpp
    ${CMAKE_SOURCE_DIR}/src/chrono-player/src/HDF5ArchiveReadingAgent.cpp
)

target_include_directories(archive_bounded_read_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-player/include
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/client/cpp/include
    ${HDF5_INCLUDE_DIRS}
)

target_link_directories(archive_bounded_read_test PRIVATE ${HDF5_LIBRARY_DIRS})
target_link_libraries(archive_bounded_read_test PRIVATE
    GTest::gtest_main
    chrono_common
    chronolog_client
    thallium
    ${HDF5_LIBRARIES}
)

set_target_properties(archive_bounded_read_test PROPERTIES OUTPUT_NAME chronolog-test-player-archive-bounded-read)
gtest_discover_tests(archive_bounded_read_test TEST_PREFIX "Unit_ChronoPlayer_" PROPERTIES TIMEOUT 60)
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(archive_bounded_read_test DESTINATION tests)
endif()

#------------------------------------------------------------------------------

# Pipeline retirement (GTest): a stopped story keeps its player pipeline for the
# whole inactive delay
add_executable(player_pipeline_retirement_test
    player_pipeline_retirement_test.cpp
    ${CMAKE_SOURCE_DIR}/src/chrono-player/src/PlayerDataStore.cpp
)

target_include_directories(player_pipeline_retirement_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-player/include
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/client/cpp/include
)

target_link_libraries(player_pipeline_retirement_test PRIVATE
    GTest::gtest_main
    chrono_common
    chronolog_client
    thallium
)

set_target_properties(player_pipeline_retirement_test PROPERTIES OUTPUT_NAME chronolog-test-player-pipeline-retirement)
gtest_discover_tests(player_pipeline_retirement_test TEST_PREFIX "Unit_ChronoPlayer_" PROPERTIES TIMEOUT 60)
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(player_pipeline_retirement_test DESTINATION tests)
endif()

#------------------------------------------------------------------------------

# Story keeper roster (GTest): a later roster adds keepers and never drops one
add_executable(player_story_keepers_test
    player_story_keepers_test.cpp
    ${CMAKE_SOURCE_DIR}/src/chrono-player/src/PlayerDataStore.cpp
)

target_include_directories(player_story_keepers_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-player/include
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/client/cpp/include
)

target_link_libraries(player_story_keepers_test PRIVATE
    GTest::gtest_main
    chrono_common
    chronolog_client
    thallium
)

set_target_properties(player_story_keepers_test PROPERTIES OUTPUT_NAME chronolog-test-player-story-keepers)
gtest_discover_tests(player_story_keepers_test TEST_PREFIX "Unit_ChronoPlayer_" PROPERTIES TIMEOUT 60)
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(player_story_keepers_test DESTINATION tests)
endif()

add_executable(player_rpc_policy_configuration_test
    rpc_policy_configuration_test.cpp
    ${CMAKE_SOURCE_DIR}/src/chrono-player/src/ChronoPlayerConfiguration.cpp
)
target_include_directories(player_rpc_policy_configuration_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-player/include
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/client/cpp/include
)
target_link_libraries(player_rpc_policy_configuration_test PRIVATE GTest::gtest_main chrono_common chronolog_client)
gtest_discover_tests(player_rpc_policy_configuration_test TEST_PREFIX "Unit_ChronoPlayer_")
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(player_rpc_policy_configuration_test DESTINATION tests)
endif()

add_executable(player_query_quiescence_test
    player_query_quiescence_test.cpp
    ${CMAKE_SOURCE_DIR}/src/chrono-player/src/QueryResponseTransferAgent.cpp
)
target_include_directories(player_query_quiescence_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-player/include
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/client/cpp/include
)
target_link_libraries(player_query_quiescence_test PRIVATE GTest::gtest_main chrono_common chronolog_client thallium)
gtest_discover_tests(player_query_quiescence_test
    TEST_PREFIX "Unit_ChronoPlayer_"
    PROPERTIES TIMEOUT 60 RUN_SERIAL TRUE ENVIRONMENT "FI_TCP_IFACE=lo"
)

add_executable(player_dead_receiver_forward_test
    player_dead_receiver_forward_test.cpp
    ${CMAKE_SOURCE_DIR}/src/chrono-player/src/QueryResponseTransferAgent.cpp
)
target_include_directories(player_dead_receiver_forward_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-player/include
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/client/cpp/include
)
target_link_libraries(player_dead_receiver_forward_test PRIVATE GTest::gtest_main chrono_common chronolog_client thallium)
gtest_discover_tests(player_dead_receiver_forward_test
    TEST_PREFIX "Unit_ChronoPlayer_"
    PROPERTIES TIMEOUT 30 RUN_SERIAL TRUE ENVIRONMENT "FI_TCP_IFACE=lo"
)
