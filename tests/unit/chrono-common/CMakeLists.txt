cmake_minimum_required(VERSION 3.25)

find_package(HDF5 REQUIRED COMPONENTS C CXX)
find_package(GTest REQUIRED)
find_package(Thallium REQUIRED)
include(GoogleTest)

#------------------------------------------------------------------------------
# chrono_common unit tests (GTest and standalone executables)
#------------------------------------------------------------------------------

# StoryChunk (GTest)
add_executable(story_chunk_test
    chrono_common_story_chunk_test.cpp
)

target_include_directories(story_chunk_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/src/chrono-rpc/include
    ${CMAKE_SOURCE_DIR}/client/cpp/include
)

target_link_libraries(story_chunk_test PRIVATE
    GTest::gtest_main
    chrono_common
    chronolog_client
)

set_target_properties(story_chunk_test PROPERTIES OUTPUT_NAME chronolog-test-common-story-chunk)
gtest_discover_tests(story_chunk_test TEST_PREFIX "Unit_ChronoCommon_")
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(story_chunk_test DESTINATION tests)
endif()

# Conf template (GTest): the timing relationships the shipped template must keep
add_executable(conf_template_test
    chrono_common_conf_template_test.cpp
)

target_include_directories(conf_template_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/client/cpp/include
)

target_compile_definitions(conf_template_test PRIVATE
    CHRONOLOG_CONF_TEMPLATE="${CMAKE_SOURCE_DIR}/conf/default_conf.json.in"
)

target_link_libraries(conf_template_test PRIVATE
    GTest::gtest_main
    chrono_common
    chronolog_client
)

set_target_properties(conf_template_test PROPERTIES OUTPUT_NAME chronolog-test-common-conf-template)
gtest_discover_tests(conf_template_test TEST_PREFIX "Unit_ChronoCommon_")
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(conf_template_test DESTINATION tests)
endif()

# DataStoreConf (GTest): the DataStoreInternals knobs and their range checks
add_executable(data_store_conf_test
    chrono_common_data_store_conf_test.cpp
)

target_include_directories(data_store_conf_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/client/cpp/include
)

target_link_libraries(data_store_conf_test PRIVATE
    GTest::gtest_main
    chrono_common
    chronolog_client
)

set_target_properties(data_store_conf_test PROPERTIES OUTPUT_NAME chronolog-test-common-data-store-conf)
gtest_discover_tests(data_store_conf_test TEST_PREFIX "Unit_ChronoCommon_")
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(data_store_conf_test DESTINATION tests)
endif()

# IngestWindowConfig (GTest): the keeper's ingest window mode and bounds
add_executable(ingest_window_config_test
    chrono_common_ingest_window_config_test.cpp
)

target_include_directories(ingest_window_config_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/client/cpp/include
)

target_compile_definitions(ingest_window_config_test PRIVATE
    CHRONOLOG_CONF_TEMPLATE="${CMAKE_SOURCE_DIR}/conf/default_conf.json.in"
)

target_link_libraries(ingest_window_config_test PRIVATE
    GTest::gtest_main
    chrono_common
    chronolog_client
)

set_target_properties(ingest_window_config_test PROPERTIES OUTPUT_NAME chronolog-test-common-ingest-window-config)
gtest_discover_tests(ingest_window_config_test TEST_PREFIX "Unit_ChronoCommon_")
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(ingest_window_config_test DESTINATION tests)
endif()

# StoryPipeline (GTest)
add_executable(story_pipeline_test
    chrono_common_story_pipeline_test.cpp
)

target_include_directories(story_pipeline_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/client/cpp/include
)

target_link_libraries(story_pipeline_test PRIVATE
    GTest::gtest_main
    chrono_common
    chronolog_client
)

set_target_properties(story_pipeline_test PROPERTIES OUTPUT_NAME chronolog-test-common-story-pipeline)
# mergeEvents regressions show up as hangs; fail them fast instead of at the
# ctest default of 1500 s
gtest_discover_tests(story_pipeline_test TEST_PREFIX "Unit_ChronoCommon_" PROPERTIES TIMEOUT 60)
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(story_pipeline_test DESTINATION tests)
endif()

# ExtractionChainConfiguration (standalone, custom main -- NOT a GTest binary)
add_executable(extraction_chain_config_test
    chrono_common_extraction_chain_config_test.cpp
)

target_include_directories(extraction_chain_config_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/client/cpp/include
)

target_link_libraries(extraction_chain_config_test PRIVATE
    GTest::gtest_main
    chrono_common
    chronolog_client
)

set_target_properties(extraction_chain_config_test PROPERTIES OUTPUT_NAME chronolog-test-common-extraction-chain-config)

add_test(NAME Unit_ChronoCommon_ExtractionChainConfig COMMAND extraction_chain_config_test)
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(extraction_chain_config_test DESTINATION tests)
endif()

#------------------------------------------------------------------------------
# StoryChunkExtractionModule (GTest) — the drain loop's contract with its
# chain; Argobots only, no network needed
#------------------------------------------------------------------------------

add_executable(extraction_module_test
    chrono_common_extraction_module_test.cpp
)

target_include_directories(extraction_module_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/client/cpp/include
)

target_link_libraries(extraction_module_test PRIVATE
    GTest::gtest_main
    chrono_common
    chronolog_client
    thallium
)

set_target_properties(extraction_module_test PROPERTIES OUTPUT_NAME chronolog-test-common-extraction-module)
# a lost chunk or a missed wakeup in the drain loop shows up as a hang
gtest_discover_tests(extraction_module_test TEST_PREFIX "Unit_ChronoCommon_" PROPERTIES TIMEOUT 60)
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(extraction_module_test DESTINATION tests)
endif()

# StoryChunkWriter (GTest): how a window reaches the archive -- written through a
# temporary name and moved into place, and opened without HDF5 file locking
add_executable(story_chunk_writer_test
    chrono_common_story_chunk_writer_test.cpp
)

target_include_directories(story_chunk_writer_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${HDF5_INCLUDE_DIRS}
)

target_link_directories(story_chunk_writer_test PRIVATE ${HDF5_LIBRARY_DIRS})

target_link_libraries(story_chunk_writer_test PRIVATE
    GTest::gtest_main
    chrono_common
    chronolog_client
    ${HDF5_LIBRARIES}
)

set_target_properties(story_chunk_writer_test PROPERTIES OUTPUT_NAME chronolog-test-common-story-chunk-writer)
gtest_discover_tests(story_chunk_writer_test TEST_PREFIX "Unit_ChronoCommon_")
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(story_chunk_writer_test DESTINATION tests)
endif()

# ArchiveManifest (GTest): record encoding, one log per grapher, reading a log's tail
add_executable(archive_manifest_test
    chrono_common_archive_manifest_test.cpp
)

target_include_directories(archive_manifest_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/client/cpp/include
)

target_link_libraries(archive_manifest_test PRIVATE
    GTest::gtest_main
    chrono_common
    chronolog_client
    thallium
)

set_target_properties(archive_manifest_test PROPERTIES OUTPUT_NAME chronolog-test-common-archive-manifest)
gtest_discover_tests(archive_manifest_test TEST_PREFIX "Unit_ChronoCommon_")
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(archive_manifest_test DESTINATION tests)
endif()

# answerChunkSender (GTest): a failed answer to a chunk sender does not leave
# the grapher's or the player's receive_story_chunk
add_executable(chunk_sender_answer_test
    chrono_common_chunk_sender_answer_test.cpp
)

target_include_directories(chunk_sender_answer_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
)

target_compile_definitions(chunk_sender_answer_test PRIVATE
    CHRONOLOG_GRAPHER_RECORDING_SERVICE="${CMAKE_SOURCE_DIR}/src/chrono-grapher/include/GrapherRecordingService.h"
    CHRONOLOG_CHUNK_CONSUMER_SERVICE="${CMAKE_SOURCE_DIR}/src/chrono-common/include/StoryChunkConsumerService.h"
    CHRONOLOG_KEEPER_RECORDING_SERVICE="${CMAKE_SOURCE_DIR}/src/chrono-keeper/include/KeeperRecordingService.h"
)

target_link_libraries(chunk_sender_answer_test PRIVATE
    GTest::gtest_main
    chrono_common
    chronolog_client
    thallium
)

set_target_properties(chunk_sender_answer_test PROPERTIES OUTPUT_NAME chronolog-test-common-chunk-sender-answer)
gtest_discover_tests(chunk_sender_answer_test TEST_PREFIX "Unit_ChronoCommon_")
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(chunk_sender_answer_test DESTINATION tests)
endif()

# RDMATransferAgent lifetime (GTest, #707): deleting one agent leaves the other
# agents of its engine working. Two grapher receive services over ofi+sockets on
# 127.0.0.1.
add_executable(rdma_transfer_agent_lifetime_test
    chrono_common_rdma_transfer_agent_lifetime_test.cpp
    ${CMAKE_SOURCE_DIR}/src/chrono-grapher/src/WatermarkReportPublisher.cpp
)

target_include_directories(rdma_transfer_agent_lifetime_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-grapher/include
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/client/cpp/include
)

target_link_libraries(rdma_transfer_agent_lifetime_test PRIVATE
    GTest::gtest_main
    chrono_common
    chronolog_client
    chrono_rpc
    thallium
)

set_target_properties(rdma_transfer_agent_lifetime_test PROPERTIES OUTPUT_NAME chronolog-test-common-rdma-transfer-agent-lifetime)
gtest_discover_tests(rdma_transfer_agent_lifetime_test TEST_PREFIX "Unit_ChronoCommon_" PROPERTIES TIMEOUT 60)
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(rdma_transfer_agent_lifetime_test DESTINATION tests)
endif()

# StoryChunkExtractorCSV (GTest): an empty window leaves no file behind
add_executable(chunk_extractor_csv_test
    chrono_common_chunk_extractor_csv_test.cpp
)

target_include_directories(chunk_extractor_csv_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
)

target_link_libraries(chunk_extractor_csv_test PRIVATE
    GTest::gtest_main
    chrono_common
    chronolog_client
)

set_target_properties(chunk_extractor_csv_test PROPERTIES OUTPUT_NAME chronolog-test-common-chunk-extractor-csv)
gtest_discover_tests(chunk_extractor_csv_test TEST_PREFIX "Unit_ChronoCommon_")
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(chunk_extractor_csv_test DESTINATION tests)
endif()

add_executable(extraction_lifecycle_test extraction_lifecycle_test.cpp)
target_link_libraries(extraction_lifecycle_test PRIVATE GTest::gtest_main chrono_common chronolog_client thallium)
gtest_discover_tests(extraction_lifecycle_test TEST_PREFIX "Unit_ChronoCommon_" PROPERTIES TIMEOUT 15)

# Pure managed-stop proof binding; no native initialization or daemon retirement.
add_executable(managed_stop_barrier_test managed_stop_barrier_test.cpp)
target_include_directories(managed_stop_barrier_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include ${CMAKE_SOURCE_DIR}/client/cpp/include)
target_link_libraries(managed_stop_barrier_test PRIVATE GTest::gtest_main chrono_common chronolog_client)
gtest_discover_tests(managed_stop_barrier_test TEST_PREFIX "Unit_ChronoCommon_")
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(managed_stop_barrier_test DESTINATION tests)
endif()

# Daemon status publication on owned runtime work; std-only, no native runtime.
add_executable(lifecycle_publisher_test lifecycle_publisher_test.cpp)
target_include_directories(lifecycle_publisher_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include ${CMAKE_SOURCE_DIR}/client/cpp/include)
target_link_libraries(lifecycle_publisher_test PRIVATE GTest::gtest_main chrono_common chronolog_client)
gtest_discover_tests(lifecycle_publisher_test TEST_PREFIX "Unit_ChronoCommon_" PROPERTIES TIMEOUT 30)

# When a daemon begins the next round of a stop; the test passes the time.
add_executable(stop_rounds_test stop_rounds_test.cpp)
target_include_directories(stop_rounds_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include ${CMAKE_SOURCE_DIR}/client/cpp/include)
target_link_libraries(stop_rounds_test PRIVATE GTest::gtest_main chrono_common chronolog_client)
gtest_discover_tests(stop_rounds_test TEST_PREFIX "Unit_ChronoCommon_")

add_executable(extraction_configuration_ownership_test extraction_configuration_ownership_test.cpp)
target_include_directories(extraction_configuration_ownership_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include ${CMAKE_SOURCE_DIR}/client/cpp/include)
target_link_libraries(extraction_configuration_ownership_test PRIVATE GTest::gtest_main chrono_common chronolog_client)
gtest_discover_tests(extraction_configuration_ownership_test TEST_PREFIX "Unit_ChronoCommon_")
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(extraction_configuration_ownership_test DESTINATION tests)
endif()

# Crc32c (GTest): the SSE4.2 path and the boost fallback agree
add_executable(crc32c_test
    chrono_common_crc32c_test.cpp
)

target_include_directories(crc32c_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
)

target_link_libraries(crc32c_test PRIVATE
    GTest::gtest_main
    chrono_common
)

set_target_properties(crc32c_test PROPERTIES OUTPUT_NAME chronolog-test-common-crc32c)
gtest_discover_tests(crc32c_test TEST_PREFIX "Unit_ChronoCommon_")
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(crc32c_test DESTINATION tests)
endif()

# LogEventCodec (GTest): the byte layout of a keeper WAL event, and how a cut,
# oversized or newer-version encoding is refused
add_executable(log_event_codec_test
    chrono_common_log_event_codec_test.cpp
)

target_include_directories(log_event_codec_test PRIVATE
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
    ${CMAKE_SOURCE_DIR}/client/cpp/include
)

target_link_libraries(log_event_codec_test PRIVATE
    GTest::gtest_main
    chrono_common
)

set_target_properties(log_event_codec_test PROPERTIES OUTPUT_NAME chronolog-test-common-log-event-codec)
gtest_discover_tests(log_event_codec_test TEST_PREFIX "Unit_ChronoCommon_")
if(CHRONOLOG_INSTALL_TESTS)
    chronolog_install_target(log_event_codec_test DESTINATION tests)
endif()
