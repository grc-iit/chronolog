cmake_minimum_required(VERSION 3.25)

find_package(GTest REQUIRED)
include(GoogleTest)

add_test(NAME Unit_Deploy_ArchiveCleanup
    COMMAND bash ${CMAKE_CURRENT_SOURCE_DIR}/deploy_archive_cleanup_test.sh ${CMAKE_SOURCE_DIR})
add_test(NAME Unit_Deploy_ClusterWal
    COMMAND bash ${CMAKE_CURRENT_SOURCE_DIR}/deploy_cluster_wal_test.sh ${CMAKE_SOURCE_DIR})
add_test(NAME Unit_Deploy_LocalWal
    COMMAND bash ${CMAKE_CURRENT_SOURCE_DIR}/deploy_local_wal_test.sh ${CMAKE_SOURCE_DIR})
add_test(NAME Unit_Deploy_WalDirProbe
    COMMAND bash ${CMAKE_CURRENT_SOURCE_DIR}/wal_dir_probe_test.sh ${CMAKE_SOURCE_DIR})
add_test(NAME Unit_Deploy_ClockCheck
    COMMAND bash ${CMAKE_CURRENT_SOURCE_DIR}/deploy_clock_check_test.sh ${CMAKE_SOURCE_DIR})
add_test(NAME Unit_Deploy_ChronoMcpOffline
    COMMAND bash ${CMAKE_CURRENT_SOURCE_DIR}/deploy_chrono_mcp_offline_test.sh ${CMAKE_SOURCE_DIR})
# The clio memory demo against stub chronolog-mcp and model CLIs: no deploy, no model, about 70 s.
add_test(NAME Unit_ChronoMCP_ClioMemoryOffline
    COMMAND bash ${CMAKE_SOURCE_DIR}/plugins/chrono-mcp/demo/clio_memory_offline.sh)
set_tests_properties(Unit_ChronoMCP_ClioMemoryOffline PROPERTIES TIMEOUT 300)
add_test(NAME Unit_Performance_ArchiveCleanup
    COMMAND bash ${CMAKE_CURRENT_SOURCE_DIR}/performance_archive_cleanup_test.sh ${CMAKE_SOURCE_DIR})
add_test(NAME Unit_NFS_ComposeOverride
    COMMAND bash ${CMAKE_CURRENT_SOURCE_DIR}/nfs_compose_override_test.sh ${CMAKE_SOURCE_DIR})
add_test(NAME Unit_NFS_ServerDryRun
    COMMAND bash ${CMAKE_CURRENT_SOURCE_DIR}/nfs_server_dry_run_test.sh ${CMAKE_SOURCE_DIR})
add_test(NAME Unit_NFS_Classify
    COMMAND bash ${CMAKE_CURRENT_SOURCE_DIR}/nfs_classify_test.sh ${CMAKE_SOURCE_DIR})
add_test(NAME Unit_NFS_Args
    COMMAND bash ${CMAKE_CURRENT_SOURCE_DIR}/nfs_args_test.sh ${CMAKE_SOURCE_DIR})
add_test(NAME Unit_LocalCI_BadNfsProfile
    COMMAND bash ${CMAKE_CURRENT_SOURCE_DIR}/local_ci_bad_profile_test.sh ${CMAKE_SOURCE_DIR})
find_package(Python3 COMPONENTS Interpreter)
if(Python3_Interpreter_FOUND)
    add_test(NAME Unit_LocalCI_TaskClaims
        COMMAND ${Python3_EXECUTABLE} -B ${CMAKE_SOURCE_DIR}/tests/distributed/task-claims/test_claim_test.py)
    set_tests_properties(Unit_LocalCI_TaskClaims PROPERTIES TIMEOUT 120)
    add_test(NAME Unit_TaskClaimSpeed
        COMMAND ${Python3_EXECUTABLE} -B ${CMAKE_SOURCE_DIR}/tests/performance/test_task_claim_speed.py)
    set_tests_properties(Unit_TaskClaimSpeed PROPERTIES TIMEOUT 300)
endif()

#------------------------------------------------------------------------------
# Unit test subdirectories (one component per folder)
#------------------------------------------------------------------------------
add_subdirectory(chrono-rpc)
add_subdirectory(chrono-common)
add_subdirectory(chrono-grapher)
add_subdirectory(chrono-keeper)
add_subdirectory(chrono-player)
add_subdirectory(chrono-visor)
add_subdirectory(chronokvs)
add_subdirectory(chronolog-client)
add_subdirectory(chronopubsub)
add_subdirectory(chronosql)
