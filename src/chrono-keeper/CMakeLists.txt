cmake_minimum_required(VERSION 3.25)

find_package(Thallium REQUIRED)

#------------------------------------------------------------------------------
# ChronoKeeper Executable
#------------------------------------------------------------------------------
add_executable(chrono_keeper)

target_include_directories(chrono_keeper PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/include
    ${CMAKE_SOURCE_DIR}/src/chrono-common/include
)

target_sources(chrono_keeper PRIVATE
    src/ChronoKeeperInstance.cpp
    src/ChronoKeeperConfiguration.cpp
    src/AdmissionFloorFile.cpp
    src/AdmissionWindow.cpp
    src/KeeperStoryPipeline.cpp
    src/KeeperDataStore.cpp
    src/KeeperDurableWriter.cpp
    src/DualEndpointChunkExtractorRDMA.cpp
    src/WalFileSink.cpp
    src/WalReleaseTracker.cpp
    src/WalFormat.cpp
    src/WalSegmentManager.cpp
    src/WalRecovery.cpp
    src/KeeperWal.cpp
)

target_link_libraries(chrono_keeper
    PRIVATE
        chrono_common
        chronolog_client
        thallium
)

set_target_properties(chrono_keeper PROPERTIES
    OUTPUT_NAME chrono-keeper
    BUILD_WITH_INSTALL_RPATH TRUE
    SKIP_BUILD_RPATH TRUE
)

#------------------------------------------------------------------------------
# Install binary
#------------------------------------------------------------------------------
chronolog_install_target(chrono_keeper)

# Configuration file is installed by ChronoVisor to avoid duplication
