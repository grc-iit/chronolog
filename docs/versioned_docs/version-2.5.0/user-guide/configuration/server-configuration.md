---
sidebar_position: 2
title: "Server Configuration"
---

# Default Configuration File

ChronoLog executables require a configuration file to initialize and define various parameters and behaviors. The default configuration file template, `default_conf.json.in`, contains all necessary settings. It is installed as `conf/default-chrono-conf.json`. Modify this file to suit your specific deployment and operational preferences.

The configuration file is divided into sections for different components of ChronoLog. Each section contains common settings, such as **RPC configuration** and **logging options**, as well as component-specific configurations. Below, we explain the common fields first, followed by details specific to each component.

---

### Common Fields in All Components

1. **RPC Configuration (`rpc`)**:
    - **`protocol_conf`**: Defines the protocol configuration, e.g., `ofi+sockets`.
    - **`service_ip`**: IP address of the service.
    - **`service_base_port`**: Base port number for communication.
    - **`service_provider_id`**: A unique identifier for the RPC service.

2. **Monitoring Configuration (`Monitoring.monitor`)**:
    - **`type`**: Type of logging, such as `file`.
    - **`file`**: Name of the log file.
    - **`level`**: Logging verbosity level, e.g., `debug`, `info`, or `warning`.
    - **`filesize`**: Maximum size of log files in bytes before rotation.
    - **`filenum`**: Number of log backups to retain.
    - **`flushlevel`**: Minimum log level that triggers a flush to disk.

---

### Component-Specific Sections

#### **Clock Configuration (`clock`)**
- **`clocksource_type`**: Parsed clock name. Clients timestamp events with `std::chrono::high_resolution_clock`.
- **`drift_cal_sleep_sec`**: Parsed calibration interval in seconds. Calibration does not run.
- **`drift_cal_sleep_nsec`**: Parsed nanoseconds added to the calibration interval.

#### **Authentication (`authentication`)**
- **`auth_type`**: Parsed authentication name. No RBAC is enforced.
- **`module_location`**: Parsed module path. No module is loaded.

#### **ChronoVisor Configuration (`chrono_visor`)**
- **`VisorClientPortalService`**: Specifies the RPC configuration used for the Visor-Client Portal Service. This service is responsible for facilitating communication between the ChronoVisor and its clients.
- **`VisorKeeperRegistryService`**: Specifies the RPC configuration used for the Visor-Keeper Registry Service. This service is responsible for registering and managing ChronoKeepers in the ChronoVisor's ecosystem.
- **`delayed_data_admin_exit_in_secs`**: Specifies the delay (in seconds) before the data admin service exits gracefully. This allows ongoing processes to complete before shutdown.

#### **ChronoKeeper Configuration (`chrono_keeper`)**
- **`RecordingGroup`**: Identifier for the recording group used by the ChronoKeeper. It defines a logical grouping of data for storage and retrieval.
- **`KeeperRecordingService`**: Specifies the RPC configuration used for the Keeper Recording Service, which handles the recording of data into the storage system.
- **`KeeperDataStoreAdminService`**: Specifies the RPC configuration used for the Keeper Data Store Administration Service, which manages administrative tasks related to the ChronoKeeper's data store.
- **`VisorKeeperRegistryService`**: Specifies the RPC configuration used for the Visor-Keeper Registry Service, enabling communication between the ChronoKeeper and the ChronoVisor.
- **`KeeperGrapherDrainService`**: Specifies the RPC configuration used for the Keeper-Grapher Drain Service, which handles data transfers between the ChronoKeeper and the ChronoGrapher.
- **`story_files_dir`**: Directory path for storing story-related files. The ChronoKeeper reads this key but does not write story files there; it logs chunks and drains them to the ChronoGrapher.

#### **ChronoGrapher Configuration (`chrono_grapher`)**
- **`RecordingGroup`**: Identifier for the recording group used by the ChronoGrapher. It defines a logical grouping of data for storage and retrieval.
- **`KeeperGrapherDrainService`**: Specifies the RPC configuration used for the Keeper-Grapher Drain Service, which transfers data from the ChronoKeeper to the ChronoGrapher.
- **`DataStoreAdminService`**: Specifies the RPC configuration used for the Data Store Administration Service, which manages administrative tasks related to the ChronoGrapher's data store.
- **`VisorRegistryService`**: Specifies the RPC configuration used for the Visor Registry Service, which facilitates communication between the ChronoGrapher and the ChronoVisor.
- **`DataStoreInternals`**: Internal settings for the ChronoGrapher's data store. For example:
    - **`max_story_chunk_size`**: Maximum size (in bytes) of individual story chunks to optimize performance and storage efficiency.
- **`Extractors`**:
    - **`story_files_dir`**: Directory for storing extracted story files used during data retrieval.

#### **ChronoPlayer Configuration (`chrono_player`)**
- **`RecordingGroup`**: Identifier for the recording group used by the ChronoPlayer. It defines a logical grouping of data for playback.
- **`PlayerStoreAdminService`**: Specifies the RPC configuration used for the Player Store Administration Service, which manages playback-related administrative tasks.
- **`PlaybackQueryService`**: Specifies the RPC configuration used for the Playback Query Service, which processes data queries for playback.
- **`VisorRegistryService`**: Specifies the RPC configuration used for the Visor Registry Service, which enables communication between the ChronoPlayer and the ChronoVisor.

#### **ChronoClient Configuration (`chrono_client`)**
This section is not part of the server file. It is in the separate client file, installed as `conf/default-chrono-client-conf.json`.
- **`VisorClientPortalService`**: Specifies the RPC configuration used for the Visor-Client Portal Service. This service manages communication between the ChronoClient and the ChronoVisor.

---
