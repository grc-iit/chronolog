---
sidebar_position: 4
title: "Running Tests"
---

# Running Tests

ChronoLog's tests come in three groups:

- **CTest entries** in the build tree. Unit, communication and overhead tests need nothing running; most integration tests start in-process servers, while the end-to-end tests and the integration tests listed under [Tests that need a running deployment](#tests-that-need-a-running-deployment) need one.
- **Integration scripts** in `tests/integration/*.sh` that deploy their own daemons, run a scenario and stop them. They are not registered with CTest.
- **The distributed pipeline**, a 7-container deployment that CI runs on every pull request and that `docker/local_distributed_ci.sh` runs locally. See [CI/CD](../guidelines/ci-cd.md).

A Debug build registers 2529 CTest entries: 2216 unit tests, 8 functional tests (5 disabled), 200 integration tests, 12 end-to-end tests and their fixtures, 4 package discovery tests, 84 communication tests and 5 overhead tests. `ctest -N` lists them for your build; a Release build has fewer, because some logger tests exist only in Debug.

---

## How to Run Tests

### Unit tests

Build through the deploy script, then run CTest in the build directory. The script builds into `<build dir>/<build type>`, so the path ends in `Debug`:

```bash
tools/deploy/local_single_user_deploy.sh -b -t Debug
tools/deploy/local_single_user_deploy.sh -i -t Debug

ctest --test-dir ~/chronolog-build/Debug -R 'Unit_' --output-on-failure -j4
```

The unit tests need no running daemons. Neither do the communication tests and the integration tests named `Integration_Client*Deadline`, `Integration_ChronologNativeRuntime`, `Integration_ChronologRegistryLifecycle` and `Integration_ChronologRpcColdLifecycle`: they run their own engines in the test process, over both `ofi+sockets` and `ofi+tcp` on loopback (set `FI_TCP_IFACE=lo` if the tcp provider picks another interface). Run them with the unit tests: `ctest -R 'Unit_|Communication_|Integration_(Client[A-Za-z]+Deadline|Chronolog)'`. A few bind a fixed loopback port (`Unit_ChronoCommon_ExtractionChainConfig` uses 2225), so stop a local deployment or another test run that holds it. Some binaries get their library paths only at install, so install before running CTest.

Other useful forms:

```bash
ctest --test-dir ~/chronolog-build/Debug -N                       # list without running
ctest --test-dir ~/chronolog-build/Debug -R 'Unit_ChronoPlayer_'  # one component
ctest --test-dir ~/chronolog-build/Debug -R 'ArchiveManifest'     # any name matching a regex
```

GTest suites are registered case by case, so `-R Unit_ChronoCommon_StoryChunk_` runs all 47 StoryChunk cases (`-R Unit_ChronoCommon_StoryChunk` also matches the 5 `Unit_ChronoCommon_StoryChunkSerialization.*` cases from the same file).

### Tests that need a running deployment

The `Integration_Client_*`, `Integration_KeeperGrapher_*`, plugin `Integration_` and `EndToEnd_` entries connect to a running ChronoLog. Start one first, then run them:

```bash
~/chronolog-install/chronolog/tools/deploy/deploy_local.sh -d -w ~/chronolog-install/chronolog -k 2 -r 1
ctest --test-dir ~/chronolog-build/Debug -R 'Integration_Client_|EndToEnd_' --output-on-failure
~/chronolog-install/chronolog/tools/deploy/deploy_local.sh -s -w ~/chronolog-install/chronolog
```

The local pipeline in CI runs the whole CTest set against a single-host deployment of 5 keepers and 3 recording groups. The `Communication_` and `Overhead_` entries start their own processes and need no deployment.

### Disabled tests

These are registered but excluded from the default run. Force one with `ctest -R <name>`:

| CTest Name | Source File |
|---|---|
| `Functional_ChronoKeeper_ExtractionChain` | `tests/functional/chrono-keeper/chrono_keeper_extraction_chain_test.cpp` |
| `Functional_ChronoGrapher_ExtractionChain` | `tests/functional/chrono-grapher/chrono_grapher_extraction_chain_test.cpp` |
| `Functional_ChronoPlayer_ChunkConsumer` | `tests/functional/chrono-player/story_chunk_consumer_service_test.cpp` |
| `Functional_ChronoPlayer_QueryResponseAgent` | `tests/functional/chrono-player/chrono_player_transfer_agent_test.cpp` |
| `Functional_ChronoPlayer_PlaybackServiceLifecycle` | `tests/functional/chrono-player/chrono_player_playback_service_test.cpp` |

---

## Unit Tests

One row per test binary. **Cases** is the number of CTest entries it registers.

### Common (`tests/unit/chrono-common/`)

| CTest prefix | Cases | Source File | What it covers |
|---|---:|---|---|
| `Unit_ChronoCommon_StoryChunk_`, `Unit_ChronoCommon_StoryChunkSerialization.`, `..._StoryChunkEventSeries.` | 56 | `chrono_common_story_chunk_test.cpp` | Inserting, merging, erasing and extracting events in a StoryChunk, including window boundaries and duplicates |
| `Unit_ChronoCommon_StoryPipeline_` | 39 | `chrono_common_story_pipeline_test.cpp` | The story pipeline's timeline: chunk allocation, ingestion, decay, prepend/append, finalize, receipts and incarnation numbers |
| `Unit_ChronoCommon_ArchiveManifest` | 34 | `chrono_common_archive_manifest_test.cpp` | Manifest records, the writer's appends and the reader's tail, including a log replaced on the same inode |
| `Unit_ChronoCommon_ChunkWriter`, `Unit_ChronoCommon_ArchiveLayout`, `Unit_ChronoCommon_FileSync` | 24 | `chrono_common_story_chunk_writer_test.cpp` | Writing a window through a temporary name into its story directory; name encoding and file names |
| `Unit_ChronoCommon_ConfTemplate` | 7 | `chrono_common_conf_template_test.cpp` | The shipped configuration template keeps the timing rules between components |
| `Unit_ChronoCommon_DataStoreConf` | 6 | `chrono_common_data_store_conf_test.cpp` | Validation of the DataStoreInternals settings |
| `Unit_ChronoCommon_IngestWindowConfig` | 4 | `chrono_common_ingest_window_config_test.cpp` | Parsing the keeper's ingest window mode and bounds: defaults, and a bad mode or a bound that is not positive refused |
| `Unit_ChronoCommon_ExtractionModule` | 5 | `chrono_common_extraction_module_test.cpp` | The drain loop shared by the keeper and the grapher |
| `Unit_ChronoCommon_LogEventCodec` | 5 | `chrono_common_log_event_codec_test.cpp` | The byte layout of a keeper WAL event, and how a cut, oversized or newer-version encoding is refused |
| `Unit_ChronoCommon_ChunkSenderAnswer` | 6 | `chrono_common_chunk_sender_answer_test.cpp` | The answer an RPC handler gives its caller: a thallium error from it does not leave the handler, and the grapher's, the player's and the keeper's handlers answer only through it |
| `Unit_ChronoCommon_RDMATransferAgentLifetime` | 1 | `chrono_common_rdma_transfer_agent_lifetime_test.cpp` | Deleting a keeper's chunk sender for one grapher leaves its sender for another grapher on the same provider id working |
| `Unit_ChronoCommon_Crc32c` | 3 | `chrono_common_crc32c_test.cpp` | The SSE4.2 path and the boost fallback of CRC-32C agree |
| `Unit_ChronoCommon_ChunkExtractorCSV` | 2 | `chrono_common_chunk_extractor_csv_test.cpp` | The CSV extractor and empty windows |
| `Unit_ChronoCommon_ExtractionChainConfig` | 1 | `chrono_common_extraction_chain_config_test.cpp` | Parsing extraction chain configurations (custom `main`, not GTest) |
| `Unit_ChronoCommon_ManagedBarrier`, `..._PartialPlayerTerminal` | 13 | `managed_stop_barrier_test.cpp` | The managed stop's barrier: a component may finish its stop only once every data gate, ready record and native-cleanup acknowledgement it depends on is complete |
| `Unit_ChronoCommon_LifecyclePublisher` | 6 | `lifecycle_publisher_test.cpp` | Writing a daemon's lifecycle status record within a deadline: an expired write is not started, a failed one is retried only for a new request, a terminal one waits for the write in progress |
| `Unit_ChronoCommon_ExtractionConfigurationOwnership` | 5 | `extraction_configuration_ownership_test.cpp` | Copying and moving an extraction configuration keeps each extractor alive and releases it once |
| `Unit_ChronoCommon_ExtractionLifecycle` | 1 | `extraction_lifecycle_test.cpp` | A repeated shutdown waits for the same blocked extractor and joins it once |

### ChronoKeeper (`tests/unit/chrono-keeper/`)

| CTest prefix | Cases | Source File | What it covers |
|---|---:|---|---|
| `Unit_ChronoKeeper_KeeperChunkRetentionStore`, `..._FilteredRangeSliceClock` | 89 | `chrono_keeper_retention_store_test.cpp` | The keeper's retention store: the tail index, retained chunks, and freeing a chunk only once the grapher has written it. Open and retained events share one ordered cap, and a concurrent seal or archive handoff leaves one copy. The cap of a filtered scan counts matches, and a match is neither lost nor repeated when chunks are sealed or freed between two slices |
| `Unit_ChronoKeeper_KeeperWalTest` | 50 | `chrono_keeper_wal_test.cpp` | The WAL committer: group commit, a failed write or sync and the erase of the group, rotation, a retry joining an attempt, release and segment deletion in any order, stop, and a destroy after the WAL failed or in a segment deleted before an older one |
| `Unit_ChronoKeeper_WalRecoveryTest` | 42 | `chrono_keeper_wal_recovery_test.cpp` | Reading a WAL at startup: log order, torn tails, bad records in the last group and in earlier ones, the copy of a zeroed tail, unknown versions, dropped stories and `dropped-unlogged` |
| `Unit_ChronoKeeper_WalFileSinkTest` | 22 | `chrono_keeper_wal_file_sink_test.cpp` | The WAL's file layer and its fault-injecting test sink: `flock`, zeroed files, `writev`, renames, directory sync, held and failed syncs |
| `Unit_ChronoKeeper_WalSegmentManagerTest` | 17 | `chrono_keeper_wal_segment_manager_test.cpp` | Segment headers, the spare prepared ahead on its own stream, adopting a header-only segment, and an idle preparer that does not spin |
| `Unit_ChronoKeeper_KeeperDurableWriter` | 27 | `chrono_keeper_durable_writer_test.cpp` | The durable write path: its checks and their order, the cap on unconfirmed chunks, a pipeline a durable write started kept while events arrive, the pipeline it starts for an unknown story, ingestion only after the sync, a retry that joins an earlier attempt, and shutdown |
| `Unit_ChronoKeeper_KeeperDurableWriterWalTest` | 8 | `chrono_keeper_durable_writer_wal_test.cpp` | The durable writer on a real WAL: every attempt that joined a claimed append gets its answer, a refused late event leaves no record, the admission stays registered across a held sync, and a retry to a failed WAL is not refused as too late |
| `Unit_ChronoKeeper_AdmissionWindow` | 14 | `chrono_keeper_admission_window_test.cpp` | The ingest window: both bounds, a floor that never goes back, `off` counting what it would refuse, and the registrations that hold the seal back while a check is in progress |
| `Unit_ChronoKeeper_Transports/KeeperRecordingServiceWindow`, `..._KeeperRecordingService`, `..._KeeperIngestCounters` | 45 | `chrono_keeper_recording_service_window_test.cpp` | Accepted writes checked before they are queued, over both transports, including events for a story with no pipeline; the per-story ingest counts and their summaries. Filtered scans run in slices with a pause between them, also across parallel scans, answer writes in between, and end with an empty reply when their time is up |
| `Unit_ChronoKeeper_KeeperPendingEvents` | 8 | `chrono_keeper_pending_events_test.cpp` | Admitted events hold the seal bound while they are registered, queued, being merged, orphaned or being rescued |
| `Unit_ChronoKeeper_KeeperFrontierSeal`, `..._KeeperDurableFrontierSeal` | 16 | `chrono_keeper_frontier_seal_test.cpp` | Chunks seal by the seal bound, where a new pipeline starts, when a stopped or durably started pipeline retires, the discard and count of a late merge, and the time-based seal of `off`. Live replays keep events through concurrent sealing and pipeline retirement. |
| `Unit_ChronoKeeper_KeeperSealedFrontier` | 18 | `chrono_keeper_sealed_frontier_test.cpp` | The sealed frontier of recorded, retired, rescued, recovered and never-recorded stories: it does not drop on a new acquire, honours its ceiling, never runs ahead of the retention store, and says whether a 0 comes from `off` mode or the restart gate; a frontier computed as 0 is still a claim |
| `Unit_ChronoKeeper_Transports/KeeperFinalBelow`, `..._HotRangeResponseSerialization` | 18 | `chrono_keeper_final_below_test.cpp` | `final_below` and `frontier_state` on the wire and over both transports: sampled before the fetch snapshot; kept with `claim` in a reply cut short by the match cap; 0 with `mode_off`, `restart_gate` or `none` for `off` mode, a closed restart gate or no frontier source; every held event below it returned while chunks seal and retire on another thread, for a capped reply up to its last served key, and every event in an uncapped fetch after retirement; and a late chunk below `known_W` returned as unconfirmed until it is visible in the archive. Live replay returns open events without raising the sealed frontier. |
| `Unit_ChronoKeeper_AdmissionFloorFileTest`, `..._KeeperClockOffsetTest` | 20 | `chrono_keeper_admission_floor_file_test.cpp` | The floor reservation file: restore after a backward clock step, repeated restarts at one clock reading, corrupt files, failed writes and syncs, the restart gate (reported as `restart_gate`), and the test clock offset |
| `Unit_ChronoKeeper_WalFormat` | 16 | `chrono_keeper_wal_format_test.cpp` | The record frames: length, CRC32C, segment header and group record, and how a cut or flipped frame is read |
| `Unit_ChronoKeeper_KeeperWalConf` | 12 | `chrono_keeper_wal_conf_test.cpp` | Parsing and validating the `WAL` configuration block |
| `Unit_ChronoKeeper_WalMountCheck` | 13 | `chrono_keeper_wal_mount_check_test.cpp` | The startup warnings about the WAL directory: NFS, tmpfs, overlay, the root device and low space, and the nearest existing directory of a path not yet created, which the visor's catalog check also uses |
| `Unit_ChronoKeeper_WalReleaseTracker` | 9 | `chrono_keeper_wal_release_tracker_test.cpp` | The table of pending durable events: release by a confirmed chunk, copies in two segments, and which segments can be deleted |
| `Unit_ChronoKeeper_KeeperReleaseDataLoss`, `..._KeeperOrphanAtRetirementDataLoss` | 6 | `chrono_keeper_release_dataloss_test.cpp` | Releasing a story does not lose events still in its pipeline |
| `Unit_ChronoKeeper_KeeperExtractionChain` | 4 | `chrono_keeper_extraction_chain_test.cpp` | The chain hands extracted chunks to the retention store instead of deleting them |
| `Unit_ChronoKeeper_KeeperWalReplay` | 6 | `chrono_keeper_wal_replay_test.cpp` | Recovered events become sealed chunks aligned to the chunk duration, under the story id taken from the names, and stay retained until the grapher confirms them |
| `Unit_ChronoKeeper_KeeperOrphanRecovery` | 3 | `chrono_keeper_orphan_recovery_test.cpp` | Events that arrive for a story with no pipeline are sealed and kept |
| `Unit_ChronoKeeper_KeeperChunkRetentionCap` | 3 | `chrono_keeper_retention_cap_test.cpp` | The `retention_cap_mb` alarm |
| `Unit_ChronoKeeper_KeeperStoryRetirement` | 2 | `chrono_keeper_story_retirement_test.cpp` | A retired story frees its chunks only when they are written and out of the tail |
| `Unit_ChronoKeeper_KeeperRpcPolicy` | 3 | `rpc_policy_configuration_test.cpp` | The keeper's `RpcPolicy` block: defaults, overrides and refused values |

### ChronoGrapher (`tests/unit/chrono-grapher/`)

| CTest prefix | Cases | Source File | What it covers |
|---|---:|---|---|
| `Unit_ChronoGrapher_StoryWatermarkRegistry` | 36 | `story_watermark_registry_test.cpp` | The per-story persisted watermark W and the receipts of delivered keeper chunks |
| `Unit_ChronoGrapher_HDF5FileChunkExtractorWatermark` | 27 | `hdf5_file_chunk_extractor_test.cpp` | The HDF5 extractor advances W and settles receipts only after a window and its manifest record are written |
| `Unit_ChronoGrapher_GrapherConfiguration` | 8 | `grapher_configuration_test.cpp` | A grapher refuses a chain without the HDF5 extractor |
| `Unit_ChronoGrapher_WatermarkReportTransport` | 9 | `watermark_report_transport_test.cpp` | Watermark reports from the grapher to the keepers over real engines on loopback |
| `Unit_ChronoGrapher_GrapherDestroy`, `..._ExtractionQueue`, `..._GrapherExtractionChain` | 5 | `grapher_destroy_test.cpp` | A destroy waits for windows still being written |
| `Unit_ChronoGrapher_GrapherDestroyReport` | 5 | `grapher_destroy_report_test.cpp` | A destroy is reported to the visor only after the manifest's DELETE record is synced and the files are gone; a failed deletion is not reported, a repeated destroy is reported again, and the list is kept when the stats message fails |
| `Unit_ChronoGrapher_GrapherDataCollectionReport` | 2 | `grapher_data_collection_report_test.cpp` | Watermark reports sent from the data-collection loop |
| `Unit_ChronoGrapher_GrapherPipelineRetirement` | 2 | `grapher_pipeline_retirement_test.cpp` | A stopped story's pipeline writes its last windows before it is retired |
| `Unit_ChronoGrapher_Native/WatermarkRpcDeadline`, `..._StoryWatermarkPublication` | 48 | `watermark_rpc_deadline_test.cpp` | Watermark reports under deadlines, over both transports: a report kept pending across attempts, capacity refusals, an expired preparation never sent, the final report at a stop, and native owners kept until the send settles |
| `Unit_ChronoGrapher_GrapherRpcPolicy` | 3 | `rpc_policy_configuration_test.cpp` | The grapher's `RpcPolicy` block: defaults, overrides and refused values |

### ChronoPlayer (`tests/unit/chrono-player/`)

| CTest prefix | Cases | Source File | What it covers |
|---|---:|---|---|
| `Unit_ChronoPlayer_ArchiveManifestIndex` | 22 | `chrono_player_archive_manifest_index_test.cpp` | The player finds archive files only through the manifest, and drops the files of destroyed stories |
| `Unit_ChronoPlayer_HotRangeSplit`, `Unit_ChronoPlayer_ReplayPlan` | 20 | `chrono_player_hot_range_split_test.cpp` | Where a replay splits between the archive and the keepers, where a replay that starts at 0 starts, and a whole-range archive read when an answered keeper reports no watermark |
| `Unit_ChronoPlayer_ArchiveNumberedFiles` | 5 | `chrono_player_archive_numbered_files_test.cpp` | A window written more than once is read from every file |
| `Unit_ChronoPlayer_Transports/KeeperHotFetch`, `..._Transports/KeeperHotFetchC6`, `..._Transports/KeeperHotFetchShortAttempt`, `..._Transports/PlaybackCoverage`, `..._Transports/PlaybackTail`, `..._Transports/PlaybackSlotLeak`, `..._Transports/PlaybackSlotLeakAfterAck`, `..._Transports/PlaybackEntryThreshold`, `..._Transports/PlaybackByteThreshold`, `..._Transports/PlaybackMaxTransferBudget`, `..._Transports/PlaybackLiveReaderAfterAttempt`, `..._HotFetchPhaseDeadline`, `..._HotFetchUnanswered`, `..._ExposedSourceHold`, `..._Protocols/PlaybackPredicateRpc`, `..._Protocols/InvalidPlaybackPredicate` | 137 | `chrono_player_keeper_hot_fetch_client_test.cpp` | Fetches from the keepers in waves of two within one deadline, over both transports; a silent keeper costs one deadline and drops out of the split, an unanswered fetch reports a `final_below` of 0 with `frontier_state` `none`, and a reply cut short by the match cap keeps the keeper's claim. `PlaybackCoverage` checks `complete_through` and `holding_back` on a live reply, including two providers at one address, a keeper with no watermark, an empty roster and keepers the fan-out never reached. `KeeperHotFetchC6` and `KeeperHotFetchShortAttempt` check that the real playback service answers a replay or a tail it refuses (no query permit, response-source permit or runtime slot, the admission lock held, a failed job allocation) with `CL_ERR_RPC_CAPACITY` within the attempt and gives back what admission took. `PlaybackSlotLeak` and `PlaybackSlotLeakAfterAck` check that later queries are still admitted and the player stops promptly after a reader whose response RPC is missing, whose port is closed or that answers 0 bytes, and after a query that ends after its acknowledgement without a reply: the archive wait expires, the archive read finishes after the deadline, preparing the reply fails, the acknowledgement fails or the child job cannot be allocated. `PlaybackEntryThreshold`, `PlaybackByteThreshold` and `ExposedSourceHold` check that unanswered replies are still kept past 64 replies or 64 MiB; `PlaybackMaxTransferBudget` and `PlaybackLiveReaderAfterAttempt` check that a live reader still gets its reply after the acknowledgement and after the attempt deadline. A direct keeper fetch carries the requested open-event flag over either transport. A replay and a tail pass their predicate and the time of the fetch on to the keepers, an invalid predicate is refused before a fetch, and a keeper scan that ran out of time leaves the coverage and the tail position where they were |
| `Unit_ChronoPlayer_ReplayEventMerge` | 5 | `chrono_player_replay_event_merge_test.cpp` | Merging archive and keeper events without duplicates |
| `Unit_ChronoPlayer_ArchiveRequestReply`, `..._ArchiveRequestReplyTail`, `..._QueryResponseAgentLifetime` | 21 | `chrono_player_archive_request_reply_test.cpp` | An archive read the reading agent cannot use still answers its query, short, and caps `complete_through` at the replay's start without raising a value already below it; a read that succeeds leaves `complete_through` and `holding_back` as the hot fetch set them; tail reads stop at `max_events` and resume at the last delivered event; replies of different reader sessions with the same query number stay apart; a reply whose deadline passes is dropped, and a late archive completion leaves a newer reply under the same key untouched; deleting the response agent of one client leaves another client's agent on the same provider id working. With a filter, a replay and a tail get only the matching archive events |
| `Unit_ChronoPlayer_ArchiveClientId` | 9 | `chrono_player_archive_client_id_test.cpp` | The full 64-bit client id survives the archive, and archive files with and without event fields, legacy ones included |
| `Unit_ChronoPlayer_ArchiveVisibility` | 2 | `chrono_player_archive_visibility_test.cpp` | Archive reads at the split point |
| `Unit_ChronoPlayer_PlayerReaderConf` | 2 | `chrono_player_reader_conf_test.cpp` | The `ArchiveReaders` block; removed settings are ignored |
| `Unit_ChronoPlayer_PlayerPipelineRetirement` | 2 | `player_pipeline_retirement_test.cpp` | A stopped story still answers queries until it is retired |
| `Unit_ChronoPlayer_HDF5ArchiveReadingAgent` | 1 | `chrono_player_hdf5_archive_reader_test.cpp` | Reading story chunks from HDF5 files (custom `main`, not GTest) |
| `Unit_ChronoPlayer_PlayerQueries`, `..._PreparedPlaybackPark`, `..._Transports/PreparedPlaybackShutdown` | 14 | `player_query_quiescence_test.cpp` | Closing the player's query entries refuses new queries without sending anything and waits for those already admitted. A reply that ended without an answer is kept until the player finalizes and deregistered before its bytes are freed, with one warning naming the query (none for a 0-byte answer, an error past the thresholds); a failed park allocation keeps the slot and permit taken |
| `Unit_ChronoPlayer_Transports/DeadReceiverForward` | 6 | `player_dead_receiver_forward_test.cpp` | A reader process killed in its response handler or during its pull, also while the player stops: the player keeps the reply's memory, gives back the slot and permit, and admits later queries; over both transports |
| `Unit_ChronoPlayer_PlayerRpcPolicy` | 3 | `rpc_policy_configuration_test.cpp` | The player's `RpcPolicy` block: defaults, overrides and refused values |
| `Unit_ChronoPlayer_ReplayCoverage` | 26 | `chrono_player_replay_coverage_test.cpp` | Each keeper's bound, the story bound, `complete_through` clamped to the end, and the keepers holding it back: no answer, `mode_off`, the restart gate, an empty roster, a truncated reply, a claim of 0, and a whole-range archive read when an answered keeper reports no watermark. Open events can appear above `complete_through`. |
| `Unit_ChronoPlayer_PlayerStoryKeepers` | 7 | `player_story_keepers_test.cpp` | A second roster adds a new keeper and keeps one the new roster omits, in first-seen order; repeating a roster changes nothing; concurrent updates lose no keeper; another story's roster is left alone; a recreated story drops the old keepers and refuses a delayed start of the old story; a replaced catalog can reuse a story number and its predecessor cannot return; delayed starts add keepers without changing the latest fetch order |
| `Unit_ChronoPlayer_ArchiveBoundedRead` | 29 | `chrono_player_archive_bounded_read_test.cpp` | The tail's bounded archive read: it stops after the first start time that reaches `max_events` but reads files sharing that start time together, never stops before the ranges at or below its start, waits on a manifested file that is missing until it returns or the manifest deletes it, and returns an error with its start as the stop point for an unreadable file, directory or manifest; repeated bounded reads cover the same events as one full read. With a filter it counts only matches toward `max_events` and also stops after a limit of scanned events |
| `Unit_ChronoPlayer_ArchiveReaderWait` | 6 | `chrono_player_archive_reader_wait_test.cpp` | An idle archive reader sleeps until a request is queued and answers it at once; it stops without delay, reads each of several concurrent requests once, and deletes the ones left in the queue |
| `Unit_ChronoPlayer_TailCut`, `..._TailArchiveRead`, `..._TailCutProperty` | 21 | `chrono_player_tail_cut_test.cpp` | Where a tail cuts its reply and what `next` is: a cut inside a run of equal-time events resumes at the next event of that time, an archive stop point or story bound below the keepers' bound becomes the delivery bound, an archive failure holds the tail where it was, `ingest_window_mode` `off` gives `CL_ERR_FRONTIER_UNAVAILABLE`, a hot and an archived copy of one event are delivered once, and `max_events` is clamped to 1 through 262,144. `TailArchiveRead` checks the range the archive read covers; `TailCutProperty` checks that repeated calls from `next` deliver every event once, in order |

### ChronoVisor (`tests/unit/chrono-visor/`)

| CTest prefix | Cases | Source File | What it covers |
|---|---:|---|---|
| `Unit_ChronoVisor_StoryGroupSelection`, `..._ActiveGroups`, `..._ActiveRecordingGroup` | 12 | `story_group_selection_test.cpp` | A story's recording group comes from its story id, stays the same when it is acquired again, and moves only when the groups change |
| `Unit_ChronoVisor_KeeperRestartStories` | 8 | `keeper_restart_stories_test.cpp` | The stories the visor starts on a registering keeper: only its recording group's active stories, and a stop for one released or moved during the start |
| `Unit_ChronoVisor_ChronicleStoryId` | 3 | `chronicle_story_id_test.cpp` | Name pairs that concatenate alike get different story ids |
| `Unit_ChronoVisor_Native/AdminDeadline`, `..._Native/RegistryShutdownOwnership`, `..._VisorLifecycleAdmission`, `..._VisorOwnedRuntime`, `..._VisorRpcSlots` | 103 | `admin_deadline_test.cpp` | ChronoVisor's calls to the keepers, graphers and players under deadlines, over both transports: silent and slow keepers, the roster wait, unconfirmed starts and stops settled by the next acquire or release, held stories started in waves, an admin client deleted or replaced while others keep working (#743), a departed keeper's client freed, and shutdown ownership |
| `Unit_ChronoVisor_VisorRpcPolicy` | 3 | `rpc_policy_configuration_test.cpp` | ChronoVisor's `RpcPolicy` block: defaults, overrides and refused values |
| `Unit_ChronoVisor_VisorConfig` | 10 | `visor_config_catalog_test.cpp` | `catalog_db_path`: parsed, the default `visor/catalog.sqlite` when missing, and an empty value refused; the acquisition lease seconds: parsed, defaulted when missing, and a value below 3 or above the uint32 range refused; the longest task claim (`task_claim_max_secs`): 1 and the largest uint32 accepted, defaulted when missing, and other values refused |
| `Unit_ChronoVisor_CatalogStore`, `..._CatalogStoreV2`, `..._InMemoryCatalogStore`, `..._SqliteCatalogStore` | 79 | `visor_catalog_store_test.cpp` | The catalog store, run over the SQLite and in-memory stores: changes survive a reopen, a chronicle's delete takes its stories, a duplicate insert changes nothing, the destroy flag; for SQLite also the WAL journal with `synchronous=FULL`, a second open refused, a newer schema refused and an unwritable directory refused. `CatalogStoreV2` covers schema version 2 on both stores: acquisitions, recordings, clients with their leases, recording groups, pending destroys and pending stops, and how the last row of a destroy deletes or keeps the catalog row |
| `Unit_ChronoVisor_Native/VisorCatalog`, `..._VisorCatalogDirectory` | 31 | `visor_catalog_directory_test.cpp` | The directory written through to the store, over both transports: commit before the memory change, a failed commit changes nothing, the first acquire inserts the story, the directory rebuilt from the store before the ports open, and the destroy flag set before the send, restored after a restart and cleared with the row |
| `Unit_ChronoVisor_Native/VisorAcquisitions`, `..._Native/VisorClients`, `..._Native/VisorAcquireExisting`, `..._Native/VisorAcquireExistingNoGroup` | 38 | `visor_acquisition_persist_test.cpp` | Stores client connections, acquisitions and keeper rosters, then restores them after restart. `AcquireExistingStory` creates nothing for a missing name, also without a recording group and while the story is being destroyed |
| `Unit_ChronoVisor_Reregistration` | 10 | `reregistration_test.cpp` | Registers again after `CL_ERR_NOT_REGISTERED`, with backoff on failure |
| `Unit_ChronoVisor_Native/VisorLeases` | 40 | `visor_lease_test.cpp` | Renews and expires leases, restores lease timers after restart and retries failed expiry commits. `Connect` with another protocol version is refused and leaves no client or lease |
| `Unit_ChronoVisor_Native/HeldStoryGroups`, `..._Native/HeldStoryRoster`, `..._Native/HeldStoryWaves` | 28 | `held_story_groups_test.cpp` | Restarts held stories on their saved groups and limits concurrent starts so acquires can proceed |
| `Unit_ChronoVisor_Native/PendingDestroys` | 34 | `pending_destroys_test.cpp` | Retries pending destroys after a grapher returns and blocks reuse of a name until the deletion finishes |
| `Unit_ChronoVisor_Native/PendingStops` | 24 | `pending_stops_test.cpp` | Keeps unconfirmed stops in the catalog and sends them again before new starts |
| `Unit_ChronoVisor_TaskClaimRules`, `..._Current/TaskClaimRulesByState` | 29 | `task_claim_rules_test.cpp` | The rules of task claims without a store: when a claim is given or refused, and what extend, finish, release and takeover do in each state of the current claim. A repeated request gets the same claim while it is held, and a late copy of an old one gets none |
| `Unit_ChronoVisor_TaskClaimStore`, `..._SqliteTaskClaimStore`, `..._SqliteTaskClaimMigration` | 40 | `task_claim_store_test.cpp` | Task claims in the SQLite and in-memory stores: numbers rise, also with a new catalog, and are not used again; refusals change nothing; of claims, takeovers and redos at the same time one wins; claims are deleted with their chronicle; lists by prefix and history. For SQLite also a reopen, failed commits that change nothing, and the migration of a version 2 catalog |
| `Unit_ChronoVisor_TaskClaimPortal`, `..._Transports/TaskClaimDepartedClient` | 13 | `task_claim_portal_test.cpp` | The task claim calls at the visor: they are answered while an acquire waits and do not delay lease renewals, bad input and too long times are refused, store exceptions and a shutdown get an answer, and client text is logged on one line. Over both transports, a client that left does not hold up the stop |

### Client library (`tests/unit/chronolog-client/`)

| CTest prefix | Cases | Source File | What it covers |
|---|---:|---|---|
| `Unit_ChronologClient_Transports/DurableDeadline` | 18 | `durable_deadline_test.cpp` | Durable and accepted writes through the client's RPC runtime, over both transports, against a keeper in a child process: keeper codes, a resend with the same identity, the whole budget, one slot per write, and slots given back |
| `Unit_ChronologClient_Transports/IngestWindowClient` | 12 | `ingest_window_client_test.cpp` | What the client returns when a keeper refuses an event as too late or too early, over both transports: the code and identity kept, no retry, and a fresh timestamp on the next write |
| `Unit_ChronologClient_Transports/TailDeadline`, `..._TailPhaseBudget` | 13 | `tail_deadline_test.cpp` | Playback within one `tail_ms`: waves of two keepers, a failed keeper gives a partial result and its slot back, both keepers timing out |
| `Unit_ChronologClient_ChronologTimer`, `..._ChronologClockOwnership`, `..._StorytellerEventIndex` | 12 | `chronolog_timer_test.cpp` | Strictly increasing timestamps, also across a clock step back and a reconnect; clock failures refused before a send; exhaustion; the event index |
| `Unit_ChronologRpc_ClientRpcPolicy`, `..._RpcPolicy`, `..._RpcPolicyContext` | 10 | `rpc_policy_test.cpp` | Loading and validating the client's `RpcPolicy`, and the policy frozen at the first `Connect` |
| `Unit_ChronologClient_MetadataOperationState`, `..._RpcPolicyContext` | 9 | `metadata_operation_state_test.cpp` | An unconfirmed metadata change blocks conflicting ones until a later answer resolves it; a retried acquire or release is admitted, and a disconnect settles the unknown ones |
| `Unit_ChronologClient_ReplayCallbacks`, `..._PlaybackSubmitAck` | 3 | `replay_deadline_test.cpp` | A replay callback is never called after the budget runs out, and closing waits for one already running; the player's answer to a submission maps to success, `CL_ERR_RPC_CAPACITY` or `CL_ERR_NO_PLAYERS` |
| `Unit_ChronologClient_AppendCompatibility` | 1 | `append_deadline_test.cpp` | A `StoryHandle` subclass written for the old API still gets an acknowledgement and an unconfirmed fallback from `append_event` |
| `Unit_ChronologClient_EventFields`, `..._EventCopy` | 11 | `event_fields_test.cpp`, `event_copy_test.cpp` | The encoded fields block: its layout, limits and damaged blocks, and that copies of an `Event` keep it |
| `Unit_ChronologClient_EventPredicate` | 14 (1 disabled) | `event_predicate_test.cpp` | The filter of a replay or tail: how its conditions combine, its limits, its wire format, damaged fields blocks, and that it agrees with a matcher that decodes the block. The disabled case measures the speed |
| `Unit_ChronologClient_Transports/AppendFields`, `..._AppendFieldsCompatibility` | 25 | `append_fields_test.cpp` | `append_event` with fields: what is sent, what is refused before sending, the identity and outcome in the result, and the default for an older `StoryHandle` subclass |
| `Unit_ChronologClient_PlaybackQueryRpcClientLifetime` | 1 | `playback_query_rpc_client_lifetime_test.cpp` | Deleting a reader's playback route to one player leaves its route to another player on the same provider id working |
| `Unit_ChronologClient_ClientLease` | 12 | `client_lease_renewal_test.cpp` | The client's lease renewal thread against a fake visor: it renews every third of the lease, shortens the interval when an acquire answers a shorter lease, keeps writing after a failed renewal, connects again after the visor forgot the client, stops on disconnect, and takes neither a write slot nor the policy lock |
| `Unit_ChronologClient_TailPosition` | 7 | `chronolog_client_tail_position_test.cpp` | `TailPosition` order: a time with no identity orders before every event at that time, equal times order by client id then index, `After(event)` follows that event, and serialization round-trips |
| `Unit_ChronologClient_Transports/TailStoryClient`, `..._StoryTail` | 40 | `chronolog_client_tail_story_test.cpp` | `Client::TailStory` against a fake player over both transports: `TailInfo` from the reply, a deadline, a stall, an old session's page refused, `CL_ERR_FRONTIER_UNAVAILABLE`, no reply, a capacity refusal and the `max_events` limits. `StoryTail` returns at once with events, waits one poll on a stall or a capacity refusal, and honours `max_wait` |
| `Unit_ChronologClient_QueryServiceAddressTest` | 10 | `query_service_address_test.cpp` | The address a reader listens on when the visor is on another host |
| `Unit_ChronologClient_ClientIdentityTest` | 5 | `chronolog_client_identity_test.cpp` | The `ClientId` layout |
| `Unit_ChronologClient_ClientLoginName` | 4 | `client_login_name_test.cpp` | The logged user name when the process has no login name |
| `Unit_ChronologClient_LogEventOptions` | 4 | `client_log_event_options_test.cpp` | The defaults of `LogEventOptions`, and the default `log_event(record, options, event_time)` of a `StoryHandle` subclass |
| `Unit_ChronologClient_ClientErrcode` | 6 | `client_errcode_durability_test.cpp`, `client_errcode_visor_test.cpp` | The durability, visor, ingest window, tail frontier, query-service and task claim error codes and their names; reserved codes keep their meaning |
| `Unit_ChronologClient_ReaderPortConfigTest`, `..._ReaderPortRetirement`, `..._Transports/ReaderPortTest` | 10 | `reader_port_test.cpp` | Reader query port 0 binds a free port, an explicit free port is kept, an occupied port returns `CL_ERR_QUERY_SERVICE_UNAVAILABLE`, writer mode is unchanged, and a setup failure after `margo_init` retires the engine |
| `Unit_PyClient_DurableBinding` | 1 | `py_client_durable_binding_test.py` | The Python binding of `Durability`, `LogEventOptions` and `log_event(record, options)`; a Python script, registered only when the Python module is built |
| `Unit_PyClient_IngestWindow` | 1 | `py_client_ingest_window_test.py` | The Python binding passes the ingest window codes through from a fake keeper; a Python script, registered only when the Python module is built |
| `Unit_PyClient_EventFields` | 1 | `py_client_event_fields_test.py` | Writing and reading event fields from Python against a fake keeper (append, log and playback; replay and tail are in `event_fields_test.sh`); a Python script, registered only when the Python client is built |
| `Unit_PyClient_Predicate` | 1 | `py_client_predicate_test.py` | The `predicate` argument of the Python reads and `FindLinksTo` against a fake player: what is sent, which values are refused, and that an oversized iterable is not read further; a Python script, registered only when the Python module is built |
| `Unit_ChronologClient_EventOrderPoint`, `..._HoldingBack` | 12 | `event_order_test.cpp` | A point in event order: a time with no identity orders before every event at that time, identities order by time then client id then index, and the operators do not hide `ServiceId`'s. `HoldingBack` defaults to no reason, its reason values and names are fixed, and it serializes the keeper then the reason |
| `Unit_ChronologClient_PlaybackQueryResponseSerialization`, `..._Transports/ReplayInfoClient` | 13 | `replay_info_test.cpp` | A replay reply round-trips `complete_through` and every holding-back reason in wire order. Over both transports, the client fills `ReplayInfo` from a complete reply and from a partial one, the older overloads return the same status and events, and a call with no reply clears `complete_through` and `holding_back` |
| `Unit_ChronologClient_FindLinks` | 4 | `find_links_test.cpp` | `FindLinksTo` sends one filtered replay, reports each link to a target in event and link order with the coverage of the replay, and sends nothing for invalid or empty input |
| `Unit_PyClient_ReplayStoryInfo` | 1 | `py_client_replay_story_info_test.py` | `Client.ReplayStoryInfo` through the Python binding against a fake player: a complete reply and a partial one, and `ReplayStory` returns the same status and events; a Python script, registered only when the Python module is built |
| `Unit_PyClient_TailStory` | 1 | `py_client_tail_test.py` | The Python `TailStory`, `TailPosition` and `StoryTail` bindings against a fake player; a Python script, registered only when the Python module is built |
| `Unit_PyClient_TailGapfreeReader` | 1 | `py_tail_gapfree_reader_test.py` | `client/python/examples/tail_gapfree_reader.py` against a stand-in module: it waits one poll after a stall or a capacity refusal, prints a record that is not UTF-8 escaped, and writes its position file through a unique temporary file; a Python script, registered only when the Python module is built |
| `Unit_PyClient_GilRelease` | 1 | `py_client_gil_test.py` | Python threads run during blocking RPCs. `AcquireExistingStory` returns `CL_ERR_NOT_EXIST` and `None` for a missing story. Handle calls coordinate with acquire, release, destroy and disconnect, and `Event.log_record_bytes()` preserves the payload. Uses `py_client_fake_keeper_host.cpp` and registers only when the Python module is built. |
| `Unit_ChronologClient_TaskClaim` | 14 | `task_claim_test.cpp` | The task claim types: limits of names, texts and pages, the names of the states, the time left on a claim, and the wire form of requests, replies and lists, with unknown states refused |
| `Unit_ChronologClient_TaskClaimClient`, `..._TaskClaimClientLifetime` | 17 | `task_claim_client_test.cpp` | The task claim calls of the C++ client against a fake visor: generated request ids, lost, damaged and late answers that do not confirm a claim, arguments refused before a send, calls beside an acquire, a write and a reconnect, and destroying the client while a claim waits |
| `Unit_PyClient_TaskClaim` | 1 | `py_client_task_claim_test.py` | The task claim calls in Python: what is sent and returned, which values are refused, the GIL released while they wait, and no claim confirmed after another thread kept the GIL until it was over; a Python script, registered only when the Python module is built |
| `Unit_ChronologClient_TaskName` | 5 | `task_name_test.cpp` | `makeTaskName`: the spelling of numbers, rounding to a step, percent-encoding and refused input. The shared cases are in `task_name_cases.json`, which the Python and the shell tests read too |
| `Unit_ChronologClient_TaskClaimsHelper` | 77 | `task_claims_helper_test.cpp` | `TaskClaims` against a fake visor, keeper and player: `start` repeats an unanswered claim with the same request id, looks for an earlier outcome and never says start after an incomplete read or after the claim ended; `finish` writes the outcome record and finishes the claim also without one; the time rules of `confirm` |
| `Unit_PyClient_TaskHelper` | 1 | `py_client_task_helper_test.py` | `task_name` and `TaskClaims` in Python: arguments, results, calls beside `ReleaseStory` and `Disconnect`, and no start after another thread kept the GIL until the claim was over; a Python script, registered only when the Python module is built |
| `Unit_ClaimCLI` | 1 | `claim_cli_test.py` | `chronolog-claim` against a fake visor: options, exit codes, JSON, waiting for a visor, answers that come after the claim ended, and broken or stopped child processes. `side_by_side.py` runs 8 of its tests at once; registered only when the Python module is built |
| `Unit_ClaimRun` | 1 | `claim_run_test.py` | `chronolog-claim run`: the outcome and the exit code of the command, a lost claim, a silent visor, a full standard error, signals and job control in a terminal. Also runs 8 tests at once; registered only when the Python module is built |

### RPC runtime (`tests/unit/chrono-rpc/`)

| CTest prefix | Cases | Source File | What it covers |
|---|---:|---|---|
| `Unit_ChronologRpc_RpcRuntime`, `..._RpcRuntimeOwner` | 51 | `rpc_runtime_test.cpp` | Admitting calls into a fixed set of slots, one deadline per call, keeping unanswered work and its slot, giving slots back (also to back-to-back calls), close and drain |
| `Unit_ChronologRpc_RpcDeadline` | 5 | `rpc_deadline_test.cpp` | Deadline arithmetic: the entry time kept, attempts capped, invalid budgets refused, no overflow |
| `Unit_ChronologLifecycle_LifecycleJoin` | 2 | `lifecycle_record_test.cpp` | A lifecycle step's join survives a caller's expiry |

### Plugins

| CTest prefix | Cases | Source File | What it covers |
|---|---:|---|---|
| `Unit_ChronoSQL_ChronoSQLParser`, `..._RowCodec`, `..._Metadata` | 28 | `tests/unit/chronosql/chronosql_*_test.cpp` | ChronoSQL's parser, row encoding and table metadata |
| `Unit_ChronoMCP_FakeBackend` | 1 | `plugins/chrono-mcp/ctest_entry.py` | Runs the MCP tool suite with a fake backend. Requires the Python binding build target for registration, and skips if the build interpreter lacks MCP or pytest. |
| `Unit_ChronoKVS_ChronoKVSLogger_` | 25 | `tests/unit/chronokvs/chronokvs_logger_test.cpp` | ChronoKVS logging levels and macros (Debug build; Release registers fewer) |
| `Unit_ChronoPubSub_ChronoPubSubLogger_` | 25 | `tests/unit/chronopubsub/chronopubsub_logger_test.cpp` | The same for ChronoPubSub |
| `Unit_ChronoKVS_ChronoKVSConfig`, `Unit_ChronoPubSub_ChronoPubSubConfig`, `Unit_ChronoSQL_ChronoSQLConfig` | 6 | `tests/unit/chrono{kvs,pubsub,sql}/*_config_test.cpp` | Loading each plugin's configuration file |

### Deploy and CI scripts (`tests/unit/*.sh`)

Shell tests that check scripts without deploying anything. Each is one CTest entry.

| CTest Name | Source File | What it covers |
|---|---|---|
| `Unit_Deploy_ArchiveCleanup` | `deploy_archive_cleanup_test.sh` | `deploy_local.sh -c` cleans the archive through the manifest and leaves other data |
| `Unit_Deploy_LocalWal` | `deploy_local_wal_test.sh` | `deploy_local.sh --wal` in the generated keeper confs, the checks on `--restart-keeper` and `--force`, the `--stop` table of exit summaries, the absolute `catalog_db_path` in the visor conf, the catalog files `--clean` removes, and the `visor/deployment-id` file a start writes (mode 0600, replacing a symlink without touching its target), a restart keeps and `--clean` removes before the catalog |
| `Unit_Deploy_ClusterWal` | `deploy_cluster_wal_test.sh` | The keeper WAL handling of `deploy_cluster.sh --stop`, `--clean` and `--restart-keeper` against made-up keeper hosts, and the visor catalog path: `--catalog-dir`, a path already in the conf, the NFS warning, and a `--clean` that fails to remove the catalog and keeps the archive |
| `Unit_Deploy_WalDirProbe` | `wal_dir_probe_test.sh` | `wal_dir_probe.sh` choosing a WAL directory on made-up hosts, and `deploy_cluster.sh` writing the choice into a keeper's conf |
| `Unit_Deploy_ClockCheck` | `deploy_clock_check_test.sh` | The clock synchronization and offset warnings of `deploy_cluster.sh` against stub `timedatectl`, `chronyc` and `ssh` |
| `Unit_Deploy_ChronoMcpOffline` | `deploy_chrono_mcp_offline_test.sh` | Checks the default launcher, opt-in installation and incomplete-install handling with a stub package manager. |
| `Unit_ChronoMCP_ClioMemoryOffline` | `plugins/chrono-mcp/demo/clio_memory_offline.sh` | The Clio-coder memory demo against stub `chronolog-instance`, `chronolog-mcp` and `clio-coder`: no deployment and no model. About 70 s. |
| `Unit_Performance_ArchiveCleanup` | `performance_archive_cleanup_test.sh` | The same cleanup as the performance scripts run it |
| `Unit_NFS_ComposeOverride` | `nfs_compose_override_test.sh` | The compose override that mounts each NFS profile |
| `Unit_NFS_ServerDryRun` | `nfs_server_dry_run_test.sh` | What `nfs_server.sh` would run, without sudo |
| `Unit_NFS_Classify` | `nfs_classify_test.sh` | How the NFS pass classifies a replay |
| `Unit_NFS_Args` | `nfs_args_test.sh` | The NFS pass scripts refuse an option with no value |
| `Unit_LocalCI_BadNfsProfile` | `local_ci_bad_profile_test.sh` | `local_distributed_ci.sh` refuses a bad `--nfs-profile` before touching anything |
| `Unit_LocalCI_TaskClaims` | `test_claim_test.py` | Stage 11e fails on stand-ins for a visor that forgets or changes claims, and `local_distributed_ci.sh` calls it |
| `Unit_TaskClaimSpeed` | `test_task_claim_speed.py` | The task claim speed program ends with 1, hangs on nothing and leaves no process when a call or a client process fails or a signal stops it |

---

## Functional Tests

| CTest Name | Source File | What it covers |
|---|---|---|
| `Functional_ChronoGrapher_DestroyFiles` | `tests/functional/chrono-grapher/chrono_grapher_destroy_files_test.cpp` | Deleting a story's or chronicle's archive files; needs no deployment |
| `Functional_ChronoPlayer_Transports/PlaybackStartup` (2) | `tests/functional/chrono-player/chrono_player_playback_service_startup_test.cpp` | The player's playback service keeps the first registered callback when a later initialization fails, over both transports; needs no deployment |

The other five functional tests are disabled (see above).

---

## Tests That Need a Running Deployment

### Integration

| CTest Name | Source File | What it covers |
|---|---|---|
| `Integration_Client_ConnectRpc` | `tests/integration/client/client_connect_rpc_test.cpp` | Connect to ChronoVisor |
| `Integration_Client_MetadataRpc` | `tests/integration/client/client_metadata_rpc_test.cpp` | Create and destroy chronicles and stories |
| `Integration_Client_MultiPthread` | `tests/integration/client/client_multi_pthread_test.cpp` | POSIX threads sharing one client |
| `Integration_Client_ThreadInterdependency` | `tests/integration/client/client_thread_interdependency_test.cpp` | Threads that depend on each other's stories |
| `Integration_Client_MultiStorytellers` | `tests/integration/client/client_multi_storytellers_test.cpp` | Several story handles writing at once |
| `Integration_Client_StoryReader` | `tests/integration/client/client_story_reader_test.cpp` | Replaying events a writer logged |
| `Integration_Client_ReplayCallback` | `tests/integration/client/client_replay_callback_test.cpp` | The callback form of `ReplayStory` |
| `Integration_Client_ClientIdRoundtrip` | `tests/integration/client/client_clientid_roundtrip_test.cpp` | A writer's `ClientId` survives the archive and comes back in a replay, and a reader's `ClientId.port` is the bound query port |
| `Integration_Client_MultiArgobots` | `tests/integration/client/client_multi_argobots_test.cpp` | Argobots threads sharing one client |
| `Integration_Client_MultiOpenmp` | `tests/integration/client/client_multi_openmp_test.cpp` | OpenMP threads writing in parallel |
| `Integration_Client_HybridArgobots` | `tests/integration/client/client_hybrid_argobots_test.cpp` | Argobots and POSIX threads together |
| `Integration_KeeperGrapher_StoryChunkIngest` | `tests/integration/keeper-grapher/keeper_grapher_ingest_test.cpp` | Keeper ingestion into the grapher |
| `Integration_KeeperGrapher_StoryChunkExtract` | `tests/integration/keeper-grapher/keeper_grapher_extract_test.cpp` | Chunk extraction from keeper to grapher |
| `Integration_ChronoKVS_PluginIntegration` | `tests/integration/chronokvs/chronokvs_integration_test.cpp` | ChronoKVS writes and reads (300 s timeout) |
| `Integration_ChronoPubSub_PluginIntegration` | `tests/integration/chronopubsub/chronopubsub_integration_test.cpp` | ChronoPubSub publish and subscribe (600 s timeout) |
| `Integration_ChronoSQL_PluginIntegration` | `tests/integration/chronosql/chronosql_integration_test.cpp` | ChronoSQL on a small YCSB-shaped workload (600 s timeout) |

These need no deployment; each runs its own engines in the test process, over both transports:

| CTest prefix | Cases | Source File | What it covers |
|---|---:|---|---|
| `Integration_ClientMetadataDeadline_` | 60 | `tests/integration/client/client_metadata_deadline_test.cpp` | Connect, disconnect and the metadata calls within `control_ms`: unconfirmed outcomes kept without a retry, capacity, concurrent callers with their own budgets, and `AcquireExistingStory` of a missing story |
| `Integration_ClientReplayDeadline_` | 46 | `tests/integration/client/client_replay_deadline_test.cpp` | `ReplayStory` within `replay_ms`: admission, the player's answer, bad acknowledgements, callbacks |
| `Integration_ClientAppendDeadline_` | 38 | `tests/integration/client/client_append_deadline_test.cpp` | Accepted appends within `append_ms`: the event identity on the wire, refusals, late and lost replies, expiry at each stage, clock failures |
| `Integration_ClientAcquireDeadline_` | 17 | `tests/integration/client/client_acquire_deadline_test.cpp` | `AcquireStory` against ChronoVisor's portal: the confirmed roster, saturation, lost replies |
| `Integration_ChronologRpcColdLifecycle_` | 10 | `tests/unit/chrono-rpc/rpc_native_cold_lifecycle_probe.cpp` | Starting and retiring native engines: blocked constructors and cleanup, two engines retired in either order |
| `Integration_ChronologNativeRuntime_` | 6 | `tests/unit/chrono-rpc/native_runtime_test.cpp` | The native runtime keeps its constructor and cleanup after a caller expires, several engines share one generation, and a failed MID init retires cleanly and allows the next generation |
| `Integration_ChronologRegistryLifecycle_` | 7 | `tests/unit/chrono-keeper/registry_lifecycle_test.cpp` | A registration that expires does not replace the live native call, the separate sending engine is used and retired, unanswered stats and registrations settle after their attempt, and the registry reply limit is parsed in libfabric's integer syntax |

### End-to-end

| CTest Name | Source File | What it covers |
|---|---|---|
| `EndToEnd_TailRead_Playback` | `tests/end-to-end/tail-read/tail_read_playback_test.cpp` | `StoryHandle::playback(N)` returns the newest N events from the keepers |
| `EndToEnd_DestructiveAPIs_DestroyStory` | `tests/end-to-end/destructive-apis/destructive_apis_destroy_story_test.cpp` | Destroying a story removes its archive files, and `AcquireExistingStory` does not bring the story back |
| `EndToEnd_DestructiveAPIs_DestroyChronicle` | `tests/end-to-end/destructive-apis/destructive_apis_destroy_chronicle_test.cpp` | Destroying a chronicle removes every story's files |
| `EndToEnd_DestructiveAPIs_DestroyRefused` | `tests/end-to-end/destructive-apis/destructive_apis_destroy_refused_test.cpp` | A destroy is refused while another client holds the story |
| `EndToEnd_DestructiveAPIs_DisconnectAutoRelease` | `tests/end-to-end/destructive-apis/destructive_apis_disconnect_autorelease_test.cpp` | Disconnect releases the stories a client holds |
| `EndToEnd_DataIntegrity_StoryId`, `..._EventCount`, `..._EventOrder` | `tests/end-to-end/data-integrity/data_integrity_*_test.cpp` | Archived events match a reference input: story id, count and order |

`DestructiveAPIs_Setup`/`_Cleanup` and `DataIntegrity_Setup`/`_Cleanup` are CTest fixtures for these tests; they check the deployment but do not start one. `DataIntegrity_Setup` writes its input with `chrono-client-admin`, which the build no longer produces, so the data-integrity tests do not run. With the template's timings, the destructive-API tests can time out waiting for a story's first archive file, since the grapher's acceptance window alone is 60 s.

### Package discovery

| CTest Name | What it covers |
|---|---|
| `PackageDiscovery_CMakeFindPackage` | `find_package(ChronoLog)` in the build tree |
| `PackageDiscovery_PkgConfig` | `pkg-config chronolog` in the build tree |
| `PackageDiscovery_Installed_CMakeFindPackage` | `find_package(ChronoLog)` after install |
| `PackageDiscovery_Installed_PkgConfig` | `pkg-config` after install |

### Communication and overhead

| CTest Name | Source File | What it covers |
|---|---|---|
| `Communication_Thallium_ServerRepeaterRpc` | `tests/communication/thallium_server_test.cpp` | A Thallium RPC server |
| `Communication_Thallium_ClientSendRecvOrRdma` | `tests/communication/thallium_client_test.cpp` | Send/receive and RDMA against that server |
| `Communication_Thallium_ClientMpi` | `tests/communication/thallium_client_mpi_test.cpp` | The same from MPI ranks |
| `Communication_Thallium_ProtocolScript` | `tests/communication/thallium_protocol_test.sh` | Each supported Thallium transport |
| `Communication_RpcClientBulk_*` (32) | `tests/communication/rpc_client_bulk_test.cpp` | The client answering the player: busy and failed answers, callbacks, staged expiry; `ReplayStory` and `TailStory` refused by a player at capacity or with its admission lock held; both transports |
| `Communication_RpcBulkLifetime_*` (22) | `tests/communication/rpc_bulk_lifetime_test.cpp` | A keeper's chunk send: capacity, large chunks, an expired preparation, identity and route of a resend; both transports |
| `Communication_RpcBulkReceiver_*` (8) | `tests/communication/rpc_bulk_receiver_test.cpp` | The grapher's receiver: busy when its two receive slots are taken, decode and reply errors |
| `Communication_RpcChunkReceive_*` (8) | `tests/communication/rpc_chunk_receive_test.cpp` | Pulling a chunk in pieces, its checksum, duplicates and pull errors |
| `Communication_RpcPlayerResponse_*` (8) | `tests/communication/rpc_player_response_test.cpp` | Over both transports, the player fetches from up to three keepers and returns an open replay event above `complete_through` with `holding_back` on the wire. Tails from the start, a time or an event position request sealed events. |
| `Communication_RpcDeadlineCapability_*` (2) | `tests/communication/rpc_deadline_capability_probe.cpp` | Timed forwards and bulk transfers against a delayed peer, with the caller and the drain bounded, on each transport |
| `Overhead_Clock_HighResolutionClock` | `tests/overhead/clock/clock_high_resolution_test.cpp` | Clock resolution and monotonicity |
| `Overhead_Clock_TimestampCollection` | `tests/overhead/clock/clock_timestamp_collection_test.cpp` | Cost of collecting timestamps |
| `Overhead_Clock_TimestampCollisionDetection` | `tests/overhead/clock/clock_timestamp_collision_test.cpp` | Timestamp collisions under concurrency |
| `Overhead_Clock_Script` | `tests/overhead/clock/clock_cset_shield_test.sh` | Clock cost with CPU-set shielding |
| `Overhead_Lock_ContentionBenchmark` | `tests/overhead/lock/lock_overhead_test.cpp` | Mutex and spinlock contention |

---

## Integration Scripts

These deploy real daemons on one host, run a scenario and stop the daemons. They take minutes, so CI runs them every night instead of on each pull request (see [Nightly Integration](../guidelines/ci-cd.md#nightly-integration)); run them by hand before a pull request that touches the keeper's retention store, the watermark protocol, the replay path, the player or the keeper's write-ahead log.

```bash
WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
  tests/integration/watermark_loop_test.sh          # ~5 min, expect 8/8
WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
  tests/integration/watermark_replay_split_test.sh  # ~4 min, expect 9/9
WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
  tests/integration/replay_fanout_timing_test.sh    # ~3 min, expect 4/4
WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
  tests/integration/watermark_exact_split_test.sh   # ~3 min, expect 20/20
WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
  tests/integration/keeper_wal_crash_test.sh        # ~4 min, expect 11/11
WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
  tests/integration/keeper_wal_off_test.sh          # ~3 min, expect 5/5
WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
  tests/integration/keeper_restart_held_test.sh     # ~8 min, expect 22/22 (11 per transport)
WORK_DIR=~/chronolog-install/chronolog \
  tests/integration/keeper_wal_group_test.sh        # ~2 min, expect 2/2
WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
  tests/integration/keeper_wal_cap_test.sh          # ~3 min, expect 5/5
WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
  tests/integration/keeper_wal_shutdown_test.sh     # ~2 min, expect 5/5
WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
  tests/integration/keeper_wal_startup_test.sh      # ~3 min, expect 6/6
WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
  tests/integration/ingest_window_test.sh           # ~3 min, expect 24/24
WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
  tests/integration/ingest_frontier_test.sh         # ~4 min, expect 13/13
WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
  tests/integration/tail_gapfree_test.sh            # ~12-14 min, expect 24/24 (12 per transport)
WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
  tests/integration/replay_completeness_test.sh     # ~6 min, expect 6/6 (3 per transport)
WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
  tests/integration/reader_port_test.sh             # ~4 min, expect 8/8 (4 per transport)
WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
  tests/integration/keeper_sigterm_stop_test.sh     # ~1 min, expect 3/3
WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
  tests/integration/rpc_bulk_timeout_test.sh        # ~1 min, expect 70/70
WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
  tests/integration/rpc_deadline_matrix_test.sh     # ~5 min, expect 144/144
WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
  tests/integration/rpc_lifecycle_deadline_test.sh  # ~2 min, expect 2/2 (one per protocol in PROTOCOLS)
WORK_DIR=~/chronolog-install/chronolog \
  tests/integration/keeper_leave_test.sh            # ~1 min, expect 8/8
WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
  tests/integration/visor_reboot_test.sh            # ~3 min, expect 16/16
WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
  tests/integration/visor_restart_test.sh           # ~6 min, expect 30/30 (15 per transport)
WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
  tests/integration/mcp_tools_test.sh               # ~5 min, expect 10/10
WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
  tests/integration/instance_tools_test.sh          # ~5 min, expect 11/11
WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
  tests/integration/event_fields_test.sh            # ~5 min, expect 10/10 (5 per transport); 8/8 without OLD_WORK_DIR
WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
  tests/integration/event_filter_test.sh            # ~5 min, expect 10/10 (5 per transport)
WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
  tests/integration/task_claim_test.sh              # ~2 min, expect 12/12 (6 per transport)
WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
  tests/integration/task_helper_test.sh             # ~18 min, expect 10/10 (5 per transport)
WORK_DIR=~/chronolog-install/chronolog \
  tests/integration/mcp_search_test.sh              # ~3 min, expect 18/18 (9 per transport)
WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
  tests/integration/mcp_task_test.sh                # ~5.5 min, expect 12/12 (6 per transport)
```

`keeper_wal_crash_test.sh`, `keeper_wal_off_test.sh`, `keeper_restart_held_test.sh`, `keeper_wal_cap_test.sh`, `keeper_wal_shutdown_test.sh` and `keeper_wal_startup_test.sh` run `chronolog-test-durable-probe`, which is built but not installed, so they need `BUILD_DIR`. The startup script also runs `chronolog-test-wal-fixture` to write its WAL directories, the crash script runs it to count the E records in the keeper's WAL, and the shutdown script preloads `libchronolog_wal_sync_hold.so`, both from the same build directory. `ingest_window_test.sh` and `ingest_frontier_test.sh` run the probe too, and the window script also runs the fixture, so both need `BUILD_DIR`. `ingest_frontier_test.sh` only reads the install: it deploys from a private run directory made beside it (in `RUN_PARENT`, on the same filesystem), which it removes when every check passed (`KEEP_RUN_DIR=1` keeps it). `tail_gapfree_test.sh` runs the probe too, so it needs `BUILD_DIR`, and it deploys from a private run directory the same way. `reader_port_test.sh` runs `chronolog-test-reader-port` from the build tree, so it needs `BUILD_DIR`, deploys from a private run directory, and does not take `/tmp/chronolog-daemons.lock`; the caller holds that lock. `keeper_wal_group_test.sh` runs `chrono-bench` from the install tree. `mcp_tools_test.sh` and `instance_tools_test.sh` need an install made with `-i --with-mcp`; the first preloads `libchronolog_wal_sync_hold.so` and the second runs the durable probe, both from `BUILD_DIR`. Both deploy from private run directories and take `/tmp/chronolog-daemons.lock` themselves (`DAEMONS_LOCK=` when the caller holds it). `event_fields_test.sh` runs `chronolog-test-wal-fixture`, so it needs `BUILD_DIR`. `WORK_DIR` must be a Debug install, because the script reads the player's debug log to see where a replay's events came from. It deploys from a private run directory in `RUN_PARENT` and does not take `/tmp/chronolog-daemons.lock`; the caller holds that lock. `RUN_PARENT`, by default the directory that holds `WORK_DIR`, needs a file system with more free space than the WAL reserve (10% by default), or the keepers refuse its durable writes. Its first check reads an archive and a WAL written by 3.10.0: `OLD_WORK_DIR` names a directory with that data, and when the directory does not exist, the script makes it with `OLD_INSTALL=<3.10.0 install>/chronolog` and keeps it. Without `OLD_WORK_DIR` the check is skipped, as it is in the nightly run, which also sets `PROTOCOLS=ofi+tcp` and so reports 4/4. `mcp_search_test.sh` needs a Debug install made with `-i --with-mcp`, for the same debug log. It takes the MCP server of 3.10.0 from the repository's history; in a tree without history, `OLD_MCP_SRC` names a directory that holds its `chronomcp/` and lies beside the `pyproject.toml` and `uv.lock` of 3.10.0. `uv` installs that server's packages into the run directory, so the script needs `uv` and network access, unless uv's cache already holds them. It deploys from a private run directory in `RUN_ROOT` and takes `/tmp/chronolog-daemons.lock` itself (`DAEMONS_LOCK=` when the caller holds it). `task_claim_test.sh` and `task_helper_test.sh` preload `libchronolog_wal_sync_hold.so` from `BUILD_DIR`. Both deploy from private run directories in `RUN_PARENT` and do not take `/tmp/chronolog-daemons.lock`; the caller holds that lock. `mcp_task_test.sh` needs a Debug install made with `-i --with-mcp`, because it reads in the visor's debug log that a lookup has begun, and preloads `libchronolog_wal_sync_hold.so` from `BUILD_DIR`. It runs its driver with `PYTHON`, by default `/usr/bin/python3`, which needs pidfd support. It deploys from a private run directory in `RUN_ROOT` and takes `/tmp/chronolog-daemons.lock` itself (`DAEMONS_LOCK=` when the caller holds it). The durations are estimates from the scripts' timing settings.

`tests/integration/run_integration_tests.sh`, which the nightly workflow runs, runs them one at a time:

```bash
WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
  tests/integration/run_integration_tests.sh                       # every *_test.sh, ~65 min
WORK_DIR=~/chronolog-install/chronolog BUILD_DIR=~/chronolog-build/Debug \
  tests/integration/run_integration_tests.sh keeper_wal_crash_test keeper_wal_cap_test
```

Between scripts it stops any daemon left running from `WORK_DIR`'s `bin/`, and puts the installed conf template back if a script left it patched, which happens when the time limit kills a script before its own cleanup. It writes each script's output, the daemons' logs and a `summary.md` with one row per script to `LOG_DIR`, a new directory under `${TMPDIR:-/tmp}` unless set. `SCRIPT_TIMEOUT` (1800 s by default) limits each script, and other variables, such as `PROTOCOLS=ofi+tcp` for `keeper_restart_held_test.sh`, pass through to the scripts. It exits 0 only when every script passed.

| Script | What it protects |
|---|---|
| `replay_completeness_test.sh` | With live reads on, replay returns a durable write within 3 s of acknowledgement, before seal and above `complete_through`. A tail waits for its frontier to pass the event. With live reads off, replay waits for seal. Runs on both transports. |
| `watermark_loop_test.sh` | Chunks are freed only once the grapher confirms them, none early, nothing lost across a grapher SIGSTOP, and the events are on disk afterwards. |
| `watermark_replay_split_test.sh` | A replay returns the same events whether they are on the keepers, archived, or split across both, with no duplicates. |
| `replay_fanout_timing_test.sh` | The player fetches from its keepers together: two keepers frozen with SIGSTOP cost one deadline, not two. |
| `watermark_exact_split_test.sh` | A replay splits exactly where the watermark puts it, while the data is on the keepers, archived, split, with the grapher stopped and after it resumes; one archive file per window, none rewritten. |
| `keeper_wal_crash_test.sh` | A keeper killed with SIGKILL right after it acknowledged durable writes ships every one of them to the archive once restarted, each exactly once in a replay, and the WAL segment is deleted after the grapher confirms. Before that archive write, a replay already returns them from the restarted keeper, and sending the same identities again does not store a second copy. Accepted writes made just before the same kill are lost, which is the negative control. |
| `keeper_wal_cap_test.sh` | With the grapher stopped and `durable_cap_mb` at 1, durable writes that sealed into an unconfirmed chunk make the next durable write return `CL_ERR_DURABILITY_FULL` with nothing stored. After the grapher runs, durable writes are admitted again and every acknowledged identity is replayed once. |
| `keeper_wal_shutdown_test.sh` | A durable write observed inside its group `fdatasync` is still answered `CL_SUCCESS` when the keeper is sent SIGTERM, a durable write after that gets `CL_ERR_DURABILITY_UNAVAILABLE` and is not stored, and the exit summary reports the events the grapher had not confirmed. |
| `keeper_wal_startup_test.sh` | A keeper whose older WAL segment contains a bad record exits without changing the files. A bad record in the last group, with an intact record after it, is copied aside and zeroed, the keeper stays up, and a replay returns the earlier event and not the intact one that followed the bad record. |
| `keeper_wal_off_test.sh` | A durable write to a keeper with the WAL off gets `CL_ERR_DURABILITY_UNAVAILABLE` at once with no retry and stores nothing, while accepted writes to the same keeper still work. It no longer deploys a v3.3.0 keeper: mixed-version deployments are not supported. |
| `keeper_restart_held_test.sh` | A keeper restarted while clients hold stories gets its pipelines back from the visor, accepts and durably stores new writes, is reached by the player's hot fetch, and the client reconnects at the same address; the durable events it acknowledged before the kill are recovered from its WAL. It runs the template's protocol and then the other one, 11 checks each; `PROTOCOLS` overrides the list. |
| `ingest_window_test.sh` | A keeper refuses accepted and durable events stamped too late or too early, stores none of them, answers a durable retry of a stored event from the WAL, and seals a chunk once no older event can still be admitted. With `ingest_window_mode` `off` it admits everything, counts what it would have refused and seals by the decay grace. |
| `ingest_frontier_test.sh` | With two keepers and the WAL on: every event below a keeper's `final_below` is in that fetch reply or already archived, including with writes that arrive late and are refused (a truncated reply fails the check); `final_below` never decreases, comes with `frontier_state` `claim` whenever it is above 0 (and is 0 with `mode_off` or `restart_gate`), keeps rising after the story is released, and does not drop when it is acquired again. A keeper killed and restarted with its clock 60 s behind admits nothing below its saved floor reservation and reports at least that much, with `claim` and no truncated answer. |
| `tail_gapfree_test.sh` | A replay's `complete_through` passes an event within the keeper partial chunk duration + late bound + 5 s, and every acknowledged event below it is in the reply once: with a keeper stopped (SIGSTOP) or killed (SIGKILL, WAL restart), with both keepers' fetches truncated, and for a write below it, which is refused. The old `ReplayStory` overload returns the same status and events. A `TailStory` reader paging 7 events at a time receives every acknowledged event once and in event order: with writers on several processes over two keepers, with the grapher stopped, with a keeper stopped until the grapher's W passes its unsealed keeper partial chunk (the tail stalls and names the keeper, then gets the late keeper partial chunk from it while the grapher is stopped, and a second reader from before it gets every event again), across a keeper SIGKILL and WAL restart (events only its WAL held come back after the restart), across a kill of the reader between printing and saving a batch and another after saving one, and from the start of a story whose older events are only archived, followed by new ones written while the grapher is stopped. It runs with each transport; `PROTOCOLS` overrides the list. |
| `reader_port_test.sh` | Several reader processes on one host each get every event: four started together, and `mpiexec -n 4`, each retrying a `CL_ERR_RPC_CAPACITY` refusal. A reader killed with SIGKILL during a replay sends no stale reply to a new reader on the same query port, and a reader whose fixed query port is taken exits with `CL_ERR_QUERY_SERVICE_UNAVAILABLE`. Both transports. |
| `keeper_wal_group_test.sh` | One `fdatasync` covers many durable writes: with 64 MPI ranks writing to one keeper whose RPC pool has 4 streams, a synced group holds more than 4 events. |
| `keeper_sigterm_stop_test.sh` | A keeper sent one SIGTERM while its last write is unconfirmed: its first stop attempt runs out with the grapher's confirmation still pending, and it exits by itself once the grapher confirms, inside `shutdown_confirm_timeout_secs`, with no second SIGTERM. |
| `mcp_tools_test.sh` | Runs `chronolog-mcp` over stdio against a private two-keeper deployment: recall and latest right after a write, an implicit end that waits for the frontier, two identities following each other, a second server with the same identity getting read-only state, SIGKILL during a durable remember followed by reconcile, an incomplete recall and UNKNOWN with a stopped keeper, SIGTERM releasing the story and keeping the recovery state, read-only recall after every daemon restarts, a reader killed during an archive follow (#768), and instance startup, attach lease and shutdown. |
| `instance_tools_test.sh` | `chronolog-instance` and the attach lease against real daemons in two private work directories: `up` with the WAL and live tail, a second `up` that changes nothing, an attached server listed by `status` and refusing `down`, `restart-keeper` after a keeper SIGKILL with the acknowledged events replayed again, `up` in the second work directory failing with a launch log while the first stays ready, and `down --force` reaching stopped with every daemon gone. |
| `event_fields_test.sh` | Kind, actor, attributes and links written by the Python client to two keepers come back equal from open chunks, sealed chunks and the archive, through replay, `playback(n)` and `TailStory`, after SIGKILL and restart of a keeper, and after a restart of all services. With `OLD_WORK_DIR` set, an archive and a WAL written by 3.10.0 are read with empty fields. It runs with each transport. |
| `event_filter_test.sh` | For 60 random filters, a replay over the archive, sealed chunks and an open chunk of two keepers, and a chain of tail calls once that chunk has sealed, return exactly the events that the test picks from the unfiltered replay, with the same coverage. Also with a keeper stopped, with a filter that matches none of 300,000 archived events, and beside a writer. It runs with each transport and needs a Debug install, because it reads the player's debug log. |
| `task_claim_test.sh` | Of 32 processes that claim one task at once exactly one is told to start, also for a takeover and a redo. A visor killed after it stored a claim and before it answered gives the same request id the same claim number after the restart. A claim that ends while the visor is down can be claimed again. All calls work with no keeper, grapher or player, and claims are answered while an acquire waits for a stopped keeper. A destroyed chronicle takes its claims with it. It runs with each transport. |
| `task_helper_test.sh` | With a new catalog and the old archive, `start` still answers `done` and `failed_before` with the old results. A holder killed between its outcome record and its finish leaves a task that the next `start` finds done, also when that `start` follows a claim that was released a moment before. With a stopped player or keeper `start` answers `unknown` and releases the claim, and `finish` says that the record is missing. The scripts of [Dividing work between agents](../../user-guide/dividing-work.md) work, with a stand-in for `sbatch`, and a takeover stops the running command within 90 s. Two commands under `chronolog-claim run` go on through a restart of the visor and their outcomes are recorded. It runs with each transport. |
| `mcp_search_test.sh` | An MCP server and a program without MCP write records, and a second MCP server with another identity finds them with `context_search` by kind, attribute, link and trace id in the archive, sealed chunks and an open chunk of two keepers, each once and field by field. A replaced record is marked and comes last. Once every chunk is sealed, the same searches are complete and final. No answer is complete while a keeper is stopped. Also checked: fields at every limit, a record and a state file of the 3.10.0 server (`context_recall` reads the record, a search by its kind does not find it), pages over events of the same time, a restart of all services, and a search without a time range. It runs with each transport. |
| `mcp_task_test.sh` | Agents claim, extend and end tasks with the four task tools through real MCP servers over stdio, on two keepers with the WAL on. Of two servers that claim one task at once one is told to start, and the other finds the result through the link in `done`. A server that is killed gets `already_yours` after its restart. A task finished by `chronolog-claim run` is `done` for an agent. With a new catalog on the old archive, a task that an agent ended is still `done`, and its result is found. With the visor stopped the tools answer `unknown` within their time limit, and a server that is told to stop while it looks for an earlier outcome leaves its claim to end. It runs with each transport. |
| `rpc_bulk_timeout_test.sh` | Runs the `Communication_RpcBulkLifetime_`, `RpcBulkReceiver_`, `RpcPlayerResponse_` and `RpcClientBulk_` cases one at a time on both transports. Deploys no daemons. |
| `rpc_deadline_matrix_test.sh` | Runs the `Integration_Client{Append,Metadata,Replay}Deadline` cases one at a time on both transports, compiles a program against the installed client headers, and checks a real `ReplayStory` that times out at the shipped 180 s budget. Deploys no daemons. |
| `rpc_lifecycle_deadline_test.sh` | With a keeper paused, a public playback stays within its budget, against real daemons; once per protocol in `PROTOCOLS`. |
| `keeper_leave_test.sh` | With two keepers in a recording group, stopping one with SIGTERM leaves the other usable: a new story is acquired, written, released and destroyed with its chronicle, a second one too, and the visor logs no refused start, no unconfirmed stop and no failed admin client. Before #743 every acquire after the keeper left returned `CL_ERR_NO_KEEPERS`. It uses the template's ports and refuses to start while any ChronoLog daemon runs on the host. |
| `visor_reboot_test.sh` | A full restart of every component keeps the visor's chronicles and stories from its catalog, with every written event replayed once. A destroyed story stays destroyed across another restart, a `--clean` refused by a keeper WAL directory leaves the catalog, and a `--clean` that runs removes it. It also checks the catalog path in the conf, that the catalog stays after `--stop` with no `-wal` file, and that the visor logs no NFS warning. It runs `deploy_local.sh --clean` on `WORK_DIR` three times (at its start and in checks 14 and 15), which deletes that tree's archive, generated confs, logs and catalog. It refuses to start when `WORK_DIR/wal` exists or daemons of `WORK_DIR` are running. `run_integration_tests.sh` runs every `*_test.sh`, so it wipes the tree too. It needs `BUILD_DIR`, and `H5DUMP` when the source tree has no `.spack-env`. |
| `visor_restart_test.sh` | The visor alone is killed with SIGKILL and relaunched with `deploy_local.sh --restart-visor` while the keepers, graphers, players and clients keep running, and later restarted twice more, once while running. The relaunched visor rebuilds its holds, leases, client records, rosters, pending stops and pending destroys from its catalog: every daemon registers again, a writer's calls during the outage succeed and a replay returns every acknowledged event once, a hold nobody renews and a stopped client's record expire after one lease, a destroy sent while a grapher is not registered blocks the name until that grapher registers and finishes it, and a stop owed to a keeper that was down reaches it when it registers. It runs with each transport. Like `visor_reboot_test.sh` it runs `deploy_local.sh --clean` on `WORK_DIR` and refuses to start when daemons of `WORK_DIR` run or `WORK_DIR/wal` exists. It needs `BUILD_DIR` for its probe. |

Run them one at a time; each deploys its own cluster on the same ports. Each stops its daemons on exit, and each that patches the installed configuration restores it. If one is interrupted, check for leftover daemons and for a `*.backup` file in `~/chronolog-install/chronolog/conf/`.

---

## The Distributed Pipeline Locally

The pull-request check that runs a multi-host deployment is the distributed pipeline: 7 containers (1 visor, 2 keepers, 2 graphers, 2 players), with cross-host RPC, MPI clients on several containers and, at the end, the archive on an NFS export. `docker/local_distributed_ci.sh` runs the same stages against your working tree:

```bash
docker/local_distributed_ci.sh -i IMAGE                 # the same topology as CI
docker/local_distributed_ci.sh -i IMAGE -k 1 -g 1 -p 1  # 4 containers, faster
docker/local_distributed_ci.sh -i IMAGE --keep          # leave the containers up
docker/local_distributed_ci.sh -i IMAGE --nfs           # also run the NFS pass (needs sudo)
docker/local_distributed_ci.sh -i IMAGE --wal-restart      # also run stage 11c, the keeper WAL kill and restart
docker/local_distributed_ci.sh -i IMAGE --wal-restart-only # run stage 11c alone, skipping stages 7-11
docker/local_distributed_ci.sh -i IMAGE --visor-restart      # also run stage 11d, the visor kill and restart
docker/local_distributed_ci.sh -i IMAGE --visor-restart-only # run stage 11d alone, skipping stages 7-11
docker/local_distributed_ci.sh -i IMAGE --task-claims        # also run stage 11e, task claims across containers
docker/local_distributed_ci.sh -i IMAGE --task-claims-only   # run stage 11e alone, skipping stages 7-11
```

`IMAGE` is the base image with Spack and the dependencies, as CI builds it (`ghcr.io/grc-iit/chronolog-base:sha-<hash>`). A full run with `--nfs` takes about 22 minutes. See [CI/CD](../guidelines/ci-cd.md#distributed-pipeline) for what each stage checks and what the NFS pass expects.

---

## AddressSanitizer

The normal Debug build has no sanitizer. Build a separate tree with the flags passed through the deploy script, install it, and run the unit tests:

```bash
tools/deploy/local_single_user_deploy.sh -b -t Debug -B ~/chronolog-build/Asan -I ~/chronolog-install-asan \
  --cxx-flags "-fsanitize=address -fno-omit-frame-pointer"
tools/deploy/local_single_user_deploy.sh -i -t Debug -B ~/chronolog-build/Asan -I ~/chronolog-install-asan

ASAN_OPTIONS=detect_leaks=1 ctest --test-dir ~/chronolog-build/Asan/Debug -R 'Unit_' --output-on-failure
```

Keep ASan and normal objects in separate build trees. With `detect_leaks=1`, the v3.6.0 baseline reports two 72-byte receiver leaks in `RDMATransferAgentLifetime.DeletingOneAgentLeavesTheOtherWorking`. Compare failures against the base commit. A checkout of 3.5.0 or older still has 27 failures, none an AddressSanitizer error: the StoryPipeline tests, the plugins' configuration tests and `Unit_PyClient_DurableBinding`.

---

## Workload Script

`tests/synthetic_workload/distributed_syslog.sh` is not registered with CTest. It ingests `/var/log/syslog` with `chrono-bench` from several nodes (the hosts in `conf/hosts_client`) against a running deployment.
