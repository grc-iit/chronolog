---
sidebar_position: 2
title: "ChronoVisor"
---

# ChronoVisor

**ChronoVisor is the orchestrating component of the ChronoLog system**. There is only one ChronoVisor process in a ChronoLog deployment, typically running on its own node.

ChronoVisor acts as the client-facing portal, managing client connections and metadata management requests. It also maintains the registry of active recording processes and distributes the load of data recording across the recording process groups.

<svg viewBox="0 0 720 706" width="100%" xmlns="http://www.w3.org/2000/svg" fontFamily="system-ui, sans-serif" role="img" aria-labelledby="visor-components-title visor-components-desc">
  <title id="visor-components-title">ChronoVisor components and catalog</title>
  <desc id="visor-components-desc">ClientPortalService routes requests to VisorClientPortal. The visor keeps names, client connections, story holds, recording assignments and pending work in a local SQLite catalog. KeeperRegistry tracks live recording processes as they register.</desc>
  <rect x="0" y="0" width="720" height="706" rx="10" fill="#1e2330"/>

  <!-- External: Client RPC calls -->
  <text x="360" y="16" textAnchor="middle" fill="#9ca3b0" fontSize="8" fontWeight="600">CLIENT RPC CALLS</text>
  <line x1="360" y1="20" x2="360" y2="32" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="360,34 356,28 364,28" fill="#c3e04d" fillOpacity="0.6"/>

  <!-- ClientPortalService (top-level RPC entry) -->
  <rect x="130" y="36" width="460" height="34" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.6"/>
  <text x="360" y="58" textAnchor="middle" fill="#c3e04d" fontSize="10" fontWeight="600">ClientPortalService</text>

  <text x="24" y="86" fill="#9ca3b0" fontSize="7" fontWeight="600">RPC LAYER</text>
  <line x1="20" y1="90" x2="700" y2="90" stroke="#9ca3b0" strokeWidth="0.75" strokeDasharray="6,4" strokeOpacity="0.4"/>

  <!-- ChronoVisor process boundary -->
  <rect x="20" y="96" width="680" height="602" rx="8" fill="none" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.25" strokeDasharray="8,4"/>
  <text x="32" y="110" fill="#c3e04d" fontSize="8" fontWeight="600" fillOpacity="0.6">CHRONOVISOR PROCESS</text>

  <!-- VisorClientPortal (central orchestrator) -->
  <rect x="180" y="118" width="360" height="42" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="196" cy="140" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="204" y="144" fill="#c3e04d" fontSize="10" fontWeight="600">VisorClientPortal</text>
  <text x="340" y="144" fill="#9ca3b0" fontSize="7">Central orchestrator for all client operations</text>

  <!-- Arrow: ClientPortalService -> VisorClientPortal -->
  <line x1="360" y1="70" x2="360" y2="116" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="360,118 356,112 364,112" fill="#c3e04d" fillOpacity="0.6"/>

  <!-- Three downward arrows from VisorClientPortal -->

  <!-- Left arrow: to ClientRegistryManager -->
  <line x1="240" y1="160" x2="140" y2="186" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="138,188 139,181 146,185" fill="#c3e04d" fillOpacity="0.6"/>

  <!-- Center arrow: to ChronicleMetaDirectory -->
  <line x1="360" y1="160" x2="360" y2="186" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="360,188 356,182 364,182" fill="#c3e04d" fillOpacity="0.6"/>

  <!-- Right arrow: to KeeperRegistry -->
  <line x1="480" y1="160" x2="580" y2="186" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="582,188 575,185 581,181" fill="#c3e04d" fillOpacity="0.6"/>

  <!-- LEFT: ClientRegistryManager -->
  <rect x="30" y="190" width="220" height="58" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="46" cy="208" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="54" y="212" fill="#c3e04d" fontSize="10" fontWeight="600">ClientRegistryManager</text>
  <text x="46" y="228" fill="#9ca3b0" fontSize="7">Tracks active client connections</text>
  <text x="46" y="238" fill="#9ca3b0" fontSize="7">and story acquisition sessions</text>

  <!-- CENTER: ChronicleMetaDirectory -->
  <rect x="260" y="190" width="220" height="58" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="276" cy="208" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="284" y="212" fill="#c3e04d" fontSize="10" fontWeight="600">ChronicleMetaDirectory</text>
  <text x="276" y="228" fill="#9ca3b0" fontSize="7">Manages chronicle and story metadata,</text>
  <text x="276" y="238" fill="#9ca3b0" fontSize="7">coordinates data acquisition</text>

  <!-- Bidirectional arrow: ClientRegistryManager <-> ChronicleMetaDirectory -->
  <line x1="250" y1="215" x2="258" y2="215" stroke="#4a90a4" strokeWidth="0.75" strokeOpacity="0.6"/>
  <polygon points="250,215 256,211 256,219" fill="#4a90a4" fillOpacity="0.5"/>
  <polygon points="260,215 254,211 254,219" fill="#4a90a4" fillOpacity="0.5"/>

  <!-- RIGHT: KeeperRegistry -->
  <rect x="490" y="190" width="200" height="58" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="506" cy="208" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="514" y="212" fill="#c3e04d" fontSize="10" fontWeight="600">KeeperRegistry</text>
  <text x="506" y="228" fill="#9ca3b0" fontSize="7">Manages recording groups,</text>
  <text x="506" y="238" fill="#9ca3b0" fontSize="7">assigns stories to groups</text>

  <!-- The visor reads and writes persistent state through VisorCatalogStore. -->
  <path d="M140 248 V257 H370 M370 248 V267 M590 248 V257 H370" fill="none" stroke="#4a90a4"/>
  <rect x="90" y="267" width="540" height="53" rx="6" fill="#252b3b" stroke="#4a90a4"/>
  <text x="360" y="284" textAnchor="middle" fill="#c3e04d" fontSize="11" fontWeight="600">VisorCatalogStore · SQLite on the visor's local disk</text>
  <text x="360" y="299" textAnchor="middle" fill="#e4e7ed" fontSize="9">Chronicles and stories, client connections and holds, recording groups and keeper rosters</text>
  <text x="360" y="312" textAnchor="middle" fill="#e4e7ed" fontSize="9">Pending stops and destroys</text>

  <g transform="translate(0 66)">

  <!-- KeeperRegistryService (external-facing RPC) -->
  <rect x="490" y="286" width="200" height="48" rx="6" fill="#252b3b" stroke="#c3e04d" strokeWidth="1" strokeOpacity="0.5"/>
  <circle cx="506" cy="304" r="3" fill="#c3e04d" fillOpacity="0.8"/>
  <text x="514" y="308" fill="#c3e04d" fontSize="10" fontWeight="600">KeeperRegistryService</text>
  <text x="506" y="322" fill="#9ca3b0" fontSize="7">Keeper, grapher and player registration and stats</text>

  <!-- Arrow: KeeperRegistryService -> KeeperRegistry -->
  <path d="M590 286 V264 H650 V188 H610 V184" fill="none" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="610,182 606,188 614,188" fill="#c3e04d" fillOpacity="0.6"/>

  <!-- Arrow: KeeperRegistry -> Recording Groups -->
  <path d="M690 158 H696 V275 H250 V288" fill="none" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <polygon points="250,290 246,284 254,284" fill="#c3e04d" fillOpacity="0.6"/>

  <!-- RECORDING GROUPS SECTION -->

  <!-- Recording Group 1 -->
  <rect x="30" y="290" width="440" height="126" rx="6" fill="none" stroke="#4a90a4" strokeWidth="0.75" strokeDasharray="6,3" strokeOpacity="0.4"/>
  <text x="42" y="304" fill="#4a90a4" fontSize="8" fontWeight="600" fillOpacity="0.7">RECORDING GROUP 1</text>

  <rect x="50" y="312" width="200" height="22" rx="4" fill="#252b3b" stroke="#3a4050" strokeWidth="0.75"/>
  <text x="150" y="327" textAnchor="middle" fill="#e4e7ed" fontSize="7">KeeperProcessEntry 1</text>

  <rect x="260" y="312" width="200" height="22" rx="4" fill="#252b3b" stroke="#3a4050" strokeWidth="0.75"/>
  <text x="360" y="327" textAnchor="middle" fill="#e4e7ed" fontSize="7">KeeperProcessEntry 2</text>

  <rect x="50" y="340" width="200" height="22" rx="4" fill="#252b3b" stroke="#3a4050" strokeWidth="0.75"/>
  <text x="150" y="355" textAnchor="middle" fill="#e4e7ed" fontSize="7">GrapherProcessEntry</text>

  <rect x="260" y="340" width="200" height="22" rx="4" fill="#252b3b" stroke="#3a4050" strokeWidth="0.75"/>
  <text x="360" y="355" textAnchor="middle" fill="#e4e7ed" fontSize="7">PlayerProcessEntry</text>

  <text x="150" y="385" textAnchor="middle" fill="#9ca3b0" fontSize="6">Each entry holds a DataStoreAdminClient for RPC to that process</text>

  <!-- Recording Group 2 -->
  <rect x="30" y="424" width="440" height="126" rx="6" fill="none" stroke="#4a90a4" strokeWidth="0.75" strokeDasharray="6,3" strokeOpacity="0.4"/>
  <text x="42" y="438" fill="#4a90a4" fontSize="8" fontWeight="600" fillOpacity="0.7">RECORDING GROUP 2</text>

  <rect x="50" y="446" width="200" height="22" rx="4" fill="#252b3b" stroke="#3a4050" strokeWidth="0.75"/>
  <text x="150" y="461" textAnchor="middle" fill="#e4e7ed" fontSize="7">KeeperProcessEntry 1</text>

  <rect x="260" y="446" width="200" height="22" rx="4" fill="#252b3b" stroke="#3a4050" strokeWidth="0.75"/>
  <text x="360" y="461" textAnchor="middle" fill="#e4e7ed" fontSize="7">KeeperProcessEntry 2</text>

  <rect x="50" y="474" width="200" height="22" rx="4" fill="#252b3b" stroke="#3a4050" strokeWidth="0.75"/>
  <text x="150" y="489" textAnchor="middle" fill="#e4e7ed" fontSize="7">GrapherProcessEntry</text>

  <rect x="260" y="474" width="200" height="22" rx="4" fill="#252b3b" stroke="#3a4050" strokeWidth="0.75"/>
  <text x="360" y="489" textAnchor="middle" fill="#e4e7ed" fontSize="7">PlayerProcessEntry</text>

  <text x="150" y="519" textAnchor="middle" fill="#9ca3b0" fontSize="6">Each entry holds a DataStoreAdminClient for RPC to that process</text>

  <!-- Outgoing arrows from Recording Groups to external processes -->
  <line x1="462" y1="350" x2="472" y2="350" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <text x="478" y="346" fill="#9ca3b0" fontSize="6">start/stop story</text>
  <text x="478" y="354" fill="#9ca3b0" fontSize="6">recording via RPC</text>
  <polygon points="474,350 468,346 468,354" fill="#c3e04d" fillOpacity="0.6"/>

  <line x1="462" y1="484" x2="472" y2="484" stroke="#c3e04d" strokeWidth="0.75" strokeOpacity="0.5"/>
  <text x="478" y="480" fill="#9ca3b0" fontSize="6">start/stop story</text>
  <text x="478" y="488" fill="#9ca3b0" fontSize="6">recording via RPC</text>
  <polygon points="474,484 468,480 468,488" fill="#c3e04d" fillOpacity="0.6"/>

  <!-- Ellipsis between groups -->
  <text x="250" y="418" textAnchor="middle" fill="#9ca3b0" fontSize="9">...</text>

  <!-- Bottom annotation -->
  <text x="360" y="580" textAnchor="middle" fill="#9ca3b0" fontSize="7" fontStyle="italic">KeeperRegistry selects a recording group for each acquired story from its story id (rendezvous hashing),</text>
  <text x="360" y="591" textAnchor="middle" fill="#9ca3b0" fontSize="7" fontStyle="italic">then issues start/stop recording RPCs to all processes in that group via DataStoreAdminClient</text>
  </g>
</svg>

| Component                              | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| ----------------------------------------| ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **Client Portal RPC Service**          | Manages communication sessions between client applications and ChronoVisor using a Thallium RPC engine configured for efficient concurrent connections. The Connect handshake carries a `protocol_version` field that the Visor matches against its own expected version; mismatches are rejected with `CL_ERR_PROTOCOL_VERSION_MISMATCH` so wire-level skew surfaces as a clean error rather than silent deserialization failures.                                                                                                          |
| **Client Registry**                    | Keeps track of all active client connections and clients' data acquisition requests for Chronicles and Stories.                                                                                                                                                                                                                                                                                                                                                                                                                              |
| **RecordingProcessRegistryService**    | Listens to RPC Registration and heartbeat/statistics messages coming from ChronoKeeper, ChronoGrapher, and ChronoPlayer processes and passes these messages to the Recording Group Registry to act upon.                                                                                                                                                                                                                                                                                                                                     |
| **Recording Group Registry**           | Monitors and manages the Recording Groups process composition and activity status. ChronoVisor uses this information to distribute the load of data recording by assigning each newly acquired story to a recording group chosen from the story id by rendezvous hashing over the groups that can record at that moment (an active ChronoGrapher and at least one active ChronoKeeper). The choice is the same every time the story is acquired while those groups stay the same, so a story released and acquired again returns to the group whose ChronoKeepers still hold its recent events; when a group joins or leaves, only the stories that move to or from it change group. The choice is made when a story is first acquired: a story keeps its group while any client holds it, even if that group stops being able to record. Recording Group Registry maintains **DataStoreAdminClient** connections to all registered ChronoKeepers, ChronoGraphers, and ChronoPlayers and uses them to issue RPC notifications about the start and stop of story recording to all recording processes involved. When a ChronoKeeper registers, ChronoVisor sends it a start notification for every story of its recording group that clients hold, so a keeper restarted after a crash gets pipelines for those stories again; a story released during that call is stopped on the keeper again. |
| **Chronicle and Story Meta Directory** | Manages the Chronicle and Story metadata for the ChronoLog system and keeps it in the visor's SQLite catalog (see [Visor catalog](../configuration/server-configuration.md#visor-catalog)), coordinating with Client Registry to track client data acquisition sessions for specific Chronicles and Stories, and with the Recording Group Registry for distributing data access tasks between the recording process groups.                                                                                                                                                                                                                                           |

## Starting and Stopping a Story

Since 3.6.0 every call ChronoVisor makes to a keeper, grapher or player has a deadline from ChronoVisor's own [`RpcPolicy`](../configuration/network-and-rpc.md#rpc-deadlines), and runs on one of 32 admin RPC slots.

- **Acquire.** When a client acquires a story that no client holds, ChronoVisor sends `start_story_recording` to the recording group's grapher and to every keeper of the group at once. Once the grapher and one keeper have confirmed, it waits up to 200 ms (at most half the time left) for the other keepers, and gives the client the keepers that confirmed by then. A keeper that does not answer is left out of the story. The player is told the confirmed keepers. When the story is released, a keeper whose start got no answer is sent a stop with the others, since its start may have run; stop is idempotent, and a keeper that never had the story ignores it.
- **Unconfirmed outcomes.** A start or stop whose outcome ChronoVisor could not confirm keeps the story owned instead of forgetting it; the client gets `CL_ERR_OUTCOME_UNCONFIRMED`. The next acquire of a story whose stop was not confirmed sends that stop again before it starts the story anew. The next acquire or release of a story whose start was not confirmed settles it once every start has returned: the story is active, with the keepers the player was told, if every start was confirmed; otherwise ChronoVisor sends a stop to each component whose start succeeded or may have run, and a later acquire starts the story anew. An acquire whose starts were sent keeps the client's acquisition even when it fails, since a start may have run, and returns `CL_ERR_OUTCOME_UNCONFIRMED` rather than a definite error. When that client acquires the story again, ChronoVisor answers with the story's current keepers instead of `CL_ERR_ACQUIRED`, settling the recording first if needed.
- **A keeper that comes back.** When a keeper registers again, for example after a restart, ChronoVisor starts on it the stories that clients still hold, in bounded waves, and logs `Started N of M held stories on keeper ...`. Stories for which no slot comes free within `control_ms` are given up with a warning.
- **Order of one client's calls.** A client's create, acquire, release and destroy of one name run in the order ChronoVisor admitted them. A request that waited, for example behind a slow call, until the same client's later request on that name, or its later `Disconnect`, had run, does nothing and answers `CL_ERR_OUTCOME_UNCONFIRMED`. The client gave up on it before it sent the later request, whose answer settles the outcome; without this, an acquire that waited could start a story after the client's retried release had been told the story was not held. An acquire by a client that is not connected, for example one admitted after that client's `Disconnect`, returns `CL_ERR_NO_CONNECTION` and adds nothing.
- **RPC slots.** ChronoVisor works on at most `rpc_slots` RPCs at once (template `32`), each with a worker thread of its own: each client request takes one while ChronoVisor works on it, and each call ChronoVisor makes to a grapher, keeper or player takes one until it is answered or Mercury gives up on it. An acquire of a story that no client holds takes its own request's slot plus one for the grapher, one for each keeper of the recording group and one for the player, all at once, so a group of K keepers needs K + 3 free slots. A client request that finds no free slot is dropped without a reply, and the client gets `CL_ERR_OUTCOME_UNCONFIRMED` when its `control_ms` runs out. ChronoVisor logs a warning for refused requests and starts, at most once a second, and when a keeper registers in a group whose K + 3 is larger than `rpc_slots`. ChronoVisor admits at most two client requests at once, one per handler thread, and works on one of them at a time; the others wait in the transport's queue without a slot, and their ChronoVisor budget starts only when they are admitted. A lease renewal (`RenewAcquisitions`) takes no slot and does not wait for those handler threads: it runs on a thread of its own and only moves the lease deadlines in memory, so it adds nothing to the rule below. An acquisition whose lease runs out is released as `ReleaseStory` releases it, one at a time, and its stop takes slots as a release's does. A destroy, and a create or acquire that sends a pending destroy again, takes its request's slot plus one for each of the G graphers. Set `rpc_slots` to at least the larger of K + 3 and G + 1, plus one for the other admitted request, plus one for each call to a stopped or unreachable component that may still be waiting for Mercury, at most 255. Set at least K + 5 slots to leave room for new acquires while held starts are running. At K + 4 slots or fewer, ChronoVisor limits recovery to one held start at a time. This limit counts starts, and each start may use more than one slot.
- **A keeper that leaves.** ChronoVisor keeps the admin client of a keeper that unregistered for `delayed_data_admin_exit_in_secs`, so calls already sent on it can finish; the next acquire after that frees it.

## Leases and visor restart

<svg viewBox="0 0 620 300" width="100%" xmlns="http://www.w3.org/2000/svg" fontFamily="system-ui, sans-serif" role="img" aria-labelledby="visor-restart-title visor-restart-desc">
  <title id="visor-restart-title">Recovery after a visor-only restart</title>
  <desc id="visor-restart-desc">The visor loads its SQLite catalog and restarts lease timers before opening RPC listeners. Running keepers, graphers and players receive CL_ERR_NOT_REGISTERED on their next stats RPC and register again. The visor restores held recordings and retries pending work as the relevant daemons return.</desc>
  <rect width="620" height="300" rx="10" fill="#1e2330"/>
  <path d="M310 73 V89 M310 140 V156 M310 207 V223" stroke="#c3e04d" strokeWidth="1.5"/>
  <path d="M305 84 L310 89 L315 84 M305 151 L310 156 L315 151 M305 218 L310 223 L315 218" fill="none" stroke="#c3e04d" strokeWidth="1.5"/>
  <g fill="#252b3b" stroke="#4a90a4">
    <rect x="24" y="22" width="572" height="51" rx="6"/>
    <rect x="24" y="89" width="572" height="51" rx="6"/>
    <rect x="24" y="156" width="572" height="51" rx="6"/>
    <rect x="24" y="223" width="572" height="55" rx="6"/>
  </g>
  <g fill="#c3e04d" fontSize="15" fontWeight="600">
    <text x="42" y="43">ChronoVisor restarts</text>
    <text x="42" y="110">The running daemons report stats</text>
    <text x="42" y="177">Keepers, graphers and players register again</text>
    <text x="42" y="244">ChronoVisor resumes catalog work as daemons return</text>
  </g>
  <g fill="#e4e7ed" fontSize="13">
    <text x="42" y="62">Loads the SQLite catalog, restores leases, then opens its RPC listeners.</text>
    <text x="42" y="129">The visor replies CL_ERR_NOT_REGISTERED.</text>
    <text x="42" y="196">Registration rebuilds the live process registry.</text>
    <text x="42" y="264">Sends pending stops, restores held recordings and retries pending destroys.</text>
  </g>
</svg>

ChronoVisor stores connected clients, story holds, recording assignments and
pending stops and destroys in its SQLite catalog. After a visor-only restart,
connected clients keep their IDs and can continue using their story handles
while their keepers stay up. Writes with an existing handle go to the keepers
during the outage. An idle client that connected before the restart can acquire
a story once its recording group is available again.

A client renews its connection and confirmed holds every third of the lease
period. The default period is 300 seconds, set by
`chrono_visor.acquisition_lease_secs`. An acquire that returned
`CL_ERR_OUTCOME_UNCONFIRMED` is renewed once a repeated acquire confirms the
hold. At startup, the visor restarts the timers for stored leases. When a hold
expires, the visor releases it and stops the recording if no clients remain.
An expired hold is reported as `CL_ERR_NOT_ACQUIRED` when a client uses its old
handle after renewal detects the expiry. If the visor has removed the connection
record, an acquire returns `CL_ERR_NO_CONNECTION`. Call `Disconnect`, then
`Connect`, and acquire the stories again.

The visor starts with an empty registry of live daemons. A keeper, grapher or
player whose stats report returns `CL_ERR_NOT_REGISTERED` registers again.
Re-registration restores the saved assignments and lets the visor send pending
stops before starting held stories again. If a held story has no saved roster,
a release covers the keepers registered when it computes the stop targets. An
absent keeper can retain its pipeline.

Use `deploy_local.sh --restart-visor` on a single host, or
`deploy_cluster.sh --restart-visor` or `single_user_deploy.sh --restart-visor`
on a cluster. The command reuses the existing configuration and catalog.
The keepers, graphers and players keep running. A replay can return events
still held by the keepers as well as events already in the archive, after the
recording group returns.

Client protocol 4 adds lease information to the Connect and Acquire replies.
Client protocol 7, in 3.8.0, adds `complete_through`, `holding_back`,
`next`, `frontier` and `status` to the reply format that replay and tail
share. A replay reply carries the last three at their defaults. Replay and
tail requests and replies also carry a reader session ID. A 3.8.0 visor
rejects an older client at Connect with `CL_ERR_PROTOCOL_VERSION_MISMATCH`. Mixed versions are not
supported. Rebuild applications and install the matching Python client when
upgrading, and upgrade the visor, keepers, graphers and players together.

3.11.0 uses client protocol 9. Events carry their [fields](../../client/cpp/api.md#event-fields), and
replay and tail requests carry an [event predicate](../../client/cpp/api.md#eventpredicate).
A 3.11.0 visor rejects older clients at `Connect` with `CL_ERR_PROTOCOL_VERSION_MISMATCH`.
All clients and all servers of a deployment run the same version.

3.12.0 uses client protocol 10, which adds the [task claim calls](../../client/cpp/api.md#task-claims).
A 3.12.0 visor rejects older clients at `Connect` with `CL_ERR_PROTOCOL_VERSION_MISMATCH`.
Upgrade the visor, keepers, graphers, players and clients together.

## Task claims

ChronoVisor answers the [task claim calls](../../client/cpp/api.md#task-claims) from its catalog alone,
without keepers, graphers or players. The catalog table `task_claims` keeps one row for each claim number:
chronicle, task name, holder, note, request id, claimed and end times, state and result. The current claim
of a task is the row with the highest number. Each change is one transaction, committed before the answer
is sent, so claims survive a visor restart.

- **Its own thread.** Task claim calls run on a handler stream of their own, so they do not wait behind a
  story acquire that is waiting for a keeper, and they take no RPC slot. They do not share the thread of
  lease renewals, because they wait for a disk sync. If the stream cannot be created, the visor logs it
  and serves claims on the shared handler threads.
- **Clock.** All task claim times are the visor's system clock, stored as absolute times. A restart neither
  ends nor extends a claim; if the clock is set back, claims last longer by that much. Expiry needs no
  timer: a held claim past its time counts as expired when it is next read.
- **Limit.** `seconds` is from 1 to `chrono_visor.task_claim_max_secs`; 0 and a larger value are refused.
- **Chronicles.** Claims are deleted with their chronicle. A live claim does not block a destroy, and a
  chronicle with a pending destroy refuses claims and takeovers.
- **Schema.** The catalog schema is version 3. A visor with task claims upgrades a version 1 or 2 catalog
  when it opens it. An older visor refuses a version 3 catalog, so keep a copy of the file before an
  upgrade you may have to undo.
- **A new catalog.** A visor that starts with an empty catalog has forgotten every claim, including
  finished and failed ones, so those tasks can be claimed again. Claim numbers then start at the current
  Unix time in microseconds, above every number of an earlier catalog unless the visor's clock was set
  back, so that a number from an earlier catalog is not given out again for the same task.

## Pending destroys

A destroy returns `CL_SUCCESS` once all registered graphers confirm and the
visor has stored pending work for known recording groups whose grapher is
absent. The missing graphers receive that work as individual story destroys
when they register. Re-creating or acquiring an affected name returns
`CL_ERR_DESTROY_PENDING` until the pending work finishes. A grapher that
accepted the request but could not delete the files leaves the name pending.
A later registration or another destroy retries the deletion.

If a registered grapher fails to confirm, the destroy returns
`CL_ERR_OUTCOME_UNCONFIRMED`. A subsequent destroy, create or acquire of the
name first resends the destroy. A create whose resend is still unconfirmed
returns `CL_ERR_CHRONICLE_EXISTS`. An acquire whose resend is still unconfirmed
returns `CL_ERR_OUTCOME_UNCONFIRMED`. If the resend removes the chronicle, create
the chronicle before acquiring a story in it. These states survive a visor
restart.

For a recording group that has been permanently removed, start `chrono-visor`
with `--forget-recording-group ID` and its usual `--config` argument. This
removes the group's pending work from the catalog. The visor refuses if
forgetting the group would delete a held story. It warns if it does not know
the ID. Verify the ID
and retire the group's old archive before forgetting it.
