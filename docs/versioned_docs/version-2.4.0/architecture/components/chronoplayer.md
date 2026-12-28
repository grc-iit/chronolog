---
sidebar_position: 4
title: "ChronoPlayer"
---

# ChronoPlayer

**ChronoPlayer** is the component responsible for the "story reading" side of the ChronoLog services, as it reads back the recorded data and serves the client applications' queries into the recorded events.

The ChronoPlayer design is the logical continuation of the internal design of ChronoKeeper and ChronoGrapher servers, as it is also based on the Story Pipeline model.

![ChronoPlayer](/component-icons/chrono-player-plain.svg)

- **Player Registry Client** is the client side of RPC communication between the ChronoPlayer process and ChronoVisor's ProcessRegistryService. Player Registry Client is used to send Register/Unregister messages and periodic Heartbeat/Statistics messages to the ChronoVisor.
- **Player Data Store Admin Service** is the service listening to the Start/Stop Story recording notifications from the ChronoVisor, these notifications trigger instantiation or dismantling of the appropriate active StoryPipelines based on the clients data access requests.
- **Player Recording Service** is part of the design. The 2.4.0 Player starts the admin and replay services.
- **Player Data Store** receives story-start and story-stop notifications. Replay requests read the HDF5 archive.
- **Playback Service** receives Story replay requests directly from clients and queues reads of the HDF5 archive.
- **Playback Response Transfer Agent** sends archived events back to the client using bulk RPC. The service reuses one agent per receiver endpoint.
- **Archive Reading Agent** reads the requested range and queues archive chunks for the response transfer agent.
