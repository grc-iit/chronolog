# ChronoLog range read with coverage metadata: Client.ReplayStoryInfo().
#
# ReplayStoryInfo returns (status, EventList, complete_through, holding_back).
# holding_back is a list of (keeper, HoldingBackReason). The keeper string is
# empty for the archive and for no roster. complete_through is the time below
# which the reply holds every event of the range that will ever be readable.
#
# Run with no arguments against a local visor on the reader_client.py defaults,
# or pass the same connection flags as tail_reader_client.py.
#
# See writer_client.py for the post-installation steps (PYTHONPATH /
# LD_LIBRARY_PATH / py_chronolog_client.so symlink) needed to import the
# py_chronolog_client module.

import argparse
import json


def parse_args():
    parser = argparse.ArgumentParser(
        description="ChronoLog range read with complete_through and holding_back"
    )
    parser.add_argument(
        "--config",
        help="ChronoLog client config JSON; its VisorClientPortalService and "
        "ClientQueryService blocks supply the connection details instead of "
        "the --visor-* and --query-* defaults",
    )
    parser.add_argument("--visor-ip", default="127.0.0.1")
    parser.add_argument("--visor-port", type=int, default=5555)
    parser.add_argument("--visor-provider", type=int, default=55)
    parser.add_argument("--query-ip", default="127.0.0.1")
    parser.add_argument("--query-port", type=int, default=5557)
    parser.add_argument("--query-provider", type=int, default=57)
    parser.add_argument("--protocol", default="ofi+tcp")
    parser.add_argument("--chronicle", default="py_chronicle")
    parser.add_argument("--story", default="my_story")
    parser.add_argument("--start", type=int, default=1)
    parser.add_argument("--end", type=int, default=2000000000000000000)
    return parser.parse_args()


def rpc_from(block, protocol, ip, port, provider):
    rpc = block["rpc"]
    return (
        rpc.get("protocol_conf", protocol),
        rpc.get("service_ip", ip),
        int(rpc.get("service_base_port", port)),
        int(rpc.get("service_provider_id", provider)),
    )


def confs_from(args, py_chronolog_client):
    visor_protocol, visor_ip, visor_port, visor_provider = (
        args.protocol,
        args.visor_ip,
        args.visor_port,
        args.visor_provider,
    )
    query_protocol, query_ip, query_port, query_provider = (
        args.protocol,
        args.query_ip,
        args.query_port,
        args.query_provider,
    )
    if args.config:
        with open(args.config) as conf_file:
            client = json.load(conf_file)["chrono_client"]
        visor_protocol, visor_ip, visor_port, visor_provider = rpc_from(
            client["VisorClientPortalService"],
            visor_protocol,
            visor_ip,
            visor_port,
            visor_provider,
        )
        query_protocol, query_ip, query_port, query_provider = rpc_from(
            client["ClientQueryService"],
            query_protocol,
            query_ip,
            query_port,
            query_provider,
        )
    print(
        " connecting to ChronoVisor at {}://{}:{}@{}".format(
            visor_protocol, visor_ip, visor_port, visor_provider
        )
    )
    print(
        " query service at {}://{}:{}@{}".format(
            query_protocol, query_ip, query_port, query_provider
        )
    )
    portal = py_chronolog_client.ClientPortalServiceConf(
        visor_protocol, visor_ip, visor_port, visor_provider
    )
    query = py_chronolog_client.ClientQueryServiceConf(
        query_protocol, query_ip, query_port, query_provider
    )
    return portal, query


def replay_info_client():
    args = parse_args()
    print("Basic test for py_chronolog_client ReplayStoryInfo")

    # NOTE: if you having issues importing py_chronolog_client
    # see post installation instructions at the top of writer_client.py

    import py_chronolog_client

    portal, query = confs_from(args, py_chronolog_client)
    reader_client = py_chronolog_client.Client(portal, query)

    return_code = reader_client.Connect()
    print("\n client.Connect() call returns:", return_code)

    return_tuple = reader_client.AcquireStory(args.chronicle, args.story)
    print("\n client.AcquireStory() returned:", return_tuple)

    status, event_series, complete_through, holding_back = reader_client.ReplayStoryInfo(
        args.chronicle, args.story, args.start, args.end
    )

    print("\n client.ReplayStoryInfo() call returns:", status)
    print(
        "\n client.ReplayStoryInfo() call returns event_series : ",
        event_series,
        "with ",
        len(event_series),
        " events",
    )
    print("\n complete_through:", complete_through)
    print("\n holding_back:", len(holding_back), "entries")
    for keeper, reason in holding_back:
        print("  keeper:", repr(keeper), "reason:", reason)

    if len(event_series) > 0:
        for event in event_series:
            print(
                "event:",
                event.time(),
                event.client_id(),
                event.index(),
                event.log_record(),
            )

    return_code = reader_client.ReleaseStory(args.chronicle, args.story)
    print("\n client.ReleaseStory() returned:", return_code)

    return_code = reader_client.Disconnect()
    print("\n client.Disconnect() returned:", return_code)


if __name__ == "__main__":
    replay_info_client()
