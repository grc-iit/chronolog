"""Records and a state file written by the MCP server of 3.10.0 (commit 187e1bc4), as literal text.

The 3.10.0 tools wrote them against its own fake backend: identity team/planner, agent self, story
chronolog/notes. The op-* operations have the arguments FAILURE. The old-* operations have REFUSED_TODAY,
which 3.10.0 stored and a write refuses now. The word after the dash is the outcome in the state file;
permanent, timed and untimed are unresolved. Do not generate this file with the code under test.
"""
CLIENT_ID = 1001
CLOCK_NS = 1700000040000000000

LINK = {"type": "caused_by", "event_id": {"story": "runs", "time": "17", "client_id": "18", "index": "19"}}
FAILURE = {"content": "srun failed", "kind": "failure", "attributes": {"exit_code": 137}, "links": [LINK]}
REFUSED_TODAY = {
    "content": "srun failed", "kind": "failure", "attributes": {"": 1},
    "links": [{"type": "", "event_id": {"story": "", "time": "0", "client_id": "0", "index": "0"}}],
}

# (time, index, record), in event order
RECORDS = [
    (1700000000000000000, 0, (
        r'{"actor":"agent-context/v1:[\"team/planner\",\"self\"]","attrs":{},"body":"alpha","chronolog_mcp":1,'
        r'"ct":"text/plain; charset=utf-8","enc":"utf8","kind":null,"links":[],"op":"plain","span":"","trace":'
        r'""}'
    )),
    (1700000000000000001, 1, (
        r'{"actor":"agent-context/v1:[\"team/planner\",\"self\"]","attrs":{"exit_code":137,"größe":"ß","nested'
        r'":{"a":[1,"2"],"b":1},"none":null,"ok":true,"ratio":0.5},"body":"café 漢字 🙂\nline two","chronolog_mcp'
        r'":1,"ct":"text/markdown","enc":"utf8","kind":"é","links":[{"event_id":{"client_id":"18","index":"19"'
        r',"story":"runs","time":"17"},"type":"caused_by"},{"event_id":{"client_id":"007","index":"0","story":'
        r'"","time":"0"},"type":""}],"op":"mixed","span":"span-1","trace":"trace-1"}'
    )),
    (1700000000000000002, 2, (
        r'{"actor":"agent-context/v1:[\"team/planner\",\"self\"]","attrs":{},"body":"/wBh","chronolog_mcp":1,"'
        r'ct":"application/octet-stream","enc":"base64","kind":"","links":[],"op":"binary","span":"","trace":"'
        r'"}'
    )),
    (1700000000000000003, 3, (
        r'{"actor":"agent-context/v1:[\"team/planner\",\"self\"]","attrs":{"exit_code":137},"body":"srun faile'
        r'd","chronolog_mcp":1,"ct":"text/plain; charset=utf-8","enc":"utf8","kind":"failure","links":[{"event'
        r'_id":{"client_id":"18","index":"19","story":"runs","time":"17"},"type":"caused_by"}],"op":"op-durabl'
        r'e","span":"","trace":""}'
    )),
    (1700000000000000004, 4, (
        r'{"actor":"agent-context/v1:[\"team/planner\",\"self\"]","attrs":{"exit_code":137},"body":"srun faile'
        r'd","chronolog_mcp":1,"ct":"text/plain; charset=utf-8","enc":"utf8","kind":"failure","links":[{"event'
        r'_id":{"client_id":"18","index":"19","story":"runs","time":"17"},"type":"caused_by"}],"op":"op-accept'
        r'ed","span":"","trace":""}'
    )),
    (1700000000000000005, 5, (
        r'{"actor":"agent-context/v1:[\"team/planner\",\"self\"]","attrs":{"exit_code":137},"body":"srun faile'
        r'd","chronolog_mcp":1,"ct":"text/plain; charset=utf-8","enc":"utf8","kind":"failure","links":[{"event'
        r'_id":{"client_id":"18","index":"19","story":"runs","time":"17"},"type":"caused_by"}],"op":"op-landed'
        r'","span":"","trace":""}'
    )),
    (1700000020000000001, 8, (
        r'{"actor":"agent-context/v1:[\"team/planner\",\"self\"]","attrs":{"exit_code":137},"body":"srun faile'
        r'd","chronolog_mcp":1,"ct":"text/plain; charset=utf-8","enc":"utf8","kind":"failure","links":[{"event'
        r'_id":{"client_id":"18","index":"19","story":"runs","time":"17"},"type":"caused_by"}],"op":"op-timed"'
        r',"span":"","trace":""}'
    )),
    (1700000020000000002, 9, (
        r'{"actor":"agent-context/v1:[\"team/planner\",\"self\"]","attrs":{"exit_code":137},"body":"srun faile'
        r'd","chronolog_mcp":1,"ct":"text/plain; charset=utf-8","enc":"utf8","kind":"failure","links":[{"event'
        r'_id":{"client_id":"18","index":"19","story":"runs","time":"17"},"type":"caused_by"}],"op":"op-untime'
        r'd","span":"","trace":""}'
    )),
    (1700000020000000003, 10, (
        r'{"actor":"agent-context/v1:[\"team/planner\",\"self\"]","attrs":{"":1},"body":"srun failed","chronol'
        r'og_mcp":1,"ct":"text/plain; charset=utf-8","enc":"utf8","kind":"failure","links":[{"event_id":{"clie'
        r'nt_id":"0","index":"0","story":"","time":"0"},"type":""}],"op":"old-durable","span":"","trace":""}'
    )),
    (1700000020000000004, 11, (
        r'{"actor":"agent-context/v1:[\"team/planner\",\"self\"]","attrs":{"":1},"body":"srun failed","chronol'
        r'og_mcp":1,"ct":"text/plain; charset=utf-8","enc":"utf8","kind":"failure","links":[{"event_id":{"clie'
        r'nt_id":"0","index":"0","story":"","time":"0"},"type":""}],"op":"old-accepted","span":"","trace":""}'
    )),
    (1700000020000000005, 12, (
        r'{"actor":"agent-context/v1:[\"team/planner\",\"self\"]","attrs":{"":1},"body":"srun failed","chronol'
        r'og_mcp":1,"ct":"text/plain; charset=utf-8","enc":"utf8","kind":"failure","links":[{"event_id":{"clie'
        r'nt_id":"0","index":"0","story":"","time":"0"},"type":""}],"op":"old-landed","span":"","trace":""}'
    )),
    (1700000040000000001, 15, (
        r'{"actor":"agent-context/v1:[\"team/planner\",\"self\"]","attrs":{"":1},"body":"srun failed","chronol'
        r'og_mcp":1,"ct":"text/plain; charset=utf-8","enc":"utf8","kind":"failure","links":[{"event_id":{"clie'
        r'nt_id":"0","index":"0","story":"","time":"0"},"type":""}],"op":"old-timed","span":"","trace":""}'
    )),
    (1700000040000000002, 16, (
        r'{"actor":"agent-context/v1:[\"team/planner\",\"self\"]","attrs":{"":1},"body":"srun failed","chronol'
        r'og_mcp":1,"ct":"text/plain; charset=utf-8","enc":"utf8","kind":"failure","links":[{"event_id":{"clie'
        r'nt_id":"0","index":"0","story":"","time":"0"},"type":""}],"op":"old-untimed","span":"","trace":""}'
    )),
]

STATE = (
    r'{"version":2,"contexts":{"self":{"chronolog/notes":{"operations":['
    r'{"op":"plain",'
    r'"digest":"55d39e6bd89233212ecfd2a7c7965013ec93c1394988b2bd620d17f5a0a153a4",'
    r'"outcome":"durable","time":1700000000000000000,"client_id":null,"floor":1699999984000000000,'
    r'"deployment":"portal:ofi+tcp://fake:5555/55"},'
    r'{"op":"mixed",'
    r'"digest":"ac29b2c9721c9513dbf6f4b45168d2e631db126686aa945f1643e75115b84353",'
    r'"outcome":"durable","time":1700000000000000001,"client_id":null,"floor":1699999984000000000,'
    r'"deployment":"portal:ofi+tcp://fake:5555/55"},'
    r'{"op":"binary",'
    r'"digest":"1dec73c079354ad6e86cbc52fcc77aebbe07244a42a9a5971d3a2d4fcc685d24",'
    r'"outcome":"durable","time":1700000000000000002,"client_id":null,"floor":1699999984000000000,'
    r'"deployment":"portal:ofi+tcp://fake:5555/55"},'
    r'{"op":"op-durable",'
    r'"digest":"6424f140ed4da9b917f7909bad27e1408b330ed1b700c19b0a615ddee0367e3d",'
    r'"outcome":"durable","time":1700000000000000003,"client_id":null,"floor":1699999984000000000,'
    r'"deployment":"portal:ofi+tcp://fake:5555/55"},'
    r'{"op":"op-accepted",'
    r'"digest":"6424f140ed4da9b917f7909bad27e1408b330ed1b700c19b0a615ddee0367e3d",'
    r'"outcome":"ram_only_may_vanish","time":1700000000000000004,"client_id":null,"floor":1699999984000000000,'
    r'"deployment":"portal:ofi+tcp://fake:5555/55"},'
    r'{"op":"op-rejected",'
    r'"digest":"6424f140ed4da9b917f7909bad27e1408b330ed1b700c19b0a615ddee0367e3d",'
    r'"outcome":"rejected","time":null,"client_id":null,"floor":1699999984000000000,'
    r'"deployment":"portal:ofi+tcp://fake:5555/55"},'
    r'{"op":"op-landed",'
    r'"digest":"6424f140ed4da9b917f7909bad27e1408b330ed1b700c19b0a615ddee0367e3d",'
    r'"outcome":"landed","time":1700000000000000005,"client_id":1001,"floor":1699999984000000000,'
    r'"deployment":"portal:ofi+tcp://fake:5555/55"},'
    r'{"op":"op-absent",'
    r'"digest":"6424f140ed4da9b917f7909bad27e1408b330ed1b700c19b0a615ddee0367e3d",'
    r'"outcome":"absent","time":1700000000000000006,"client_id":null,"floor":1699999984000000000,'
    r'"deployment":"portal:ofi+tcp://fake:5555/55"},'
    r'{"op":"op-permanent",'
    r'"digest":"6424f140ed4da9b917f7909bad27e1408b330ed1b700c19b0a615ddee0367e3d",'
    r'"outcome":"permanently_unknown","time":null,"client_id":null,"floor":1700000000000000007,'
    r'"deployment":"portal:ofi+tcp://fake:5555/55"},'
    r'{"op":"op-timed",'
    r'"digest":"6424f140ed4da9b917f7909bad27e1408b330ed1b700c19b0a615ddee0367e3d",'
    r'"outcome":"unknown","time":1700000020000000001,"client_id":null,"floor":1700000000000000007,'
    r'"deployment":"portal:ofi+tcp://fake:5555/55"},'
    r'{"op":"op-untimed",'
    r'"digest":"6424f140ed4da9b917f7909bad27e1408b330ed1b700c19b0a615ddee0367e3d",'
    r'"outcome":"unknown","time":null,"client_id":null,"floor":1700000000000000007,'
    r'"deployment":"portal:ofi+tcp://fake:5555/55"},'
    r'{"op":"old-durable",'
    r'"digest":"29fe68242f1285f22128bb913987a7b047c15d5403e9359b07156eb81cfc2d03",'
    r'"outcome":"durable","time":1700000020000000003,"client_id":null,"floor":1700000000000000007,'
    r'"deployment":"portal:ofi+tcp://fake:5555/55"},'
    r'{"op":"old-accepted",'
    r'"digest":"29fe68242f1285f22128bb913987a7b047c15d5403e9359b07156eb81cfc2d03",'
    r'"outcome":"ram_only_may_vanish","time":1700000020000000004,"client_id":null,"floor":1700000000000000007,'
    r'"deployment":"portal:ofi+tcp://fake:5555/55"},'
    r'{"op":"old-rejected",'
    r'"digest":"29fe68242f1285f22128bb913987a7b047c15d5403e9359b07156eb81cfc2d03",'
    r'"outcome":"rejected","time":null,"client_id":null,"floor":1700000000000000007,'
    r'"deployment":"portal:ofi+tcp://fake:5555/55"},'
    r'{"op":"old-landed",'
    r'"digest":"29fe68242f1285f22128bb913987a7b047c15d5403e9359b07156eb81cfc2d03",'
    r'"outcome":"landed","time":1700000020000000005,"client_id":1001,"floor":1700000000000000007,'
    r'"deployment":"portal:ofi+tcp://fake:5555/55"},'
    r'{"op":"old-absent",'
    r'"digest":"29fe68242f1285f22128bb913987a7b047c15d5403e9359b07156eb81cfc2d03",'
    r'"outcome":"absent","time":1700000020000000006,"client_id":null,"floor":1700000004000000000,'
    r'"deployment":"portal:ofi+tcp://fake:5555/55"},'
    r'{"op":"old-permanent",'
    r'"digest":"29fe68242f1285f22128bb913987a7b047c15d5403e9359b07156eb81cfc2d03",'
    r'"outcome":"permanently_unknown","time":null,"client_id":null,"floor":1700000020000000007,'
    r'"deployment":"portal:ofi+tcp://fake:5555/55"},'
    r'{"op":"old-timed",'
    r'"digest":"29fe68242f1285f22128bb913987a7b047c15d5403e9359b07156eb81cfc2d03",'
    r'"outcome":"unknown","time":1700000040000000001,"client_id":null,"floor":1700000020000000007,'
    r'"deployment":"portal:ofi+tcp://fake:5555/55"},'
    r'{"op":"old-untimed",'
    r'"digest":"29fe68242f1285f22128bb913987a7b047c15d5403e9359b07156eb81cfc2d03",'
    r'"outcome":"unknown","time":null,"client_id":null,"floor":1700000020000000007,'
    r'"deployment":"portal:ofi+tcp://fake:5555/55"}],'
    r'"processed":null,"deployment":null}}},'
    r'"frontiers":{"chronolog/notes":{"value":1700000020000000007,'
    r'"seen_at":1798201681217118878,'
    r'"deployment":"portal:ofi+tcp://fake:5555/55"}},'
    r'"checkpoints":{}}'
)

# Writes of the same server that were left unknown and whose content is stored as base64:
# (operation id, content argument, record, recorded digest).
BASE64 = [
    ("escaped", "\udcc3\udca9", (
        r'{"actor":"agent-context/v1:[\"team/planner\",\"self\"]","attrs":{},'
        r'"body":"w6k=","chronolog_mcp":1,"ct":"text/plain; charset=utf-8","enc":"base64",'
        r'"kind":null,"links":[],"op":"escaped","span":"","trace":""}'
    ), "8efd6387f4d31e6b93ba697e493842a719e629a16f7e2597f034af85682b8ad2"),
    ("bytes", {"encoding": "base64", "data": "/wBh"}, (
        r'{"actor":"agent-context/v1:[\"team/planner\",\"self\"]","attrs":{},'
        r'"body":"/wBh","chronolog_mcp":1,"ct":"application/octet-stream","enc":"base64",'
        r'"kind":null,"links":[],"op":"bytes","span":"","trace":""}'
    ), "6d22ca6ab5e3f4e849e3a28b3a6cfaf61745b1975dd057f0e5b5383d9f9af38b"),
    ("nul", "a\x00b", (
        r'{"actor":"agent-context/v1:[\"team/planner\",\"self\"]","attrs":{},'
        r'"body":"YQBi","chronolog_mcp":1,"ct":"text/plain; charset=utf-8","enc":"base64",'
        r'"kind":null,"links":[],"op":"nul","span":"","trace":""}'
    ), "507ea3f8aaab1ae4a45a01a80e10abf19ac1dbf190bc7df1f272809ee203cf22"),
]

# The same by the server of LONG_IDENTITY, whose actor of 257 bytes is over today's limit:
# (operation id, kind argument, record, recorded digest). The content argument is "srun failed".
LONG_IDENTITY = "i" * 229
LONG_ACTOR = [
    ("null", None, (
        r'{"actor":"agent-context/v1:[\"' + LONG_IDENTITY + r'\",\"self\"]","attrs":{},'
        r'"body":"srun failed","chronolog_mcp":1,"ct":"text/plain; charset=utf-8","enc":"utf8",'
        r'"kind":null,"links":[],"op":"null","span":"","trace":""}'
    ), "5c9ca36216f88cc9c5014381f04591b92a048c2ff14172d1cb2d7e968ae3bf6e"),
    ("empty", "", (
        r'{"actor":"agent-context/v1:[\"' + LONG_IDENTITY + r'\",\"self\"]","attrs":{},'
        r'"body":"srun failed","chronolog_mcp":1,"ct":"text/plain; charset=utf-8","enc":"utf8",'
        r'"kind":"","links":[],"op":"empty","span":"","trace":""}'
    ), "5c7084fdb421dd37a5b38b7ae1af4c8b4da5e9d97a96fd672e29c0de0dc107ae"),
]

# What context_recall of 3.10.0 shows for the first three records with view full. The compact view
# leaves out attributes, trace_id, span_id, operation_id and follow_token.
RECALLED = [
    {
        "id": {"story": "notes", "time": "1700000000000000000", "client_id": "1001", "index": "0"},
        "at": "a1.WyJjaHJvbm9sb2cvbm90ZXMiLCIxNzAwMDAwMDAwMDAwMDAwMDAwIiwiMTAwMSIsIjAiXQ",
        "content_type": "text/plain; charset=utf-8",
        "content": {"encoding": "utf8", "data": "alpha"},
        "kind": None,
        "actor": "agent-context/v1:[\"team/planner\",\"self\"]",
        "links": [],
        "attributes": {},
        "trace_id": "",
        "span_id": "",
        "operation_id": "plain",
        "follow_token": "f1.WyJjaHJvbm9sb2cvbm90ZXMiLCIxNzAwMDAwMDAwMDAwMDAwMDAwIix0cnVlLCIxMDAxIiwiMCJd",
    },
    {
        "id": {"story": "notes", "time": "1700000000000000001", "client_id": "1001", "index": "1"},
        "at": "a1.WyJjaHJvbm9sb2cvbm90ZXMiLCIxNzAwMDAwMDAwMDAwMDAwMDAxIiwiMTAwMSIsIjEiXQ",
        "content_type": "text/markdown",
        "content": {"encoding": "utf8", "data": "café 漢字 🙂\nline two"},
        "kind": "é",
        "actor": "agent-context/v1:[\"team/planner\",\"self\"]",
        "links": [
            {"type": "caused_by", "event_id": {"story": "runs", "time": "17", "client_id": "18", "index": "19"}},
            {"type": "", "event_id": {"story": "", "time": "0", "client_id": "007", "index": "0"}},
        ],
        "attributes": {
            "exit_code": 137, "größe": "ß", "nested": {"a": [1, "2"], "b": 1}, "none": None, "ok": True, "ratio": 0.5,
        },
        "trace_id": "trace-1",
        "span_id": "span-1",
        "operation_id": "mixed",
        "follow_token": "f1.WyJjaHJvbm9sb2cvbm90ZXMiLCIxNzAwMDAwMDAwMDAwMDAwMDAxIix0cnVlLCIxMDAxIiwiMSJd",
    },
    {
        "id": {"story": "notes", "time": "1700000000000000002", "client_id": "1001", "index": "2"},
        "at": "a1.WyJjaHJvbm9sb2cvbm90ZXMiLCIxNzAwMDAwMDAwMDAwMDAwMDAyIiwiMTAwMSIsIjIiXQ",
        "content_type": "application/octet-stream",
        "content": {"encoding": "base64", "data": "/wBh"},
        "kind": "",
        "actor": "agent-context/v1:[\"team/planner\",\"self\"]",
        "links": [],
        "attributes": {},
        "trace_id": "",
        "span_id": "",
        "operation_id": "binary",
        "follow_token": "f1.WyJjaHJvbm9sb2cvbm90ZXMiLCIxNzAwMDAwMDAwMDAwMDAwMDAyIix0cnVlLCIxMDAxIiwiMiJd",
    },
]

# Operations of the same server with a trace or a span: (operation id, changes to FAILURE, record, recorded
# digest). Both come from encode() and digest() of chronomcp/envelope.py at 187e1bc44, run from a scratch
# copy of that commit, with the Memory that its context_remember built from FAILURE and the changes.
TRACED = [
    ("trace-argument", {"trace_id": "trace-7"}, (
        r'{"actor":"agent-context/v1:[\"team/planner\",\"self\"]","attrs":{"exit_code":137},"body":"srun faile'
        r'd","chronolog_mcp":1,"ct":"text/plain; charset=utf-8","enc":"utf8","kind":"failure","links":[{"event'
        r'_id":{"client_id":"18","index":"19","story":"runs","time":"17"},"type":"caused_by"}],"op":"trace-arg'
        r'ument","span":"","trace":"trace-7"}'
    ), "6b33fb240063e47ba80d7d5a728ed0230f3e9f9668c1b72ebb9f4ba86cd08544"),
    ("trace-attribute", {"attributes": {"exit_code": 137, "trace_id": "trace-7"}}, (
        r'{"actor":"agent-context/v1:[\"team/planner\",\"self\"]","attrs":{"exit_code":137,"trace_id":"trace-7'
        r'"},"body":"srun failed","chronolog_mcp":1,"ct":"text/plain; charset=utf-8","enc":"utf8","kind":"fail'
        r'ure","links":[{"event_id":{"client_id":"18","index":"19","story":"runs","time":"17"},"type":"caused_'
        r'by"}],"op":"trace-attribute","span":"","trace":""}'
    ), "0d6ded1f2afeedb057c954b4a31dc47a6594d050bc5b7a4f4f2edff2adbcdd09"),
    ("trace-equal", {"trace_id": "trace-7", "attributes": {"exit_code": 137, "trace_id": "trace-7"}}, (
        r'{"actor":"agent-context/v1:[\"team/planner\",\"self\"]","attrs":{"exit_code":137,"trace_id":"trace-7'
        r'"},"body":"srun failed","chronolog_mcp":1,"ct":"text/plain; charset=utf-8","enc":"utf8","kind":"fail'
        r'ure","links":[{"event_id":{"client_id":"18","index":"19","story":"runs","time":"17"},"type":"caused_'
        r'by"}],"op":"trace-equal","span":"","trace":"trace-7"}'
    ), "f568857424e47eb78e8d1b049f1fe5c15274e25ec414243375fceb7af1a8c0bd"),
    ("trace-differ", {"trace_id": "trace-7", "attributes": {"exit_code": 137, "trace_id": "other"}}, (
        r'{"actor":"agent-context/v1:[\"team/planner\",\"self\"]","attrs":{"exit_code":137,"trace_id":"other"}'
        r',"body":"srun failed","chronolog_mcp":1,"ct":"text/plain; charset=utf-8","enc":"utf8","kind":"failur'
        r'e","links":[{"event_id":{"client_id":"18","index":"19","story":"runs","time":"17"},"type":"caused_by'
        r'"}],"op":"trace-differ","span":"","trace":"trace-7"}'
    ), "4e5386fbd3bbb8931cea9bee36703c3d46dc035bbb98aa756e01c2419ccc5c69"),
    ("span-argument", {"span_id": "span-7"}, (
        r'{"actor":"agent-context/v1:[\"team/planner\",\"self\"]","attrs":{"exit_code":137},"body":"srun faile'
        r'd","chronolog_mcp":1,"ct":"text/plain; charset=utf-8","enc":"utf8","kind":"failure","links":[{"event'
        r'_id":{"client_id":"18","index":"19","story":"runs","time":"17"},"type":"caused_by"}],"op":"span-argu'
        r'ment","span":"span-7","trace":""}'
    ), "d90c07dc9c6a616b1122afa94165e55a65c49e51244a2e850630c8afa5c67d3c"),
    ("span-attribute", {"attributes": {"exit_code": 137, "span_id": "span-7"}}, (
        r'{"actor":"agent-context/v1:[\"team/planner\",\"self\"]","attrs":{"exit_code":137,"span_id":"span-7"}'
        r',"body":"srun failed","chronolog_mcp":1,"ct":"text/plain; charset=utf-8","enc":"utf8","kind":"failur'
        r'e","links":[{"event_id":{"client_id":"18","index":"19","story":"runs","time":"17"},"type":"caused_by'
        r'"}],"op":"span-attribute","span":"","trace":""}'
    ), "b83244e28bf752246506f644cc8c1762adf7e0f1ea80c3d8b7ae4452342ed44c"),
    ("span-equal", {"span_id": "span-7", "attributes": {"exit_code": 137, "span_id": "span-7"}}, (
        r'{"actor":"agent-context/v1:[\"team/planner\",\"self\"]","attrs":{"exit_code":137,"span_id":"span-7"}'
        r',"body":"srun failed","chronolog_mcp":1,"ct":"text/plain; charset=utf-8","enc":"utf8","kind":"failur'
        r'e","links":[{"event_id":{"client_id":"18","index":"19","story":"runs","time":"17"},"type":"caused_by'
        r'"}],"op":"span-equal","span":"span-7","trace":""}'
    ), "42354b7def51f014a976c99f04393433b97e4cad63b95acbd431b679abc95a1a"),
    ("span-differ", {"span_id": "span-7", "attributes": {"exit_code": 137, "span_id": "other"}}, (
        r'{"actor":"agent-context/v1:[\"team/planner\",\"self\"]","attrs":{"exit_code":137,"span_id":"other"},'
        r'"body":"srun failed","chronolog_mcp":1,"ct":"text/plain; charset=utf-8","enc":"utf8","kind":"failure'
        r'","links":[{"event_id":{"client_id":"18","index":"19","story":"runs","time":"17"},"type":"caused_by"'
        r'}],"op":"span-differ","span":"span-7","trace":""}'
    ), "4153148cd2c1b2c729fcfeb0e44ab45a0c194a9bd70a79d8fe9b0033b47ccf92"),
    ("both-argument", {"trace_id": "trace-7", "span_id": "span-7"}, (
        r'{"actor":"agent-context/v1:[\"team/planner\",\"self\"]","attrs":{"exit_code":137},"body":"srun faile'
        r'd","chronolog_mcp":1,"ct":"text/plain; charset=utf-8","enc":"utf8","kind":"failure","links":[{"event'
        r'_id":{"client_id":"18","index":"19","story":"runs","time":"17"},"type":"caused_by"}],"op":"both-argu'
        r'ment","span":"span-7","trace":"trace-7"}'
    ), "2f8ab5317d03665907114a4cd9de8984066f89b828075c464049cc3b1713701a"),
    ("both-attribute", {"attributes": {"exit_code": 137, "trace_id": "trace-7", "span_id": "span-7"}}, (
        r'{"actor":"agent-context/v1:[\"team/planner\",\"self\"]","attrs":{"exit_code":137,"span_id":"span-7",'
        r'"trace_id":"trace-7"},"body":"srun failed","chronolog_mcp":1,"ct":"text/plain; charset=utf-8","enc":'
        r'"utf8","kind":"failure","links":[{"event_id":{"client_id":"18","index":"19","story":"runs","time":"1'
        r'7"},"type":"caused_by"}],"op":"both-attribute","span":"","trace":""}'
    ), "473b341961b04ab122b84fa860f2feaede5d1cb7d92e75ec273b0345c361316e"),
    ("both-equal", {"trace_id": "trace-7", "span_id": "span-7",
                    "attributes": {"exit_code": 137, "trace_id": "trace-7", "span_id": "span-7"}}, (
        r'{"actor":"agent-context/v1:[\"team/planner\",\"self\"]","attrs":{"exit_code":137,"span_id":"span-7",'
        r'"trace_id":"trace-7"},"body":"srun failed","chronolog_mcp":1,"ct":"text/plain; charset=utf-8","enc":'
        r'"utf8","kind":"failure","links":[{"event_id":{"client_id":"18","index":"19","story":"runs","time":"1'
        r'7"},"type":"caused_by"}],"op":"both-equal","span":"span-7","trace":"trace-7"}'
    ), "b0bf4fb7698312b8703b748645e4042f5ac9bfd8772d73798ac313faf03e5bc6"),
    ("both-differ", {"trace_id": "trace-7", "span_id": "span-7",
                    "attributes": {"exit_code": 137, "trace_id": "other", "span_id": "other"}}, (
        r'{"actor":"agent-context/v1:[\"team/planner\",\"self\"]","attrs":{"exit_code":137,"span_id":"other","'
        r'trace_id":"other"},"body":"srun failed","chronolog_mcp":1,"ct":"text/plain; charset=utf-8","enc":"ut'
        r'f8","kind":"failure","links":[{"event_id":{"client_id":"18","index":"19","story":"runs","time":"17"}'
        r',"type":"caused_by"}],"op":"both-differ","span":"span-7","trace":"trace-7"}'
    ), "2bc88b94ce5260f16934ac6c21d2856b907e7784d18962603b7837c2fb70ce95"),
]
