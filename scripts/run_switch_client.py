#!/usr/bin/env python3
"""SSE client for the /run/switch encoder-switch endpoint.

Usage: python3 scripts/run_switch_client.py [scenario.json]
Prints every event plus a compact verdict (headers, group delivery, repair
source/timing, retention peak).
"""

import json
import sys
import urllib.request

BASE = "http://127.0.0.1:8000"


def main() -> int:
    if len(sys.argv) > 1:
        with open(sys.argv[1], "rb") as fh:
            body = fh.read()
    else:
        body = sys.stdin.buffer.read()

    req = urllib.request.Request(
        BASE + "/run/switch",
        data=body,
        headers={"Content-Type": "application/json", "Accept": "text/event-stream"},
        method="POST",
    )
    events = []
    with urllib.request.urlopen(req, timeout=30) as resp:
        for raw in resp:
            line = raw.strip()
            if not line.startswith(b"data: "):
                continue
            event = json.loads(line[6:])
            events.append(event)
            print(json.dumps(event, ensure_ascii=False))
            if event.get("type") == "stream_end":
                break

    print("\n=== VERDICT ===")
    for ev in events:
        t = ev.get("type")
        if t == "group_delivered":
            print(
                f"group {ev['group']}: complete={ev['complete']} "
                f"within_deadline={ev['within_deadline']} "
                f"delivered@{ev['delivered_offset_ms']}ms "
                f"deadline@{ev['deadline_offset_ms']}ms "
                f"missing={ev['missing_seqs']}"
            )
            for item in ev["items"]:
                print(
                    f"   seq={item['seq']} payload={item['payload']!r} "
                    f"source={item['source']} missing={item['missing']}"
                )
        if t == "repair_sent":
            print(
                f"repair: group={ev['group']} seq={ev['seq']} "
                f"source={ev['source']} at={ev['t_offset_ms']}ms"
            )
        if t == "switch_finished":
            print("receiver:", json.dumps(ev["receiver"], ensure_ascii=False))
            print("old_sender:", json.dumps(ev["old_sender"], ensure_ascii=False))
            print("new_sender:", json.dumps(ev["new_sender"], ensure_ascii=False))
            print("proxy:", json.dumps(ev["proxy"], ensure_ascii=False))
            print("retention:", json.dumps(ev["proxy_retention"], ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
