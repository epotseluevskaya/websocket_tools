#!/usr/bin/env python3
"""
Unauthenticated Action Cable channel subscription.
Connects to /cable with no session or auth tokens and subscribes
to channels that should require authentication.

Usage: python cable_listen.py wss://target.example.com/cable https://app.example.com channels.txt

channels.txt — one JSON identifier per line, e.g.:
  {"channel":"AuthChannel"}
  {"channel":"ChatChannel","room_id":1}
"""

import sys
import json
import websocket

if len(sys.argv) < 4:
    print(f"Usage: {sys.argv[0]} <ws_url> <origin> <channels_file>")
    sys.exit(1)

TARGET = sys.argv[1]
ORIGIN = sys.argv[2]

with open(sys.argv[3]) as f:
    CHANNELS = [json.loads(line) for line in f if line.strip()]


def send(ws, data):
    raw = json.dumps(data)
    print(f"  >>> {raw}")
    ws.send(raw)


def recv(ws):
    raw = ws.recv()
    print(f"  <<< {raw}")
    return json.loads(raw)


print(f"[*] Connecting to {TARGET} (no auth)")
ws = websocket.create_connection(
    TARGET,
    header={
        "Origin": ORIGIN,
        "User-Agent": "Mozilla/5.0 (X11; Linux x86_64; rv:128.0)",
    },
)
print(f"[+] Connected\n")

# Receive welcome
msg = recv(ws)
assert msg.get("type") == "welcome", f"Expected welcome, got: {msg}"

# Subscribe to each channel
for ch in CHANNELS:
    print()
    send(ws, {"command": "subscribe", "identifier": json.dumps(ch)})
    # Read until we get confirm/reject (skip pings)
    while True:
        msg = recv(ws)
        if msg.get("type") not in ("ping",):
            break

print(f"\n[+] All subscriptions accepted. Listening for messages (Ctrl+C to stop)...\n")

try:
    while True:
        raw = ws.recv()
        msg = json.loads(raw)
        if msg.get("type") == "ping":
            continue
        print(f"  <<< {raw}\n")
except KeyboardInterrupt:
    print("\n[*] Stopped.")
finally:
    ws.close()
