#!/usr/bin/env python3
"""
Action Cable WebSocket probe — tests authentication and channel access.
Usage: python cable_probe.py wss://target.example.com/cable https://app.example.com
"""

import sys
import json
import time
import threading
import websocket

# ── Config ──────────────────────────────────────────────────────────────
TARGET_WS  = sys.argv[1] if len(sys.argv) > 1 else "wss://TARGET/cable"
ORIGIN     = sys.argv[2] if len(sys.argv) > 2 else "https://ORIGIN"

# Common Action Cable channel names to try
CHANNELS = [
    # No params
    {"channel": "AuthChannel"},
    {"channel": "AdminChannel"},
    {"channel": "NotificationChannel"},
    {"channel": "NotificationsChannel"},
    {"channel": "UserChannel"},
    {"channel": "UsersChannel"},
    {"channel": "ChatChannel"},
    {"channel": "MessageChannel"},
    {"channel": "MessagesChannel"},
    {"channel": "AppearanceChannel"},
    {"channel": "PresenceChannel"},
    {"channel": "DashboardChannel"},
    {"channel": "ActivityChannel"},
    {"channel": "AlertChannel"},
    {"channel": "AlertsChannel"},
    {"channel": "EventChannel"},
    {"channel": "EventsChannel"},
    {"channel": "FeedChannel"},
    {"channel": "StreamChannel"},
    {"channel": "BroadcastChannel"},
    {"channel": "WebNotificationChannel"},
    {"channel": "SessionChannel"},
    {"channel": "AccountChannel"},

    # With params — IDOR tests
    {"channel": "UserChannel", "id": 1},
    {"channel": "UserChannel", "id": 2},
    {"channel": "ChatChannel", "room_id": 1},
    {"channel": "ChatChannel", "room": "admin"},
    {"channel": "NotificationChannel", "user_id": 1},
]

# Per-channel timeout (seconds) — how long to wait before assuming no response
CHANNEL_TIMEOUT = 3
# How long to listen for broadcast messages after enumeration
LISTEN_AFTER = 10

# ── State ───────────────────────────────────────────────────────────────
results = {"confirmed": [], "rejected": [], "no_response": [], "messages": []}
pending = list(CHANNELS)
lock = threading.Lock()
done = threading.Event()
response_received = threading.Event()
current_identifier = None


def finish_enumeration(ws):
    """Called when all channels have been tested."""
    print("\n" + "=" * 60)
    confirmed = len(results["confirmed"])
    if confirmed:
        print(f"Enumeration done. Listening for messages ({LISTEN_AFTER}s)...")
    else:
        print(f"Enumeration done. No channels confirmed, wrapping up...")
    print("=" * 60 + "\n")
    wait = LISTEN_AFTER if confirmed else 3
    threading.Timer(wait, lambda: done.set()).start()


def subscribe_next(ws):
    """Send the next subscribe command from the queue."""
    global current_identifier
    with lock:
        if not pending:
            return False
        ch = pending.pop(0)
    identifier = json.dumps(ch, separators=(",", ":"))
    current_identifier = identifier
    response_received.clear()
    cmd = json.dumps({
        "command": "subscribe",
        "identifier": identifier
    })
    print(f"  → subscribe: {identifier}")
    ws.send(cmd)

    # Start a timeout thread — if no response, move on
    def timeout_handler(ident=identifier):
        if not response_received.wait(timeout=CHANNEL_TIMEOUT):
            print(f"  · no response: {ident}  (timeout {CHANNEL_TIMEOUT}s)")
            results["no_response"].append(ident)
            if not subscribe_next(ws):
                finish_enumeration(ws)

    threading.Thread(target=timeout_handler, daemon=True).start()
    return True


def on_open(ws):
    print(f"\n[+] Connected to {TARGET_WS}")
    print(f"    (no auth cookies/tokens sent)\n")
    # Server should send {"type":"welcome"} first, we subscribe after that


def on_message(ws, message):
    try:
        data = json.loads(message)
    except json.JSONDecodeError:
        print(f"  ← raw: {message[:200]}")
        return

    msg_type = data.get("type")

    # ── Welcome — start subscribing
    if msg_type == "welcome":
        print(f"  ← welcome (connection accepted with NO auth!)\n")
        print("=" * 60)
        print("Channel enumeration starting...")
        print("=" * 60 + "\n")
        subscribe_next(ws)

    # ── Ping — ignore
    elif msg_type == "ping":
        pass

    # ── Subscription confirmed
    elif msg_type == "confirm_subscription":
        response_received.set()
        ident = data.get("identifier", "")
        print(f"  ✓ CONFIRMED: {ident}")
        results["confirmed"].append(ident)
        time.sleep(0.3)
        if not subscribe_next(ws):
            finish_enumeration(ws)

    # ── Subscription rejected
    elif msg_type == "reject_subscription":
        response_received.set()
        ident = data.get("identifier", "")
        print(f"  ✗ rejected: {ident}")
        results["rejected"].append(ident)
        time.sleep(0.3)
        if not subscribe_next(ws):
            finish_enumeration(ws)

    # ── Disconnect
    elif msg_type == "disconnect":
        reason = data.get("reason", "unknown")
        print(f"\n  ⚠ Server disconnected us: {reason}")
        done.set()

    # ── Actual channel message (data broadcast)
    else:
        ident = data.get("identifier", "?")
        msg = data.get("message", data)
        print(f"\n  ★ MESSAGE on {ident}:")
        print(f"    {json.dumps(msg, indent=4)[:500]}\n")
        results["messages"].append(data)


def on_error(ws, error):
    print(f"\n[!] Error: {error}")


def on_close(ws, close_status, close_msg):
    print(f"\n[-] Connection closed (status={close_status}, msg={close_msg})")
    done.set()


def main():
    print("=" * 60)
    print("Action Cable Authentication & Channel Probe")
    print("=" * 60)
    print(f"Target:  {TARGET_WS}")
    print(f"Origin:  {ORIGIN}")
    print(f"Auth:    NONE (testing unauthenticated access)")
    print(f"Channels to test: {len(CHANNELS)}")

    ws = websocket.WebSocketApp(
        TARGET_WS,
        header={
            "Origin": ORIGIN,
            "User-Agent": "Mozilla/5.0 (X11; Linux x86_64; rv:128.0) Gecko/20100101 Firefox/128.0",
        },
        on_open=on_open,
        on_message=on_message,
        on_error=on_error,
        on_close=on_close,
    )

    # Run in a thread so we can wait on the done event
    wst = threading.Thread(target=ws.run_forever, daemon=True)
    wst.start()
    done.wait(timeout=120)
    ws.close()

    # ── Summary ─────────────────────────────────────────────────────
    print("\n" + "=" * 60)
    print("RESULTS SUMMARY")
    print("=" * 60)

    if results["confirmed"]:
        print(f"\n[!] {len(results['confirmed'])} channel(s) CONFIRMED without auth:")
        for ch in results["confirmed"]:
            print(f"    ✓ {ch}")
    else:
        print("\n[·] No channels accepted subscription.")

    if results["rejected"]:
        print(f"\n[·] {len(results['rejected'])} channel(s) rejected (may still exist):")
        for ch in results["rejected"]:
            print(f"    ✗ {ch}")

    if results["messages"]:
        print(f"\n[!] {len(results['messages'])} message(s) received on subscribed channels!")
        print("    This means data is being broadcast to unauthenticated users.")

    if results["no_response"]:
        print(f"\n[·] {len(results['no_response'])} channel(s) got no response (class doesn't exist):")
        for ch in results["no_response"]:
            print(f"    · {ch}")

    print()


if __name__ == "__main__":
    main()
