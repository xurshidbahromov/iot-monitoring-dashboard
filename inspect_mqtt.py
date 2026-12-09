"""Task 1: MQTT data investigation script.

Connects to the MQTT broker at 192.168.232.253:1883, subscribes to the five
Arduino UNO R4 WiFi topics, prints incoming payloads with their inferred types,
and outputs a summary of observed payload structures on exit.
"""

import argparse
import json
import os
import time
from datetime import datetime, timezone

import paho.mqtt.client as mqtt

DEFAULT_BROKER = os.environ.get("MQTT_BROKER", "192.168.232.253")
DEFAULT_PORT = int(os.environ.get("MQTT_PORT", "1883"))

TOPICS = [
    "arduino/thermo",
    "arduino/distance",
    "arduino/knob",
    "arduino/movement",
    "arduino/buttons",
]


def describe_payload(raw_text: str) -> tuple[str, object]:
    """Return a human-readable schema description and parsed value."""
    try:
        parsed = json.loads(raw_text)
    except json.JSONDecodeError:
        return f"raw_string ({type(raw_text).__name__})", raw_text

    if isinstance(parsed, dict):
        fields = ", ".join(
            f"{k}: {type(v).__name__}" for k, v in parsed.items()
        )
        return f"json_object {{{fields}}}", parsed
    return f"json_{type(parsed).__name__}", parsed


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Inspect MQTT messages from Arduino UNO R4 WiFi topics."
    )
    parser.add_argument("--broker", default=DEFAULT_BROKER)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument(
        "--duration",
        type=int,
        default=0,
        help="Optional seconds to listen before printing summary (0 = until Ctrl+C).",
    )
    args = parser.parse_args()

    observed: dict[str, dict] = {}

    def on_connect(client, userdata, flags, reason_code, properties):
        print(f"[CONNECTED] broker={args.broker}:{args.port} reason={reason_code}")
        for topic in TOPICS:
            client.subscribe(topic)
            print(f"  subscribed -> {topic}")

    def on_message(client, userdata, msg):
        timestamp = datetime.now(timezone.utc).strftime("%H:%M:%S")
        raw_text = msg.payload.decode("utf-8", errors="replace").strip()
        schema, parsed = describe_payload(raw_text)

        entry = observed.setdefault(
            msg.topic,
            {"count": 0, "schema": schema, "samples": []},
        )
        entry["count"] += 1
        entry["schema"] = schema
        if len(entry["samples"]) < 3:
            entry["samples"].append(raw_text)

        print(f"[{timestamp}] {msg.topic} | {schema} | payload={raw_text}")

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.on_connect = on_connect
    client.on_message = on_message

    print(f"Connecting to MQTT broker {args.broker}:{args.port} ...")
    client.connect(args.broker, args.port, keepalive=60)
    client.loop_start()

    try:
        if args.duration > 0:
            time.sleep(args.duration)
        else:
            print("Listening... Press Ctrl+C to stop and view summary.")
            while True:
                time.sleep(0.5)
    except KeyboardInterrupt:
        pass
    finally:
        client.loop_stop()
        client.disconnect()

    print("\n=== MQTT Investigation Summary ===")
    for topic in TOPICS:
        info = observed.get(topic)
        if not info:
            print(f"- {topic}: (no messages received)")
        else:
            print(
                f"- {topic}: count={info['count']}, schema={info['schema']}, "
                f"samples={info['samples']}"
            )


if __name__ == "__main__":
    main()
