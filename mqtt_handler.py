"""Thread-safe MQTT client and sensor data store for Arduino UNO R4 WiFi."""

from __future__ import annotations

import json
import logging
import os
import threading
from collections import deque
from datetime import datetime, timezone
from typing import Any

import paho.mqtt.client as mqtt

logger = logging.getLogger(__name__)

DEFAULT_MQTT_BROKER = os.environ.get("MQTT_BROKER", "192.168.232.253")
DEFAULT_MQTT_PORT = int(os.environ.get("MQTT_PORT", "1883"))

SUPPORTED_TOPICS: tuple[str, ...] = (
    "arduino/thermo",
    "arduino/distance",
    "arduino/knob",
    "arduino/movement",
    "arduino/buttons",
)

TOPIC_METADATA: dict[str, dict[str, str]] = {
    "arduino/thermo": {
        "label": "Temperature / Thermo",
        "default_unit": "°C",
        "description": "Ambient temperature & humidity readings",
    },
    "arduino/distance": {
        "label": "Distance Sensor",
        "default_unit": "cm",
        "description": "Ultrasonic proximity measurement",
    },
    "arduino/knob": {
        "label": "Rotary Knob",
        "default_unit": "",
        "description": "Potentiometer / rotary control value",
    },
    "arduino/movement": {
        "label": "Movement / Motion",
        "default_unit": "",
        "description": "Motion or accelerometer sensor state",
    },
    "arduino/buttons": {
        "label": "Buttons",
        "default_unit": "",
        "description": "Push-button input states",
    },
}

MAX_HISTORY_POINTS = 30


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _extract_numeric(value: Any) -> float | None:
    """Return a float for charting if the parsed payload has a primary numeric value."""
    if isinstance(value, bool):
        return 1.0 if value else 0.0
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, dict):
        for candidate in value.values():
            if isinstance(candidate, bool):
                return 1.0 if candidate else 0.0
            if isinstance(candidate, (int, float)):
                return float(candidate)
    return None


def parse_mqtt_payload(raw_payload: bytes | str) -> dict[str, Any]:
    """Decode and validate an incoming MQTT payload.

    Accepts JSON objects, JSON numbers/booleans, or simple numeric/text sensor
    readings. Raises ValueError for empty, non-UTF-8, or malformed JSON payloads.
    """
    if isinstance(raw_payload, bytes):
        try:
            text = raw_payload.decode("utf-8").strip()
        except UnicodeDecodeError as exc:
            raise ValueError("Payload is not valid UTF-8.") from exc
    elif isinstance(raw_payload, str):
        text = raw_payload.strip()
    else:
        raise ValueError("Payload must be bytes or str.")

    if not text:
        raise ValueError("Payload is empty.")

    # Reject clearly broken JSON structures (starting with { or [)
    looks_like_json_container = text[0] in ("{", "[")
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError as exc:
        if looks_like_json_container:
            raise ValueError(f"Malformed JSON payload: {exc.msg}") from exc
        # Accept simple non-JSON scalar strings (e.g. "PRESSED", "MOTION", "23.5")
        if any(ord(ch) < 32 for ch in text):
            raise ValueError("Payload contains invalid control characters.")
        return {
            "value": text,
            "fields": None,
            "unit": None,
            "numeric": None,
            "raw": text,
        }

    if parsed is None:
        raise ValueError("Payload cannot be null.")

    if isinstance(parsed, dict):
        if not parsed:
            raise ValueError("JSON object payload cannot be empty.")
        unit = parsed.get("unit") if isinstance(parsed.get("unit"), str) else None
        return {
            "value": parsed,
            "fields": parsed,
            "unit": unit,
            "numeric": _extract_numeric(parsed),
            "raw": text,
        }

    if isinstance(parsed, (int, float, bool, str)):
        if isinstance(parsed, str) and not parsed.strip():
            raise ValueError("String payload cannot be empty.")
        return {
            "value": parsed,
            "fields": None,
            "unit": None,
            "numeric": _extract_numeric(parsed),
            "raw": text,
        }

    raise ValueError(f"Unsupported JSON payload type: {type(parsed).__name__}")


class SensorStore:
    """Thread-safe in-memory storage for MQTT sensor readings and broker status."""

    def __init__(
        self,
        broker: str = DEFAULT_MQTT_BROKER,
        port: int = DEFAULT_MQTT_PORT,
        topics: tuple[str, ...] = SUPPORTED_TOPICS,
        history_size: int = MAX_HISTORY_POINTS,
    ) -> None:
        self._lock = threading.Lock()
        self._topics = tuple(topics)
        self._history_size = history_size
        self._broker = broker
        self._port = port
        self._connection_status = "disconnected"
        self._last_connected_at: str | None = None
        self._last_error: str | None = None
        self._total_messages = 0
        self._malformed_messages = 0
        self._unsupported_topic_messages = 0

        self._sensors: dict[str, dict[str, Any]] = {}
        self._history: dict[str, deque[dict[str, Any]]] = {}
        for topic in self._topics:
            meta = TOPIC_METADATA.get(
                topic,
                {"label": topic, "default_unit": "", "description": ""},
            )
            self._sensors[topic] = {
                "topic": topic,
                "label": meta["label"],
                "description": meta["description"],
                "unit": meta["default_unit"],
                "value": None,
                "fields": None,
                "numeric": None,
                "raw": None,
                "updated_at": None,
                "count": 0,
            }
            self._history[topic] = deque(maxlen=self._history_size)

    def set_connection_status(self, status: str, error: str | None = None) -> None:
        with self._lock:
            self._connection_status = status
            if status == "connected":
                self._last_connected_at = utc_now_iso()
                self._last_error = None
            elif error is not None:
                self._last_error = error

    def process_message(self, topic: str, raw_payload: bytes | str) -> bool:
        """Validate and store an incoming MQTT message.

        Returns True if the message was accepted and stored, False otherwise.
        """
        if topic not in self._sensors:
            with self._lock:
                self._unsupported_topic_messages += 1
            logger.warning("Ignoring unsupported MQTT topic: %s", topic)
            return False

        try:
            parsed = parse_mqtt_payload(raw_payload)
        except ValueError as exc:
            with self._lock:
                self._malformed_messages += 1
                self._last_error = f"{topic}: {exc}"
            logger.warning("Malformed MQTT message on %s: %s", topic, exc)
            return False

        now = utc_now_iso()
        with self._lock:
            sensor = self._sensors[topic]
            sensor["value"] = parsed["value"]
            sensor["fields"] = parsed["fields"]
            sensor["numeric"] = parsed["numeric"]
            sensor["raw"] = parsed["raw"]
            if parsed["unit"] is not None:
                sensor["unit"] = parsed["unit"]
            sensor["updated_at"] = now
            sensor["count"] += 1
            self._total_messages += 1

            if parsed["numeric"] is not None:
                self._history[topic].append(
                    {"t": now, "v": parsed["numeric"]}
                )
        return True

    def get_sensor(self, topic: str) -> dict[str, Any] | None:
        with self._lock:
            sensor = self._sensors.get(topic)
            if sensor is None:
                return None
            result = dict(sensor)
            result["history"] = list(self._history[topic])
            return result

    def get_snapshot(self) -> dict[str, Any]:
        with self._lock:
            sensors_copy = {}
            for topic, data in self._sensors.items():
                entry = dict(data)
                entry["history"] = list(self._history[topic])
                sensors_copy[topic] = entry

            return {
                "status": {
                    "connection": self._connection_status,
                    "broker": self._broker,
                    "port": self._port,
                    "last_connected_at": self._last_connected_at,
                    "last_error": self._last_error,
                    "total_messages": self._total_messages,
                    "malformed_messages": self._malformed_messages,
                    "unsupported_topic_messages": self._unsupported_topic_messages,
                },
                "topics": list(self._topics),
                "sensors": sensors_copy,
                "server_time": utc_now_iso(),
            }


class MQTTDashboardClient:
    """Background paho-mqtt client with automatic reconnect and topic subscription."""

    def __init__(
        self,
        store: SensorStore,
        broker: str = DEFAULT_MQTT_BROKER,
        port: int = DEFAULT_MQTT_PORT,
        topics: tuple[str, ...] = SUPPORTED_TOPICS,
    ) -> None:
        self.store = store
        self.broker = broker
        self.port = port
        self.topics = tuple(topics)
        self._started = False

        self._client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        self._client.reconnect_delay_set(min_delay=1, max_delay=3)
        self._client.on_connect = self._on_connect
        self._client.on_connect_fail = self._on_connect_fail
        self._client.on_disconnect = self._on_disconnect
        self._client.on_message = self._on_message

    def _on_connect(self, client, userdata, flags, reason_code, properties) -> None:
        if reason_code == 0:
            self.store.set_connection_status("connected")
            for topic in self.topics:
                client.subscribe(topic)
            logger.info("Connected to MQTT broker %s:%s", self.broker, self.port)
        else:
            self.store.set_connection_status(
                "disconnected", f"Connection refused (code={reason_code})"
            )

    def _on_connect_fail(self, client, userdata) -> None:
        msg = f"Unable to reach MQTT broker {self.broker}:{self.port}; retrying..."
        self.store.set_connection_status("reconnecting", msg)
        logger.warning(msg)

    def _on_disconnect(
        self, client, userdata, disconnect_flags, reason_code, properties
    ) -> None:
        if reason_code == 0:
            self.store.set_connection_status("disconnected")
        else:
            self.store.set_connection_status(
                "reconnecting",
                f"Disconnected unexpectedly (code={reason_code}); reconnecting...",
            )

    def _on_message(self, client, userdata, msg) -> None:
        self.store.process_message(msg.topic, msg.payload)

    def start(self) -> None:
        if self._started:
            return
        self._started = True
        self.store.set_connection_status("connecting")
        try:
            self._client.connect_async(self.broker, self.port, keepalive=60)
            self._client.loop_start()
        except Exception as exc:
            self.store.set_connection_status("reconnecting", str(exc))
            logger.exception("Failed to initiate MQTT connection: %s", exc)

    def stop(self) -> None:
        if not self._started:
            return
        self._started = False
        try:
            self._client.loop_stop()
            self._client.disconnect()
        except Exception:
            pass
        self.store.set_connection_status("disconnected")
