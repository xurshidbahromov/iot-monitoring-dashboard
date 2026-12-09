"""Automated unit tests for the Real-Time IoT Monitoring Dashboard.

These tests do not depend on a physical Arduino or live MQTT broker.
"""

from __future__ import annotations

import threading

import pytest

from app import create_app
from mqtt_handler import (
    SUPPORTED_TOPICS,
    SensorStore,
    parse_mqtt_payload,
)


@pytest.fixture
def store():
    return SensorStore(broker="192.168.232.253", port=1883)


@pytest.fixture
def client(store):
    flask_app = create_app(store=store, start_mqtt=False)
    flask_app.config.update(TESTING=True)
    with flask_app.test_client() as test_client:
        yield test_client


# ---------------------------------------------------------------------------
# 1. MQTT payload processing
# ---------------------------------------------------------------------------

def test_parse_json_object_payload():
    parsed = parse_mqtt_payload(b'{"temperature": 24.5, "humidity": 52, "unit": "C"}')
    assert parsed["value"] == {"temperature": 24.5, "humidity": 52, "unit": "C"}
    assert parsed["fields"]["temperature"] == 24.5
    assert parsed["unit"] == "C"
    assert parsed["numeric"] == 24.5


def test_parse_numeric_and_boolean_payloads():
    num = parse_mqtt_payload(b"42.7")
    assert num["value"] == 42.7
    assert num["numeric"] == 42.7

    flag = parse_mqtt_payload("true")
    assert flag["value"] is True
    assert flag["numeric"] == 1.0


def test_parse_plain_text_sensor_payload():
    parsed = parse_mqtt_payload(b"PRESSED")
    assert parsed["value"] == "PRESSED"
    assert parsed["fields"] is None
    assert parsed["numeric"] is None


# ---------------------------------------------------------------------------
# 2. Sensor data storage, retrieval & thread safety
# ---------------------------------------------------------------------------

def test_store_accepts_all_five_arduino_topics(store):
    sample_messages = {
        "arduino/thermo": b'{"temperature": 23.4, "humidity": 48.0}',
        "arduino/distance": b'{"distance": 15.2, "unit": "cm"}',
        "arduino/knob": b"512",
        "arduino/movement": b'{"motion": true}',
        "arduino/buttons": b'{"button_a": 1, "button_b": 0}',
    }

    for topic, payload in sample_messages.items():
        assert store.process_message(topic, payload) is True

    snapshot = store.get_snapshot()
    assert snapshot["status"]["total_messages"] == 5
    assert snapshot["status"]["malformed_messages"] == 0
    assert snapshot["sensors"]["arduino/thermo"]["fields"]["temperature"] == 23.4
    assert snapshot["sensors"]["arduino/distance"]["unit"] == "cm"
    assert snapshot["sensors"]["arduino/knob"]["value"] == 512
    assert snapshot["sensors"]["arduino/movement"]["numeric"] == 1.0
    assert snapshot["sensors"]["arduino/buttons"]["fields"]["button_a"] == 1


def test_store_keeps_numeric_history_within_limit():
    store = SensorStore(history_size=5)
    for i in range(8):
        assert store.process_message("arduino/knob", str(i * 10)) is True

    sensor = store.get_sensor("arduino/knob")
    assert sensor["count"] == 8
    assert [point["v"] for point in sensor["history"]] == [30.0, 40.0, 50.0, 60.0, 70.0]


def test_store_is_thread_safe_under_concurrent_writes(store):
    errors = []

    def worker(worker_id: int):
        try:
            for i in range(25):
                store.process_message("arduino/knob", str(worker_id * 100 + i))
        except Exception as exc:
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(idx,)) for idx in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert not errors
    assert store.get_sensor("arduino/knob")["count"] == 100
    assert store.get_snapshot()["status"]["total_messages"] == 100


# ---------------------------------------------------------------------------
# 3. Handling of invalid / malformed messages
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "bad_payload",
    [
        b"",
        b"   ",
        b"\xff\xfe",
        b"{broken json",
        b"[1, 2, 3]",
        b"{}",
        b"null",
        b'""',
    ],
)
def test_malformed_messages_are_rejected_without_crashing(store, bad_payload):
    assert store.process_message("arduino/thermo", b'{"temperature": 25.0}') is True
    assert store.process_message("arduino/thermo", bad_payload) is False

    snapshot = store.get_snapshot()
    assert snapshot["status"]["malformed_messages"] == 1
    assert snapshot["status"]["last_error"] is not None
    # Previous valid sensor reading must remain intact
    assert snapshot["sensors"]["arduino/thermo"]["fields"]["temperature"] == 25.0


# ---------------------------------------------------------------------------
# 4. Handling of unsupported MQTT topics
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("topic", ["arduino/unknown", "home/kitchen/temp", ""])
def test_unsupported_topics_are_ignored(store, topic):
    assert store.process_message(topic, b'{"value": 1}') is False

    snapshot = store.get_snapshot()
    assert topic not in snapshot["sensors"]
    assert snapshot["status"]["unsupported_topic_messages"] == 1
    assert snapshot["status"]["total_messages"] == 0


# ---------------------------------------------------------------------------
# 5. Flask application availability & operational state without data
# ---------------------------------------------------------------------------

def test_dashboard_page_available_with_no_sensor_data(client):
    response = client.get("/")
    assert response.status_code == 200
    html = response.get_data(as_text=True)
    assert "Real-Time IoT Monitoring Dashboard" in html
    assert "Waiting for data..." in html
    for topic in SUPPORTED_TOPICS:
        assert topic in html


def test_health_endpoint_returns_ok(client):
    response = client.get("/health")
    assert response.status_code == 200
    assert response.get_json() == {"status": "ok"}


# ---------------------------------------------------------------------------
# 6. JSON API responses & connection status reporting
# ---------------------------------------------------------------------------

def test_api_sensors_returns_structured_json(client, store):
    store.set_connection_status("connected")
    store.process_message("arduino/distance", b'{"distance": 21.5, "unit": "cm"}')

    response = client.get("/api/sensors")
    assert response.status_code == 200
    data = response.get_json()

    assert data["status"]["connection"] == "connected"
    assert data["status"]["broker"] == "192.168.232.253"
    assert data["status"]["port"] == 1883
    assert set(data["topics"]) == set(SUPPORTED_TOPICS)
    assert data["sensors"]["arduino/distance"]["fields"]["distance"] == 21.5
    assert data["sensors"]["arduino/thermo"]["value"] is None


def test_api_single_sensor_and_404_for_unsupported_topic(client, store):
    store.process_message("arduino/knob", b"750")

    ok_resp = client.get("/api/sensors/arduino/knob")
    assert ok_resp.status_code == 200
    assert ok_resp.get_json()["value"] == 750

    missing_resp = client.get("/api/sensors/arduino/does_not_exist")
    assert missing_resp.status_code == 404
    assert "error" in missing_resp.get_json()


def test_api_status_reflects_connection_recovery(client, store):
    store.set_connection_status("reconnecting", "Temporary network drop")
    resp1 = client.get("/api/status").get_json()
    assert resp1["connection"] == "reconnecting"
    assert "Temporary network drop" in resp1["last_error"]

    store.set_connection_status("connected")
    resp2 = client.get("/api/status").get_json()
    assert resp2["connection"] == "connected"
    assert resp2["last_error"] is None
    assert resp2["last_connected_at"] is not None
