"""Real-Time IoT Monitoring Dashboard web application (Flask + MQTT)."""

from __future__ import annotations

import os
from flask import Flask, jsonify, render_template_string

from mqtt_handler import (
    DEFAULT_MQTT_BROKER,
    DEFAULT_MQTT_PORT,
    MQTTDashboardClient,
    SUPPORTED_TOPICS,
    SensorStore,
)

DASHBOARD_HTML = """
<!doctype html>
<html lang="en">
<head>
    <meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <title>Arduino IoT Monitoring Dashboard</title>
    <style>
        :root {
            --bg: #0f172a;
            --card: #1e293b;
            --border: #334155;
            --text: #f8fafc;
            --muted: #94a3b8;
            --accent: #38bdf8;
            --ok: #22c55e;
            --warn: #f59e0b;
            --err: #ef4444;
        }
        * { box-sizing: border-box; }
        body {
            margin: 0;
            font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
            background: var(--bg);
            color: var(--text);
            padding: 24px;
        }
        header {
            display: flex;
            flex-wrap: wrap;
            justify-content: space-between;
            align-items: center;
            gap: 16px;
            margin-bottom: 24px;
            padding-bottom: 16px;
            border-bottom: 1px solid var(--border);
        }
        h1 { margin: 0; font-size: 1.5rem; }
        .subtitle { color: var(--muted); font-size: 0.9rem; margin-top: 4px; }
        .status-bar {
            display: flex;
            flex-wrap: wrap;
            align-items: center;
            gap: 12px;
        }
        .badge {
            display: inline-flex;
            align-items: center;
            gap: 8px;
            padding: 6px 12px;
            border-radius: 999px;
            font-size: 0.85rem;
            font-weight: 600;
            background: var(--card);
            border: 1px solid var(--border);
        }
        .dot {
            width: 10px;
            height: 10px;
            border-radius: 50%;
            background: var(--muted);
        }
        .dot.connected { background: var(--ok); }
        .dot.connecting, .dot.reconnecting { background: var(--warn); }
        .dot.disconnected { background: var(--err); }
        .stats-strip {
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(170px, 1fr));
            gap: 12px;
            margin-bottom: 24px;
        }
        .stat-box {
            background: var(--card);
            border: 1px solid var(--border);
            border-radius: 10px;
            padding: 12px 16px;
        }
        .stat-label { color: var(--muted); font-size: 0.78rem; text-transform: uppercase; }
        .stat-value { font-size: 1.25rem; font-weight: 700; margin-top: 4px; }
        .grid {
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(290px, 1fr));
            gap: 16px;
        }
        .card {
            background: var(--card);
            border: 1px solid var(--border);
            border-radius: 12px;
            padding: 18px;
            display: flex;
            flex-direction: column;
            gap: 10px;
        }
        .card-header {
            display: flex;
            justify-content: space-between;
            align-items: baseline;
            gap: 8px;
        }
        .card-title { font-weight: 700; font-size: 1.05rem; }
        .topic-tag {
            font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
            font-size: 0.75rem;
            color: var(--accent);
            background: rgba(56, 189, 248, 0.12);
            padding: 2px 8px;
            border-radius: 6px;
        }
        .reading {
            font-size: 1.8rem;
            font-weight: 700;
            letter-spacing: -0.02em;
            min-height: 2.4rem;
            word-break: break-word;
        }
        .reading.empty {
            color: var(--muted);
            font-size: 1rem;
            font-weight: 500;
        }
        .fields {
            display: flex;
            flex-wrap: wrap;
            gap: 8px;
        }
        .field-pill {
            background: rgba(148, 163, 184, 0.12);
            border: 1px solid var(--border);
            border-radius: 8px;
            padding: 4px 10px;
            font-size: 0.85rem;
        }
        .sparkline {
            width: 100%;
            height: 54px;
            background: rgba(15, 23, 42, 0.5);
            border-radius: 8px;
            border: 1px solid rgba(51, 65, 85, 0.7);
        }
        .card-footer {
            display: flex;
            justify-content: space-between;
            color: var(--muted);
            font-size: 0.78rem;
            margin-top: auto;
        }
        .error-banner {
            display: none;
            margin-bottom: 16px;
            padding: 10px 14px;
            border-radius: 8px;
            background: rgba(239, 68, 68, 0.15);
            border: 1px solid var(--err);
            color: #fecaca;
            font-size: 0.9rem;
        }
    </style>
</head>
<body>
    <header>
        <div>
            <h1>Real-Time IoT Monitoring Dashboard</h1>
            <div class="subtitle">Arduino UNO R4 WiFi &bull; Live MQTT Telemetry</div>
        </div>
        <div class="status-bar">
            <span class="badge" id="mqtt-status-badge">
                <span class="dot disconnected" id="mqtt-status-dot"></span>
                <span id="mqtt-status-text">MQTT: disconnected</span>
            </span>
            <span class="badge" id="broker-badge">
                Broker: {{ broker }}:{{ port }}
            </span>
        </div>
    </header>

    <div class="error-banner" id="error-banner"></div>

    <section class="stats-strip">
        <div class="stat-box">
            <div class="stat-label">Messages Received</div>
            <div class="stat-value" id="stat-total">0</div>
        </div>
        <div class="stat-box">
            <div class="stat-label">Malformed Messages</div>
            <div class="stat-value" id="stat-malformed">0</div>
        </div>
        <div class="stat-box">
            <div class="stat-label">Unsupported Topics</div>
            <div class="stat-value" id="stat-unsupported">0</div>
        </div>
        <div class="stat-box">
            <div class="stat-label">Last Refresh</div>
            <div class="stat-value" id="stat-refresh">--:--:--</div>
        </div>
    </section>

    <main class="grid" id="sensor-grid">
        {% for topic in topics %}
        <article class="card" data-topic="{{ topic }}">
            <div class="card-header">
                <span class="card-title">{{ sensors[topic]["label"] }}</span>
                <span class="topic-tag">{{ topic }}</span>
            </div>
            <div class="reading empty" data-role="reading">Waiting for data...</div>
            <div class="fields" data-role="fields"></div>
            <svg class="sparkline" viewBox="0 0 260 54" preserveAspectRatio="none" data-role="sparkline"></svg>
            <div class="card-footer">
                <span data-role="count">Messages: 0</span>
                <span data-role="updated">Updated: never</span>
            </div>
        </article>
        {% endfor %}
    </main>

    <script>
        function formatTime(isoString) {
            if (!isoString) return "never";
            const d = new Date(isoString);
            return Number.isNaN(d.getTime()) ? isoString : d.toLocaleTimeString();
        }

        function renderSparkline(svg, history) {
            if (!history || history.length < 2) {
                svg.innerHTML = "";
                return;
            }
            const values = history.map(p => p.v);
            const min = Math.min(...values);
            const max = Math.max(...values);
            const span = max - min || 1;
            const width = 260;
            const height = 54;
            const pad = 6;
            const points = values.map((v, i) => {
                const x = pad + (i / (values.length - 1)) * (width - 2 * pad);
                const y = height - pad - ((v - min) / span) * (height - 2 * pad);
                return `${x.toFixed(1)},${y.toFixed(1)}`;
            }).join(" ");
            svg.innerHTML = `<polyline fill="none" stroke="#38bdf8" stroke-width="2" points="${points}" />`;
        }

        function updateSensorCard(topic, sensor) {
            const card = document.querySelector(`[data-topic="${topic}"]`);
            if (!card) return;

            const readingEl = card.querySelector('[data-role="reading"]');
            const fieldsEl = card.querySelector('[data-role="fields"]');
            const sparkEl = card.querySelector('[data-role="sparkline"]');
            const countEl = card.querySelector('[data-role="count"]');
            const updatedEl = card.querySelector('[data-role="updated"]');

            if (sensor.value === null || sensor.value === undefined) {
                readingEl.textContent = "Waiting for data...";
                readingEl.className = "reading empty";
                fieldsEl.innerHTML = "";
            } else if (sensor.fields && typeof sensor.fields === "object") {
                const entries = Object.entries(sensor.fields);
                const firstNumeric = entries.find(([, v]) => typeof v === "number");
                if (firstNumeric) {
                    const unit = sensor.unit ? ` ${sensor.unit}` : "";
                    readingEl.textContent = `${firstNumeric[1]}${unit}`;
                } else {
                    readingEl.textContent = `${entries[0][0]}: ${entries[0][1]}`;
                }
                readingEl.className = "reading";
                fieldsEl.innerHTML = entries
                    .map(([k, v]) => `<span class="field-pill"><strong>${k}:</strong> ${v}</span>`)
                    .join("");
            } else {
                const unit = sensor.unit ? ` ${sensor.unit}` : "";
                readingEl.textContent = `${sensor.value}${unit}`;
                readingEl.className = "reading";
                fieldsEl.innerHTML = "";
            }

            renderSparkline(sparkEl, sensor.history);
            countEl.textContent = `Messages: ${sensor.count}`;
            updatedEl.textContent = `Updated: ${formatTime(sensor.updated_at)}`;
        }

        async function refreshDashboard() {
            try {
                const response = await fetch("/api/sensors", { cache: "no-store" });
                if (!response.ok) throw new Error(`HTTP ${response.status}`);
                const data = await response.json();

                const status = data.status || {};
                const conn = status.connection || "disconnected";
                const dot = document.getElementById("mqtt-status-dot");
                const text = document.getElementById("mqtt-status-text");
                dot.className = `dot ${conn}`;
                text.textContent = `MQTT: ${conn}`;

                document.getElementById("broker-badge").textContent =
                    `Broker: ${status.broker}:${status.port}`;
                document.getElementById("stat-total").textContent = status.total_messages ?? 0;
                document.getElementById("stat-malformed").textContent = status.malformed_messages ?? 0;
                document.getElementById("stat-unsupported").textContent = status.unsupported_topic_messages ?? 0;
                document.getElementById("stat-refresh").textContent = formatTime(data.server_time);

                const errBanner = document.getElementById("error-banner");
                if (status.last_error) {
                    errBanner.textContent = `Notice: ${status.last_error}`;
                    errBanner.style.display = "block";
                } else {
                    errBanner.style.display = "none";
                }

                for (const topic of data.topics || []) {
                    if (data.sensors && data.sensors[topic]) {
                        updateSensorCard(topic, data.sensors[topic]);
                    }
                }
            } catch (err) {
                const errBanner = document.getElementById("error-banner");
                errBanner.textContent = `Dashboard poll error: ${err.message}`;
                errBanner.style.display = "block";
            }
        }

        refreshDashboard();
        setInterval(refreshDashboard, 1000);
    </script>
</body>
</html>
"""


def create_app(
    store: SensorStore | None = None,
    start_mqtt: bool | None = None,
) -> Flask:
    flask_app = Flask(__name__)

    broker = os.environ.get("MQTT_BROKER", DEFAULT_MQTT_BROKER)
    port = int(os.environ.get("MQTT_PORT", str(DEFAULT_MQTT_PORT)))

    sensor_store = store or SensorStore(broker=broker, port=port)
    flask_app.config["SENSOR_STORE"] = sensor_store

    if start_mqtt is None:
        start_mqtt = os.environ.get("DISABLE_MQTT", "0") != "1"

    mqtt_client = None
    if start_mqtt:
        mqtt_client = MQTTDashboardClient(
            store=sensor_store,
            broker=broker,
            port=port,
            topics=SUPPORTED_TOPICS,
        )
        mqtt_client.start()
    flask_app.config["MQTT_CLIENT"] = mqtt_client

    @flask_app.get("/")
    def index():
        snapshot = sensor_store.get_snapshot()
        return render_template_string(
            DASHBOARD_HTML,
            broker=snapshot["status"]["broker"],
            port=snapshot["status"]["port"],
            topics=snapshot["topics"],
            sensors=snapshot["sensors"],
        )

    @flask_app.get("/api/sensors")
    def api_sensors():
        return jsonify(sensor_store.get_snapshot())

    @flask_app.get("/api/sensors/<path:topic>")
    def api_single_sensor(topic: str):
        sensor = sensor_store.get_sensor(topic)
        if sensor is None:
            return jsonify({"error": f"Unsupported topic: {topic}"}), 404
        return jsonify(sensor)

    @flask_app.get("/api/status")
    def api_status():
        return jsonify(sensor_store.get_snapshot()["status"])

    @flask_app.get("/api/summary")
    def api_summary():
        snapshot = sensor_store.get_snapshot()
        return jsonify(
            {
                "total_topics": len(snapshot["topics"]),
                "active_topics": sum(
                    1 for sensor in snapshot["sensors"].values() if sensor["value"] is not None
                ),
                "connection_status": snapshot["status"]["connection"],
            }
        )

    @flask_app.get("/health")
    def health():
        return jsonify({"status": "ok"})

    return flask_app


app = create_app(start_mqtt=False)


if __name__ == "__main__":
    import logging

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    live_app = create_app(start_mqtt=True)
    host = os.environ.get("FLASK_HOST", "0.0.0.0")
    port = int(os.environ.get("FLASK_PORT", "5000"))
    live_app.run(host=host, port=port, use_reloader=False)
