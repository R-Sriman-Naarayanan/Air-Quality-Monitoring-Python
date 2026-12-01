#!/usr/bin/env python3
"""
Air Quality & Environmental Telemetry Monitor (PyQt6 + MQTT + SQLite)
- Page 1: Real-time Dynamic rolling line charts with shaded fill,
          dynamic Y-axis auto-zoom (minimum ceiling + smooth spike headroom/recovery),
          and live offline status handling.
- Page 2: Historical daily analysis from SQLite with date dropdown and 3 hourly charts
          (MQ-135 Gas, Temperature, Humidity divided by hour 00..23).
- Page 3: Direct terminal-style live MQTT & system log viewer for verification.
- Page 4: Threshold breach episodes with warning-only clearing and summary KPIs.
- Page 5: Date/time-range telemetry exports and an all-alert episode analytics report.
- Global Hamburger Menu Drawer: Edit reference baselines & thresholds (default MQ-135
          clean-air baseline = 1.13 V / 3.30 V, raw ~1402) with Reset to Defaults.
"""

import json
import math
import sqlite3
import sys
import threading
import time
from datetime import datetime
from collections import deque

import paho.mqtt.client as mqtt
from PyQt6.QtCore import (
    Qt,
    QTimer,
    pyqtSignal,
    QObject,
    QPointF,
    QRect,
    QRectF,
    QDate,
    QTime,
    QSize,
    QSettings,
    QPropertyAnimation,
    QEasingCurve,
)
from PyQt6.QtGui import (
    QColor,
    QFont,
    QFontMetrics,
    QGuiApplication,
    QLinearGradient,
    QPainter,
    QPainterPath,
    QPen,
    QBrush,
    QPdfWriter,
    QPageSize,
    QPageLayout,
)
from PyQt6.QtWidgets import (
    QApplication,
    QComboBox,
    QDoubleSpinBox,
    QDateEdit,
    QTimeEdit,
    QFileDialog,
    QFormLayout,
    QFrame,
    QGridLayout,
    QHBoxLayout,
    QHeaderView,
    QLabel,
    QMainWindow,
    QMessageBox,
    QPlainTextEdit,
    QPushButton,
    QScrollArea,
    QSizePolicy,
    QStyle,
    QStackedWidget,
    QTableWidget,
    QTableWidgetItem,
    QVBoxLayout,
    QWidget,
)

# ==============================================================================
# Configuration & Default Reference Baselines
# ==============================================================================
MQTT_BROKER = "127.0.0.1"
MQTT_PORT = 1883
TOPIC_TELEMETRY = "lab/air/telemetry"
TOPIC_STATUS = "lab/air/status"
DB_PATH = "air_monitor_telemetry.db"

DEFAULT_BASELINES = {
    "gas_baseline_v": 1.13,      # User's calibrated clean-air baseline (1.13V / 3.3V)
    "gas_warn_delta_v": 0.45,    # Warning threshold = baseline + 0.45V (1.58V)
    "gas_danger_delta_v": 1.00,  # Danger threshold = baseline + 1.00V (2.13V)
    "temp_baseline_c": 26.0,     # Nominal indoor temperature baseline
    "temp_warn_c": 32.0,         # High temperature warning
    "temp_danger_c": 38.0,       # High temperature danger
    "hum_baseline_pct": 55.0,    # Nominal indoor humidity baseline
    "hum_warn_pct": 75.0,        # High humidity warning
    "hum_danger_pct": 85.0,      # High humidity danger
}

OFFLINE_TIMEOUT_SEC = 7.0  # Marks device offline if no packet received in 7s
ALERT_EPISODE_GAP_SEC = 30  # Legacy alerts closer than this belong to one breach


def _get_ui_scale(widget: QWidget) -> float:
    """Computes a gentle UI scale factor relative to a standard 96 DPI reference."""
    screen = widget.window().windowHandle().screen() if widget.window() and widget.window().windowHandle() else None
    if screen is None:
        screen = QGuiApplication.primaryScreen()
    if screen is None:
        return 1.0
    dpi = screen.logicalDotsPerInch() if screen.logicalDotsPerInch() > 0 else 96.0
    return max(0.85, min(1.6, dpi / 96.0))


def _scaled_px(base_px: float, scale: float, minimum: float = 1.0) -> float:
    return max(minimum, base_px * scale)


# ==============================================================================
# Thread-Safe SQLite Storage Manager
# ==============================================================================
class DatabaseManager:
    def __init__(self, db_path: str = DB_PATH):
        self.db_path = db_path
        self._lock = threading.Lock()
        self._init_db()

    def _connect(self):
        conn = sqlite3.connect(self.db_path, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self):
        with self._lock:
            conn = self._connect()
            cur = conn.cursor()
            # Table 1: Every incoming MQTT JSON payload
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS telemetry_logs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts_iso TEXT NOT NULL,
                    date_str TEXT NOT NULL,
                    hour_int INTEGER NOT NULL,
                    topic TEXT NOT NULL,
                    raw_json TEXT NOT NULL,
                    temp REAL,
                    humidity REAL,
                    gas_raw INTEGER,
                    gas_voltage REAL
                )
                """
            )
            cur.execute(
                "CREATE INDEX IF NOT EXISTS idx_telemetry_date ON telemetry_logs(date_str)"
            )

            # Table 2: Warning and danger breach episodes.
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS threshold_alerts (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts_iso TEXT NOT NULL,
                    date_str TEXT NOT NULL,
                    sensor TEXT NOT NULL,
                    severity TEXT NOT NULL,
                    value REAL NOT NULL,
                    threshold REAL NOT NULL,
                    unit TEXT NOT NULL,
                    message TEXT NOT NULL
                )
                """
            )
            alert_columns = {
                row["name"] for row in cur.execute("PRAGMA table_info(threshold_alerts)").fetchall()
            }
            if "end_ts" not in alert_columns:
                cur.execute("ALTER TABLE threshold_alerts ADD COLUMN end_ts TEXT")
                cur.execute("UPDATE threshold_alerts SET end_ts = ts_iso")
            if "sample_count" not in alert_columns:
                cur.execute(
                    "ALTER TABLE threshold_alerts ADD COLUMN sample_count INTEGER NOT NULL DEFAULT 1"
                )
            if "episode_managed" not in alert_columns:
                cur.execute(
                    "ALTER TABLE threshold_alerts ADD COLUMN episode_managed INTEGER NOT NULL DEFAULT 0"
                )
            cur.execute(
                "CREATE INDEX IF NOT EXISTS idx_alerts_ts ON threshold_alerts(ts_iso DESC)"
            )

            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS environmental_incidents (
                    incident_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    start_ts TEXT NOT NULL,
                    end_ts TEXT,
                    severity TEXT NOT NULL,
                    participating_sensors TEXT NOT NULL,
                    description TEXT
                )
                """
            )
            cur.execute(
                "CREATE INDEX IF NOT EXISTS idx_incidents_start ON environmental_incidents(start_ts DESC)"
            )
            conn.commit()
            conn.close()

    def insert_telemetry(
        self,
        ts: datetime,
        topic: str,
        raw_json: str,
        temp,
        humidity,
        gas_raw,
        gas_voltage,
    ):
        with self._lock:
            conn = self._connect()
            conn.execute(
                """
                INSERT INTO telemetry_logs
                (ts_iso, date_str, hour_int, topic, raw_json, temp, humidity, gas_raw, gas_voltage)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    ts.strftime("%Y-%m-%d %H:%M:%S"),
                    ts.strftime("%Y-%m-%d"),
                    ts.hour,
                    topic,
                    raw_json,
                    temp,
                    humidity,
                    gas_raw,
                    gas_voltage,
                ),
            )
            conn.commit()
            conn.close()

    def insert_alert(
        self,
        ts: datetime,
        sensor: str,
        severity: str,
        value: float,
        threshold: float,
        unit: str,
        message: str,
        active: bool = False,
    ):
        with self._lock:
            conn = self._connect()
            cursor = conn.execute(
                """
                INSERT INTO threshold_alerts
                (ts_iso, date_str, sensor, severity, value, threshold, unit, message,
                 end_ts, sample_count, episode_managed)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, 1)
                """,
                (
                    ts.strftime("%Y-%m-%d %H:%M:%S"),
                    ts.strftime("%Y-%m-%d"),
                    sensor,
                    severity,
                    round(value, 3),
                    round(threshold, 3),
                    unit,
                    message,
                    None if active else ts.strftime("%Y-%m-%d %H:%M:%S"),
                ),
            )
            conn.commit()
            alert_id = cursor.lastrowid
            conn.close()
        return alert_id

    def update_alert_episode(
        self, alert_id: int, ts: datetime, severity: str, value: float,
        threshold: float, unit: str, message: str,
    ):
        with self._lock:
            conn = self._connect()
            conn.execute(
                """
                UPDATE threshold_alerts
                SET severity = ?, value = ?, threshold = ?, unit = ?, message = ?,
                    end_ts = ?, sample_count = sample_count + 1
                WHERE id = ?
                """,
                (
                    severity, round(value, 3), round(threshold, 3), unit, message,
                    ts.strftime("%Y-%m-%d %H:%M:%S"), alert_id,
                ),
            )
            conn.commit()
            conn.close()

    def close_alert_episode(self, alert_id: int, ts: datetime):
        with self._lock:
            conn = self._connect()
            conn.execute(
                "UPDATE threshold_alerts SET end_ts = ? WHERE id = ?",
                (ts.strftime("%Y-%m-%d %H:%M:%S"), alert_id),
            )
            conn.commit()
            conn.close()

    def clear_warning_alerts(self):
        with self._lock:
            conn = self._connect()
            cursor = conn.execute(
                "DELETE FROM threshold_alerts WHERE severity = 'WARNING'"
            )
            deleted = cursor.rowcount
            conn.commit()
            conn.close()
        return deleted

    def get_available_dates(self):
        with self._lock:
            conn = self._connect()
            rows = conn.execute(
                "SELECT DISTINCT date_str FROM telemetry_logs ORDER BY date_str DESC"
            ).fetchall()
            conn.close()
            return [r["date_str"] for r in rows]

    def get_telemetry_for_date(self, date_str: str):
        with self._lock:
            conn = self._connect()
            rows = conn.execute(
                """
                SELECT ts_iso, temp, humidity, gas_voltage
                FROM telemetry_logs
                WHERE date_str = ?
                ORDER BY ts_iso ASC, id ASC
                """,
                (date_str,),
            ).fetchall()
            conn.close()
        return rows
    
    def get_hourly_aggregates(self, date_str: str):
        """Returns 24-hour buckets (0..23) with average values per hour (None if no data)."""
        with self._lock:
            conn = self._connect()
            rows = conn.execute(
                """
                SELECT
                    hour_int,
                    AVG(gas_voltage) AS avg_gas_v,
                    MAX(gas_voltage) AS max_gas_v,
                    AVG(temp) AS avg_temp,
                    AVG(humidity) AS avg_hum,
                    COUNT(*) AS sample_count
                FROM telemetry_logs
                WHERE date_str = ?
                GROUP BY hour_int
                ORDER BY hour_int ASC
                """,
                (date_str,),
            ).fetchall()
            conn.close()

        hourly = {
            h: {
                "avg_gas_v": None,
                "max_gas_v": None,
                "avg_temp": None,
                "avg_hum": None,
                "count": 0,
            }
            for h in range(24)
        }
        for r in rows:
            h = int(r["hour_int"])
            hourly[h] = {
                "avg_gas_v": r["avg_gas_v"],
                "max_gas_v": r["max_gas_v"],
                "avg_temp": r["avg_temp"],
                "avg_hum": r["avg_hum"],
                "count": r["sample_count"],
            }
        return hourly

    def get_telemetry_range(self, start_ts: str, end_ts: str):
        with self._lock:
            conn = self._connect()
            rows = conn.execute(
                """
                SELECT id, ts_iso, topic, raw_json, temp, humidity, gas_raw, gas_voltage
                FROM telemetry_logs
                WHERE ts_iso >= ? AND ts_iso <= ?
                ORDER BY ts_iso ASC, id ASC
                """,
                (start_ts, end_ts),
            ).fetchall()
            conn.close()
        return rows

    def get_alerts_and_summary(self, limit=250):
        with self._lock:
            conn = self._connect()
            rows = conn.execute(
                """
                SELECT id, ts_iso, COALESCE(end_ts, ts_iso) AS end_ts,
                       COALESCE(sample_count, 1) AS sample_count, sensor, severity,
                       value, threshold, unit, message, COALESCE(episode_managed, 0) AS episode_managed
                FROM threshold_alerts
                ORDER BY ts_iso ASC, id ASC
                """
            ).fetchall()
            conn.close()

        severity_rank = {"WARNING": 1, "DANGER": 2}
        episodes = []
        legacy_by_sensor = {}
        for row in rows:
            episode = dict(row)
            episode["sample_count"] = int(episode["sample_count"] or 1)
            timestamp = datetime.strptime(episode["ts_iso"], "%Y-%m-%d %H:%M:%S")
            active_legacy = legacy_by_sensor.get(episode["sensor"])

            if episode["episode_managed"]:
                legacy_by_sensor.pop(episode["sensor"], None)
                episodes.append(episode)
                continue

            if active_legacy is not None:
                previous = datetime.strptime(
                    active_legacy["_last_ts"], "%Y-%m-%d %H:%M:%S"
                )
                gap = (timestamp - previous).total_seconds()
                if 0 <= gap <= ALERT_EPISODE_GAP_SEC:
                    active_legacy["_last_ts"] = episode["ts_iso"]
                    active_legacy["end_ts"] = episode["end_ts"]
                    active_legacy["sample_count"] += episode["sample_count"]
                    if severity_rank.get(episode["severity"], 0) > severity_rank.get(
                        active_legacy["severity"], 0
                    ):
                        for key in ("severity", "value", "threshold", "unit", "message"):
                            active_legacy[key] = episode[key]
                    continue

            episode["_last_ts"] = episode["ts_iso"]
            legacy_by_sensor[episode["sensor"]] = episode
            episodes.append(episode)

        episodes.sort(key=lambda episode: (episode["ts_iso"], episode["id"]), reverse=True)
        counts = {}
        for episode in episodes:
            key = (episode["sensor"], episode["severity"])
            counts[key] = counts.get(key, 0) + 1
        summary_rows = [
            {"sensor": sensor, "severity": severity, "cnt": count}
            for (sensor, severity), count in counts.items()
        ]
        if limit is not None:
            episodes = episodes[:limit]
        for episode in episodes:
            episode.pop("_last_ts", None)
        return summary_rows, episodes

    def get_statistics(self, date_str: str):
        with self._lock:
            conn = self._connect()
            telemetry = conn.execute(
                """
                SELECT
                    AVG(temp) AS temp_avg, MIN(temp) AS temp_min, MAX(temp) AS temp_max,
                    AVG(humidity) AS hum_avg, MIN(humidity) AS hum_min, MAX(humidity) AS hum_max,
                    AVG(gas_voltage) AS gas_avg, MIN(gas_voltage) AS gas_min,
                    MAX(gas_voltage) AS gas_max
                FROM telemetry_logs
                WHERE date_str = ?
                """,
                (date_str,),
            ).fetchone()
            alerts = conn.execute(
                """
                SELECT
                    COUNT(*) AS total,
                    SUM(CASE WHEN severity = 'WARNING' THEN 1 ELSE 0 END) AS warnings,
                    SUM(CASE WHEN severity = 'DANGER' THEN 1 ELSE 0 END) AS dangers
                FROM threshold_alerts
                WHERE date_str = ?
                """,
                (date_str,),
            ).fetchone()
            conn.close()
        return telemetry, alerts

    def insert_incident(self, ts: datetime, severity: str, sensors: list, description: str):
        with self._lock:
            conn = self._connect()
            cursor = conn.execute(
                """
                INSERT INTO environmental_incidents
                (start_ts, severity, participating_sensors, description)
                VALUES (?, ?, ?, ?)
                """,
                (ts.strftime("%Y-%m-%d %H:%M:%S"), severity,
                 ", ".join(sensors), description),
            )
            conn.commit()
            incident_id = cursor.lastrowid
            conn.close()
        return incident_id

    def close_latest_incident(self, ts: datetime):
        with self._lock:
            conn = self._connect()
            conn.execute(
                """
                UPDATE environmental_incidents
                SET end_ts = ?
                WHERE end_ts IS NULL
                """,
                (ts.strftime("%Y-%m-%d %H:%M:%S"),),
            )
            conn.commit()
            conn.close()


# ==============================================================================
# MQTT Worker Bridge (Background Thread -> Qt Signals)
# ==============================================================================
class MqttBridge(QObject):
    telemetry_received = pyqtSignal(dict, str, str)  # parsed_dict, raw_str, ts_str
    status_changed = pyqtSignal(bool, str)           # is_online, status_text
    log_line = pyqtSignal(str)                       # terminal formatted log

    def __init__(self, broker: str = MQTT_BROKER, port: int = MQTT_PORT):
        super().__init__()
        self.broker = broker
        self.port = port
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect
        self.client.on_message = self._on_message
        self._running = False

    def start(self):
        self._running = True
        thread = threading.Thread(target=self._run_loop, daemon=True)
        thread.start()

    def stop(self):
        self._running = False
        try:
            self.client.disconnect()
        except Exception:
            pass

    def _run_loop(self):
        while self._running:
            try:
                self.log_line.emit(
                    f"[{self._now()}] [MQTT] Connecting to broker {self.broker}:{self.port}..."
                )
                self.client.connect(self.broker, self.port, keepalive=30)
                self.client.loop_forever()
            except Exception as exc:
                self.status_changed.emit(False, f"Broker unreachable ({exc})")
                self.log_line.emit(
                    f"[{self._now()}] [ERROR] MQTT connection error: {exc}. Retrying in 3s..."
                )
                time.sleep(3)

    @staticmethod
    def _now():
        return datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    def _on_connect(self, client, userdata, flags, reason_code, properties=None):
        if reason_code == 0:
            self.log_line.emit(
                f"[{self._now()}] [MQTT] Connected! Subscribing to '{TOPIC_TELEMETRY}' and '{TOPIC_STATUS}'"
            )
            client.subscribe([(TOPIC_TELEMETRY, 1), (TOPIC_STATUS, 1)])
        else:
            self.log_line.emit(
                f"[{self._now()}] [MQTT] Connection refused (code={reason_code})"
            )

    def _on_disconnect(self, client, userdata, disconnect_flags, reason_code, properties=None):
        self.status_changed.emit(False, "Disconnected from broker")
        self.log_line.emit(
            f"[{self._now()}] [MQTT] Disconnected from broker (rc={reason_code})"
        )

    def _on_message(self, client, userdata, msg):
        ts_str = self._now()
        topic = msg.topic
        raw_str = msg.payload.decode("utf-8", errors="replace").strip()
        self.log_line.emit(f"[{ts_str}] {topic} -> {raw_str}")

        if topic == TOPIC_STATUS:
            lower = raw_str.lower()
            if lower == "online":
                self.status_changed.emit(True, "ONLINE (LWT Active)")
            elif lower == "offline":
                self.status_changed.emit(False, "OFFLINE (LWT Triggered)")
            return

        if topic == TOPIC_TELEMETRY:
            parsed = self._safe_parse_json(raw_str)
            if parsed is not None:
                self.telemetry_received.emit(parsed, raw_str, ts_str)
            else:
                self.log_line.emit(
                    f"[{ts_str}] [WARN] Malformed JSON payload ignored: {raw_str}"
                )

    @staticmethod
    def _safe_parse_json(raw_str: str):
        try:
            # Handle literal NaN / null tokens gracefully
            sanitized = (
                raw_str.replace(":nan", ":null")
                .replace(":NaN", ":null")
                .replace(": nan", ": null")
                .replace(": NaN", ": null")
            )
            data = json.loads(sanitized)
            if not isinstance(data, dict):
                return None

            def clean_num(val):
                if val is None or isinstance(val, bool):
                    return None
                try:
                    f = float(val)
                    if math.isnan(f) or math.isinf(f):
                        return None
                    return f
                except (ValueError, TypeError):
                    return None

            temp = clean_num(data.get("temp"))
            humidity = clean_num(data.get("humidity"))
            gas_raw_f = clean_num(data.get("gas_raw"))
            gas_raw = int(round(gas_raw_f)) if gas_raw_f is not None else None
            gas_voltage = clean_num(data.get("gas_voltage"))

            # Derive voltage from gas_raw if gas_voltage was null/missing
            if gas_voltage is None and gas_raw is not None:
                gas_voltage = round((gas_raw / 4095.0) * 3.3, 3)

            return {
                "temp": temp,
                "humidity": humidity,
                "gas_raw": gas_raw,
                "gas_voltage": gas_voltage,
            }
        except Exception:
            return None


# ==============================================================================
# Custom Widget 1:  Dynamic Auto-Scaling Rolling Graph
# ==============================================================================
class RealTimeTrendGraph(QWidget):
    """
    Dynamic rolling time-series line graph with:
    - Shaded gradient fill beneath the curve
    - Dynamic Y-axis auto-scaling:
        * Zooms in around subtle fluctuations (respecting `min_span` so noise isn't over-amplified)
        * Zooms out immediately with headroom when large spikes arrive
        * Smooth exponential recovery as spikes scroll out of the window
    - Clean handling of None/null gaps and an OFFLINE overlay badge when disconnected
    """

    def __init__(
        self,
        title: str,
        unit: str,
        accent_hex: str,
        hard_min: float,
        hard_max: float,
        min_span: float,
        max_points: int = 90,
        parent=None,
    ):
        super().__init__(parent)
        self.title = title
        self.unit = unit
        self.accent = QColor(accent_hex)
        self.hard_min = hard_min
        self.hard_max = hard_max
        self.min_span = min_span
        self.max_points = max_points

        self.data = deque([None] * max_points, maxlen=max_points)
        self.baseline_val = None
        self.warn_val = None
        self.danger_val = None

        self.is_online = False
        self.current_val = None

        self.disp_y_min = hard_min
        self.disp_y_max = hard_min + min_span
        self._hover_pos = None
        self._plot_rect = None
        self.setMouseTracking(True)
        self.setAttribute(Qt.WidgetAttribute.WA_Hover, True)

        self.setMinimumHeight(150)
        self.setSizePolicy(QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Expanding)

    def set_thresholds(self, baseline: float, warn: float, danger: float):
        self.baseline_val = baseline
        self.warn_val = warn
        self.danger_val = danger
        self.update()

    def set_online(self, online: bool):
        self.is_online = online
        if not online:
            self.current_val = None
        self.update()

    def mouseMoveEvent(self, event):
        pos = event.position()
        if self._plot_rect and self._plot_rect.contains(pos):
            self._hover_pos = pos
        else:
            self._hover_pos = None
        self.update()

    def leaveEvent(self, event):
        self._hover_pos = None
        self.update()

    def push_value(self, val):
        self.data.append(val)
        if val is not None:
            self.current_val = val
        self._update_dynamic_scale()
        self.update()

    def _update_dynamic_scale(self):
        valid = [v for v in self.data if v is not None]
        if not valid:
            target_min = self.hard_min
            target_max = min(self.hard_max, self.hard_min + self.min_span)
        else:
            v_min = min(valid)
            v_max = max(valid)
            spread = v_max - v_min

            if spread < self.min_span:
                # Zoom in around the signal center while enforcing minimum ceiling/span
                center = 0.5 * (v_min + v_max)
                half = 0.5 * self.min_span
                target_min = center - half
                target_max = center + half
                if target_min < self.hard_min:
                    target_min = self.hard_min
                    target_max = min(self.hard_max, self.hard_min + self.min_span)
                if target_max > self.hard_max:
                    target_max = self.hard_max
                    target_min = max(self.hard_min, self.hard_max - self.min_span)
            else:
                # Spike occurred: zoom out with 18% top headroom and 10% bottom padding
                pad_top = spread * 0.18
                pad_bot = spread * 0.10
                target_min = max(self.hard_min, v_min - pad_bot)
                target_max = min(self.hard_max, v_max + pad_top)
                if (target_max - target_min) < self.min_span:
                    target_max = min(self.hard_max, target_min + self.min_span)

        # Fast expansion on spikes, smooth gradual recovery on decay
        if target_max > self.disp_y_max:
            self.disp_y_max += (target_max - self.disp_y_max) * 0.65
        else:
            self.disp_y_max += (target_max - self.disp_y_max) * 0.14

        if target_min < self.disp_y_min:
            self.disp_y_min += (target_min - self.disp_y_min) * 0.65
        else:
            self.disp_y_min += (target_min - self.disp_y_min) * 0.14

    def paintEvent(self, event):
        painter = QPainter(self)
        painter.setRenderHint(QPainter.RenderHint.Antialiasing)

        w = float(self.width())
        h = float(self.height())
        s = _get_ui_scale(self)

        title_font = QFont(self.font())
        title_font.setPointSizeF(max(8.5, 9.5 * s))
        title_font.setBold(True)

        val_font = QFont(self.font())
        val_font.setPointSizeF(max(9.0, 10.5 * s))
        val_font.setBold(True)

        tick_font = QFont("Consolas")
        tick_font.setPointSizeF(max(7.5, 8.0 * s))

        foot_font = QFont(self.font())
        foot_font.setPointSizeF(max(7.5, 8.0 * s))

        title_h = QFontMetrics(title_font).height()
        tick_h = QFontMetrics(tick_font).height()
        foot_h = QFontMetrics(foot_font).height()

        pad_x = _scaled_px(14, s)
        header_h = _scaled_px(12, s) + title_h

        card_rect = QRectF(0.5, 0.5, max(1.0, w - 1.0), max(1.0, h - 1.0))
        painter.setPen(QPen(QColor("#2A3447"), _scaled_px(1.2, s)))
        painter.setBrush(QColor("#141B29"))
        painter.drawRoundedRect(card_rect, _scaled_px(10, s), _scaled_px(10, s))

        if not self.is_online:
            status_text = "OFFLINE"
            status_color = QColor("#EF4444")
        elif self.current_val is None:
            status_text = "NO DATA (NULL)"
            status_color = QColor("#F59E0B")
        else:
            status_text = f"{self.current_val:.2f} {self.unit}"
            status_color = self.accent
            if self.danger_val is not None and self.current_val >= self.danger_val:
                status_color = QColor("#EF4444")
            elif self.warn_val is not None and self.current_val >= self.warn_val:
                status_color = QColor("#F59E0B")

        val_w = QFontMetrics(val_font).horizontalAdvance(status_text) + _scaled_px(10, s)
        max_val_w = max(_scaled_px(70, s), w * 0.42)
        val_w = min(val_w, max_val_w)
        val_rect = QRectF(w - pad_x - val_w, _scaled_px(4, s), val_w, header_h)

        title_rect = QRectF(
            pad_x,
            _scaled_px(4, s),
            max(_scaled_px(40, s), val_rect.left() - pad_x - _scaled_px(8, s)),
            header_h,
        )
        elided_title = QFontMetrics(title_font).elidedText(
            self.title, Qt.TextElideMode.ElideRight, int(title_rect.width())
        )
        painter.setPen(QColor("#E2E8F0"))
        painter.setFont(title_font)
        painter.drawText(title_rect, Qt.AlignmentFlag.AlignLeft | Qt.AlignmentFlag.AlignVCenter, elided_title)

        painter.setPen(status_color)
        painter.setFont(val_font)
        elided_val = QFontMetrics(val_font).elidedText(
            status_text, Qt.AlignmentFlag.AlignRight and Qt.TextElideMode.ElideLeft, int(val_rect.width())
        )
        painter.drawText(val_rect, Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter, elided_val)

        y_label_w = QFontMetrics(tick_font).horizontalAdvance("-99.99") + _scaled_px(10, s)
        left_pad = _scaled_px(8, s) + y_label_w
        right_pad = _scaled_px(14, s)
        top_pad = header_h + _scaled_px(10, s)
        bot_pad = foot_h + _scaled_px(8, s)
        plot_w = max(10.0, w - left_pad - right_pad)
        plot_h = max(10.0, h - top_pad - bot_pad)
        plot_rect = QRectF(left_pad, top_pad, plot_w, plot_h)
        self._plot_rect = plot_rect

        painter.setPen(QPen(QColor("#232D42"), _scaled_px(1.0, s)))
        painter.setBrush(QColor("#0E1420"))
        painter.drawRect(plot_rect)

        y_min = self.disp_y_min
        y_max = max(y_min + 1e-4, self.disp_y_max)

        def val_to_y(v):
            ratio = (v - y_min) / (y_max - y_min)
            ratio = max(0.0, min(1.0, ratio))
            return plot_rect.bottom() - ratio * plot_rect.height()

        grid_pen = QPen(QColor("#1E293B"), _scaled_px(1.0, s), Qt.PenStyle.SolidLine)
        painter.setFont(tick_font)
        for i in range(5):
            frac = i / 4.0
            y_pos = plot_rect.bottom() - frac * plot_rect.height()
            painter.setPen(grid_pen)
            painter.drawLine(
                QPointF(plot_rect.left(), y_pos), QPointF(plot_rect.right(), y_pos)
            )
            tick_val = y_min + frac * (y_max - y_min)
            painter.setPen(QColor("#94A3B8"))
            painter.drawText(
                QRectF(_scaled_px(4, s), y_pos - tick_h * 0.5, y_label_w - _scaled_px(4, s), tick_h),
                Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter,
                f"{tick_val:.2f}",
            )

        for i in range(1, 6):
            x_pos = plot_rect.left() + (i / 6.0) * plot_rect.width()
            painter.setPen(grid_pen)
            painter.drawLine(
                QPointF(x_pos, plot_rect.top()), QPointF(x_pos, plot_rect.bottom())
            )

        if self.baseline_val is not None and y_min <= self.baseline_val <= y_max:
            by = val_to_y(self.baseline_val)
            painter.setPen(QPen(QColor("#38BDF8"), _scaled_px(1.0, s), Qt.PenStyle.DashLine))
            painter.drawLine(QPointF(plot_rect.left(), by), QPointF(plot_rect.right(), by))

        if self.warn_val is not None and y_min <= self.warn_val <= y_max:
            wy = val_to_y(self.warn_val)
            painter.setPen(QPen(QColor("#F59E0B"), _scaled_px(1.0, s), Qt.PenStyle.DotLine))
            painter.drawLine(QPointF(plot_rect.left(), wy), QPointF(plot_rect.right(), wy))

        n = len(self.data)
        step_x = plot_rect.width() / max(1, n - 1)

        segments = []
        current_seg = []
        for idx, val in enumerate(self.data):
            if val is None:
                if current_seg:
                    segments.append(current_seg)
                    current_seg = []
            else:
                x = plot_rect.left() + idx * step_x
                y = val_to_y(val)
                current_seg.append(QPointF(x, y))
        if current_seg:
            segments.append(current_seg)

        grad = QLinearGradient(0, plot_rect.top(), 0, plot_rect.bottom())
        top_fill = QColor(self.accent)
        top_fill.setAlpha(95)
        bot_fill = QColor(self.accent)
        bot_fill.setAlpha(12)
        grad.setColorAt(0.0, top_fill)
        grad.setColorAt(1.0, bot_fill)

        line_pen = QPen(self.accent, _scaled_px(2.0, s))

        for seg in segments:
            if len(seg) >= 2:
                fill_path = QPainterPath()
                fill_path.moveTo(seg[0].x(), plot_rect.bottom())
                for pt in seg:
                    fill_path.lineTo(pt)
                fill_path.lineTo(seg[-1].x(), plot_rect.bottom())
                fill_path.closeSubpath()
                painter.fillPath(fill_path, QBrush(grad))

                line_path = QPainterPath()
                line_path.moveTo(seg[0])
                for pt in seg[1:]:
                    line_path.lineTo(pt)
                painter.setPen(line_pen)
                painter.drawPath(line_path)
            elif len(seg) == 1:
                painter.setPen(QPen(self.accent, _scaled_px(4.0, s)))
                painter.drawPoint(seg[0])

        foot_text = f"Dynamic: {y_min:.2f} – {y_max:.2f} {self.unit}  |  {self.max_points} pts"
        elided_foot = QFontMetrics(foot_font).elidedText(
            foot_text, Qt.TextElideMode.ElideRight, int(plot_rect.width())
        )
        painter.setPen(QColor("#64748B"))
        painter.setFont(foot_font)
        painter.drawText(
            QRectF(plot_rect.left(), plot_rect.bottom() + _scaled_px(2, s), plot_rect.width(), foot_h),
            Qt.AlignmentFlag.AlignLeft | Qt.AlignmentFlag.AlignVCenter,
            elided_foot,
        )

        if self._hover_pos is not None:
            index = round((self._hover_pos.x() - plot_rect.left()) / step_x)
            index = max(0, min(len(self.data) - 1, index))
            value = list(self.data)[index]
            x = plot_rect.left() + index * step_x
            painter.setPen(QPen(QColor("#CBD5E1"), _scaled_px(1.0, s), Qt.PenStyle.DashLine))
            painter.drawLine(QPointF(x, plot_rect.top()), QPointF(x, plot_rect.bottom()))
            painter.drawLine(QPointF(plot_rect.left(), self._hover_pos.y()),
                             QPointF(plot_rect.right(), self._hover_pos.y()))
            if value is not None:
                y = val_to_y(value)
                painter.setPen(QPen(QColor("#FFFFFF"), _scaled_px(1.5, s)))
                painter.setBrush(self.accent)
                painter.drawEllipse(QPointF(x, y), _scaled_px(4.5, s), _scaled_px(4.5, s))
                tooltip = f"#{index}: {value:.2f}{self.unit}"
                painter.setFont(tick_font)
                metrics = painter.fontMetrics()
                tw = min(plot_rect.width(), metrics.horizontalAdvance(tooltip) + _scaled_px(14, s))
                th = metrics.height() + _scaled_px(8, s)
                tx = min(plot_rect.right() - tw, max(plot_rect.left(), x + _scaled_px(8, s)))
                ty = min(plot_rect.bottom() - th, max(plot_rect.top(), y - th - _scaled_px(6, s)))
                painter.setPen(Qt.PenStyle.NoPen)
                painter.setBrush(QColor("#020617"))
                painter.drawRoundedRect(QRectF(tx, ty, tw, th), _scaled_px(5, s), _scaled_px(5, s))
                painter.setPen(QColor("#F8FAFC"))
                painter.drawText(QRectF(tx + _scaled_px(4, s), ty, tw - _scaled_px(8, s), th),
                                 Qt.AlignmentFlag.AlignCenter, tooltip)

        if not self.is_online:
            overlay = QColor(15, 23, 42, 165)
            painter.fillRect(plot_rect, overlay)
            painter.setPen(QColor("#FCA5A5"))
            off_font = QFont(self.font())
            off_font.setPointSizeF(max(9.0, 11.0 * s))
            off_font.setBold(True)
            painter.setFont(off_font)
            elided_off = QFontMetrics(off_font).elidedText(
                "DEVICE OFFLINE — Waiting for Telemetry...",
                Qt.TextElideMode.ElideRight,
                max(20, int(plot_rect.width() - _scaled_px(16, s))),
            )
            painter.drawText(plot_rect, Qt.AlignmentFlag.AlignCenter, elided_off)


# ==============================================================================
# Custom Widget 2: Hourly Historical Chart (Bar or Line across 00..23 Hours)
# ==============================================================================
class HourlyHistoryChart(QWidget):
    
    def __init__(
        self,
        title: str,
        unit: str,
        accent_hex: str,
        mode: str = "line",
        hard_min: float = 0.0,
        parent=None,
    ):
        super().__init__(parent)
        self.title = title
        self.unit = unit
        self.accent = QColor(accent_hex)
        self.mode = mode
        self.hard_min = hard_min
        self.hourly_values = [None] * 24
        self.series_points = []  # List of (hour_float, value, ts_label) tuples
        self.view_start = 0.0
        self.view_end = 24.0
        self._hover_pos = None
        self._plot_rect = None
        self._drag_pos = None
        self.setMouseTracking(True)
        self.setAttribute(Qt.WidgetAttribute.WA_Hover, True)
        self.setMinimumHeight(155)
        self.setSizePolicy(QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Expanding)

    def set_hourly_values(self, values_24):
        self.hourly_values = values_24
        self.reset_zoom()
        self.update()

    def set_series_points(self, points):
        ordered = sorted(points, key=lambda item: item[0])
        cleaned = []
        max_hr = -1.0
        for hr_f, val, ts_lbl in ordered:
            if val is None or math.isnan(val) or math.isinf(val):
                continue
            if hr_f < max_hr:
                hr_f = max_hr
            max_hr = hr_f
            cleaned.append((hr_f, float(val), ts_lbl))
        self.series_points = cleaned
        self.reset_zoom()
        self.update()

    def reset_zoom(self):
        self.view_start = 0.0
        self.view_end = 24.0
        self.update()

    def wheelEvent(self, event):
        delta_y = event.angleDelta().y()
        if delta_y == 0:
            return
        span = max(0.25, self.view_end - self.view_start)
        factor = 0.8 if delta_y > 0 else 1.25
        new_span = max(0.25, min(24.0, span * factor))

        pos = event.position()
        if self._plot_rect and self._plot_rect.width() > 0 and self._plot_rect.contains(pos):
            ratio = (pos.x() - self._plot_rect.left()) / self._plot_rect.width()
            ratio = max(0.0, min(1.0, ratio))
        else:
            ratio = 0.5

        anchor_hr = self.view_start + ratio * span
        new_start = anchor_hr - ratio * new_span
        new_end = new_start + new_span

        if new_start < 0.0:
            new_start = 0.0
            new_end = min(24.0, new_span)
        if new_end > 24.0:
            new_end = 24.0
            new_start = max(0.0, 24.0 - new_span)

        self.view_start = new_start
        self.view_end = new_end
        self._hover_pos = pos if (self._plot_rect and self._plot_rect.contains(pos)) else None
        event.accept()
        self.update()

    def mousePressEvent(self, event):
        if event.button() == Qt.MouseButton.LeftButton:
            self._drag_pos = event.position()

    def mouseMoveEvent(self, event):
        pos = event.position()
        if self._plot_rect and self._plot_rect.contains(pos):
            self._hover_pos = pos
            if self._drag_pos is not None:
                delta = pos.x() - self._drag_pos.x()
                span = self.view_end - self.view_start
                if self._plot_rect.width() > 0:
                    shift = -delta / self._plot_rect.width() * span
                    lo = max(0.0, min(24.0 - span, self.view_start + shift))
                    self.view_start = lo
                    self.view_end = lo + span
                self._drag_pos = pos
        else:
            self._hover_pos = None
        self.update()

    def mouseReleaseEvent(self, event):
        self._drag_pos = None

    def leaveEvent(self, event):
        self._hover_pos = None
        self._drag_pos = None
        self.update()

    def paintEvent(self, event):
        painter = QPainter(self)
        painter.setRenderHint(QPainter.RenderHint.Antialiasing)

        w = float(self.width())
        h = float(self.height())
        s = _get_ui_scale(self)

        title_font = QFont(self.font())
        title_font.setPointSizeF(max(8.5, 9.5 * s))
        title_font.setBold(True)

        tick_font = QFont("Consolas")
        tick_font.setPointSizeF(max(7.5, 8.0 * s))

        title_h = QFontMetrics(title_font).height()
        tick_h = QFontMetrics(tick_font).height()
        y_label_w = QFontMetrics(tick_font).horizontalAdvance("-99.99") + _scaled_px(10, s)

        pad_x = _scaled_px(14, s)
        header_h = _scaled_px(10, s) + title_h

        painter.setPen(QPen(QColor("#2A3447"), _scaled_px(1.2, s)))
        painter.setBrush(QColor("#141B29"))
        painter.drawRoundedRect(QRectF(0.5, 0.5, max(1.0, w - 1.0), max(1.0, h - 1.0)),
                                _scaled_px(10, s), _scaled_px(10, s))

        painter.setPen(QColor("#E2E8F0"))
        painter.setFont(title_font)
        elided_title = QFontMetrics(title_font).elidedText(
            self.title, Qt.TextElideMode.ElideRight, max(20, int(w - 2 * pad_x))
        )
        painter.drawText(
            QRectF(pad_x, _scaled_px(4, s), max(20.0, w - 2 * pad_x), header_h),
            Qt.AlignmentFlag.AlignLeft | Qt.AlignmentFlag.AlignVCenter,
            elided_title,
        )

        left_pad = _scaled_px(8, s) + y_label_w
        right_pad = _scaled_px(14, s)
        top_pad = header_h + _scaled_px(8, s)
        bot_pad = tick_h + _scaled_px(8, s)
        plot_rect = QRectF(
            left_pad, top_pad, max(10.0, w - left_pad - right_pad), max(10.0, h - top_pad - bot_pad)
        )
        self._plot_rect = plot_rect

        painter.setPen(QPen(QColor("#232D42"), _scaled_px(1.0, s)))
        painter.setBrush(QColor("#0E1420"))
        painter.drawRect(plot_rect)
      
        if self.mode == "bar":
            bar_items = [
                (float(hr) + 0.5, val, f"{hr:02d}:00")
                for hr, val in enumerate(self.hourly_values)
                if val is not None and self.view_start <= (hr + 0.5) <= self.view_end
            ]
            if not bar_items:
                empty_msg = (
                    "No SQLite telemetry recorded for selected date"
                    if not any(v is not None for v in self.hourly_values)
                    else f"No telemetry in {self.view_start:05.2f}h – {self.view_end:05.2f}h window"
                )
                painter.setPen(QColor("#64748B"))
                painter.setFont(title_font)
                elided_empty = QFontMetrics(title_font).elidedText(
                    empty_msg,
                    Qt.TextElideMode.ElideRight,
                    max(20, int(plot_rect.width() - _scaled_px(12, s))),
                )
                painter.drawText(plot_rect, Qt.AlignmentFlag.AlignCenter, elided_empty)
                return

            vals = [val for _, val, _ in bar_items]
            v_min = min(self.hard_min, min(vals))
            v_max = max(vals)
            if math.isclose(v_min, v_max):
                v_max = v_min + 1.0
            else:
                pad = (v_max - v_min) * 0.15
                v_max += pad

            painter.setFont(tick_font)
            for i in range(5):
                frac = i / 4.0
                y_pos = plot_rect.bottom() - frac * plot_rect.height()
                painter.setPen(QPen(QColor("#1E293B"), _scaled_px(1.0, s)))
                painter.drawLine(QPointF(plot_rect.left(), y_pos), QPointF(plot_rect.right(), y_pos))
                val = v_min + frac * (v_max - v_min)
                painter.setPen(QColor("#94A3B8"))
                painter.drawText(
                    QRectF(_scaled_px(4, s), y_pos - tick_h * 0.5, y_label_w - _scaled_px(4, s), tick_h),
                    Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter,
                    f"{val:.2f}",
                )

            visible_span = max(0.5, self.view_end - self.view_start)
            slot_w = plot_rect.width() / visible_span
            label_w = QFontMetrics(tick_font).horizontalAdvance("23h") + _scaled_px(8, s)
            step_hr = 1 if slot_w >= label_w * 1.15 else (2 if slot_w >= label_w * 0.65 else 4)

            for hr in range(24):
                if hr < self.view_start or hr >= self.view_end:
                    continue
                cx = plot_rect.left() + (hr - self.view_start + 0.5) * slot_w
                if hr % step_hr == 0:
                    painter.setPen(QColor("#94A3B8"))
                    painter.drawText(
                        QRectF(cx - label_w * 0.5, plot_rect.bottom() + _scaled_px(2, s), label_w, tick_h),
                        Qt.AlignmentFlag.AlignCenter,
                        f"{hr:02d}h",
                    )

            def bar_val_to_y(v):
                ratio = (v - v_min) / (v_max - v_min)
                return plot_rect.bottom() - max(0.0, min(1.0, ratio)) * plot_rect.height()

            bar_w = max(_scaled_px(3.0, s), slot_w * 0.62)
            for hr_f, val, _ in bar_items:
                cx = plot_rect.left() + (hr_f - self.view_start) * slot_w
                top_y = bar_val_to_y(val)
                bar_rect = QRectF(
                    cx - bar_w / 2.0,
                    top_y,
                    bar_w,
                    max(_scaled_px(2.0, s), plot_rect.bottom() - top_y),
                )
                grad = QLinearGradient(0, bar_rect.top(), 0, bar_rect.bottom())
                c1 = QColor(self.accent)
                c1.setAlpha(230)
                c2 = QColor(self.accent)
                c2.setAlpha(110)
                grad.setColorAt(0.0, c1)
                grad.setColorAt(1.0, c2)
                painter.setPen(QPen(self.accent, _scaled_px(1.0, s)))
                painter.setBrush(QBrush(grad))
                painter.drawRoundedRect(bar_rect, _scaled_px(3, s), _scaled_px(3, s))

                if slot_w >= QFontMetrics(tick_font).horizontalAdvance("99.9") + _scaled_px(6, s):
                    painter.setPen(QColor("#E2E8F0"))
                    painter.setFont(tick_font)
                    painter.drawText(
                        QRectF(cx - slot_w * 0.5, top_y - tick_h - _scaled_px(2, s), slot_w, tick_h),
                        Qt.AlignmentFlag.AlignCenter,
                        f"{val:.1f}",
                    )

            if self._hover_pos is not None:
                hr_float = self.view_start + (self._hover_pos.x() - plot_rect.left()) / slot_w
                hr = max(int(self.view_start), min(int(math.ceil(self.view_end)) - 1, int(round(hr_float - 0.5))))
                value = self.hourly_values[hr] if 0 <= hr < 24 else None
                cx = plot_rect.left() + (hr - self.view_start + 0.5) * slot_w
                painter.setPen(QPen(QColor("#CBD5E1"), _scaled_px(1.0, s), Qt.PenStyle.DashLine))
                painter.drawLine(QPointF(cx, plot_rect.top()), QPointF(cx, plot_rect.bottom()))
                painter.drawLine(QPointF(plot_rect.left(), self._hover_pos.y()),
                                 QPointF(plot_rect.right(), self._hover_pos.y()))
                if value is not None:
                    tooltip = f"{hr:02d}:00 | {value:.2f}{self.unit}"
                    painter.setFont(tick_font)
                    metrics = painter.fontMetrics()
                    tw = min(plot_rect.width(), metrics.horizontalAdvance(tooltip) + _scaled_px(14, s))
                    th = metrics.height() + _scaled_px(8, s)
                    tx = min(plot_rect.right() - tw, max(plot_rect.left(), cx + _scaled_px(8, s)))
                    ty = max(plot_rect.top(), self._hover_pos.y() - th - _scaled_px(6, s))
                    painter.setPen(Qt.PenStyle.NoPen)
                    painter.setBrush(QColor("#020617"))
                    painter.drawRoundedRect(QRectF(tx, ty, tw, th), _scaled_px(5, s), _scaled_px(5, s))
                    painter.setPen(QColor("#F8FAFC"))
                    painter.drawText(QRectF(tx + _scaled_px(4, s), ty, tw - _scaled_px(8, s), th),
                                     Qt.AlignmentFlag.AlignCenter, tooltip)
            return

        visible_points = [
            (hr_f, val, ts_lbl)
            for hr_f, val, ts_lbl in self.series_points
            if self.view_start <= hr_f <= self.view_end and val is not None
        ]
        if not visible_points:
            empty_msg = (
                "No SQLite telemetry recorded for selected date"
                if not self.series_points
                else f"No telemetry in {self.view_start:05.2f}h – {self.view_end:05.2f}h window"
            )
            painter.setPen(QColor("#64748B"))
            painter.setFont(title_font)
            elided_empty = QFontMetrics(title_font).elidedText(
                empty_msg,
                Qt.TextElideMode.ElideRight,
                max(20, int(plot_rect.width() - _scaled_px(12, s))),
            )
            painter.drawText(plot_rect, Qt.AlignmentFlag.AlignCenter, elided_empty)
            return

        vals = [val for _, val, _ in visible_points]
        v_min = min(vals)
        v_max = max(vals)
        if math.isclose(v_min, v_max):
            v_max = v_min + 1.0
        else:
            pad = (v_max - v_min) * 0.15
            v_max += pad
            v_min = max(self.hard_min, v_min - pad)

        painter.setFont(tick_font)
        for i in range(5):
            frac = i / 4.0
            y_pos = plot_rect.bottom() - frac * plot_rect.height()
            painter.setPen(QPen(QColor("#1E293B"), _scaled_px(1.0, s)))
            painter.drawLine(QPointF(plot_rect.left(), y_pos), QPointF(plot_rect.right(), y_pos))
            val = v_min + frac * (v_max - v_min)
            painter.setPen(QColor("#94A3B8"))
            painter.drawText(
                QRectF(_scaled_px(4, s), y_pos - tick_h * 0.5, y_label_w - _scaled_px(4, s), tick_h),
                Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter,
                f"{val:.2f}",
            )

        visible_span = max(0.5, self.view_end - self.view_start)
        slot_w = plot_rect.width() / visible_span
        label_w = QFontMetrics(tick_font).horizontalAdvance("23:00") + _scaled_px(10, s)
        step_hr = 1 if slot_w >= label_w * 1.15 else (2 if slot_w >= label_w * 0.65 else 4)

        start_tick = int(math.floor(self.view_start))
        end_tick = int(math.ceil(self.view_end))
        for hr in range(start_tick, end_tick + 1):
            if hr < 0 or hr > 24 or hr < self.view_start or hr > self.view_end:
                continue
            if hr % step_hr == 0:
                x_tick = plot_rect.left() + (hr - self.view_start) * slot_w
                painter.setPen(QPen(QColor("#1E293B"), _scaled_px(1.0, s)))
                painter.drawLine(
                    QPointF(x_tick, plot_rect.top()), QPointF(x_tick, plot_rect.bottom())
                )
                painter.setPen(QColor("#94A3B8"))
                painter.drawText(
                    QRectF(x_tick - label_w * 0.5, plot_rect.bottom() + _scaled_px(2, s), label_w, tick_h),
                    Qt.AlignmentFlag.AlignCenter,
                    f"{hr % 24:02d}:00",
                )

        def hr_to_x(hr_f):
            return plot_rect.left() + (hr_f - self.view_start) * slot_w

        def val_to_y(v):
            ratio = (v - v_min) / (v_max - v_min)
            return plot_rect.bottom() - max(0.0, min(1.0, ratio)) * plot_rect.height()

        gap_threshold_hr = 0.5
        segments = []
        current_seg = []
        prev_hr = None
        for hr_f, val, ts_lbl in visible_points:
            if prev_hr is not None and (hr_f - prev_hr) > gap_threshold_hr:
                if current_seg:
                    segments.append(current_seg)
                current_seg = []
            current_seg.append((hr_f, val, ts_lbl))
            prev_hr = hr_f
        if current_seg:
            segments.append(current_seg)

        def smooth_values(raw_vals, window=5):
            if len(raw_vals) < 3:
                return list(raw_vals)
            half = window // 2
            smoothed = []
            for i in range(len(raw_vals)):
                lo = max(0, i - half)
                hi = min(len(raw_vals), i + half + 1)
                smoothed.append(sum(raw_vals[lo:hi]) / (hi - lo))
            smoothed[0] = raw_vals[0]
            smoothed[-1] = raw_vals[-1]
            return smoothed

        def build_smooth_path(pts):
            path = QPainterPath()
            if not pts:
                return path
            path.moveTo(pts[0])
            if len(pts) == 2:
                mid_x = 0.5 * (pts[0].x() + pts[1].x())
                mid_y = 0.5 * (pts[0].y() + pts[1].y())
                path.quadTo(QPointF(mid_x, pts[0].y()), QPointF(mid_x, mid_y))
                path.quadTo(QPointF(mid_x, pts[1].y()), pts[1])
                return path

            for i in range(len(pts) - 1):
                p0 = pts[max(0, i - 1)]
                p1 = pts[i]
                p2 = pts[i + 1]
                p3 = pts[min(len(pts) - 1, i + 2)]

                dx12 = max(1.0, p2.x() - p1.x())
                m1 = (p2.y() - p0.y()) / max(1.0, p2.x() - p0.x())
                m2 = (p3.y() - p1.y()) / max(1.0, p3.x() - p1.x())

                s1 = (p2.y() - p1.y()) / dx12
                if i > 0:
                    dx01 = max(1.0, p1.x() - p0.x())
                    s0 = (p1.y() - p0.y()) / dx01
                    if s0 * s1 <= 0:
                        m1 = 0.0
                if i + 2 < len(pts):
                    dx23 = max(1.0, p3.x() - p2.x())
                    s2 = (p3.y() - p2.y()) / dx23
                    if s1 * s2 <= 0:
                        m2 = 0.0

                tension = min(0.35, dx12 / max(1.0, plot_rect.width()) * 6.0)
                cp1 = QPointF(p1.x() + dx12 * tension, p1.y() + m1 * dx12 * tension)
                cp2 = QPointF(p2.x() - dx12 * tension, p2.y() - m2 * dx12 * tension)

                cp1.setY(max(plot_rect.top(), min(plot_rect.bottom(), cp1.y())))
                cp2.setY(max(plot_rect.top(), min(plot_rect.bottom(), cp2.y())))
                path.cubicTo(cp1, cp2, p2)
            return path

        all_drawn_pts = []
        rendered_points = []
        for seg in segments:
            s_vals = smooth_values([v for _, v, _ in seg], window=5)
            pts = [
                QPointF(hr_to_x(seg[i][0]), val_to_y(s_vals[i]))
                for i in range(len(seg))
            ]
            all_drawn_pts.extend(pts)
            rendered_points.extend((seg[i][0], seg[i][1], s_vals[i], seg[i][2]) for i in range(len(seg)))

            if len(pts) >= 2:
                curve_path = build_smooth_path(pts)

                fill_path = QPainterPath()
                fill_path.moveTo(pts[0].x(), plot_rect.bottom())
                fill_path.lineTo(pts[0])
                fill_path.connectPath(curve_path)
                fill_path.lineTo(pts[-1].x(), plot_rect.bottom())
                fill_path.closeSubpath()

                grad = QLinearGradient(0, plot_rect.top(), 0, plot_rect.bottom())
                c1 = QColor(self.accent)
                c1.setAlpha(90)
                c2 = QColor(self.accent)
                c2.setAlpha(10)
                grad.setColorAt(0.0, c1)
                grad.setColorAt(1.0, c2)
                painter.fillPath(fill_path, QBrush(grad))

                painter.setPen(QPen(self.accent, _scaled_px(2.0, s)))
                painter.drawPath(curve_path)
            elif len(pts) == 1:
                painter.setBrush(self.accent)
                painter.setPen(QPen(QColor("#0F172A"), _scaled_px(1.2, s)))
                painter.drawEllipse(pts[0], _scaled_px(3.5, s), _scaled_px(3.5, s))

        def find_major_bend_points(pts, tol_px):
            n = len(pts)
            if n == 0:
                return []
            if n <= 2:
                return list(pts)

            def perp_dist(p, a, b):
                dx = b.x() - a.x()
                dy = b.y() - a.y()
                denom = math.hypot(dx, dy)
                if denom < 1e-6:
                    return math.hypot(p.x() - a.x(), p.y() - a.y())
                return abs(dy * p.x() - dx * p.y() + b.x() * a.y() - b.y() * a.x()) / denom

            keep = [False] * n
            keep[0] = True
            keep[-1] = True
            stack = [(0, n - 1)]
            while stack:
                start_i, end_i = stack.pop()
                max_d = -1.0
                max_i = -1
                for i in range(start_i + 1, end_i):
                    d = perp_dist(pts[i], pts[start_i], pts[end_i])
                    if d > max_d:
                        max_d = d
                        max_i = i
                if max_d > tol_px and max_i != -1:
                    keep[max_i] = True
                    stack.append((start_i, max_i))
                    stack.append((max_i, end_i))

            return [pts[i] for i in range(n) if keep[i]]

        bend_tol_px = _scaled_px(4.5, s)
        major_bends = []
        idx_offset = 0
        for seg in segments:
            seg_pts = all_drawn_pts[idx_offset : idx_offset + len(seg)]
            idx_offset += len(seg)
            major_bends.extend(find_major_bend_points(seg_pts, bend_tol_px))

        painter.setBrush(self.accent)
        painter.setPen(QPen(QColor("#0F172A"), _scaled_px(1.2, s)))
        for pt in major_bends:
            painter.drawEllipse(pt, _scaled_px(3.2, s), _scaled_px(3.2, s))

        if self._hover_pos is not None and rendered_points:
            hover_hr = self.view_start + (self._hover_pos.x() - plot_rect.left()) / slot_w
            nearest_hr, raw_val, smoothed_val, nearest_ts = min(
                rendered_points, key=lambda item: abs(item[0] - hover_hr)
            )
            cx = hr_to_x(nearest_hr)
            cy = val_to_y(smoothed_val)
            painter.setPen(QPen(QColor("#CBD5E1"), _scaled_px(1.0, s), Qt.PenStyle.DashLine))
            painter.drawLine(QPointF(cx, plot_rect.top()), QPointF(cx, plot_rect.bottom()))
            painter.drawLine(QPointF(plot_rect.left(), cy),
                             QPointF(plot_rect.right(), cy))
            painter.setPen(QPen(QColor("#FFFFFF"), _scaled_px(1.4, s)))
            painter.setBrush(self.accent)
            painter.drawEllipse(QPointF(cx, cy), _scaled_px(4.0, s), _scaled_px(4.0, s))

            tooltip = f"{nearest_ts} | {raw_val:.2f}{self.unit}"
            painter.setFont(tick_font)
            metrics = painter.fontMetrics()
            tw = min(plot_rect.width(), metrics.horizontalAdvance(tooltip) + _scaled_px(14, s))
            th = metrics.height() + _scaled_px(8, s)
            tx = min(plot_rect.right() - tw, max(plot_rect.left(), cx + _scaled_px(8, s)))
            ty = max(plot_rect.top(), cy - th - _scaled_px(6, s))
            painter.setPen(Qt.PenStyle.NoPen)
            painter.setBrush(QColor("#020617"))
            painter.drawRoundedRect(QRectF(tx, ty, tw, th), _scaled_px(5, s), _scaled_px(5, s))
            painter.setPen(QColor("#F8FAFC"))
            painter.drawText(QRectF(tx + _scaled_px(4, s), ty, tw - _scaled_px(8, s), th),
                             Qt.AlignmentFlag.AlignCenter, tooltip)


# ==============================================================================
# Main Application Window
# ==============================================================================
class AirMonitorApp(QMainWindow):
    def __init__(self):
        super().__init__()
        self.setWindowTitle("IoT Air Quality & Environmental Telemetry Station (MQTT + SQLite)")

        self.db = DatabaseManager(DB_PATH)
        self.qsettings = QSettings("AirQualityTelemetry", "Monitor")
        self.settings = dict(DEFAULT_BASELINES)
        for key, default in DEFAULT_BASELINES.items():
            self.settings[key] = self.qsettings.value(f"config/{key}", default, type=float)
        self.theme_mode = self.qsettings.value("preferences/theme", "Dark")
        self.last_page = self.qsettings.value("preferences/last_view", 0, type=int)
        self.last_packet_time = 0.0
        self.device_online = False
        self.previous_values = {"temp": None, "humidity": None, "gas": None}
        self.last_sensor_values = {"temp": None, "humidity": None, "gas": None}
        self.active_alert_episodes = {}
        self.alerts_seen_this_packet = set()
        self.cleared_active_warning_sensors = set()
        self.stale_alert_id = None
        self.active_incident = None
        self.last_incident_logged = 0.0
        self._screen_hooked = False

        self._fit_to_available_screen()
        self._apply_theme(self.theme_mode)
        self._build_ui()
        self._sync_baselines_to_charts()
        self._switch_page(max(0, min(4, self.last_page)))

        # Start MQTT subscriber
        self.mqtt = MqttBridge(MQTT_BROKER, MQTT_PORT)
        self.mqtt.telemetry_received.connect(self._handle_telemetry)
        self.mqtt.status_changed.connect(self._handle_status_change)
        self.mqtt.log_line.connect(self._append_terminal_log)
        self.mqtt.start()

        # Watchdog timer (checks offline timeout & updates rolling timeline smoothly)
        self.watchdog_timer = QTimer(self)
        self.watchdog_timer.timeout.connect(self._on_watchdog_tick)
        self.watchdog_timer.start(1000)

        # Load initial SQLite views
        self._refresh_history_dates()
        self._refresh_alerts_page()

    def _fit_to_available_screen(self, target_screen=None):
        screen = target_screen or QGuiApplication.primaryScreen()
        if screen is None:
            self.resize(1100, 720)
            return
        avail = screen.availableGeometry()
        desired_w = min(1280, max(820, int(avail.width() * 0.88)))
        desired_h = min(820, max(560, int(avail.height() * 0.88)))
        desired_w = min(desired_w, avail.width())
        desired_h = min(desired_h, avail.height())
        self.resize(desired_w, desired_h)

        # Clamp position inside target screen if already shown or on another screen
        pos = self.pos()
        nx = max(avail.left(), min(pos.x(), avail.right() - self.width()))
        ny = max(avail.top(), min(pos.y(), avail.bottom() - self.height()))
        if pos.x() < avail.left() or pos.y() < avail.top() or (pos.x() + self.width()) > avail.right() or (pos.y() + self.height()) > avail.bottom():
            self.move(nx, ny)

    def showEvent(self, event):
        super().showEvent(event)
        if not self._screen_hooked and self.windowHandle() is not None:
            self.windowHandle().screenChanged.connect(self._on_screen_changed)
            self._screen_hooked = True

    def _on_screen_changed(self, screen):
        if screen is None:
            return
        self._fit_to_available_screen(screen)
        for chart in (
            self.chart_gas, self.chart_temp, self.chart_hum,
            self.hist_gas_chart, self.hist_temp_bar, self.hist_hum_chart,
        ):
            chart.update()

    def _apply_theme(self, mode: str):
        if mode == "System":
            mode = "Dark" if self.palette().window().color().lightness() < 128 else "Light"
        dark = mode == "Dark"
        bg = "#0B111E" if dark else "#F1F5F9"
        panel = "#111827" if dark else "#FFFFFF"
        text = "#E2E8F0" if dark else "#0F172A"
        subtext = "#94A3B8" if dark else "#475569"
        grid = "#1E293B" if dark else "#CBD5E1"
        input_bg = "#0F172A" if dark else "#FFFFFF"
        self.setStyleSheet(
            f"""
            QMainWindow, QWidget#CentralRoot {{
                background-color: {bg};
                color: {text};
                font-family: "Segoe UI", "Inter", "Noto Sans", sans-serif;
            }}
            QFrame#TopBar {{
                background-color: {panel};
                border-bottom: 1px solid {grid};
            }}
            QPushButton#NavBtn {{
                background-color: transparent;
                color: #94A3B8;
                border: none;
                border-radius: 6px;
                padding: 6px 10px;
                font-weight: 600;
            }}
            QPushButton#NavBtn:hover {{
                background-color: #1E293B;
                color: #F8FAFC;
            }}
            QPushButton#NavBtn[active="true"] {{
                background-color: #1D4ED8;
                color: #FFFFFF;
            }}
            QPushButton#HamburgerBtn {{
                background-color: #1E293B;
                color: #F8FAFC;
                border: 1px solid #334155;
                border-radius: 6px;
                padding: 5px 10px;
                font-weight: bold;
            }}
            QPushButton#HamburgerBtn:hover {{
                background-color: #334155;
            }}
            QFrame#DrawerPanel {{
                background-color: {panel};
                border-left: 1px solid {grid};
            }}
            QDoubleSpinBox, QComboBox, QDateEdit, QTimeEdit {{
                background-color: {input_bg};
                color: {text};
                border: 1px solid #334155;
                border-radius: 5px;
                padding: 4px 7px;
            }}
            QPushButton#PrimaryBtn {{
                background-color: #2563EB;
                color: white;
                border: none;
                border-radius: 6px;
                padding: 7px 12px;
                font-weight: 600;
            }}
            QPushButton#PrimaryBtn:hover {{
                background-color: #1D4ED8;
            }}
            QPushButton#SecondaryBtn {{
                background-color: #334155;
                color: #F8FAFC;
                border: none;
                border-radius: 6px;
                padding: 7px 12px;
                font-weight: 600;
            }}
            QPushButton#SecondaryBtn:hover {{
                background-color: #475569;
            }}
            QPlainTextEdit#TerminalView {{
                background-color: #070B12;
                color: #34D399;
                border: 1px solid #1E293B;
                border-radius: 8px;
                font-family: "Consolas", "Courier New", monospace;
                padding: 10px;
            }}
            QTableWidget {{
                background-color: {panel};
                alternate-background-color: {bg};
                color: {text};
                gridline-color: {grid};
                border: 1px solid {grid};
                border-radius: 8px;
            }}
            QHeaderView::section {{
                background-color: #1E293B;
                color: #F8FAFC;
                padding: 6px;
                border: none;
                font-weight: bold;
            }}
            """
        )

    def _build_ui(self):
        root = QWidget()
        root.setObjectName("CentralRoot")
        self.setCentralWidget(root)

        outer_vbox = QVBoxLayout(root)
        outer_vbox.setContentsMargins(0, 0, 0, 0)
        outer_vbox.setSpacing(0)

        # ---------------- Top Navigation Bar ----------------
        top_bar = QFrame()
        top_bar.setObjectName("TopBar")
        top_bar.setMinimumHeight(48)
        top_bar.setSizePolicy(QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)
        top_layout = QHBoxLayout(top_bar)
        top_layout.setContentsMargins(12, 6, 12, 6)
        top_layout.setSpacing(6)

        title_lbl = QLabel("AIR TELEMETRY")
        title_lbl.setStyleSheet("font-size: 13px; font-weight: 800; color: #38BDF8; letter-spacing: 0.4px;")
        top_layout.addWidget(title_lbl)

        self.nav_buttons = []
        nav_titles = [
            "1. Live",
            "2. Hourly",
            "3. Logs",
            "4. Alerts",
            "5. Export",
        ]
        for idx, label in enumerate(nav_titles):
            btn = QPushButton(label)
            btn.setObjectName("NavBtn")
            btn.setProperty("active", "true" if idx == 0 else "false")
            btn.setMinimumWidth(56)
            btn.setSizePolicy(QSizePolicy.Policy.Preferred, QSizePolicy.Policy.Fixed)
            btn.clicked.connect(lambda checked, i=idx: self._switch_page(i))
            top_layout.addWidget(btn)
            self.nav_buttons.append(btn)

        top_layout.addStretch()

        self.conn_pill = QLabel("● OFFLINE")
        self.conn_pill.setStyleSheet(
            "background-color: #3F1D24; color: #FCA5A5; border: 1px solid #991B1B; "
            "border-radius: 12px; padding: 3px 10px; font-weight: 700; font-size: 11px;"
        )
        top_layout.addWidget(self.conn_pill)

        self.hamburger_btn = QPushButton("☰ Baselines")
        self.hamburger_btn.setObjectName("HamburgerBtn")
        self.hamburger_btn.setToolTip("Open Reference Baseline & Threshold Settings")
        self.hamburger_btn.clicked.connect(self._toggle_drawer)
        top_layout.addWidget(self.hamburger_btn)

        outer_vbox.addWidget(top_bar)

        # ---------------- Main Body + Slide-Over Hamburger Drawer ----------------
        body_hbox = QHBoxLayout()
        body_hbox.setContentsMargins(0, 0, 0, 0)
        body_hbox.setSpacing(0)

        self.pages = QStackedWidget()
        self.pages.addWidget(self._build_page1_live())
        self.pages.addWidget(self._build_page2_history())
        self.pages.addWidget(self._build_page3_terminal())
        self.pages.addWidget(self._build_page4_alerts())
        self.pages.addWidget(self._build_page5_exports())
        body_hbox.addWidget(self.pages, stretch=1)

        # Hamburger Menu Drawer (Collapsed by default)
        self.drawer = self._build_hamburger_drawer()
        self.drawer.setVisible(False)
        body_hbox.addWidget(self.drawer)

        outer_vbox.addLayout(body_hbox, stretch=1)

    # ---------------- Page 1: Real-Time Trend Graphs ----------------
    def _build_page1_live(self):
        page = QWidget()
        layout = QVBoxLayout(page)
        layout.setContentsMargins(12, 10, 12, 10)
        layout.setSpacing(10)

        kpi_row = QGridLayout()
        kpi_row.setHorizontalSpacing(8)
        kpi_row.setVerticalSpacing(8)
        self.kpi_gas = self._make_kpi_card("MQ-135 Air Quality", "OFFLINE", "#38BDF8")
        self.kpi_temp = self._make_kpi_card("Temperature (DHT22)", "OFFLINE", "#F97316")
        self.kpi_hum = self._make_kpi_card("Humidity (DHT22)", "OFFLINE", "#10B981")
        self.kpi_air_state = self._make_kpi_card("Air Quality", "WAITING", "#A855F7")
        for idx, card in enumerate((self.kpi_gas, self.kpi_temp, self.kpi_hum, self.kpi_air_state)):
            kpi_row.addWidget(card, idx // 2, idx % 2)
        layout.addLayout(kpi_row)

        self.chart_gas = RealTimeTrendGraph(
            title="MQ-135 Gas Sensor Voltage",
            unit="V",
            accent_hex="#38BDF8",
            hard_min=0.0,
            hard_max=3.30,
            min_span=0.25,
            max_points=90,
        )
        self.chart_temp = RealTimeTrendGraph(
            title="Temperature (DHT22 — Dynamic Auto-Scale)",
            unit="°C",
            accent_hex="#F97316",
            hard_min=-10.0,
            hard_max=60.0,
            min_span=2.0,
            max_points=90,
        )
        self.chart_hum = RealTimeTrendGraph(
            title="Relative Humidity (DHT22 — Dynamic Auto-Scale)",
            unit="%",
            accent_hex="#10B981",
            hard_min=0.0,
            hard_max=100.0,
            min_span=4.0,
            max_points=90,
        )

        layout.addWidget(self.chart_gas, stretch=1)
        bottom_charts = QHBoxLayout()
        bottom_charts.setSpacing(10)
        bottom_charts.addWidget(self.chart_temp, stretch=1)
        bottom_charts.addWidget(self.chart_hum, stretch=1)
        layout.addLayout(bottom_charts, stretch=1)
        return page

    # ---------------- Page 2: Historical Hourly SQLite Graphs ----------------
    def _build_page2_history(self):
        scroll = QScrollArea()
        scroll.setWidgetResizable(True)
        scroll.setFrameShape(QFrame.Shape.NoFrame)
        scroll.setMouseTracking(True)
        scroll.viewport().setMouseTracking(True)

        page = QWidget()
        layout = QVBoxLayout(page)
        layout.setContentsMargins(12, 10, 12, 10)
        layout.setSpacing(10)

        controls = QHBoxLayout()
        controls.setSpacing(8)
        lbl = QLabel("Recorded Date:")
        lbl.setStyleSheet("font-weight: 700; color: #CBD5E1;")
        self.date_edit = QDateEdit()
        self.date_edit.setCalendarPopup(True)
        self.date_edit.setDisplayFormat("yyyy-MM-dd")
        self.date_edit.setDate(QDate.currentDate())
        self.date_edit.setMaximumDate(QDate.currentDate())
        self.date_edit.setMinimumWidth(120)
        self.date_edit.dateChanged.connect(
            lambda selected: self._load_selected_date_charts(selected.toString("yyyy-MM-dd"))
        )

        refresh_btn = QPushButton("Refresh Data")
        refresh_btn.setObjectName("PrimaryBtn")
        refresh_btn.clicked.connect(self._refresh_history_dates)

        self.hist_summary_lbl = QLabel("0 records loaded")
        self.hist_summary_lbl.setStyleSheet("color: #94A3B8; font-size: 11px;")

        controls.addWidget(lbl)
        controls.addWidget(self.date_edit)
        controls.addWidget(refresh_btn)
        controls.addWidget(self.hist_summary_lbl)
        controls.addStretch()
        layout.addLayout(controls)

        zoom_row = QHBoxLayout()
        zoom_row.setSpacing(6)
        zoom_in = QPushButton("Zoom In")
        zoom_out = QPushButton("Zoom Out")
        reset_zoom = QPushButton("Reset Zoom")
        zoom_in.setObjectName("SecondaryBtn")
        zoom_out.setObjectName("SecondaryBtn")
        reset_zoom.setObjectName("SecondaryBtn")
        zoom_in.clicked.connect(lambda: self._set_history_zoom(0.8))
        zoom_out.clicked.connect(lambda: self._set_history_zoom(1.25))
        reset_zoom.clicked.connect(self._reset_history_zoom)
        self.range_lbl = QLabel("Viewing: 00:00 → 23:00")
        self.range_lbl.setStyleSheet("color: #94A3B8; font-size: 11px;")
        zoom_row.addWidget(self.range_lbl)
        zoom_row.addStretch()
        zoom_row.addWidget(zoom_in)
        zoom_row.addWidget(zoom_out)
        zoom_row.addWidget(reset_zoom)
        layout.addLayout(zoom_row)

        stats_row = QGridLayout()
        stats_row.setHorizontalSpacing(8)
        stats_row.setVerticalSpacing(8)
        self.stats_temp = self._make_kpi_card("Temp Stats", "Avg -- | Min -- | Max --", "#F97316")
        self.stats_hum = self._make_kpi_card("Humidity Stats", "Avg -- | Min -- | Max --", "#10B981")
        self.stats_gas = self._make_kpi_card("Gas Stats", "Avg -- | Min -- | Max --", "#38BDF8")
        self.stats_alerts = self._make_kpi_card("Alert Stats", "Total -- | Warn -- | Danger --", "#EF4444")
        for idx, card in enumerate((self.stats_temp, self.stats_hum, self.stats_gas, self.stats_alerts)):
            stats_row.addWidget(card, idx // 2, idx % 2)
        layout.addLayout(stats_row)

        self.hist_gas_chart = HourlyHistoryChart(
            title="MQ-135 Gas Voltage History (00:00 – 23:00)",
            unit="V",
            accent_hex="#38BDF8",
            mode="line",
            hard_min=0.0,
        )
        self.hist_temp_bar = HourlyHistoryChart(
            title="Hourly Average Temperature Bar Graph (°C per Hour)",
            unit="°C",
            accent_hex="#F97316",
            mode="bar",
            hard_min=0.0,
        )
        self.hist_hum_chart = HourlyHistoryChart(
            title="Humidity History (% RH, 00:00 – 23:00)",
            unit="%",
            accent_hex="#10B981",
            mode="line",
            hard_min=0.0,
        )

        layout.addWidget(self.hist_gas_chart, stretch=1)
        layout.addWidget(self.hist_temp_bar, stretch=1)
        layout.addWidget(self.hist_hum_chart, stretch=1)
        scroll.setWidget(page)
        return scroll

    # ---------------- Page 3: Direct Terminal Console Logs ----------------
    def _build_page3_terminal(self):
        page = QWidget()
        layout = QVBoxLayout(page)
        layout.setContentsMargins(12, 10, 12, 10)
        layout.setSpacing(8)

        bar = QHBoxLayout()
        info = QLabel("Live MQTT Broker & Raw JSON Verification Stream")
        info.setStyleSheet("font-weight: 700; color: #CBD5E1;")
        clear_btn = QPushButton("Clear Terminal")
        clear_btn.setObjectName("SecondaryBtn")
        clear_btn.clicked.connect(lambda: self.terminal_box.clear())
        bar.addWidget(info)
        bar.addStretch()
        bar.addWidget(clear_btn)
        layout.addLayout(bar)

        self.terminal_box = QPlainTextEdit()
        self.terminal_box.setObjectName("TerminalView")
        self.terminal_box.setReadOnly(True)
        self.terminal_box.setMaximumBlockCount(2000)
        layout.addWidget(self.terminal_box, stretch=1)
        return page

    # ---------------- Page 4: Threshold Crossings & Summary ----------------
    def _build_page4_alerts(self):
        page = QWidget()
        layout = QVBoxLayout(page)
        layout.setContentsMargins(12, 10, 12, 10)
        layout.setSpacing(10)

        summary_row = QGridLayout()
        summary_row.setHorizontalSpacing(8)
        summary_row.setVerticalSpacing(8)
        self.sum_total_card = self._make_kpi_card("Total Episodes", "0", "#38BDF8")
        self.sum_warn_card = self._make_kpi_card("Warning Episodes", "0", "#F59E0B")
        self.sum_danger_card = self._make_kpi_card("Danger Episodes", "0", "#EF4444")
        self.sum_breakdown_card = self._make_kpi_card("Sensor Breakdown", "Gas: 0 | Temp: 0 | Hum: 0", "#A855F7")
        for idx, c in enumerate((
            self.sum_total_card,
            self.sum_warn_card,
            self.sum_danger_card,
            self.sum_breakdown_card,
        )):
            summary_row.addWidget(c, idx // 2, idx % 2)
        layout.addLayout(summary_row)

        header_row = QHBoxLayout()
        header_row.setSpacing(8)
        lbl = QLabel("Threshold breach episodes")
        lbl.setStyleSheet("font-weight: 700; color: #CBD5E1;")
        refresh_alerts_btn = QPushButton("Refresh Alert Log")
        refresh_alerts_btn.setObjectName("PrimaryBtn")
        refresh_alerts_btn.clicked.connect(self._refresh_alerts_page)
        clear_warnings_btn = QPushButton("Clear All Warnings")
        clear_warnings_btn.setObjectName("SecondaryBtn")
        clear_warnings_btn.clicked.connect(self._clear_warning_alerts)
        header_row.addWidget(lbl)
        header_row.addStretch()
        header_row.addWidget(refresh_alerts_btn)
        header_row.addWidget(clear_warnings_btn)
        layout.addLayout(header_row)

        self.alerts_table = QTableWidget(0, 7)
        self.alerts_table.setHorizontalHeaderLabels(
            ["Breach Start", "Sensor", "Severity", "Measured Value", "Threshold", "Samples", "Breach Interval / Details"]
        )
        self.alerts_table.setAlternatingRowColors(True)
        self.alerts_table.setEditTriggers(QTableWidget.EditTrigger.NoEditTriggers)
        self.alerts_table.horizontalHeader().setSectionResizeMode(QHeaderView.ResizeMode.Interactive)
        self.alerts_table.horizontalHeader().setStretchLastSection(True)
        self.alerts_table.resizeColumnsToContents()
        layout.addWidget(self.alerts_table, stretch=1)
        return page

    def _build_page5_exports(self):
        scroll = QScrollArea()
        scroll.setWidgetResizable(True)
        scroll.setFrameShape(QFrame.Shape.NoFrame)

        page = QWidget()
        layout = QVBoxLayout(page)
        layout.setContentsMargins(16, 16, 16, 16)
        layout.setSpacing(14)

        title = QLabel("Export Reports")
        title.setStyleSheet("font-size: 18px; font-weight: 800; color: #38BDF8;")
        layout.addWidget(title)
        description = QLabel(
            "Choose a date and time range for telemetry exports. Threshold alert reports include "
            "all recorded breach episodes and their duration/sample analytics."
        )
        description.setWordWrap(True)
        description.setStyleSheet("color: #94A3B8;")
        layout.addWidget(description)

        range_grid = QGridLayout()
        range_grid.setHorizontalSpacing(8)
        range_grid.setVerticalSpacing(8)
        range_grid.addWidget(QLabel("From:"), 0, 0)
        self.export_start_date = QDateEdit(QDate.currentDate())
        self.export_start_date.setCalendarPopup(True)
        self.export_start_date.setDisplayFormat("yyyy-MM-dd")
        self.export_start_date.setMaximumDate(QDate.currentDate())
        self.export_start_time = QTimeEdit(QTime(0, 0, 0))
        self.export_start_time.setDisplayFormat("HH:mm:ss")
        range_grid.addWidget(self.export_start_date, 0, 1)
        range_grid.addWidget(self.export_start_time, 0, 2)

        range_grid.addWidget(QLabel("To:"), 1, 0)
        self.export_end_date = QDateEdit(QDate.currentDate())
        self.export_end_date.setCalendarPopup(True)
        self.export_end_date.setDisplayFormat("yyyy-MM-dd")
        self.export_end_date.setMaximumDate(QDate.currentDate())
        self.export_end_time = QTimeEdit(datetime.now().time().replace(microsecond=0))
        self.export_end_time.setDisplayFormat("HH:mm:ss")
        range_grid.addWidget(self.export_end_date, 1, 1)
        range_grid.addWidget(self.export_end_time, 1, 2)
        range_grid.setColumnStretch(3, 1)
        layout.addLayout(range_grid)

        button_grid = QGridLayout()
        button_grid.setHorizontalSpacing(12)
        button_grid.setVerticalSpacing(12)
        exports = (
            ("Export Raw Telemetry Logs PDF", QStyle.StandardPixmap.SP_FileIcon,
             self._export_raw_logs_pdf),
            ("Export Timeline Graphs PDF", QStyle.StandardPixmap.SP_ComputerIcon,
             self._export_graphs_pdf),
            ("Export All Threshold Alerts PDF", QStyle.StandardPixmap.SP_MessageBoxWarning,
             self._export_all_alerts_pdf),
        )
        for index, (label, icon, callback) in enumerate(exports):
            button = QPushButton(label)
            button.setObjectName("PrimaryBtn")
            button.setIcon(self.style().standardIcon(icon))
            button.setIconSize(QSize(20, 20))
            button.setMinimumHeight(52)
            button.setSizePolicy(QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Preferred)
            button.clicked.connect(callback)
            button_grid.addWidget(button, index // 2, index % 2)
        layout.addLayout(button_grid)
        layout.addStretch()
        scroll.setWidget(page)
        return scroll

    # ---------------- Hamburger Drawer: Reference Baselines & Reset ----------------
    def _build_hamburger_drawer(self):
        drawer = QFrame()
        drawer.setObjectName("DrawerPanel")
        drawer.setMaximumWidth(0)
        drawer.setMinimumWidth(0)

        scroll = QScrollArea(drawer)
        scroll.setWidgetResizable(True)
        scroll.setFrameShape(QFrame.Shape.NoFrame)

        inner = QWidget()
        vbox = QVBoxLayout(inner)
        vbox.setContentsMargins(14, 14, 14, 14)
        vbox.setSpacing(10)

        hdr = QLabel("Reference Baselines & Thresholds")
        hdr.setStyleSheet("font-size: 14px; font-weight: 800; color: #38BDF8;")
        vbox.addWidget(hdr)

        note = QLabel(
            "Adjust clean-air reference baselines and alert margins across all pages. "
            "Default MQ-135 clean-air baseline is calibrated to 1.13 V (out of 3.30 V)."
        )
        note.setWordWrap(True)
        note.setStyleSheet("color: #94A3B8; font-size: 11px;")
        vbox.addWidget(note)

        form = QFormLayout()
        form.setSpacing(8)

        self.spin_gas_base = self._make_spin(0.10, 3.30, 0.01, self.settings["gas_baseline_v"], " V")
        self.spin_gas_warn = self._make_spin(0.05, 2.50, 0.05, self.settings["gas_warn_delta_v"], " V")
        self.spin_gas_danger = self._make_spin(0.10, 3.00, 0.05, self.settings["gas_danger_delta_v"], " V")

        self.spin_temp_base = self._make_spin(0.0, 50.0, 0.5, self.settings["temp_baseline_c"], " °C")
        self.spin_temp_warn = self._make_spin(10.0, 60.0, 0.5, self.settings["temp_warn_c"], " °C")
        self.spin_temp_danger = self._make_spin(15.0, 70.0, 0.5, self.settings["temp_danger_c"], " °C")

        self.spin_hum_base = self._make_spin(10.0, 95.0, 1.0, self.settings["hum_baseline_pct"], " %")
        self.spin_hum_warn = self._make_spin(20.0, 100.0, 1.0, self.settings["hum_warn_pct"], " %")
        self.spin_hum_danger = self._make_spin(30.0, 100.0, 1.0, self.settings["hum_danger_pct"], " %")

        form.addRow("MQ-135 Baseline:", self.spin_gas_base)
        form.addRow("MQ-135 Warn (+ΔV):", self.spin_gas_warn)
        form.addRow("MQ-135 Danger (+ΔV):", self.spin_gas_danger)
        form.addRow("Temp Baseline:", self.spin_temp_base)
        form.addRow("Temp Warn Limit:", self.spin_temp_warn)
        form.addRow("Temp Danger Limit:", self.spin_temp_danger)
        form.addRow("Humidity Baseline:", self.spin_hum_base)
        form.addRow("Humidity Warn Limit:", self.spin_hum_warn)
        form.addRow("Humidity Danger Limit:", self.spin_hum_danger)
        self.spin_stale = self._make_spin(5.0, 300.0, 5.0,
                                         float(self.qsettings.value("sensor/stale_seconds", 15.0)), " s")
        self.spin_stale.valueChanged.connect(
            lambda value: self.qsettings.setValue("sensor/stale_seconds", value)
        )
        form.addRow("Stale Timeout:", self.spin_stale)

        spin_settings = (
            (self.spin_gas_base, "gas_baseline_v"),
            (self.spin_gas_warn, "gas_warn_delta_v"),
            (self.spin_gas_danger, "gas_danger_delta_v"),
            (self.spin_temp_base, "temp_baseline_c"),
            (self.spin_temp_warn, "temp_warn_c"),
            (self.spin_temp_danger, "temp_danger_c"),
            (self.spin_hum_base, "hum_baseline_pct"),
            (self.spin_hum_warn, "hum_warn_pct"),
            (self.spin_hum_danger, "hum_danger_pct"),
        )
        for spin, key in spin_settings:
            spin.valueChanged.connect(
                lambda _value, k=key, sb=spin: self._live_persist_setting(k, sb.value())
            )

        vbox.addLayout(form)

        theme_label = QLabel("UI Theme")
        theme_combo = QComboBox()
        theme_combo.addItems(["Light", "Dark", "System"])
        theme_combo.setCurrentText(self.theme_mode)
        theme_combo.currentTextChanged.connect(self._change_theme)
        form_theme = QFormLayout()
        form_theme.addRow(theme_label, theme_combo)
        vbox.addLayout(form_theme)

        apply_btn = QPushButton("Apply Baselines")
        apply_btn.setObjectName("PrimaryBtn")
        apply_btn.clicked.connect(self._apply_drawer_baselines)

        reset_btn = QPushButton("Reset to Original Defaults")
        reset_btn.setObjectName("SecondaryBtn")
        reset_btn.clicked.connect(self._reset_drawer_baselines)

        vbox.addWidget(apply_btn)
        vbox.addWidget(reset_btn)
        vbox.addStretch()

        scroll.setWidget(inner)
        drawer_layout = QVBoxLayout(drawer)
        drawer_layout.setContentsMargins(0, 0, 0, 0)
        drawer_layout.addWidget(scroll)
        return drawer

    def _drawer_target_width(self) -> int:
        avail_w = self.width() if self.width() > 0 else 1024
        return max(240, min(330, int(avail_w * 0.34)))

    @staticmethod
    def _make_spin(min_v, max_v, step, val, suffix):
        sb = QDoubleSpinBox()
        sb.setRange(min_v, max_v)
        sb.setSingleStep(step)
        sb.setValue(val)
        sb.setSuffix(suffix)
        return sb

    @staticmethod
    def _make_kpi_card(title: str, value: str, accent_hex: str):
        card = QFrame()
        card.setSizePolicy(QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Preferred)
        card.setStyleSheet(
            f"QFrame {{ background-color: #141B29; border: 1px solid #2A3447; "
            f"border-left: 4px solid {accent_hex}; border-radius: 8px; }}"
        )
        v = QVBoxLayout(card)
        v.setContentsMargins(10, 6, 10, 6)
        v.setSpacing(2)
        t_lbl = QLabel(title)
        t_lbl.setStyleSheet("color: #94A3B8; font-size: 11px; font-weight: 600; border: none;")
        v_lbl = QLabel(value)
        v_lbl.setObjectName("KpiValue")
        v_lbl.setWordWrap(True)
        v_lbl.setStyleSheet("color: #F8FAFC; font-size: 13px; font-weight: 800; border: none;")
        v.addWidget(t_lbl)
        v.addWidget(v_lbl)
        return card

    @staticmethod
    def _set_kpi_value(card: QFrame, text: str, color_hex: str = "#F8FAFC"):
        lbl = card.findChild(QLabel, "KpiValue")
        if lbl:
            lbl.setText(text)
            lbl.setStyleSheet(f"color: {color_hex}; font-size: 13px; font-weight: 800; border: none;")

    # ---------------- Navigation & Hamburger Drawer Actions ----------------
    def _switch_page(self, index: int):
        self.pages.setCurrentIndex(index)
        self.qsettings.setValue("preferences/last_view", index)
        for i, btn in enumerate(self.nav_buttons):
            btn.setProperty("active", "true" if i == index else "false")
            btn.style().unpolish(btn)
            btn.style().polish(btn)

        if index == 1:
            self._refresh_history_dates()
        elif index == 3:
            self._refresh_alerts_page()
        elif index == 4:
            now = datetime.now()
            self.export_end_date.setDate(QDate(now.year, now.month, now.day))
            self.export_end_time.setTime(QTime(now.hour, now.minute, now.second))

    def _toggle_drawer(self):
        opening = self.drawer.maximumWidth() == 0
        target_w = self._drawer_target_width()
        if hasattr(self, "drawer_animation"):
            self.drawer_animation.stop()
        self.drawer_animation = QPropertyAnimation(self.drawer, b"maximumWidth")
        self.drawer_animation.setDuration(240)
        self.drawer_animation.setStartValue(0 if opening else self.drawer.maximumWidth())
        self.drawer_animation.setEndValue(target_w if opening else 0)
        self.drawer_animation.setEasingCurve(QEasingCurve.Type.OutCubic)
        self.drawer.setVisible(True)
        if not opening:
            self.drawer_animation.finished.connect(lambda: self.drawer.setVisible(False))
        self.drawer_animation.start()

    def _apply_drawer_baselines(self):
        self.settings["gas_baseline_v"] = self.spin_gas_base.value()
        self.settings["gas_warn_delta_v"] = self.spin_gas_warn.value()
        self.settings["gas_danger_delta_v"] = self.spin_gas_danger.value()
        self.settings["temp_baseline_c"] = self.spin_temp_base.value()
        self.settings["temp_warn_c"] = self.spin_temp_warn.value()
        self.settings["temp_danger_c"] = self.spin_temp_danger.value()
        self.settings["hum_baseline_pct"] = self.spin_hum_base.value()
        self.settings["hum_warn_pct"] = self.spin_hum_warn.value()
        self.settings["hum_danger_pct"] = self.spin_hum_danger.value()
        self._persist_settings()
        self._sync_baselines_to_charts()
        self._append_terminal_log(
            f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] [CONFIG] Updated reference baselines "
            f"(Gas clean baseline = {self.settings['gas_baseline_v']:.2f} V)"
        )

    def _reset_drawer_baselines(self):
        self.settings = dict(DEFAULT_BASELINES)
        self.spin_gas_base.setValue(self.settings["gas_baseline_v"])
        self.spin_gas_warn.setValue(self.settings["gas_warn_delta_v"])
        self.spin_gas_danger.setValue(self.settings["gas_danger_delta_v"])
        self.spin_temp_base.setValue(self.settings["temp_baseline_c"])
        self.spin_temp_warn.setValue(self.settings["temp_warn_c"])
        self.spin_temp_danger.setValue(self.settings["temp_danger_c"])
        self.spin_hum_base.setValue(self.settings["hum_baseline_pct"])
        self.spin_hum_warn.setValue(self.settings["hum_warn_pct"])
        self.spin_hum_danger.setValue(self.settings["hum_danger_pct"])
        self._persist_settings()
        self._sync_baselines_to_charts()
        self._append_terminal_log(
            f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] [CONFIG] Reset baselines to factory defaults (1.13 V)"
        )

    def _persist_settings(self):
        for key, value in self.settings.items():
            self.qsettings.setValue(f"config/{key}", value)
        self.qsettings.sync()

    def _live_persist_setting(self, key: str, value: float):
        self.settings[key] = value
        self.qsettings.setValue(f"config/{key}", value)
        self.qsettings.sync()
        self._sync_baselines_to_charts()

    def _change_theme(self, mode: str):
        self.theme_mode = mode
        self.qsettings.setValue("preferences/theme", mode)
        self.qsettings.sync()
        self._apply_theme(mode)

    def _sync_baselines_to_charts(self):
        g_base = self.settings["gas_baseline_v"]
        self.chart_gas.set_thresholds(
            g_base,
            g_base + self.settings["gas_warn_delta_v"],
            g_base + self.settings["gas_danger_delta_v"],
        )
        self.chart_temp.set_thresholds(
            self.settings["temp_baseline_c"],
            self.settings["temp_warn_c"],
            self.settings["temp_danger_c"],
        )
        self.chart_hum.set_thresholds(
            self.settings["hum_baseline_pct"],
            self.settings["hum_warn_pct"],
            self.settings["hum_danger_pct"],
        )

    def _aqi_status(self, gas_v, humidity):
        rank = {"GOOD": 0, "MODERATE": 1, "POOR": 2, "UNHEALTHY": 3, "CRITICAL": 4}
        color = {
            "GOOD": "#22C55E",
            "MODERATE": "#EAB308",
            "POOR": "#F97316",
            "UNHEALTHY": "#EF4444",
            "CRITICAL": "#7F1D1D",
        }
        gas_status = None
        if gas_v is not None:
            g_base = self.settings["gas_baseline_v"]
            g_warn = g_base + self.settings["gas_warn_delta_v"]
            g_danger = g_base + self.settings["gas_danger_delta_v"]
            if gas_v < g_base + 0.15:
                gas_status = "GOOD"
            elif gas_v < g_warn:
                gas_status = "MODERATE"
            elif gas_v < g_danger:
                gas_status = "POOR"
            else:
                gas_status = "CRITICAL"

        humidity_status = None
        if humidity is not None:
            if humidity < 20.0:
                humidity_status = "POOR"
            elif humidity < 30.0 or humidity > 65.0:
                humidity_status = "MODERATE"
            else:
                humidity_status = "GOOD"
            if humidity >= self.settings["hum_warn_pct"]:
                humidity_status = "POOR"
            if humidity >= self.settings["hum_danger_pct"]:
                humidity_status = "UNHEALTHY"

        known_statuses = [status for status in (gas_status, humidity_status) if status]
        if not known_statuses:
            return "WAITING", "#A855F7", gas_status, humidity_status
        combined = max(known_statuses, key=rank.get)
        return combined, color[combined], gas_status, humidity_status

    def _update_trend_kpi(self, card, metric: str, value: float, unit: str,
                          decimals: int = 1, raw_suffix: str = ""):
        previous = self.previous_values.get(metric)
        if previous is None:
            symbol, color = "→", "#94A3B8"
        elif abs(value - previous) < 1e-9:
            symbol, color = "→", "#94A3B8"
        elif (metric == "gas" and value < previous) or (metric != "gas" and value < previous):
            symbol, color = ("↓", "#22C55E")
        else:
            symbol, color = ("↑", "#EF4444")
        formatted = f"{value:.{decimals}f}{unit}{raw_suffix} {symbol}"
        self._set_kpi_value(card, formatted, color)
        self.previous_values[metric] = value

    # ---------------- Live Telemetry & Threshold Evaluation ----------------
    def _handle_status_change(self, is_online: bool, status_text: str):
        self._set_online_state(is_online, status_text)

    def _set_online_state(self, is_online: bool, label_text: str = ""):
        self.device_online = is_online
        self.chart_gas.set_online(is_online)
        self.chart_temp.set_online(is_online)
        self.chart_hum.set_online(is_online)

        if is_online:
            self.conn_pill.setText(f"● {label_text or 'ONLINE'}")
            self.conn_pill.setStyleSheet(
                "background-color: #064E3B; color: #6EE7B7; border: 1px solid #059669; "
                "border-radius: 12px; padding: 3px 10px; font-weight: 700; font-size: 11px;"
            )
        else:
            self.conn_pill.setText(f"● {label_text or 'OFFLINE'}")
            self.conn_pill.setStyleSheet(
                "background-color: #3F1D24; color: #FCA5A5; border: 1px solid #991B1B; "
                "border-radius: 12px; padding: 3px 10px; font-weight: 700; font-size: 11px;"
            )
            self._set_kpi_value(self.kpi_gas, "OFFLINE", "#EF4444")
            self._set_kpi_value(self.kpi_temp, "OFFLINE", "#EF4444")
            self._set_kpi_value(self.kpi_hum, "OFFLINE", "#EF4444")
            self._set_kpi_value(self.kpi_air_state, "DEVICE OFFLINE", "#EF4444")

    def _handle_telemetry(self, data: dict, raw_json: str, ts_str: str):
        now_dt = datetime.now()
        if self.stale_alert_id is not None:
            self.db.close_alert_episode(self.stale_alert_id, now_dt)
            self.stale_alert_id = None
        self.last_packet_time = time.time()
        if not self.device_online:
            self._set_online_state(True, "ONLINE")

        temp = data.get("temp")
        hum = data.get("humidity")
        gas_raw = data.get("gas_raw")
        gas_v = data.get("gas_voltage")

        # 1. Persist every incoming JSON body to SQLite
        self.db.insert_telemetry(
            ts=now_dt,
            topic=TOPIC_TELEMETRY,
            raw_json=raw_json,
            temp=temp,
            humidity=hum,
            gas_raw=gas_raw,
            gas_voltage=gas_v,
        )

        # 2. Push into dynamic real-time charts (nulls safely handled as None)
        self.chart_gas.push_value(gas_v)
        self.chart_temp.push_value(temp)
        self.chart_hum.push_value(hum)
        self.alerts_seen_this_packet = set()

        # 3. Update KPI cards & evaluate thresholds
        g_base = self.settings["gas_baseline_v"]
        g_warn = g_base + self.settings["gas_warn_delta_v"]
        g_danger = g_base + self.settings["gas_danger_delta_v"]

        if gas_v is not None:
            delta_v = gas_v - g_base
            raw_txt = f" (ADC {gas_raw})" if gas_raw is not None else ""
            self._update_trend_kpi(self.kpi_gas, "gas", gas_v, " V", 2, raw_txt)

            if gas_v >= g_danger:
                self._record_threshold_event(
                    now_dt,
                    "MQ-135 Gas",
                    "DANGER",
                    gas_v,
                    g_danger,
                    "V",
                    f"Gas voltage {gas_v:.2f}V exceeded danger limit {g_danger:.2f}V (baseline {g_base:.2f}V)",
                )
            elif gas_v >= g_warn:
                self._record_threshold_event(
                    now_dt,
                    "MQ-135 Gas",
                    "WARNING",
                    gas_v,
                    g_warn,
                    "V",
                    f"Gas voltage {gas_v:.2f}V exceeded warning limit {g_warn:.2f}V (baseline {g_base:.2f}V)",
                )
        else:
            self._set_kpi_value(self.kpi_gas, "NULL / SENSOR N/A", "#F59E0B")

        if temp is not None:
            self._update_trend_kpi(self.kpi_temp, "temp", temp, " °C", 1)
            if temp >= self.settings["temp_danger_c"]:
                self._record_threshold_event(
                    now_dt,
                    "DHT22 Temp",
                    "DANGER",
                    temp,
                    self.settings["temp_danger_c"],
                    "°C",
                    f"Temperature {temp:.1f}°C exceeded danger limit {self.settings['temp_danger_c']:.1f}°C",
                )
            elif temp >= self.settings["temp_warn_c"]:
                self._record_threshold_event(
                    now_dt,
                    "DHT22 Temp",
                    "WARNING",
                    temp,
                    self.settings["temp_warn_c"],
                    "°C",
                    f"Temperature {temp:.1f}°C exceeded warning limit {self.settings['temp_warn_c']:.1f}°C",
                )
        else:
            self._set_kpi_value(self.kpi_temp, "NULL / SENSOR N/A", "#F59E0B")

        if hum is not None:
            self._update_trend_kpi(self.kpi_hum, "humidity", hum, " %", 1)
            if hum >= self.settings["hum_danger_pct"]:
                self._record_threshold_event(
                    now_dt,
                    "DHT22 Humidity",
                    "DANGER",
                    hum,
                    self.settings["hum_danger_pct"],
                    "%",
                    f"Humidity {hum:.1f}% exceeded danger limit {self.settings['hum_danger_pct']:.1f}%",
                )
            elif hum >= self.settings["hum_warn_pct"]:
                self._record_threshold_event(
                    now_dt,
                    "DHT22 Humidity",
                    "WARNING",
                    hum,
                    self.settings["hum_warn_pct"],
                    "%",
                    f"Humidity {hum:.1f}% exceeded warning limit {self.settings['hum_warn_pct']:.1f}%",
                )
        else:
            self._set_kpi_value(self.kpi_hum, "NULL / SENSOR N/A", "#F59E0B")

        aqi_status, aqi_color, gas_status, humidity_status = self._aqi_status(gas_v, hum)
        self._set_kpi_value(
            self.kpi_air_state,
            f"{aqi_status} (Gas {gas_status or 'N/A'} / RH {humidity_status or 'N/A'})",
            aqi_color,
        )
        if aqi_status in ("POOR", "UNHEALTHY", "CRITICAL"):
            severity = "DANGER" if aqi_status in ("UNHEALTHY", "CRITICAL") else "WARNING"
            event_value = gas_v if gas_v is not None else hum
            event_unit = "V" if gas_v is not None else "% RH"
            threshold = 2.0 if gas_v is not None else self.settings["hum_warn_pct"]
            self._record_threshold_event(
                now_dt, "Air Quality", severity, event_value, threshold, event_unit,
                f"Combined air quality {aqi_status}: gas {gas_status or 'N/A'}, "
                f"humidity {humidity_status or 'N/A'} ({hum if hum is not None else 'N/A'}% RH)",
            )

        for metric, value in (("temp", temp), ("humidity", hum), ("gas", gas_v)):
            if value is not None:
                self.last_sensor_values[metric] = value
        self._finish_alert_cycle(now_dt)
        self._evaluate_incident(now_dt)

    def _evaluate_stale_sensor(self, ts: datetime):
        stale_seconds = float(self.qsettings.value("sensor/stale_seconds", 15.0))
        if (
            self.last_packet_time > 0
            and time.time() - self.last_packet_time > stale_seconds
            and self.stale_alert_id is None
        ):
            self.stale_alert_id = self.db.insert_alert(
                ts, "Telemetry Sensor", "WARNING", stale_seconds, stale_seconds, "s",
                "Sensor STALE: no telemetry received", active=True,
            )
            self._append_terminal_log(
                f"[{ts.strftime('%Y-%m-%d %H:%M:%S')}] [WARNING] "
                "Telemetry Sensor: Stale data detected"
            )
            if self.pages.currentIndex() == 3:
                self._refresh_alerts_page()

    def _evaluate_incident(self, ts: datetime):
        participants = {}
        temp = self.last_sensor_values["temp"]
        hum = self.last_sensor_values["humidity"]
        gas = self.last_sensor_values["gas"]
        if temp is not None:
            if temp >= self.settings["temp_danger_c"]:
                participants["Temperature"] = "Danger"
            elif temp >= self.settings["temp_warn_c"]:
                participants["Temperature"] = "Warning"
        if hum is not None:
            if hum >= self.settings["hum_danger_pct"]:
                participants["Humidity"] = "Danger"
            elif hum >= self.settings["hum_warn_pct"]:
                participants["Humidity"] = "Warning"
        if gas is not None:
            if gas >= self.settings["gas_baseline_v"] + self.settings["gas_danger_delta_v"]:
                participants["Gas"] = "Danger"
            elif gas >= self.settings["gas_baseline_v"] + self.settings["gas_warn_delta_v"]:
                participants["Gas"] = "Warning"

        now = time.time()
        if participants:
            signature = tuple(sorted(participants.items()))
            if not self.active_incident or self.active_incident[0] != signature:
                severity = "Danger" if "Danger" in participants.values() else "Warning"
                description = "Environmental Incident: " + "; ".join(
                    f"{sensor}: {status}" for sensor, status in sorted(participants.items())
                )
                if now - self.last_incident_logged >= 5.0:
                    self.db.insert_incident(ts, severity, list(participants), description)
                    self.last_incident_logged = now
                    self._append_terminal_log(
                        f"[{ts.strftime('%Y-%m-%d %H:%M:%S')}] [INCIDENT] {description}"
                    )
                self.active_incident = (signature, ts)
        else:
            if self.active_incident is not None:
                self.db.close_latest_incident(ts)
            self.active_incident = None

    def _record_threshold_event(
        self,
        ts: datetime,
        sensor: str,
        severity: str,
        value: float,
        threshold: float,
        unit: str,
        message: str,
    ):
        self.alerts_seen_this_packet.add(sensor)
        severity_rank = {"WARNING": 1, "DANGER": 2}
        if sensor in self.cleared_active_warning_sensors:
            if severity_rank[severity] <= severity_rank["WARNING"]:
                return
            self.cleared_active_warning_sensors.discard(sensor)
        active = self.active_alert_episodes.get(sensor)
        if active is None:
            alert_id = self.db.insert_alert(
                ts, sensor, severity, value, threshold, unit, message, active=True
            )
            self.active_alert_episodes[sensor] = {
                "id": alert_id,
                "severity": severity,
                "threshold": threshold,
                "unit": unit,
            }
            self._append_terminal_log(
                f"[{ts.strftime('%Y-%m-%d %H:%M:%S')}] [{severity}] {sensor}: {message}"
            )
        else:
            effective_severity = max(
                (active["severity"], severity), key=severity_rank.get
            )
            if severity_rank[severity] > severity_rank[active["severity"]]:
                active["severity"] = severity
                active["threshold"] = threshold
                active["unit"] = unit
                self._append_terminal_log(
                    f"[{ts.strftime('%Y-%m-%d %H:%M:%S')}] [{severity}] "
                    f"{sensor}: breach severity increased"
                )
            self.db.update_alert_episode(
                active["id"], ts, effective_severity, value, active["threshold"],
                active["unit"], message,
            )

        if self.pages.currentIndex() == 3:
            self._refresh_alerts_page()

    def _finish_alert_cycle(self, ts: datetime):
        closed = False
        for sensor in tuple(self.cleared_active_warning_sensors):
            if sensor not in self.alerts_seen_this_packet:
                self.cleared_active_warning_sensors.remove(sensor)
        for sensor, episode in tuple(self.active_alert_episodes.items()):
            if sensor not in self.alerts_seen_this_packet:
                self.db.close_alert_episode(episode["id"], ts)
                del self.active_alert_episodes[sensor]
                closed = True
        if closed and self.pages.currentIndex() == 3:
            self._refresh_alerts_page()

    def _on_watchdog_tick(self):
        self._evaluate_stale_sensor(datetime.now())
        if self.device_online and (time.time() - self.last_packet_time > OFFLINE_TIMEOUT_SEC):
            self._set_online_state(False, "OFFLINE (Timeout)")
            self.chart_gas.push_value(None)
            self.chart_temp.push_value(None)
            self.chart_hum.push_value(None)

    def _set_history_zoom(self, factor: float):
        charts = (self.hist_gas_chart, self.hist_temp_bar, self.hist_hum_chart)
        for chart in charts:
            span = max(0.5, chart.view_end - chart.view_start)
            new_span = max(0.5, min(24.0, span * factor))
            center = (chart.view_start + chart.view_end) / 2.0
            chart.view_start = max(0.0, center - new_span / 2.0)
            chart.view_end = min(24.0, chart.view_start + new_span)
            if chart.view_end == 24.0:
                chart.view_start = max(0.0, 24.0 - new_span)
            chart.update()
        self._update_range_label()

    def _reset_history_zoom(self):
        for chart in (self.hist_gas_chart, self.hist_temp_bar, self.hist_hum_chart):
            chart.reset_zoom()
        self._update_range_label()

    def _update_range_label(self):
        def fmt_hr(hr_f: float) -> str:
            total_mins = int(round(hr_f * 60))
            hrs, mins = divmod(min(24 * 60, max(0, total_mins)), 60)
            return "24:00" if hrs == 24 else f"{hrs:02d}:{mins:02d}"

        self.range_lbl.setText(
            f"Viewing: {fmt_hr(self.hist_gas_chart.view_start)} → {fmt_hr(self.hist_gas_chart.view_end)}"
        )

    # ---------------- Page 2 & Page 4 SQLite Refresh Helpers ----------------
    def _refresh_history_dates(self):
        dates = self.db.get_available_dates()
        current = self.date_edit.date().toString("yyyy-MM-dd")
        selected = current if current in dates else (dates[0] if dates else QDate.currentDate().toString("yyyy-MM-dd"))
        self.date_edit.blockSignals(True)
        self.date_edit.setDate(QDate.fromString(selected, "yyyy-MM-dd"))
        self.date_edit.blockSignals(False)
        self._load_selected_date_charts(selected)

    def _load_selected_date_charts(self, date_str: str):
        if not date_str:
            return
        hourly = self.db.get_hourly_aggregates(date_str)
        gas_vals = [hourly[h]["avg_gas_v"] for h in range(24)]
        temp_vals = [hourly[h]["avg_temp"] for h in range(24)]
        hum_vals = [hourly[h]["avg_hum"] for h in range(24)]
        total_samples = sum(hourly[h]["count"] for h in range(24))

        rows = self.db.get_telemetry_for_date(date_str)
        gas_points = []
        temp_points = []
        hum_points = []
        for row in rows:
            ts_str = row["ts_iso"]
            try:
                dt = datetime.strptime(ts_str, "%Y-%m-%d %H:%M:%S")
                hr_float = dt.hour + dt.minute / 60.0 + dt.second / 3600.0
                time_lbl = dt.strftime("%H:%M:%S")
            except ValueError:
                continue
            if row["gas_voltage"] is not None:
                gas_points.append((hr_float, float(row["gas_voltage"]), time_lbl))
            if row["temp"] is not None:
                temp_points.append((hr_float, float(row["temp"]), time_lbl))
            if row["humidity"] is not None:
                hum_points.append((hr_float, float(row["humidity"]), time_lbl))

        self.hist_gas_chart.set_hourly_values(gas_vals)
        self.hist_temp_bar.set_hourly_values(temp_vals)
        self.hist_hum_chart.set_hourly_values(hum_vals)
        self.hist_gas_chart.set_series_points(gas_points)
        self.hist_temp_bar.set_series_points(temp_points)
        self.hist_hum_chart.set_series_points(hum_points)

        self.hist_summary_lbl.setText(
            f"Date: {date_str}  |  Total stored JSON packets: {total_samples}"
        )
        telemetry, alerts = self.db.get_statistics(date_str)
        def fmt(row, prefix):
            avg = row[f"{prefix}_avg"]
            mn = row[f"{prefix}_min"]
            mx = row[f"{prefix}_max"]
            if avg is None:
                return "Avg -- | Min -- | Max --"
            return f"Avg {avg:.2f} | Min {mn:.2f} | Max {mx:.2f}"
        self._set_kpi_value(self.stats_temp, fmt(telemetry, "temp").replace(" | ", "°C | ") + "°C", "#F97316")
        self._set_kpi_value(self.stats_hum, fmt(telemetry, "hum").replace(" | ", "% | ") + "%", "#10B981")
        self._set_kpi_value(self.stats_gas, fmt(telemetry, "gas").replace(" | ", "V | ") + "V", "#38BDF8")
        total = alerts["total"] if alerts and alerts["total"] is not None else 0
        warnings = alerts["warnings"] if alerts and alerts["warnings"] is not None else 0
        dangers = alerts["dangers"] if alerts and alerts["dangers"] is not None else 0
        self._set_kpi_value(self.stats_alerts,
                            f"Total {total} | Warning {warnings} | Danger {dangers}",
                            "#EF4444")

    def _selected_export_interval(self):
        start = datetime.strptime(
            f"{self.export_start_date.date().toString('yyyy-MM-dd')} "
            f"{self.export_start_time.time().toString('HH:mm:ss')}",
            "%Y-%m-%d %H:%M:%S",
        )
        end = datetime.strptime(
            f"{self.export_end_date.date().toString('yyyy-MM-dd')} "
            f"{self.export_end_time.time().toString('HH:mm:ss')}",
            "%Y-%m-%d %H:%M:%S",
        )
        if start >= end:
            QMessageBox.warning(
                self, "Invalid timeline",
                "The start date and time must be earlier than the end date and time.",
            )
            return None
        return start, end

    @staticmethod
    def _ensure_pdf_suffix(path: str):
        return path if path.lower().endswith(".pdf") else f"{path}.pdf"

    def _export_raw_logs_pdf(self):
        interval = self._selected_export_interval()
        if interval is None:
            return
        start, end = interval
        rows = self.db.get_telemetry_range(
            start.strftime("%Y-%m-%d %H:%M:%S"),
            end.strftime("%Y-%m-%d %H:%M:%S"),
        )
        if not rows:
            QMessageBox.information(self, "No telemetry", "No raw telemetry logs were found in this timeline.")
            return
        path, _ = QFileDialog.getSaveFileName(
            self, "Export raw telemetry logs", "air_quality_raw_logs.pdf", "PDF files (*.pdf)"
        )
        if not path:
            return
        path = self._ensure_pdf_suffix(path)
        try:
            writer = QPdfWriter(path)
            writer.setResolution(96)
            writer.setPageSize(QPageSize(QPageSize.PageSizeId.A4))
            writer.setPageOrientation(QPageLayout.Orientation.Portrait)
            painter = QPainter(writer)
            if not painter.isActive():
                raise OSError("Could not initialize the PDF painter.")
            page_width = writer.width()
            page_height = writer.height()
            margin = 42
            text_width = page_width - 2 * margin
            title_font = QFont("Sans Serif", 15, QFont.Weight.Bold)
            body_font = QFont("Sans Serif", 9)

            def draw_header(page_number):
                painter.setFont(title_font)
                painter.setPen(QColor("#0F172A"))
                painter.drawText(margin, 36, "Air Quality Telemetry - Raw Logs")
                painter.setFont(body_font)
                painter.drawText(
                    margin, 56,
                    f"Timeline: {start:%Y-%m-%d %H:%M:%S} to {end:%Y-%m-%d %H:%M:%S}  |  "
                    f"Records: {len(rows)}  |  Page {page_number}",
                )
                painter.setPen(QColor("#94A3B8"))
                painter.drawLine(margin, 66, page_width - margin, 66)
                painter.setPen(QColor("#0F172A"))
                return 82

            page_number = 1
            y = draw_header(page_number)
            painter.setFont(body_font)
            body_metrics = painter.fontMetrics()
            flags = Qt.TextFlag.TextWordWrap
            for record in rows:
                text = (
                    f"#{record['id']}  {record['ts_iso']}  [{record['topic']}]\n"
                    f"{record['raw_json']}"
                )
                bounds = body_metrics.boundingRect(
                    QRect(margin, 0, text_width, page_height),
                    flags,
                    text,
                )
                height = max(36, bounds.height() + 10)
                if y + height > page_height - margin:
                    writer.newPage()
                    page_number += 1
                    y = draw_header(page_number)
                    painter.setFont(body_font)
                painter.drawText(
                    QRect(margin, y, text_width, height),
                    flags,
                    text,
                )
                y += height + 5
                painter.setPen(QColor("#CBD5E1"))
                painter.drawLine(margin, y - 2, page_width - margin, y - 2)
                painter.setPen(QColor("#0F172A"))
            painter.end()
        except (OSError, RuntimeError, ValueError) as exc:
            QMessageBox.critical(self, "PDF export failed", str(exc))
            return
        QMessageBox.information(self, "Export complete", f"Raw logs exported to:\n{path}")

    @staticmethod
    def _draw_pdf_series(painter, rect, title, unit, rows, key, color, start, end):
        painter.save()
        painter.setClipRect(rect)
        painter.setPen(QColor("#0F172A"))
        painter.setFont(QFont("Sans Serif", 11, QFont.Weight.Bold))
        painter.drawText(QRectF(rect.left(), rect.top(), rect.width(), 22),
                         Qt.AlignmentFlag.AlignLeft | Qt.AlignmentFlag.AlignVCenter, title)
        plot = QRectF(rect.left() + 58, rect.top() + 28,
                      rect.width() - 72, rect.height() - 62)
        painter.setPen(QPen(QColor("#CBD5E1"), 1))
        painter.drawRect(plot)
        valid = []
        for row in rows:
            value = row[key]
            if value is not None:
                timestamp = datetime.strptime(row["ts_iso"], "%Y-%m-%d %H:%M:%S")
                valid.append((timestamp, float(value)))
        if not valid:
            painter.setPen(QColor("#64748B"))
            painter.setFont(QFont("Sans Serif", 10))
            painter.drawText(plot, Qt.AlignmentFlag.AlignCenter, "No values available")
            painter.restore()
            return

        low = min(value for _, value in valid)
        high = max(value for _, value in valid)
        if math.isclose(low, high):
            padding = max(abs(low) * 0.05, 0.5)
        else:
            padding = (high - low) * 0.12
        low -= padding
        high += padding
        duration = max((end - start).total_seconds(), 1.0)
        for tick in range(5):
            fraction = tick / 4
            y = plot.bottom() - fraction * plot.height()
            value = low + fraction * (high - low)
            painter.setPen(QPen(QColor("#E2E8F0"), 1))
            painter.drawLine(QPointF(plot.left(), y), QPointF(plot.right(), y))
            painter.setPen(QColor("#475569"))
            painter.setFont(QFont("Sans Serif", 8))
            painter.drawText(QRectF(rect.left(), y - 9, 52, 18),
                             Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter,
                             f"{value:.2f}{unit}")

        path = QPainterPath()
        for idx, (timestamp, value) in enumerate(valid):
            x = plot.left() + (timestamp - start).total_seconds() / duration * plot.width()
            y = plot.bottom() - (value - low) / (high - low) * plot.height()
            if idx == 0:
                path.moveTo(x, y)
            else:
                path.lineTo(x, y)
        painter.setPen(QPen(QColor(color), 1.8))
        painter.drawPath(path)
        for timestamp, value in (valid[0], valid[-1]):
            x = plot.left() + (timestamp - start).total_seconds() / duration * plot.width()
            y = plot.bottom() - (value - low) / (high - low) * plot.height()
            painter.setBrush(QColor(color))
            painter.drawEllipse(QPointF(x, y), 3.2, 3.2)
        painter.setPen(QColor("#475569"))
        painter.setFont(QFont("Sans Serif", 8))
        painter.drawText(QRectF(plot.left(), plot.bottom() + 4, 150, 16),
                         Qt.AlignmentFlag.AlignLeft | Qt.AlignmentFlag.AlignVCenter,
                         start.strftime("%Y-%m-%d %H:%M:%S"))
        painter.drawText(QRectF(plot.right() - 150, plot.bottom() + 4, 150, 16),
                         Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter,
                         end.strftime("%Y-%m-%d %H:%M:%S"))
        painter.restore()

    def _export_graphs_pdf(self):
        interval = self._selected_export_interval()
        if interval is None:
            return
        start, end = interval
        rows = self.db.get_telemetry_range(
            start.strftime("%Y-%m-%d %H:%M:%S"),
            end.strftime("%Y-%m-%d %H:%M:%S"),
        )
        if not rows:
            QMessageBox.information(self, "No telemetry", "No graph data was found in this timeline.")
            return
        path, _ = QFileDialog.getSaveFileName(
            self, "Export timeline graphs", "air_quality_graphs.pdf", "PDF files (*.pdf)"
        )
        if not path:
            return
        path = self._ensure_pdf_suffix(path)
        try:
            writer = QPdfWriter(path)
            writer.setResolution(96)
            writer.setPageSize(QPageSize(QPageSize.PageSizeId.A4))
            writer.setPageOrientation(QPageLayout.Orientation.Landscape)
            painter = QPainter(writer)
            if not painter.isActive():
                raise OSError("Could not initialize the PDF painter.")
            width, height = writer.width(), writer.height()
            margin = 34
            painter.setPen(QColor("#0F172A"))
            painter.setFont(QFont("Sans Serif", 15, QFont.Weight.Bold))
            painter.drawText(margin, 28, "Air Quality Telemetry - Timeline Graphs")
            painter.setFont(QFont("Sans Serif", 9))
            painter.drawText(
                margin, 46,
                f"{start:%Y-%m-%d %H:%M:%S} to {end:%Y-%m-%d %H:%M:%S}  |  "
                f"{len(rows)} telemetry samples",
            )
            top = 58
            gap = 12
            panel_height = (height - top - margin - 2 * gap) / 3
            panels = (
                ("Temperature", "°C", "temp", "#F97316"),
                ("Humidity", "%", "humidity", "#10B981"),
                ("Gas Voltage", " V", "gas_voltage", "#0284C7"),
            )
            for index, (title, unit, key, color) in enumerate(panels):
                panel = QRectF(margin, top + index * (panel_height + gap),
                               width - 2 * margin, panel_height)
                self._draw_pdf_series(painter, panel, title, unit, rows, key, color, start, end)
            painter.end()
        except (OSError, RuntimeError, ValueError) as exc:
            QMessageBox.critical(self, "PDF export failed", str(exc))
            return
        QMessageBox.information(self, "Export complete", f"Timeline graphs exported to:\n{path}")

    def _export_all_alerts_pdf(self):
        summary_rows, alert_rows = self.db.get_alerts_and_summary(limit=None)
        path, _ = QFileDialog.getSaveFileName(
            self, "Export all threshold alerts", "air_quality_threshold_alerts.pdf",
            "PDF files (*.pdf)",
        )
        if not path:
            return
        path = self._ensure_pdf_suffix(path)
        warning_count = sum(
            int(row["cnt"]) for row in summary_rows if row["severity"] == "WARNING"
        )
        danger_count = sum(
            int(row["cnt"]) for row in summary_rows if row["severity"] == "DANGER"
        )
        sensor_counts = {}
        for row in summary_rows:
            sensor_counts[row["sensor"]] = sensor_counts.get(row["sensor"], 0) + int(row["cnt"])
        sensor_summary = ", ".join(
            f"{sensor}: {count}" for sensor, count in sorted(sensor_counts.items())
        ) or "No recorded alerts"

        try:
            writer = QPdfWriter(path)
            writer.setResolution(96)
            writer.setPageSize(QPageSize(QPageSize.PageSizeId.A4))
            writer.setPageOrientation(QPageLayout.Orientation.Portrait)
            painter = QPainter(writer)
            if not painter.isActive():
                raise OSError("Could not initialize the PDF painter.")
            page_width, page_height = writer.width(), writer.height()
            margin = 42
            text_width = page_width - 2 * margin
            title_font = QFont("Sans Serif", 15, QFont.Weight.Bold)
            summary_font = QFont("Sans Serif", 9)
            body_font = QFont("Sans Serif", 9)

            def draw_header(page_number, first_page):
                painter.setPen(QColor("#0F172A"))
                painter.setFont(title_font)
                painter.drawText(margin, 36, "Air Quality - Threshold Breach Episodes")
                painter.setFont(summary_font)
                if first_page:
                    summary_lines = [
                        f"Total breach episodes: {len(alert_rows)}  |  Warnings: {warning_count}  |  Dangers: {danger_count}",
                        f"By sensor: {sensor_summary}",
                        f"Repeated legacy records within {ALERT_EPISODE_GAP_SEC}s are grouped into one episode. "
                        "Sample count shows readings in each episode.",
                    ]
                else:
                    summary_lines = [f"Continued report  |  Page {page_number}"]
                y = 57
                for line in summary_lines:
                    painter.drawText(QRect(margin, y, text_width, 28),
                                     Qt.TextFlag.TextWordWrap, line)
                    y += 24
                painter.setPen(QColor("#94A3B8"))
                painter.drawLine(margin, y, page_width - margin, y)
                painter.setPen(QColor("#0F172A"))
                return y + 14

            page_number = 1
            y = draw_header(page_number, True)
            painter.setFont(body_font)
            metrics = painter.fontMetrics()
            for record in alert_rows:
                end_ts = record["end_ts"] or record["ts_iso"]
                text = (
                    f"#{record['id']}  {record['sensor']}  |  {record['severity']}  |  "
                    f"{record['ts_iso']} to {end_ts}  |  Samples: {record['sample_count']}\n"
                    f"Value: {record['value']:.2f} {record['unit']}  |  "
                    f"Threshold: {record['threshold']:.2f} {record['unit']}\n"
                    f"{record['message']}"
                )
                bounds = metrics.boundingRect(
                    QRect(margin, 0, text_width, page_height),
                    Qt.TextFlag.TextWordWrap,
                    text,
                )
                block_height = max(48, bounds.height() + 10)
                if y + block_height > page_height - margin:
                    writer.newPage()
                    page_number += 1
                    y = draw_header(page_number, False)
                    painter.setFont(body_font)
                painter.setPen(
                    QColor("#EF4444") if record["severity"] == "DANGER"
                    else QColor("#B45309")
                )
                painter.drawText(
                    QRect(margin, y, text_width, block_height),
                    Qt.TextFlag.TextWordWrap,
                    text,
                )
                y += block_height + 6
                painter.setPen(QColor("#CBD5E1"))
                painter.drawLine(margin, y - 3, page_width - margin, y - 3)
                y += 4
            painter.end()
        except (OSError, RuntimeError, ValueError) as exc:
            QMessageBox.critical(self, "PDF export failed", str(exc))
            return
        QMessageBox.information(
            self, "Export complete", f"All threshold alerts exported to:\n{path}"
        )

    def _refresh_alerts_page(self):
        summary_rows, alert_rows = self.db.get_alerts_and_summary(limit=None)

        total_warn = 0
        total_danger = 0
        sensor_counts = {}

        for r in summary_rows:
            sev = r["severity"]
            cnt = int(r["cnt"])
            if sev == "WARNING":
                total_warn += cnt
            elif sev == "DANGER":
                total_danger += cnt
            sensor_counts[r["sensor"]] = sensor_counts.get(r["sensor"], 0) + cnt

        self._set_kpi_value(self.sum_total_card, str(total_warn + total_danger), "#38BDF8")
        self._set_kpi_value(self.sum_warn_card, str(total_warn), "#F59E0B")
        self._set_kpi_value(self.sum_danger_card, str(total_danger), "#EF4444")
        self._set_kpi_value(
            self.sum_breakdown_card,
            " | ".join(f"{sensor}: {count}" for sensor, count in sorted(sensor_counts.items())),
            "#E2E8F0",
        )

        self.alerts_table.setRowCount(len(alert_rows))
        for row_idx, r in enumerate(alert_rows):
            sev = r["severity"]
            sev_color = QColor("#EF4444") if sev == "DANGER" else QColor("#F59E0B")

            end_ts = r["end_ts"]
            interval = r["ts_iso"] if end_ts == r["ts_iso"] else f"{r['ts_iso']} → {end_ts}"
            items = [
                QTableWidgetItem(r["ts_iso"]),
                QTableWidgetItem(r["sensor"]),
                QTableWidgetItem(sev),
                QTableWidgetItem(f"{r['value']:.2f} {r['unit']}"),
                QTableWidgetItem(f"{r['threshold']:.2f} {r['unit']}"),
                QTableWidgetItem(str(r["sample_count"])),
                QTableWidgetItem(f"{interval} | {r['message']}"),
            ]
            items[2].setForeground(sev_color)
            font = items[2].font()
            font.setBold(True)
            items[2].setFont(font)

            for col_idx, item in enumerate(items):
                self.alerts_table.setItem(row_idx, col_idx, item)
        self.alerts_table.resizeColumnsToContents()

    def _clear_warning_alerts(self):
        answer = QMessageBox.question(
            self,
            "Clear warning alerts",
            "Delete all WARNING breach episodes? DANGER episodes will be kept.",
            QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No,
            QMessageBox.StandardButton.No,
        )
        if answer != QMessageBox.StandardButton.Yes:
            return
        active_warnings = [
            sensor for sensor, episode in self.active_alert_episodes.items()
            if episode["severity"] == "WARNING"
        ]
        deleted = self.db.clear_warning_alerts()
        for sensor in active_warnings:
            self.active_alert_episodes.pop(sensor, None)
            self.cleared_active_warning_sensors.add(sensor)
        self._refresh_alerts_page()
        QMessageBox.information(
            self, "Warnings cleared", f"Deleted {deleted} warning breach episode(s)."
        )

    def _append_terminal_log(self, line: str):
        self.terminal_box.appendPlainText(line)

    def closeEvent(self, event):
        self.watchdog_timer.stop()
        self.mqtt.stop()
        event.accept()


if __name__ == "__main__":
    QGuiApplication.setHighDpiScaleFactorRoundingPolicy(
        Qt.HighDpiScaleFactorRoundingPolicy.PassThrough
    )
    app = QApplication(sys.argv)
    window = AirMonitorApp()
    window.show()
    sys.exit(app.exec())