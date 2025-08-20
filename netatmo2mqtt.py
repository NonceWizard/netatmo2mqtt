#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Netatmo → MQTT Publisher (24×7, robust OAuth, atomic token persistence)
======================================================================
Continuously retrieves data from **Netatmo** weather stations using
`lnetatmo` and publishes JSON payloads to structured **MQTT** topics.

Topic schema
------------
    netatmo/<station_name>/<module_name>/<sensor_key>

Example messages
----------------
    netatmo/LivingRoom/Indoor/Temperature  {"value": 22.8}
    netatmo/Backyard/Outdoor/When          {"value": "2025-03-23 13:33:07"}

Key features
------------
- **credentials are read from `credentials.json`.
- **Atomic refresh token rotation**: if Netatmo rotates the refresh token,
  it is persisted back to `credentials.json` safely (temp file + replace).
- **Self‑healing loop**: reconnects to MQTT and re‑authenticates to Netatmo
  with jittered backoff after errors.
- **Version‑agnostic `paho-mqtt`**: supports v1 and v2 callback APIs.
- **Observability**: structured logging + a service status heartbeat topic.
- **Production niceties**: graceful shutdown (SIGTERM/SIGINT), optional
  MQTT auth/TLS, QoS/retain and LWT configuration via CLI/env.

Quick start
-----------
1) Install:
    python3 -m venv .venv && source .venv/bin/activate
    pip install lnetatmo paho-mqtt

2) Create `credentials.json` (same folder as this script):
    {
      "CLIENT_ID": "na-...",
      "CLIENT_SECRET": "...",
      "REFRESH_TOKEN": "..."
    }

3) Run:
    python netatmo2mqtt.py --log-level INFO

CLI / Environment
-----------------
All CLI flags can be supplied via environment variables as well.
For an option named `--mqtt-broker`, the corresponding env var is
`MQTT_BROKER`. See `--help` for the full list.

Security
--------
Keep `credentials.json` readable only by the service user (e.g. 600).
If enabling TLS, prefer CA-based verification and client certs when possible.

License
-------
UNLICENSE (see repository LICENSE).
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import random
import signal
import tempfile
import time
import traceback
from dataclasses import dataclass
from pathlib import Path
from threading import Event
from typing import Any, Dict, Optional, Tuple

# Best-effort POSIX file locking; it's okay if unavailable (e.g., on Windows)
try:
    import fcntl  # type: ignore
except Exception:  # pragma: no cover
    fcntl = None  # type: ignore

from lnetatmo import ClientAuth, WeatherStationData
import paho.mqtt.client as mqtt

# ======================================================================================
# Configuration model
# ======================================================================================

DEFAULT_CREDENTIALS_FILE = "credentials.json"   # JSON with {CLIENT_ID, CLIENT_SECRET, REFRESH_TOKEN}
DEFAULT_MQTT_BROKER = "127.0.0.1"
DEFAULT_MQTT_PORT = 1883
DEFAULT_TOPIC_BASE = "netatmo"
DEFAULT_SERVICE_TOPIC = "netatmo_service_status"
DEFAULT_UPDATE_INTERVAL = 120  # seconds

def env_or_default(key: str, default: Optional[str]) -> Optional[str]:
    val = os.getenv(key)
    return val if val not in (None, "") else default

@dataclass
class Settings:
    credentials_file: str = env_or_default("CREDENTIALS_FILE", DEFAULT_CREDENTIALS_FILE) or DEFAULT_CREDENTIALS_FILE
    mqtt_broker: str = env_or_default("MQTT_BROKER", DEFAULT_MQTT_BROKER) or DEFAULT_MQTT_BROKER
    mqtt_port: int = int(env_or_default("MQTT_PORT", str(DEFAULT_MQTT_PORT)) or DEFAULT_MQTT_PORT)
    mqtt_username: Optional[str] = env_or_default("MQTT_USERNAME", None)
    mqtt_password: Optional[str] = env_or_default("MQTT_PASSWORD", None)
    mqtt_tls_ca: Optional[str] = env_or_default("MQTT_TLS_CA", None)
    mqtt_tls_cert: Optional[str] = env_or_default("MQTT_TLS_CERT", None)
    mqtt_tls_key: Optional[str] = env_or_default("MQTT_TLS_KEY", None)
    topic_base: str = env_or_default("MQTT_TOPIC_BASE", DEFAULT_TOPIC_BASE) or DEFAULT_TOPIC_BASE
    service_status_topic: str = env_or_default("SERVICE_STATUS_TOPIC", DEFAULT_SERVICE_TOPIC) or DEFAULT_SERVICE_TOPIC
    update_interval: int = int(env_or_default("UPDATE_INTERVAL", str(DEFAULT_UPDATE_INTERVAL)) or DEFAULT_UPDATE_INTERVAL)
    qos: int = int(env_or_default("MQTT_QOS", "0") or "0")
    retain: bool = (env_or_default("MQTT_RETAIN", "false") or "false").lower() in ("1", "true", "yes", "on")
    # LWT (optional)
    lwt_topic: Optional[str] = env_or_default("MQTT_LWT_TOPIC", None)
    lwt_payload: Optional[str] = env_or_default("MQTT_LWT_PAYLOAD", None)
    lwt_qos: int = int(env_or_default("MQTT_LWT_QOS", "0") or "0")
    lwt_retain: bool = (env_or_default("MQTT_LWT_RETAIN", "false") or "false").lower() in ("1", "true", "yes", "on")
    # Logging
    log_level: str = env_or_default("LOG_LEVEL", "INFO") or "INFO"

# ======================================================================================
# Token management (atomic read/write + best-effort locking)
# ======================================================================================

class TokenManager:
    """
    Loads and atomically updates Netatmo credentials stored as JSON.

    Expected JSON schema:
        {
          "CLIENT_ID": "...",
          "CLIENT_SECRET": "...",
          "REFRESH_TOKEN": "..."
        }
    """
    def __init__(self, path: str):
        self.path = path

    def _lock_fp(self, fp) -> None:
        if fcntl:
            try:
                fcntl.flock(fp.fileno(), fcntl.LOCK_EX)
            except Exception:
                # Locking is best-effort only; continue if unsupported
                pass

    def load(self) -> Dict[str, str]:
        with open(self.path, "r", encoding="utf-8") as f:
            self._lock_fp(f)
            creds = json.load(f)
        required = ("CLIENT_ID", "CLIENT_SECRET", "REFRESH_TOKEN")
        if not all(k in creds for k in required):
            raise ValueError("credentials.json must contain CLIENT_ID, CLIENT_SECRET, REFRESH_TOKEN.")
        return creds

    def save(self, creds: Dict[str, str]) -> None:
        """
        Write to a temp file and atomically replace the destination file to prevent
        partial writes in case of crashes.
        """
        dir_ = os.path.dirname(os.path.abspath(self.path)) or "."
        fd, tmp = tempfile.mkstemp(prefix=".creds.", dir=dir_)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                self._lock_fp(f)
                json.dump(creds, f, indent=2, ensure_ascii=False)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, self.path)  # atomic on POSIX
        finally:
            try:
                if os.path.exists(tmp):
                    os.remove(tmp)
            except Exception:
                pass

# ======================================================================================
# MQTT utilities
# ======================================================================================

def build_mqtt_client() -> mqtt.Client:
    """
    Construct a `paho-mqtt` client compatible with both v1 and v2 callback APIs.
    Sets a minimal on_connect handler to log connection results.
    """
    client: mqtt.Client
    cb_enum = getattr(mqtt, "CallbackAPIVersion", None)
    if cb_enum is not None:
        # paho-mqtt >= 2.0
        v2 = getattr(cb_enum, "VERSION2", None) or getattr(cb_enum, "V2", None)
        client = mqtt.Client(callback_api_version=v2) if v2 is not None else mqtt.Client()
    else:
        # paho-mqtt < 2.0
        client = mqtt.Client()

    def on_connect(client: mqtt.Client, userdata: Any, flags: Dict[str, Any], *rest: Any) -> None:
        # rest = (reason_code, properties) on v2, or (rc,) on v1
        code = rest[0] if rest else None
        logging.info("Connected to MQTT with result code %s", code)

    client.on_connect = on_connect
    return client

def connect_mqtt(settings: Settings) -> mqtt.Client:
    """
    Establish a connection to the MQTT broker with optional auth/TLS/LWT.
    Starts the network loop thread via `loop_start()`.
    Retries are handled by the main loop upon publish failures.
    """
    client = build_mqtt_client()

    # Optional username/password
    if settings.mqtt_username:
        client.username_pw_set(settings.mqtt_username, settings.mqtt_password or None)

    # Optional TLS
    if settings.mqtt_tls_ca:
        client.tls_set(ca_certs=settings.mqtt_tls_ca,
                       certfile=settings.mqtt_tls_cert,
                       keyfile=settings.mqtt_tls_key)

    # Optional LWT
    if settings.lwt_topic and settings.lwt_payload is not None:
        client.will_set(
            topic=settings.lwt_topic,
            payload=settings.lwt_payload,
            qos=settings.lwt_qos,
            retain=settings.lwt_retain,
        )

    client.connect(settings.mqtt_broker, settings.mqtt_port, keepalive=60)
    client.loop_start()
    logging.info("Connected to MQTT broker at %s:%s", settings.mqtt_broker, settings.mqtt_port)
    return client

# ======================================================================================
# Netatmo auth helpers (robust refresh & rotation)
# ======================================================================================

def connect_netatmo_with_manager(token_mgr: TokenManager, backoff_base: int = 5, backoff_max: int = 60) -> Tuple[ClientAuth, Dict[str, str]]:
    """
    Authenticate using the refresh token currently stored on disk.
    Retries with exponential backoff + jitter on failure.
    Returns (auth, creds).
    """
    backoff = backoff_base
    while True:
        try:
            logging.info("Loading credentials from %s", token_mgr.path)
            creds = token_mgr.load()
            auth = ClientAuth(
                clientId=creds["CLIENT_ID"],
                clientSecret=creds["CLIENT_SECRET"],
                refreshToken=creds["REFRESH_TOKEN"],
            )
            logging.info("Netatmo auth established.")
            return auth, creds
        except Exception as e:
            logging.error("Netatmo auth failed: %s", e)
            sleep_s = min(backoff, backoff_max) + random.uniform(0, 1.0)
            time.sleep(sleep_s)
            backoff = min(backoff * 2, backoff_max)

def maybe_rotate_and_persist(auth: ClientAuth, creds: Dict[str, str], token_mgr: TokenManager) -> None:
    """
    If the library has rotated the refresh token, persist it immediately.
    """
    new_rt = getattr(auth, "refreshToken", None)
    if new_rt and new_rt != creds.get("REFRESH_TOKEN"):
        logging.warning("Detected refresh_token rotation; persisting new token.")
        creds["REFRESH_TOKEN"] = new_rt
        token_mgr.save(creds)

# Backwards-compatible shims
def connect_netatmo(creds_path: str) -> Tuple[ClientAuth, Dict[str, str]]:
    token_mgr = TokenManager(creds_path)
    return connect_netatmo_with_manager(token_mgr)

def check_and_save_token(auth: ClientAuth, creds: Dict[str, str], creds_path: str) -> None:
    token_mgr = TokenManager(creds_path)
    maybe_rotate_and_persist(auth, creds, token_mgr)

# ======================================================================================
# Data retrieval & publishing
# ======================================================================================

def publish_service_status(mqtt_client: mqtt.Client, settings: Settings, *, error: bool, message: str = "") -> None:
    """
    Publish a JSON status to `settings.service_status_topic` with a human-readable timestamp.

    Payload shape:
        {
          "error": <bool>,
          "message": "<str>",
          "last_pushed": "YYYY-MM-DD HH:MM:SS"
        }
    """
    now_str = time.strftime("%Y-%m-%d %H:%M:%S")  # local time
    payload = json.dumps({
        "error": error,
        "message": message,
        "last_pushed": now_str
    })
    mqtt_client.publish(settings.service_status_topic, payload, qos=settings.qos, retain=settings.retain)
    logging.info("Service status published to %s: %s", settings.service_status_topic, payload)

def update_data(mqtt_client: mqtt.Client, settings: Settings, auth: ClientAuth) -> None:
    """
    Retrieve data from all Netatmo stations and modules, then publish
    each measurement to MQTT under:

        {settings.topic_base}/{station_name}/{module_name}/{sensor_key}

    Notes
    -----
    - Station/module names are used as provided by Netatmo and are not escaped.
    - The special sensor key "When" is converted from epoch to a local timestamp string.
    """
    weather = WeatherStationData(auth)

    for station_id, station_info in weather.stations.items():
        station_name = station_info.get("station_name", station_id)
        logging.info("Processing station: %s", station_name)

        # Only include recent data (exclude older than 3600 seconds)
        station_modules_data = weather.lastData(station=station_id, exclude=3600)
        # Example structure:
        # { "Indoor": {"Temperature":..., "CO2":..., ...}, "Outdoor": {...} }

        for module_name, sensor_map in station_modules_data.items():
            logging.info("  Module: %s", module_name)

            for sensor_key, sensor_value in sensor_map.items():
                # Normalize timestamps
                if sensor_key == "When":
                    sensor_value = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(sensor_value))

                topic = f"{settings.topic_base}/{station_name}/{module_name}/{sensor_key}"
                payload = json.dumps({"value": sensor_value})
                mqtt_client.publish(topic, payload, qos=settings.qos, retain=settings.retain)
                logging.debug("Published to %s: %s", topic, payload)

# ======================================================================================
# Main program
# ======================================================================================

def parse_args() -> Settings:
    """
    Parse CLI flags, falling back to environment variables and sensible defaults.
    """
    p = argparse.ArgumentParser(
        description="Continuously publish Netatmo weather data to MQTT with robust OAuth and atomic token rotation.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )

    p.add_argument("--credentials-file", default=env_or_default("CREDENTIALS_FILE", DEFAULT_CREDENTIALS_FILE),
                   help="Path to JSON file with CLIENT_ID, CLIENT_SECRET, REFRESH_TOKEN.")

    p.add_argument("--mqtt-broker", default=env_or_default("MQTT_BROKER", DEFAULT_MQTT_BROKER),
                   help="MQTT broker hostname or IP.")
    p.add_argument("--mqtt-port", type=int, default=int(env_or_default("MQTT_PORT", str(DEFAULT_MQTT_PORT)) or DEFAULT_MQTT_PORT),
                   help="MQTT broker TCP port.")
    p.add_argument("--mqtt-username", default=env_or_default("MQTT_USERNAME", None),
                   help="MQTT username (optional).")
    p.add_argument("--mqtt-password", default=env_or_default("MQTT_PASSWORD", None),
                   help="MQTT password (optional).")

    p.add_argument("--mqtt-tls-ca", default=env_or_default("MQTT_TLS_CA", None),
                   help="Path to CA certificate file (enables TLS if provided).")
    p.add_argument("--mqtt-tls-cert", default=env_or_default("MQTT_TLS_CERT", None),
                   help="Path to client certificate file (optional).")
    p.add_argument("--mqtt-tls-key", default=env_or_default("MQTT_TLS_KEY", None),
                   help="Path to client private key (optional).")

    p.add_argument("--topic-base", default=env_or_default("MQTT_TOPIC_BASE", DEFAULT_TOPIC_BASE),
                   help="Root MQTT topic for sensor data.")
    p.add_argument("--service-topic", default=env_or_default("SERVICE_STATUS_TOPIC", DEFAULT_SERVICE_TOPIC),
                   help="Topic on which to publish service heartbeat/status.")

    p.add_argument("--qos", type=int, choices=[0, 1, 2], default=int(env_or_default("MQTT_QOS", "0") or "0"),
                   help="QoS level used for publishes.")
    p.add_argument("--retain", action="store_true", default=(env_or_default("MQTT_RETAIN", "false") or "false").lower() in ("1", "true", "yes", "on"),
                   help="Set the retain flag on publishes.")

    p.add_argument("--lwt-topic", default=env_or_default("MQTT_LWT_TOPIC", None),
                   help="Last Will & Testament topic (optional).")
    p.add_argument("--lwt-payload", default=env_or_default("MQTT_LWT_PAYLOAD", None),
                   help="Last Will & Testament payload (optional).")
    p.add_argument("--lwt-qos", type=int, choices=[0, 1, 2], default=int(env_or_default("MQTT_LWT_QOS", "0") or "0"),
                   help="QoS for LWT.")
    p.add_argument("--lwt-retain", action="store_true", default=(env_or_default("MQTT_LWT_RETAIN", "false") or "false").lower() in ("1", "true", "yes", "on"),
                   help="Retain flag for LWT.")

    p.add_argument("--update-interval", type=int, default=int(env_or_default("UPDATE_INTERVAL", str(DEFAULT_UPDATE_INTERVAL)) or DEFAULT_UPDATE_INTERVAL),
                   help="Seconds between Netatmo updates.")
    p.add_argument("--log-level", default=env_or_default("LOG_LEVEL", "INFO"),
                   choices=["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"],
                   help="Logging verbosity.")

    ns = p.parse_args()

    return Settings(
        credentials_file=ns.credentials_file,
        mqtt_broker=ns.mqtt_broker,
        mqtt_port=ns.mqtt_port,
        mqtt_username=ns.mqtt_username,
        mqtt_password=ns.mqtt_password,
        mqtt_tls_ca=ns.mqtt_tls_ca,
        mqtt_tls_cert=ns.mqtt_tls_cert,
        mqtt_tls_key=ns.mqtt_tls_key,
        topic_base=ns.topic_base,
        service_status_topic=ns.service_topic,
        update_interval=ns.update_interval,
        qos=ns.qos,
        retain=ns.retain,
        lwt_topic=ns.lwt_topic,
        lwt_payload=ns.lwt_payload,
        lwt_qos=ns.lwt_qos,
        lwt_retain=ns.lwt_retain,
        log_level=ns.log_level,
    )

def main() -> int:
    """
    Program entrypoint. Builds settings, configures logging, connects to MQTT and Netatmo,
    and enters a resilient publish loop until interrupted.
    """
    settings = parse_args()

    logging.basicConfig(
        level=getattr(logging, settings.log_level),
        format="%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    # Prepare graceful shutdown
    stop_event = Event()

    def _signal_handler(signum, _frame):
        logging.warning("Received signal %s; shutting down gracefully...", signum)
        stop_event.set()

    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)

    # Prepare components
    token_mgr = TokenManager(settings.credentials_file)
    mqtt_client = connect_mqtt(settings)
    netatmo_auth, creds_dict = connect_netatmo_with_manager(token_mgr)

    # Main loop
    while not stop_event.is_set():
        try:
            update_data(mqtt_client, settings, netatmo_auth)
            publish_service_status(mqtt_client, settings, error=False, message="Update successful")

            # Persist rotated refresh token, if any
            maybe_rotate_and_persist(netatmo_auth, creds_dict, token_mgr)

        except Exception as e:
            # Log and publish error
            err_str = str(e).lower()
            error_message = f"Error during update: {e}"
            logging.error(error_message)
            logging.error(traceback.format_exc())
            try:
                publish_service_status(mqtt_client, settings, error=True, message=error_message)
            except Exception:
                # If publish fails (e.g., broker down), continue to recovery
                pass

            # Attempt MQTT recovery
            try:
                mqtt_client.reconnect()
                logging.info("Reconnected to MQTT broker")
            except Exception as mqtt_err:
                logging.error("MQTT reconnection failed: %s", mqtt_err)
                # Rebuild client from scratch
                try:
                    mqtt_client.loop_stop()  # stop old loop before replacing
                except Exception:
                    pass
                mqtt_client = connect_mqtt(settings)

            # Netatmo re-auth regardless; if explicit auth symptoms, say so
            if ("invalid_grant" in err_str) or ("unauthorized" in err_str) or ("401" in err_str):
                logging.warning("Auth looks broken (invalid_grant/401). Forcing clean re-auth from disk.")
            else:
                logging.info("Re-auth after error to be safe.")

            try:
                netatmo_auth, creds_dict = connect_netatmo_with_manager(token_mgr)
            except Exception as netatmo_err:
                logging.error("Netatmo re-authentication failed: %s", netatmo_err)

            # Jittered pause to avoid storming remote endpoints
            time.sleep(5 + random.uniform(0, 1.0))

        # Sleep until next update or shutdown
        stop_event.wait(settings.update_interval)

    # Cleanup
    try:
        mqtt_client.loop_stop()
    except Exception:
        pass
    logging.info("Exited cleanly.")
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
