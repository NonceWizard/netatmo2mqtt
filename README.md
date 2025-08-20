# netatmo2mqtt
A robust, 24×7 bridge that pulls data from Netatmo weather stations (via lnetatmo) and publishes structured JSON payloads to MQTT. It handles OAuth refresh token rotation atomically, auto‑reconnects to both services, and emits a service status heartbeat you can monitor.
