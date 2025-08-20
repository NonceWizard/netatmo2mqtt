# Netatmo‑to‑MQTT Publisher

Continuously retrieves data from **Netatmo** weather stations (via [`lnetatmo`](https://github.com/philippelt/netatmo-api-python)) and publishes JSON payloads to structured **MQTT** topics.

Runs 24×7, handles OAuth refresh‑token rotation atomically, reconnects automatically, and exposes a service status heartbeat.

---

## ✨ Features
- **Dedicated service user**: runs as `netatmo2mqtt` with its own home directory.
- **No `.netatmo.credentials`** — credentials are read from a local `credentials.json`.
- **Atomic token rotation** — updated refresh tokens are written safely to disk.
- **Self‑healing loop** — reconnects to MQTT and re‑authenticates Netatmo on error.
- **Version‑agnostic `paho-mqtt`** — supports both v1 and v2 callback APIs.
- **Status heartbeat** — publishes health JSON payloads to a service topic.

---

## 📦 Repository layout
```
netatmo2mqtt/
├─ netatmo2mqtt.py                # Main script
├─ README.md
├─ LICENSE
├─ requirements.txt
└─ systemd/netatmo2mqtt.service   # systemd unit file
```

---

## 🔧 Installation (Production)

### 1. Create dedicated user
```bash
sudo useradd --system --home /home/netatmo2mqtt --create-home --shell /usr/sbin/nologin netatmo2mqtt
```

### 2. Deploy code
```bash
sudo mkdir -p /home/netatmo2mqtt/netatmo2mqtt
sudo cp netatmo2mqtt.py requirements.txt /home/netatmo2mqtt/netatmo2mqtt/
sudo chown -R netatmo2mqtt:netatmo2mqtt /home/netatmo2mqtt
```

### 3. Create venv & install deps
```bash
sudo -u netatmo2mqtt python3 -m venv /home/netatmo2mqtt/netatmo2mqtt/venv
sudo -u netatmo2mqtt /home/netatmo2mqtt/netatmo2mqtt/venv/bin/pip install -r /home/netatmo2mqtt/netatmo2mqtt/requirements.txt
```

### 4. Add credentials
`/home/netatmo2mqtt/netatmo2mqtt/credentials.json`:
```json
{
  "CLIENT_ID": "na-xxxxxxxxxxxxxxxx",
  "CLIENT_SECRET": "xxxxxxxxxxxxxxxxxxxxxxxx",
  "REFRESH_TOKEN": "xxxxxxxxxxxxxxxxxxxxxxxx"
}
```
```bash
sudo chown netatmo2mqtt:netatmo2mqtt /home/netatmo2mqtt/netatmo2mqtt/credentials.json
sudo chmod 600 /home/netatmo2mqtt/netatmo2mqtt/credentials.json
```

### 5. Install systemd unit
```bash
sudo cp systemd/netatmo2mqtt.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now netatmo2mqtt.service
```

### 6. Check logs
```bash
journalctl -u netatmo2mqtt -f
```

---

## 🚀 Running manually (for testing)
```bash
sudo -u netatmo2mqtt /home/netatmo2mqtt/netatmo2mqtt/venv/bin/python \
    /home/netatmo2mqtt/netatmo2mqtt/netatmo2mqtt.py --log-level DEBUG
```

---

## 📡 MQTT Topics
- Sensor data: `netatmo/<station>/<module>/<sensor>`
- Service status: `netatmo_service_status`

### Example publishes
```
netatmo/LivingRoom/Indoor/Temperature {"value": 22.8}
netatmo/Backyard/Outdoor/When        {"value": "2025-03-23 13:33:07"}
```

**Service status payload**
```json
{
  "error": false,
  "message": "Update successful",
  "last_pushed": "2025-03-23 13:33:07"
}
```

---

## 🧾 LICENSE
MIT (see `LICENSE`).

---

## 🤝 Contributing
PRs welcome! See `CONTRIBUTING.md`.

---

## 🔒 Security
- `credentials.json` must be owned by `netatmo2mqtt:netatmo2mqtt` and `chmod 600`.
- The systemd unit applies hardening (`ProtectSystem=strict`, `NoNewPrivileges`, etc.).
- Refresh tokens are updated atomically by the script.

