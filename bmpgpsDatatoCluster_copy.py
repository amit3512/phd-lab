# from datetime import datetime, timezone
# import json
# import os
# import re
# import paho.mqtt.client as mqtt
# import requests

# # Remove proxy environment variables so requests never routes through stack1-s01
# for _proxy_var in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY"):
#     os.environ.pop(_proxy_var, None)
# os.environ["NO_PROXY"] = "localhost,127.0.0.1,172.22.251.0/24,192.168.0.0/16"
# os.environ["no_proxy"] = os.environ["NO_PROXY"]

# # MQTT_BROKER = "127.0.0.1"
# MQTT_BROKER = "0.0.0.0"
# MQTT_PORT = 1883
# MQTT_TOPIC = "sensors/jetson1/data"

# INFLUX_URL = "http://172.22.251.246:32213/influxdb-bmp280/api/v2/write"
# INFLUX_PARAMS = {
#     "org": "iot_edge_research",
#     "bucket": "bmp280_metrics_gps",
#     "precision": "ns",
# }
# INFLUX_HEADERS = {
#     "Host": "bmp280.local",
#     "Authorization": "Token MJIpfTUBvtkh6xIG4m6sWjZvpZt62WMjmC2Oj3yw7GVPdqhXWIaR2TmZhxC0dk_Prgk1HTYeeal9qhP8eU-NfA==",
#     "Content-Type": "text/plain; charset=utf-8",
# }

# SESSION = requests.Session()
# SESSION.trust_env = False
# SESSION.proxies = {"http": None, "https": None}


# def to_float_or_none(val):
#     if val is None or val == "" or str(val).strip().lower() == "none":
#         return None
#     return float(val)


# def parse_payload(raw_text: str) -> dict:
#     """Parse sensor JSON (latitude/longitude/altitude) or legacy text log format."""
#     raw_text = raw_text.strip()
#     now_iso = datetime.now(timezone.utc).isoformat()
#     try:
#         data = json.loads(raw_text)
#         gps = data.get("gps") or {}
#         return {
#             "iso_ts": data.get("timestamp") or data.get("time") or now_iso,
#             "temp": to_float_or_none(data.get("temperature", data.get("temp"))),
#             "pressure": to_float_or_none(data.get("pressure")),
#             "lat": to_float_or_none(data.get("latitude", data.get("lat", gps.get("lat")))),
#             "lon": to_float_or_none(data.get("longitude", data.get("lon", gps.get("lon")))),
#             "alt": to_float_or_none(data.get("altitude", data.get("alt", gps.get("alt")))),
#             "speed": to_float_or_none(data.get("speed", gps.get("speed"))),
#         }
#     except json.JSONDecodeError:
#         time_m = re.search(r"Time:\s*([^,\s]+)", raw_text)
#         temp_m = re.search(r"Temp:\s*([-\d.]+)", raw_text)
#         pres_m = re.search(r"Pressure:\s*([-\d.]+)", raw_text)
#         lat_m = re.search(r"Lat:\s*([-\d.]+|None)", raw_text)
#         lon_m = re.search(r"Lon:\s*([-\d.]+|None)", raw_text)
#         alt_m = re.search(r"Alt:\s*([-\d.]+|None)", raw_text)
#         spd_m = re.search(r"Speed:\s*([-\d.]+|None)", raw_text)

#         return {
#             "iso_ts": time_m.group(1) if time_m else now_iso,
#             "temp": to_float_or_none(temp_m.group(1)) if temp_m else None,
#             "pressure": to_float_or_none(pres_m.group(1)) if pres_m else None,
#             "lat": to_float_or_none(lat_m.group(1)) if lat_m else None,
#             "lon": to_float_or_none(lon_m.group(1)) if lon_m else None,
#             "alt": to_float_or_none(alt_m.group(1)) if alt_m else None,
#             "speed": to_float_or_none(spd_m.group(1)) if spd_m else None,
#         }


# def write_sensor_point(record: dict) -> None:
#     ts_ns = int(datetime.fromisoformat(record["iso_ts"]).timestamp() * 1e9)
#     fields = []
#     for key in ("temp", "pressure", "lat", "lon", "alt", "speed"):
#         val = record.get(key)
#         if val is not None:
#             fields.append(f"{key}={float(val)}")

#     if not fields:
#         return

#     line = f"bmp280_gps,device=jetson1,source=jetson6 {','.join(fields)} {ts_ns}"
#     resp = SESSION.post(
#         INFLUX_URL,
#         params=INFLUX_PARAMS,
#         headers=INFLUX_HEADERS,
#         data=line,
#         timeout=5,
#     )
#     print(f"[InfluxDB] status={resp.status_code} line={line}")
#     if not resp.ok:
#         raise RuntimeError(f"HTTP {resp.status_code}: {resp.text.strip()}")


# def on_connect(client, userdata, flags, rc, properties=None):
#     print(f"Connected to broker at {MQTT_BROKER}:{MQTT_PORT}")
#     client.subscribe(MQTT_TOPIC)
#     print(f"Subscribed to topic '{MQTT_TOPIC}'")


# def on_message(client, userdata, msg):
#     raw_text = msg.payload.decode("utf-8", errors="replace")
#     print(raw_text)
#     try:
#         record = parse_payload(raw_text)
#         write_sensor_point(record)
#     except Exception as exc:
#         print(f"[InfluxDB write error] {exc}")


# def main():
#     client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
#     client.on_connect = on_connect
#     client.on_message = on_message
#     client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
#     client.loop_forever()


# if __name__ == "__main__":
#     main()

from datetime import datetime, timezone
import http.client
import json
import os
import re
import socket
import urllib.parse
import paho.mqtt.client as mqtt

# Remove proxy environment variables so requests never route through stack1-s01
for _proxy_var in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY"):
    os.environ.pop(_proxy_var, None)
os.environ["NO_PROXY"] = "localhost,127.0.0.1,172.22.251.0/24,192.168.0.0/16"
os.environ["no_proxy"] = os.environ["NO_PROXY"]

MQTT_BROKER = "127.0.0.1"
MQTT_PORT = 1883
MQTT_TOPIC = "sensors/jetson1/data"

JETSON1_INGRESS_HOST = "172.22.251.246"
# JETSON1_INGRESS_PORT = 80 
JETSON1_INGRESS_PORT = 32213
JETSON1_INGRESS_HEADERS_HOST = "bmp280.local"
INFLUX_TOKEN = "MJIpfTUBvtkh6xIG4m6sWjZvpZt62WMjmC2Oj3yw7GVPdqhXWIaR2TmZhxC0dk_Prgk1HTYeeal9qhP8eU-NfA=="
BIND_IP = None  # None lets routing/Ryu choose the path; or set "10.71.0.2" / "10.91.0.2"
# BIND_IP = "10.71.0.2"  # Or the IP on your active SDN host/namespace interface

_QUERY = urllib.parse.urlencode({
    "org": "iot_edge_research",
    "bucket": "bmp280_metrics_gps",
    "precision": "ns",
})
JETSON1_INGRESS_PATH = f"/influxdb-bmp280/api/v2/write?{_QUERY}"


class FlexibleHTTPConnection(http.client.HTTPConnection):
    """HTTPConnection using default routing or an optional bound source IP."""

    # def __init__(self, host, port=80, timeout=5, source_address=None):
    def __init__(self, host, port=32213, timeout=5, source_address=None):

        super().__init__(host, port=port, timeout=timeout, source_address=source_address)

    def connect(self):
        self.sock = socket.create_connection(
            (self.host, self.port),
            self.timeout,
            source_address=self.source_address,
        )
        if self._tunnel_host:
            self._tunnel()


def to_float_or_none(val):
    if val is None or val == "" or str(val).strip().lower() == "none":
        return None
    return float(val)


def parse_payload(raw_text: str) -> dict:
    """Parse sensor JSON (latitude/longitude/altitude) or legacy text log format."""
    raw_text = raw_text.strip()
    now_iso = datetime.now(timezone.utc).isoformat()
    try:
        data = json.loads(raw_text)
        gps = data.get("gps") or {}
        return {
            "iso_ts": data.get("timestamp") or data.get("time") or now_iso,
            "temp": to_float_or_none(data.get("temperature", data.get("temp"))),
            "pressure": to_float_or_none(data.get("pressure")),
            "lat": to_float_or_none(data.get("latitude", data.get("lat", gps.get("lat")))),
            "lon": to_float_or_none(data.get("longitude", data.get("lon", gps.get("lon")))),
            "alt": to_float_or_none(data.get("altitude", data.get("alt", gps.get("alt")))),
            "speed": to_float_or_none(data.get("speed", gps.get("speed"))),
        }
    except json.JSONDecodeError:
        time_m = re.search(r"Time:\s*([^,\s]+)", raw_text)
        temp_m = re.search(r"Temp:\s*([-\d.]+)", raw_text)
        pres_m = re.search(r"Pressure:\s*([-\d.]+)", raw_text)
        lat_m = re.search(r"Lat:\s*([-\d.]+|None)", raw_text)
        lon_m = re.search(r"Lon:\s*([-\d.]+|None)", raw_text)
        alt_m = re.search(r"Alt:\s*([-\d.]+|None)", raw_text)
        spd_m = re.search(r"Speed:\s*([-\d.]+|None)", raw_text)

        return {
            "iso_ts": time_m.group(1) if time_m else now_iso,
            "temp": to_float_or_none(temp_m.group(1)) if temp_m else None,
            "pressure": to_float_or_none(pres_m.group(1)) if pres_m else None,
            "lat": to_float_or_none(lat_m.group(1)) if lat_m else None,
            "lon": to_float_or_none(lon_m.group(1)) if lon_m else None,
            "alt": to_float_or_none(alt_m.group(1)) if alt_m else None,
            "speed": to_float_or_none(spd_m.group(1)) if spd_m else None,
        }


def build_influx_line(record: dict) -> str | None:
    ts_ns = int(datetime.fromisoformat(record["iso_ts"]).timestamp() * 1e9)
    fields = []
    for key in ("temp", "pressure", "lat", "lon", "alt", "speed"):
        val = record.get(key)
        if val is not None:
            fields.append(f"{key}={float(val)}")

    if not fields:
        return None

    return f"bmp280_gps,device=jetson1,source=jetson6 {','.join(fields)} {ts_ns}"


def forward_to_jetson1_ingress(record: dict):
    line = build_influx_line(record)
    if not line:
        return

    headers = {
        "Host": JETSON1_INGRESS_HEADERS_HOST,
        "Authorization": f"Token {INFLUX_TOKEN}",
        "Content-Type": "text/plain; charset=utf-8",
    }

    source_addr = (BIND_IP, 0) if BIND_IP else None
    conn = FlexibleHTTPConnection(
        JETSON1_INGRESS_HOST,
        port=JETSON1_INGRESS_PORT,
        timeout=5,
        source_address=source_addr,
    )
    try:
        conn.request("POST", JETSON1_INGRESS_PATH, body=line, headers=headers)
        resp = conn.getresponse()
        resp_body = resp.read().decode("utf-8", errors="replace")
        print(
            f"[Ingress forward] HTTP {resp.status} -> "
            f"{JETSON1_INGRESS_HOST}:{JETSON1_INGRESS_PORT}{JETSON1_INGRESS_PATH} ({resp_body})"
        )
    finally:
        conn.close()


def on_connect(client, userdata, flags, rc, properties=None):
    print(f"Connected to broker at {MQTT_BROKER}:{MQTT_PORT}")
    client.subscribe(MQTT_TOPIC)
    print(f"Subscribed to topic '{MQTT_TOPIC}'")


def on_message(client, userdata, msg):
    raw_text = msg.payload.decode("utf-8", errors="replace")
    print(raw_text)
    try:
        record = parse_payload(raw_text)
        forward_to_jetson1_ingress(record)
    except Exception as exc:
        print(f"[Ingress forward error] {exc}")


def main():
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.on_connect = on_connect
    client.on_message = on_message
    print(f"Connecting to MQTT broker {MQTT_BROKER}:{MQTT_PORT}...")
    client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
    client.loop_forever()


if __name__ == "__main__":
    main()
# ```[cite: 2]

# ### Run and Check

# 1. Run `python3 -u bmpgpsDatatoCluster_copy.py` on `jetson6`[cite: 2].
# 2. Confirm `[Ingress forward] HTTP 204` appears in the output as sensor payloads arrive.
# 3. Check OVS switch flow counters (`sudo ovs-ofctl -O OpenFlow13 dump-flows s7` and `s9`) and `jetson1` `wlP1p1s0` RX counters to verify traffic traversal.

# What HTTP status code do you get when you run this?