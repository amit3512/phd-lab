# import json
# import socket
# import time
# import urllib.parse
# import urllib.request
# import paho.mqtt.client as mqtt

# SRC_IFACE = "s1-src"
# SRC_MAC = bytes.fromhex("ba9a459ef47f")
# DST_MAC = bytes.fromhex("020000000702")
# SRC_IP = "10.77.1.1"
# DEFAULT_PORT = 9999

# MASTER_SERVICE_URL = "http://172.22.251.246:8080/service"  # e.g. ?service=bmp-service
# CACHE_TTL_SEC = 3.0

# # Current service-to-worker mapping used by dynamic service discovery
# SERVICE_WORKER_REGISTRY = {
#     "bmp-service": ("172.22.251.246", 9999),      # jetson1
#     "pa1010d-service": ("172.22.251.248", 9999),  # jetson3
# }

# MQTT_BROKER = "127.0.0.1"
# MQTT_PORT = 1883
# MQTT_TOPIC = "sensors/#"

# _service_cache = {}  # service_name -> (ip, port, expires_at)


# def match_topic_to_sensor_and_service(topic: str, payload_obj) -> tuple[str, str]:
#     t = topic.lower()
#     if "pa1010d" in t or "pa1o1od" in t or "gps" in t:
#         return "pa1010d", "pa1010d-service"
#     if "bmp280" in t or "bmps280" in t or "bmp" in t:
#         return "bmp280", "bmp-service"

#     # Fallback to payload structure if topic name is generic
#     if isinstance(payload_obj, dict):
#         if "sensor" in payload_obj and payload_obj["sensor"]:
#             s = str(payload_obj["sensor"]).lower()
#             if "pa1010d" in s or "pa1o1od" in s:
#                 return "pa1010d", "pa1010d-service"
#             if "bmp" in s:
#                 return "bmp280", "bmp-service"
#         has_gps = any(k in payload_obj for k in ("latitude", "longitude", "altitude", "speed"))
#         has_bmp = ("temperature" in payload_obj) or ("pressure" in payload_obj)
#         if has_gps and not has_bmp:
#             return "pa1010d", "pa1010d-service"

#     return "bmp280", "bmp-service"


# def discover_service_endpoint(service_name: str) -> tuple[str | None, int]:
#     now = time.monotonic()
#     cached = _service_cache.get(service_name)
#     if cached and cached[2] > now:
#         return cached[0], cached[1]

#     # 1. Query master node service discovery endpoint
#     query = urllib.parse.urlencode({"service": service_name})
#     url = f"{MASTER_SERVICE_URL}?{query}"
#     try:
#         with urllib.request.urlopen(url, timeout=0.8) as resp:
#             info = json.loads(resp.read().decode("utf-8"))
#             ip = info.get("ip") or info.get("worker_ip")
#             port = int(info.get("port", DEFAULT_PORT))
#             if ip:
#                 _service_cache[service_name] = (ip, port, now + CACHE_TTL_SEC)
#                 return ip, port
#     except Exception:
#         pass

#     # 2. Dynamic service-registry lookup for current worker assignments
#     if service_name in SERVICE_WORKER_REGISTRY:
#         ip, port = SERVICE_WORKER_REGISTRY[service_name]
#         _service_cache[service_name] = (ip, port, now + CACHE_TTL_SEC)
#         return ip, port

#     if cached:
#         return cached[0], cached[1]
#     return None, DEFAULT_PORT


# def _ip_checksum(hdr: bytes) -> int:
#     if len(hdr) % 2:
#         hdr += b"\x00"
#     total = sum(int.from_bytes(hdr[i:i+2], "big") for i in range(0, len(hdr), 2))
#     while total > 0xFFFF:
#         total = (total & 0xFFFF) + (total >> 16)
#     return (~total) & 0xFFFF


# def inject_frame(payload: bytes, dst_ip: str, dst_port: int, src_port: int = 9999) -> None:
#     sock = socket.socket(socket.AF_PACKET, socket.SOCK_RAW)
#     sock.bind((SRC_IFACE, 0))
#     try:
#         eth_hdr = DST_MAC + SRC_MAC + bytes.fromhex("0800")
#         udp_len = 8 + len(payload)
#         udp_hdr = (
#             src_port.to_bytes(2, "big")
#             + dst_port.to_bytes(2, "big")
#             + udp_len.to_bytes(2, "big")
#             + bytes.fromhex("0000")
#         )
#         ip_tot_len = 20 + len(udp_hdr) + len(payload)
#         ip_raw = (
#             bytes.fromhex("4500")
#             + ip_tot_len.to_bytes(2, "big")
#             + bytes.fromhex("0001000040110000")
#             + socket.inet_aton(SRC_IP)
#             + socket.inet_aton(dst_ip)
#         )
#         csum = _ip_checksum(ip_raw)
#         ip_hdr = ip_raw[:10] + csum.to_bytes(2, "big") + ip_raw[12:]
#         sock.send(eth_hdr + ip_hdr + udp_hdr + payload)
#     finally:
#         sock.close()


# def on_connect(client, userdata, flags, rc, properties=None):
#     print(f"Subscribed to {MQTT_TOPIC} -> topic-matched service discovery", flush=True)
#     client.subscribe(MQTT_TOPIC)


# def on_message(client, userdata, msg):
#     raw = msg.payload.decode("utf-8", errors="replace").strip()
#     if not raw:
#         return
#     try:
#         parsed = json.loads(raw)
#     except json.JSONDecodeError:
#         parsed = raw

#     sensor_type, service_name = match_topic_to_sensor_and_service(msg.topic, parsed)
#     dst_ip, dst_port = discover_service_endpoint(service_name)
#     if not dst_ip:
#         print(f"[SKIP] No service endpoint for topic={msg.topic} service={service_name}", flush=True)
#         return

#     envelope = json.dumps({
#         "topic": msg.topic,
#         "sensor_type": sensor_type,
#         "service": service_name,
#         "target_ip": dst_ip,
#         "target_port": dst_port,
#         "data": parsed,
#     }, separators=(",", ":")).encode("utf-8")

#     inject_frame(envelope, dst_ip=dst_ip, dst_port=dst_port)
#     print(f"[topic={msg.topic} -> {service_name}] -> {dst_ip}:{dst_port} via {SRC_IFACE}", flush=True)


# if __name__ == "__main__":
#     client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
#     client.on_connect = on_connect
#     client.on_message = on_message
#     client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
#     client.loop_forever()

import json
import os
import random
import socket
import time
import paho.mqtt.client as mqtt

SRC_IFACE = "s1-src"
SRC_MAC = bytes.fromhex("ba9a459ef47f")
DST_MAC = bytes.fromhex("020000000702")
SRC_IP = "10.77.1.1"
# DEFAULT_PORT = 9999
DEFAULT_PORT = 80


INGRESS_CACHE_FILE = "/home/student/ingress_cache2.json"
CACHE_POLL_SEC = 0.5

MQTT_BROKER = "127.0.0.1"
MQTT_PORT = 1883
MQTT_TOPIC = "sensors/#"

_cache_state = {"mtime": None, "data": {}}


def load_cache_realtime() -> dict:
    try:
        if not os.path.exists(INGRESS_CACHE_FILE):
            return _cache_state["data"]
        mtime = os.path.getmtime(INGRESS_CACHE_FILE)
        # Reload immediately whenever k8sWatcher.py updates the JSON file
        if mtime != _cache_state["mtime"] or (time.monotonic() - CACHE_POLL_SEC > 0):
            with open(INGRESS_CACHE_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, dict):
                    _cache_state["mtime"] = mtime
                    _cache_state["data"] = data
    except Exception:
        pass
    return _cache_state["data"]


def _extract_endpoints(raw_value) -> list[tuple[str, str, int]]:
    """Normalize flexible JSON shapes into [(node, ip, port), ...] purely from cache data."""
    endpoints = []
    items = raw_value if isinstance(raw_value, list) else [raw_value]
    for item in items:
        if not isinstance(item, dict):
            continue
        ip = item.get("ip") or item.get("node_ip") or item.get("target_ip") or item.get("address")
        if not ip:
            continue
        node = str(item.get("node") or item.get("node_name") or item.get("name") or "")
        port = int(item.get("port") or item.get("target_port") or item.get("node_port") or DEFAULT_PORT)
        endpoints.append((node, str(ip), port))
    return endpoints


def resolve_dynamic(topic: str) -> tuple[str | None, str | None, str | None, int]:
    cache = load_cache_realtime()
    if not isinstance(cache, dict) or not cache:
        return None, None, None, DEFAULT_PORT

    # Match any topic segment directly against keys currently present in ingress_cache.json
    key_map = {str(k).strip().lower(): str(k) for k in cache.keys()}
    segments = [seg.strip().lower() for seg in topic.split("/") if seg.strip()]

    matched_key = None
    for seg in reversed(segments):
        if seg in key_map:
            matched_key = key_map[seg]
            break
    if not matched_key:
        for seg in reversed(segments):
            for k_lower, k_orig in key_map.items():
                if k_lower in seg or seg in k_lower:
                    matched_key = k_orig
                    break
            if matched_key:
                break

    if not matched_key:
        return None, None, None, DEFAULT_PORT

    endpoints = _extract_endpoints(cache.get(matched_key))
    if not endpoints:
        return matched_key, None, None, DEFAULT_PORT

    # Pick dynamically across available entries in the JSON list
    node, ip, port = random.choice(endpoints) if len(endpoints) > 1 else endpoints[0]
    return matched_key, node, ip, port


def _ip_checksum(hdr: bytes) -> int:
    if len(hdr) % 2:
        hdr += b"\x00"
    total = sum(int.from_bytes(hdr[i:i+2], "big") for i in range(0, len(hdr), 2))
    while total > 0xFFFF:
        total = (total & 0xFFFF) + (total >> 16)
    return (~total) & 0xFFFF


def inject_frame(payload: bytes, dst_ip: str, dst_port: int, src_port: int = 9999) -> bool:
    sock = socket.socket(socket.AF_PACKET, socket.SOCK_RAW)
    try:
        sock.bind((SRC_IFACE, 0))
        eth_hdr = DST_MAC + SRC_MAC + bytes.fromhex("0800")
        udp_len = 8 + len(payload)
        udp_hdr = (
            src_port.to_bytes(2, "big")
            + dst_port.to_bytes(2, "big")
            + udp_len.to_bytes(2, "big")
            + bytes.fromhex("0000")
        )
        ip_tot_len = 20 + len(udp_hdr) + len(payload)
        ip_raw = (
            bytes.fromhex("4500")
            + ip_tot_len.to_bytes(2, "big")
            + bytes.fromhex("0001000040110000")
            + socket.inet_aton(SRC_IP)
            + socket.inet_aton(dst_ip)
        )
        csum = _ip_checksum(ip_raw)
        ip_hdr = ip_raw[:10] + csum.to_bytes(2, "big") + ip_raw[12:]
        sock.send(eth_hdr + ip_hdr + udp_hdr + payload)
        return True
    except OSError as e:
        print(f"[ERROR] {SRC_IFACE} bind/send failed -> {dst_ip}:{dst_port}: {e}", flush=True)
        return False
    finally:
        sock.close()


def on_connect(client, userdata, flags, rc, properties=None):
    print(f"Subscribed to {MQTT_TOPIC} -> live cache-driven routing ({INGRESS_CACHE_FILE})", flush=True)
    client.subscribe(MQTT_TOPIC)


def on_message(client, userdata, msg):
    raw = msg.payload.decode("utf-8", errors="replace").strip()
    if not raw:
        return
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        parsed = raw

    matched_key, target_node, dst_ip, dst_port = resolve_dynamic(msg.topic)
    if not matched_key or not dst_ip:
        print(f"[SKIP] No live cache target for topic={msg.topic}", flush=True)
        return

    envelope = json.dumps({
        "topic": msg.topic,
        "cache_key": matched_key,
        "target_node": target_node,
        "target_ip": dst_ip,
        "target_port": dst_port,
        "data": parsed,
    }, separators=(",", ":")).encode("utf-8")

    if inject_frame(envelope, dst_ip=dst_ip, dst_port=dst_port):
        print(f"[topic={msg.topic} -> {matched_key} ({target_node})] -> {dst_ip}:{dst_port} via {SRC_IFACE}", flush=True)


if __name__ == "__main__":
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
    client.loop_forever()