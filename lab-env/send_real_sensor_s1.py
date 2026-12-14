import json
import socket
import paho.mqtt.client as mqtt

# Exact same switch-injection parameters as send_sensor_s1.py
SRC_IFACE = "s1-src"
SRC_MAC = bytes.fromhex("ba9a459ef47f")
DST_MAC = bytes.fromhex("020000000702")
SRC_IP = "10.77.1.1"
DST_IP = "172.22.251.246"
DST_PORT = 9999

MQTT_BROKER = "127.0.0.1"
MQTT_PORT = 1883
MQTT_TOPIC = "sensors/jetson1/data"


def _ip_checksum(hdr: bytes) -> int:
    if len(hdr) % 2:
        hdr += b"\x00"
    total = sum(int.from_bytes(hdr[i:i+2], "big") for i in range(0, len(hdr), 2))
    while total > 0xFFFF:
        total = (total & 0xFFFF) + (total >> 16)
    return (~total) & 0xFFFF


def send_through_path(payload: bytes, src_port: int = 9999, dst_port: int = DST_PORT) -> None:
    sock = socket.socket(socket.AF_PACKET, socket.SOCK_RAW)
    sock.bind((SRC_IFACE, 0))
    try:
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
            + socket.inet_aton(DST_IP)
        )
        csum = _ip_checksum(ip_raw)
        ip_hdr = ip_raw[:10] + csum.to_bytes(2, "big") + ip_raw[12:]
        sock.send(eth_hdr + ip_hdr + udp_hdr + payload)
    finally:
        sock.close()


def on_connect(client, userdata, flags, rc, properties=None):
    print(f"Subscribed to {MQTT_TOPIC} -> injecting into {SRC_IFACE}", flush=True)
    client.subscribe(MQTT_TOPIC)


def on_message(client, userdata, msg):
    raw = msg.payload.decode("utf-8", errors="replace").strip()
    if not raw:
        return
    try:
        payload = json.dumps(json.loads(raw), separators=(",", ":")).encode("utf-8")
    except json.JSONDecodeError:
        payload = raw.encode("utf-8")
    send_through_path(payload)
    print(f"Injected into {SRC_IFACE}: {payload.decode('utf-8')}", flush=True)


if __name__ == "__main__":
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
    client.loop_forever()