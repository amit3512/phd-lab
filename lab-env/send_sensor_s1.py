import json
import socket
import time

SRC_IFACE = "s1-src"
SRC_MAC = bytes.fromhex("ba9a459ef47f")
DST_MAC = bytes.fromhex("020000000702")
SRC_IP = "10.77.1.1"
DST_IP = "172.22.251.246"
DST_PORT = 9999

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

if __name__ == "__main__":
    for seq in range(1, 6):
        sample = json.dumps({"node": "stack1", "seq": seq, "ts": time.time(), "temp_c": 24.5 + seq * 0.1}).encode()
        send_through_path(sample)
        print(f"Sent sample {seq}: {sample.decode()}", flush=True)
        time.sleep(1)
