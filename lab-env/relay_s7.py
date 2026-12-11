import socket
raw = socket.socket(socket.AF_PACKET, socket.SOCK_RAW, socket.ntohs(0x0800))
raw.bind(("s7-dst", 0))
out = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
print("Relaying from s7-dst to destination IP/port...", flush=True)
while True:
    pkt, _ = raw.recvfrom(2048)
    if len(pkt) >= 42 and pkt[23] == 17:
        dst_ip = socket.inet_ntoa(pkt[30:34])
        dst_port = int.from_bytes(pkt[36:38], "big")
        data = pkt[42:]
        try:
            out.sendto(data, (dst_ip, dst_port))
            print(f"Relayed {len(data)}B ({data!r}) -> {dst_ip}:{dst_port}", flush=True)
        except Exception as e:
            print(f"Send error -> {dst_ip}:{dst_port}: {e}", flush=True)
