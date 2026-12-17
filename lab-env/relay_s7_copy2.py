from __future__ import annotations

import json
import os
import socket
import time
import urllib.request
from urllib.error import HTTPError, URLError

LISTEN_IFACE = "s7-dst"
INGRESS_CACHE_FILE = "/home/student/ingress_cache3.json"
CACHE_POLL_SEC = 0.5
DEFAULT_PORT = 80
DEFAULT_METHOD = "POST"
FORWARD_HTTP_INGRESS = True
FORWARD_UDP_FALLBACK = False

_proxy_opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
_cache_state = {"mtime": None, "last_check": 0.0, "data": {}}


def load_cache_realtime() -> dict:
    now = time.monotonic()
    try:
        if not os.path.exists(INGRESS_CACHE_FILE):
            return _cache_state["data"]
        mtime = os.path.getmtime(INGRESS_CACHE_FILE)
        if mtime != _cache_state["mtime"] or (now - _cache_state["last_check"] >= CACHE_POLL_SEC):
            with open(INGRESS_CACHE_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, dict):
                    _cache_state["mtime"] = mtime
                    _cache_state["last_check"] = now
                    _cache_state["data"] = data
    except Exception:
        pass
    return _cache_state["data"]


def _coerce_scalar(val):
    if isinstance(val, (int, float, bool)) or val is None:
        return val
    if isinstance(val, str):
        s = val.strip()
        try:
            return float(s) if "." in s else int(s)
        except ValueError:
            return val
    return val


def _apply_dynamic_fields(data, spec: dict):
    if not isinstance(data, dict):
        return data
    field_map = spec.get("fields") or spec.get("key_map") or spec.get("transform_keys")
    if not isinstance(field_map, dict) or not field_map:
        return data
    mapped = {}
    for dest_key, src_spec in field_map.items():
        candidates = src_spec if isinstance(src_spec, (list, tuple)) else [src_spec]
        for src_key in candidates:
            if src_key in data and data[src_key] is not None:
                mapped[dest_key] = _coerce_scalar(data[src_key])
                break
    return mapped if mapped else data


def _select_path_from_entry(item: dict, slug: str) -> str:
    if item.get("path"):
        p = str(item["path"]).strip()
        return p if p.startswith("/") else f"/{p}"
    paths = item.get("paths")
    if isinstance(paths, list) and paths:
        norm_paths = [
            str(p).strip() if str(p).strip().startswith("/") else f"/{str(p).strip()}"
            for p in paths
            if str(p).strip()
        ]
        non_utility = [p for p in norm_paths if p not in ("/health", "/reset")]
        return sorted(non_utility or norm_paths, key=lambda p: (len(p), p))[0]
    return f"/{slug}"


def _extract_targets(raw_value, matched_key: str) -> list[dict]:
    if not isinstance(raw_value, list):
        return []
    slug = matched_key.strip().lower().replace("_", "-")
    active = [
        item for item in raw_value
        if isinstance(item, dict)
        and (item.get("ip") or item.get("node_ip") or item.get("target_ip") or item.get("address"))
        and (not isinstance(item.get("pods"), list) or len(item.get("pods")) > 0)
    ]
    active.sort(key=lambda it: float((it.get("resources") or {}).get("score", -1.0)), reverse=True)

    targets = []
    for item in active:
        node_ip = str(
            item.get("ip") or item.get("node_ip") or item.get("target_ip") or item.get("address")
        ).strip()
        node_name = str(item.get("node") or item.get("node_name") or item.get("name") or "").strip()
        path = _select_path_from_entry(item, slug)
        host = str(item.get("host") or item.get("host_header") or f"{slug}.local").strip()
        method = str(item.get("method") or DEFAULT_METHOD).strip().upper()
        port = int(item.get("port") or item.get("target_port") or item.get("node_port") or DEFAULT_PORT)
        headers = item.get("headers") if isinstance(item.get("headers"), dict) else {}

        targets.append({
            "service_key": matched_key,
            "node": node_name,
            "node_ip": node_ip,
            "port": port,
            "host": host,
            "path": path,
            "method": method,
            "headers": headers,
            "fields": item.get("fields") or item.get("key_map") or item.get("transform_keys"),
        })
    return targets


def resolve_destination(envelope_obj, fallback_ip: str) -> tuple[str | None, dict | None]:
    cache = load_cache_realtime()
    services_obj = cache.get("services") if isinstance(cache.get("services"), dict) else cache
    if not isinstance(services_obj, dict) or not services_obj:
        return None, None

    key_map = {str(k).strip().lower(): str(k) for k in services_obj.keys() if not str(k).startswith("_")}
    tokens = []
    if isinstance(envelope_obj, dict):
        for field in ("cache_key", "service", "sensor_type", "sensor"):
            if envelope_obj.get(field):
                tokens.append(str(envelope_obj[field]).strip().lower())
        if isinstance(envelope_obj.get("topic"), str):
            tokens.extend(reversed([seg.strip().lower() for seg in envelope_obj["topic"].split("/") if seg.strip()]))

    matched_key = None
    for tok in tokens:
        if tok in key_map:
            matched_key = key_map[tok]
            break
    if not matched_key:
        for tok in tokens:
            for k_lower, k_orig in key_map.items():
                if k_lower in tok or tok in k_lower:
                    matched_key = k_orig
                    break
            if matched_key:
                break

    if not matched_key:
        return None, None

    targets = _extract_targets(services_obj.get(matched_key), matched_key)
    if not targets:
        return matched_key, None

    # Prefer target matching the packet's dst_ip if present, else top-scored target
    for t in targets:
        if t["node_ip"] == fallback_ip:
            return matched_key, t
    return matched_key, targets[0]


def forward_http_ingress(target: dict, payload_obj) -> tuple[bool, int | str, str]:
    inner = payload_obj.get("data", payload_obj) if isinstance(payload_obj, dict) else payload_obj
    outgoing = _apply_dynamic_fields(inner, target)
    body = json.dumps(outgoing).encode("utf-8")

    url = f"http://{target['node_ip']}:{target['port']}{target['path']}"
    headers = {"Host": target["host"], "Content-Type": "application/json"}
    for k, v in (target.get("headers") or {}).items():
        headers[str(k)] = str(v)

    req = urllib.request.Request(url, data=body, headers=headers, method=target["method"])
    try:
        with _proxy_opener.open(req, timeout=3) as resp:
            return True, resp.status, resp.read().decode("utf-8", errors="replace").strip()
    except HTTPError as e:
        return False, e.code, e.read().decode("utf-8", errors="replace").strip()
    except URLError as e:
        return False, str(e.reason), ""
    except Exception as e:
        return False, str(e), ""


def main():
    raw = socket.socket(socket.AF_PACKET, socket.SOCK_RAW, socket.ntohs(0x0800))
    raw.bind((LISTEN_IFACE, 0))
    out = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    print(f"Relaying from {LISTEN_IFACE} to destination IP/port...", flush=True)

    while True:
        pkt, _ = raw.recvfrom(2048)
        if len(pkt) >= 42 and pkt[23] == 17:
            dst_ip = socket.inet_ntoa(pkt[30:34])
            dst_port = int.from_bytes(pkt[36:38], "big")
            data = pkt[42:]

            if FORWARD_UDP_FALLBACK:
                try:
                    out.sendto(data, (dst_ip, dst_port))
                except Exception as e:
                    print(f"UDP send error -> {dst_ip}:{dst_port}: {e}", flush=True)

            if not FORWARD_HTTP_INGRESS:
                print(f"Relayed {len(data)}B -> {dst_ip}:{dst_port}", flush=True)
                continue

            try:
                parsed = json.loads(data.decode("utf-8", errors="replace"))
            except json.JSONDecodeError:
                parsed = data.decode("utf-8", errors="replace")

            matched_key, target = resolve_destination(parsed, dst_ip)
            if not matched_key or not target:
                print(f"[SKIP] {len(data)}B pkt {dst_ip}:{dst_port} (no cache match)", flush=True)
                continue

            ok, status, resp_body = forward_http_ingress(target, parsed)
            node_label = f"{target['node']} ({target['node_ip']})" if target["node"] else target["node_ip"]
            if ok:
                print(
                    f"[{LISTEN_IFACE} -> {matched_key} @ {node_label}] "
                    f"{target['method']} http://{target['node_ip']}:{target['port']}{target['path']} "
                    f"(Host: {target['host']}) -> HTTP {status} {resp_body}",
                    flush=True,
                )
            else:
                print(
                    f"[ERR] {LISTEN_IFACE} -> {matched_key} @ {node_label} "
                    f"{target['method']} http://{target['node_ip']}:{target['port']}{target['path']} "
                    f"(Host: {target['host']}): {status} {resp_body}",
                    flush=True,
                )


if __name__ == "__main__":
    main()
