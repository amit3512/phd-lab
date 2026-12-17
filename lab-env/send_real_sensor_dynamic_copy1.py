import json
import os
import time
import urllib.request
from urllib.error import HTTPError, URLError
import paho.mqtt.client as mqtt

DEFAULT_PORT = 80
DEFAULT_METHOD = "POST"
INGRESS_CACHE_FILE = "/home/student/ingress_cache3.json"
CACHE_POLL_SEC = 0.5

MQTT_BROKER = "127.0.0.1"
MQTT_PORT = 1883
MQTT_TOPIC = "sensors/#"

# Bypass local HTTP/HTTPS proxies (such as stack1-s01) for cluster traffic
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
    """Map payload keys dynamically using field rules defined in watcher JSON."""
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
    """Pick path from watcher entry: prefer explicit path, else non-utility path in paths, else /<slug>."""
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


def _extract_matched_service_targets(raw_value, matched_key: str) -> list[dict]:
    """Build node-to-Ingress-to-pod route targets from cache['services'][matched_key]."""
    if not isinstance(raw_value, list):
        return []
    slug = matched_key.strip().lower().replace("_", "-")

    active_items = [
        item for item in raw_value
        if isinstance(item, dict)
        and (item.get("ip") or item.get("node_ip") or item.get("target_ip") or item.get("address"))
        and (not isinstance(item.get("pods"), list) or len(item.get("pods")) > 0)
    ]

    # Prefer the node with the highest resource availability score where the service is running
    active_items.sort(
        key=lambda it: float((it.get("resources") or {}).get("score", -1.0)),
        reverse=True,
    )

    targets = []
    for item in active_items:
        node_ip = str(
            item.get("ip") or item.get("node_ip") or item.get("target_ip") or item.get("address")
        ).strip()
        node_name = str(item.get("node") or item.get("node_name") or item.get("name") or "").strip()
        pods = item.get("pods") if isinstance(item.get("pods"), list) else []
        pod_names = [p.get("name") for p in pods if isinstance(p, dict) and p.get("name")]
        pod_ips = [p.get("pod_ip") for p in pods if isinstance(p, dict) and p.get("pod_ip")]

        path = _select_path_from_entry(item, slug)
        host = str(item.get("host") or item.get("host_header") or f"{slug}.local").strip()
        method = str(item.get("method") or DEFAULT_METHOD).strip().upper()
        port = int(item.get("port") or item.get("target_port") or item.get("node_port") or DEFAULT_PORT)
        extra_headers = item.get("headers") if isinstance(item.get("headers"), dict) else {}

        targets.append({
            "service_key": matched_key,
            "node": node_name,
            "node_ip": node_ip,
            "pod_names": pod_names,
            "pod_ips": pod_ips,
            "port": port,
            "host": host,
            "path": path,
            "paths": item.get("paths") if isinstance(item.get("paths"), list) else [path],
            "method": method,
            "headers": extra_headers,
            "fields": item.get("fields") or item.get("key_map") or item.get("transform_keys"),
        })

    return targets


def resolve_dynamic(topic: str) -> tuple[str | None, dict | None]:
    cache = load_cache_realtime()
    if not isinstance(cache, dict) or not cache:
        return None, None

    services_obj = cache.get("services")
    if not isinstance(services_obj, dict) or not services_obj:
        return None, None

    key_map = {str(k).strip().lower(): str(k) for k in services_obj.keys()}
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
        return None, None

    targets = _extract_matched_service_targets(services_obj.get(matched_key), matched_key)
    if not targets:
        return matched_key, None

    return matched_key, targets[0]


def forward_via_node_ingress(target: dict, payload_obj) -> tuple[bool, int | str]:
    inner_data = payload_obj.get("data", payload_obj) if isinstance(payload_obj, dict) else payload_obj
    outgoing_payload = _apply_dynamic_fields(inner_data, target)
    body = json.dumps(outgoing_payload).encode("utf-8")

    # Send to the matched node's IP on port 80; Ingress routes by Host + path to the pod
    url = f"http://{target['node_ip']}:{target['port']}{target['path']}"
    headers = {
        "Host": target["host"],
        "Content-Type": "application/json",
    }
    for k, v in (target.get("headers") or {}).items():
        headers[str(k)] = str(v)

    req = urllib.request.Request(
        url,
        data=body,
        headers=headers,
        method=target["method"],
    )

    try:
        with _proxy_opener.open(req, timeout=3) as resp:
            return True, resp.status
    except HTTPError as e:
        return False, e.code
    except URLError as e:
        return False, str(e.reason)
    except Exception as e:
        return False, str(e)


def on_connect(client, userdata, flags, rc, properties=None):
    print(f"Subscribed to {MQTT_TOPIC} -> node IP -> Ingress (Host/path) -> pod routing ({INGRESS_CACHE_FILE})", flush=True)
    client.subscribe(MQTT_TOPIC)


def on_message(client, userdata, msg):
    raw = msg.payload.decode("utf-8", errors="replace").strip()
    if not raw:
        return
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        parsed = raw

    matched_key, target = resolve_dynamic(msg.topic)
    if not matched_key or not target:
        print(f"[SKIP] No matched service/node in cache for topic={msg.topic}", flush=True)
        return

    ok, status_or_err = forward_via_node_ingress(target, parsed)
    node_label = f"{target['node']} ({target['node_ip']})" if target["node"] else target["node_ip"]
    pod_label = ",".join(target["pod_names"]) if target["pod_names"] else "pod"

    if ok:
        print(
            f"[topic={msg.topic} -> {matched_key} @ {node_label} -> {pod_label}] "
            f"{target['method']} http://{target['node_ip']}:{target['port']}{target['path']} "
            f"(Host: {target['host']}) -> HTTP {status_or_err}",
            flush=True,
        )
    else:
        print(
            f"[ERR] topic={msg.topic} -> {matched_key} @ {node_label} -> {pod_label}] "
            f"{target['method']} http://{target['node_ip']}:{target['port']}{target['path']} "
            f"(Host: {target['host']}): {status_or_err}",
            flush=True,
        )


if __name__ == "__main__":
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
    client.loop_forever()
