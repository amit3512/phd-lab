import json
import os
import re
import threading
import time
from kubernetes import client, config, watch

KUBECONFIG_PATH = "/home/student/.kube/config"
CACHE_FILE = "/home/student/ingress_cache3.json"

lock = threading.Lock()
ingress_cache = {}


def parse_quantity(val):
    if val is None:
        return 0.0
    s = str(val).strip()
    if not s:
        return 0.0
    if s.endswith("n"):
        return float(s[:-1]) / 1e9
    if s.endswith("u"):
        return float(s[:-1]) / 1e6
    if s.endswith("m"):
        return float(s[:-1]) / 1e3
    units = {
        "Ki": 1024.0,
        "Mi": 1024.0 ** 2,
        "Gi": 1024.0 ** 3,
        "Ti": 1024.0 ** 4,
        "k": 1e3,
        "M": 1e6,
        "G": 1e9,
        "T": 1e12,
    }
    for suffix, mult in units.items():
        if s.endswith(suffix):
            return float(s[: -len(suffix)]) * mult
    m = re.match(r"^([0-9.]+)([a-zA-Z]+)$", s)
    if m:
        return float(m.group(1))
    return float(s)


def get_node_internal_ip(node_obj):
    if not node_obj or not node_obj.status or not node_obj.status.addresses:
        return None
    for addr in node_obj.status.addresses:
        if addr.type == "InternalIP":
            return addr.address
    return None


def compute_node_resources(node_obj, all_pods):
    alloc = (node_obj.status.allocatable or {}) if node_obj and node_obj.status else {}
    cap = (node_obj.status.capacity or {}) if node_obj and node_obj.status else {}

    cpu_alloc = parse_quantity(alloc.get("cpu", cap.get("cpu", 0)))
    mem_alloc = parse_quantity(alloc.get("memory", cap.get("memory", 0)))
    stor_alloc = parse_quantity(
        alloc.get("ephemeral-storage", cap.get("ephemeral-storage", 0))
    )
    gpu_alloc = parse_quantity(
        alloc.get("nvidia.com/gpu", cap.get("nvidia.com/gpu", 0))
    )

    cpu_used = 0.0
    mem_used = 0.0
    stor_used = 0.0
    gpu_used = 0.0

    node_name = node_obj.metadata.name
    for pod in all_pods:
        if pod.status and pod.status.phase in ("Succeeded", "Failed"):
            continue
        if not pod.spec or pod.spec.node_name != node_name:
            continue
        for c in pod.spec.containers or []:
            res = c.resources
            req = (res.requests or {}) if res else {}
            lim = (res.limits or {}) if res else {}
            cpu_used += parse_quantity(req.get("cpu", 0))
            mem_used += parse_quantity(req.get("memory", 0))
            stor_used += parse_quantity(req.get("ephemeral-storage", 0))
            gpu_used += parse_quantity(lim.get("nvidia.com/gpu", req.get("nvidia.com/gpu", 0)))

    cpu_avail = max(0.0, cpu_alloc - cpu_used)
    mem_avail = max(0.0, mem_alloc - mem_used)
    stor_avail = max(0.0, stor_alloc - stor_used)
    gpu_avail = max(0.0, gpu_alloc - gpu_used)

    # Normalized availability score (0..1 per available dimension, weighted)
    cpu_ratio = (cpu_avail / cpu_alloc) if cpu_alloc > 0 else 0.0
    mem_ratio = (mem_avail / mem_alloc) if mem_alloc > 0 else 0.0
    stor_ratio = (stor_avail / stor_alloc) if stor_alloc > 0 else 0.0
    gpu_ratio = (gpu_avail / gpu_alloc) if gpu_alloc > 0 else 0.5
    score = round(
        0.35 * cpu_ratio + 0.35 * mem_ratio + 0.15 * stor_ratio + 0.15 * gpu_ratio,
        4,
    )

    return {
        "avail_cpu_cores": round(cpu_avail, 3),
        "avail_memory_mib": round(mem_avail / (1024.0 ** 2), 1),
        "avail_storage_gib": round(stor_avail / (1024.0 ** 3), 2),
        "avail_gpu": round(gpu_avail, 2),
        "score": score,
    }


def save_cache():
    os.makedirs(os.path.dirname(CACHE_FILE), exist_ok=True)
    with lock:
        tmp_path = f"{CACHE_FILE}.tmp"
        with open(tmp_path, "w") as f:
            json.dump(ingress_cache, f, indent=4)
        os.replace(tmp_path, CACHE_FILE)


def load_k8s():
    try:
        config.load_kube_config(config_file=KUBECONFIG_PATH)
    except Exception as e:
        print(f"Kubernetes config error ({KUBECONFIG_PATH}):", e)
        raise SystemExit(1)


def get_running_node_entries_for_service(core, svc_name, namespace, nodes_by_name, all_pods):
    try:
        svc = core.read_namespaced_service(name=svc_name, namespace=namespace)
    except Exception as e:
        print(f"Service lookup failed for {namespace}/{svc_name}: {e}")
        return []

    selector_dict = (svc.spec.selector or {}) if svc.spec else {}
    if not selector_dict:
        return []

    label_selector = ",".join(f"{k}={v}" for k, v in selector_dict.items())
    node_map = {}

    for pod in all_pods:
        if pod.metadata.namespace != namespace:
            continue
        if not pod.status or pod.status.phase != "Running":
            continue
        if not pod.spec or not pod.spec.node_name:
            continue
        labels = pod.metadata.labels or {}
        if not all(labels.get(k) == v for k, v in selector_dict.items()):
            continue

        node_name = pod.spec.node_name
        node_obj = nodes_by_name.get(node_name)
        node_ip = get_node_internal_ip(node_obj)
        if not node_ip:
            continue

        if node_name not in node_map:
            node_map[node_name] = {
                "node": node_name,
                "ip": node_ip,
                "pods": [],
                "resources": compute_node_resources(node_obj, all_pods),
            }
        node_map[node_name]["pods"].append(
            {
                "name": pod.metadata.name,
                "pod_ip": pod.status.pod_ip,
            }
        )

    entries = list(node_map.values())
    entries.sort(key=lambda item: item["resources"]["score"], reverse=True)
    return entries


def _select_primary_path(paths):
    if not paths:
        return "/"
    non_utility = [p for p in paths if p not in ("/health", "/reset")]
    pool = non_utility if non_utility else paths
    return sorted(pool, key=lambda p: (len(p), p))[0]


def discover_existing_ingress():
    networking = client.NetworkingV1Api()
    core = client.CoreV1Api()

    nodes = core.list_node().items
    nodes_by_name = {n.metadata.name: n for n in nodes if n.metadata and n.metadata.name}
    all_pods = core.list_pod_for_all_namespaces().items
    ingresses = networking.list_ingress_for_all_namespaces().items

    service_targets = []
    seen_targets = set()
    routes_by_target = {}

    for ing in ingresses:
        ns = ing.metadata.namespace or "default"
        if not ing.spec or not ing.spec.rules:
            continue
        for rule in ing.spec.rules:
            host = (rule.host or "").strip()
            if not rule.http or not rule.http.paths:
                continue
            for path in rule.http.paths:
                if not path.backend or not path.backend.service:
                    continue
                svc_name = path.backend.service.name
                key = svc_name.replace("-service", "")
                raw_path = (path.path or "/").strip()
                norm_path = raw_path if raw_path.startswith("/") else f"/{raw_path}"
                resolved_host = host or f"{key}.local"

                target_id = (key, ns, svc_name)
                info = routes_by_target.setdefault(
                    target_id,
                    {"host": resolved_host, "paths": []},
                )
                if not info["host"] and resolved_host:
                    info["host"] = resolved_host
                if norm_path not in info["paths"]:
                    info["paths"].append(norm_path)

                if target_id not in seen_targets:
                    seen_targets.add(target_id)
                    service_targets.append(target_id)

    services_map = {}
    best_by_service = {}

    for key, ns, svc_name in service_targets:
        route_info = routes_by_target.get(
            (key, ns, svc_name),
            {"host": f"{key}.local", "paths": [f"/{key}"]},
        )
        all_paths = list(route_info["paths"])
        primary_path = _select_primary_path(all_paths)

        entries = get_running_node_entries_for_service(
            core, svc_name, ns, nodes_by_name, all_pods
        )
        for ep in entries:
            ep["host"] = route_info["host"]
            ep["path"] = primary_path
            ep["paths"] = all_paths

        services_map[key] = entries
        if entries:
            best_by_service[key] = {
                "node": entries[0]["node"],
                "ip": entries[0]["ip"],
                "host": route_info["host"],
                "path": primary_path,
                "paths": all_paths,
                "resources": entries[0]["resources"],
            }

    updated = {
        "services": services_map,
        "_best_nodes": best_by_service,
    }

    with lock:
        ingress_cache.clear()
        ingress_cache.update(updated)

    save_cache()
    print(f"Updated {CACHE_FILE} with services, multi-path ingress routes, and resource scores")


def watch_nodes():
    w = watch.Watch()
    core = client.CoreV1Api()
    for event in w.stream(core.list_node):
        obj = event["object"]
        print("Node event:", event["type"], obj.metadata.name)
        discover_existing_ingress()


def watch_ingress():
    w = watch.Watch()
    networking = client.NetworkingV1Api()
    for event in w.stream(networking.list_ingress_for_all_namespaces):
        print("Ingress event:", event["type"])
        discover_existing_ingress()


def watch_pods():
    w = watch.Watch()
    core = client.CoreV1Api()
    for event in w.stream(core.list_pod_for_all_namespaces):
        obj = event["object"]
        print("Pod event:", event["type"], obj.metadata.name)
        discover_existing_ingress()


if __name__ == "__main__":
    load_k8s()
    discover_existing_ingress()

    threading.Thread(target=watch_nodes, daemon=True).start()
    threading.Thread(target=watch_ingress, daemon=True).start()
    threading.Thread(target=watch_pods, daemon=True).start()

    print("Kubernetes watcher running")
    while True:
        time.sleep(30)
