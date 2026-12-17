import json
import os
import re
import threading
import time
from kubernetes import client, config, watch

KUBECONFIG_PATH = "/home/student/.kube/config"
CACHE_FILE = "/home/student/ingress_cache2.json"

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


def is_node_ready(node_obj):
    if not node_obj or not node_obj.status or not node_obj.status.conditions:
        return False
    for cond in node_obj.status.conditions:
        if cond.type == "Ready":
            return cond.status == "True"
    return False


def is_control_plane_node(node_obj):
    labels = (node_obj.metadata.labels or {}) if node_obj and node_obj.metadata else {}
    return (
        "node-role.kubernetes.io/control-plane" in labels
        or "node-role.kubernetes.io/master" in labels
    )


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


def discover_existing_ingress():
    networking = client.NetworkingV1Api()
    core = client.CoreV1Api()

    nodes = core.list_node().items
    nodes_by_name = {n.metadata.name: n for n in nodes if n.metadata and n.metadata.name}
    all_pods = core.list_pod_for_all_namespaces().items
    ingresses = networking.list_ingress_for_all_namespaces().items

    service_targets = []
    seen_targets = set()

    for ing in ingresses:
        ns = ing.metadata.namespace or "default"
        if not ing.spec or not ing.spec.rules:
            continue
        for rule in ing.spec.rules:
            if not rule.http or not rule.http.paths:
                continue
            for path in rule.http.paths:
                if not path.backend or not path.backend.service:
                    continue
                svc_name = path.backend.service.name
                key = svc_name.replace("-service", "")
                if (key, ns, svc_name) not in seen_targets:
                    seen_targets.add((key, ns, svc_name))
                    service_targets.append((key, ns, svc_name))

    updated = {}
    best_by_service = {}

    for key, ns, svc_name in service_targets:
        entries = get_running_node_entries_for_service(
            core, svc_name, ns, nodes_by_name, all_pods
        )
        updated[key] = entries
        if entries:
            best_by_service[key] = {
                "node": entries[0]["node"],
                "ip": entries[0]["ip"],
                "resources": entries[0]["resources"],
            }

    all_nodes_entries = []
    for node_name, node_obj in sorted(nodes_by_name.items()):
        node_ip = get_node_internal_ip(node_obj)
        if not node_ip:
            continue
        all_nodes_entries.append(
            {
                "node": node_name,
                "ip": node_ip,
                "ready": is_node_ready(node_obj),
                "is_control_plane": is_control_plane_node(node_obj),
                "resources": compute_node_resources(node_obj, all_pods),
            }
        )

    updated["_nodes"] = all_nodes_entries
    updated["_best_nodes"] = best_by_service

    with lock:
        ingress_cache.clear()
        ingress_cache.update(updated)

    save_cache()
    print(f"Updated {CACHE_FILE} with active pod nodes, all nodes, and resource scores")


def run_watch_loop(name, stream_factory, on_event):
    while True:
        try:
            w = watch.Watch()
            for event in stream_factory(w):
                on_event(event)
        except Exception as e:
            print(f"Watch loop ({name}) interrupted, reconnecting in 3s: {e}")
            time.sleep(3)


def watch_nodes():
    core = client.CoreV1Api()
    run_watch_loop(
        "nodes",
        lambda w: w.stream(core.list_node),
        lambda event: (
            print("Node event:", event["type"], event["object"].metadata.name),
            discover_existing_ingress(),
        ),
    )


def watch_ingress():
    networking = client.NetworkingV1Api()
    run_watch_loop(
        "ingress",
        lambda w: w.stream(networking.list_ingress_for_all_namespaces),
        lambda event: (
            print("Ingress event:", event["type"]),
            discover_existing_ingress(),
        ),
    )


def watch_pods():
    core = client.CoreV1Api()
    run_watch_loop(
        "pods",
        lambda w: w.stream(core.list_pod_for_all_namespaces),
        lambda event: (
            print("Pod event:", event["type"], event["object"].metadata.name),
            discover_existing_ingress(),
        ),
    )


if __name__ == "__main__":
    load_k8s()
    discover_existing_ingress()

    threading.Thread(target=watch_nodes, daemon=True).start()
    threading.Thread(target=watch_ingress, daemon=True).start()
    threading.Thread(target=watch_pods, daemon=True).start()

    print("Kubernetes watcher running")
    while True:
        time.sleep(30)
