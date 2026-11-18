#!/usr/bin/env python3
# import re
# import subprocess
# import time

# NS = "ns-j1"
# IP_CIDR = "10.71.0.1/24"
# EXIT_MAP = {
#     "s7": "j1-s7-host",
#     "s9": "j1-s9-host",
# }
# RYU_LOG = ""  # Optional: path to ryu-manager log file, e.g. "/tmp/ryu.log"


# def run(cmd):
#     return subprocess.run(cmd, text=True, capture_output=True)


# def iface_exists_root(ifname):
#     return run(["ip", "link", "show", "dev", ifname]).returncode == 0


# def iface_exists_ns(ifname):
#     return run(["ip", "netns", "exec", NS, "ip", "link", "show", "dev", ifname]).returncode == 0


# def detect_exit_switch():
#     if RYU_LOG:
#         try:
#             with open(RYU_LOG, "r", errors="ignore") as f:
#                 text = f.read()
#             matches = re.findall(r"(?:CLUSTER PATH|CLUSTER REROUTE) INSTALLED:\s*([^\n]+)", text)
#             if matches:
#                 last_line = matches[-1].strip()
#                 if last_line.endswith("-> s9"):
#                     return "s9"
#                 if last_line.endswith("-> s7"):
#                     return "s7"
#         except OSError:
#             pass

#     # Fallback: check s7 and s9 flows for active packet counts on host/exit rules
#     best_sw = "s7"
#     best_pkts = -1
#     for sw in ("s7", "s9"):
#         res = run(["sudo", "ovs-ofctl", "-O", "OpenFlow13", "dump-flows", sw])
#         if res.returncode != 0:
#             continue
#         pkts = sum(int(m) for m in re.findall(r"n_packets=(\d+)", res.stdout))
#         if pkts > best_pkts:
#             best_pkts = pkts
#             best_sw = sw
#     return best_sw


# def ensure_ns_ready(active_if):
#     run(["sudo", "ip", "netns", "add", NS])
#     run(["sudo", "ip", "netns", "exec", NS, "ip", "link", "set", "lo", "up"])
#     run(["sudo", "ip", "netns", "exec", NS, "sysctl", "-w", "net.ipv4.conf.all.rp_filter=0"])
#     run(["sudo", "ip", "netns", "exec", NS, "sysctl", "-w", "net.ipv4.conf.default.rp_filter=0"])

#     for sw, ifname in EXIT_MAP.items():
#         if ifname == active_if:
#             if iface_exists_root(ifname):
#                 run(["sudo", "ip", "link", "set", ifname, "netns", NS])
#             if iface_exists_ns(ifname):
#                 run(["sudo", "ip", "netns", "exec", NS, "ip", "link", "set", ifname, "up"])
#                 run(["sudo", "ip", "netns", "exec", NS, "sysctl", "-w", f"net.ipv4.conf.{ifname}.rp_filter=0"])
#                 cur = run(["sudo", "ip", "netns", "exec", NS, "ip", "-4", "addr", "show", "dev", ifname]).stdout
#                 if "10.71.0.1/24" not in cur:
#                     run(["sudo", "ip", "netns", "exec", NS, "ip", "addr", "replace", IP_CIDR, "dev", ifname])
#                     run(["sudo", "ip", "netns", "exec", NS, "ip", "neigh", "flush", "dev", ifname])
#         else:
#             if iface_exists_ns(ifname):
#                 run(["sudo", "ip", "netns", "exec", NS, "ip", "addr", "del", IP_CIDR, "dev", ifname])
#                 run(["sudo", "ip", "netns", "exec", NS, "ip", "link", "set", ifname, "netns", "1"])


# def main():
#     last_active = None
#     while True:
#         sw = detect_exit_switch()
#         active_if = EXIT_MAP[sw]
#         if active_if != last_active:
#             ensure_ns_ready(active_if)
#             last_active = active_if
#             print(f"[sync] Active exit switch={sw}, ns-j1 interface={active_if} ({IP_CIDR})")
#         time.sleep(2)


# if __name__ == "__main__":
#     main()

import subprocess
import time

NS = "ns-j1"
IP_CIDR = "10.71.0.1/24"
ACTIVE_IF = "j1-s7-host"
AVOID_IF = "j1-s9-host"


def run(cmd):
    return subprocess.run(cmd, text=True, capture_output=True)


def iface_exists_root(ifname):
    return run(["ip", "link", "show", "dev", ifname]).returncode == 0


def iface_exists_ns(ifname):
    return run(["ip", "netns", "exec", NS, "ip", "link", "show", "dev", ifname]).returncode == 0


def enforce_s7_only():
    run(["sudo", "ip", "netns", "add", NS])
    run(["sudo", "ip", "netns", "exec", NS, "ip", "link", "set", "lo", "up"])
    run(["sudo", "ip", "netns", "exec", NS, "sysctl", "-w", "net.ipv4.conf.all.rp_filter=0"])
    run(["sudo", "ip", "netns", "exec", NS, "sysctl", "-w", "net.ipv4.conf.default.rp_filter=0"])

    # Keep j1-s9-host out of ns-j1 and without 10.71.0.1/24
    if iface_exists_ns(AVOID_IF):
        run(["sudo", "ip", "netns", "exec", NS, "ip", "addr", "del", IP_CIDR, "dev", AVOID_IF])
        run(["sudo", "ip", "netns", "exec", NS, "ip", "link", "set", AVOID_IF, "netns", "1"])

    # Keep j1-s7-host inside ns-j1 with 10.71.0.1/24
    if iface_exists_root(ACTIVE_IF):
        run(["sudo", "ip", "link", "set", ACTIVE_IF, "netns", NS])
    if iface_exists_ns(ACTIVE_IF):
        run(["sudo", "ip", "netns", "exec", NS, "ip", "link", "set", ACTIVE_IF, "up"])
        run(["sudo", "ip", "netns", "exec", NS, "sysctl", "-w", f"net.ipv4.conf.{ACTIVE_IF}.rp_filter=0"])
        cur = run(["sudo", "ip", "netns", "exec", NS, "ip", "-4", "addr", "show", "dev", ACTIVE_IF]).stdout
        if IP_CIDR not in cur:
            run(["sudo", "ip", "netns", "exec", NS, "ip", "addr", "replace", IP_CIDR, "dev", ACTIVE_IF])
            run(["sudo", "ip", "netns", "exec", NS, "ip", "neigh", "flush", "dev", ACTIVE_IF])


def main():
    enforce_s7_only()
    print(f"[sync] Enforced s7 only -> ns-j1 interface={ACTIVE_IF} ({IP_CIDR}), avoided={AVOID_IF}")
    while True:
        enforce_s7_only()
        time.sleep(2)


if __name__ == "__main__":
    main()