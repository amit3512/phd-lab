# Copyright (C) 2026 Edge Intelligence SDN Project.
# Updated Ryu Controller (edge_intelligence_route_to_cluster.py) for routing
# traffic from jetson6 (s1 / s8) across 10 OVS switches to jetson1 / cluster (s7 / s9).

import time
import joblib
import pandas as pd
import networkx as nx
from operator import attrgetter
from ryu.base import app_manager
from ryu.controller import ofp_event
from ryu.controller.handler import MAIN_DISPATCHER, DEAD_DISPATCHER, CONFIG_DISPATCHER, set_ev_cls
from ryu.ofproto import ofproto_v1_3
from ryu.lib import hub
from ryu.topology import event as topo_event
from ryu.topology.api import get_switch, get_link
from ryu.lib.packet import packet, ethernet

from rftc_updated_1copy import RealTimeTrainingComponent


class EdgeIntelligenceRouteToCluster(app_manager.RyuApp):
    OFP_VERSIONS = [ofproto_v1_3.OFP_VERSION]

    def __init__(self, *args, **kwargs):
        super(EdgeIntelligenceRouteToCluster, self).__init__(*args, **kwargs)
        self.datapaths = {}
        self.prev_stats = {}
        self.link_loads = {}
        self.link_latencies = {}
        self.switch_port_maps = {}       # {dpid: {port_name: port_no}}
        self.switch_no_to_name = {}      # {dpid: {port_no: port_name}}
        self.consecutive_predictions = {}
        self.current_routes = {}         # {(src_dpid, dst_dpid): (path, cost, last_change)}
        self.echo_send_times = {}
        self.echo_latencies = {}

        # Target cluster ingress / jetson1-side exit switches (s7 and s9)
        # self.cluster_exit_switches = ["s7", "s9"]
        self.cluster_exit_switches = ["s7"]

        self.latest_network_latency = {
            "latency_min_ms": 0.0,
            "latency_avg_ms": 0.0,
            "latency_max_ms": 0.0,
            "packet_loss_pct": 0.0
        }

        self.net = nx.MultiDiGraph()

        self.model_path = "model_built_updated.joblib"
        self.logger.info("Loading AI model from %s...", self.model_path)
        bundle = joblib.load(self.model_path)

        self.model = bundle["model"]
        self.features = bundle["features"]
        self.numeric_features = bundle["numeric_features"]
        self.categorical_features = bundle["categorical_features"]

        if hasattr(self.model, 'set_params'):
            try:
                self.model.set_params(n_jobs=1)
            except Exception:
                pass

        if hasattr(self.model, 'steps'):
            for _, step in self.model.steps:
                if hasattr(step, 'n_jobs'):
                    step.n_jobs = 1

        self.logger.info("Initializing RFTC...")
        self.rftc = RealTimeTrainingComponent(self.logger)
        self.logger.info("RFTC initialized successfully.")

        self.monitor_thread = hub.spawn(self._monitor_worker)
        self.echo_thread = hub.spawn(self._echo_latency_worker)
        self.latency_probe_thread = hub.spawn(self._continuous_latency_probe_worker)

    def _clear_all_flows(self, datapath):
        if not datapath:
            return
        try:
            ofproto = datapath.ofproto
            parser = datapath.ofproto_parser
            empty_match = parser.OFPMatch()
            mod = parser.OFPFlowMod(
                datapath=datapath,
                table_id=ofproto.OFPTT_ALL,
                command=ofproto.OFPFC_DELETE,
                out_port=ofproto.OFPP_ANY,
                out_group=ofproto.OFPG_ANY,
                match=empty_match,
            )
            datapath.send_msg(mod)
        except Exception:
            pass

    def close(self):
        for dp in list(self.datapaths.values()):
            self._clear_all_flows(dp)
        super(EdgeIntelligenceRouteToCluster, self).close()

    def _resolve_host_port(self, switch_name, fallback_port=2):
        """Resolves host/edge port number dynamically from cached port descriptions."""
        dpid = self._get_dpid_by_name(switch_name)
        if not dpid:
            return fallback_port

        p_map = self.switch_port_maps.get(dpid, {})
        # keyword_map = {
        #     "s1": ("hostA-sw", "jetson6", "sdnA"),
        #     "s8": ("hostA8-sw", "jetson6", "sdnA"),
        #     "s7": ("hostB-sw", "jetson1", "sdnB"),
        #     "s9": ("hostB9-sw", "jetson1", "sdnB"),
        # }
        keyword_map = {
            "s1": ("hostA-sw", "s1-j6-sw"),
            "s8": ("hostA8-sw", "s8-j6-sw"),
            "s7": ("s7-j1-sw", "hostB-sw"),
            "s9": ("s9-j1-sw", "hostB9-sw"),
         }
        keywords = keyword_map.get(switch_name, ())
        for kw in keywords:
            for name, pno in p_map.items():
                if kw.lower() in name.lower():
                    return pno

        inter_switch_ports = set()
        if dpid in self.net and self.net.is_directed():
            inter_switch_ports = {
                edge_data.get("port")
                for _, _, edge_data in self.net.out_edges([dpid], data=True)
            }
        for name, pno in sorted(p_map.items(), key=lambda x: x[1]):
            if pno not in inter_switch_ports and pno < ofproto_v1_3.OFPP_MAX:
                return pno

        return fallback_port

    def _get_active_source_dpid(self):
        s1_dpid = self._get_dpid_by_name("s1")
        s8_dpid = self._get_dpid_by_name("s8")

        s1_port = self._resolve_host_port("s1", fallback_port=2)
        s8_port = self._resolve_host_port("s8", fallback_port=3)

        s1_congested = self.consecutive_predictions.get((s1_dpid, s1_port), 0) >= 2
        s8_congested = self.consecutive_predictions.get((s8_dpid, s8_port), 0) >= 2

        if s1_congested and s8_dpid and not s8_congested:
            self.logger.warning(
                "[DYNAMIC SOURCE SWITCH] s1 edge port %s is congested; shifting source to s8 (port %s).",
                s1_port, s8_port
            )
            return s8_dpid

        return s1_dpid or s8_dpid

    def _get_target_exit_dpids(self):
        dpids = []
        for sw_name in self.cluster_exit_switches:
            d = self._get_dpid_by_name(sw_name)
            if d and d in self.net:
                dpids.append(d)
        return dpids

    def _score_path(self, path):
        path_cost = 0.0
        path_latency_sum = 0.0

        for i in range(len(path) - 1):
            u, v = path[i], path[i + 1]
            edge_data = self.net.get_edge_data(u, v)
            if not edge_data:
                continue
            first_edge = list(edge_data.values())[0]
            port_no = first_edge.get('port')
            link_load = self.link_loads.get((u, port_no), 0.0)
            predicted_risk = 1 if self.consecutive_predictions.get((u, port_no), 0) >= 2 else 0
            link_latency = self.link_latencies.get((u, v), 1.0)
            path_latency_sum += link_latency

            congestion_weight = 500.0
            latency_weight = 10.0
            path_cost += link_load + (congestion_weight * predicted_risk) + (latency_weight * link_latency)

        return float(path_cost), float(path_latency_sum)

    def _select_best_cluster_route(self, src_dpid):
        if not src_dpid or src_dpid not in self.net:
            return None

        best_candidate = None
        for dst_dpid in self._get_target_exit_dpids():
            if not nx.has_path(self.net, src_dpid, dst_dpid):
                continue
            for path in nx.all_simple_paths(self.net, src_dpid, dst_dpid):
                cost, latency_sum = self._score_path(path)
                cost = float(cost)
                if best_candidate is None or cost < best_candidate[2]:
                    best_candidate = ((src_dpid, dst_dpid), path, cost, latency_sum)

        return best_candidate

    def _is_path_still_valid(self, path):
        if not path or len(path) < 2:
            return False
        for i, node in enumerate(path):
            if not self.net.has_node(node) or node not in self.datapaths:
                return False
            if i < len(path) - 1 and not self.net.has_edge(path[i], path[i + 1]):
                return False
        return True

    def _continuous_latency_probe_worker(self):
        while True:
            hub.sleep(3)

            for u, v, _ in self.net.edges(data=True):
                base_rtt = self.echo_latencies.get(u, 1.0)
                neighbor_rtt = self.echo_latencies.get(v, 1.0)
                self.link_latencies[(u, v)] = max(0.5, (base_rtt + neighbor_rtt) / 4.0)

            src_dpid = self._get_active_source_dpid()
            for (r_src, r_dst), (path, _, _) in list(self.current_routes.items()):
                if r_src != src_dpid:
                    continue
                current_path_latency = sum(
                    self.link_latencies.get((path[i], path[i + 1]), 1.0)
                    for i in range(len(path) - 1)
                )
                named_path_str = " -> ".join([self._get_switch_name(d) for d in path])
                self.logger.info(
                    "[LIVE MONITOR] Cluster Path [%s -> %s] (%s): %.3f ms",
                    self._get_switch_name(r_src), self._get_switch_name(r_dst),
                    named_path_str, current_path_latency
                )

                latency_threshold_ms = 15.0
                if current_path_latency > latency_threshold_ms:
                    self.logger.warning(
                        "HIGH CLUSTER PATH LATENCY (%.3f ms > %.1f ms)! Re-evaluating route...",
                        current_path_latency, latency_threshold_ms
                    )
                    self.evaluate_and_reroute_paths(path[0])

    def _echo_latency_worker(self):
        while True:
            hub.sleep(10)
            active_paths = set()
            for _, (path, _, _) in self.current_routes.items():
                active_paths.update(path)

            for dpid in active_paths:
                datapath = self.datapaths.get(dpid)
                if datapath:
                    parser = datapath.ofproto_parser
                    echo_req = parser.OFPEchoRequest(datapath, data=b'echo_probe')
                    self.echo_send_times[dpid] = time.time()
                    datapath.send_msg(echo_req)

    @set_ev_cls(ofp_event.EventOFPEchoReply, MAIN_DISPATCHER)
    def _echo_reply_handler(self, ev):
        msg = ev.msg
        dpid = msg.datapath.id

        if dpid in self.echo_send_times:
            rtt_ms = (time.time() - self.echo_send_times.pop(dpid)) * 1000.0
            self.echo_latencies[dpid] = rtt_ms
            self.latest_network_latency["latency_avg_ms"] = rtt_ms
            if self.latest_network_latency["latency_min_ms"] == 0.0 or rtt_ms < self.latest_network_latency["latency_min_ms"]:
                self.latest_network_latency["latency_min_ms"] = rtt_ms
            if rtt_ms > self.latest_network_latency["latency_max_ms"]:
                self.latest_network_latency["latency_max_ms"] = rtt_ms

            self.logger.info(
                "OPENFLOW ECHO LATENCY [%s (DPID: %s)]: RTT = %.3f ms",
                self._get_switch_name(dpid), dpid, rtt_ms
            )

    @set_ev_cls([topo_event.EventSwitchEnter, topo_event.EventSwitchLeave,
                 topo_event.EventLinkAdd, topo_event.EventLinkDelete])
    def _topology_change_handler(self, ev):
        self.net.clear()

        for switch in get_switch(self, None):
            self.net.add_node(switch.dp.id, datapath=switch.dp)

        for link in get_link(self, None):
            self.net.add_edge(
                link.src.dpid,
                link.dst.dpid,
                port=link.src.port_no,
                dst_port=link.dst.port_no,
                capacity=1000.0
            )

        self.logger.info(
            "Topology Graph Updated. Total Nodes (Switches): %d | Total Edges (Links): %d",
            len(self.net.nodes), len(self.net.edges)
        )
        self.install_initial_path_at_startup(force_update=False)

    def install_initial_path_at_startup(self, force_update=False):
        src_dpid = self._get_active_source_dpid()
        selection = self._select_best_cluster_route(src_dpid)
        if not selection:
            self.logger.info("Waiting for switches/links to connect to cluster exits (s7/s9)...")
            return

        route_key, best_path, initial_cost, best_latency = selection
        if route_key in self.current_routes and not force_update:
            existing_path, _, _ = self.current_routes[route_key]
            if existing_path == best_path and self._is_path_still_valid(existing_path):
                return

        self.current_routes[route_key] = (best_path, initial_cost, time.time())
        readable_path = " -> ".join([self._get_switch_name(n) for n in best_path])
        self.logger.info("##################################################")
        self.logger.info("CLUSTER PATH INSTALLED: %s", readable_path)
        self.logger.info("LATENCY: %.3f ms | COST: %.2f", best_latency, initial_cost)
        self.logger.info("##################################################")
        self.install_multi_hop_rules(best_path)

    @set_ev_cls(ofp_event.EventOFPStateChange, [MAIN_DISPATCHER, DEAD_DISPATCHER])
    def _state_change_handler(self, ev):
        datapath = ev.datapath
        dpid = datapath.id
        if ev.state == MAIN_DISPATCHER:
            if dpid not in self.datapaths:
                self.logger.info('Registering datapath: %016x', dpid)
                self.datapaths[dpid] = datapath
        elif ev.state == DEAD_DISPATCHER:
            self._clear_all_flows(datapath)
            if dpid in self.datapaths:
                self.logger.info('Unregistering datapath: %016x', dpid)
                del self.datapaths[dpid]

    @set_ev_cls(ofp_event.EventOFPSwitchFeatures, CONFIG_DISPATCHER)
    def switch_features_handler(self, ev):
        datapath = ev.msg.datapath
        self.datapaths[datapath.id] = datapath
        self._clear_all_flows(datapath)
        ofproto = datapath.ofproto
        parser = datapath.ofproto_parser

        match = parser.OFPMatch()
        actions = [parser.OFPActionOutput(ofproto.OFPP_CONTROLLER, ofproto.OFPCML_NO_BUFFER)]
        inst = [parser.OFPInstructionActions(ofproto.OFPIT_APPLY_ACTIONS, actions)]
        mod = parser.OFPFlowMod(datapath=datapath, priority=0, match=match, instructions=inst)
        datapath.send_msg(mod)

        datapath.send_msg(parser.OFPPortDescStatsRequest(datapath, 0))

    @set_ev_cls(ofp_event.EventOFPPortDescStatsReply, MAIN_DISPATCHER)
    def _port_desc_stats_reply_handler(self, ev):
        dpid = ev.msg.datapath.id
        self.switch_port_maps[dpid] = {}
        self.switch_no_to_name[dpid] = {}
        for p in ev.msg.body:
            p_name = p.name.decode('utf-8') if isinstance(p.name, bytes) else p.name
            self.switch_port_maps[dpid][p_name] = p.port_no
            self.switch_no_to_name[dpid][p.port_no] = p_name
        self.logger.info(
            "Cached ports for %s: %s",
            self._get_switch_name(dpid), self.switch_port_maps[dpid]
        )

    @set_ev_cls(ofp_event.EventOFPPacketIn, MAIN_DISPATCHER)
    def _packet_in_handler(self, ev):
        try:
            msg = ev.msg
            datapath = msg.datapath
            ofproto = datapath.ofproto
            parser = datapath.ofproto_parser
            in_port = msg.match['in_port']

            pkt = packet.Packet(msg.data)
            eth = pkt.get_protocol(ethernet.ethernet)

            if eth and eth.ethertype == 0x0806:
                actions = [parser.OFPActionOutput(ofproto.OFPP_FLOOD)]
                out = parser.OFPPacketOut(
                    datapath=datapath,
                    buffer_id=msg.buffer_id,
                    in_port=in_port,
                    actions=actions,
                    data=msg.data,
                )
                datapath.send_msg(out)
            elif eth and eth.ethertype == 0x0800:
                self.install_initial_path_at_startup(force_update=False)
        except Exception as e:
            self.logger.error("ERROR in _packet_in_handler: %s", str(e), exc_info=True)

    def _monitor_worker(self):
        while True:
            hub.sleep(5)
            src_dpid = self._get_active_source_dpid()
            matching_routes = [v[0] for k, v in self.current_routes.items() if k[0] == src_dpid]
            if (not matching_routes or not all(self._is_path_still_valid(p) for p in matching_routes)) and len(self.net.edges) > 0:
                self.install_initial_path_at_startup(force_update=False)

            for _, datapath in list(self.datapaths.items()):
                ofp = datapath.ofproto
                parser = datapath.ofproto_parser
                datapath.send_msg(parser.OFPPortStatsRequest(datapath, 0, ofp.OFPP_ANY))

    @set_ev_cls(ofp_event.EventOFPPortStatsReply, MAIN_DISPATCHER)
    def _port_stats_reply_handler(self, ev):
        body = ev.msg.body
        dpid = ev.msg.datapath.id
        switch_name = self._get_switch_name(dpid)
        current_time = time.time()
        port_evaluations = {}

        try:
            for stat in sorted(body, key=attrgetter('port_no')):
                if stat.port_no == ofproto_v1_3.OFPP_LOCAL:
                    continue

                port_name = self.switch_no_to_name.get(dpid, {}).get(stat.port_no, f"port_{stat.port_no}")
                key = (dpid, stat.port_no)
                rx_mbps, tx_mbps, rx_pps, tx_pps = 0.0, 0.0, 0.0, 0.0

                if key in self.prev_stats:
                    prev_time, prev_rx_bytes, prev_tx_bytes, prev_rx_packets, prev_tx_packets = self.prev_stats[key]
                    dt = current_time - prev_time
                    if dt > 0:
                        rx_mbps = ((stat.rx_bytes - prev_rx_bytes) * 8) / (dt * 1000000.0)
                        tx_mbps = ((stat.tx_bytes - prev_tx_bytes) * 8) / (dt * 1000000.0)
                        rx_pps = (stat.rx_packets - prev_rx_packets) / dt
                        tx_pps = (stat.tx_packets - prev_tx_packets) / dt

                self.prev_stats[key] = (current_time, stat.rx_bytes, stat.tx_bytes, stat.rx_packets, stat.tx_packets)
                self.link_loads[key] = max(0.0, rx_mbps)

                stats_dict = {
                    "switch": switch_name, "port": port_name,
                    "rx_packets": stat.rx_packets, "tx_packets": stat.tx_packets,
                    "rx_bytes": stat.rx_bytes, "tx_bytes": stat.tx_bytes,
                    "rx_drops": stat.rx_dropped, "tx_drops": stat.tx_dropped,
                    "rx_errors": stat.rx_errors, "tx_errors": stat.tx_errors,
                    "rx_mbps": max(0.0, rx_mbps), "tx_mbps": max(0.0, tx_mbps),
                    "rx_pps": max(0.0, rx_pps), "tx_pps": max(0.0, tx_pps),
                    "latency_avg_ms": self.latest_network_latency["latency_avg_ms"],
                    "latency_max_ms": self.latest_network_latency["latency_max_ms"],
                    "latency_min_ms": self.latest_network_latency["latency_min_ms"],
                    "packet_loss_pct": self.latest_network_latency["packet_loss_pct"]
                }

                self.rftc.ingest_telemetry(stats_dict, self.features)

                input_df = pd.DataFrame([stats_dict], columns=self.features)
                for col in self.numeric_features:
                    input_df[col] = pd.to_numeric(input_df[col], errors="coerce").fillna(0)

                prediction = self.model.predict(input_df)[0]
                if prediction == 1:
                    self.consecutive_predictions[key] = self.consecutive_predictions.get(key, 0) + 1
                else:
                    self.consecutive_predictions[key] = 0

                persistent_prediction = 1 if self.consecutive_predictions.get(key, 0) >= 2 else 0
                port_evaluations[stat.port_no] = {
                    "port_no": stat.port_no,
                    "port_name": port_name,
                    "prediction": persistent_prediction,
                }

            for port_no, info in port_evaluations.items():
                if info["prediction"] == 1:
                    self.logger.warning(
                        "PERSISTENT CONGESTION: Switch %s, Port %s (%s)",
                        switch_name, port_no, info["port_name"]
                    )
                    self.evaluate_and_reroute_paths(dpid)

            if self.rftc.should_retrain():
                self.model = self.rftc.retrain_model(
                    self.model, self.features, self.categorical_features, self.numeric_features
                )
        except Exception as e:
            self.logger.error("CRASH in port stats handler: %s", str(e), exc_info=True)

    def evaluate_and_reroute_paths(self, congested_dpid):
        src_dpid = self._get_active_source_dpid()
        selection = self._select_best_cluster_route(src_dpid)
        if not selection:
            return

        route_key, best_path, new_cost, best_latency = selection
        now = time.time()
        cooldown_period = 10

        if route_key in self.current_routes:
            prev_path, old_cost, last_change = self.current_routes[route_key]
            if self._is_path_still_valid(prev_path):
                if now - last_change < cooldown_period:
                    return
                if old_cost > 0 and ((old_cost - new_cost) / old_cost) < 0.10:
                    return

        self.current_routes[route_key] = (best_path, new_cost, now)
        readable_path = " -> ".join([self._get_switch_name(n) for n in best_path])
        self.logger.warning("##################################################")
        self.logger.warning("CLUSTER REROUTE INSTALLED: %s", readable_path)
        self.logger.warning("LATENCY: %.3f ms | NEW COST: %.2f", best_latency, new_cost)
        self.logger.warning("##################################################")
        self.install_multi_hop_rules(best_path)

    def _push_in_port_flow(self, dpid, in_port, out_port):
        datapath = self.datapaths.get(dpid)
        if not datapath or in_port is None or out_port is None:
            return
        parser = datapath.ofproto_parser
        ofproto = datapath.ofproto
        match = parser.OFPMatch(in_port=in_port)
        actions = [parser.OFPActionOutput(out_port)]
        inst = [parser.OFPInstructionActions(ofproto.OFPIT_APPLY_ACTIONS, actions)]
        mod = parser.OFPFlowMod(
            datapath=datapath,
            priority=2000,
            match=match,
            instructions=inst,
            command=ofproto.OFPFC_ADD,
        )
        datapath.send_msg(mod)

    def install_multi_hop_rules(self, path):
        if not path or len(path) < 2:
            return

        start_dpid = path[0]
        end_dpid = path[-1]
        start_name = self._get_switch_name(start_dpid)
        end_name = self._get_switch_name(end_dpid)

        host_a_port = self._resolve_host_port(start_name, fallback_port=2)
        host_b_port = self._resolve_host_port(end_name, fallback_port=2)

        self.logger.warning(
            "Installing cluster path rules: %s (port %s) -> %s (port %s)",
            start_name, host_a_port, end_name, host_b_port
        )

        # Forward path: jetson6 side -> jetson1/cluster side
        for i in range(len(path) - 1):
            curr_dpid, next_dpid = path[i], path[i + 1]
            edge_dict = self.net.get_edge_data(curr_dpid, next_dpid)
            if not edge_dict:
                continue
            out_port = list(edge_dict.values())[0].get('port')

            if curr_dpid == start_dpid:
                in_port = host_a_port
            else:
                prev_edge = self.net.get_edge_data(path[i - 1], curr_dpid)
                in_port = list(prev_edge.values())[0].get('dst_port') if prev_edge else None

            self._push_in_port_flow(curr_dpid, in_port, out_port)

        prev_edge = self.net.get_edge_data(path[-2], end_dpid)
        if prev_edge:
            self._push_in_port_flow(end_dpid, list(prev_edge.values())[0].get('dst_port'), host_b_port)

        # Reverse path: jetson1/cluster side -> jetson6 side
        rev_path = list(reversed(path))
        for i in range(len(rev_path) - 1):
            curr_dpid, next_dpid = rev_path[i], rev_path[i + 1]
            edge_dict = self.net.get_edge_data(curr_dpid, next_dpid)
            if not edge_dict:
                continue
            out_port = list(edge_dict.values())[0].get('port')

            if curr_dpid == end_dpid:
                in_port = host_b_port
            else:
                prev_edge = self.net.get_edge_data(rev_path[i - 1], curr_dpid)
                in_port = list(prev_edge.values())[0].get('dst_port') if prev_edge else None

            self._push_in_port_flow(curr_dpid, in_port, out_port)

        prev_rev_edge = self.net.get_edge_data(rev_path[-2], start_dpid)
        if prev_rev_edge:
            self._push_in_port_flow(start_dpid, list(prev_rev_edge.values())[0].get('dst_port'), host_a_port)

    # def _get_switch_name(self, dpid):
    #     dpid_hex = f"{dpid:016x}"
    #     dpid_map = {
    #         "00007a1bd8bb6b48": "s1",
    #         "00001a13eb40ac47": "s2",
    #         "00005efd9808bf40": "s3",
    #         "0000466d71889345": "s4",
    #         "000056840d17ba4b": "s5",
    #         "0000d68e7db3364a": "s6",
    #         "0000365f39d3264f": "s7",
    #         "00008285b78e624a": "s8",
    #         "000056a30290de49": "s9",
    #         "000096dcc482f447": "s10",
    #     }
    #     return dpid_map.get(dpid_hex, f"s{dpid}")

    # def _get_dpid_by_name(self, name):
    #     name_map = {
    #         "s1": 0x7a1bd8bb6b48,
    #         "s2": 0x1a13eb40ac47,
    #         "s3": 0x5efd9808bf40,
    #         "s4": 0x466d71889345,
    #         "s5": 0x56840d17ba4b,
    #         "s6": 0xd68e7db3364a,
    #         "s7": 0x365f39d3264f,
    #         "s8": 0x8285b78e624a,
    #         "s9": 0x56a30290de49,
    #         "s10": 0x96dcc482f447,
    #     }
    #     return name_map.get(name)

    def _get_switch_name(self, dpid):
        dpid_hex = f"{dpid:016x}"
        dpid_map = {
            "0000521cbe491a49": "s1",
            "0000ea0a296ce64f": "s2",
            "00004e83af52d94f": "s3",
            "000066d412b1d844": "s4",
            "0000da977700be4f": "s5",
            "000096408ab3e047": "s6",
            "0000deaba710774d": "s7",
            "0000ee797b11d64b": "s8",
            "00003ef5535ea644": "s9",
            "00009ae9f9d1604a": "s10",
        }
        return dpid_map.get(dpid_hex, f"s{dpid}")

    def _get_dpid_by_name(self, name):
        name_map = {
            "s1": 0x521cbe491a49,
            "s2": 0xea0a296ce64f,
            "s3": 0x4e83af52d94f,
            "s4": 0x66d412b1d844,
            "s5": 0xda977700be4f,
            "s6": 0x96408ab3e047,
            "s7": 0xdeaba710774d,
            "s8": 0xee797b11d64b,
            "s9": 0x3ef5535ea644,
            "s10": 0x9ae9f9d1604a,
        }
        return name_map.get(name)
