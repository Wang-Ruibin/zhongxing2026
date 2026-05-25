from sim_api import (
    ControlPacketSpec,
    DataPacketSpec,
    HostContext,
    HostInitInfo,
    HostStrategy,
    MAX_PAYLOAD,
    SwitchContext,
    SwitchInitInfo,
    SwitchStrategy,
)


START_WINDOW_PKTS = 64
MIN_WINDOW_PKTS = 24
MAX_WINDOW_PKTS = 288
START_SSTHRESH_PKTS = MAX_WINDOW_PKTS
HOST_TIMER_TICK_US = 100.0
MIN_RTO_US = 120.0
MAX_RTO_US = 5000.0
PATH_STICKY_SLACK_BYTES = 96 * 1500
ACK_SACK_LIMIT = 16
ACK_BATCH_BYTES = 2 * MAX_PAYLOAD
FAST_RETX_GAP_BYTES = MAX_PAYLOAD
CONGESTION_AVOIDANCE_GAIN = 2.0
RX_PRESSURE_LOW_BYTES = 16 * MAX_PAYLOAD
RX_PRESSURE_CRITICAL_BYTES = 4 * MAX_PAYLOAD
QUEUE_ECN_WARN = 850
QUEUE_ECN_CRITICAL = 950
QUEUE_ECN_SEVERE = 985
FLOW_URGENCY_US = 2000.0
FLOW_URGENCY_TX_FRACTION = 0.5
RELAXED_ROUTE_MIN_SIZE = 1 << 60
RELAXED_ROUTE_BW_RATIO = 1.0
RELAXED_ROUTE_LATENCY_FACTOR = 1.0
RELAXED_ROUTE_LATENCY_EXTRA_US = 8.0
BIG_NUMBER = 10 ** 30


class _FlowState:
    def __init__(self, flow_id, dst_node, size_bytes, priority, deadline_us, order_index):
        self.flow_id = flow_id
        self.dst_node = dst_node
        self.size_bytes = size_bytes
        self.priority = priority
        self.deadline_us = deadline_us
        self.order_index = order_index
        self.next_seq = 0
        self.acked_up_to = 0
        self.unacked = {}
        self.inflight_packets = 0
        self.window_limit = START_WINDOW_PKTS
        self.window_limit_float = float(START_WINDOW_PKTS)
        self.window_ssthresh = START_SSTHRESH_PKTS
        self.retx_queue = []
        self.retx_set = set()
        self.srtt_us = 0.0
        self.rto_us = 300.0
        self.last_service_round = 0
        self.last_fast_cut_marker = 0
        self.last_window_cut_us = -BIG_NUMBER
        self.finished = False

    def remaining_bytes(self):
        return self.size_bytes - self.acked_up_to

    def has_new_data(self):
        return self.next_seq < self.size_bytes


class MyHostStrategy(HostStrategy):
    def __init__(self):
        self.host_id = -1
        self.simulation_time_us = 0.0
        self.link_bandwidth_bytes_per_us = 1250.0
        self._flows = {}
        self._flow_counter = 0
        self._service_round = 0
        self._inflight_packets = 0
        self._window_limit = START_WINDOW_PKTS
        self._window_limit_float = float(START_WINDOW_PKTS)
        self._window_ssthresh = START_SSTHRESH_PKTS
        self._pending_acks = {}
        self._last_ack_sent = {}
        self._timer_armed = False
        self._rx_buffered = {}
        self._rx_queue_feedback = {}
        self._last_window_cut_us = -BIG_NUMBER

    def on_sim_start(self, init: HostInitInfo) -> None:
        self.host_id = init.host_id
        self.simulation_time_us = init.simulation_time_us
        self.link_bandwidth_bytes_per_us = max(
            1.0,
            init.link.bandwidth_gbps * 1e9 / 8.0 / 1e6,
        )

    def on_flow_arrival(
        self,
        flow_id: int,
        dst_node: int,
        size_bytes: int,
        priority: int,
        deadline_us: float,
        ctx: HostContext,
    ) -> None:
        self._flow_counter += 1
        self._flows[flow_id] = _FlowState(
            flow_id=flow_id,
            dst_node=dst_node,
            size_bytes=size_bytes,
            priority=priority,
            deadline_us=deadline_us,
            order_index=self._flow_counter,
        )

    def on_link_ready(self, ctx: HostContext):
        ack_item = self._pop_pending_ack()
        if ack_item is not None:
            dst_node, flow_id, ack_state = ack_item
            self._last_ack_sent[(dst_node, flow_id)] = ack_state["a"]
            return ControlPacketSpec(
                dst_node=dst_node,
                custom={
                    "k": "ack",
                    "f": flow_id,
                    "a": ack_state["a"],
                    "m": ack_state["m"],
                    "s": ack_state["s"],
                    "r": ack_state["r"],
                    "q": ack_state["q"],
                },
            )

        now = ctx.now_us()

        flow = self._pick_flow_for_retransmission(now)
        if flow is not None:
            while flow.retx_queue:
                seq_no = flow.retx_queue.pop(0)
                flow.retx_set.discard(seq_no)
                seg = flow.unacked.get(seq_no)
                if seg is None:
                    continue
                seg["last_tx_us"] = now
                self._service_round += 1
                flow.last_service_round = self._service_round
                return DataPacketSpec(
                    flow_id=flow.flow_id,
                    seq_no=seq_no,
                    payload_size=seg["payload_size"],
                    custom=self._build_data_custom(flow, True),
                )

        if self._inflight_packets >= self._window_limit:
            return None

        flow = self._pick_flow_for_new_data(now)
        if flow is None:
            return None

        payload_size = flow.size_bytes - flow.next_seq
        if payload_size > MAX_PAYLOAD:
            payload_size = MAX_PAYLOAD
        seq_no = flow.next_seq
        flow.next_seq += payload_size
        flow.unacked[seq_no] = {
            "payload_size": payload_size,
            "last_tx_us": now,
        }
        self._inflight_packets += 1
        flow.inflight_packets += 1
        self._service_round += 1
        flow.last_service_round = self._service_round
        self._ensure_timer(ctx)
        return DataPacketSpec(
            flow_id=flow.flow_id,
            seq_no=seq_no,
            payload_size=payload_size,
            custom=self._build_data_custom(flow, False),
        )

    def on_packet_arrival(self, pkt, ctx: HostContext) -> None:
        if pkt.is_ctrl:
            self._handle_control_packet(pkt, ctx)
            return

        self._handle_data_packet(pkt, ctx)
        ack_state = self._build_ack_state(pkt.flow_id, ctx)
        ack_state = self._queue_ack(pkt.src_node, pkt.flow_id, ack_state)
        if self._should_flush_ack(pkt.src_node, pkt.flow_id, ack_state, pkt):
            ctx.request_link_ready()

    def on_timer(self, arg: object, ctx: HostContext) -> None:
        self._timer_armed = False
        now = ctx.now_us()
        found_outstanding = False
        found_retx = False

        for flow in self._flows.values():
            if flow.finished:
                continue
            if not flow.unacked:
                continue
            found_outstanding = True
            oldest_seq = None
            for seq_no in flow.unacked:
                if oldest_seq is None or seq_no < oldest_seq:
                    oldest_seq = seq_no
            if oldest_seq is None:
                continue
            seg = flow.unacked.get(oldest_seq)
            if seg is None:
                continue
            if now - seg["last_tx_us"] >= flow.rto_us and oldest_seq not in flow.retx_set:
                flow.retx_queue.append(oldest_seq)
                flow.retx_set.add(oldest_seq)
                found_retx = True
                self._cut_flow_window(flow, now, 0.5)

        if found_retx or self._pending_acks:
            ctx.request_link_ready()
        if found_outstanding:
            self._ensure_timer(ctx)

    def _build_data_custom(self, flow, is_retx):
        return {
            "p": flow.priority,
            "d": flow.deadline_us,
            "s": flow.size_bytes,
            "x": 1 if is_retx else 0,
        }

    def _queue_ack(self, dst_node, flow_id, ack_state):
        key = (dst_node, flow_id)
        prev = self._pending_acks.get(key)
        if prev is None:
            self._pending_acks[key] = ack_state
            return ack_state

        merged_a = prev["a"] if prev["a"] > ack_state["a"] else ack_state["a"]
        merged_m = prev["m"] if prev["m"] > ack_state["m"] else ack_state["m"]
        sacks = []
        seen = set()
        for seq_no in prev["s"]:
            if seq_no >= merged_a and seq_no not in seen:
                seen.add(seq_no)
                sacks.append(seq_no)
        for seq_no in ack_state["s"]:
            if seq_no >= merged_a and seq_no not in seen:
                seen.add(seq_no)
                sacks.append(seq_no)
        sacks.sort()
        if len(sacks) > ACK_SACK_LIMIT:
            sacks = sacks[:ACK_SACK_LIMIT]
        merged = {
            "a": merged_a,
            "m": merged_m,
            "s": sacks,
            "r": ack_state["r"],
            "q": max(prev.get("q", 0), ack_state.get("q", 0)),
        }
        self._pending_acks[key] = merged
        return merged

    def _should_flush_ack(self, dst_node, flow_id, ack_state, pkt):
        if ack_state["m"] > ack_state["a"] or ack_state["s"]:
            return True
        if ack_state.get("q", 0) >= QUEUE_ECN_WARN:
            return True
        if ack_state.get("r", BIG_NUMBER) <= RX_PRESSURE_LOW_BYTES:
            return True

        custom = pkt.custom
        flow_size = None
        if isinstance(custom, dict):
            flow_size = custom.get("s")
        if isinstance(flow_size, int) and ack_state["a"] >= flow_size:
            return True

        last_ack = self._last_ack_sent.get((dst_node, flow_id), 0)
        return ack_state["a"] - last_ack >= ACK_BATCH_BYTES

    def _pop_pending_ack(self):
        if not self._pending_acks:
            return None
        key = next(iter(self._pending_acks))
        ack_state = self._pending_acks.pop(key)
        return key[0], key[1], ack_state

    def _ensure_timer(self, ctx):
        if self._timer_armed:
            return
        self._timer_armed = True
        ctx.schedule_timer(HOST_TIMER_TICK_US, "tick")

    def _pick_flow_for_retransmission(self, now):
        best_flow = None
        best_key = None
        for flow in self._flows.values():
            if not flow.retx_queue:
                continue
            key = self._flow_schedule_key(flow, now)
            if best_key is None or key < best_key:
                best_key = key
                best_flow = flow
        return best_flow

    def _pick_flow_for_new_data(self, now):
        best_flow = None
        best_key = None
        for flow in self._flows.values():
            if flow.finished or not flow.has_new_data():
                continue
            if flow.inflight_packets >= flow.window_limit:
                continue
            key = self._flow_schedule_key(flow, now)
            if best_key is None or key < best_key:
                best_key = key
                best_flow = flow
        return best_flow

    def _flow_schedule_key(self, flow, now):
        remaining_bytes = flow.remaining_bytes()
        remaining_tx_us = remaining_bytes / self.link_bandwidth_bytes_per_us
        slack_us = flow.deadline_us - now - remaining_tx_us
        urgent_threshold = FLOW_URGENCY_US
        tx_fraction = remaining_tx_us * FLOW_URGENCY_TX_FRACTION
        if tx_fraction > urgent_threshold:
            urgent_threshold = tx_fraction
        if slack_us <= urgent_threshold:
            return (
                0,
                slack_us,
                -flow.priority,
                remaining_bytes,
                flow.last_service_round,
                flow.order_index,
            )
        return (
            1,
            -flow.priority,
            remaining_bytes,
            slack_us,
            flow.last_service_round,
            flow.order_index,
        )

    def _handle_control_packet(self, pkt, ctx):
        custom = pkt.custom
        if not isinstance(custom, dict):
            return
        if custom.get("k") != "ack":
            return

        flow_id = custom.get("f")
        acked_up_to = custom.get("a")
        max_seen = custom.get("m", acked_up_to)
        sacks = custom.get("s", [])
        rx_remaining = custom.get("r")
        queue_feedback = custom.get("q", 0)
        if flow_id not in self._flows:
            return
        flow = self._flows[flow_id]
        if not isinstance(acked_up_to, int):
            return
        if not isinstance(max_seen, int):
            max_seen = acked_up_to
        if not isinstance(sacks, list):
            sacks = []
        if isinstance(rx_remaining, int):
            self._pressure_cut_window(flow, ctx.now_us(), rx_remaining)
        if isinstance(queue_feedback, int):
            self._queue_feedback_cut_window(flow, ctx.now_us(), queue_feedback)
        if acked_up_to <= flow.acked_up_to:
            if max_seen > flow.acked_up_to:
                did_fast_retx = self._schedule_fast_retransmits(flow, max_seen, sacks)
                if did_fast_retx and max_seen > flow.last_fast_cut_marker:
                    self._fast_cut_window(flow, now=ctx.now_us())
                    flow.last_fast_cut_marker = max_seen
                if flow.retx_queue:
                    ctx.request_link_ready()
                    self._ensure_timer(ctx)
            return

        now = ctx.now_us()
        flow.acked_up_to = acked_up_to
        sample_rtt = None
        remove_list = []
        for seq_no, seg in flow.unacked.items():
            if seq_no + seg["payload_size"] <= acked_up_to:
                sample_rtt = now - seg["last_tx_us"]
                remove_list.append(seq_no)

        for seq_no in remove_list:
            if self._inflight_packets > 0:
                self._inflight_packets -= 1
            if flow.inflight_packets > 0:
                flow.inflight_packets -= 1
            del flow.unacked[seq_no]
            flow.retx_set.discard(seq_no)

        if sample_rtt is not None:
            if flow.srtt_us <= 0.0:
                flow.srtt_us = sample_rtt
            else:
                flow.srtt_us = flow.srtt_us * 0.875 + sample_rtt * 0.125
            flow.rto_us = flow.srtt_us * 4.0
            if flow.rto_us < MIN_RTO_US:
                flow.rto_us = MIN_RTO_US
            if flow.rto_us > MAX_RTO_US:
                flow.rto_us = MAX_RTO_US

        self._grow_window(len(remove_list))
        self._grow_flow_window(flow, len(remove_list))
        did_fast_retx = self._schedule_fast_retransmits(flow, max_seen, sacks)
        if did_fast_retx and max_seen > flow.last_fast_cut_marker:
            self._fast_cut_window(flow, now)
            flow.last_fast_cut_marker = max_seen

        if flow.acked_up_to >= flow.size_bytes and not flow.unacked and not flow.has_new_data():
            flow.finished = True

        ctx.request_link_ready()
        if flow.unacked:
            self._ensure_timer(ctx)

    def _schedule_fast_retransmits(self, flow, max_seen, sacks):
        if max_seen <= flow.acked_up_to:
            return False
        sack_set = set()
        added = False
        for seq_no in sacks:
            if isinstance(seq_no, int):
                sack_set.add(seq_no)
        for seq_no in sorted(flow.unacked):
            if seq_no < flow.acked_up_to:
                continue
            if seq_no in sack_set:
                continue
            if seq_no + FAST_RETX_GAP_BYTES > max_seen:
                continue
            if seq_no in flow.retx_set:
                continue
            flow.retx_queue.append(seq_no)
            flow.retx_set.add(seq_no)
            added = True
        return added

    def _build_ack_state(self, flow_id, ctx):
        acked_up_to = ctx.get_delivered_up_to(flow_id)
        max_seen = acked_up_to
        sacks = []
        buffered = self._rx_buffered.get(flow_id)
        if buffered:
            for seq_no, entry in buffered.items():
                payload_size = entry[1]
                end_seq = seq_no + payload_size
                if end_seq > max_seen:
                    max_seen = end_seq
            for seq_no in sorted(buffered):
                if seq_no < acked_up_to:
                    continue
                sacks.append(seq_no)
                if len(sacks) >= ACK_SACK_LIMIT:
                    break
        return {
            "a": acked_up_to,
            "m": max_seen,
            "s": sacks,
            "r": ctx.get_rx_buffer_remaining(),
            "q": self._rx_queue_feedback.pop(flow_id, 0),
        }

    def _grow_window(self, acked_packets):
        if acked_packets <= 0:
            return
        for _ in range(acked_packets):
            if self._window_limit_float < self._window_ssthresh:
                self._window_limit_float += 1.0
            else:
                self._window_limit_float += CONGESTION_AVOIDANCE_GAIN / self._window_limit_float
        if self._window_limit_float > MAX_WINDOW_PKTS:
            self._window_limit_float = float(MAX_WINDOW_PKTS)
        self._window_limit = int(self._window_limit_float)
        if self._window_limit < MIN_WINDOW_PKTS:
            self._window_limit = MIN_WINDOW_PKTS
            self._window_limit_float = float(MIN_WINDOW_PKTS)

    def _grow_flow_window(self, flow, acked_packets):
        if acked_packets <= 0:
            return
        for _ in range(acked_packets):
            if flow.window_limit_float < flow.window_ssthresh:
                flow.window_limit_float += 1.0
            else:
                flow.window_limit_float += CONGESTION_AVOIDANCE_GAIN / flow.window_limit_float
        if flow.window_limit_float > MAX_WINDOW_PKTS:
            flow.window_limit_float = float(MAX_WINDOW_PKTS)
        flow.window_limit = int(flow.window_limit_float)
        if flow.window_limit < MIN_WINDOW_PKTS:
            flow.window_limit = MIN_WINDOW_PKTS
            flow.window_limit_float = float(MIN_WINDOW_PKTS)

    def _cut_window(self, now):
        if now - self._last_window_cut_us < HOST_TIMER_TICK_US:
            return
        self._last_window_cut_us = now
        new_limit = int(self._window_limit_float * 0.5)
        if new_limit < MIN_WINDOW_PKTS:
            new_limit = MIN_WINDOW_PKTS
        self._window_ssthresh = new_limit
        self._window_limit_float = float(new_limit)
        self._window_limit = new_limit

    def _cut_flow_window(self, flow, now, factor):
        if now - flow.last_window_cut_us < HOST_TIMER_TICK_US:
            return
        flow.last_window_cut_us = now
        new_limit = int(flow.window_limit_float * factor)
        if new_limit < MIN_WINDOW_PKTS:
            new_limit = MIN_WINDOW_PKTS
        flow.window_ssthresh = new_limit
        flow.window_limit_float = float(new_limit)
        flow.window_limit = new_limit

    def _fast_cut_window(self, flow, now):
        self._cut_flow_window(flow, now, 0.875)

    def _pressure_cut_window(self, flow, now, rx_remaining):
        if rx_remaining > RX_PRESSURE_LOW_BYTES:
            return
        if now - flow.last_window_cut_us < HOST_TIMER_TICK_US:
            return
        if rx_remaining <= RX_PRESSURE_CRITICAL_BYTES:
            new_limit = MIN_WINDOW_PKTS
        else:
            new_limit = int(flow.window_limit_float * 0.75)
            if new_limit < MIN_WINDOW_PKTS:
                new_limit = MIN_WINDOW_PKTS
        if new_limit >= flow.window_limit:
            return
        flow.last_window_cut_us = now
        if new_limit < flow.window_ssthresh:
            flow.window_ssthresh = new_limit
        flow.window_limit_float = float(new_limit)
        flow.window_limit = new_limit

    def _queue_feedback_cut_window(self, flow, now, queue_feedback):
        if queue_feedback < QUEUE_ECN_WARN:
            return
        if now - flow.last_window_cut_us < HOST_TIMER_TICK_US:
            return
        if queue_feedback >= QUEUE_ECN_SEVERE:
            factor = 0.5
        elif queue_feedback >= QUEUE_ECN_CRITICAL:
            factor = 0.75
        else:
            factor = 0.875
        new_limit = int(flow.window_limit_float * factor)
        if new_limit < MIN_WINDOW_PKTS:
            new_limit = MIN_WINDOW_PKTS
        if new_limit >= flow.window_limit:
            return
        flow.last_window_cut_us = now
        if new_limit < flow.window_ssthresh:
            flow.window_ssthresh = new_limit
        flow.window_limit_float = float(new_limit)
        flow.window_limit = new_limit

    def _handle_data_packet(self, pkt, ctx):
        flow_id = pkt.flow_id
        delivered = ctx.get_delivered_up_to(flow_id)
        custom = pkt.custom
        if isinstance(custom, dict):
            queue_feedback = custom.get("q", 0)
            if isinstance(queue_feedback, int) and queue_feedback > 0:
                previous = self._rx_queue_feedback.get(flow_id, 0)
                if queue_feedback > previous:
                    self._rx_queue_feedback[flow_id] = queue_feedback

        if pkt.seq_no < delivered:
            return

        buffered_for_flow = self._rx_buffered.get(flow_id)
        if buffered_for_flow is not None and pkt.seq_no in buffered_for_flow:
            return

        if pkt.seq_no == delivered:
            ctx.deliver_packet(pkt.packet_id)
            self._drain_buffered_prefix(flow_id, ctx)
            return

        self._ensure_rx_space(pkt, ctx)
        if ctx.get_rx_buffer_remaining() < pkt.size:
            return

        ctx.add_packet_to_buffer(pkt.packet_id)
        buffered_for_flow = self._rx_buffered.get(flow_id)
        if buffered_for_flow is None:
            buffered_for_flow = {}
            self._rx_buffered[flow_id] = buffered_for_flow
        buffered_for_flow[pkt.seq_no] = (pkt.packet_id, pkt.payload_size)

    def _drain_buffered_prefix(self, flow_id, ctx):
        buffered = self._rx_buffered.get(flow_id)
        if buffered is None:
            return
        while True:
            delivered = ctx.get_delivered_up_to(flow_id)
            entry = buffered.get(delivered)
            if entry is None:
                break
            packet_id = entry[0]
            del buffered[delivered]
            ctx.deliver_packet(packet_id)
        if not buffered:
            del self._rx_buffered[flow_id]

    def _ensure_rx_space(self, pkt, ctx):
        need = pkt.size
        while ctx.get_rx_buffer_remaining() < need:
            packets = ctx.get_received_packets()
            if not packets:
                return
            victim = self._pick_buffer_victim(packets, ctx)
            if victim is None:
                return
            flow_map = self._rx_buffered.get(victim.flow_id)
            if flow_map is not None and victim.seq_no in flow_map:
                del flow_map[victim.seq_no]
                if not flow_map:
                    del self._rx_buffered[victim.flow_id]
            ctx.drop_packet_in_buffer(victim.packet_id)

    def _pick_buffer_victim(self, packets, ctx):
        best = None
        best_key = None
        for pkt in packets:
            custom = pkt.custom
            if isinstance(custom, dict):
                priority = custom.get("p", 0)
                deadline = custom.get("d", BIG_NUMBER)
            else:
                priority = 0
                deadline = BIG_NUMBER
            delivered = ctx.get_delivered_up_to(pkt.flow_id)
            gap = pkt.seq_no - delivered
            key = (
                priority,
                -gap,
                deadline,
                -pkt.payload_size,
                pkt.packet_id,
            )
            if best_key is None or key < best_key:
                best_key = key
                best = pkt
        return best


class MySwitchStrategy(SwitchStrategy):
    def __init__(self):
        self.switch_id = -1
        self.links = []
        self.shortest_next_hops = {}
        self.peer_by_port = {}
        self._initial_announce_done = {}
        self._pending_ctrl = {}
        self._seen_lsa_origins = set()
        self._graph_links = {}
        self._graph_adj = {}
        self._graph_version = 0
        self._route_cache = {}
        self._flow_port_cache = {}
        self._port_active_flow = {}

    def on_sim_start(self, init: SwitchInitInfo) -> None:
        self.switch_id = init.switch_id
        self.links = list(init.links)
        self.shortest_next_hops = dict(init.next_hops)

        for link in self.links:
            self.peer_by_port[link.link_id] = link.peer_node_id
            self._initial_announce_done[link.link_id] = False
            self._pending_ctrl[link.link_id] = []
            self._port_active_flow[link.link_id] = None
            self._install_link_record(
                (
                    link.link_id,
                    self.switch_id,
                    link.peer_node_id,
                    link.bandwidth_gbps,
                    link.latency_us,
                )
            )

        self._seen_lsa_origins.add(self.switch_id)

    def on_link_ready(self, output_port, ctx: SwitchContext):
        if not self._initial_announce_done.get(output_port, True):
            self._initial_announce_done[output_port] = True
            return ControlPacketSpec(
                dst_node=self.peer_by_port[output_port],
                custom=self._make_local_lsa(),
            )

        ctrl_queue = self._pending_ctrl.get(output_port)
        if ctrl_queue:
            dst_node, custom = ctrl_queue.pop(0)
            return ControlPacketSpec(dst_node=dst_node, custom=custom)

        packet_ids = ctx.get_port_queue_packet_ids(output_port)
        if not packet_ids:
            self._port_active_flow[output_port] = None
            return None

        now = ctx.now_us()
        active_flow_id = self._port_active_flow.get(output_port)
        best_packet_id = None
        best_pkt = None
        best_flow_id = None
        best_key = None
        for packet_id in packet_ids:
            pkt = ctx.get_packet_view(packet_id)
            if pkt is None:
                continue
            flow_id = None if pkt.is_ctrl else pkt.flow_id
            key = self._packet_schedule_key(pkt, now, active_flow_id)
            if best_key is None or key < best_key:
                best_key = key
                best_packet_id = packet_id
                best_pkt = pkt
                best_flow_id = flow_id
        self._port_active_flow[output_port] = best_flow_id
        if best_pkt is not None and not best_pkt.is_ctrl:
            usage = ctx.get_port_usage(output_port)
            self._mark_queue_feedback(
                best_pkt,
                usage.used_bytes,
                usage.capacity_bytes,
                0,
            )
        return best_packet_id

    def on_packet_arrival(self, pkt, input_port, ctx: SwitchContext):
        if pkt.is_ctrl and pkt.dst_node == self.switch_id:
            custom = pkt.custom
            if isinstance(custom, dict) and custom.get("k") == "lsa":
                origin = custom.get("o")
                edges = custom.get("e")
                if origin not in self._seen_lsa_origins:
                    self._seen_lsa_origins.add(origin)
                    if isinstance(edges, list):
                        for edge in edges:
                            self._install_link_record(edge)
                    self._graph_version += 1
                    self._route_cache.clear()
                    self._flood_lsa(input_port, custom, ctx)
            return None

        if pkt.is_ctrl:
            candidates = self.shortest_next_hops.get(pkt.dst_node, [])
            return self._choose_output_port(candidates, pkt.size, ctx)

        candidates = self._get_data_route_candidates(pkt.dst_node, pkt)
        if not candidates:
            candidates = self.shortest_next_hops.get(pkt.dst_node, [])
        return self._choose_output_port(candidates, pkt.size, ctx, pkt)

    def _make_local_lsa(self):
        edges = []
        for link in self.links:
            edges.append(
                (
                    link.link_id,
                    self.switch_id,
                    link.peer_node_id,
                    link.bandwidth_gbps,
                    link.latency_us,
                )
            )
        return {
            "k": "lsa",
            "o": self.switch_id,
            "e": edges,
        }

    def _flood_lsa(self, input_port, custom, ctx):
        for port, peer in self.peer_by_port.items():
            if port == input_port:
                continue
            self._pending_ctrl[port].append((peer, custom))
            ctx.request_link_ready(port)

    def _install_link_record(self, edge):
        if not isinstance(edge, (tuple, list)) or len(edge) != 5:
            return
        link_id = edge[0]
        src = edge[1]
        dst = edge[2]
        bandwidth = edge[3]
        latency = edge[4]
        old = self._graph_links.get(link_id)
        record = (src, dst, bandwidth, latency)
        if old == record:
            return
        self._graph_links[link_id] = record
        self._rebuild_graph()

    def _rebuild_graph(self):
        graph_adj = {}
        for link_id, record in self._graph_links.items():
            src, dst, bandwidth, latency = record
            if src not in graph_adj:
                graph_adj[src] = []
            if dst not in graph_adj:
                graph_adj[dst] = []
            graph_adj[src].append((dst, link_id, bandwidth, latency))
            graph_adj[dst].append((src, link_id, bandwidth, latency))
        self._graph_adj = graph_adj

    def _choose_output_port(self, candidates, packet_size, ctx, pkt=None):
        best_port = None
        best_used = None
        best_capacity = None
        feasible_ports = []
        for port in candidates:
            usage = ctx.get_port_usage(port)
            remaining = usage.capacity_bytes - usage.used_bytes
            if remaining < packet_size:
                continue
            feasible_ports.append((port, usage.used_bytes, usage.capacity_bytes))
            if best_used is None or usage.used_bytes < best_used or (
                usage.used_bytes == best_used and port < best_port
            ):
                best_used = usage.used_bytes
                best_capacity = usage.capacity_bytes
                best_port = port
        if best_port is not None:
            selected_port = best_port
            selected_used = best_used
            selected_capacity = best_capacity
            if pkt is not None and not pkt.is_ctrl:
                flow_key = (pkt.dst_node, pkt.flow_id)
                cached_port = self._flow_port_cache.get(flow_key)
                if cached_port is not None:
                    for port, used_bytes, capacity_bytes in feasible_ports:
                        if port == cached_port and used_bytes <= best_used + PATH_STICKY_SLACK_BYTES:
                            selected_port = cached_port
                            selected_used = used_bytes
                            selected_capacity = capacity_bytes
                            break
                self._flow_port_cache[flow_key] = selected_port
                self._mark_queue_feedback(
                    pkt,
                    selected_used,
                    selected_capacity,
                    packet_size,
                )
            return selected_port
        return None

    def _mark_queue_feedback(self, pkt, used_bytes, capacity_bytes, extra_bytes):
        if capacity_bytes <= 0:
            return
        custom = pkt.custom
        if not isinstance(custom, dict):
            return
        pressure = int((used_bytes + extra_bytes) * 1000 / capacity_bytes)
        if pressure < 0:
            return
        current = custom.get("q", 0)
        if not isinstance(current, int) or pressure > current:
            custom["q"] = pressure

    def _get_data_route_candidates(self, dst_node, pkt=None):
        relaxed = False
        if pkt is not None and not pkt.is_ctrl:
            custom = pkt.custom
            if isinstance(custom, dict):
                relaxed = custom.get("s", 0) >= RELAXED_ROUTE_MIN_SIZE
        cache_key = (dst_node, relaxed)
        cached = self._route_cache.get(cache_key)
        if cached is not None and cached[0] == self._graph_version:
            return cached[1]

        candidates = self._compute_widest_first_hops(dst_node, relaxed)
        self._route_cache[cache_key] = (self._graph_version, candidates)
        return candidates

    def _compute_widest_first_hops(self, dst_node, relaxed=False):
        if dst_node not in self._graph_adj or self.switch_id not in self._graph_adj:
            return []

        per_port = []
        for neighbor, link_id, bandwidth, latency in self._graph_adj.get(self.switch_id, []):
            metric = self._best_metric_from_neighbor(neighbor, dst_node, bandwidth, latency)
            if metric is not None:
                per_port.append((link_id, metric))

        if not per_port:
            return []

        best_metric = None
        for _, metric in per_port:
            if best_metric is None or self._metric_is_better(metric, best_metric):
                best_metric = metric

        result = []
        for link_id, metric in per_port:
            if self._metric_is_equal(metric, best_metric) or (
                relaxed and self._metric_is_close(metric, best_metric)
            ):
                result.append(link_id)
        return result

    def _best_metric_from_neighbor(self, start_node, dst_node, first_bw, first_latency):
        best = {start_node: (first_bw, first_latency, 1)}
        visited = {self.switch_id}

        while True:
            current = None
            current_metric = None
            for node, metric in best.items():
                if node in visited:
                    continue
                if current_metric is None or self._metric_is_better(metric, current_metric):
                    current = node
                    current_metric = metric

            if current is None:
                break
            if current == dst_node:
                return current_metric
            visited.add(current)

            current_bw, current_lat, current_hops = best[current]
            for neighbor, link_id, bandwidth, latency in self._graph_adj.get(current, []):
                new_bw = bandwidth if current_bw > bandwidth else current_bw
                new_lat = current_lat + latency
                new_hops = current_hops + 1

                old_metric = best.get(neighbor)
                new_metric = (new_bw, new_lat, new_hops)
                if old_metric is None or self._metric_is_better(new_metric, old_metric):
                    best[neighbor] = new_metric
        return None

    def _metric_is_better(self, left, right):
        if left[0] > right[0]:
            return True
        if left[0] < right[0]:
            return False
        if left[1] < right[1]:
            return True
        if left[1] > right[1]:
            return False
        return left[2] < right[2]

    def _metric_is_equal(self, left, right):
        return left[0] == right[0] and left[1] == right[1] and left[2] == right[2]

    def _metric_is_close(self, metric, best_metric):
        if metric[0] < best_metric[0] * RELAXED_ROUTE_BW_RATIO:
            return False
        allowed_latency = (
            best_metric[1] * RELAXED_ROUTE_LATENCY_FACTOR + RELAXED_ROUTE_LATENCY_EXTRA_US
        )
        return metric[1] <= allowed_latency

    def _packet_value_key(self, pkt, now):
        if pkt.is_ctrl:
            return (0, 0, -BIG_NUMBER, BIG_NUMBER, 0, 0, pkt.packet_id)

        custom = pkt.custom
        if isinstance(custom, dict):
            priority = custom.get("p", 0)
            deadline = custom.get("d", BIG_NUMBER)
            is_retx = custom.get("x", 0)
            flow_size = custom.get("s", BIG_NUMBER)
        else:
            priority = 0
            deadline = BIG_NUMBER
            is_retx = 0
            flow_size = BIG_NUMBER

        time_to_deadline = deadline - now
        urgency_threshold = FLOW_URGENCY_US
        if isinstance(flow_size, int) and flow_size < BIG_NUMBER:
            tx_fraction = (flow_size / 1250.0) * FLOW_URGENCY_TX_FRACTION
            if tx_fraction > urgency_threshold:
                urgency_threshold = tx_fraction
        if time_to_deadline <= urgency_threshold:
            return (
                1,
                0 if is_retx else 1,
                0,
                time_to_deadline,
                -priority,
                flow_size,
                pkt.seq_no,
                pkt.packet_id,
            )
        return (
            1,
            0 if is_retx else 1,
            1,
            -priority,
            flow_size,
            time_to_deadline,
            pkt.seq_no,
            pkt.packet_id,
        )

    def _packet_schedule_key(self, pkt, now, active_flow_id):
        if pkt.is_ctrl:
            return (0, 0, 0, 0, 0, 0, 0, pkt.packet_id)
        value_key = self._packet_value_key(pkt, now)
        return (
            value_key[0],
            value_key[1],
            value_key[2],
            value_key[3],
            value_key[4],
            value_key[5],
            0 if pkt.flow_id == active_flow_id else 1,
            value_key[6],
            value_key[7],
        )
