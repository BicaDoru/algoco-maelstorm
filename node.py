import json
import queue
import sys
import threading
import time
from collections import defaultdict


PFD_INTERVAL_SECONDS = 1.0
PFD_CRASH_TIMEOUT_SECONDS = 4.0


class MaelstromNode:
    def __init__(self):
        # Maelstrom identity
        self.node_id = None
        self.node_ids = []

        # Global event queue required by the project.
        self.event_queue = queue.Queue()
        self.event_queue = queue.Queue()

        # Only used to protect STDOUT writes.
        # Algorithm state is NOT protected with locks because only the event processor mutates it.
        self.stdout_lock = threading.Lock()

        # Reliable Broadcast state.
        self.correct = set()
        self.delivered = set()
        self.from_source = defaultdict(set)

        # Values delivered to the application.
        # Maelstrom expects read_ok.messages to contain the broadcasted numbers.
        self.app_messages = set()

        # PFD heartbeat state.
        self.last_heartbeat_ok = {}

    # -------------------------------------------------------------------------
    # Utility methods
    # -------------------------------------------------------------------------

    def log(self, message):
        """
        Logs must go to STDERR.

        STDOUT is reserved only for Maelstrom JSON protocol messages.
        """
        print(message, file=sys.stderr, flush=True)

    def send(self, dest, body):
        """
        PL send.

        In the book this would be a perfect link send operation.
        In Maelstrom this means writing one JSON message to STDOUT.
        """
        message = {
            "src": self.node_id,
            "dest": dest,
            "body": body
        }

        with self.stdout_lock:
            print(json.dumps(message), flush=True)

    def emit_event(self, event):
        """
        Adds a new event to the global event queue.

        This is used by the STDIN reader and by the PFD timer.
        """
        self.event_queue.put(event)

    # -------------------------------------------------------------------------
    # Threads
    # -------------------------------------------------------------------------

    def stdin_reader_loop(self):
        """
        Reads Maelstrom messages from STDIN.

        This thread does not process messages directly.
        It only wraps each received JSON message into a PL_DELIVER event.
        """
        for line in sys.stdin:
            line = line.strip()

            if not line:
                continue

            try:
                message = json.loads(line)
                self.emit_event({
                    "type": "PL_DELIVER",
                    "message": message
                })
            except Exception as exc:
                self.log(f"[STDIN] Could not parse input line: {exc}")

    def pfd_timer_loop(self):
        """
        Timer thread for the Perfect Failure Detector abstraction.

        It does not inspect or mutate algorithm state directly.
        It only puts timeout events in the global event queue.
        """
        while True:
            time.sleep(PFD_INTERVAL_SECONDS)
            self.emit_event({
                "type": "PFD_TIMEOUT",
                "time": time.monotonic()
            })

    def event_processor_loop(self):
        """
        Single event processor.

        This is the only thread that processes events and changes algorithm state.
        Therefore, no two algorithm events are processed concurrently.
        """
        while True:
            event = self.event_queue.get()

            try:
                self.handle_event(event)
            except Exception as exc:
                self.log(f"[EVENT_PROCESSOR] Error while handling {event}: {exc}")

    # -------------------------------------------------------------------------
    # Main event dispatcher
    # -------------------------------------------------------------------------

    def handle_event(self, event):
        event_type = event["type"]

        if event_type == "PL_DELIVER":
            self.handle_pl_deliver(event["message"])

        elif event_type == "PFD_TIMEOUT":
            self.handle_pfd_timeout(event["time"])

        else:
            self.log(f"[EVENT_PROCESSOR] Unknown event type: {event_type}")

    # -------------------------------------------------------------------------
    # PL layer
    # -------------------------------------------------------------------------

    def handle_pl_deliver(self, message):
        """
        PL deliver.

        All messages received from STDIN arrive here first.
        From here they are passed upward to APP, BEB, or PFD depending on type.
        """
        src = message["src"]
        body = message["body"]
        msg_type = body["type"]

        # Maelstrom / APP messages
        if msg_type == "init":
            self.handle_init(src, body)

        elif msg_type == "topology":
            self.handle_topology(src, body)

        elif msg_type == "broadcast":
            self.handle_app_broadcast(src, body)

        elif msg_type == "read":
            self.handle_app_read(src, body)

        # Internal BEB/RB message
        elif msg_type == "rb_data":
            self.handle_beb_deliver(src, body)

        # Internal PFD messages
        elif msg_type == "pfd_heartbeat":
            self.handle_pfd_heartbeat(src, body)

        elif msg_type == "pfd_heartbeat_ok":
            self.handle_pfd_heartbeat_ok(src, body)

        else:
            self.log(f"[PL] Unknown message type from {src}: {msg_type}")

    # -------------------------------------------------------------------------
    # APP layer
    # -------------------------------------------------------------------------

    def handle_init(self, src, body):
        """
        Handles Maelstrom init.

        After this event, the node knows its own id and the full process set.
        """
        self.node_id = body["node_id"]
        self.node_ids = body["node_ids"]

        self.correct = set(self.node_ids)

        now = time.monotonic()
        for node in self.node_ids:
            self.last_heartbeat_ok[node] = now

        self.log(f"[APP] init node_id={self.node_id}, node_ids={self.node_ids}")

        self.send(src, {
            "type": "init_ok",
            "in_reply_to": body["msg_id"]
        })

    def handle_topology(self, src, body):
        """
        Handles Maelstrom topology.

        For this project, BEB sends to all nodes.
        We acknowledge the topology but do not rely on it.
        """
        self.log(f"[APP] topology received: {body.get('topology')}")

        self.send(src, {
            "type": "topology_ok",
            "in_reply_to": body["msg_id"]
        })

    def handle_app_broadcast(self, src, body):
        """
        APP requests Reliable Broadcast of a number.
        """
        value = body["message"]

        self.log(f"[APP] rbBcast({value})")

        self.rb_broadcast(value)

        self.send(src, {
            "type": "broadcast_ok",
            "in_reply_to": body["msg_id"]
        })

    def handle_app_read(self, src, body):
        """
        APP asks which numbers have been reliably delivered.
        """
        self.send(src, {
            "type": "read_ok",
            "messages": sorted(self.app_messages),
            "in_reply_to": body["msg_id"]
        })

    # -------------------------------------------------------------------------
    # RB layer: Lazy Reliable Broadcast, Algorithm 3.2
    # -------------------------------------------------------------------------

    def rb_broadcast(self, value):
        """
        Implements:

            upon event < rbBroadcast | m > do
                bebBroadcast([DATA, self, m])

        The message is wrapped as rb_data(origin, message).
        """
        rb_data = {
            "type": "rb_data",
            "origin": self.node_id,
            "message": value
        }

        self.log(f"[RB] rbBroadcast({value}) -> bebBroadcast(rbData({self.node_id}, {value}))")

        self.beb_broadcast(rb_data)

    def rb_deliver(self, origin, value):
        """
        Delivers a message upward to the APP layer.

        Maelstrom read requests will later return values from self.app_messages.
        """
        self.app_messages.add(value)
        self.log(f"[RB] rbDeliver(origin={origin}, message={value})")

    def handle_rb_data(self, sender, origin, value):
        """
        Handles the RB DATA message received through BEB.

        This is the main Lazy Reliable Broadcast rule:

            upon bebDeliver(p, [DATA, s, m]) do
                if [DATA, s, m] not in delivered then
                    delivered := delivered union {[DATA, s, m]}
                    rbDeliver(s, m)
                    from[s] := from[s] union {m}
                    if s not in correct then
                        bebBroadcast([DATA, s, m])
        """
        key = (origin, value)

        if key in self.delivered:
            self.log(f"[RB] duplicate ignored: origin={origin}, message={value}, sender={sender}")
            return

        self.delivered.add(key)
        self.from_source[origin].add(value)

        self.log(f"[RB] new DATA received from sender={sender}, origin={origin}, message={value}")

        self.rb_deliver(origin, value)

        if origin not in self.correct:
            self.log(f"[RB] origin {origin} already suspected crashed; rebroadcasting message={value}")
            self.beb_broadcast({
                "type": "rb_data",
                "origin": origin,
                "message": value
            })

    # -------------------------------------------------------------------------
    # BEB layer
    # -------------------------------------------------------------------------

    def beb_broadcast(self, body):
        """
        Best Effort Broadcast.

        In the book this broadcasts to all processes using perfect links.

        Here:
        - for remote nodes, we send JSON through Maelstrom using PL send;
        - for self, we deliver locally immediately, still through the BEB handler.
        """
        if self.node_id is None:
            return

        for dest in self.node_ids:
            if dest == self.node_id:
                self.handle_beb_deliver(self.node_id, body)
            else:
                self.send(dest, body)

        self.log(f"[BEB] bebBroadcast({body})")

    def handle_beb_deliver(self, sender, body):
        """
        BEB deliver.

        This receives rb_data and passes it upward to RB.
        """
        origin = body["origin"]
        value = body["message"]

        self.log(f"[BEB] bebDeliver(sender={sender}, rbData(origin={origin}, message={value}))")

        self.handle_rb_data(sender, origin, value)

    # -------------------------------------------------------------------------
    # PFD layer
    # -------------------------------------------------------------------------

    def handle_pfd_timeout(self, now):
        """
        Handles PFD timeout event.

        This sends heartbeat messages and suspects processes that have not
        responded for longer than PFD_CRASH_TIMEOUT_SECONDS.
        """
        if self.node_id is None:
            return

        for node in list(self.correct):
            if node == self.node_id:
                continue

            last_ok = self.last_heartbeat_ok.get(node, now)

            if now - last_ok > PFD_CRASH_TIMEOUT_SECONDS:
                self.pfd_crash(node)
                continue

            self.send(node, {
                "type": "pfd_heartbeat"
            })

    def handle_pfd_heartbeat(self, src, body):
        """
        Receives a heartbeat request from another process.
        """
        self.send(src, {
            "type": "pfd_heartbeat_ok"
        })

    def handle_pfd_heartbeat_ok(self, src, body):
        """
        Receives a heartbeat reply.

        If a node is still considered correct, update its last heartbeat time.
        """
        if src in self.correct:
            self.last_heartbeat_ok[src] = time.monotonic()

    def pfd_crash(self, crashed_node):
        """
        Handles PFD crash detection.

        This implements the Lazy Reliable Broadcast crash rule:

            upon event < crash | pi > do
                correct := correct \\ {pi}
                forall m in from[pi] do
                    bebBroadcast([DATA, pi, m])
        """
        if crashed_node not in self.correct:
            return

        self.correct.remove(crashed_node)

        self.log(f"[PFD] crash detected: {crashed_node}")

        for value in list(self.from_source[crashed_node]):
            self.log(f"[RB/PFD] rebroadcasting message from crashed origin={crashed_node}, message={value}")
            self.beb_broadcast({
                "type": "rb_data",
                "origin": crashed_node,
                "message": value
            })

    # -------------------------------------------------------------------------
    # Start
    # -------------------------------------------------------------------------

    def start(self):
        reader_thread = threading.Thread(target=self.stdin_reader_loop, daemon=True)
        processor_thread = threading.Thread(target=self.event_processor_loop, daemon=True)
        timer_thread = threading.Thread(target=self.pfd_timer_loop, daemon=True)

        reader_thread.start()
        processor_thread.start()
        timer_thread.start()

        reader_thread.join()


if __name__ == "__main__":
    node = MaelstromNode()
    node.start()