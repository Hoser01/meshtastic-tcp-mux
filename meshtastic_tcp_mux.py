#!/usr/bin/env python3
"""
meshtastic-tcp-mux

Small TCP fanout/mux for Meshtastic's stream protocol.
One upstream node connection, many local downstream TCP clients.

Contact: Hoser/Chris de W0WC at info@lzarc.com for comments, suggestions, or issues.
"""

from __future__ import annotations

import argparse
import errno
import logging
import os
import queue
import select
import selectors
import signal
import socket
import struct
import sys
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Deque, Dict, Iterable, List, Optional, Tuple

from audit_stream import AuditServer, audit_record, decode_frame


def _env_bool(name: str, default: bool) -> bool:
    value = os.environ.get(name)
    if value is None:
        return default
    return value.strip().lower() in ("1", "true", "yes", "on")


# =============================================================================
# Configuration
# =============================================================================

REAL_NODE_HOST = os.environ.get("MESHTASTIC_MUX_REAL_NODE_HOST", "192.168.86.130")
REAL_NODE_PORT = int(os.environ.get("MESHTASTIC_MUX_REAL_NODE_PORT", "4403"))

LISTEN_HOST = os.environ.get("MESHTASTIC_MUX_LISTEN_HOST", "0.0.0.0")
LISTEN_PORT = int(os.environ.get("MESHTASTIC_MUX_LISTEN_PORT", "4405"))

MAX_CLIENTS = 12
CLIENT_IDLE_TIMEOUT_SECONDS = 0        # 0 disables idle timeout
CLIENT_RECV_BUFFER = 4096
UPSTREAM_RECV_BUFFER = 4096

RECONNECT_DELAY_SECONDS = 5
CONNECT_TIMEOUT_SECONDS = 8
SOCKET_KEEPALIVE = True
UPSTREAM_IDLE_TIMEOUT_SECONDS = 300   # 0 disables stale upstream recovery

OUTBOUND_DELAY_SECONDS = 0.35          # spacing between client-originated frames
OUTBOUND_QUEUE_SIZE = 500
DROP_CLIENT_IF_QUEUE_FULL = False
OUTBOUND_MAX_AGE_SECONDS = 30
UPSTREAM_SEND_TIMEOUT_SECONDS = 5

CACHE_REPLAY_TO_NEW_CLIENTS = False
CACHE_MAX_FRAMES = 512
CACHE_MAX_AGE_SECONDS = 900            # 15 minutes
CACHE_REPLAY_MAX_BYTES = 131072
CLIENT_SEND_QUEUE_MAX_BYTES = 262144

FILTER_CLIENT_ADMIN = _env_bool("MESHTASTIC_MUX_FILTER_CLIENT_ADMIN", True)
FILTER_CLIENT_CONFIG = _env_bool("MESHTASTIC_MUX_FILTER_CLIENT_CONFIG", False)
FILTER_CLIENT_MODULE_CONFIG = _env_bool("MESHTASTIC_MUX_FILTER_CLIENT_MODULE_CONFIG", False)
ALLOW_RAW_WHEN_PROTOBUF_MISSING = False # fail closed while any packet filter is enabled
BLOCK_CLIENT_DISCONNECT = True          # downstream sessions must not close the shared upstream

LOG_LEVEL = "INFO"
LOG_HEX_FRAMES = False
LOG_FRAME_SUMMARY = True

# Meshtastic stream framing used by the Python StreamInterface.
# Header is START1, START2, length MSB, length LSB, then protobuf payload.
START1 = 0x94
START2 = 0xC3
ALT_START2_VALUES = (0x93,)            # tolerated on input only; output uses START2
HEADER_LEN = 4
MAX_FRAME_SIZE = 512

SERVICE_NAME = os.environ.get("MESHTASTIC_MUX_SERVICE_NAME", "meshtastic-tcp-mux")
VERSION = "0.4.1"

HEALTH_CHECK_INTERVAL_SECONDS = 15
LISTENER_RESTART_DELAY_SECONDS = 2
LISTENER_MAX_CONSECUTIVE_FAILURES = 3
SYSTEMD_WATCHDOG_ENABLED = True

AUDIT_ENABLED = os.environ.get("MESHTASTIC_MUX_AUDIT_ENABLED", "false").lower() in ("1", "true", "yes", "on")
AUDIT_HOST = os.environ.get("MESHTASTIC_MUX_AUDIT_HOST", "127.0.0.1")
AUDIT_PORT = int(os.environ.get("MESHTASTIC_MUX_AUDIT_PORT", "4406"))
AUDIT_QUEUE_SIZE = int(os.environ.get("MESHTASTIC_MUX_AUDIT_QUEUE_SIZE", "1000"))
AUDIT_MAX_CONSUMERS = int(os.environ.get("MESHTASTIC_MUX_AUDIT_MAX_CONSUMERS", "4"))
AUDIT_SEND_TIMEOUT_SECONDS = float(os.environ.get("MESHTASTIC_MUX_AUDIT_SEND_TIMEOUT_SECONDS", "1"))


# =============================================================================
# Optional protobuf support
# =============================================================================

try:
    from meshtastic.protobuf import admin_pb2, mesh_pb2, portnums_pb2  # type: ignore
except Exception:  # pragma: no cover - intentionally broad for optional dependency
    admin_pb2 = None
    mesh_pb2 = None
    portnums_pb2 = None


# =============================================================================
# Data structures
# =============================================================================

@dataclass
class Frame:
    payload: bytes
    raw: bytes
    received_at: float = field(default_factory=time.time)


@dataclass
class Client:
    sock: socket.socket
    addr: Tuple[str, int]
    cid: int
    rxbuf: bytearray = field(default_factory=bytearray)
    connected_at: float = field(default_factory=time.time)
    last_seen: float = field(default_factory=time.time)
    frames_in: int = 0
    frames_out: int = 0
    bytes_in: int = 0
    bytes_out: int = 0
    txbuf: bytearray = field(default_factory=bytearray)
    tx_lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    @property
    def name(self) -> str:
        return f"client-{self.cid} {self.addr[0]}:{self.addr[1]}"


@dataclass
class OutboundItem:
    client_id: int
    client_addr: Tuple[str, int]
    frame: Frame


class Stats:
    def __init__(self) -> None:
        self.started_at = time.time()
        self.upstream_connects = 0
        self.upstream_disconnects = 0
        self.upstream_idle_reconnects = 0
        self.frames_from_node = 0
        self.frames_to_node = 0
        self.frames_from_clients = 0
        self.frames_to_clients = 0
        self.frames_dropped = 0
        self.frames_blocked = 0
        self.client_connects = 0
        self.client_disconnects = 0
        self.lock = threading.Lock()

    def inc(self, field_name: str, amount: int = 1) -> None:
        with self.lock:
            setattr(self, field_name, getattr(self, field_name) + amount)

    def snapshot(self) -> Dict[str, int | float]:
        with self.lock:
            return {
                "uptime_seconds": round(time.time() - self.started_at, 1),
                "upstream_connects": self.upstream_connects,
                "upstream_disconnects": self.upstream_disconnects,
                "upstream_idle_reconnects": self.upstream_idle_reconnects,
                "frames_from_node": self.frames_from_node,
                "frames_to_node": self.frames_to_node,
                "frames_from_clients": self.frames_from_clients,
                "frames_to_clients": self.frames_to_clients,
                "frames_dropped": self.frames_dropped,
                "frames_blocked": self.frames_blocked,
                "client_connects": self.client_connects,
                "client_disconnects": self.client_disconnects,
            }


# =============================================================================
# Framing
# =============================================================================

class FrameParser:
    def __init__(self, label: str) -> None:
        self.label = label

    def feed(self, buf: bytearray, data: bytes) -> List[Frame]:
        if data:
            buf.extend(data)
        frames: List[Frame] = []

        while True:
            if len(buf) < HEADER_LEN:
                break

            start_index = self._find_start(buf)
            if start_index < 0:
                if buf:
                    logging.debug("%s: discarding %d bytes while seeking frame start", self.label, len(buf))
                    del buf[:]
                break

            if start_index > 0:
                logging.debug("%s: discarding %d stray bytes", self.label, start_index)
                del buf[:start_index]

            if len(buf) < HEADER_LEN:
                break

            length = (buf[2] << 8) | buf[3]
            if length < 0 or length > MAX_FRAME_SIZE:
                logging.warning("%s: invalid frame length %d, resyncing", self.label, length)
                del buf[0]
                continue

            needed = HEADER_LEN + length
            if len(buf) < needed:
                break

            raw = bytes(buf[:needed])
            payload = bytes(buf[HEADER_LEN:needed])
            del buf[:needed]
            frames.append(Frame(payload=payload, raw=raw))

        return frames

    @staticmethod
    def _find_start(buf: bytearray) -> int:
        valid_second = (START2, *ALT_START2_VALUES)
        for idx in range(0, max(0, len(buf) - 1)):
            if buf[idx] == START1 and buf[idx + 1] in valid_second:
                return idx
        return -1


def pack_frame(payload: bytes) -> bytes:
    if len(payload) > MAX_FRAME_SIZE:
        raise ValueError(f"payload too large: {len(payload)} > {MAX_FRAME_SIZE}")
    return bytes((START1, START2)) + struct.pack(">H", len(payload)) + payload


def normalize_frame(frame: Frame) -> Frame:
    raw = pack_frame(frame.payload)
    if raw == frame.raw:
        return frame
    return Frame(payload=frame.payload, raw=raw, received_at=frame.received_at)


# =============================================================================
# Protobuf filtering / summaries
# =============================================================================

def summarize_payload(direction: str, payload: bytes) -> str:
    if not LOG_FRAME_SUMMARY:
        return ""
    if mesh_pb2 is None:
        return f"{direction} len={len(payload)}"

    try:
        if direction == "to_radio":
            msg = mesh_pb2.ToRadio()
        else:
            msg = mesh_pb2.FromRadio()
        msg.ParseFromString(payload)
        fields = [field.name for field, _value in msg.ListFields()]
        if not fields:
            return f"{direction} len={len(payload)} empty"
        return f"{direction} len={len(payload)} fields={','.join(fields)}"
    except Exception as exc:
        return f"{direction} len={len(payload)} parse_error={exc.__class__.__name__}"


def client_frame_allowed(frame: Frame) -> Tuple[bool, str]:
    """Apply policy to a complete ToRadio frame.

    ``disconnect`` belongs to a TCP/API session, not to an RF packet.  Passing a
    downstream disconnect through a mux tears down the single shared radio
    connection, so it is always handled locally when configured.
    """
    if mesh_pb2 is not None:
        try:
            msg = mesh_pb2.ToRadio()
            msg.ParseFromString(frame.payload)
            if BLOCK_CLIENT_DISCONNECT and msg.HasField("disconnect"):
                return False, "downstream disconnect handled locally"
        except Exception as exc:
            if not ALLOW_RAW_WHEN_PROTOBUF_MISSING:
                return False, f"unparsed protobuf blocked: {exc.__class__.__name__}"
    elif BLOCK_CLIENT_DISCONNECT and _protobuf_has_field(frame.payload, 4):
        return False, "downstream disconnect handled locally"

    if not (FILTER_CLIENT_ADMIN or FILTER_CLIENT_CONFIG or FILTER_CLIENT_MODULE_CONFIG):
        return True, "allowed"

    if mesh_pb2 is None:
        if ALLOW_RAW_WHEN_PROTOBUF_MISSING:
            return True, "protobuf unavailable, raw allowed"
        return False, "protobuf unavailable"

    try:
        msg = mesh_pb2.ToRadio()
        msg.ParseFromString(frame.payload)
    except Exception as exc:
        if ALLOW_RAW_WHEN_PROTOBUF_MISSING:
            return True, f"unparsed protobuf allowed: {exc.__class__.__name__}"
        return False, f"unparsed protobuf blocked: {exc.__class__.__name__}"

    blocked: List[str] = []
    if msg.HasField("packet") and msg.packet.HasField("decoded"):
        decoded = msg.packet.decoded
        if portnums_pb2 is not None and decoded.portnum == portnums_pb2.ADMIN_APP:
            admin_variant = "admin"
            if admin_pb2 is not None:
                try:
                    admin = admin_pb2.AdminMessage()
                    admin.ParseFromString(decoded.payload)
                    admin_variant = admin.WhichOneof("payload_variant") or "admin"
                except Exception:
                    admin_variant = "unparsed_admin"
            if FILTER_CLIENT_ADMIN:
                blocked.append(admin_variant)
            elif FILTER_CLIENT_CONFIG and admin_variant == "set_config":
                blocked.append(admin_variant)
            elif FILTER_CLIENT_MODULE_CONFIG and admin_variant == "set_module_config":
                blocked.append(admin_variant)

    if blocked:
        return False, "blocked fields: " + ",".join(blocked)
    return True, "allowed"


def _protobuf_has_field(payload: bytes, wanted: int) -> bool:
    """Small fail-safe protobuf wire scanner used when Meshtastic is absent."""
    pos = 0
    try:
        while pos < len(payload):
            key, pos = _read_varint(payload, pos)
            field, wire = key >> 3, key & 7
            if field == wanted:
                return True
            if wire == 0:
                _value, pos = _read_varint(payload, pos)
            elif wire == 1:
                pos += 8
            elif wire == 2:
                size, pos = _read_varint(payload, pos)
                pos += size
            elif wire == 5:
                pos += 4
            else:
                return False
            if pos > len(payload):
                return False
    except (IndexError, ValueError):
        return False
    return False


def _read_varint(payload: bytes, pos: int) -> Tuple[int, int]:
    value = 0
    for shift in range(0, 70, 7):
        if pos >= len(payload):
            raise IndexError
        byte = payload[pos]
        pos += 1
        value |= (byte & 0x7f) << shift
        if not byte & 0x80:
            return value, pos
    raise ValueError("varint too long")


# =============================================================================
# Socket helpers
# =============================================================================

def set_common_sockopts(sock: socket.socket) -> None:
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    if SOCKET_KEEPALIVE:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)


def close_quietly(sock: socket.socket) -> None:
    try:
        sock.shutdown(socket.SHUT_RDWR)
    except Exception:
        pass
    try:
        sock.close()
    except Exception:
        pass


def safe_disconnect_reason(reason: str) -> str:
    value = reason.lower()
    if value in ("closed", "idle timeout", "service stopping", "listener restarting"):
        return value.replace(" ", "_")
    if "queue" in value:
        return "queue_limit"
    if "send" in value or "broken pipe" in value:
        return "send_failure"
    return "socket_error"


def send_all(sock: socket.socket, data: bytes) -> None:
    view = memoryview(data)
    while view:
        sent = sock.send(view)
        if sent == 0:
            raise ConnectionError("socket send returned 0")
        view = view[sent:]


def send_all_with_deadline(sock: socket.socket, data: bytes, timeout: float) -> None:
    """Send without changing socket-wide timeout state used by the reader."""
    view = memoryview(data)
    deadline = time.monotonic() + timeout
    while view:
        try:
            sent = sock.send(view, socket.MSG_DONTWAIT)
            if sent == 0:
                raise ConnectionError("socket send returned 0")
            view = view[sent:]
        except BlockingIOError:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("socket send deadline exceeded")
            _readable, writable, _errors = select.select([], [sock], [sock], remaining)
            if not writable:
                raise TimeoutError("socket send deadline exceeded")


# =============================================================================
# Mux service
# =============================================================================

class MeshtasticTcpMux:
    def __init__(self) -> None:
        self.stop_event = threading.Event()
        self.exit_event = threading.Event()
        self.exit_code = 0
        self.outbound: queue.Queue[OutboundItem] = queue.Queue(maxsize=OUTBOUND_QUEUE_SIZE)
        self.clients: Dict[int, Client] = {}
        self.clients_lock = threading.RLock()
        self.selector_lock = threading.RLock()
        self.cache: Deque[Frame] = deque(maxlen=CACHE_MAX_FRAMES)
        self.cache_lock = threading.Lock()
        self.stats = Stats()
        self._next_client_id = 1
        self._upstream_sock: Optional[socket.socket] = None
        self._upstream_lock = threading.Lock()
        self._upstream_connected = threading.Event()
        self._upstream_state = "starting"
        self._upstream_last_rx_monotonic: Optional[float] = None
        self._listen_sock: Optional[socket.socket] = None
        self._listener_selector: Optional[selectors.BaseSelector] = None
        self._listener_thread: Optional[threading.Thread] = None
        self._upstream_thread: Optional[threading.Thread] = None
        self._outbound_thread: Optional[threading.Thread] = None
        self._status_thread: Optional[threading.Thread] = None
        self._health_thread: Optional[threading.Thread] = None
        self._watchdog_thread: Optional[threading.Thread] = None
        self._thread_lock = threading.RLock()
        self._listener_progress_monotonic = time.monotonic()
        self._local_node_num: Optional[int] = None
        self.audit: Optional[AuditServer] = None
        if AUDIT_ENABLED:
            self.audit = AuditServer(
                AUDIT_HOST,
                AUDIT_PORT,
                AUDIT_QUEUE_SIZE,
                AUDIT_MAX_CONSUMERS,
                AUDIT_SEND_TIMEOUT_SECONDS,
            )

    def run(self) -> int:
        self._print_startup()

        if self.audit is not None:
            self.audit.start()

        self._upstream_thread = self._start_thread("upstream", self._upstream_loop)
        self._start_listener_thread()
        self._outbound_thread = self._start_thread("outbound", self._outbound_loop)
        self._status_thread = self._start_thread("status", self._status_loop)
        self._health_thread = self._start_thread("health", self._health_loop)
        self._watchdog_thread = self._start_thread("watchdog", self._watchdog_loop)

        try:
            while not self.stop_event.is_set() and not self.exit_event.is_set():
                time.sleep(0.25)
        except KeyboardInterrupt:
            logging.info("interrupt received")
        finally:
            self.stop()
            for thread in self._all_threads():
                thread.join(timeout=3)

        logging.info("stopped")
        return self.exit_code

    def _start_thread(self, name: str, target: object) -> threading.Thread:
        thread = threading.Thread(target=target, name=name, daemon=True)
        thread.start()
        return thread

    def _all_threads(self) -> List[threading.Thread]:
        with self._thread_lock:
            return [
                thread
                for thread in (
                    self._upstream_thread,
                    self._listener_thread,
                    self._outbound_thread,
                    self._status_thread,
                    self._health_thread,
                    self._watchdog_thread,
                )
                if thread is not None
            ]

    def _start_listener_thread(self) -> bool:
        with self._thread_lock:
            if self._listener_thread is not None and self._listener_thread.is_alive():
                return True
            logging.info("listener thread started")
            self._listener_thread = self._start_thread("listener", self._server_loop_supervisor)
            return True

    def _request_exit(self, code: int, reason: str) -> None:
        if not self.exit_event.is_set():
            logging.error("exiting for systemd restart: %s", reason)
        self.exit_code = code
        self.exit_event.set()
        self.stop_event.set()

    def stop(self) -> None:
        self.stop_event.set()
        if self.audit is not None:
            self.audit.stop()
        with self._upstream_lock:
            if self._upstream_sock is not None:
                close_quietly(self._upstream_sock)
                self._upstream_sock = None
                self._upstream_connected.clear()
            self._upstream_state = "stopped"
        with self.selector_lock:
            selector = self._listener_selector
            self._close_all_clients(selector, "service stopping")
            if self._listen_sock is not None:
                close_quietly(self._listen_sock)
                self._listen_sock = None

    def _print_startup(self) -> None:
        logging.info("%s starting", SERVICE_NAME)
        logging.info("upstream node: %s:%d", REAL_NODE_HOST, REAL_NODE_PORT)
        logging.info("listen: %s:%d", LISTEN_HOST, LISTEN_PORT)
        logging.info("max clients: %d", MAX_CLIENTS)
        logging.info(
            "upstream idle watchdog: %s",
            f"{UPSTREAM_IDLE_TIMEOUT_SECONDS}s" if UPSTREAM_IDLE_TIMEOUT_SECONDS > 0 else "off",
        )
        logging.info("cache replay: %s", "on" if CACHE_REPLAY_TO_NEW_CLIENTS else "off")
        logging.info("client admin filter: %s", "on" if FILTER_CLIENT_ADMIN else "off")
        logging.info(
            "audit stream: %s%s",
            "on" if self.audit is not None else "off",
            f" ({AUDIT_HOST}:{AUDIT_PORT})" if self.audit is not None else "",
        )
        if mesh_pb2 is None:
            logging.error("meshtastic protobuf package unavailable; enabled packet filters fail closed")

    def _upstream_loop(self) -> None:
        parser = FrameParser("upstream")
        rxbuf = bytearray()

        while not self.stop_event.is_set():
            sock: Optional[socket.socket] = None
            try:
                with self._upstream_lock:
                    self._upstream_state = "reconnecting"
                sock = self._connect_upstream()
                with self._upstream_lock:
                    self._upstream_sock = sock
                    self._upstream_state = "connected"
                    self._upstream_last_rx_monotonic = time.monotonic()
                    self._upstream_connected.set()
                self.stats.inc("upstream_connects")
                self._audit("upstream_connected", disposition="connected")
                rxbuf.clear()

                while not self.stop_event.is_set():
                    data = sock.recv(UPSTREAM_RECV_BUFFER)
                    if not data:
                        raise ConnectionError("upstream closed")
                    with self._upstream_lock:
                        if self._upstream_sock is sock:
                            self._upstream_last_rx_monotonic = time.monotonic()
                    for frame in parser.feed(rxbuf, data):
                        self._handle_upstream_frame(frame)

            except Exception as exc:
                if not self.stop_event.is_set():
                    logging.warning("upstream disconnected: %s", exc)
                    self._audit(
                        "upstream_disconnected",
                        disposition="failed",
                        error=exc.__class__.__name__,
                    )
                self.stats.inc("upstream_disconnects")
            finally:
                with self._upstream_lock:
                    if self._upstream_sock is sock:
                        self._upstream_sock = None
                        self._upstream_last_rx_monotonic = None
                        self._upstream_connected.clear()
                    if not self.stop_event.is_set():
                        self._upstream_state = "reconnecting"
                if sock is not None:
                    close_quietly(sock)

            if not self.stop_event.is_set():
                time.sleep(RECONNECT_DELAY_SECONDS)

        with self._upstream_lock:
            self._upstream_state = "stopped"

    def _connect_upstream(self) -> socket.socket:
        logging.info("connecting to upstream %s:%d", REAL_NODE_HOST, REAL_NODE_PORT)
        sock = socket.create_connection((REAL_NODE_HOST, REAL_NODE_PORT), timeout=CONNECT_TIMEOUT_SECONDS)
        set_common_sockopts(sock)
        sock.settimeout(None)
        logging.info("connected to upstream")
        return sock

    def _handle_upstream_frame(self, frame: Frame) -> None:
        frame = normalize_frame(frame)
        self.stats.inc("frames_from_node")
        metadata, parsed = decode_frame("radio_to_clients", frame.payload)
        if parsed is not None and parsed.HasField("my_info"):
            self._local_node_num = int(parsed.my_info.my_node_num)
        event = "queue_status" if parsed is not None and parsed.HasField("queueStatus") else "radio_frame"
        self._audit(event, "radio_to_clients", "forwarded", **metadata)
        self._cache_frame(frame)

        summary = summarize_payload("from_radio", frame.payload)
        if summary:
            logging.debug("node -> clients: %s", summary)
        if LOG_HEX_FRAMES:
            logging.debug("node frame: %s", frame.raw.hex())

        self._broadcast(frame.raw)

    def _cache_frame(self, frame: Frame) -> None:
        if not CACHE_REPLAY_TO_NEW_CLIENTS:
            return
        with self.cache_lock:
            self.cache.append(frame)

    def _server_loop_supervisor(self) -> None:
        failures = 0
        while not self.stop_event.is_set():
            try:
                self._server_loop()
                failures = 0
            except Exception:
                failures += 1
                logging.exception("listener thread crashed")
                if failures >= LISTENER_MAX_CONSECUTIVE_FAILURES:
                    self._request_exit(1, "listener failed repeatedly")
                    break
                logging.info("restarting listener thread")
                time.sleep(LISTENER_RESTART_DELAY_SECONDS)
        logging.info("listener thread stopped")

    def _server_loop(self) -> None:
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        set_common_sockopts(server)
        server.bind((LISTEN_HOST, LISTEN_PORT))
        server.listen(MAX_CLIENTS)
        server.setblocking(False)

        selector = selectors.DefaultSelector()
        self._safe_register(selector, server, selectors.EVENT_READ, "server")
        parser = FrameParser("client")

        with self.selector_lock:
            self._listen_sock = server
            self._listener_selector = selector

        logging.info("listen socket bound to %s:%d", LISTEN_HOST, LISTEN_PORT)

        try:
            while not self.stop_event.is_set():
                with self.selector_lock:
                    events = selector.select(timeout=0.5)
                self._listener_progress_monotonic = time.monotonic()
                for key, mask in events:
                    if key.data == "server":
                        self._accept_client(server, selector)
                    else:
                        client: Client = key.data
                        if mask & selectors.EVENT_READ:
                            self._read_client(client, selector, parser)
                        if mask & selectors.EVENT_WRITE:
                            self._write_client(client, selector)
                self._drop_idle_clients(selector)
        finally:
            logging.info("listener loop cleaning up")
            with self.selector_lock:
                self._close_all_clients(selector, "listener restarting")
                self._safe_unregister(selector, server)
                close_quietly(server)
                if self._listen_sock is server:
                    self._listen_sock = None
                if self._listener_selector is selector:
                    self._listener_selector = None
                selector.close()

    def _safe_register(
        self,
        selector: selectors.BaseSelector,
        sock: socket.socket,
        events: int,
        data: object,
    ) -> None:
        with self.selector_lock:
            try:
                selector.get_key(sock)
                logging.warning("socket already registered, unregistering first")
                selector.unregister(sock)
            except KeyError:
                pass
            selector.register(sock, events, data=data)

    def _safe_unregister(self, selector: selectors.BaseSelector, sock: socket.socket) -> None:
        try:
            selector.unregister(sock)
        except KeyError:
            pass
        except Exception as exc:
            logging.debug("socket unregister failed: %s", exc)

    def _accept_client(self, server: socket.socket, selector: selectors.BaseSelector) -> None:
        try:
            sock, addr = server.accept()
        except OSError as exc:
            if exc.errno not in (errno.EAGAIN, errno.EWOULDBLOCK):
                logging.warning("accept failed: %s", exc)
            return

        with self.clients_lock:
            if len(self.clients) >= MAX_CLIENTS:
                logging.warning("rejecting client %s:%d; max clients reached", addr[0], addr[1])
                close_quietly(sock)
                return

            cid = self._next_client_id
            self._next_client_id += 1
            client = Client(sock=sock, addr=addr, cid=cid)
            self.clients[cid] = client

        set_common_sockopts(sock)
        sock.setblocking(False)
        try:
            self._safe_register(selector, sock, selectors.EVENT_READ, client)
        except Exception:
            with self.clients_lock:
                self.clients.pop(client.cid, None)
            close_quietly(sock)
            logging.exception("failed registering %s", client.name)
            raise
        self.stats.inc("client_connects")
        logging.info("%s connected", client.name)
        self._audit("client_connected", client_id=client.cid, disposition="connected")

        if CACHE_REPLAY_TO_NEW_CLIENTS:
            self._replay_cache(client, selector)

    def _read_client(self, client: Client, selector: selectors.BaseSelector, parser: FrameParser) -> None:
        try:
            data = client.sock.recv(CLIENT_RECV_BUFFER)
            if not data:
                self._disconnect_client(client, selector, "closed")
                return

            client.last_seen = time.time()
            client.bytes_in += len(data)

            for frame in parser.feed(client.rxbuf, data):
                self._handle_client_frame(client, selector, frame)

        except ConnectionError as exc:
            self._disconnect_client(client, selector, str(exc))
        except OSError as exc:
            self._disconnect_client(client, selector, str(exc))

    def _handle_client_frame(self, client: Client, selector: selectors.BaseSelector, frame: Frame) -> None:
        frame = normalize_frame(frame)
        client.frames_in += 1
        self.stats.inc("frames_from_clients")

        allowed, reason = client_frame_allowed(frame)
        summary = summarize_payload("to_radio", frame.payload)
        metadata, _parsed = decode_frame("client_to_radio", frame.payload)
        metadata = self._enrich_outbound_metadata(metadata)

        if not allowed:
            self.stats.inc("frames_blocked")
            logging.warning("%s blocked: %s (%s)", client.name, reason, summary)
            self._audit(
                "client_frame_blocked",
                "client_to_radio",
                "blocked",
                client_id=client.cid,
                policy_reason=reason,
                **metadata,
            )
            return

        if summary:
            logging.debug("%s -> node: %s", client.name, summary)
        if LOG_HEX_FRAMES:
            logging.debug("%s frame: %s", client.name, frame.raw.hex())

        item = OutboundItem(client_id=client.cid, client_addr=client.addr, frame=frame)
        try:
            self.outbound.put_nowait(item)
            self._audit(
                "client_frame",
                "client_to_radio",
                "queued",
                client_id=client.cid,
                **metadata,
            )
        except queue.Full:
            self.stats.inc("frames_dropped")
            logging.warning("outbound queue full; dropping frame from %s", client.name)
            self._audit(
                "forwarding_error",
                "client_to_radio",
                "failed",
                client_id=client.cid,
                error="OutboundQueueFull",
                **metadata,
            )
            if DROP_CLIENT_IF_QUEUE_FULL:
                self._disconnect_client(client, selector, "outbound queue full")

    def _disconnect_client(
        self,
        client: Client,
        selector: Optional[selectors.BaseSelector],
        reason: str,
    ) -> None:
        with self.clients_lock:
            existing = self.clients.pop(client.cid, None)
        if existing is None:
            return
        active_selector = selector
        if active_selector is None:
            with self.selector_lock:
                active_selector = self._listener_selector
        if active_selector is not None:
            with self.selector_lock:
                self._safe_unregister(active_selector, client.sock)
        close_quietly(client.sock)
        self.stats.inc("client_disconnects")
        logging.info("%s disconnected: %s", client.name, reason)
        self._audit(
            "client_disconnected",
            client_id=client.cid,
            disposition="disconnected",
            reason=safe_disconnect_reason(reason),
        )

    def _close_all_clients(self, selector: Optional[selectors.BaseSelector], reason: str) -> None:
        with self.clients_lock:
            clients = list(self.clients.values())
            self.clients.clear()
        for client in clients:
            if selector is not None:
                self._safe_unregister(selector, client.sock)
            close_quietly(client.sock)
            self.stats.inc("client_disconnects")
            logging.info("%s disconnected: %s", client.name, reason)
            self._audit(
                "client_disconnected",
                client_id=client.cid,
                disposition="disconnected",
                reason="service_or_listener_close",
            )

    def _drop_idle_clients(self, selector: selectors.BaseSelector) -> None:
        if CLIENT_IDLE_TIMEOUT_SECONDS <= 0:
            return
        now = time.time()
        with self.clients_lock:
            clients = list(self.clients.values())
        for client in clients:
            if now - client.last_seen > CLIENT_IDLE_TIMEOUT_SECONDS:
                self._disconnect_client(client, selector, "idle timeout")

    def _replay_cache(self, client: Client, selector: selectors.BaseSelector) -> None:
        cutoff = time.time() - CACHE_MAX_AGE_SECONDS
        with self.cache_lock:
            frames = [frame for frame in self.cache if frame.received_at >= cutoff]

        if not frames:
            return

        replay: List[bytes] = []
        replay_bytes = 0
        for frame in reversed(frames):
            if replay_bytes + len(frame.raw) > CACHE_REPLAY_MAX_BYTES:
                break
            replay.append(frame.raw)
            replay_bytes += len(frame.raw)
        replay.reverse()
        for raw in replay:
            if not self._queue_client_data(client, raw, selector):
                return
        logging.info("queued %d cached frames (%d bytes) for %s", len(replay), replay_bytes, client.name)

    def _broadcast(self, data: bytes) -> None:
        with self.clients_lock:
            clients = list(self.clients.values())

        for client in clients:
            self._queue_client_data(client, data, None)

    def _queue_client_data(
        self,
        client: Client,
        data: bytes,
        selector: Optional[selectors.BaseSelector],
    ) -> bool:
        queue_full = False
        with client.tx_lock:
            if len(client.txbuf) + len(data) > CLIENT_SEND_QUEUE_MAX_BYTES:
                queue_full = True
            else:
                was_empty = not client.txbuf
                client.txbuf.extend(data)
        if queue_full:
            self.stats.inc("frames_dropped")
            self._disconnect_client(client, selector, "slow client send queue full")
            return False
        if not was_empty:
            return True
        active_selector = selector or self._listener_selector
        if active_selector is not None:
            with self.selector_lock:
                try:
                    active_selector.modify(client.sock, selectors.EVENT_READ | selectors.EVENT_WRITE, client)
                except Exception:
                    self._disconnect_client(client, active_selector, "send queue registration failed")
                    return False
        return True

    def _write_client(self, client: Client, selector: selectors.BaseSelector) -> None:
        with client.tx_lock:
            has_data = bool(client.txbuf)
        if not has_data:
            try:
                with self.selector_lock:
                    with client.tx_lock:
                        events = selectors.EVENT_READ
                        if client.txbuf:
                            events |= selectors.EVENT_WRITE
                    selector.modify(client.sock, events, client)
            except Exception:
                self._disconnect_client(client, selector, "write interest update failed")
            return
        try:
            with client.tx_lock:
                sent = client.sock.send(client.txbuf)
                if sent <= 0:
                    raise ConnectionError("socket send returned 0")
                del client.txbuf[:sent]
            client.bytes_out += sent
            with self.selector_lock:
                with client.tx_lock:
                    drained = not client.txbuf
                if drained:
                    selector.modify(client.sock, selectors.EVENT_READ, client)
            if drained:
                client.frames_out += 1
                self.stats.inc("frames_to_clients")
        except BlockingIOError:
            return
        except Exception as exc:
            self._disconnect_client(client, selector, f"send failed: {exc}")

    def _outbound_loop(self) -> None:
        while not self.stop_event.is_set():
            try:
                item = self.outbound.get(timeout=0.5)
            except queue.Empty:
                continue

            try:
                age = time.time() - item.frame.received_at
                if age > OUTBOUND_MAX_AGE_SECONDS:
                    raise TimeoutError(f"queued frame expired after {age:.1f}s")
                if not self._upstream_connected.wait(OUTBOUND_MAX_AGE_SECONDS - age):
                    raise TimeoutError("upstream unavailable before frame deadline")
                self._send_to_upstream(item)
                self.stats.inc("frames_to_node")
                metadata, _parsed = decode_frame("client_to_radio", item.frame.payload)
                metadata = self._enrich_outbound_metadata(metadata)
                self._audit(
                    "forward_result",
                    "client_to_radio",
                    "forwarded",
                    client_id=item.client_id,
                    **metadata,
                )
            except Exception as exc:
                self.stats.inc("frames_dropped")
                logging.warning(
                    "failed sending frame from client-%d %s:%d to upstream: %s",
                    item.client_id,
                    item.client_addr[0],
                    item.client_addr[1],
                    exc,
                )
                metadata, _parsed = decode_frame("client_to_radio", item.frame.payload)
                metadata = self._enrich_outbound_metadata(metadata)
                self._audit(
                    "forward_result",
                    "client_to_radio",
                    "failed",
                    client_id=item.client_id,
                    error=exc.__class__.__name__,
                    **metadata,
                )
            finally:
                if OUTBOUND_DELAY_SECONDS > 0:
                    time.sleep(OUTBOUND_DELAY_SECONDS)

    def _send_to_upstream(self, item: OutboundItem) -> None:
        with self._upstream_lock:
            sock = self._upstream_sock
        if sock is None:
            raise ConnectionError("upstream is not connected")
        send_all_with_deadline(sock, item.frame.raw, UPSTREAM_SEND_TIMEOUT_SECONDS)

    def _health_snapshot(self) -> Dict[str, object]:
        with self._thread_lock:
            listener_alive = self._listener_thread is not None and self._listener_thread.is_alive()
            upstream_alive = self._upstream_thread is not None and self._upstream_thread.is_alive()
        with self.clients_lock:
            client_count = len(self.clients)
        with self._upstream_lock:
            upstream_state = self._upstream_state
            upstream_connected = self._upstream_sock is not None
            upstream_rx_age = (
                max(0.0, time.monotonic() - self._upstream_last_rx_monotonic)
                if self._upstream_last_rx_monotonic is not None
                else None
            )
        listening = self._listen_socket_bound()
        return {
            "listener_alive": listener_alive,
            "upstream_alive": upstream_alive,
            "listening": listening,
            "client_count": client_count,
            "upstream_state": upstream_state,
            "upstream_connected": upstream_connected,
            "upstream_rx_age_seconds": upstream_rx_age,
        }

    def _reconnect_idle_upstream(self) -> bool:
        """Break a half-open radio session after prolonged receive inactivity."""
        if UPSTREAM_IDLE_TIMEOUT_SECONDS <= 0:
            return False

        with self._upstream_lock:
            sock = self._upstream_sock
            last_rx = self._upstream_last_rx_monotonic
            if sock is None or last_rx is None:
                return False
            idle_age = time.monotonic() - last_rx
            if idle_age < UPSTREAM_IDLE_TIMEOUT_SECONDS:
                return False

            # Leave ownership with the upstream loop, but invalidate progress so
            # another health pass cannot trip the same connection twice. Closing
            # the socket unblocks recv(), which then performs normal cleanup and
            # reconnects without disturbing downstream client sessions.
            self._upstream_last_rx_monotonic = None
            self._upstream_state = "idle-reconnecting"
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            close_quietly(sock)

        self.stats.inc("upstream_idle_reconnects")
        logging.warning(
            "upstream receive idle for %.1fs (limit=%ss); forcing reconnect",
            idle_age,
            UPSTREAM_IDLE_TIMEOUT_SECONDS,
        )
        self._audit(
            "upstream_idle_timeout",
            disposition="reconnecting",
            idle_seconds=round(idle_age, 1),
            timeout_seconds=UPSTREAM_IDLE_TIMEOUT_SECONDS,
        )
        return True

    def _listen_socket_bound(self) -> bool:
        with self.selector_lock:
            sock = self._listen_sock
            if sock is None or sock.fileno() < 0:
                return False
            try:
                host, port = sock.getsockname()[:2]
            except OSError:
                return False
        return port == LISTEN_PORT and (LISTEN_HOST in ("0.0.0.0", host) or host == LISTEN_HOST)

    def _health_loop(self) -> None:
        self._systemd_notify("READY=1\nSTATUS=meshtastic-tcp-mux running")
        while not self.stop_event.wait(HEALTH_CHECK_INTERVAL_SECONDS):
            self._reconnect_idle_upstream()
            health = self._health_snapshot()
            if not health["listener_alive"]:
                logging.error("health check failed: listener thread dead")
                logging.info("restarting listener thread")
                try:
                    self._start_listener_thread()
                except Exception:
                    logging.exception("listener restart failed")
                    self._request_exit(1, "listener thread could not be restarted")
                    break
                continue

            if not health["listening"]:
                logging.error("health check failed: port %d not listening", LISTEN_PORT)
                self._request_exit(1, "listener thread alive but listen socket is not bound")
                break

            if not health["upstream_alive"]:
                logging.error("health check failed: upstream thread dead")
                self._request_exit(1, "upstream thread died")
                break

            upstream_state = str(health["upstream_state"])
            if upstream_state not in ("connected", "reconnecting", "idle-reconnecting"):
                logging.warning("health check warning: upstream state is %s", upstream_state)

            self._systemd_notify(
                f"STATUS=listener_alive={health['listener_alive']} "
                f"upstream_alive={health['upstream_alive']} "
                f"listening={health['listening']} "
                f"client_count={health['client_count']} "
                f"upstream_state={upstream_state}"
            )

    def _watchdog_loop(self) -> None:
        """Pet systemd independently of socket, cache, selector, and stats locks."""
        interval = max(1.0, min(10.0, HEALTH_CHECK_INTERVAL_SECONDS / 2))
        while not self.stop_event.wait(interval):
            listener = self._listener_thread
            progress_age = time.monotonic() - self._listener_progress_monotonic
            if listener is not None and listener.is_alive() and progress_age < HEALTH_CHECK_INTERVAL_SECONDS:
                self._systemd_notify("WATCHDOG=1")
            else:
                logging.error(
                    "watchdog not notified: listener_alive=%s progress_age=%.1fs",
                    listener is not None and listener.is_alive(),
                    progress_age,
                )

    def _systemd_notify(self, message: str) -> None:
        if not SYSTEMD_WATCHDOG_ENABLED:
            return
        notify_socket = os.environ.get("NOTIFY_SOCKET")
        if not notify_socket:
            return
        addr: str | bytes = notify_socket
        if notify_socket.startswith("@"):
            addr = "\0" + notify_socket[1:]
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        try:
            sock.connect(addr)
            sock.sendall(message.encode("utf-8"))
        except Exception as exc:
            logging.debug("systemd notify failed: %s", exc)
        finally:
            sock.close()

    def _status_loop(self) -> None:
        while not self.stop_event.is_set():
            time.sleep(60)
            if self.stop_event.is_set():
                break
            snap = self.stats.snapshot()
            health = self._health_snapshot()
            audit = self.audit.snapshot() if self.audit is not None else {
                "audit_consumers": 0,
                "audit_events": 0,
                "audit_dropped": 0,
            }
            logging.info(
                "status: up=%ss listener_alive=%s upstream_alive=%s listening=%s client_count=%d upstream_state=%s upstream_rx_age=%s idle_reconnects=%d node_rx=%d node_tx=%d client_rx=%d client_tx=%d blocked=%d dropped=%d audit_consumers=%d audit_events=%d audit_dropped=%d",
                snap["uptime_seconds"],
                health["listener_alive"],
                health["upstream_alive"],
                health["listening"],
                health["client_count"],
                health["upstream_state"],
                f"{health['upstream_rx_age_seconds']:.1f}s" if health["upstream_rx_age_seconds"] is not None else "n/a",
                snap["upstream_idle_reconnects"],
                snap["frames_from_node"],
                snap["frames_to_node"],
                snap["frames_from_clients"],
                snap["frames_to_clients"],
                snap["frames_blocked"],
                snap["frames_dropped"],
                audit["audit_consumers"],
                audit["audit_events"],
                audit["audit_dropped"],
            )

    def _audit(
        self,
        event: str,
        direction: Optional[str] = None,
        disposition: Optional[str] = None,
        **values: object,
    ) -> None:
        if self.audit is not None:
            self.audit.emit(audit_record(event, direction, disposition, **values))

    def _enrich_outbound_metadata(self, metadata: Dict[str, object]) -> Dict[str, object]:
        """Resolve Meshtastic's local-source sentinel while marking provenance."""
        if metadata.get("from_node") != 0 or self._local_node_num is None:
            return metadata
        enriched = dict(metadata)
        source = self._local_node_num
        packet_id = int(enriched.get("packet_id", 0))
        enriched["from_node"] = source
        enriched["from_id"] = f"!{source & 0xffffffff:08x}"
        enriched["source_inferred_from_upstream"] = True
        enriched["correlation_id"] = f"packet:{source & 0xffffffff:08x}:{packet_id & 0xffffffff:08x}"
        return enriched


# =============================================================================
# CLI / main
# =============================================================================

def configure_logging(level: str) -> None:
    numeric = getattr(logging, level.upper(), logging.INFO)
    logging.basicConfig(
        level=numeric,
        format="%(asctime)s %(levelname)-8s %(threadName)s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


def parse_args(argv: Iterable[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Meshtastic TCP fanout/mux")
    parser.add_argument("--check", action="store_true", help="show effective config and exit")
    parser.add_argument("--debug", action="store_true", help="set log level to DEBUG")
    parser.add_argument("--version", action="store_true", help="show version and exit")
    return parser.parse_args(list(argv))


def show_config() -> None:
    print(f"SERVICE_NAME={SERVICE_NAME}")
    print(f"VERSION={VERSION}")
    print(f"REAL_NODE_HOST={REAL_NODE_HOST}")
    print(f"REAL_NODE_PORT={REAL_NODE_PORT}")
    print(f"LISTEN_HOST={LISTEN_HOST}")
    print(f"LISTEN_PORT={LISTEN_PORT}")
    print(f"MAX_CLIENTS={MAX_CLIENTS}")
    print(f"CACHE_REPLAY_TO_NEW_CLIENTS={CACHE_REPLAY_TO_NEW_CLIENTS}")
    print(f"FILTER_CLIENT_ADMIN={FILTER_CLIENT_ADMIN}")
    print(f"FILTER_CLIENT_CONFIG={FILTER_CLIENT_CONFIG}")
    print(f"FILTER_CLIENT_MODULE_CONFIG={FILTER_CLIENT_MODULE_CONFIG}")
    print(f"HEALTH_CHECK_INTERVAL_SECONDS={HEALTH_CHECK_INTERVAL_SECONDS}")
    print(f"UPSTREAM_IDLE_TIMEOUT_SECONDS={UPSTREAM_IDLE_TIMEOUT_SECONDS}")
    print(f"SYSTEMD_WATCHDOG_ENABLED={SYSTEMD_WATCHDOG_ENABLED}")
    print(f"AUDIT_ENABLED={AUDIT_ENABLED}")
    print(f"AUDIT_HOST={AUDIT_HOST}")
    print(f"AUDIT_PORT={AUDIT_PORT}")
    print(f"AUDIT_QUEUE_SIZE={AUDIT_QUEUE_SIZE}")
    print(f"AUDIT_MAX_CONSUMERS={AUDIT_MAX_CONSUMERS}")
    print(f"START1=0x{START1:02X}")
    print(f"START2=0x{START2:02X}")
    print(f"ALT_START2_VALUES={[hex(v) for v in ALT_START2_VALUES]}")
    print(f"protobuf_available={mesh_pb2 is not None}")


def install_signal_handlers(service: MeshtasticTcpMux) -> None:
    def handler(_signum: int, _frame: object) -> None:
        logging.info("signal received, shutting down")
        service.stop()

    signal.signal(signal.SIGTERM, handler)
    signal.signal(signal.SIGINT, handler)


def main(argv: Iterable[str] = sys.argv[1:]) -> int:
    args = parse_args(argv)
    configure_logging("DEBUG" if args.debug else LOG_LEVEL)

    if args.version:
        print(f"{SERVICE_NAME} {VERSION}")
        return 0

    if args.check:
        show_config()
        return 0

    service = MeshtasticTcpMux()
    install_signal_handlers(service)
    return service.run()


if __name__ == "__main__":
    raise SystemExit(main())
