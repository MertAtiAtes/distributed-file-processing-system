import base64
import hashlib
import json
import logging
import socket
import struct
import threading
from typing import Any, Callable, Dict, Optional, Set

from logger_util import log_event

WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


def _encode_frame(payload: bytes, opcode: int = 0x1) -> bytes:
    header = bytearray([0x80 | opcode])
    length = len(payload)
    if length < 126:
        header.append(length)
    elif length < 65536:
        header.append(126)
        header.extend(struct.pack("!H", length))
    else:
        header.append(127)
        header.extend(struct.pack("!Q", length))
    return bytes(header) + payload


class WebSocketMonitorServer:
    def __init__(
        self,
        host: str,
        port: int,
        snapshot_provider: Callable[[], Dict[str, Any]],
        logger: logging.Logger,
    ):
        self.host = host
        self.port = port
        self.snapshot_provider = snapshot_provider
        self.logger = logger
        self._clients: Set[socket.socket] = set()
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._server_sock: Optional[socket.socket] = None

    def start(self) -> None:
        self._server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server_sock.bind((self.host, self.port))
        self._server_sock.listen(16)
        self._server_sock.settimeout(1.0)

        thread = threading.Thread(target=self._accept_loop, daemon=True, name="ws-monitor")
        thread.start()
        log_event(self.logger, "WS_STARTED", f"WebSocket monitor listening on {self.host}:{self.port}")

    def stop(self) -> None:
        self._stop_event.set()
        if self._server_sock:
            try:
                self._server_sock.close()
            except OSError:
                pass
        with self._lock:
            for client in list(self._clients):
                try:
                    client.close()
                except OSError:
                    pass
            self._clients.clear()

    def broadcast(self, message: Dict[str, Any]) -> None:
        data = json.dumps(message, ensure_ascii=False).encode("utf-8")
        frame = _encode_frame(data, opcode=0x1)
        dead_clients = []
        with self._lock:
            for client in self._clients:
                try:
                    client.sendall(frame)
                except OSError:
                    dead_clients.append(client)
            for client in dead_clients:
                self._clients.discard(client)
                try:
                    client.close()
                except OSError:
                    pass

    def _accept_loop(self) -> None:
        assert self._server_sock is not None
        while not self._stop_event.is_set():
            try:
                client_sock, addr = self._server_sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            threading.Thread(
                target=self._handle_client,
                args=(client_sock, addr),
                daemon=True,
            ).start()

    def _handle_client(self, client_sock: socket.socket, addr) -> None:
        client_sock.settimeout(10.0)
        try:
            raw_req = b""
            while b"\r\n\r\n" not in raw_req and len(raw_req) < 8192:
                chunk = client_sock.recv(4096)
                if not chunk:
                    return
                raw_req += chunk

            headers = {}
            lines = raw_req.decode("utf-8", errors="ignore").split("\r\n")
            for line in lines[1:]:
                if ":" in line:
                    k, v = line.split(":", 1)
                    headers[k.strip().lower()] = v.strip()

            ws_key = headers.get("sec-websocket-key")
            if not ws_key:
                client_sock.sendall(b"HTTP/1.1 400 Bad Request\r\n\r\n")
                return

            accept_token = base64.b64encode(
                hashlib.sha1((ws_key + WS_GUID).encode("ascii")).digest()
            ).decode("ascii")

            handshake = (
                "HTTP/1.1 101 Switching Protocols\r\n"
                "Upgrade: websocket\r\n"
                "Connection: Upgrade\r\n"
                f"Sec-WebSocket-Accept: {accept_token}\r\n\r\n"
            )
            client_sock.sendall(handshake.encode("ascii"))
            client_sock.settimeout(None)

            with self._lock:
                self._clients.add(client_sock)

            # Bağlanan tarayıcıya mevcut durum özetini gönder
            snapshot = self.snapshot_provider()
            client_sock.sendall(_encode_frame(json.dumps(snapshot, ensure_ascii=False).encode("utf-8")))

            # Kapatma / Ping çerçevelerini dinle
            while not self._stop_event.is_set():
                first_two = self._recv_n(client_sock, 2)
                if not first_two:
                    break
                opcode = first_two[0] & 0x0F
                masked = (first_two[1] & 0x80) != 0
                payload_len = first_two[1] & 0x7F

                if payload_len == 126:
                    ext = self._recv_n(client_sock, 2)
                    if not ext:
                        break
                    (payload_len,) = struct.unpack("!H", ext)
                elif payload_len == 127:
                    ext = self._recv_n(client_sock, 8)
                    if not ext:
                        break
                    (payload_len,) = struct.unpack("!Q", ext)

                mask_key = self._recv_n(client_sock, 4) if masked else b""
                payload = self._recv_n(client_sock, payload_len) if payload_len > 0 else b""
                if payload is None:
                    break

                if masked and mask_key:
                    payload = bytes(b ^ mask_key[i % 4] for i, b in enumerate(payload))

                if opcode == 0x8:  # Close
                    try:
                        client_sock.sendall(_encode_frame(b"", opcode=0x8))
                    except OSError:
                        pass
                    break
                elif opcode == 0x9:  # Ping -> Pong
                    try:
                        client_sock.sendall(_encode_frame(payload, opcode=0xA))
                    except OSError:
                        pass
        except OSError:
            pass
        finally:
            with self._lock:
                self._clients.discard(client_sock)
            try:
                client_sock.close()
            except OSError:
                pass
            log_event(self.logger, "WS_CLIENT_DISCONNECTED", f"Monitor client closed: {addr}")

    @staticmethod
    def _recv_n(sock: socket.socket, n: int) -> Optional[bytes]:
        buf = bytearray()
        while len(buf) < n:
            chunk = sock.recv(n - len(buf))
            if not chunk:
                return None
            buf.extend(chunk)
        return bytes(buf)