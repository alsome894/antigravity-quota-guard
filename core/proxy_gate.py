"""Local outbound HTTP/HTTPS(CONNECT) passthrough proxy gate with targeted AI-domain blocking.

Inspired by sub2api's upstream isolation:
  - Normal state:  transparently relays traffic to the upstream proxy (e.g. Clash Verge)
                   or directly to the internet. Zero TLS MITM, zero certificates, tiny RAM.
  - Blocked state: ONLY blocks AI model inference upstream hosts (specific Google API hosts,
                   *antigravity*, *cloudcode*, api.anthropic.com, api.openai.com) with
                   HTTP 503 and closes active AI tunnels, while keeping localhost,
                   GitHub, web docs, and Antigravity's open UI completely usable!
"""

from __future__ import annotations

import ipaddress
import select
import socket
import threading
import urllib.parse
from typing import Callable

BUFFER_SIZE = 65536

# Only upstream AI inference hosts are blocked when personal weekly quota is exhausted.
AI_UPSTREAM_SUFFIXES = (
    "generativelanguage.googleapis.com",
    "aiplatform.googleapis.com",
    "cloudcode-pa.googleapis.com",
    "daily-cloudcode-pa.googleapis.com",
    ".cloudcode-pa.googleapis.com",
    ".antigravity.google",
    "antigravity.google",
    ".anthropic.com",
    "anthropic.com",
    ".openai.com",
    "openai.com",
)
AI_UPSTREAM_KEYWORDS = (
    "antigravity",
    "cloudcode",
    "generativelanguage",
)


def _is_loopback_host(host: str) -> bool:
    h = (host or "").strip().strip("[]").lower()
    if h in ("localhost", "127.0.0.1", "::1"):
        return True
    try:
        return ipaddress.ip_address(h).is_loopback
    except ValueError:
        return False


def is_ai_upstream_host(host: str) -> bool:
    """Return True if destination host belongs to AI inference upstreams."""
    h = (host or "").strip().strip("[]").lower().rstrip(".")
    if not h or _is_loopback_host(h):
        return False
    for suf in AI_UPSTREAM_SUFFIXES:
        if h == suf or (suf.startswith(".") and h.endswith(suf)):
            return True
    labels = h.replace("-", ".").split(".")
    return any(kw in labels for kw in AI_UPSTREAM_KEYWORDS)


def _parse_proxy_host_port(proxy_url: str | None) -> tuple[str, int] | None:
    if not proxy_url:
        return None
    u = proxy_url.strip()
    if "://" not in u:
        u = "http://" + u
    try:
        parsed = urllib.parse.urlsplit(u)
        if parsed.scheme == "http" and parsed.hostname and parsed.port != 0:
            return parsed.hostname, parsed.port or 80
    except ValueError:
        return None
    return None


def _prepare_plain_request(header: bytes, request_line: bytes, host_header: bytes) -> tuple[bytes, int]:
    headers = []
    body_length = None
    for line in header.split(b"\r\n")[1:-2]:
        name, sep, value = line.partition(b":")
        if not sep or not name or name.split() != [name]:
            raise ValueError("Invalid proxy request header")
        name = name.lower()
        if name == b"content-length":
            length = value.strip()
            if body_length is not None or not length.isdigit():
                raise ValueError("Invalid proxy request length")
            body_length = int(length)
        if name in (b"transfer-encoding", b"upgrade"):
            raise ValueError("Unsupported plain proxy request framing")
        if name not in (b"host", b"connection", b"proxy-connection"):
            headers.append(line)
    headers.extend((b"Host: " + host_header, b"Connection: close", b"Proxy-Connection: close", b"", b""))
    return b"\r\n".join((request_line, *headers)), body_length or 0


def _close_socket(sock: socket.socket) -> None:
    try:
        sock.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass
    sock.close()


def _read_http_header(sock: socket.socket, max_bytes: int = 65536) -> tuple[bytes, bytes]:
    buf = bytearray()
    while b"\r\n\r\n" not in buf:
        chunk = sock.recv(4096)
        if not chunk:
            break
        buf.extend(chunk)
        if len(buf) > max_bytes:
            break
    idx = buf.find(b"\r\n\r\n")
    if idx == -1:
        return bytes(buf), b""
    end = idx + 4
    return bytes(buf[:end]), bytes(buf[end:])


def _parse_host_port_from_authority(authority: str, default_port: int = 443) -> tuple[str, int]:
    s = authority.strip()
    if s.startswith("["):
        end = s.find("]")
        host = s[1:end] if end != -1 else s
        rest = s[end + 1 :] if end != -1 else ""
        port = int(rest[1:]) if rest.startswith(":") and rest[1:].isdigit() else default_port
        return host, port
    if ":" in s:
        host, p = s.rsplit(":", 1)
        if p.isdigit():
            return host, int(p)
    return s, default_port


class LocalProxyGate:
    """Lightweight stdlib local proxy that selectively blocks AI upstream packets when exhausted."""

    def __init__(
        self,
        *,
        upstream_resolver: Callable[[], str | None],
        host: str = "127.0.0.1",
        preferred_port: int = 18766,
    ) -> None:
        self.upstream_resolver = upstream_resolver
        self.host = host
        self.preferred_port = preferred_port
        self.port: int = 0

        self._lock = threading.RLock()
        self._blocked = False
        self._block_reason = ""
        self._blocked_count = 0
        self._running = False
        self._server_sock: socket.socket | None = None
        self._accept_thread: threading.Thread | None = None
        self._active_ai_sockets: set[socket.socket] = set()
        self._all_sockets: set[socket.socket] = set()
        self._seen_any_traffic = False

    @property
    def url(self) -> str:
        return f"http://{self.host}:{self.port}" if self.port else ""

    def status(self) -> dict:
        with self._lock:
            return {
                "running": self._running,
                "url": self.url,
                "port": self.port,
                "blocked": self._blocked,
                "reason": self._block_reason,
                "blocked_requests": self._blocked_count,
                "active_tunnels": len(self._active_ai_sockets) // 2,
                "seen_traffic": self._seen_any_traffic,
            }

    def is_blocked(self) -> bool:
        with self._lock:
            return self._blocked

    def set_blocked(self, blocked: bool, reason: str = "") -> None:
        sockets_to_drop: list[socket.socket] = []
        with self._lock:
            was_blocked = self._blocked
            self._blocked = bool(blocked)
            self._block_reason = reason if blocked else ""
            if blocked and not was_blocked:
                # Immediately sever active AI upstream keep-alive/HTTP2 tunnels only
                sockets_to_drop = list(self._active_ai_sockets)
                self._active_ai_sockets.clear()
                self._all_sockets.difference_update(sockets_to_drop)

        for s in sockets_to_drop:
            _close_socket(s)

    def start(self) -> int:
        with self._lock:
            if self._running:
                return self.port
            srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            bound = False
            for p in [self.preferred_port, *range(self.preferred_port + 1, self.preferred_port + 30), 0]:
                try:
                    srv.bind((self.host, p))
                    self.port = int(srv.getsockname()[1])
                    bound = True
                    break
                except OSError:
                    continue
            if not bound:
                srv.close()
                raise RuntimeError("无法绑定本地代理闸门端口")
            srv.listen(128)
            srv.settimeout(0.8)
            self._server_sock = srv
            self._running = True
            self._accept_thread = threading.Thread(
                target=self._accept_loop, name="LocalProxyGateAccept", daemon=True
            )
            self._accept_thread.start()
            return self.port

    def stop(self) -> None:
        with self._lock:
            self._running = False
            srv = self._server_sock
            self._server_sock = None
            socks = list(self._all_sockets)
            self._all_sockets.clear()
            self._active_ai_sockets.clear()
        if srv:
            try:
                srv.close()
            except Exception:
                pass
        for s in socks:
            _close_socket(s)
        if self._accept_thread and self._accept_thread.is_alive():
            self._accept_thread.join(timeout=2.0)

    def _accept_loop(self) -> None:
        while self._running:
            srv = self._server_sock
            if not srv:
                break
            try:
                client, _addr = srv.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            if self._register_connection(client, False):
                threading.Thread(target=self._handle_client, args=(client,), daemon=True).start()
            else:
                _close_socket(client)

    def _register_connection(self, sock: socket.socket, is_ai: bool,
                             client: socket.socket | None = None) -> bool:
        with self._lock:
            if not self._running or (client is not None and client not in self._all_sockets):
                return False
            if is_ai:
                if self._blocked:
                    return False
                self._active_ai_sockets.add(sock)
                self._seen_any_traffic = True
            self._all_sockets.add(sock)
            return True

    def _send_blocked_response(self, client: socket.socket) -> None:
        with self._lock:
            self._blocked_count += 1
            self._seen_any_traffic = True
            reason = self._block_reason or "Personal weekly quota exhausted"
        body = f"Antigravity Quota Guard: {reason}\n".encode("utf-8")
        resp = (
            b"HTTP/1.1 503 Service Unavailable\r\n"
            b"Content-Type: text/plain; charset=utf-8\r\n"
            b"X-Quota-Guard: blocked\r\n"
            + f"Content-Length: {len(body)}\r\n".encode("ascii")
            + b"Connection: close\r\n\r\n"
            + body
        )
        try:
            client.sendall(resp)
        except Exception:
            pass

    def _relay(self, client: socket.socket, upstream: socket.socket, body_left: int | None) -> None:
        client.setblocking(False)
        upstream.setblocking(False)
        pair = [client, upstream]
        while self._running:
            try:
                sources = [upstream] if body_left == 0 else pair
                readable, _, errored = select.select(sources, [], pair, 1.0)
            except (OSError, ValueError):
                break
            if errored:
                break
            for src in readable:
                dst = upstream if src is client else client
                size = min(BUFFER_SIZE, body_left) if src is client and body_left is not None else BUFFER_SIZE
                try:
                    data = src.recv(size)
                except BlockingIOError:
                    continue
                except OSError:
                    return
                if not data:
                    return
                if src is client and body_left is not None:
                    body_left -= len(data)
                try:
                    dst.settimeout(15.0)
                    dst.sendall(data)
                    dst.setblocking(False)
                except OSError:
                    return

    def _handle_client(self, client: socket.socket) -> None:
        upstream: socket.socket | None = None
        try:
            client.settimeout(15.0)
            header, leftover = _read_http_header(client)
            if not header.endswith(b"\r\n\r\n"):
                return

            first_line = header.split(b"\r\n", 1)[0].decode("latin-1", errors="replace").strip()
            parts = first_line.split(" ")
            if len(parts) < 2:
                return
            method, target = parts[0].upper(), parts[1]

            if method == "CONNECT":
                dest_host, dest_port = _parse_host_port_from_authority(target, 443)
            else:
                parsed = urllib.parse.urlsplit(target)
                if parsed.hostname:
                    dest_host = parsed.hostname
                    dest_port = parsed.port or (443 if parsed.scheme == "https" else 80)
                else:
                    dest_host, dest_port = "", 80
                    for line in header.split(b"\r\n")[1:]:
                        if line.lower().startswith(b"host:"):
                            dest_host, dest_port = _parse_host_port_from_authority(
                                line.split(b":", 1)[1].decode("latin-1").strip(), 80
                            )
                            break

            is_local = _is_loopback_host(dest_host)
            is_ai = is_ai_upstream_host(dest_host)

            if not self._register_connection(client, is_ai, client=client):
                if is_ai:
                    self._send_blocked_response(client)
                return

            up_proxy = None if is_local else _parse_proxy_host_port(self.upstream_resolver())
            if up_proxy is not None and up_proxy[1] == self.port and _is_loopback_host(up_proxy[0]):
                up_proxy = None

            if not dest_host:
                return
            body_left = None
            if method != "CONNECT":
                rel_path = parsed.path or "/"
                if parsed.query:
                    rel_path += "?" + parsed.query
                version = parts[2] if len(parts) >= 3 else "HTTP/1.1"
                authority = f"[{dest_host}]" if ":" in dest_host else dest_host
                if dest_port != (443 if parsed.scheme == "https" else 80):
                    authority += f":{dest_port}"
                request_target = (target if parsed.hostname else f"http://{authority}{rel_path}") if up_proxy else rel_path
                request_line = f"{method} {request_target} {version}".encode("latin-1")
                header, body_left = _prepare_plain_request(header, request_line, authority.encode("latin-1"))
                leftover = leftover[:body_left]
                body_left -= len(leftover)

            upstream = socket.create_connection(up_proxy or (dest_host, dest_port), timeout=15.0)
            if not self._register_connection(upstream, is_ai, client=client):
                return
            if method == "CONNECT" and not up_proxy:
                client.sendall(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            else:
                upstream.sendall(header)
            if leftover:
                upstream.sendall(leftover)
            self._relay(client, upstream, body_left)
        except Exception:
            try:
                client.sendall(b"HTTP/1.1 502 Bad Gateway\r\nConnection: close\r\n\r\n")
            except Exception:
                pass
        finally:
            with self._lock:
                for sock in (client, upstream):
                    self._all_sockets.discard(sock)
                    self._active_ai_sockets.discard(sock)
            if upstream is not None:
                _close_socket(upstream)
            _close_socket(client)
