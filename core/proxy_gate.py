"""Local outbound HTTP/HTTPS(CONNECT) passthrough proxy gate with targeted AI-domain blocking.

Inspired by sub2api's upstream isolation:
  - Normal state:  transparently relays traffic to the upstream proxy (e.g. Clash Verge)
                   or directly to the internet. Zero TLS MITM, zero certificates, tiny RAM.
  - Blocked state: ONLY blocks AI model inference upstream hosts (*.googleapis.com,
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
    ".googleapis.com",
    "googleapis.com",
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
        if h == suf.lstrip(".") or h.endswith(suf):
            return True
    for kw in AI_UPSTREAM_KEYWORDS:
        if kw in h:
            return True
    return False


def _parse_proxy_host_port(proxy_url: str | None) -> tuple[str, int] | None:
    if not proxy_url:
        return None
    u = proxy_url.strip()
    if "://" not in u:
        u = "http://" + u
    parsed = urllib.parse.urlparse(u)
    if not parsed.hostname:
        return None
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    return parsed.hostname, int(port)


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

        for s in sockets_to_drop:
            try:
                s.shutdown(socket.SHUT_RDWR)
            except Exception:
                pass
            try:
                s.close()
            except Exception:
                pass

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
            socks = list(self._active_ai_sockets)
        if srv:
            try:
                srv.close()
            except Exception:
                pass
        for s in socks:
            try:
                s.close()
            except Exception:
                pass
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
            threading.Thread(target=self._handle_client, args=(client,), daemon=True).start()

    def _register_ai(self, *socks: socket.socket) -> None:
        with self._lock:
            self._seen_any_traffic = True
            for s in socks:
                self._active_ai_sockets.add(s)

    def _unregister_ai(self, *socks: socket.socket) -> None:
        with self._lock:
            for s in socks:
                self._active_ai_sockets.discard(s)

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

    def _relay(self, s1: socket.socket, s2: socket.socket, is_ai: bool) -> None:
        if is_ai:
            self._register_ai(s1, s2)
        try:
            s1.setblocking(False)
            s2.setblocking(False)
            pair = [s1, s2]
            while self._running:
                if is_ai and self.is_blocked():
                    break
                try:
                    readable, _, errored = select.select(pair, [], pair, 1.0)
                except (OSError, ValueError):
                    break
                if errored:
                    break
                for src in readable:
                    dst = s2 if src is s1 else s1
                    try:
                        data = src.recv(BUFFER_SIZE)
                    except BlockingIOError:
                        continue
                    except OSError:
                        return
                    if not data:
                        return
                    try:
                        dst.setblocking(True)
                        dst.sendall(data)
                        dst.setblocking(False)
                    except OSError:
                        return
        finally:
            if is_ai:
                self._unregister_ai(s1, s2)

    def _handle_client(self, client: socket.socket) -> None:
        upstream: socket.socket | None = None
        try:
            client.settimeout(15.0)
            header, leftover = _read_http_header(client)
            if not header:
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

            if is_ai and self.is_blocked():
                self._send_blocked_response(client)
                return

            up_proxy = None if is_local else _parse_proxy_host_port(self.upstream_resolver())
            if up_proxy is not None and up_proxy[1] == self.port and _is_loopback_host(up_proxy[0]):
                up_proxy = None

            if up_proxy is not None:
                upstream = socket.create_connection(up_proxy, timeout=15.0)
                upstream.sendall(header)
                if leftover:
                    upstream.sendall(leftover)
                self._relay(client, upstream, is_ai=is_ai)
            else:
                if not dest_host:
                    return
                upstream = socket.create_connection((dest_host, dest_port), timeout=15.0)
                if method == "CONNECT":
                    client.sendall(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                    if leftover:
                        upstream.sendall(leftover)
                else:
                    parsed = urllib.parse.urlsplit(target)
                    rel_path = parsed.path or "/"
                    if parsed.query:
                        rel_path += "?" + parsed.query
                    version = parts[2] if len(parts) >= 3 else "HTTP/1.1"
                    rest_headers = header.split(b"\r\n", 1)[1] if b"\r\n" in header else b"\r\n"
                    rebuilt = f"{method} {rel_path} {version}\r\n".encode("latin-1") + rest_headers
                    upstream.sendall(rebuilt)
                    if leftover:
                        upstream.sendall(leftover)
                self._relay(client, upstream, is_ai=is_ai)
        except Exception:
            try:
                client.sendall(b"HTTP/1.1 502 Bad Gateway\r\nConnection: close\r\n\r\n")
            except Exception:
                pass
        finally:
            if upstream:
                try:
                    upstream.close()
                except Exception:
                    pass
            try:
                client.close()
            except Exception:
                pass
