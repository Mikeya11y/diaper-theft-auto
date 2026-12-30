#!/usr/bin/env python3
"""
Diaper Theft Auto (DTA): Real-Time Multiplayer HTTP + WebSocket Server.

Zero external dependencies (pure Python standard library).
Run with:
    python -W ignore server.py

Serves diaper-theft-auto.html at / and provides an RFC 6455 WebSocket
relay at /ws supporting named rooms, real-time player state sync,
PvP hit/KO events, and live action bursts (punch, stink dash, AAG! ulti).
"""

import asyncio
import base64
import hashlib
import json
import mimetypes
import os
import socket
import struct
import sys
import time
from urllib.parse import urlparse

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
HOST = os.environ.get("HOST", "0.0.0.0")
PORT = int(os.environ.get("PORT", "8080"))
WS_MAGIC = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

# room_code -> { player_id -> Client }
ROOMS: dict[str, dict[str, "Client"]] = {}
STATIC_FILES = {
    "/": "diaper-theft-auto.html",
    "/index.html": "diaper-theft-auto.html",
    "/diaper-theft-auto.html": "diaper-theft-auto.html",
    "/ultimate.mp3": "ultimate.mp3",
}


class Client:
    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        self.reader = reader
        self.writer = writer
        self.id: str | None = None
        self.name: str = "BABY"
        self.color: int = 0x00E5FF
        self.room: str | None = None
        self.state: dict = {}
        self.closed = False
        self.send_lock = asyncio.Lock()

    async def send_json(self, payload: dict):
        if self.closed:
            return
        try:
            data = json.dumps(payload, separators=(",", ":")).encode("utf-8")
            frame = encode_ws_frame(0x1, data)
            async with self.send_lock:
                self.writer.write(frame)
                await self.writer.drain()
        except Exception:
            self.closed = True

    async def send_pong(self, payload: bytes):
        if self.closed:
            return
        try:
            frame = encode_ws_frame(0xA, payload[:125])
            async with self.send_lock:
                self.writer.write(frame)
                await self.writer.drain()
        except Exception:
            self.closed = True

    def close(self):
        self.closed = True
        try:
            self.writer.close()
        except Exception:
            pass


def encode_ws_frame(opcode: int, payload: bytes) -> bytes:
    header = bytearray([0x80 | (opcode & 0x0F)])
    n = len(payload)
    if n < 126:
        header.append(n)
    elif n < 65536:
        header.append(126)
        header.extend(struct.pack("!H", n))
    else:
        header.append(127)
        header.extend(struct.pack("!Q", n))
    return bytes(header) + payload


async def read_ws_frame(reader: asyncio.StreamReader) -> tuple[int, bytes] | None:
    try:
        head = await reader.readexactly(2)
    except (asyncio.IncompleteReadError, ConnectionResetError):
        return None
    b1, b2 = head[0], head[1]
    opcode = b1 & 0x0F
    masked = bool(b2 & 0x80)
    length = b2 & 0x7F
    try:
        if length == 126:
            length = struct.unpack("!H", await reader.readexactly(2))[0]
        elif length == 127:
            length = struct.unpack("!Q", await reader.readexactly(8))[0]
        if length > 262144:  # 256 KB safety cap
            return None
        mask_key = await reader.readexactly(4) if masked else None
        payload = await reader.readexactly(length) if length > 0 else b""
    except (asyncio.IncompleteReadError, ConnectionResetError):
        return None
    if masked and mask_key:
        payload = bytes(b ^ mask_key[i % 4] for i, b in enumerate(payload))
    return opcode, payload


def sanitize_room(room: str | None) -> str:
    raw = (room or "PUBLIC").upper()
    cleaned = "".join(ch for ch in raw if ch.isalnum() or ch in ("-", "_"))[:16]
    return cleaned or "PUBLIC"


def sanitize_name(name: str | None) -> str:
    raw = (name or "BABY").strip()
    cleaned = "".join(ch for ch in raw if 32 <= ord(ch) <= 126)[:16]
    return cleaned or "BABY"


async def broadcast(room_code: str, payload: dict, exclude_id: str | None = None):
    members = ROOMS.get(room_code)
    if not members:
        return
    dead = []
    tasks = []
    for pid, client in list(members.items()):
        if pid == exclude_id:
            continue
        if client.closed:
            dead.append(pid)
            continue
        tasks.append(client.send_json(payload))
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)
    for pid in dead:
        members.pop(pid, None)


def remove_from_room(client: Client) -> str | None:
    room = client.room
    pid = client.id
    if not room or not pid:
        return None
    members = ROOMS.get(room)
    if members and pid in members:
        del members[pid]
        if not members:
            del ROOMS[room]
    client.room = None
    return room


async def handle_ws(client: Client, headers: dict[str, str]):
    key = headers.get("sec-websocket-key")
    if not key:
        client.writer.write(b"HTTP/1.1 400 Bad Request\r\n\r\n")
        await client.writer.drain()
        client.close()
        return

    accept = base64.b64encode(
        hashlib.sha1((key.strip() + WS_MAGIC).encode("ascii")).digest()
    ).decode("ascii")
    resp = (
        "HTTP/1.1 101 Switching Protocols\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Accept: {accept}\r\n"
        "\r\n"
    )
    client.writer.write(resp.encode("ascii"))
    await client.writer.drain()

    try:
        while not client.closed:
            frame = await read_ws_frame(client.reader)
            if frame is None:
                break
            opcode, payload = frame
            if opcode == 0x8:  # close
                break
            if opcode == 0x9:  # ping
                await client.send_pong(payload)
                continue
            if opcode != 0x1:  # text frames only
                continue

            try:
                msg = json.loads(payload.decode("utf-8"))
            except Exception:
                continue
            if not isinstance(msg, dict):
                continue

            mtype = msg.get("type")
            if mtype == "join":
                old_room = remove_from_room(client)
                if old_room:
                    await broadcast(old_room, {"type": "player_leave", "id": client.id})
                pid = str(msg.get("from") or "")[:24] or f"p_{int(time.time() * 1000)}"
                room = sanitize_room(msg.get("room"))
                client.id = pid
                client.name = sanitize_name(msg.get("name"))
                client.color = int(msg.get("color") or 0x00E5FF) & 0xFFFFFF
                client.room = room
                client.state = {
                    "id": pid,
                    "from": pid,
                    "name": client.name,
                    "color": client.color,
                    "world": msg.get("world") if msg.get("world") in ("city", "brawl") else "city",
                    "x": float(msg.get("x") or 0),
                    "y": float(msg.get("y") or 0.2),
                    "z": float(msg.get("z") or 26),
                    "rot": float(msg.get("rot") or 0),
                    "hp": int(msg.get("hp") if msg.get("hp") is not None else 100),
                    "ko": int(msg.get("ko") or 0),
                    "deaths": int(msg.get("deaths") or 0),
                    "ulti": bool(msg.get("ulti")),
                }
                members = ROOMS.setdefault(room, {})
                members[pid] = client
                existing = [c.state for oid, c in members.items() if oid != pid and not c.closed]
                await client.send_json({
                    "type": "welcome",
                    "id": pid,
                    "room": room,
                    "count": len(members),
                    "players": existing,
                })
                await broadcast(room, {"type": "player_join", "player": client.state}, exclude_id=pid)
                print(f"[JOIN] {client.name} ({pid}) -> room {room} ({len(members)} online)")

            elif mtype == "state" and client.room and client.id:
                client.name = sanitize_name(msg.get("name") or client.name)
                client.color = int(msg.get("color") or client.color) & 0xFFFFFF
                st = {
                    "type": "state",
                    "from": client.id,
                    "name": client.name,
                    "color": client.color,
                    "world": msg.get("world") if msg.get("world") in ("city", "brawl") else "city",
                    "x": round(float(msg.get("x") or 0), 2),
                    "y": round(float(msg.get("y") or 0.2), 2),
                    "z": round(float(msg.get("z") or 0), 2),
                    "rot": round(float(msg.get("rot") or 0), 2),
                    "hp": max(0, min(100, int(msg.get("hp") if msg.get("hp") is not None else 100))),
                    "ko": int(msg.get("ko") or 0),
                    "deaths": int(msg.get("deaths") or 0),
                    "ulti": bool(msg.get("ulti")),
                    "ts": int(time.time() * 1000),
                }
                client.state = st
                await broadcast(client.room, st, exclude_id=client.id)

            elif mtype in ("hit", "ko", "event") and client.room and client.id:
                msg["from"] = client.id
                msg["ts"] = int(time.time() * 1000)
                target_id = msg.get("to")
                if mtype == "hit" and target_id:
                    target = ROOMS.get(client.room, {}).get(str(target_id))
                    if target and not target.closed:
                        await target.send_json(msg)
                else:
                    await broadcast(client.room, msg, exclude_id=client.id)

            elif mtype == "ping":
                await client.send_json({"type": "pong", "ts": msg.get("ts", 0)})

    finally:
        left_room = remove_from_room(client)
        if left_room and client.id:
            await broadcast(left_room, {"type": "player_leave", "id": client.id})
            rem = len(ROOMS.get(left_room, {}))
            print(f"[LEAVE] {client.name} ({client.id}) <- room {left_room} ({rem} online)")
        client.close()


async def send_http_response(
    writer: asyncio.StreamWriter,
    status: str,
    content_type: str,
    body: bytes,
    extra_headers: list[str] | None = None,
    content_length: int | None = None,
):
    lines = [
        f"HTTP/1.1 {status}",
        f"Content-Type: {content_type}",
        f"Content-Length: {len(body) if content_length is None else content_length}",
        "Cache-Control: no-cache",
        "Connection: close",
    ]
    if extra_headers:
        lines.extend(extra_headers)
    header_bytes = ("\r\n".join(lines) + "\r\n\r\n").encode("ascii")
    writer.write(header_bytes + body)
    await writer.drain()


async def handle_connection(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
    try:
        raw_head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=10.0)
    except Exception:
        writer.close()
        return

    lines = raw_head.decode("iso-8859-1", errors="replace").split("\r\n")
    if not lines:
        writer.close()
        return
    req_parts = lines[0].split(" ")
    if len(req_parts) < 2:
        writer.close()
        return
    method, raw_path = req_parts[0], req_parts[1]
    parsed = urlparse(raw_path)
    path = parsed.path

    headers: dict[str, str] = {}
    for line in lines[1:]:
        if ":" in line:
            k, v = line.split(":", 1)
            headers[k.strip().lower()] = v.strip()

    # WebSocket upgrade at /ws
    if path == "/ws" and headers.get("upgrade", "").lower() == "websocket":
        client = Client(reader, writer)
        await handle_ws(client, headers)
        return

    if path == "/health":
        total_players = sum(len(m) for m in ROOMS.values())
        summary = {
            "ok": True,
            "rooms": {r: len(m) for r, m in ROOMS.items()},
            "players": total_players,
        }
        await send_http_response(
            writer,
            "200 OK",
            "application/json",
            json.dumps(summary).encode("utf-8"),
            ["Access-Control-Allow-Origin: *"],
        )
        writer.close()
        return

    if method not in ("GET", "HEAD"):
        await send_http_response(writer, "405 Method Not Allowed", "text/plain", b"Method Not Allowed")
        writer.close()
        return

    filename = STATIC_FILES.get(path)
    if not filename:
        await send_http_response(writer, "404 Not Found", "text/plain", b"Not Found")
        writer.close()
        return

    fpath = os.path.join(BASE_DIR, filename)
    if not os.path.isfile(fpath):
        await send_http_response(writer, "404 Not Found", "text/plain", b"File Not Found")
        writer.close()
        return

    file_size = os.path.getsize(fpath)
    with open(fpath, "rb") as f:
        body = f.read() if method == "GET" else b""
    ctype = mimetypes.guess_type(fpath)[0] or "application/octet-stream"
    if fpath.endswith(".html"):
        ctype = "text/html; charset=utf-8"
    elif fpath.endswith(".mp3"):
        ctype = "audio/mpeg"
    await send_http_response(writer, "200 OK", ctype, body, content_length=file_size)
    writer.close()


def detect_lan_ip() -> str:
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"


async def main():
    server = await asyncio.start_server(handle_connection, HOST, PORT)
    lan_ip = detect_lan_ip()
    print("=" * 60)
    print("Diaper Theft Auto - Real-Time Multiplayer Server")
    print(f"Local URL : http://localhost:{PORT}/")
    print(f"LAN URL   : http://{lan_ip}:{PORT}/")
    print(f"WebSocket : ws://{lan_ip}:{PORT}/ws")
    print(f"Health    : http://localhost:{PORT}/health")
    print("Share the LAN URL (or tunnel it) with friends to play live!")
    print("=" * 60, flush=True)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nServer stopped.")
        sys.exit(0)
