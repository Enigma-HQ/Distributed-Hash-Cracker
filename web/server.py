"""
Serve the web app and bridge browser WebSockets to the Java coordinator.

The browser speaks the raw protocol itself (it sends REGISTER/HEARTBEAT/DONE/
FOUND with its own id), so this bridge is a dumb pipe: it just forwards
WebSocket lines to a TCP socket and back.

Run:  python web/server.py
Env:  COORD_HOST (127.0.0.1), COORD_PORT (5000), WS_PORT (8765), HTTP_PORT (8000)
"""

import asyncio
import os
import socket
import threading
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer

from websockets.asyncio.server import serve

COORD_HOST = os.environ.get("COORD_HOST", "127.0.0.1")
COORD_PORT = int(os.environ.get("COORD_PORT", "5000"))
WS_PORT = int(os.environ.get("WS_PORT", "8765"))
HTTP_PORT = int(os.environ.get("HTTP_PORT", "8000"))
WEB_DIR = os.path.dirname(os.path.abspath(__file__))


class StaticHandler(SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=WEB_DIR, **kwargs)

    def do_GET(self):
        if self.path.split("?", 1)[0] != "/api/status":
            return super().do_GET()

        try:
            with socket.create_connection((COORD_HOST, COORD_PORT), timeout=2) as conn:
                conn.sendall(b"STATUS\n")
                data = b""
                while not data.endswith(b"\n"):
                    chunk = conn.recv(4096)
                    if not chunk:
                        break
                    data += chunk
            self._send_json(200, data.strip() or b"{}")
        except Exception as e:
            self._send_json(503, ('{"error":"%s"}' % str(e).replace('"', "")).encode())

    def _send_json(self, code, body):
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


async def handle_browser(websocket):
    reader, writer = await asyncio.open_connection(COORD_HOST, COORD_PORT)

    async def browser_to_coordinator():
        try:
            async for line in websocket:
                text = str(line)
                writer.write((text + "\n").encode())
                await writer.drain()

                parts = text.split()
                if parts and parts[0] == "REGISTER" and len(parts) >= 2:
                    ip = websocket.remote_address[0]
                    writer.write(f"INFO {parts[1]} {ip}\n".encode())
                    await writer.drain()
        except Exception:
            pass
        finally:
            writer.close()

    async def coordinator_to_browser():
        try:
            while raw := await reader.readline():
                await websocket.send(raw.decode().rstrip("\n"))
        except Exception:
            pass
        finally:
            await websocket.close()

    await asyncio.gather(browser_to_coordinator(), coordinator_to_browser())


async def main():
    threading.Thread(
        target=lambda: ThreadingHTTPServer(("0.0.0.0", HTTP_PORT), StaticHandler).serve_forever(),
        daemon=True,
    ).start()
    print(f"web app:  http://<this-ip>:{HTTP_PORT}", flush=True)
    print(f"gateway:  ws://<this-ip>:{WS_PORT}", flush=True)
    print(f"coordinator target: {COORD_HOST}:{COORD_PORT}", flush=True)

    async with serve(handle_browser, "0.0.0.0", WS_PORT):
        await asyncio.Future()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
