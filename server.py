# -*- coding: utf-8 -*-
import asyncio
import websockets
from http.server import HTTPServer, BaseHTTPRequestHandler
import threading
import queue
import os
from urllib.parse import unquote

WS_PORT   = int(os.environ.get("PORT", 8765))
HTTP_PORT = int(os.environ.get("HTTP_PORT", 8080))

command_queue     = queue.Queue()
connected_clients = set()

async def handle_websocket(websocket, path):
    connected_clients.add(websocket)
    print(f"[+] Minecraft connected! Clients: {len(connected_clients)}", flush=True)
    try:
        async for _ in websocket:
            pass
    finally:
        connected_clients.discard(websocket)
        print(f"[-] Client disconnected. Clients: {len(connected_clients)}", flush=True)

async def broadcaster():
    loop = asyncio.get_event_loop()
    while True:
        cmd = await loop.run_in_executor(None, command_queue.get)
        if not connected_clients:
            print(f"[!] No clients connected", flush=True)
            continue
        print(f"[->] Sending: {cmd}", flush=True)
        for ws in list(connected_clients):
            try:
                await ws.send(cmd)
            except Exception:
                connected_clients.discard(ws)

async def ws_main():
    async with websockets.serve(handle_websocket, "0.0.0.0", WS_PORT):
        print(f"[WS] Listening on port {WS_PORT}", flush=True)
        await asyncio.gather(asyncio.Future(), broadcaster())

class CommandHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path.startswith('/cmd='):
            command = unquote(self.path[5:])
            print(f"[HTTP] Command: {command}", flush=True)
            command_queue.put(command)
            self.send_response(200)
            self.end_headers()
            self.wfile.write(f"OK: {command} (clients: {len(connected_clients)})".encode())
        else:
            self.send_response(200)
            self.end_headers()
            self.wfile.write(f"Clients connected: {len(connected_clients)}".encode())

    def log_message(self, *args):
        pass

def run_http_server():
    httpd = HTTPServer(('0.0.0.0', HTTP_PORT), CommandHandler)
    print(f"[HTTP] Listening on port {HTTP_PORT}", flush=True)
    httpd.serve_forever()

if __name__ == "__main__":
    loop = asyncio.new_event_loop()
    threading.Thread(target=loop.run_until_complete, args=(ws_main(),), daemon=True).start()
    run_http_server()
