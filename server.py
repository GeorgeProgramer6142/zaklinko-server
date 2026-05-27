import asyncio
import websockets
from http.server import HTTPServer, BaseHTTPRequestHandler
import threading
import queue
from urllib.parse import unquote
 
command_queue = queue.Queue()
connected_clients = set()
 
# ----- WebSocket -----
async def handle_websocket(websocket, path):
    connected_clients.add(websocket)
    print(f"[WS] Клиент подключился. Всего: {len(connected_clients)}")
    try:
        async for message in websocket:
            pass
    finally:
        connected_clients.discard(websocket)
        print(f"[WS] Клиент отключился. Всего: {len(connected_clients)}")
 
async def broadcaster():
    while True:
        cmd = await asyncio.get_event_loop().run_in_executor(None, command_queue.get)
        print(f"[WS] Отправляю команду {len(connected_clients)} клиентам: {cmd}")
        for ws in connected_clients.copy():
            try:
                await ws.send(cmd)
            except:
                connected_clients.discard(ws)
 
async def start_ws_server():
    async with websockets.serve(handle_websocket, "0.0.0.0", 8765):
        print("WebSocket сервер запущен на порту 8765")
        await asyncio.Future()
 
# ----- HTTP -----
class CommandHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path.startswith('/cmd='):
            # ИСПРАВЛЕНО: декодируем %20 и прочие escape-последовательности
            command = unquote(self.path[5:])
            print(f"[HTTP] Получена команда: {command}")
            command_queue.put(command)
            self.send_response(200)
            self.end_headers()
            self.wfile.write(f"Команда '{command}' отправлена клиентам".encode("utf-8"))
        else:
            self.send_response(400)
            self.end_headers()
            self.wfile.write("Использование: /cmd=<команда>".encode("utf-8"))
 
    def log_message(self, format, *args):
        pass
 
def run_http_server():
    httpd = HTTPServer(('0.0.0.0', 8080), CommandHandler)
    print("HTTP-сервер запущен на порту 8080")
    httpd.serve_forever()
 
# ----- Ngrok (опционально) -----
def start_ngrok():
    try:
        from pyngrok import ngrok
        tcp_tunnel = ngrok.connect(8765, "tcp")
        print(f"Публичный адрес для мода: {tcp_tunnel.public_url.replace('tcp://', 'ws://')}")
    except ImportError:
        print("pyngrok не установлен.")
    except Exception as e:
        print(f"Ошибка Ngrok: {e}")
 
if __name__ == "__main__":
    start_ngrok()
 
    loop = asyncio.new_event_loop()
    threading.Thread(target=loop.run_until_complete, args=(start_ws_server(),), daemon=True).start()
    asyncio.run_coroutine_threadsafe(broadcaster(), loop)
 
    run_http_server()
 