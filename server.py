import asyncio
import websockets
import json
import uuid
import socket
import http.server
import socketserver
import threading
import os
import time
from urllib.parse import urlparse
import io
import qrcode
from PIL import Image
from cryptography.fernet import Fernet

# ------------------ Encryption setup ------------------
KEY_FILE = "secret.key"

def load_or_create_key():
    if os.path.exists(KEY_FILE):
        with open(KEY_FILE, 'rb') as f:
            return f.read()
    else:
        key = Fernet.generate_key()
        with open(KEY_FILE, 'wb') as f:
            f.write(key)
        return key

ENCRYPTION_KEY = load_or_create_key()
cipher = Fernet(ENCRYPTION_KEY)

HISTORY_FILE = "chat_history.json.enc"

def load_history():
    if os.path.exists(HISTORY_FILE):
        try:
            with open(HISTORY_FILE, 'rb') as f:
                encrypted_data = f.read()
                decrypted = cipher.decrypt(encrypted_data)
                return json.loads(decrypted.decode('utf-8'))
        except Exception as e:
            print(f"⚠️ Failed to decrypt history: {e}. Starting empty.")
            return []
    return []

def save_history(history):
    data = json.dumps(history, indent=2).encode('utf-8')
    encrypted = cipher.encrypt(data)
    with open(HISTORY_FILE, 'wb') as f:
        f.write(encrypted)

# -----------------------------------------------------
message_history = load_history()
connected_clients = set()
async_lock = asyncio.Lock()
thread_lock = threading.Lock()
DELETE_PASSKEY = "1234567890"
loop = None  # will hold the asyncio event loop for broadcasting

def get_local_ip():
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect(("8.8.8.8", 80))
            return s.getsockname()[0]
    except Exception:
        return "127.0.0.1"

async def broadcast(message_json, exclude_client=None):
    for client in connected_clients:
        if client != exclude_client:
            try:
                await client.send(message_json)
            except:
                pass

def broadcast_clear_all():
    """Send clear_all command to all connected WebSocket clients."""
    if loop is not None and loop.is_running():
        asyncio.run_coroutine_threadsafe(
            broadcast(json.dumps({"type": "clear_all"})),
            loop
        )

async def delete_message_task(message_id, delay_seconds):
    await asyncio.sleep(delay_seconds)
    async with async_lock:
        global message_history
        message_history = [msg for msg in message_history if msg["id"] != message_id]
        with thread_lock:
            save_history(message_history)
    deletion_command = json.dumps({"type": "delete", "id": message_id})
    await broadcast(deletion_command)
    print(f"🗑️ Message {message_id} deleted after {delay_seconds}s")

async def websocket_handler(websocket):
    connected_clients.add(websocket)
    print(f"✅ Client connected. Total: {len(connected_clients)}")
    async with async_lock:
        history_copy = list(message_history)
    if history_copy:
        await websocket.send(json.dumps({"type": "history", "messages": history_copy}))
        print(f"📜 Sent {len(history_copy)} history messages")
    try:
        async for raw_message in websocket:
            data = json.loads(raw_message)
            msg_id = str(uuid.uuid4())
            delete_after = data.get("deleteAfter")
            timestamp = time.time()
            msg_obj = {
                "id": msg_id,
                "username": data["username"],
                "text": data["text"],
                "deleteAfter": delete_after,
                "timestamp": timestamp
            }
            async with async_lock:
                message_history.append(msg_obj)
                with thread_lock:
                    save_history(message_history)
            broadcast_msg = {
                "type": "message",
                "id": msg_id,
                "username": data["username"],
                "text": data["text"],
                "deleteAfter": delete_after
            }
            await broadcast(json.dumps(broadcast_msg))
            if delete_after and isinstance(delete_after, (int, float)) and delete_after > 0:
                asyncio.create_task(delete_message_task(msg_id, delete_after))
    except websockets.ConnectionClosed:
        print("⚠️ Client disconnected")
    finally:
        connected_clients.remove(websocket)

async def start_websocket_server():
    async with websockets.serve(websocket_handler, "0.0.0.0", 8765):
        print("✅ WebSocket server running on port 8765")
        await asyncio.Future()

class CustomHTTPRequestHandler(http.server.SimpleHTTPRequestHandler):
    def do_GET(self):
        parsed = urlparse(self.path)
        if parsed.path == '/qrcode':
            self.send_response(200)
            self.send_header('Content-type', 'image/png')
            self.end_headers()
            local_ip = get_local_ip()
            port = 8000
            full_url = f"http://{local_ip}:{port}"
            qr = qrcode.QRCode(version=1, error_correction=qrcode.constants.ERROR_CORRECT_L,
                                box_size=10, border=4)
            qr.add_data(full_url)
            qr.make(fit=True)
            img = qr.make_image(fill_color="black", back_color="white")
            img_byte_arr = io.BytesIO()
            img.save(img_byte_arr, format='PNG')
            self.wfile.write(img_byte_arr.getvalue())
            return
        elif parsed.path == '/get-ip':
            self.send_response(200)
            self.send_header('Content-type', 'application/json')
            self.end_headers()
            ip = get_local_ip()
            self.wfile.write(json.dumps({"ip": ip}).encode())
            return
        elif parsed.path == '/download-history':
            self.send_response(200)
            self.send_header('Content-type', 'application/json')
            self.send_header('Content-Disposition', 'attachment; filename="chat_history.json"')
            self.end_headers()
            with thread_lock:
                plain_json = json.dumps(message_history, indent=2).encode('utf-8')
            self.wfile.write(plain_json)
            return
        else:
            return super().do_GET()

    def do_POST(self):
        parsed = urlparse(self.path)
        if parsed.path == '/delete-history':
            content_length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(content_length)
            try:
                data = json.loads(body)
                passkey = data.get('passkey', '')
            except:
                passkey = ''
            if passkey == DELETE_PASSKEY:
                # Clear server history (memory + file)
                with thread_lock:
                    global message_history
                    message_history = []
                    save_history(message_history)
                # Broadcast clear_all to all connected clients
                broadcast_clear_all()
                self.send_response(200)
                self.send_header('Content-type', 'application/json')
                self.end_headers()
                self.wfile.write(json.dumps({"status": "ok"}).encode())
            else:
                self.send_response(403)
                self.send_header('Content-type', 'application/json')
                self.end_headers()
                self.wfile.write(json.dumps({"status": "error", "message": "Invalid passkey"}).encode())
            return
        elif parsed.path == '/generate-data-qr':
            content_length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(content_length)
            try:
                data = json.loads(body)
                text = data.get('data', '')
            except:
                text = ''
            if not text.strip():
                self.send_response(400)
                self.end_headers()
                return
            qr = qrcode.QRCode(version=1, error_correction=qrcode.constants.ERROR_CORRECT_L,
                                box_size=8, border=2)
            qr.add_data(text)
            qr.make(fit=True)
            img = qr.make_image(fill_color="black", back_color="white")
            img_byte_arr = io.BytesIO()
            img.save(img_byte_arr, format='PNG')
            self.send_response(200)
            self.send_header('Content-type', 'image/png')
            self.end_headers()
            self.wfile.write(img_byte_arr.getvalue())
            return
        else:
            self.send_response(404)
            self.end_headers()

def start_http_server():
    os.chdir(os.path.dirname(os.path.abspath(__file__)))
    with socketserver.TCPServer(("0.0.0.0", 8000), CustomHTTPRequestHandler) as httpd:
        print("✅ HTTP server running on port 8000")
        local_ip = get_local_ip()
        print(f"➜ Host IP: {local_ip}")
        print(f"➜ QR code URL: http://{local_ip}:8000/qrcode")
        httpd.serve_forever()

if __name__ == "__main__":
    print(f"🔐 Loaded {len(message_history)} encrypted messages (decrypted in memory)")
    print(f"🔑 Encryption key stored in {KEY_FILE}")
    # Store the event loop for later broadcast calls
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    # Start HTTP server in a background thread
    http_thread = threading.Thread(target=start_http_server, daemon=True)
    http_thread.start()
    print("🚀 Starting chat servers with encrypted persistent storage")
    # Run WebSocket server in the main asyncio loop
    loop.run_until_complete(start_websocket_server())