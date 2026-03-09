import os
import base64
from flask import Flask
from flask_socketio import SocketIO
from playwright.sync_api import sync_playwright

app = Flask(__name__)
socketio = SocketIO(app, cors_allowed_origins="*", async_mode='eventlet')

USER_DATA_DIR = "./browser_session"

class RemoteBrowser:
    def __init__(self):
        self.pw = sync_playwright().start()
        print("Lanzando Chromium...")
        self.context = self.pw.chromium.launch_persistent_context(
            user_data_dir=USER_DATA_DIR,
            headless=False,
            args=[
                "--no-sandbox",
                "--disable-setuid-sandbox",
                "--disable-gpu",
                "--disable-dev-shm-usage",
                "--disable-software-rasterizer",
                "--mute-audio=false" 
            ]
        )
        self.page = self.context.pages[0]
        self.page.set_viewport_size({"width": 1280, "height": 720})
        
        # Listener de consola para ver errores de la web (JS)
        self.page.on("console", lambda msg: print(f"BROWSER LOG: {msg.text}"))
        self.page.on("pageerror", lambda exc: print(f"BROWSER ERROR: {exc}"))

    def navigate(self, url):
        if not url.startswith('http'): url = 'https://' + url
        print(f"Intentando cargar: {url}")
        try:
            # wait_until="commit" es más rápido que "networkidle"
            self.page.goto(url, timeout=30000, wait_until="commit")
            print(f"URL cargada: {self.page.url}")
        except Exception as e:
            print(f"Error de navegación: {e}")

browser_instance = None

def stream_screen_task():
    """Bucle de transmisión de frames y actualización de URL."""
    last_url = ""
    while True:
        if browser_instance:
            try:
                # 1. Enviar captura de pantalla
                frame = browser_instance.page.screenshot(type="jpeg", quality=45) # Bajamos calidad para fluidez
                encoded = base64.b64encode(frame).decode('utf-8')
                socketio.emit('screen_update', encoded)
                
                # 2. Actualizar barra de direcciones si cambia la URL
                current_url = browser_instance.page.url
                if current_url != last_url:
                    socketio.emit('url_changed', current_url)
                    last_url = current_url
            except Exception as e:
                print(f"Error en stream: {e}")
        socketio.sleep(0.06) # ~15-18 FPS

@app.route('/')
def index():
    return """
    <!DOCTYPE html>
    <html>
    <head>
        <title>LXC Cloud Browser</title>
        <style>
            body { margin: 0; font-family: sans-serif; background: #222; color: white; display: flex; flex-direction: column; height: 100vh; overflow: hidden; }
            #toolbar { background: #333; padding: 10px; display: flex; gap: 10px; align-items: center; border-bottom: 1px solid #444; }
            #toolbar input { flex-grow: 1; padding: 8px; border-radius: 4px; border: none; background: #444; color: white; }
            #toolbar button { padding: 8px 15px; cursor: pointer; border-radius: 4px; border: none; background: #555; color: white; font-weight: bold; }
            #toolbar button:hover { background: #666; }
            #viewport-container { flex-grow: 1; position: relative; display: flex; justify-content: center; align-items: center; background: #000; overflow: hidden; }
            #display { max-width: 100%; max-height: 100%; cursor: text; }
        </style>
    </head>
    <body>
        <div id="toolbar">
            <button onclick="nav('back')">←</button>
            <button onclick="nav('forward')">→</button>
            <button onclick="nav('reload')">↻</button>
            <input id="url-bar" type="text" placeholder="Escribe una URL y pulsa Enter...">
            <button onclick="goToUrl()">Ir</button>
        </div>
        <div id="viewport-container">
            <img id="display">
        </div>

        <script src="https://cdnjs.cloudflare.com/ajax/libs/socket.io/4.0.1/socket.io.js"></script>
        <script>
            const socket = io();
            const img = document.getElementById('display');
            const urlBar = document.getElementById('url-bar');

            socket.on('screen_update', (data) => {
                img.src = 'data:image/jpeg;base64,' + data;
            });

            socket.on('url_changed', (url) => {
                urlBar.value = url;
            });

            // --- INTERACCIÓN MOUSE ---
            img.onclick = (e) => {
                const rect = img.getBoundingClientRect();
                const x = (e.clientX - rect.left) * (1280 / rect.width);
                const y = (e.clientY - rect.top) * (720 / rect.height);
                socket.emit('mouse_click', {x, y});
            };

            // --- INTERACCIÓN TECLADO ---
            window.onkeydown = (e) => {
                // Evitar que las teclas afecten al navegador local si no estamos en la barra de direcciones
                if (document.activeElement !== urlBar) {
                    socket.emit('key_press', {key: e.key});
                    if (e.key === 'Backspace' || e.key === 'Tab' || e.key.length > 1) {
                        e.preventDefault(); 
                    }
                }
            };

            // --- NAVEGACIÓN ---
            function nav(action) { socket.emit('nav_action', action); }
            
            function goToUrl() {
                socket.emit('go_to_url', urlBar.value);
                urlBar.blur();
            }

            urlBar.onkeypress = (e) => { if (e.key === 'Enter') goToUrl(); };
        </script>
    </body>
    </html>
    """

@socketio.on('connect')
def handle_connect():
    socketio.start_background_task(stream_screen_task)

@socketio.on('mouse_click')
def handle_click(data):
    # Hacemos click y forzamos foco
    browser_instance.page.mouse.click(data['x'], data['y'])
    # Pequeño truco: Playwright a veces necesita un tiempo para procesar el foco
    browser_instance.page.focus("body") 

@socketio.on('key_press')
def handle_key(data):
    # Playwright traduce automáticamente nombres de teclas como 'Enter', 'Backspace', 'a', 'B'
    try:
        browser_instance.page.keyboard.press(data['key'])
    except:
        pass

@socketio.on('nav_action')
def handle_nav(action):
    if action == 'back': browser_instance.page.go_back()
    elif action == 'forward': browser_instance.page.go_forward()
    elif action == 'reload': browser_instance.page.reload()

@socketio.on('go_to_url')
def handle_url(url):
    browser_instance.navigate(url)

if __name__ == '__main__':
    browser_instance = RemoteBrowser()
    browser_instance.navigate("https://www.youtube.com")
    socketio.run(app, host='0.0.0.0', port=5000)
