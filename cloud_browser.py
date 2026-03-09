#!/usr/bin/env python3
"""
Cloud Browser LXC — v2.1
Navegador remoto con pestañas, historial, bookmarks, descargas,
audio sincronizado y UI profesional.

Cambios principales:
- Corrige el problema más probable del AssertionError de Werkzeug forzando Socket.IO a polling.
- Agrega instrumentación de navegación:
  - estado de carga del sitio
  - último click remoto con información del elemento clickeado
  - overlay visual de click
  - spinner / barra de carga
- Corrige detalles de estabilidad en eventos de mouse y comandos Playwright.
"""

import os
import json
import base64
import subprocess
import threading
import time
import queue
import uuid
import mimetypes
from datetime import datetime
from pathlib import Path

from flask import Flask, Response, render_template_string, send_from_directory, request, jsonify
from flask_socketio import SocketIO
from playwright.sync_api import sync_playwright, Page
from engineio.payload import Payload

# ─── Config ──────────────────────────────────────────────────────────────────
APP_HOST = "0.0.0.0"
APP_PORT = 5000
USER_DATA_DIR = "/opt/browser/browser_session"
DOWNLOADS_DIR = "/opt/browser/downloads"
BOOKMARKS_FILE = "/opt/browser/bookmarks.json"
HISTORY_FILE = "/opt/browser/history.json"
MAX_HISTORY = 500
DEFAULT_FPS = 20
DEFAULT_QUALITY = 50
VIEWPORT_WIDTH = 1280
VIEWPORT_HEIGHT = 720
DEFAULT_HOME = "https://www.google.com"

Path(USER_DATA_DIR).mkdir(parents=True, exist_ok=True)
Path(DOWNLOADS_DIR).mkdir(parents=True, exist_ok=True)

# ─── Flask App ───────────────────────────────────────────────────────────────
# Evita errores "Too many packets in payload" cuando hay muchas interacciones
# rápidas usando long-polling.
Payload.max_decode_packets = 50

app = Flask(__name__)
socketio = SocketIO(
    app,
    cors_allowed_origins="*",
    async_mode="threading",
    ping_timeout=60,
    ping_interval=25,
    max_http_buffer_size=10 * 1024 * 1024,
)

# ─── Shared State ────────────────────────────────────────────────────────────
cmd_queue: queue.Queue = queue.Queue()
state = {
    "quality": DEFAULT_QUALITY,
    "fps": DEFAULT_FPS,
    "streaming": True,
    "active_tab": None,  # tab id
    "dark_mode": True,
}

# ─── Bookmarks & History persistence ────────────────────────────────────────
def load_json(path, default):
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def save_json(path, data):
    try:
        with open(path, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
    except Exception as e:
        print(f"[save_json] {e}")


bookmarks: list = load_json(BOOKMARKS_FILE, [])
history: list = load_json(HISTORY_FILE, [])


# ─── Tab dict ────────────────────────────────────────────────────────────────
def make_tab_info(tid, title="New Tab", url="about:blank", loading=False):
    return {
        "id": tid,
        "title": title,
        "url": url,
        "favicon": "",
        "loading": loading,
    }


# ═══════════════════════════════════════════════════════════════════════════
#  BROWSER MANAGER  (runs in its own thread, owns Playwright)
# ═══════════════════════════════════════════════════════════════════════════
class BrowserManager:
    def __init__(self):
        self.tabs: dict[str, Page] = {}            # id → Page
        self.tab_order: list[str] = []            # ordered ids
        self.active: str | None = None
        self.context = None
        self.page_to_tid: dict[int, str] = {}
        self.tab_meta: dict[str, dict] = {}       # per-tab metadata

    # ── helpers ──────────────────────────────────────────────────────────
    def _ensure_tab_meta(self, tid: str):
        """Inicializa metadata de la pestaña si no existe."""
        if tid not in self.tab_meta:
            self.tab_meta[tid] = {
                "loading": False,
                "last_click": None,
                "last_status": "",
            }

    def _tab_info(self, tid: str) -> dict:
        """Construye información serializable de una pestaña."""
        page = self.tabs.get(tid)
        meta = self.tab_meta.get(tid, {})
        if not page:
            return make_tab_info(tid, loading=meta.get("loading", False))

        title = ""
        try:
            title = page.title() or ""
        except Exception:
            pass

        url = ""
        try:
            url = page.url or ""
        except Exception:
            pass

        return make_tab_info(
            tid,
            title=title or "New Tab",
            url=url or "about:blank",
            loading=bool(meta.get("loading", False)),
        )

    def _all_tabs_info(self) -> list[dict]:
        """Devuelve información de todas las pestañas en orden."""
        return [self._tab_info(t) for t in self.tab_order]

    def _emit_tabs(self):
        """Emite listado de pestañas y activa."""
        socketio.emit("tabs_update", {
            "tabs": self._all_tabs_info(),
            "active": self.active,
        })

    def _emit_page_state(self, tid: str):
        """Emite estado ampliado de una pestaña."""
        page = self.tabs.get(tid)
        if not page:
            return

        meta = self.tab_meta.get(tid, {})
        try:
            url = page.url or ""
        except Exception:
            url = ""

        title = ""
        try:
            title = page.title() or ""
        except Exception:
            pass

        socketio.emit("page_state", {
            "tab": tid,
            "url": url,
            "title": title,
            "loading": bool(meta.get("loading", False)),
            "last_click": meta.get("last_click"),
            "status": meta.get("last_status", ""),
        })

    def _emit_status(self, message: str, tid: str | None = None):
        """Emite un mensaje de estado general."""
        socketio.emit("browser_status", {
            "tab": tid,
            "message": message,
            "ts": int(time.time() * 1000),
        })

    def _add_to_history(self, url: str, title: str):
        """Guarda navegación en historial."""
        global history
        if not url or url in ("about:blank", "chrome://newtab/"):
            return

        entry = {
            "url": url,
            "title": title or url,
            "ts": datetime.now().isoformat(),
        }

        history.insert(0, entry)
        history = history[:MAX_HISTORY]
        save_json(HISTORY_FILE, history)

    def _normalize_user_url(self, text: str) -> str:
        """Normaliza texto de la barra a URL o búsqueda."""
        text = (text or "").strip()
        if not text:
            return DEFAULT_HOME

        if text.startswith(("http://", "https://")):
            return text

        if "." in text and " " not in text:
            return "https://" + text

        return f"https://www.google.com/search?q={text}"

    def _get_tid_by_page(self, page: Page) -> str | None:
        """Busca tab id a partir del objeto Page."""
        return self.page_to_tid.get(id(page))

    def _register_page_events(self, tid: str, page: Page):
        """Registra listeners del ciclo de navegación para una pestaña."""
        self._ensure_tab_meta(tid)
        self.page_to_tid[id(page)] = tid

        def set_loading(value: bool, status: str = ""):
            self._ensure_tab_meta(tid)
            self.tab_meta[tid]["loading"] = value
            if status:
                self.tab_meta[tid]["last_status"] = status
            self._emit_tabs()
            self._emit_page_state(tid)

        def on_domcontentloaded():
            set_loading(True, "DOM loaded")

        def on_load():
            set_loading(False, "Page loaded")
            try:
                self._add_to_history(page.url, page.title())
            except Exception:
                pass

        def on_close():
            self._emit_status("Tab closed", tid)

        def on_request(req):
            # Solo marcamos loading en navigation/main frame para no spamear.
            try:
                if req.is_navigation_request():
                    set_loading(True, f"Loading {req.url}")
            except Exception:
                pass

        def on_request_finished(req):
            try:
                if req.is_navigation_request():
                    set_loading(True, "Receiving response…")
            except Exception:
                pass

        def on_request_failed(req):
            try:
                if req.is_navigation_request():
                    set_loading(False, f"Request failed: {req.failure}")
            except Exception:
                set_loading(False, "Request failed")

        page.on("domcontentloaded", lambda: on_domcontentloaded())
        page.on("load", lambda: on_load())
        page.on("close", lambda: on_close())
        page.on("request", lambda req: on_request(req))
        page.on("requestfinished", lambda req: on_request_finished(req))
        page.on("requestfailed", lambda req: on_request_failed(req))

    def _collect_click_info(self, page: Page, x: int, y: int) -> dict | None:
        """Inspecciona el elemento clickeado mediante JS."""
        try:
            result = page.evaluate(
                """
                ([x, y]) => {
                    const el = document.elementFromPoint(x, y);
                    if (!el) return null;

                    const text = (el.innerText || el.textContent || "")
                        .trim()
                        .replace(/\\s+/g, " ")
                        .slice(0, 120);

                    const href = el.href || el.closest("a")?.href || "";
                    const id = el.id || "";
                    const classes = (typeof el.className === "string" ? el.className : "")
                        .trim()
                        .replace(/\\s+/g, " ")
                        .slice(0, 120);

                    return {
                        tag: (el.tagName || "").toLowerCase(),
                        text,
                        href,
                        id,
                        classes
                    };
                }
                """,
                [x, y],
            )
            return result
        except Exception:
            return None

    # ── tab operations ──────────────────────────────────────────────────
    def new_tab(self, url: str = DEFAULT_HOME) -> str:
        """Crea una nueva pestaña y navega a la URL indicada."""
        tid = uuid.uuid4().hex[:8]
        page = self.context.new_page()
        page.set_viewport_size({"width": VIEWPORT_WIDTH, "height": VIEWPORT_HEIGHT})
        self.tabs[tid] = page
        self.tab_order.append(tid)
        self.active = tid
        self._ensure_tab_meta(tid)
        self._register_page_events(tid, page)
        self.tab_meta[tid]["loading"] = True
        self.tab_meta[tid]["last_status"] = "Opening tab…"
        self._emit_tabs()
        self._emit_page_state(tid)

        try:
            page.goto(url, wait_until="domcontentloaded", timeout=15000)
        except Exception as e:
            # Si falla por un error de certificado en HTTPS, probamos HTTP como fallback.
            err_str = str(e)
            tried_fallback = False
            if "net::ERR_CERT" in err_str and url.startswith("https://"):
                alt = "http://" + url[len("https://"):]
                try:
                    page.goto(alt, wait_until="domcontentloaded", timeout=15000)
                    tried_fallback = True
                except Exception:
                    pass

            if not tried_fallback:
                self.tab_meta[tid]["loading"] = False
                self.tab_meta[tid]["last_status"] = f"Navigation error: {e}"
                self._emit_page_state(tid)

        self._emit_tabs()
        return tid

    def close_tab(self, tid: str):
        """Cierra una pestaña."""
        if tid not in self.tabs:
            return

        try:
            page = self.tabs[tid]
            self.page_to_tid.pop(id(page), None)
            page.close()
        except Exception:
            pass

        del self.tabs[tid]
        self.tab_meta.pop(tid, None)

        if tid in self.tab_order:
            self.tab_order.remove(tid)

        if self.active == tid:
            self.active = self.tab_order[-1] if self.tab_order else None

        if not self.tab_order:
            self.new_tab()

        self._emit_tabs()
        if self.active:
            self._emit_page_state(self.active)

    def switch_tab(self, tid: str):
        """Activa una pestaña existente."""
        if tid in self.tabs:
            self.active = tid
            self._emit_tabs()
            self._emit_page_state(tid)

    def move_tab(self, tid: str, new_index: int):
        """Mueve una pestaña de posición."""
        if tid in self.tab_order:
            self.tab_order.remove(tid)
            self.tab_order.insert(min(new_index, len(self.tab_order)), tid)
            self._emit_tabs()

    # ── main loop ────────────────────────────────────────────────────────
    def run(self):
        """Loop principal del browser manager."""
        with sync_playwright() as pw:
            print("[browser] Launching Chromium…")
            self.context = pw.chromium.launch_persistent_context(
                user_data_dir=USER_DATA_DIR,
                headless=False,
                args=[
                    "--no-sandbox",
                    "--disable-gpu",
                    "--disable-software-rasterizer",
                    "--disable-dev-shm-usage",
                    "--window-size=1280,720",
                    "--disable-blink-features=AutomationControlled",
                    "--ignore-certificate-errors",
                ],
                accept_downloads=True,
                downloads_path=DOWNLOADS_DIR,
            )

            # Acepta páginas nuevas disparadas por window.open / target=_blank
            def handle_new_page(page: Page):
                tid = uuid.uuid4().hex[:8]
                page.set_viewport_size({"width": VIEWPORT_WIDTH, "height": VIEWPORT_HEIGHT})
                self.tabs[tid] = page
                self.tab_order.append(tid)
                self.active = tid
                self._ensure_tab_meta(tid)
                self._register_page_events(tid, page)
                self.tab_meta[tid]["loading"] = True
                self.tab_meta[tid]["last_status"] = "New page opened"
                self._emit_tabs()
                self._emit_page_state(tid)

            self.context.on("page", handle_new_page)

            # Primera pestaña
            if self.context.pages:
                first = self.context.pages[0]
                tid = uuid.uuid4().hex[:8]
                first.set_viewport_size({"width": VIEWPORT_WIDTH, "height": VIEWPORT_HEIGHT})
                self.tabs[tid] = first
                self.tab_order.append(tid)
                self.active = tid
                self._ensure_tab_meta(tid)
                self._register_page_events(tid, first)
                try:
                    self.tab_meta[tid]["loading"] = True
                    self.tab_meta[tid]["last_status"] = "Opening home page…"
                    first.goto(DEFAULT_HOME, wait_until="domcontentloaded", timeout=15000)
                except Exception as e:
                    self.tab_meta[tid]["loading"] = False
                    self.tab_meta[tid]["last_status"] = f"Navigation error: {e}"
            else:
                self.new_tab(DEFAULT_HOME)

            self._emit_tabs()
            if self.active:
                self._emit_page_state(self.active)

            while True:
                # 1) Process command queue
                try:
                    while not cmd_queue.empty():
                        self._process_cmd(*cmd_queue.get_nowait())
                except Exception as e:
                    print(f"[cmd] {e}")

                # 2) Capture & stream active tab
                if state["streaming"] and self.active and self.active in self.tabs:
                    try:
                        page = self.tabs[self.active]
                        frame = page.screenshot(type="jpeg", quality=state["quality"])
                        encoded = base64.b64encode(frame).decode("utf-8")

                        url = ""
                        try:
                            url = page.url or ""
                        except Exception:
                            pass

                        title = ""
                        try:
                            title = page.title() or ""
                        except Exception:
                            pass

                        meta = self.tab_meta.get(self.active, {})
                        socketio.emit("screen_update", {
                            "img": encoded,
                            "url": url,
                            "title": title,
                            "tab": self.active,
                            "loading": bool(meta.get("loading", False)),
                        })
                    except Exception:
                        pass

                time.sleep(1.0 / state["fps"])

    def _process_cmd(self, cmd: str, data):
        """Procesa comandos enviados por la UI."""
        try:
            if cmd == "sync_state":
                # Enviar estado actual (pestañas + página activa) al cliente.
                self._emit_tabs()
                if self.active:
                    self._emit_page_state(self.active)
                return

            if cmd == "clean":
                # Limpieza de cookies y almacenamiento del contexto de Playwright.
                try:
                    if self.context:
                        try:
                            self.context.clear_cookies()
                        except Exception:
                            pass

                        for page in list(self.tabs.values()):
                            try:
                                page.evaluate(
                                    """
                                    () => {
                                        try { localStorage.clear(); } catch (e) {}
                                        try { sessionStorage.clear(); } catch (e) {}
                                        try {
                                            if (window.indexedDB && indexedDB.databases) {
                                                indexedDB.databases().then(dbs => {
                                                    for (const db of dbs) {
                                                        if (db && db.name) {
                                                            indexedDB.deleteDatabase(db.name);
                                                        }
                                                    }
                                                });
                                            }
                                        } catch (e) {}
                                    }
                                    """
                                )
                            except Exception:
                                pass

                    self._emit_status("Browser data cleaned", self.active)
                except Exception as e:
                    self._emit_status(f"Clean error: {e}", self.active)
                return

            page = self.tabs.get(self.active)
            if not page and cmd not in ("new_tab",):
                return

            if cmd == "goto":
                url = self._normalize_user_url(str(data or ""))
                self.tab_meta[self.active]["loading"] = True
                self.tab_meta[self.active]["last_status"] = f"Navigating to {url}"
                self._emit_page_state(self.active)

                try:
                    page.goto(url, wait_until="domcontentloaded", timeout=15000)
                except Exception as e:
                    # Más resiliente: si falla por problema de certificado en HTTPS,
                    # intentamos automáticamente con HTTP.
                    err_str = str(e)
                    tried_fallback = False
                    if "net::ERR_CERT" in err_str and url.startswith("https://"):
                        alt = "http://" + url[len("https://"):]
                        try:
                            page.goto(alt, wait_until="domcontentloaded", timeout=15000)
                            tried_fallback = True
                        except Exception:
                            pass

                    if not tried_fallback:
                        if self.active in self.tab_meta:
                            self.tab_meta[self.active]["loading"] = False
                            self.tab_meta[self.active]["last_status"] = f"Navigation error: {e}"
                            self._emit_page_state(self.active)
                        print(f"[cmd:{cmd}] {e}")

                self._emit_tabs()

            elif cmd == "click":
                x = int(data["x"])
                y = int(data["y"])
                button = data.get("button", "left")
                click_info = self._collect_click_info(page, x, y)

                page.mouse.click(
                    x,
                    y,
                    button=button,
                    click_count=1,
                    delay=40,
                )

                self.tab_meta[self.active]["last_click"] = {
                    "x": x,
                    "y": y,
                    "button": button,
                    "element": click_info,
                    "ts": int(time.time() * 1000),
                }
                self.tab_meta[self.active]["last_status"] = "Clicked"
                socketio.emit("click_feedback", {
                    "tab": self.active,
                    "x": x,
                    "y": y,
                    "button": button,
                    "element": click_info,
                    "ts": int(time.time() * 1000),
                })
                self._emit_page_state(self.active)

            elif cmd == "dblclick":
                page.mouse.dblclick(int(data["x"]), int(data["y"]))

            elif cmd == "key":
                page.keyboard.press(data["key"])

            elif cmd == "type":
                page.keyboard.type(data["text"])

            elif cmd == "wheel":
                page.mouse.wheel(data.get("dx", 0), data.get("dy", 0))

            elif cmd == "back":
                self.tab_meta[self.active]["loading"] = True
                self.tab_meta[self.active]["last_status"] = "Going back…"
                self._emit_page_state(self.active)
                page.go_back(timeout=10000)
                self._emit_tabs()

            elif cmd == "forward":
                self.tab_meta[self.active]["loading"] = True
                self.tab_meta[self.active]["last_status"] = "Going forward…"
                self._emit_page_state(self.active)
                page.go_forward(timeout=10000)
                self._emit_tabs()

            elif cmd == "reload":
                self.tab_meta[self.active]["loading"] = True
                self.tab_meta[self.active]["last_status"] = "Reloading…"
                self._emit_page_state(self.active)
                page.reload(timeout=15000)
                self._emit_tabs()

            elif cmd == "new_tab":
                self.new_tab(data or DEFAULT_HOME)

            elif cmd == "close_tab":
                self.close_tab(data)

            elif cmd == "switch_tab":
                self.switch_tab(data)

            elif cmd == "move_tab":
                self.move_tab(data["id"], data["index"])

            elif cmd == "find":
                page.evaluate("(text) => window.find(text)", data)

            elif cmd == "zoom":
                factor = float(data)
                page.evaluate("(factor) => { document.body.style.zoom = String(factor); }", factor)

            elif cmd == "screenshot":
                frame = page.screenshot(type="png", full_page=bool(data.get("full", False)))
                encoded = base64.b64encode(frame).decode("utf-8")
                socketio.emit("screenshot_ready", {
                    "img": encoded,
                    "filename": f"screenshot_{int(time.time())}.png",
                })

            elif cmd == "print_pdf":
                pdf = page.pdf(format="A4", print_background=True)
                encoded = base64.b64encode(pdf).decode("utf-8")
                socketio.emit("pdf_ready", {
                    "data": encoded,
                    "filename": f"page_{int(time.time())}.pdf",
                })

            elif cmd == "exec_js":
                result = page.evaluate(data)
                socketio.emit("js_result", {"result": str(result)})

            elif cmd == "mousemove":
                page.mouse.move(int(data["x"]), int(data["y"]))

            elif cmd == "mousedown":
                page.mouse.down(button=data.get("button", "left"))

            elif cmd == "mouseup":
                page.mouse.up(button=data.get("button", "left"))

        except Exception as e:
            if self.active in self.tab_meta:
                self.tab_meta[self.active]["loading"] = False
                self.tab_meta[self.active]["last_status"] = f"Command error: {e}"
                self._emit_page_state(self.active)
            print(f"[cmd:{cmd}] {e}")


browser = BrowserManager()


# ═══════════════════════════════════════════════════════════════════════════
#  AUDIO — PulseAudio setup + streaming
# ═══════════════════════════════════════════════════════════════════════════
audio_state = {"source": None, "pulse_ok": False}


def setup_pulseaudio():
    """Ensure PulseAudio is running with a virtual sink for capturing browser audio."""
    try:
        rc = subprocess.run(["pulseaudio", "--check"], capture_output=True).returncode
        if rc != 0:
            print("[audio] Starting PulseAudio…")
            subprocess.Popen(
                ["pulseaudio", "--start", "--exit-idle-time=-1"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            time.sleep(1)

        result = subprocess.run(
            ["pactl", "list", "short", "sinks"],
            capture_output=True,
            text=True,
        )
        if "remote_audio" not in result.stdout:
            print("[audio] Creating virtual sink 'remote_audio'…")
            subprocess.run(
                [
                    "pactl",
                    "load-module",
                    "module-null-sink",
                    "sink_name=remote_audio",
                    "sink_properties=device.description=RemoteAudio",
                ],
                capture_output=True,
                text=True,
            )

        subprocess.run(["pactl", "set-default-sink", "remote_audio"], capture_output=True)

        result = subprocess.run(
            ["pactl", "list", "short", "sources"],
            capture_output=True,
            text=True,
        )

        monitor_source = None
        for line in result.stdout.strip().splitlines():
            parts = line.split("\t")
            if len(parts) >= 2 and "remote_audio" in parts[1] and "monitor" in parts[1]:
                monitor_source = parts[1]
                break

        if not monitor_source:
            monitor_source = "remote_audio.monitor"

        audio_state["source"] = monitor_source
        audio_state["pulse_ok"] = True
        print(f"[audio] PulseAudio OK — monitor source: {monitor_source}")

    except FileNotFoundError:
        print("[audio] PulseAudio not installed — audio disabled")
        audio_state["pulse_ok"] = False
    except Exception as e:
        print(f"[audio] PulseAudio setup failed: {e}")
        audio_state["pulse_ok"] = False


def generate_audio():
    """
    Generador de audio MP3 desde PulseAudio.

    No devuelve yield vacío inicial porque eso puede dejar respuestas
    inconsistentes en algunos entornos WSGI.
    """
    if not audio_state["pulse_ok"] or not audio_state["source"]:
        print("[audio] Cannot stream — PulseAudio not available")
        return

    source = audio_state["source"]
    command = [
        "ffmpeg",
        "-nostdin",
        "-f", "pulse",
        "-i", source,
        "-ac", "2",
        "-ar", "44100",
        "-acodec", "libmp3lame",
        "-ab", "128k",
        "-fflags", "+nobuffer+flush_packets",
        "-flags", "low_delay",
        "-probesize", "32",
        "-analyzeduration", "0",
        "-f", "mp3",
        "pipe:1",
    ]
    print(f"[audio] Starting ffmpeg: {' '.join(command)}")

    process = subprocess.Popen(
        command,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )

    try:
        while True:
            chunk = process.stdout.read(4096)
            if not chunk:
                rc = process.poll()
                if rc is not None:
                    stderr_out = process.stderr.read().decode(errors="replace")
                    print(f"[audio] ffmpeg exited with code {rc}: {stderr_out[:500]}")
                    break
                time.sleep(0.02)
                continue
            yield chunk
    except GeneratorExit:
        pass
    finally:
        try:
            process.kill()
        except Exception:
            pass
        try:
            process.wait(timeout=1)
        except Exception:
            pass


@app.route("/audio_feed")
def audio_feed():
    if not audio_state["pulse_ok"] or not audio_state["source"]:
        return Response(status=204)

    return Response(
        generate_audio(),
        mimetype="audio/mpeg",
        headers={
            "Cache-Control": "no-cache, no-store",
            "X-Accel-Buffering": "no",
            "Connection": "keep-alive",
        },
    )


@app.route("/api/audio_status")
def audio_status():
    return jsonify({
        "available": audio_state["pulse_ok"],
        "source": audio_state["source"],
    })


# ─── Downloads listing ──────────────────────────────────────────────────────
@app.route("/api/downloads")
def api_downloads():
    files = []
    for f in sorted(Path(DOWNLOADS_DIR).iterdir(), key=lambda x: x.stat().st_mtime, reverse=True):
        if f.is_file():
            mt, _ = mimetypes.guess_type(f.name)
            files.append({
                "name": f.name,
                "size": f.stat().st_size,
                "mtime": datetime.fromtimestamp(f.stat().st_mtime).isoformat(),
                "mime": mt or "application/octet-stream",
            })
    return jsonify(files)


@app.route("/downloads/<path:filename>")
def download_file(filename):
    return send_from_directory(DOWNLOADS_DIR, filename, as_attachment=True)


@app.route("/api/clean", methods=["POST"])
def api_clean():
    """Limpia historial, bookmarks, descargas y datos de almacenamiento."""
    global history, bookmarks

    # Limpia historial y bookmarks
    history = []
    bookmarks = []
    save_json(HISTORY_FILE, history)
    save_json(BOOKMARKS_FILE, bookmarks)

    # Borra descargas
    try:
        for f in Path(DOWNLOADS_DIR).iterdir():
            try:
                if f.is_file() or f.is_symlink():
                    f.unlink(missing_ok=True)
                elif f.is_dir():
                    import shutil

                    shutil.rmtree(f, ignore_errors=True)
            except Exception:
                pass
    except FileNotFoundError:
        pass

    # Pide al hilo del navegador que limpie cookies y storage del contexto.
    cmd_queue.put(("clean", None))

    return jsonify({"ok": True})


# ─── Bookmarks API ──────────────────────────────────────────────────────────
@app.route("/api/bookmarks", methods=["GET"])
def get_bookmarks():
    return jsonify(bookmarks)


@app.route("/api/bookmarks", methods=["POST"])
def add_bookmark():
    data = request.json or {}
    bm = {
        "url": data["url"],
        "title": data.get("title", data["url"]),
        "ts": datetime.now().isoformat(),
    }
    bookmarks.append(bm)
    save_json(BOOKMARKS_FILE, bookmarks)
    return jsonify(bm)


@app.route("/api/bookmarks", methods=["DELETE"])
def del_bookmark():
    url = (request.json or {}).get("url")
    global bookmarks
    bookmarks = [b for b in bookmarks if b["url"] != url]
    save_json(BOOKMARKS_FILE, bookmarks)
    return jsonify({"ok": True})


# ─── History API ─────────────────────────────────────────────────────────────
@app.route("/api/history")
def get_history():
    return jsonify(history[:100])


@app.route("/api/history", methods=["DELETE"])
def clear_history():
    global history
    history = []
    save_json(HISTORY_FILE, history)
    return jsonify({"ok": True})


# ═══════════════════════════════════════════════════════════════════════════
#  SOCKET.IO HANDLERS
# ═══════════════════════════════════════════════════════════════════════════
@socketio.on("connect")
def on_connect():
    """Envía estado inicial al conectar el cliente."""
    # Pedimos al hilo del navegador que emita el estado actual.
    cmd_queue.put(("sync_state", None))


@socketio.on("click")
def h_click(d):
    cmd_queue.put(("click", d))


@socketio.on("dblclick")
def h_dbl(d):
    cmd_queue.put(("dblclick", d))


@socketio.on("goto")
def h_goto(u):
    cmd_queue.put(("goto", u))


@socketio.on("key")
def h_key(d):
    cmd_queue.put(("key", d))


@socketio.on("type")
def h_type(d):
    cmd_queue.put(("type", d))


@socketio.on("wheel")
def h_wheel(d):
    cmd_queue.put(("wheel", d))


@socketio.on("nav")
def h_nav(action):
    cmd_queue.put((action, None))


@socketio.on("mousemove")
def h_mm(d):
    cmd_queue.put(("mousemove", d))


@socketio.on("mousedown")
def h_md(d):
    cmd_queue.put(("mousedown", d))


@socketio.on("mouseup")
def h_mu(d):
    cmd_queue.put(("mouseup", d))


@socketio.on("set_quality")
def h_q(v):
    state["quality"] = max(20, min(100, int(v)))


@socketio.on("set_fps")
def h_fps(v):
    state["fps"] = max(1, min(60, int(v)))


@socketio.on("toggle_stream")
def h_stream(v):
    state["streaming"] = bool(v)


@socketio.on("new_tab")
def h_newtab(url=None):
    cmd_queue.put(("new_tab", url))


@socketio.on("close_tab")
def h_closetab(tid):
    cmd_queue.put(("close_tab", tid))


@socketio.on("switch_tab")
def h_switch(tid):
    cmd_queue.put(("switch_tab", tid))


@socketio.on("move_tab")
def h_movetab(d):
    cmd_queue.put(("move_tab", d))


@socketio.on("find")
def h_find(text):
    cmd_queue.put(("find", text))


@socketio.on("zoom")
def h_zoom(factor):
    cmd_queue.put(("zoom", factor))


@socketio.on("screenshot")
def h_ss(d=None):
    cmd_queue.put(("screenshot", d or {}))


@socketio.on("print_pdf")
def h_pdf():
    cmd_queue.put(("print_pdf", None))


@socketio.on("exec_js")
def h_js(code):
    cmd_queue.put(("exec_js", code))


# ═══════════════════════════════════════════════════════════════════════════
#  FRONTEND
# ═══════════════════════════════════════════════════════════════════════════
@app.route("/")
def index():
    return render_template_string(HTML_TEMPLATE)


HTML_TEMPLATE = r"""
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Cloud Browser</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link href="https://fonts.googleapis.com/css2?family=JetBrains+Mono:wght@400;500;600&family=Plus+Jakarta+Sans:wght@400;500;600;700&display=swap" rel="stylesheet">
<style>
:root {
  --bg-primary: #0c0c0e;
  --bg-secondary: #141417;
  --bg-tertiary: #1c1c21;
  --bg-hover: #26262d;
  --bg-active: #2f2f38;
  --border: #2a2a33;
  --border-focus: #5b5bd6;
  --text-primary: #ececf1;
  --text-secondary: #8e8ea0;
  --text-muted: #565869;
  --accent: #5b5bd6;
  --accent-hover: #6e6ede;
  --accent-glow: rgba(91, 91, 214, 0.15);
  --danger: #e5484d;
  --danger-hover: #f26467;
  --success: #30a46c;
  --warning: #f5a623;
  --radius-sm: 6px;
  --radius-md: 8px;
  --radius-lg: 12px;
  --font-ui: 'Plus Jakarta Sans', -apple-system, system-ui, sans-serif;
  --font-mono: 'JetBrains Mono', 'Fira Code', monospace;
  --shadow-sm: 0 1px 2px rgba(0,0,0,0.4);
  --shadow-md: 0 4px 12px rgba(0,0,0,0.5);
  --shadow-lg: 0 8px 32px rgba(0,0,0,0.6);
  --tab-height: 38px;
  --toolbar-height: 46px;
}

* { margin: 0; padding: 0; box-sizing: border-box; }
body {
  font-family: var(--font-ui);
  background: var(--bg-primary);
  color: var(--text-primary);
  height: 100vh;
  display: flex;
  flex-direction: column;
  overflow: hidden;
  user-select: none;
}

#loading-bar {
  position: fixed;
  top: 0;
  left: 0;
  height: 3px;
  width: 0%;
  background: var(--accent);
  box-shadow: 0 0 12px var(--accent);
  z-index: 5000;
  opacity: 0;
  transition: opacity 0.2s ease, width 0.2s linear;
}
#loading-bar.show { opacity: 1; }

#click-indicator {
  position: fixed;
  width: 18px;
  height: 18px;
  margin-left: -9px;
  margin-top: -9px;
  border: 2px solid var(--accent);
  border-radius: 50%;
  pointer-events: none;
  z-index: 4000;
  opacity: 0;
  transform: scale(0.7);
}
#click-indicator.show {
  animation: clickPulse 0.45s ease-out;
}
@keyframes clickPulse {
  0% { opacity: 0.95; transform: scale(0.5); }
  100% { opacity: 0; transform: scale(2.3); }
}

/* ─── TAB BAR ───────────────────────────────────────────────────────── */
#tab-bar {
  display: flex;
  align-items: center;
  background: var(--bg-primary);
  height: var(--tab-height);
  min-height: var(--tab-height);
  padding: 0 4px;
  gap: 1px;
  border-bottom: 1px solid var(--border);
  overflow-x: auto;
  scrollbar-width: none;
}
#tab-bar::-webkit-scrollbar { display: none; }

#tabs-container {
  display: flex;
  align-items: center;
  gap: 1px;
  min-width: 0;
}

.tab {
  display: flex;
  align-items: center;
  gap: 6px;
  height: 30px;
  padding: 0 12px;
  background: transparent;
  border: none;
  border-radius: var(--radius-sm);
  color: var(--text-secondary);
  font-family: var(--font-ui);
  font-size: 12px;
  font-weight: 500;
  cursor: pointer;
  white-space: nowrap;
  max-width: 220px;
  min-width: 70px;
  transition: all 0.15s ease;
  position: relative;
}
.tab:hover { background: var(--bg-hover); color: var(--text-primary); }
.tab.active {
  background: var(--bg-tertiary);
  color: var(--text-primary);
}
.tab.loading::before {
  content: '';
  position: absolute;
  left: 8px;
  top: 50%;
  width: 8px;
  height: 8px;
  margin-top: -4px;
  border: 2px solid var(--text-muted);
  border-top-color: var(--accent);
  border-radius: 50%;
  animation: spin 0.8s linear infinite;
}
.tab.loading .tab-title { margin-left: 10px; }

.tab .tab-title {
  overflow: hidden;
  text-overflow: ellipsis;
  flex: 1;
  text-align: left;
}
.tab .tab-close {
  width: 16px;
  height: 16px;
  border-radius: 50%;
  display: flex;
  align-items: center;
  justify-content: center;
  font-size: 14px;
  line-height: 1;
  opacity: 0;
  transition: all 0.1s;
  flex-shrink: 0;
}
.tab:hover .tab-close { opacity: 0.6; }
.tab .tab-close:hover { opacity: 1; background: var(--danger); color: white; }

#new-tab-btn {
  width: 28px;
  height: 28px;
  border: none;
  background: transparent;
  color: var(--text-secondary);
  font-size: 18px;
  cursor: pointer;
  border-radius: var(--radius-sm);
  display: flex;
  align-items: center;
  justify-content: center;
  flex-shrink: 0;
  transition: all 0.15s;
}
#new-tab-btn:hover { background: var(--bg-hover); color: var(--text-primary); }

@keyframes spin {
  from { transform: rotate(0deg); }
  to { transform: rotate(360deg); }
}

/* ─── TOOLBAR ───────────────────────────────────────────────────────── */
#toolbar {
  display: flex;
  align-items: center;
  background: var(--bg-secondary);
  height: var(--toolbar-height);
  min-height: var(--toolbar-height);
  padding: 0 8px;
  gap: 4px;
  border-bottom: 1px solid var(--border);
}

.nav-btn {
  width: 32px;
  height: 32px;
  border: none;
  background: transparent;
  color: var(--text-secondary);
  font-size: 16px;
  cursor: pointer;
  border-radius: var(--radius-sm);
  display: flex;
  align-items: center;
  justify-content: center;
  transition: all 0.15s;
}
.nav-btn:hover { background: var(--bg-hover); color: var(--text-primary); }
.nav-btn:active { background: var(--bg-active); }
.nav-btn.active-feature { color: var(--accent); }

#url-container {
  flex: 1;
  display: flex;
  align-items: center;
  background: var(--bg-tertiary);
  border: 1px solid var(--border);
  border-radius: var(--radius-lg);
  padding: 0 12px;
  height: 34px;
  gap: 8px;
  transition: border-color 0.2s;
}
#url-container:focus-within { border-color: var(--border-focus); box-shadow: 0 0 0 3px var(--accent-glow); }

#url-icon {
  font-size: 12px;
  color: var(--text-muted);
  flex-shrink: 0;
}
#url-bar {
  flex: 1;
  border: none;
  background: transparent;
  color: var(--text-primary);
  font-family: var(--font-ui);
  font-size: 13px;
  outline: none;
}
#url-bar::placeholder { color: var(--text-muted); }

#bookmark-btn {
  background: none;
  border: none;
  color: var(--text-muted);
  cursor: pointer;
  font-size: 16px;
  padding: 2px;
  transition: color 0.15s;
}
#bookmark-btn:hover { color: var(--warning); }
#bookmark-btn.bookmarked { color: var(--warning); }

.toolbar-sep {
  width: 1px;
  height: 22px;
  background: var(--border);
  margin: 0 2px;
}

/* ─── DROPDOWN MENUS ────────────────────────────────────────────────── */
.dropdown-anchor { position: relative; }
.dropdown {
  display: none;
  position: absolute;
  top: calc(100% + 6px);
  right: 0;
  background: var(--bg-secondary);
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  box-shadow: var(--shadow-lg);
  min-width: 260px;
  max-height: 420px;
  overflow-y: auto;
  z-index: 1000;
  padding: 4px;
}
.dropdown.show { display: block; }
.dropdown-header {
  padding: 10px 12px 6px;
  font-size: 11px;
  font-weight: 600;
  color: var(--text-muted);
  text-transform: uppercase;
  letter-spacing: 0.05em;
  display: flex;
  justify-content: space-between;
  align-items: center;
}
.dropdown-header button {
  background: none;
  border: none;
  color: var(--danger);
  cursor: pointer;
  font-size: 11px;
  font-family: var(--font-ui);
}
.dropdown-item {
  display: flex;
  flex-direction: column;
  padding: 8px 12px;
  border-radius: var(--radius-sm);
  cursor: pointer;
  transition: background 0.1s;
  text-decoration: none;
  color: inherit;
}
.dropdown-item:hover { background: var(--bg-hover); }
.dropdown-item .di-title {
  font-size: 13px;
  color: var(--text-primary);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.dropdown-item .di-url {
  font-size: 11px;
  color: var(--text-muted);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.dropdown-item .di-meta {
  font-size: 11px;
  color: var(--text-muted);
  display: flex;
  justify-content: space-between;
  gap: 12px;
}
.dropdown-empty {
  padding: 20px;
  text-align: center;
  color: var(--text-muted);
  font-size: 13px;
}

/* ─── VIEWPORT ──────────────────────────────────────────────────────── */
#viewport {
  flex: 1;
  display: flex;
  justify-content: center;
  align-items: center;
  background: #000;
  position: relative;
  overflow: hidden;
}
#display {
  max-width: 100%;
  max-height: 100%;
  image-rendering: auto;
}
#viewport.crosshair #display { cursor: crosshair; }

#loading-overlay {
  position: absolute;
  top: 14px;
  right: 14px;
  background: rgba(20,20,23,0.92);
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  padding: 8px 10px;
  display: none;
  align-items: center;
  gap: 8px;
  font-size: 12px;
  color: var(--text-secondary);
  box-shadow: var(--shadow-md);
}
#loading-overlay.show { display: flex; }
#loading-overlay .spinner {
  width: 14px;
  height: 14px;
  border: 2px solid var(--text-muted);
  border-top-color: var(--accent);
  border-radius: 50%;
  animation: spin 0.8s linear infinite;
}

#click-info {
  position: absolute;
  left: 14px;
  bottom: 14px;
  min-width: 260px;
  max-width: 520px;
  background: rgba(20,20,23,0.94);
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  padding: 10px 12px;
  display: none;
  box-shadow: var(--shadow-md);
}
#click-info.show { display: block; }
#click-info .ci-title {
  font-size: 11px;
  color: var(--text-muted);
  margin-bottom: 6px;
  text-transform: uppercase;
  letter-spacing: 0.05em;
}
#click-info .ci-line {
  font-size: 12px;
  color: var(--text-secondary);
  margin-top: 3px;
  word-break: break-word;
}
#click-info code {
  font-family: var(--font-mono);
  color: var(--text-primary);
  background: var(--bg-tertiary);
  border-radius: 4px;
  padding: 1px 5px;
}

/* ─── STATUS BAR ────────────────────────────────────────────────────── */
#statusbar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  background: var(--bg-secondary);
  height: 26px;
  padding: 0 10px;
  font-size: 11px;
  font-family: var(--font-mono);
  color: var(--text-muted);
  border-top: 1px solid var(--border);
}
.status-left, .status-right { display: flex; gap: 14px; align-items: center; }
.status-dot {
  width: 7px;
  height: 7px;
  border-radius: 50%;
  background: var(--success);
  display: inline-block;
  margin-right: 4px;
}
.status-dot.disconnected { background: var(--danger); }

/* ─── FIND BAR ──────────────────────────────────────────────────────── */
#find-bar {
  display: none;
  position: absolute;
  top: 0;
  right: 20px;
  background: var(--bg-secondary);
  border: 1px solid var(--border);
  border-top: none;
  border-radius: 0 0 var(--radius-md) var(--radius-md);
  padding: 8px 12px;
  z-index: 100;
  box-shadow: var(--shadow-md);
  gap: 6px;
  align-items: center;
}
#find-bar.show { display: flex; }
#find-input {
  background: var(--bg-tertiary);
  border: 1px solid var(--border);
  border-radius: var(--radius-sm);
  color: var(--text-primary);
  padding: 4px 8px;
  font-size: 13px;
  font-family: var(--font-ui);
  outline: none;
  width: 220px;
}
#find-input:focus { border-color: var(--border-focus); }

/* ─── SETTINGS PANEL ────────────────────────────────────────────────── */
.settings-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 8px 12px;
}
.settings-row label {
  font-size: 13px;
  color: var(--text-secondary);
}
.settings-row select, .settings-row input[type="range"] {
  background: var(--bg-tertiary);
  border: 1px solid var(--border);
  color: var(--text-primary);
  border-radius: var(--radius-sm);
  padding: 3px 6px;
  font-size: 12px;
  font-family: var(--font-ui);
}
input[type="range"] {
  -webkit-appearance: none;
  height: 4px;
  background: var(--bg-active);
  border-radius: 2px;
  outline: none;
  border: none;
  width: 100px;
}
input[type="range"]::-webkit-slider-thumb {
  -webkit-appearance: none;
  width: 14px;
  height: 14px;
  background: var(--accent);
  border-radius: 50%;
  cursor: pointer;
}

/* ─── TOAST ─────────────────────────────────────────────────────────── */
#toast-container {
  position: fixed;
  bottom: 40px;
  right: 20px;
  z-index: 9999;
  display: flex;
  flex-direction: column;
  gap: 8px;
}
.toast {
  background: var(--bg-secondary);
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  padding: 10px 16px;
  font-size: 13px;
  color: var(--text-primary);
  box-shadow: var(--shadow-lg);
  animation: slideIn 0.3s ease;
  max-width: 380px;
}
@keyframes slideIn {
  from { transform: translateX(100%); opacity: 0; }
  to { transform: translateX(0); opacity: 1; }
}

/* ─── CONTEXT MENU ──────────────────────────────────────────────────── */
#context-menu {
  display: none;
  position: fixed;
  background: var(--bg-secondary);
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  box-shadow: var(--shadow-lg);
  padding: 4px;
  z-index: 2000;
  min-width: 180px;
}
#context-menu.show { display: block; }
.ctx-item {
  display: flex;
  align-items: center;
  gap: 10px;
  padding: 7px 12px;
  border-radius: var(--radius-sm);
  cursor: pointer;
  font-size: 13px;
  color: var(--text-secondary);
  transition: all 0.1s;
}
.ctx-item:hover { background: var(--bg-hover); color: var(--text-primary); }
.ctx-item .ctx-key {
  margin-left: auto;
  font-size: 11px;
  font-family: var(--font-mono);
  color: var(--text-muted);
}
.ctx-sep { height: 1px; background: var(--border); margin: 4px 8px; }

.hidden { display: none !important; }

@media (max-width: 768px) {
  .tab { max-width: 120px; padding: 0 8px; }
  #toolbar { padding: 0 4px; gap: 2px; }
  .nav-btn { width: 28px; height: 28px; font-size: 14px; }
}
</style>
</head>
<body>
  <div id="loading-bar"></div>
  <div id="click-indicator"></div>

  <!-- TAB BAR -->
  <div id="tab-bar">
    <div id="tabs-container"></div>
    <button id="new-tab-btn" title="New Tab (Ctrl+T)">+</button>
  </div>

  <!-- TOOLBAR -->
  <div id="toolbar">
    <button class="nav-btn" id="btn-back" title="Back (Alt+←)">◀</button>
    <button class="nav-btn" id="btn-fwd" title="Forward (Alt+→)">▶</button>
    <button class="nav-btn" id="btn-reload" title="Reload (F5)">⟳</button>

    <div id="url-container">
      <span id="url-icon">🔒</span>
      <input id="url-bar" type="text" placeholder="Search or enter URL…" spellcheck="false" autocomplete="off">
      <button id="bookmark-btn" title="Bookmark this page">☆</button>
    </div>

    <div class="toolbar-sep"></div>

    <div class="dropdown-anchor">
      <button class="nav-btn" id="btn-bookmarks" title="Bookmarks">★</button>
      <div class="dropdown" id="bookmarks-dropdown">
        <div class="dropdown-header">Bookmarks</div>
        <div id="bookmarks-list"></div>
      </div>
    </div>

    <div class="dropdown-anchor">
      <button class="nav-btn" id="btn-history" title="History">⏱</button>
      <div class="dropdown" id="history-dropdown">
        <div class="dropdown-header">
          History
          <button onclick="clearHistory()">Clear All</button>
        </div>
        <div id="history-list"></div>
      </div>
    </div>

    <div class="dropdown-anchor">
      <button class="nav-btn" id="btn-downloads" title="Downloads">⬇</button>
      <div class="dropdown" id="downloads-dropdown">
        <div class="dropdown-header">Downloads</div>
        <div id="downloads-list"></div>
      </div>
    </div>

    <div class="toolbar-sep"></div>

    <button class="nav-btn" id="btn-find" title="Find (Ctrl+F)">🔍</button>
    <button class="nav-btn" id="btn-screenshot" title="Screenshot">📷</button>

    <div class="dropdown-anchor">
      <button class="nav-btn" id="btn-settings" title="Settings">⚙</button>
      <div class="dropdown" id="settings-dropdown" style="min-width:240px;">
        <div class="dropdown-header">Settings</div>
        <div class="settings-row">
          <label>Quality</label>
          <div style="display:flex;align-items:center;gap:6px;">
            <input type="range" id="quality-slider" min="20" max="100" value="50">
            <span id="quality-val" style="font-size:11px;font-family:var(--font-mono);width:30px;">50</span>
          </div>
        </div>
        <div class="settings-row">
          <label>FPS</label>
          <div style="display:flex;align-items:center;gap:6px;">
            <input type="range" id="fps-slider" min="5" max="60" value="20">
            <span id="fps-val" style="font-size:11px;font-family:var(--font-mono);width:30px;">20</span>
          </div>
        </div>
        <div class="settings-row">
          <label>Zoom</label>
          <select id="zoom-select">
            <option value="0.5">50%</option>
            <option value="0.75">75%</option>
            <option value="1" selected>100%</option>
            <option value="1.25">125%</option>
            <option value="1.5">150%</option>
          </select>
        </div>
        <div class="settings-row">
          <label>Audio</label>
          <button class="nav-btn" id="btn-audio" style="width:auto;padding:0 8px;font-size:12px;">🔈 Off</button>
        </div>
      </div>
    </div>

    <button class="nav-btn" id="btn-clean" title="Clean all data">🧹</button>

    <button class="nav-btn" id="btn-fullscreen" title="Fullscreen (F11)">⛶</button>
  </div>

  <!-- FIND BAR -->
  <div id="find-bar">
    <input id="find-input" placeholder="Find on page…">
    <button class="nav-btn" onclick="doFind()" style="width:28px;height:28px;font-size:13px;">↵</button>
    <button class="nav-btn" onclick="closeFindBar()" style="width:28px;height:28px;font-size:14px;">✕</button>
  </div>

  <!-- VIEWPORT -->
  <div id="viewport" class="crosshair">
    <img id="display" draggable="false">
    <div id="loading-overlay">
      <div class="spinner"></div>
      <span id="loading-text">Loading…</span>
    </div>
    <div id="click-info">
      <div class="ci-title">Last click</div>
      <div class="ci-line" id="ci-pos"></div>
      <div class="ci-line" id="ci-el"></div>
      <div class="ci-line" id="ci-text"></div>
      <div class="ci-line" id="ci-href"></div>
    </div>
  </div>

  <!-- STATUS BAR -->
  <div id="statusbar">
    <div class="status-left">
      <span><span class="status-dot" id="conn-dot"></span><span id="conn-text">Connected</span></span>
      <span id="st-fps">-- FPS</span>
      <span id="st-loading">Idle</span>
    </div>
    <div class="status-right">
      <span id="st-res">1280×720</span>
      <span id="st-quality">Q: 50</span>
      <span id="st-status">Ready</span>
    </div>
  </div>

  <!-- CONTEXT MENU -->
  <div id="context-menu">
    <div class="ctx-item" onclick="ctxAction('back')">◀ Back<span class="ctx-key">Alt+←</span></div>
    <div class="ctx-item" onclick="ctxAction('forward')">▶ Forward<span class="ctx-key">Alt+→</span></div>
    <div class="ctx-item" onclick="ctxAction('reload')">⟳ Reload<span class="ctx-key">F5</span></div>
    <div class="ctx-sep"></div>
    <div class="ctx-item" onclick="ctxAction('screenshot')">📷 Screenshot</div>
    <div class="ctx-item" onclick="ctxAction('pdf')">📄 Save as PDF</div>
    <div class="ctx-sep"></div>
    <div class="ctx-item" onclick="ctxAction('newtab')">+ New Tab<span class="ctx-key">Ctrl+T</span></div>
  </div>

  <!-- TOAST CONTAINER -->
  <div id="toast-container"></div>

  <!-- AUDIO -->
  <audio id="audio-player" preload="none">
    <source src="/audio_feed" type="audio/mpeg">
  </audio>

  <script src="https://cdnjs.cloudflare.com/ajax/libs/socket.io/4.7.4/socket.io.min.js"></script>
  <script>
const VIEWPORT_WIDTH = 1280;
const VIEWPORT_HEIGHT = 720;

const socket = io({
  transports: ['polling'],
  upgrade: false,
  reconnection: true,
  reconnectionDelay: 1000,
  reconnectionDelayMax: 5000,
  reconnectionAttempts: Infinity,
});

const img = document.getElementById('display');
const urlBar = document.getElementById('url-bar');
const audio = document.getElementById('audio-player');
const tabsContainer = document.getElementById('tabs-container');
const connDot = document.getElementById('conn-dot');
const connText = document.getElementById('conn-text');
const loadingBar = document.getElementById('loading-bar');
const loadingOverlay = document.getElementById('loading-overlay');
const loadingText = document.getElementById('loading-text');
const clickIndicator = document.getElementById('click-indicator');

let currentUrl = '';
let currentTabs = [];
let activeTab = null;
let fpsCounter = 0;
let displayedFps = 0;
let audioPlaying = false;
let dragButton = null;
let currentLoading = false;
let loadingTimer = null;
let loadingProgress = 0;
let bookmarksCache = [];

setInterval(() => {
  displayedFps = fpsCounter;
  fpsCounter = 0;
  document.getElementById('st-fps').textContent = displayedFps + ' FPS';
}, 1000);

function setLoading(isLoading, text = 'Loading…') {
  currentLoading = !!isLoading;
  document.getElementById('st-loading').textContent = currentLoading ? 'Loading…' : 'Idle';
  if (text) {
    document.getElementById('st-status').textContent = text;
    loadingText.textContent = text;
  }

  if (currentLoading) {
    loadingOverlay.classList.add('show');
    loadingBar.classList.add('show');
    startLoadingBar();
  } else {
    stopLoadingBar();
    loadingOverlay.classList.remove('show');
  }
}

function startLoadingBar() {
  clearInterval(loadingTimer);
  loadingProgress = 8;
  loadingBar.style.width = loadingProgress + '%';
  loadingTimer = setInterval(() => {
    if (!currentLoading) return;
    if (loadingProgress < 85) {
      loadingProgress += Math.max(1, (90 - loadingProgress) * 0.06);
      loadingBar.style.width = Math.min(90, loadingProgress) + '%';
    }
  }, 120);
}

function stopLoadingBar() {
  clearInterval(loadingTimer);
  loadingProgress = 100;
  loadingBar.style.width = '100%';
  setTimeout(() => {
    loadingBar.classList.remove('show');
    loadingBar.style.width = '0%';
  }, 180);
}

function showClickIndicator(clientX, clientY) {
  clickIndicator.style.left = clientX + 'px';
  clickIndicator.style.top = clientY + 'px';
  clickIndicator.classList.remove('show');
  void clickIndicator.offsetWidth;
  clickIndicator.classList.add('show');
}

function showClickInfo(payload) {
  const box = document.getElementById('click-info');
  const el = payload.element || {};
  document.getElementById('ci-pos').innerHTML = `Pos: <code>${payload.x}, ${payload.y}</code> · Botón: <code>${escHtml(payload.button || 'left')}</code>`;
  document.getElementById('ci-el').innerHTML = `Elemento: <code>${escHtml(el.tag || 'unknown')}</code>${el.id ? ' #' + escHtml(el.id) : ''}${el.classes ? ' .' + escHtml(el.classes) : ''}`;
  document.getElementById('ci-text').innerHTML = el.text ? `Texto: ${escHtml(el.text)}` : '';
  document.getElementById('ci-href').innerHTML = el.href ? `Href: ${escHtml(el.href)}` : '';
  box.classList.add('show');
  clearTimeout(box._hideTimer);
  box._hideTimer = setTimeout(() => box.classList.remove('show'), 4500);
}

socket.on('connect', () => {
  connDot.classList.remove('disconnected');
  connText.textContent = 'Connected';
  console.log('[ws] connected');
});

socket.on('disconnect', (reason) => {
  connDot.classList.add('disconnected');
  connText.textContent = 'Disconnected';
  console.log('[ws] disconnected:', reason);
});

socket.on('reconnect', (attempt) => {
  connDot.classList.remove('disconnected');
  connText.textContent = 'Connected';
  toast('Reconnected');
  console.log('[ws] reconnected after', attempt, 'attempts');
});

socket.on('reconnect_attempt', (attempt) => {
  connText.textContent = 'Reconnecting… (' + attempt + ')';
});

socket.on('screen_update', (data) => {
  img.src = 'data:image/jpeg;base64,' + data.img;
  fpsCounter++;

  if (document.activeElement !== urlBar) {
    urlBar.value = data.url || '';
    currentUrl = data.url || '';
    updateUrlIcon();
    updateBookmarkBtn();
  }

  if (typeof data.loading === 'boolean' && data.tab === activeTab) {
    setLoading(data.loading, data.loading ? 'Loading…' : 'Ready');
  }

  if (data.title && data.tab === activeTab) {
    document.title = data.title + ' — Cloud Browser';
  }
});

socket.on('tabs_update', (data) => {
  currentTabs = data.tabs || [];
  activeTab = data.active || null;
  renderTabs();
});

socket.on('page_state', (data) => {
  if (!data || data.tab !== activeTab) return;
  currentUrl = data.url || '';
  if (document.activeElement !== urlBar) {
    urlBar.value = currentUrl;
  }
  updateUrlIcon();
  updateBookmarkBtn();
  setLoading(!!data.loading, data.status || (data.loading ? 'Loading…' : 'Ready'));
  if (data.title) {
    document.title = data.title + ' — Cloud Browser';
  }
  if (data.last_click) {
    showClickInfo(data.last_click);
  }
});

socket.on('browser_status', (data) => {
  if (!data || (data.tab && data.tab !== activeTab)) return;
  if (data.message) {
    document.getElementById('st-status').textContent = data.message;
  }
});

socket.on('click_feedback', (data) => {
  if (!data || data.tab !== activeTab) return;
  showClickInfo(data);
});

socket.on('screenshot_ready', (data) => {
  const a = document.createElement('a');
  a.href = 'data:image/png;base64,' + data.img;
  a.download = data.filename;
  a.click();
  toast('Screenshot saved');
});

socket.on('pdf_ready', (data) => {
  const a = document.createElement('a');
  a.href = 'data:application/pdf;base64,' + data.data;
  a.download = data.filename;
  a.click();
  toast('PDF saved');
});

socket.on('js_result', (data) => {
  toast('JS: ' + data.result);
});

function renderTabs() {
  tabsContainer.innerHTML = '';
  currentTabs.forEach(tab => {
    const el = document.createElement('button');
    el.className = 'tab' + (tab.id === activeTab ? ' active' : '') + (tab.loading ? ' loading' : '');
    el.innerHTML = `
      <span class="tab-title">${escHtml(tab.title || 'New Tab')}</span>
      <span class="tab-close" data-id="${tab.id}">×</span>
    `;
    el.addEventListener('click', (e) => {
      if (e.target.classList.contains('tab-close')) {
        socket.emit('close_tab', e.target.dataset.id);
      } else {
        socket.emit('switch_tab', tab.id);
      }
    });
    el.addEventListener('auxclick', (e) => {
      if (e.button === 1) {
        e.preventDefault();
        socket.emit('close_tab', tab.id);
      }
    });
    tabsContainer.appendChild(el);
  });
}

document.getElementById('new-tab-btn').onclick = () => socket.emit('new_tab');

document.getElementById('btn-back').onclick = () => socket.emit('nav', 'back');
document.getElementById('btn-fwd').onclick = () => socket.emit('nav', 'forward');
document.getElementById('btn-reload').onclick = () => socket.emit('nav', 'reload');

urlBar.addEventListener('keydown', (e) => {
  if (e.key === 'Enter') {
    socket.emit('goto', urlBar.value);
    setLoading(true, 'Navigating…');
    urlBar.blur();
  }
  if (e.key === 'Escape') {
    urlBar.value = currentUrl;
    urlBar.blur();
  }
});
urlBar.addEventListener('focus', () => urlBar.select());

function updateUrlIcon() {
  const icon = document.getElementById('url-icon');
  if (currentUrl.startsWith('https://')) icon.textContent = '🔒';
  else if (currentUrl.startsWith('http://')) icon.textContent = '⚠️';
  else icon.textContent = '🌐';
}

function getCoords(e) {
  const rect = img.getBoundingClientRect();
  return {
    x: Math.max(0, Math.min(VIEWPORT_WIDTH - 1, Math.round((e.clientX - rect.left) * (VIEWPORT_WIDTH / rect.width)))),
    y: Math.max(0, Math.min(VIEWPORT_HEIGHT - 1, Math.round((e.clientY - rect.top) * (VIEWPORT_HEIGHT / rect.height)))),
  };
}

function buttonName(button) {
  if (button === 1) return 'middle';
  if (button === 2) return 'right';
  return 'left';
}

img.addEventListener('mousedown', (e) => {
  e.preventDefault();
  dragButton = buttonName(e.button);
  const coords = getCoords(e);
  socket.emit('mousedown', { ...coords, button: dragButton });
});

img.addEventListener('mousemove', (e) => {
  if (dragButton) {
    socket.emit('mousemove', getCoords(e));
  }
});

window.addEventListener('mouseup', (e) => {
  if (!dragButton) return;
  const coords = getCoords(e);
  socket.emit('mouseup', { ...coords, button: dragButton });
  dragButton = null;
});

img.addEventListener('click', (e) => {
  e.preventDefault();
  const coords = getCoords(e);
  showClickIndicator(e.clientX, e.clientY);
  socket.emit('click', { ...coords, button: buttonName(e.button) });
});

img.addEventListener('dblclick', (e) => {
  e.preventDefault();
  socket.emit('dblclick', getCoords(e));
});

document.getElementById('viewport').addEventListener('wheel', (e) => {
  e.preventDefault();
  socket.emit('wheel', { dx: e.deltaX, dy: e.deltaY });
}, { passive: false });

window.addEventListener('keydown', (e) => {
  if (['INPUT', 'TEXTAREA', 'SELECT'].includes(document.activeElement.tagName)) return;

  if (e.ctrlKey && e.key === 't') { e.preventDefault(); socket.emit('new_tab'); return; }
  if (e.ctrlKey && e.key === 'w') { e.preventDefault(); if (activeTab) socket.emit('close_tab', activeTab); return; }
  if (e.ctrlKey && e.key === 'f') { e.preventDefault(); toggleFindBar(); return; }
  if (e.ctrlKey && e.key === 'l') { e.preventDefault(); urlBar.focus(); return; }
  if (e.key === 'F5') { e.preventDefault(); socket.emit('nav', 'reload'); return; }
  if (e.key === 'F11') { e.preventDefault(); toggleFullscreen(); return; }
  if (e.altKey && e.key === 'ArrowLeft') { e.preventDefault(); socket.emit('nav', 'back'); return; }
  if (e.altKey && e.key === 'ArrowRight') { e.preventDefault(); socket.emit('nav', 'forward'); return; }

  const keyMap = {
    'ArrowUp': 'ArrowUp', 'ArrowDown': 'ArrowDown', 'ArrowLeft': 'ArrowLeft', 'ArrowRight': 'ArrowRight',
    'Enter': 'Enter', 'Backspace': 'Backspace', 'Delete': 'Delete', 'Escape': 'Escape',
    'Tab': 'Tab', 'Home': 'Home', 'End': 'End', 'PageUp': 'PageUp', 'PageDown': 'PageDown',
    ' ': 'Space',
  };

  if (e.ctrlKey || e.altKey || e.metaKey) {
    let combo = '';
    if (e.ctrlKey) combo += 'Control+';
    if (e.altKey) combo += 'Alt+';
    if (e.shiftKey) combo += 'Shift+';
    combo += e.key.length === 1 ? e.key.toLowerCase() : e.key;
    socket.emit('key', { key: combo });
    e.preventDefault();
  } else if (keyMap[e.key]) {
    socket.emit('key', { key: keyMap[e.key] });
    e.preventDefault();
  } else if (e.key.length === 1) {
    socket.emit('type', { text: e.key });
  } else if (e.key.startsWith('F') && !isNaN(e.key.slice(1))) {
    socket.emit('key', { key: e.key });
    e.preventDefault();
  }
});

document.getElementById('viewport').addEventListener('contextmenu', (e) => {
  e.preventDefault();
  showContextMenu(e.clientX, e.clientY);
});

const ctxMenu = document.getElementById('context-menu');
function showContextMenu(x, y) {
  ctxMenu.style.left = x + 'px';
  ctxMenu.style.top = y + 'px';
  ctxMenu.classList.add('show');
}
function hideContextMenu() { ctxMenu.classList.remove('show'); }
document.addEventListener('click', hideContextMenu);

function ctxAction(action) {
  hideContextMenu();
  if (action === 'back') socket.emit('nav', 'back');
  else if (action === 'forward') socket.emit('nav', 'forward');
  else if (action === 'reload') socket.emit('nav', 'reload');
  else if (action === 'screenshot') socket.emit('screenshot', {});
  else if (action === 'pdf') socket.emit('print_pdf');
  else if (action === 'newtab') socket.emit('new_tab');
}

function toggleFindBar() {
  const bar = document.getElementById('find-bar');
  bar.classList.toggle('show');
  if (bar.classList.contains('show')) {
    document.getElementById('find-input').focus();
  }
}
function closeFindBar() {
  document.getElementById('find-bar').classList.remove('show');
}
function doFind() {
  const text = document.getElementById('find-input').value;
  if (text) socket.emit('find', text);
}
document.getElementById('find-input').addEventListener('keydown', (e) => {
  if (e.key === 'Enter') doFind();
  if (e.key === 'Escape') closeFindBar();
  e.stopPropagation();
});

async function loadBookmarks() {
  try {
    const r = await fetch('/api/bookmarks');
    bookmarksCache = await r.json();
    renderBookmarks();
    updateBookmarkBtn();
  } catch (e) {}
}

function renderBookmarks() {
  const list = document.getElementById('bookmarks-list');
  if (!bookmarksCache.length) {
    list.innerHTML = '<div class="dropdown-empty">No bookmarks yet</div>';
    return;
  }
  list.innerHTML = bookmarksCache.map(b => `
    <div class="dropdown-item" onclick="socket.emit('goto', ${JSON.stringify(String(b.url || ''))}); closeDropdowns();">
      <span class="di-title">${escHtml(b.title)}</span>
      <span class="di-url">${escHtml(b.url)}</span>
    </div>
  `).join('');
}

function updateBookmarkBtn() {
  const btn = document.getElementById('bookmark-btn');
  const isBookmarked = bookmarksCache.some(b => b.url === currentUrl);
  btn.textContent = isBookmarked ? '★' : '☆';
  btn.classList.toggle('bookmarked', isBookmarked);
}

document.getElementById('bookmark-btn').addEventListener('click', async () => {
  if (!currentUrl) return;
  const isBookmarked = bookmarksCache.some(b => b.url === currentUrl);
  if (isBookmarked) {
    await fetch('/api/bookmarks', {
      method: 'DELETE',
      headers: {'Content-Type':'application/json'},
      body: JSON.stringify({url: currentUrl}),
    });
    toast('Bookmark removed');
  } else {
    await fetch('/api/bookmarks', {
      method: 'POST',
      headers: {'Content-Type':'application/json'},
      body: JSON.stringify({
        url: currentUrl,
        title: document.title.replace(' — Cloud Browser', ''),
      }),
    });
    toast('Bookmark added');
  }
  loadBookmarks();
});

async function loadHistory() {
  try {
    const r = await fetch('/api/history');
    const data = await r.json();
    const list = document.getElementById('history-list');
    if (!data.length) {
      list.innerHTML = '<div class="dropdown-empty">No history</div>';
      return;
    }
    list.innerHTML = data.slice(0, 50).map(h => `
      <div class="dropdown-item" onclick="socket.emit('goto', ${JSON.stringify(String(h.url || ''))}); closeDropdowns();">
        <span class="di-title">${escHtml(h.title)}</span>
        <span class="di-meta">
          <span>${escHtml(String(h.url || '').substring(0, 40))}</span>
          <span>${new Date(h.ts).toLocaleDateString()}</span>
        </span>
      </div>
    `).join('');
  } catch (e) {}
}

async function clearHistory() {
  await fetch('/api/history', { method: 'DELETE' });
  loadHistory();
  toast('History cleared');
}

async function loadDownloads() {
  try {
    const r = await fetch('/api/downloads');
    const data = await r.json();
    const list = document.getElementById('downloads-list');
    if (!data.length) {
      list.innerHTML = '<div class="dropdown-empty">No downloads</div>';
      return;
    }
    list.innerHTML = data.map(d => `
      <a class="dropdown-item" href="/downloads/${encodeURIComponent(d.name)}" download>
        <span class="di-title">⬇ ${escHtml(d.name)}</span>
        <span class="di-meta">
          <span>${formatSize(d.size)}</span>
          <span>${new Date(d.mtime).toLocaleDateString()}</span>
        </span>
      </a>
    `).join('');
  } catch (e) {}
}

function formatSize(bytes) {
  if (bytes < 1024) return bytes + ' B';
  if (bytes < 1024 * 1024) return (bytes / 1024).toFixed(1) + ' KB';
  return (bytes / (1024 * 1024)).toFixed(1) + ' MB';
}

function closeDropdowns() {
  document.querySelectorAll('.dropdown').forEach(d => d.classList.remove('show'));
}

['btn-bookmarks', 'btn-history', 'btn-downloads', 'btn-settings'].forEach(id => {
  document.getElementById(id).addEventListener('click', (e) => {
    e.stopPropagation();
    const dropdown = e.currentTarget.parentElement.querySelector('.dropdown');
    const wasOpen = dropdown.classList.contains('show');
    closeDropdowns();
    if (!wasOpen) {
      dropdown.classList.add('show');
      if (id === 'btn-bookmarks') loadBookmarks();
      if (id === 'btn-history') loadHistory();
      if (id === 'btn-downloads') loadDownloads();
    }
  });
});

document.addEventListener('click', (e) => {
  if (!e.target.closest('.dropdown-anchor')) closeDropdowns();
});

const qualitySlider = document.getElementById('quality-slider');
const fpsSlider = document.getElementById('fps-slider');
const qualityVal = document.getElementById('quality-val');
const fpsVal = document.getElementById('fps-val');

qualitySlider.addEventListener('input', () => {
  qualityVal.textContent = qualitySlider.value;
  document.getElementById('st-quality').textContent = 'Q: ' + qualitySlider.value;
  socket.emit('set_quality', qualitySlider.value);
});

fpsSlider.addEventListener('input', () => {
  fpsVal.textContent = fpsSlider.value;
  socket.emit('set_fps', fpsSlider.value);
});

document.getElementById('zoom-select').addEventListener('change', (e) => {
  socket.emit('zoom', parseFloat(e.target.value));
});

let audioAvailable = false;
async function checkAudio() {
  try {
    const r = await fetch('/api/audio_status');
    const d = await r.json();
    audioAvailable = d.available;
    const btn = document.getElementById('btn-audio');
    if (!audioAvailable) {
      btn.textContent = '🔇 N/A';
      btn.title = 'PulseAudio not available';
      btn.style.opacity = '0.4';
    }
  } catch (e) {}
}
checkAudio();

document.getElementById('btn-audio').addEventListener('click', () => {
  if (!audioAvailable) {
    toast('Audio not available — PulseAudio not running');
    return;
  }
  const btn = document.getElementById('btn-audio');
  if (audioPlaying) {
    audio.pause();
    audio.removeAttribute('src');
    audio.load();
    btn.textContent = '🔈 Off';
    audioPlaying = false;
  } else {
    audio.src = '/audio_feed?t=' + Date.now();
    audio.play().then(() => {
      btn.textContent = '🔊 On';
      audioPlaying = true;
      toast('Audio streaming');
    }).catch(e => {
      console.warn('Audio play failed:', e);
      toast('Audio playback failed: ' + e.message);
    });
  }
});

document.getElementById('btn-screenshot').addEventListener('click', () => {
  socket.emit('screenshot', {});
});

document.getElementById('btn-clean').addEventListener('click', async () => {
  if (!window.confirm('Clear all browser data (cookies, history, downloads)?')) return;
  try {
    const r = await fetch('/api/clean', { method: 'POST' });
    if (r.ok) {
      toast('Browser data cleaned');
      loadBookmarks();
      loadHistory();
      loadDownloads();
    } else {
      toast('Clean failed');
    }
  } catch (e) {
    toast('Clean failed: ' + e.message);
  }
});

function toggleFullscreen() {
  if (!document.fullscreenElement) {
    document.documentElement.requestFullscreen();
  } else {
    document.exitFullscreen();
  }
}
document.getElementById('btn-fullscreen').addEventListener('click', toggleFullscreen);
document.getElementById('btn-find').addEventListener('click', toggleFindBar);

function toast(msg, duration = 3000) {
  const container = document.getElementById('toast-container');
  const el = document.createElement('div');
  el.className = 'toast';
  el.textContent = msg;
  container.appendChild(el);
  setTimeout(() => {
    el.style.opacity = '0';
    setTimeout(() => el.remove(), 300);
  }, duration);
}

function escHtml(s) {
  const d = document.createElement('div');
  d.textContent = s || '';
  return d.innerHTML;
}

loadBookmarks();
  </script>
</body>
</html>
"""

# ═══════════════════════════════════════════════════════════════════════════
#  ENTRY POINT
# ═══════════════════════════════════════════════════════════════════════════
if __name__ == "__main__":
    import logging

    # Baja el ruido de logs de desarrollo.
    werkzeug_log = logging.getLogger("werkzeug")
    werkzeug_log.setLevel(logging.ERROR)
    logging.getLogger("engineio.server").setLevel(logging.WARNING)
    logging.getLogger("socketio.server").setLevel(logging.WARNING)

    # Setup audio capture before anything else.
    setup_pulseaudio()

    print(f"[cloud-browser] Starting on http://{APP_HOST}:{APP_PORT}")
    # Ejecutamos el servidor Flask-SocketIO en un hilo de fondo y dejamos
    # el bucle principal de Playwright en el hilo principal para evitar
    # errores de greenlet al cambiar de hilo.
    def _run_socketio():
        # threading + Werkzeug es sensible a upgrades WebSocket.
        # Se fuerza polling desde el cliente y se mantiene este servidor simple.
        socketio.run(
            app,
            host=APP_HOST,
            port=APP_PORT,
            allow_unsafe_werkzeug=True,
            debug=False,
            use_reloader=False,
        )

    threading.Thread(target=_run_socketio, daemon=True).start()
    # Mantiene Playwright en el hilo principal.
    browser.run()
