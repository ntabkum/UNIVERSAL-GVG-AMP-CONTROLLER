#!/usr/bin/env python3
"""NT GVG AMP multi-recorder web controller (Cinedeck / AMP compatible).
by นวปฎล ทับคำ
Implements GVG AMP transport commands (Record=2002, Play=2001, Stop=2000,
Status=612002, Timecode=610C) with locked persistent CRAT/CMDS TCP sessions
(default port 3811), concurrent background status/timecode polling,
concurrent gang dispatch, and auto-launch in the default browser.
Default mode is DRY RUN until live_mode is enabled.

Install:  python -m pip install flask
Run:      python nt_amp_control.py
Open:     http://127.0.0.1:5555
"""
from __future__ import annotations
from concurrent.futures import ThreadPoolExecutor
import json, logging, os, socket, threading, time, uuid, webbrowser
from pathlib import Path
from flask import Flask, jsonify, request, render_template

APP_DIR = Path(__file__).resolve().parent
CONFIG_PATH = APP_DIR / "amp_config.json"
app = Flask(__name__, template_folder=str(APP_DIR))
CONFIG_LOCK = threading.RLock()
SESSION_LOCK = threading.Lock()
DEVICE_LOCKS: dict[str, threading.RLock] = {}
SESSION_CACHE: dict[tuple[str, int, str, bool], socket.socket] = {}
ACTION_POOL = ThreadPoolExecutor(max_workers=12, thread_name_prefix="amp-cmd")
_BROWSER_OPENED = False

AMP_COMMANDS = {
    "stop": "2000",
    "play": "2001",
    "record": "2002",
    "status": "612002",
    "timecode": "610C",
}

DEFAULT_CONFIG = {
    "live_mode": False,
    "use_amp_framing": True,
    "poll_enabled": True,
    "poll_interval_ms": 1000,
    "machine_count": 1,
    "devices": [
        {
            "id": "DDR1_ch1", "machine_number": 1, "name": "Cinedeck 1 - CH1",
            "host": "192.168.1.101", "port": 3811, "gang": True, "enabled": True,
            "record_command": "2002", "stop_command": "2000", "play_command": "2001",
            "status_command": "612002", "timecode_command": "610C",
            "command_terminator": "\\n", "timeout_seconds": 1.0,
            "deck_name": "1", "channel": "CH1", "amp_channel": "Vtr1", "timecode": True
        }
    ]
}


def lock_for(device_id: str) -> threading.RLock:
    with CONFIG_LOCK:
        return DEVICE_LOCKS.setdefault(device_id, threading.RLock())


def _default_amp_channel(machine: int, ch_num: int) -> str:
    """Each Cinedeck IP exposes channels 1-4 as Vtr1-Vtr4 in the AMP backend."""
    clamped = max(1, min(4, int(ch_num)))
    return f"Vtr{clamped}"


def resolve_backend_amp_channel(device: dict) -> str:
    """Resolve Vtr1-Vtr4 per Cinedeck IP for backend CRAT framing."""
    ch_str = str(device.get("channel") or "").strip().upper()
    if ch_str in ("CH1", "CH2", "CH3", "CH4"):
        return f"Vtr{ch_str[-1]}"
    raw_ch = str(device.get("amp_channel") or "").strip()
    if raw_ch.lower().startswith("vtr") and raw_ch[3:].isdigit():
        idx = ((int(raw_ch[3:]) - 1) % 4) + 1
        return f"Vtr{idx}"
    m_no = int(device.get("machine_number") or 1)
    return f"Vtr{((m_no - 1) % 4) + 1}"


def load_config():
    if CONFIG_PATH.exists():
        try:
            cfg = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
            cfg.setdefault("use_amp_framing", True)
            cfg.setdefault("poll_enabled", True)
            cfg.setdefault("poll_interval_ms", 1000)
            for device in cfg.get("devices", []):
                if not device.get("port"):
                    device["port"] = 3811
                device.setdefault("play_command", "2001")
                device.setdefault("status_command", "612002")
                device.setdefault("timecode_command", "610C")
                device.setdefault("amp_channel", "")
            cfg.setdefault("machine_count", max(1, min(10, (len(cfg.get("devices", [])) + 3) // 4)))
            count = max(1, min(10, int(cfg.get("machine_count", 1))))
            existing = {(int(d.get("machine_number", 1)), str(d.get("channel", "CH1"))): d for d in cfg.get("devices", [])}
            expanded = []
            for m in range(1, count + 1):
                for chnum in range(1, 5):
                    ch = f"CH{chnum}"
                    d = existing.get((m, ch))
                    if d is None:
                        d = {
                            "id": f"ddr{m}_{ch.lower()}", "machine_number": m,
                            "name": f"Cinedeck {m} - {ch}", "host": "", "port": 3811,
                            "gang": False, "enabled": True,
                            "record_command": "2002", "stop_command": "2000", "play_command": "2001",
                            "status_command": "612002", "timecode_command": "610C",
                            "command_terminator": "\\n", "timeout_seconds": 1.0,
                            "deck_name": str(m), "channel": ch,
                            "amp_channel": _default_amp_channel(m, chnum), "timecode": False
                        }
                    else:
                        d.setdefault("amp_channel", _default_amp_channel(m, chnum))
                        d.setdefault("play_command", "2001")
                        d.setdefault("status_command", "612002")
                        d.setdefault("timecode_command", "610C")
                    expanded.append(d)
            cfg["devices"] = expanded
            for machine in range(1, count + 1):
                first = next((d for d in expanded if int(d.get("machine_number", 1)) == machine and d.get("channel") == "CH1"), None)
                if first:
                    for sibling in expanded:
                        if int(sibling.get("machine_number", 1)) == machine:
                            sibling["host"] = first.get("host", "")
                            sibling["port"] = int(first.get("port") or 3811)
            return cfg
        except Exception:
            pass

    cfg = json.loads(json.dumps(DEFAULT_CONFIG))
    for chnum in range(2, 5):
        ch = f"CH{chnum}"
        cfg["devices"].append({
            "id": f"ddr1_{ch.lower()}", "machine_number": 1, "name": f"Cinedeck 1 - {ch}",
            "host": "", "port": 3811, "gang": False, "enabled": True,
            "record_command": "2002", "stop_command": "2000", "play_command": "2001",
            "status_command": "612002", "timecode_command": "610C",
            "command_terminator": "\\n", "timeout_seconds": 1.0,
            "deck_name": "1", "channel": ch, "amp_channel": _default_amp_channel(1, chnum), "timecode": False
        })
    save_config(cfg)
    return cfg


def save_config(cfg):
    CONFIG_PATH.write_text(json.dumps(cfg, indent=2), encoding="utf-8")


CONFIG = load_config()
STATE: dict[str, dict] = {}


def state_for(device_id: str) -> dict:
    return STATE.setdefault(device_id, {
        "state": "Idle",
        "tc": "--:--:--:--",
        "last_action": "—",
        "last_result": "Not tested",
        "last_time": None,
        "confirmed": False,
        "online": False,
    })


def decode_terminator(value: str) -> str:
    return (value or "\\n").encode("utf-8").decode("unicode_escape")


def resolve_amp_opcode(device: dict, action: str) -> str:
    key = f"{action}_command"
    configured = (device.get(key) or "").strip()
    if configured:
        return configured
    return AMP_COMMANDS.get(action, "")


def _close_sock_quietly(sock: socket.socket | None):
    if sock is not None:
        try:
            sock.close()
        except OSError:
            pass


def _close_cached_session(key: tuple[str, int, str, bool]):
    with SESSION_LOCK:
        sock = SESSION_CACHE.pop(key, None)
    _close_sock_quietly(sock)


def _close_all_sessions():
    with SESSION_LOCK:
        socks = list(SESSION_CACHE.values())
        SESSION_CACHE.clear()
    for sock in socks:
        _close_sock_quietly(sock)


def _recv_available(sock: socket.socket, read_timeout: float) -> bytes:
    sock.settimeout(read_timeout)
    chunks = []
    try:
        while True:
            part = sock.recv(2048)
            if not part:
                raise ConnectionResetError("Remote peer closed TCP session")
            chunks.append(part)
            if len(part) < 2048:
                break
    except socket.timeout:
        pass
    return b"".join(chunks)


def _bcd_byte(hex_pair: str) -> int:
    val = int(hex_pair, 16)
    return ((val >> 4) & 0x0F) * 10 + (val & 0x0F)


def parse_amp_reply(raw: bytes) -> tuple[bool, str, str | None, str | None]:
    """Parse AMP/Cinedeck ASCII-hex responses line-by-line (1001 ACK, 1111/1212 NAK, 7220 status, 7404/740C TC)."""
    if not raw:
        return True, "Command sent (no reply received)", None, None

    lines = [ln.strip() for ln in raw.decode("utf-8", errors="replace").splitlines() if ln.strip()]
    text = " ".join(lines) if lines else raw.decode("utf-8", errors="replace").strip()

    parsed_state = None
    parsed_tc = None
    ack_count = 0

    for ln in lines or [text]:
        hex_part = "".join(ch for ch in ln if ch in "0123456789abcdefABCDEF")
        low_hex = hex_part.lower()

        if "1111" in ln or "1212" in low_hex:
            return False, f"AMP NAK ({text})", "Error", None

        idx_7220 = low_hex.find("7220")
        if idx_7220 != -1 and len(hex_part) >= idx_7220 + 8:
            try:
                status_byte = int(hex_part[idx_7220 + 6:idx_7220 + 8], 16)
                if status_byte & (1 << 1):
                    parsed_state = "Recording"
                elif status_byte & (1 << 0):
                    parsed_state = "Playing"
                elif status_byte & (1 << 2):
                    parsed_state = "FF"
                elif status_byte & (1 << 3):
                    parsed_state = "RW"
                else:
                    parsed_state = "Stopped"
            except ValueError:
                pass

        for tc_hdr in ("7404", "740c"):
            idx_tc = low_hex.find(tc_hdr)
            if idx_tc != -1 and len(hex_part) >= idx_tc + 12:
                try:
                    ff_raw = int(hex_part[idx_tc + 4:idx_tc + 6], 16)
                    df_flag = bool(ff_raw & 0x40)
                    ff = (((ff_raw & 0x30) >> 4) * 10) + (ff_raw & 0x0F)
                    ss = _bcd_byte(hex_part[idx_tc + 6:idx_tc + 8]) & 0x7F
                    mm = _bcd_byte(hex_part[idx_tc + 8:idx_tc + 10]) & 0x7F
                    hh = _bcd_byte(hex_part[idx_tc + 10:idx_tc + 12]) & 0x3F
                    sep = ";" if df_flag else ":"
                    parsed_tc = f"{hh:02d}:{mm:02d}:{ss:02d}{sep}{ff:02d}"
                    break
                except ValueError:
                    pass

        if "1001" in ln or "1001" in hex_part:
            ack_count += max(1, hex_part.count("1001")) if "1001" in hex_part else 1

    if parsed_state or parsed_tc:
        detail = ", ".join(x for x in (parsed_state, parsed_tc) if x)
        return True, f"AMP Reply ({detail})", parsed_state, parsed_tc

    if ack_count > 0:
        label = f"AMP ACK 1001 x{ack_count}" if ack_count > 1 else "AMP ACK 1001"
        return True, f"{label} ({text})", None, None

    return True, f"Sent; reply: {text}", None, None


def tcp_send_amp(device: dict, opcode: str, read_timeout: float = 0.25):
    """Send AMP/Cinedeck command over a locked pooled TCP session with automatic reconnect."""
    port = max(1, min(65535, int(device.get("port") or 3811)))
    host = (device.get("host") or "").strip()
    if not host:
        return False, "Host not configured", None, None

    use_framing = bool(CONFIG.get("use_amp_framing", True))
    amp_ch = resolve_backend_amp_channel(device)
    term = decode_terminator(device.get("command_terminator", "\\n"))
    timeout = float(device.get("timeout_seconds", 1.0))
    clean_op = opcode.strip()
    sess_key = (host, port, amp_ch, use_framing)

    for attempt in range(2):
        with SESSION_LOCK:
            sock = SESSION_CACHE.get(sess_key)
            created = False
            if sock is None:
                try:
                    sock = socket.create_connection((host, port), timeout=timeout)
                    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                    SESSION_CACHE[sess_key] = sock
                    created = True
                except OSError as exc:
                    if attempt == 1:
                        return False, f"TCP error: {exc}", "Error", None
                    continue

        try:
            chunks = []
            if created and use_framing:
                crat_payload = f"2{len(amp_ch):02d}{amp_ch}"
                crat_frame = f"CRAT{len(crat_payload):04d}{crat_payload}{term}".encode("utf-8")
                sock.sendall(crat_frame)
                crat_reply = _recv_available(sock, read_timeout)
                if crat_reply:
                    chunks.append(crat_reply)

            payload = (
                f"CMDS{len(clean_op):04d}{clean_op}{term}".encode("utf-8")
                if use_framing
                else (clean_op + term).encode("utf-8")
            )
            sock.sendall(payload)
            cmd_reply = _recv_available(sock, read_timeout)
            if cmd_reply:
                chunks.append(cmd_reply)

            ok, msg, parsed_state, parsed_tc = parse_amp_reply(b"".join(chunks))
            return ok, msg, parsed_state, parsed_tc
        except OSError as exc:
            _close_cached_session(sess_key)
            if attempt == 1:
                return False, f"TCP error: {exc}", "Error", None
    return False, "TCP connection failed", "Error", None


def poll_single_device(device: dict):
    """Background poll for transport status (612002) and timecode (610C if enabled)."""
    if not CONFIG.get("live_mode", False) or not CONFIG.get("poll_enabled", True):
        return
    if not device.get("enabled", True):
        return
    host = (device.get("host") or "").strip()
    if not host:
        return

    did = device["id"]
    with lock_for(did):
        st = state_for(did)
        now = time.strftime("%H:%M:%S")
        status_op = resolve_amp_opcode(device, "status")
        if status_op:
            ok, msg, parsed_state, parsed_tc = tcp_send_amp(device, status_op, read_timeout=0.16)
            st["online"] = ok
            st["last_time"] = now
            if not ok:
                st["state"] = "Offline"
                st["confirmed"] = False
                st["last_result"] = msg
                return
            if parsed_state:
                st["state"] = parsed_state
                st["confirmed"] = parsed_state == "Recording"
            if parsed_tc:
                st["tc"] = parsed_tc

        if device.get("timecode", False):
            tc_op = resolve_amp_opcode(device, "timecode")
            if tc_op:
                ok_tc, _, _, parsed_tc = tcp_send_amp(device, tc_op, read_timeout=0.16)
                if ok_tc and parsed_tc:
                    st["tc"] = parsed_tc


def background_poll_loop():
    """Daemon worker that polls enabled devices concurrently without blocking UI commands."""
    with ThreadPoolExecutor(max_workers=12, thread_name_prefix="amp-poll") as pool:
        while True:
            interval_s = max(0.25, min(10.0, float(CONFIG.get("poll_interval_ms", 1000)) / 1000.0))
            start = time.monotonic()
            if CONFIG.get("live_mode", False) and CONFIG.get("poll_enabled", True):
                with CONFIG_LOCK:
                    targets = [
                        dict(d) for d in CONFIG.get("devices", [])
                        if d.get("enabled", True) and (d.get("host") or "").strip()
                    ]
                if targets:
                    list(pool.map(poll_single_device, targets))
            elapsed = time.monotonic() - start
            time.sleep(max(0.05, interval_s - elapsed))


def send_action(device: dict, action: str):
    opcode = resolve_amp_opcode(device, action)
    did = device["id"]
    with lock_for(did):
        st = state_for(did)
        now = time.strftime("%H:%M:%S")

        if not CONFIG.get("live_mode", False):
            sim_state = {"record": "Recording", "play": "Playing", "stop": "Stopped"}.get(action, "Dry Run")
            st.update(
                state=sim_state if action in ("record", "play", "stop") else "Dry Run",
                last_action=f"{action.upper()} [{opcode}]",
                last_result=f"DRY RUN — AMP {opcode} simulated",
                last_time=now,
                confirmed=(action == "record"),
            )
            return True, f"Dry run ({opcode}); no command sent."

        if not opcode:
            st.update(last_action=action.upper(), last_result="AMP opcode not configured", last_time=now, confirmed=False)
            return False, f"{action.title()} AMP command is not configured."

        ok, result, parsed_state, parsed_tc = tcp_send_amp(device, opcode, read_timeout=0.22)
        st.update(last_action=f"{action.upper()} [{opcode}]", last_result=result, last_time=now, online=ok)
        if parsed_tc:
            st["tc"] = parsed_tc

        if not ok:
            st["state"] = parsed_state or "Error"
            st["confirmed"] = False
            return False, result

        if parsed_state:
            st["state"] = parsed_state
            st["confirmed"] = parsed_state == "Recording"
        elif action == "record":
            st["state"] = "Recording"
            st["confirmed"] = True
        elif action == "play":
            st["state"] = "Playing"
            st["confirmed"] = False
        elif action == "stop":
            st["state"] = "Stopped"
            st["confirmed"] = False

        return True, result


def dispatch_actions_concurrent(ids: list[str], action: str) -> list[dict]:
    """Execute transport actions across multiple channels simultaneously."""
    def _run_one(did: str) -> dict:
        d = find_device(did)
        if not d or not d.get("enabled", True):
            return {"id": did, "ok": False, "message": "Unknown or disabled recorder"}
        ok, msg = send_action(d, action)
        return {"id": did, "ok": ok, "message": msg}

    if len(ids) <= 1:
        return [_run_one(did) for did in ids]
    return list(ACTION_POOL.map(_run_one, ids))


def find_device(device_id: str):
    with CONFIG_LOCK:
        for d in CONFIG.get("devices", []):
            if d.get("id") == device_id:
                return d
    return None


@app.get("/api/health")
def api_health():
    with SESSION_LOCK:
        active_sessions = len(SESSION_CACHE)
    return jsonify(
        ok=True,
        live_mode=bool(CONFIG.get("live_mode", False)),
        active_sessions=active_sessions,
    )


@app.get("/api/config")
def api_config():
    with CONFIG_LOCK:
        return jsonify({
            "live_mode": CONFIG.get("live_mode", False),
            "use_amp_framing": CONFIG.get("use_amp_framing", True),
            "poll_enabled": CONFIG.get("poll_enabled", True),
            "poll_interval_ms": CONFIG.get("poll_interval_ms", 1000),
            "machine_count": CONFIG.get("machine_count", 1),
            "devices": [
                {
                    **d,
                    "record_command": resolve_amp_opcode(d, "record"),
                    "stop_command": resolve_amp_opcode(d, "stop"),
                    "play_command": resolve_amp_opcode(d, "play"),
                    "status_command": resolve_amp_opcode(d, "status"),
                    "timecode_command": resolve_amp_opcode(d, "timecode"),
                }
                for d in CONFIG.get("devices", [])
            ]
        })


@app.get("/api/state")
def api_state():
    with CONFIG_LOCK:
        ids = [d["id"] for d in CONFIG.get("devices", [])]
    return jsonify({did: state_for(did) for did in ids})


@app.post("/api/action")
def api_action():
    data = request.get_json(force=True)
    action = data.get("action")
    ids = data.get("ids", [])
    if action not in ("record", "stop", "play", "status", "timecode"):
        return jsonify(error="Invalid action"), 400
    return jsonify(results=dispatch_actions_concurrent(ids, action))


@app.post("/api/gang")
def api_gang():
    data = request.get_json(force=True)
    with CONFIG_LOCK:
        ids = [d["id"] for d in CONFIG.get("devices", []) if d.get("enabled", True) and d.get("gang", False)]
    action = data.get("action")
    if action not in ("record", "stop", "play"):
        return jsonify(error="Invalid action"), 400
    return jsonify(results=dispatch_actions_concurrent(ids, action))


@app.post("/api/gang/select-all")
def api_gang_select_all():
    """Set gang=state only on enabled channels; omit/leave disabled channels untouched."""
    data = request.get_json(force=True)
    target_gang = bool(data.get("gang", True))
    updated_ids = []
    skipped_disabled = 0
    changed = False
    with CONFIG_LOCK:
        for d in CONFIG.get("devices", []):
            if d.get("enabled", True):
                if bool(d.get("gang", False)) != target_gang:
                    d["gang"] = target_gang
                    changed = True
                updated_ids.append(d["id"])
            else:
                skipped_disabled += 1
        if changed:
            save_config(CONFIG)
    return jsonify(ok=True, gang=target_gang, updated_ids=updated_ids, skipped_disabled=skipped_disabled)


@app.post("/api/settings")
def api_settings():
    data = request.get_json(force=True)
    changed = False
    reset_sessions = False
    with CONFIG_LOCK:
        if "live_mode" in data and bool(data["live_mode"]) != CONFIG.get("live_mode", False):
            CONFIG["live_mode"] = bool(data["live_mode"])
            changed = True
            if not CONFIG["live_mode"]:
                reset_sessions = True
        if "use_amp_framing" in data and bool(data["use_amp_framing"]) != CONFIG.get("use_amp_framing", True):
            CONFIG["use_amp_framing"] = bool(data["use_amp_framing"])
            changed = True
            reset_sessions = True
        if "poll_enabled" in data and bool(data["poll_enabled"]) != CONFIG.get("poll_enabled", True):
            CONFIG["poll_enabled"] = bool(data["poll_enabled"])
            changed = True
        if "poll_interval_ms" in data:
            new_ms = max(250, min(10000, int(data["poll_interval_ms"])))
            if new_ms != CONFIG.get("poll_interval_ms", 1000):
                CONFIG["poll_interval_ms"] = new_ms
                changed = True
        if "machine_count" in data:
            count = max(1, min(10, int(data["machine_count"])))
            if count != CONFIG.get("machine_count", 1):
                existing = {(int(d.get("machine_number", 1)), str(d.get("channel", "CH1"))): d for d in CONFIG.get("devices", [])}
                rebuilt = []
                for machine in range(1, count + 1):
                    for ch in range(1, 5):
                        channel = f"CH{ch}"
                        d = existing.get((machine, channel))
                        if d is None:
                            d = {
                                "id": f"ddr{machine}_{channel.lower()}", "machine_number": machine,
                                "name": f"Cinedeck {machine} - {channel}", "host": "", "port": 3811,
                                "gang": False, "enabled": True,
                                "record_command": "2002", "stop_command": "2000", "play_command": "2001",
                                "status_command": "612002", "timecode_command": "610C",
                                "command_terminator": "\\n", "timeout_seconds": 1.0,
                                "deck_name": str(machine), "channel": channel,
                                "amp_channel": _default_amp_channel(machine, ch), "timecode": False
                            }
                        else:
                            d["machine_number"] = machine
                            d["channel"] = channel
                            d.setdefault("name", f"Cinedeck {machine} - {channel}")
                            d.setdefault("amp_channel", _default_amp_channel(machine, ch))
                        rebuilt.append(d)
                CONFIG["devices"] = rebuilt
                CONFIG["machine_count"] = count
                changed = True
                reset_sessions = True
        if changed:
            save_config(CONFIG)
        if reset_sessions:
            _close_all_sessions()
    return jsonify(
        live_mode=CONFIG["live_mode"],
        use_amp_framing=CONFIG["use_amp_framing"],
        poll_enabled=CONFIG["poll_enabled"],
        poll_interval_ms=CONFIG["poll_interval_ms"],
        machine_count=CONFIG.get("machine_count", 1),
    )


@app.post("/api/devices")
def api_devices():
    data = request.get_json(force=True)
    changed = False
    reset_sessions = False
    with CONFIG_LOCK:
        if data.get("operation") == "add":
            m_no = int(data.get("machine_number") or 1)
            ch_str = data.get("channel", "CH1")
            ch_num = int(str(ch_str).replace("CH", "") or 1)
            port_val = max(1, min(65535, int(data.get("port") or 3811)))
            d = {
                "id": "ddr_" + uuid.uuid4().hex[:7],
                "name": data.get("name") or "New Cinedeck",
                "host": (data.get("host") or "").strip(),
                "port": port_val,
                "enabled": True,
                "gang": False,
                "record_command": data.get("record_command") or "2002",
                "stop_command": data.get("stop_command") or "2000",
                "play_command": data.get("play_command") or "2001",
                "status_command": data.get("status_command") or "612002",
                "timecode_command": data.get("timecode_command") or "610C",
                "command_terminator": data.get("command_terminator") or "\\n",
                "timeout_seconds": float(data.get("timeout_seconds") or 1.0),
                "machine_number": m_no,
                "deck_name": data.get("deck_name", ""),
                "channel": ch_str,
                "amp_channel": data.get("amp_channel") or _default_amp_channel(m_no, ch_num),
                "timecode": bool(data.get("timecode", False)),
            }
            CONFIG.setdefault("devices", []).append(d)
            changed = True
            reset_sessions = True
        elif data.get("operation") == "update":
            d = find_device(data.get("id"))
            if not d:
                return jsonify(error="Device not found"), 404
            for k in (
                "name", "host", "port", "enabled", "gang", "machine_number",
                "record_command", "stop_command", "play_command", "status_command",
                "timecode_command", "command_terminator", "timeout_seconds",
                "deck_name", "channel", "amp_channel", "timecode"
            ):
                if k in data:
                    val = data[k]
                    if k == "port":
                        val = max(1, min(65535, int(val or 3811)))
                    elif k == "host":
                        val = str(val or "").strip()
                    if d.get(k) != val:
                        d[k] = val
                        changed = True
                        if k in ("host", "port", "channel", "command_terminator"):
                            reset_sessions = True
        elif data.get("operation") == "delete":
            before = len(CONFIG.get("devices", []))
            CONFIG["devices"] = [d for d in CONFIG.get("devices", []) if d["id"] != data.get("id")]
            STATE.pop(data.get("id"), None)
            if len(CONFIG["devices"]) != before:
                changed = True
                reset_sessions = True
        else:
            return jsonify(error="Unsupported operation"), 400

        if data.get("operation") in ("add", "update"):
            current = find_device(data.get("id")) if data.get("operation") == "update" else d
            if current and current.get("channel") == "CH1":
                machine_no = int(current.get("machine_number", 1))
                for sibling in CONFIG.get("devices", []):
                    if int(sibling.get("machine_number", 1)) == machine_no:
                        new_host = (current.get("host") or "").strip()
                        new_port = max(1, min(65535, int(current.get("port") or 3811)))
                        if sibling.get("host") != new_host or sibling.get("port") != new_port:
                            sibling["host"] = new_host
                            sibling["port"] = new_port
                            changed = True
                            reset_sessions = True
        if changed:
            save_config(CONFIG)
        if reset_sessions:
            _close_all_sessions()
    return jsonify(ok=True)


@app.post("/api/test")
def api_test():
    data = request.get_json(force=True)
    d = find_device(data.get("id"))
    if not d:
        return jsonify(ok=False, message="Device not found"), 404
    try:
        port = max(1, min(65535, int(d.get("port") or 0)))
        if not d.get("host") or not port:
            return jsonify(ok=False, message="Set IP and TCP port first")
        with socket.create_connection((d["host"], port), timeout=float(d.get("timeout_seconds", 1.0))):
            return jsonify(ok=True, message="TCP connection succeeded on AMP port")
    except OSError as e:
        return jsonify(ok=False, message=str(e))


@app.get("/")
def index():
    return render_template("index.html")


def open_browser_once(url: str = "http://127.0.0.1:5555"):
    global _BROWSER_OPENED
    if _BROWSER_OPENED:
        return
    if os.environ.get("WERKZEUG_RUN_MAIN") not in (None, "true"):
        return
    _BROWSER_OPENED = True
    threading.Timer(0.8, lambda: webbrowser.open(url, new=2)).start()


if __name__ == "__main__":
    import flask.cli

    flask.cli.show_server_banner = lambda *args, **kwargs: None
    logging.getLogger("werkzeug").setLevel(logging.ERROR)
    threading.Thread(target=background_poll_loop, daemon=True, name="amp-poller").start()
    print("Universal GVG AMP Controller starting. Default is DRY RUN.")
    print("Open http://127.0.0.1:5555")
    open_browser_once("http://127.0.0.1:5555")
    app.run(host="127.0.0.1", port=5555, debug=False, threaded=True)
