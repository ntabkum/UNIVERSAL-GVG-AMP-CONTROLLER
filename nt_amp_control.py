#!/usr/bin/env python3
"""NT GVG AMP multi-recorder web controller (Cinedeck / AMP compatible).
by นวปฎล ทับคำ
Implements GVG AMP transport commands (Record=2002, Play=2001, Stop=2000,
Status=612002, Timecode=610C01 = Current Time Sense/LTC) with locked persistent CRAT/CMDS TCP sessions
(default port 3811), concurrent background status/timecode polling,
concurrent gang dispatch, and auto-launch in the default browser.
Default mode is DRY RUN until live_mode is enabled.

Install:  python -m pip install flask
Run:      python nt_amp_control.py
Open:     http://127.0.0.1:5555
Exit:     SHUTDOWN button in the UI, closing the last UI tab (auto-shutdown), or Ctrl+C.
"""
from __future__ import annotations
from concurrent.futures import ThreadPoolExecutor
import json, logging, os, random, re, socket, threading, time, uuid, webbrowser
from pathlib import Path
from flask import Flask, jsonify, request, send_from_directory

APP_DIR = Path(__file__).resolve().parent
CONFIG_PATH = APP_DIR / "amp_config.json"
HTTP_HOST = "127.0.0.1"
HTTP_PORT = 5555
# Only these Host headers are served (blocks DNS-rebinding), and only these Origins may POST (blocks CSRF).
ALLOWED_HOSTS = {f"127.0.0.1:{HTTP_PORT}", f"localhost:{HTTP_PORT}"}
ALLOWED_ORIGINS = {f"http://{h}" for h in ALLOWED_HOSTS}
POLL_MIN_MS = 50             # fastest allowed background poll (25 ms removed: it flooded the decks)
POLL_MAX_MS = 10000
MAX_MACHINES = 10
MAX_CLIENTS = 64
app = Flask(__name__, static_folder=None)
CONFIG_LOCK = threading.RLock()
SESSION_LOCK = threading.Lock()
DEVICE_LOCKS: dict[tuple, threading.RLock] = {}     # keyed by SESSION (host, port, Vtr, framing), not device id
SESSION_CACHE: dict[tuple[str, int, str, bool], socket.socket] = {}
CONNECT_LOCKS: dict[tuple, threading.Lock] = {}     # per-session: only one thread dials a given session at a time
OFFLINE_UNTIL: dict[tuple[str, int], float] = {}    # (host, port) -> monotonic time before which we don't redial
CONNECT_TIMEOUT_S = 0.6      # LAN decks answer in ms; a long dial only stalls polling
OFFLINE_BACKOFF_S = 3.0      # after a failed dial, skip that host for this long
DATA_GRACE_S = 0.12          # after an ACK, how long to keep waiting for the data line of a sense request
# One worker per possible channel (10 machines x 4) so a gang command fires on every channel at once.
ACTION_POOL = ThreadPoolExecutor(max_workers=MAX_MACHINES * 4, thread_name_prefix="amp-cmd")
# Transport commands waiting for a session lock. Polls step aside while this is > 0 so a button press
# never queues behind a status + timecode round trip.
ACTION_WAITING: dict[tuple, int] = {}
ACTION_WAITING_LOCK = threading.Lock()
_BROWSER_OPENED = False

# ---- Shutdown / UI-presence tracking ----
SHUTDOWN_EVENT = threading.Event()
SERVER = None                      # werkzeug server, set in __main__
POLL_THREAD: threading.Thread | None = None
CLIENT_LOCK = threading.Lock()
CLIENTS: dict[str, float] = {}     # client_id -> last heartbeat (monotonic)
CLIENTS_LEAVING: dict[str, float] = {}  # client_id -> time "bye" was received
_CLIENT_EVER_SEEN = False
HEARTBEAT_TIMEOUT_S = 90.0   # hidden tabs can throttle timers to ~1/min, so keep this > 60s
BYE_GRACE_S = 6.0            # page refresh sends "bye" then a new heartbeat within this window

# Current Time Sense = 61 0C + DATA-1 (source select): 01=LTC, 02=VITC, 03=LTC or VITC,
# 04=Timer-1, 08=Timer-2. Bare "610C" omits the required data byte, so decks ignore/NAK it.
TC_DEFAULT = "610C01"

AMP_COMMANDS = {
    "stop": "2000",
    "record": "2002",
    "status": "612002",
    "timecode": "610C01",
}

DEFAULT_CONFIG = {
    "live_mode": False,
    "use_amp_framing": True,
    "poll_enabled": True,
    "poll_interval_ms": 1000,
    "auto_shutdown": True,
    "tc_fps": "auto",
    "machine_count": 1,
    "devices": [
        {
            "id": "DDR1_ch1", "machine_number": 1, "name": "Cinedeck 1 - CH1",
            "host": "192.168.1.101", "port": 3811, "gang": True, "enabled": True,
            "record_command": "2002", "stop_command": "2000", "play_command": "2001",
            "status_command": "612002", "timecode_command": TC_DEFAULT,
            "command_terminator": "\\n", "timeout_seconds": 1.0,
            "deck_name": "1", "channel": "CH1", "amp_channel": "Vtr1", "timecode": True
        }
    ]
}


def session_key(device: dict) -> tuple:
    """Identity of the TCP session a device talks over. Devices that resolve to the same key MUST share a lock."""
    host = (device.get("host") or "").strip()
    if not host:
        return ("id", device.get("id", ""))
    port = max(1, min(65535, int(device.get("port") or 3811)))
    return (host, port, resolve_backend_amp_channel(device), bool(CONFIG.get("use_amp_framing", True)))


def lock_for(device: dict) -> threading.RLock:
    key = session_key(device)
    with CONFIG_LOCK:
        return DEVICE_LOCKS.setdefault(key, threading.RLock())


def _host_key(device: dict) -> tuple[str, int]:
    return ((device.get("host") or "").strip(), max(1, min(65535, int(device.get("port") or 3811))))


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


# ---------------------------------------------------------------------------
# Input validation. Everything that reaches the config (from the UI, the API or
# a hand-edited JSON file) passes through here, so a bad value can never put a
# transport command into the poll loop or crash a request with a 500.
# ---------------------------------------------------------------------------
HEX_OPCODE_RE = re.compile(r"^(?:[0-9A-F]{2}){2,16}$")
HOST_RE = re.compile(r"^[A-Za-z0-9.\-:\[\]]{0,253}$")
TERMINATORS = ("\\n", "\\r\\n", "\\r")
TC_SOURCES = ("610C01", "610C02", "610C03", "610C04", "610C08")
TC_FPS_CHOICES = ("auto", "auto_df30", "23.976", "24", "25", "29.97DF", "29.97", "30",
                  "50", "59.94DF", "59.94", "60")
DEFAULT_OPCODES = {"record": "2002", "stop": "2000", "play": "2001", "status": "612002", "timecode": TC_DEFAULT}


def as_bool(value, default: bool = False) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value != 0
    if isinstance(value, str):
        return value.strip().lower() in ("1", "true", "yes", "on")
    return default


def as_int(value, default: int, lo: int, hi: int) -> int:
    try:
        n = int(float(value))
    except (TypeError, ValueError):
        return default
    return max(lo, min(hi, n))


def clean_text(value, maxlen: int = 64) -> str:
    return " ".join(str(value if value is not None else "").split())[:maxlen]


def clean_host(value) -> str:
    host = clean_text(value, 253).replace(" ", "")
    if not HOST_RE.match(host):
        raise ValueError(f"Invalid IP address / host name: {host!r}")
    return host


def clean_opcode(value, action: str) -> str:
    op = "".join(str(value or "").split()).upper()
    if action == "timecode" and op == "610C":
        op = TC_DEFAULT
    if not op:
        return DEFAULT_OPCODES.get(action, "")
    if not HEX_OPCODE_RE.match(op):
        raise ValueError(f"{action} command must be hex bytes (e.g. 2002), got {op!r}")
    if action in ("status", "timecode") and not op.startswith("61"):
        # Polled commands run every few ms: only sense requests (61xx) are allowed there,
        # otherwise a typo like "2002" would put every deck into record on each poll.
        raise ValueError(f"{action} command must be a sense request (61xx), got {op!r}")
    return op


def new_device(machine: int, chnum: int) -> dict:
    ch = f"CH{chnum}"
    return {
        "id": f"ddr{machine}_{ch.lower()}", "machine_number": machine,
        "name": f"Cinedeck {machine} - {ch}", "host": "", "port": 3811,
        "gang": False, "enabled": True,
        "record_command": "2002", "stop_command": "2000", "play_command": "2001",
        "status_command": "612002", "timecode_command": TC_DEFAULT,
        "command_terminator": "\\n", "timeout_seconds": 1.0,
        "deck_name": str(machine), "channel": ch,
        "amp_channel": _default_amp_channel(machine, chnum), "timecode": False,
    }


EDITABLE_TEXT = {"name": 64, "deck_name": 32, "amp_channel": 32}
EDITABLE_BOOL = ("enabled", "gang", "timecode")
EDITABLE_OPCODES = ("record", "stop", "play", "status", "timecode")


def apply_device_fields(d: dict, data: dict) -> tuple[bool, bool]:
    """Validate and apply editable fields from `data` onto device `d`.
    Returns (changed, reset_sessions). Raises ValueError on bad input (nothing is half-applied).
    machine_number / channel / id are structural and never changed here; host/port only on CH1
    (CH2-CH4 always mirror their machine's CH1)."""
    updates = {}
    for k, maxlen in EDITABLE_TEXT.items():
        if k in data:
            updates[k] = clean_text(data[k], maxlen)
    for k in EDITABLE_BOOL:
        if k in data:
            updates[k] = as_bool(data[k])
    for action in EDITABLE_OPCODES:
        k = f"{action}_command"
        if k in data:
            updates[k] = clean_opcode(data[k], action)
    if "command_terminator" in data:
        term = str(data["command_terminator"])
        if term not in TERMINATORS:
            raise ValueError("command_terminator must be \\n, \\r\\n or \\r")
        updates["command_terminator"] = term
    if "timeout_seconds" in data:
        try:
            updates["timeout_seconds"] = max(0.1, min(10.0, float(data["timeout_seconds"])))
        except (TypeError, ValueError):
            raise ValueError("timeout_seconds must be a number")
    if d.get("channel") == "CH1":
        if "host" in data:
            updates["host"] = clean_host(data["host"])
        if "port" in data:
            updates["port"] = as_int(data["port"], 3811, 1, 65535)

    changed = reset = False
    for k, v in updates.items():
        if d.get(k) != v:
            d[k] = v
            changed = True
            if k in ("host", "port", "command_terminator"):
                reset = True
    return changed, reset


def mirror_networks(cfg: dict) -> bool:
    """Copy each machine's CH1 host/port onto its CH2-CH4. Returns True if anything changed."""
    changed = False
    devices = cfg.get("devices", [])
    for d1 in devices:
        if d1.get("channel") != "CH1":
            continue
        m = int(d1.get("machine_number", 1))
        for sib in devices:
            if int(sib.get("machine_number", 1)) == m and sib is not d1:
                if sib.get("host") != d1.get("host") or sib.get("port") != d1.get("port"):
                    sib["host"], sib["port"] = d1.get("host", ""), d1.get("port", 3811)
                    changed = True
    return changed


def network_warnings(cfg: dict) -> list[str]:
    """Machines that point at the same IP:port share AMP sessions, so CH1 of one machine
    silently drives CH1 of the other. Almost always a typo in the IP column."""
    seen: dict[tuple, int] = {}
    warnings = []
    for d in cfg.get("devices", []):
        if d.get("channel") != "CH1" or not (d.get("host") or "").strip():
            continue
        key = (d["host"].strip().lower(), int(d.get("port") or 3811))
        m = int(d.get("machine_number", 1))
        if key in seen and seen[key] != m:
            warnings.append(f"Machine {seen[key]} and machine {m} both use {key[0]}:{key[1]} — "
                            f"their channels share the same AMP sessions (commands for one go to the other).")
        else:
            seen.setdefault(key, m)
    return warnings


def normalize_config(cfg: dict) -> dict:
    """Bring any loaded config into a known-good shape: clamp settings, exactly 4 channels per
    machine, validated opcodes, CH2-CH4 network mirrored from CH1."""
    out = {
        "live_mode": as_bool(cfg.get("live_mode"), False),
        "use_amp_framing": as_bool(cfg.get("use_amp_framing", True), True),
        "poll_enabled": as_bool(cfg.get("poll_enabled", True), True),
        "poll_interval_ms": as_int(cfg.get("poll_interval_ms", 1000), 1000, POLL_MIN_MS, POLL_MAX_MS),
        "auto_shutdown": as_bool(cfg.get("auto_shutdown", True), True),
        "tc_fps": cfg.get("tc_fps") if cfg.get("tc_fps") in TC_FPS_CHOICES else "auto",
    }
    devices_in = [d for d in cfg.get("devices", []) if isinstance(d, dict)]
    count = as_int(cfg.get("machine_count", (len(devices_in) + 3) // 4), 1, 1, MAX_MACHINES)
    existing: dict[tuple, dict] = {}
    for d in devices_in:
        key = (as_int(d.get("machine_number", 1), 1, 1, MAX_MACHINES), str(d.get("channel", "CH1")).upper())
        existing.setdefault(key, d)              # first wins; duplicates are dropped
    used_ids: set[str] = set()
    devices = []
    for m in range(1, count + 1):
        for chnum in range(1, 5):
            base = new_device(m, chnum)
            src = existing.get((m, base["channel"]))
            if src:
                did = clean_text(src.get("id"), 40)
                if did and did not in used_ids and re.fullmatch(r"[A-Za-z0-9_\-]+", did):
                    base["id"] = did
                if chnum == 1:
                    try:
                        base["host"] = clean_host(src.get("host", ""))
                    except ValueError:
                        print(f"[CONFIG] machine {m}: invalid host {src.get('host')!r} ignored")
                    base["port"] = as_int(src.get("port") or 3811, 3811, 1, 65535)
                safe = {k: v for k, v in src.items() if k not in ("host", "port")}
                try:
                    apply_device_fields(base, safe)
                except ValueError as exc:   # keep the good fields, report the bad one
                    print(f"[CONFIG] {base['id']}: {exc} — using defaults for that field")
                    for k, v in safe.items():
                        try:
                            apply_device_fields(base, {k: v})
                        except ValueError:
                            pass
            if base["id"] in used_ids:
                base["id"] = "ddr_" + uuid.uuid4().hex[:7]
            used_ids.add(base["id"])
            devices.append(base)
    out["machine_count"] = count
    out["devices"] = devices
    mirror_networks(out)
    return out


def load_config():
    if CONFIG_PATH.exists():
        try:
            raw = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
            if not isinstance(raw, dict):
                raise ValueError("top level is not an object")
            cfg = normalize_config(raw)
            for w in network_warnings(cfg):
                print(f"[CONFIG] WARNING: {w}")
            return cfg
        except Exception as exc:
            # Never overwrite a config we could not read: keep it for the operator to fix.
            backup = CONFIG_PATH.with_name(f"amp_config.unreadable-{time.strftime('%Y%m%d-%H%M%S')}.json")
            try:
                os.replace(CONFIG_PATH, backup)
                print(f"[CONFIG] Could not read {CONFIG_PATH.name} ({exc}); moved it to {backup.name} and started from defaults.")
            except OSError:
                print(f"[CONFIG] Could not read {CONFIG_PATH.name} ({exc}); starting from defaults.")

    cfg = json.loads(json.dumps(DEFAULT_CONFIG))
    cfg = normalize_config(cfg)
    save_config(cfg)
    return cfg


def save_config(cfg):
    """Atomic write: a crash or power cut mid-save can no longer leave a half-written config."""
    tmp = CONFIG_PATH.with_name(CONFIG_PATH.name + ".tmp")
    tmp.write_text(json.dumps(cfg, indent=2), encoding="utf-8")
    os.replace(tmp, CONFIG_PATH)


CONFIG = load_config()


STATE: dict[str, dict] = {}


TC_DETECT_INTERVAL_S = 1.0   # scheduler tick; per-channel cadence is below
TC_ACQUIRE_EVERY_S = 4.0     # while a channel's frame rate is still unknown
TC_VERIFY_EVERY_S = 20.0     # once locked: cheap periodic re-check only
TC_BURST_ACQUIRE = 30        # randomly-spaced reads per acquire check (breaks aliasing with the frame clock)
TC_BURST_VERIFY = 8          # reads per verify check
TC_NEXT_DUE: dict[str, float] = {}      # did -> monotonic time the next check may start
TC_DETECT_HOSTS: set[tuple[str, int]] = set()  # hosts with a check running: one channel per deck at a time
TC_WINDOWS: dict[str, list[tuple[int, bool, int, int]]] = {}  # did -> [(ff, df_flag, ss, mm)] since last check
TC_WIN_LOCK = threading.Lock()
TC_DETECT_BUSY: set[str] = set()
DETECT_POOL = ThreadPoolExecutor(max_workers=8, thread_name_prefix="amp-tcdetect")


def record_tc(st: dict, tc: str, did: str | None = None):
    """Store a timecode sample with its capture time so the UI can roll frames smoothly between polls,
    and add it to the frame-rate detection window."""
    st["tc"] = tc
    st["tc_mono"] = time.monotonic()
    st["tc_seq"] = int(st.get("tc_seq", 0)) + 1
    try:
        ff, ss, mm = int(tc[-2:]), int(tc[6:8]), int(tc[3:5])
    except ValueError:
        return
    if ff > int(st.get("tc_max_ff", 0)):
        st["tc_max_ff"] = ff
    if did and ff >= int(st.get("tc_nominal") or 99):
        TC_NEXT_DUE[did] = 0.0   # frame number impossible at the locked rate -> re-detect right away
    if did:
        with TC_WIN_LOCK:
            win = TC_WINDOWS.setdefault(did, [])
            win.append((ff, ";" in tc, ss, mm))
            if len(win) > 2000:
                del win[:1000]


def clear_tc_detection(st: dict, did: str | None = None):
    st["tc_fps_detected"] = None
    st["tc_nominal"] = None
    st["tc_df"] = None
    st["tc_max_ff"] = 0
    st["tc_pending"] = None
    st["tc_detect_info"] = ""
    if did:
        with TC_WIN_LOCK:
            TC_WINDOWS.pop(did, None)
        TC_NEXT_DUE.pop(did, None)


def _nominal_from_top(top: int) -> int | None:
    """Nominal rate from the highest frame number seen. 9-pin frames are 0..nominal-1
    (50p/60p decks report frame pairs, i.e. 0-24 / 0-29)."""
    if top >= 50:
        return 60
    if top >= 30:
        return 50
    if top >= 25:
        return 30
    if top == 24:
        return 25
    if top == 23:
        return 24
    return None


def _burst_sample(device: dict, tc_op: str, n: int):
    """Randomly spaced reads so samples land on every part of the frame cycle."""
    did = device["id"]
    st = state_for(did)
    for _ in range(n):
        if SHUTDOWN_EVENT.is_set():
            return
        with lock_for(device):  # taken per read: transport buttons are never held up
            ok, _, _, tc = tcp_send_amp(device, tc_op, read_timeout=0.40)
            if ok and tc:
                record_tc(st, tc, did)
        SHUTDOWN_EVENT.wait(random.uniform(0.005, 0.035))


def evaluate_tc_rate(device: dict):
    """One detection pass: burst-sample, then decide from everything seen in this window."""
    did = device["id"]
    st = state_for(did)
    try:
        tc_op = resolve_amp_opcode(device, "timecode")
        if tc_op:
            _burst_sample(device, tc_op, TC_BURST_VERIFY if st.get("tc_nominal") else TC_BURST_ACQUIRE)
        with TC_WIN_LOCK:
            win = TC_WINDOWS.pop(did, [])
        n = len(win)
        moving = len({(w[0], w[2], w[3]) for w in win}) >= 3
        min_n = 20 if st.get("tc_nominal") else 30
        if n < min_n or not moving:
            if not moving and n:
                st["tc_detect_info"] = "TC not moving — keeping last result"
            return
        top = max(w[0] for w in win)
        df_flags = sum(1 for w in win if w[1])
        df_flag = df_flags * 2 > n
        # Drop-frame skips frames 00 and 01 at second 00 of every minute except 00,10,20,...
        ndf_proof = any(w[2] == 0 and w[0] in (0, 1) and w[3] % 10 for w in win)
        cand = _nominal_from_top(top)
        info = f"last check: top frame {top}, DF flag {'yes' if df_flag else 'no'}, {n} samples"
        if ndf_proof:
            info += ", saw frames that drop-frame skips (NDF)"
        st["tc_detect_info"] = info
        if not cand:
            return

        cur = st.get("tc_nominal")
        if cur is None or cand > cur:
            accept = True                          # first result, or a frame number impossible at the old rate
        elif cand == cur:
            accept = True
            st["tc_pending"] = None
        else:                                      # lower rate: need two windows in a row to agree
            accept = st.get("tc_pending") == cand
            st["tc_pending"] = cand
        if not accept:
            return

        assume_df = CONFIG.get("tc_fps") == "auto_df30" and cand in (30, 60) and not ndf_proof
        is_df = (df_flag or assume_df) and cand in (30, 60) and not (ndf_proof and not df_flag)
        label = {30: "29.97DF", 60: "59.94DF"}[cand] if is_df else str(cand)
        if label != st.get("tc_fps_detected"):
            how = " (DF assumed: no DF flag from deck)" if is_df and not df_flag else ""
            print(f"[TC] {did}: frame rate {label}{how} — {info}")
        st["tc_fps_detected"] = label
        st["tc_nominal"] = cand
        st["tc_df"] = is_df
        st["tc_pending"] = None
    finally:
        with TC_WIN_LOCK:
            TC_DETECT_BUSY.discard(did)
            TC_DETECT_HOSTS.discard(_host_key(device))


def tc_detect_loop():
    """Schedule frame-rate checks: only rolling channels, one channel per deck at a time,
    heavy while the rate is unknown, light once it is locked."""
    while not SHUTDOWN_EVENT.wait(TC_DETECT_INTERVAL_S):
        if not (CONFIG.get("live_mode", False) and CONFIG.get("poll_enabled", True)):
            continue
        if not str(CONFIG.get("tc_fps", "auto")).startswith("auto"):
            continue
        with CONFIG_LOCK:
            targets = [dict(d) for d in CONFIG.get("devices", [])
                       if d.get("enabled", True) and d.get("timecode", False) and (d.get("host") or "").strip()]
        now = time.monotonic()
        for d in targets:
            did = d["id"]
            st = state_for(did)
            if not st.get("online") or st.get("state") in ("Stopped", "Offline", "Error"):
                continue                                  # nothing is rolling, so nothing to learn
            if now < TC_NEXT_DUE.get(did, 0.0):
                continue
            hk = _host_key(d)
            with TC_WIN_LOCK:
                if did in TC_DETECT_BUSY or hk in TC_DETECT_HOSTS:
                    continue
                TC_DETECT_BUSY.add(did)
                TC_DETECT_HOSTS.add(hk)
            TC_NEXT_DUE[did] = now + (TC_VERIFY_EVERY_S if st.get("tc_nominal") else TC_ACQUIRE_EVERY_S)
            try:
                DETECT_POOL.submit(evaluate_tc_rate, d)
            except RuntimeError:  # pool shut down
                return


def state_for(device_id: str) -> dict:
    return STATE.setdefault(device_id, {
        "state": "Idle",
        "tc": "--:--:--:--",
        "last_action": "—",
        "last_result": "Not tested",
        "last_time": None,
        "confirmed": False,
        "online": False,
        "tc_note": "",
        "tc_mono": 0.0,
        "tc_seq": 0,
        "tc_max_ff": 0,
        "tc_fps_detected": None,
        "tc_nominal": None,
        "tc_df": None,
        "tc_pending": None,
        "tc_detect_info": "",
    })


def decode_terminator(value: str) -> str:
    return (value or "\\n").encode("utf-8").decode("unicode_escape")


def resolve_amp_opcode(device: dict, action: str) -> str:
    key = f"{action}_command"
    configured = (device.get(key) or "").strip()
    if action == "timecode" and configured.upper() == "610C":
        configured = TC_DEFAULT  # legacy config without the data byte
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
        OFFLINE_UNTIL.clear()
    for sock in socks:
        _close_sock_quietly(sock)


def _recv_available(sock: socket.socket, read_timeout: float, done=None) -> bytes:
    """Read a reply. Without `done`: return after the first short read (old behaviour, used for CRAT).
    With `done(buf)`: keep reading until it says the reply is complete, so an ACK that arrives
    before its data line is no longer mistaken for the whole reply. Never waits past read_timeout,
    and after the first bytes only DATA_GRACE_S more."""
    deadline = time.monotonic() + read_timeout
    chunks: list[bytes] = []
    try:
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            sock.settimeout(remaining)
            part = sock.recv(4096)
            if not part:
                raise ConnectionResetError("Remote peer closed TCP session")
            chunks.append(part)
            if done is None:
                if len(part) < 4096:
                    break
                continue
            if done(b"".join(chunks)):
                break
            deadline = min(deadline, time.monotonic() + DATA_GRACE_S)
    except socket.timeout:
        pass
    return b"".join(chunks)


def _drain_stale(sock: socket.socket):
    """Discard late replies left over from a previous command so replies stay paired."""
    try:
        sock.setblocking(False)
        while True:
            part = sock.recv(4096)
            if not part:
                raise ConnectionResetError("Remote peer closed TCP session")
    except (BlockingIOError, InterruptedError):
        pass
    finally:
        try:
            sock.setblocking(True)
        except OSError:
            pass


def _bcd_byte(hex_pair: str) -> int:
    val = int(hex_pair, 16)
    return ((val >> 4) & 0x0F) * 10 + (val & 0x0F)


# Time-data return headers (CMD1 74/78, CMD2 = source). 74 = 4 data bytes, 78 = TC + user bits.
TC_REPLY_HEADERS = (
    "7404", "7414", "7406", "7416", "7400", "7401", "7408",
    "7804", "7814", "7806", "7816", "7808",
)
NAK_PREFIXES = ("1112", "1111", "1212")


def _parse_tc_at(hex_part: str, idx: int) -> str | None:
    """Decode FF SS MM HH (BCD; frames byte carries the drop-frame flag) after a 4-hex-char header."""
    if len(hex_part) < idx + 12:
        return None
    try:
        ff_raw = int(hex_part[idx + 4:idx + 6], 16)
        df_flag = bool(ff_raw & 0x40)
        ff = (((ff_raw & 0x30) >> 4) * 10) + (ff_raw & 0x0F)
        ss = _bcd_byte(hex_part[idx + 6:idx + 8]) % 80
        mm = _bcd_byte(hex_part[idx + 8:idx + 10]) % 80
        hh = _bcd_byte(hex_part[idx + 10:idx + 12]) % 40
    except ValueError:
        return None
    if ff > 59 or ss > 59 or mm > 59 or hh > 23:
        return None
    return f"{hh:02d}:{mm:02d}:{ss:02d}{';' if df_flag else ':'}{ff:02d}"


def parse_amp_reply(raw: bytes) -> tuple[bool, str, str | None, str | None]:
    """Parse AMP/Cinedeck ASCII-hex replies line-by-line.
    1001 = ACK, 1112 = NAK, 72 20 = status, 74 04 / 74 14 / 74 06 / 78 04 ... = time data."""
    if not raw:
        return True, "Command sent (no reply received)", None, None

    lines = [ln.strip() for ln in raw.decode("utf-8", errors="replace").splitlines() if ln.strip()]
    text = " ".join(lines) if lines else raw.decode("utf-8", errors="replace").strip()

    parsed_state = None
    parsed_tc = None
    ack_count = 0
    nak_seen = False

    for ln in lines or [text]:
        hex_part = "".join(ch for ch in ln if ch in "0123456789abcdefABCDEF")
        low_hex = hex_part.lower()

        # NAK only when a reply line *starts* with a NAK code; "1111" can legitimately
        # appear inside timecode data (e.g. ..:..:11:11), which used to be misread as NAK.
        if low_hex.startswith(NAK_PREFIXES):
            nak_seen = True
            continue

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

        if parsed_tc is None:
            hits = sorted((i, h) for h in TC_REPLY_HEADERS if (i := low_hex.find(h)) != -1)
            for idx_tc, _hdr in hits:
                parsed_tc = _parse_tc_at(hex_part, idx_tc)
                if parsed_tc:
                    break

        if "1001" in hex_part:
            ack_count += max(1, hex_part.count("1001"))

    if parsed_state or parsed_tc:
        detail = ", ".join(x for x in (parsed_state, parsed_tc) if x)
        return True, f"AMP Reply ({detail})", parsed_state, parsed_tc

    if nak_seen:
        return False, f"AMP NAK ({text})", "Error", None

    if ack_count > 0:
        label = f"AMP ACK 1001 x{ack_count}" if ack_count > 1 else "AMP ACK 1001"
        return True, f"{label} ({text})", None, None

    return True, f"Sent; reply: {text}", None, None


def _reply_done(buf: bytes, want_data: bool) -> bool:
    """True once the reply to a command is complete. Sense requests (61xx) are done when the data
    (state/timecode) or a NAK is in; everything else is done at the first bytes (the ACK)."""
    if not want_data:
        return True
    ok, _msg, state, tc = parse_amp_reply(buf)
    return bool(state or tc or not ok)


def _get_session(key: tuple, timeout: float, bypass_backoff: bool = False):
    """Return (socket, created). The global SESSION_LOCK is only held for dict access, never while dialling,
    and a host that just failed is skipped for OFFLINE_BACKOFF_S so one dead deck can't stall the others."""
    host, port = key[0], key[1]
    with SESSION_LOCK:
        sock = SESSION_CACHE.get(key)
        if sock is not None:
            return sock, False
        if not bypass_backoff and time.monotonic() < OFFLINE_UNTIL.get((host, port), 0.0):
            raise OSError("host not responding (will retry shortly)")
        klock = CONNECT_LOCKS.setdefault(key, threading.Lock())
    with klock:                                   # only this session waits on its own dial
        with SESSION_LOCK:
            sock = SESSION_CACHE.get(key)
            if sock is not None:
                return sock, False
            if not bypass_backoff and time.monotonic() < OFFLINE_UNTIL.get((host, port), 0.0):
                raise OSError("host not responding (will retry shortly)")
        try:
            sock = socket.create_connection((host, port), timeout=min(timeout, CONNECT_TIMEOUT_S))
        except OSError:
            with SESSION_LOCK:
                OFFLINE_UNTIL[(host, port)] = time.monotonic() + OFFLINE_BACKOFF_S
            raise
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        with SESSION_LOCK:
            OFFLINE_UNTIL.pop((host, port), None)
            SESSION_CACHE[key] = sock
        return sock, True


def tcp_send_amp(device: dict, opcode: str, read_timeout: float = 0.25, bypass_backoff: bool = False):
    """Send AMP/Cinedeck command over a pooled TCP session with automatic reconnect.
    Callers must hold lock_for(device) so two devices never interleave on one socket."""
    port = max(1, min(65535, int(device.get("port") or 3811)))
    host = (device.get("host") or "").strip()
    if not host:
        return False, "Host not configured", None, None
    if SHUTDOWN_EVENT.is_set():
        return False, "Controller is shutting down", None, None

    use_framing = bool(CONFIG.get("use_amp_framing", True))
    amp_ch = resolve_backend_amp_channel(device)
    term = decode_terminator(device.get("command_terminator", "\n"))
    timeout = float(device.get("timeout_seconds", 1.0))
    clean_op = opcode.strip()
    want_data = clean_op.upper().startswith("61")     # sense requests answer with a data line after the ACK
    sess_key = (host, port, amp_ch, use_framing)

    for attempt in range(2):
        try:
            sock, created = _get_session(sess_key, timeout, bypass_backoff)
        except OSError as exc:
            return False, f"TCP error: {exc}", "Error", None

        try:
            chunks = []
            if created and use_framing:
                crat_payload = f"2{len(amp_ch):02d}{amp_ch}"
                crat_frame = f"CRAT{len(crat_payload):04d}{crat_payload}{term}".encode("utf-8")
                sock.sendall(crat_frame)
                crat_reply = _recv_available(sock, read_timeout)
                if crat_reply:
                    chunks.append(crat_reply)

            if not created:
                _drain_stale(sock)
            payload = (
                f"CMDS{len(clean_op):04d}{clean_op}{term}".encode("utf-8")
                if use_framing
                else (clean_op + term).encode("utf-8")
            )
            sock.sendall(payload)
            cmd_reply = _recv_available(sock, read_timeout, done=lambda b: _reply_done(b, want_data))
            if cmd_reply:
                chunks.append(cmd_reply)

            ok, msg, parsed_state, parsed_tc = parse_amp_reply(b"".join(chunks))
            return ok, msg, parsed_state, parsed_tc
        except OSError as exc:
            _close_cached_session(sess_key)
            if attempt == 1:
                return False, f"TCP error: {exc}", "Error", None
    return False, "TCP connection failed", "Error", None


ROLLING_STATES = ("Recording", "Playing", "FF", "RW")
TC_IDLE_EVERY_S = 0.5        # timecode can't change while the deck is stopped: read it at most this often


def _action_waiting(device: dict) -> bool:
    with ACTION_WAITING_LOCK:
        return ACTION_WAITING.get(session_key(device), 0) > 0


def poll_single_device(device: dict):
    """Background poll for transport status (612002) and timecode (610Cxx if enabled).
    The session lock is taken per command, not for the pair, and a poll skips its turn whenever
    a transport command is waiting, so REC/STOP never sit behind a poll round trip."""
    if not CONFIG.get("live_mode", False) or not CONFIG.get("poll_enabled", True):
        return
    if not device.get("enabled", True):
        return
    host = (device.get("host") or "").strip()
    if not host:
        return

    did = device["id"]
    st = state_for(did)
    status_op = resolve_amp_opcode(device, "status")
    if status_op and not _action_waiting(device):
        with lock_for(device):
            ok, msg, parsed_state, parsed_tc = tcp_send_amp(device, status_op, read_timeout=0.40)
        st["online"] = ok
        st["last_time"] = time.strftime("%H:%M:%S")
        if not ok:
            st["state"] = "Offline"
            st["confirmed"] = False
            st["last_result"] = msg
            clear_tc_detection(st, did)
            return
        if parsed_state:
            st["state"] = parsed_state
            st["confirmed"] = parsed_state == "Recording"
        elif st.get("state") in ("Offline", "Error"):
            st["state"] = "Online"          # deck answers again but sent no status byte
        if parsed_tc:
            record_tc(st, parsed_tc, did)

    if not device.get("timecode", False):
        return
    tc_op = resolve_amp_opcode(device, "timecode")
    if not tc_op or _action_waiting(device):
        return
    now = time.monotonic()
    if st.get("state") not in ROLLING_STATES and now - st.get("tc_mono", 0.0) < TC_IDLE_EVERY_S:
        return                              # stopped deck: halve the traffic, nothing to learn
    with lock_for(device):
        ok_tc, tc_msg, _, parsed_tc = tcp_send_amp(device, tc_op, read_timeout=0.40)
    if ok_tc and parsed_tc:
        record_tc(st, parsed_tc, did)
        st["tc_note"] = f"{tc_op} OK"
    else:
        note = f"{tc_op}: no timecode in reply — {tc_msg}"
        if note != st.get("tc_note"):
            print(f"[TC] {did} {note}")     # log raw reply once per change
        st["tc_note"] = note


POLL_BUSY: set[str] = set()
POLL_BUSY_LOCK = threading.Lock()


def _poll_guarded(device: dict):
    try:
        poll_single_device(device)
    except Exception as exc:  # one bad channel must never kill the poll loop
        print(f"[POLL] {device.get('id')}: {exc}")
    finally:
        with POLL_BUSY_LOCK:
            POLL_BUSY.discard(device["id"])


def background_poll_loop():
    """Poll every device independently: a slow or offline channel only delays itself, never the others.
    A device still busy from the previous tick is skipped instead of queued."""
    with ThreadPoolExecutor(max_workers=MAX_MACHINES * 4, thread_name_prefix="amp-poll") as pool:
        while not SHUTDOWN_EVENT.is_set():
            interval_s = max(POLL_MIN_MS, min(POLL_MAX_MS, int(CONFIG.get("poll_interval_ms", 1000)))) / 1000.0
            start = time.monotonic()
            if CONFIG.get("live_mode", False) and CONFIG.get("poll_enabled", True):
                with CONFIG_LOCK:
                    targets = [
                        dict(d) for d in CONFIG.get("devices", [])
                        if d.get("enabled", True) and (d.get("host") or "").strip()
                    ]
                for d in targets:
                    with POLL_BUSY_LOCK:
                        if d["id"] in POLL_BUSY:
                            continue
                        POLL_BUSY.add(d["id"])
                    try:
                        pool.submit(_poll_guarded, d)
                    except RuntimeError:  # pool shut down
                        return
            elapsed = time.monotonic() - start
            # jitter (±10% of the interval, max ±30 ms) so samples land on different frames
            jitter = min(0.03, interval_s * 0.1)
            SHUTDOWN_EVENT.wait(max(0.005, interval_s - elapsed + random.uniform(-jitter, jitter)))


def send_action(device: dict, action: str):
    opcode = resolve_amp_opcode(device, action)
    did = device["id"]
    st = state_for(did)
    now = time.strftime("%H:%M:%S")

    if not CONFIG.get("live_mode", False):
        sim_state = {"record": "Recording", "stop": "Stopped"}.get(action, "Dry Run")
        st.update(
            state=sim_state,
            last_action=f"{action.upper()} [{opcode}]",
            last_result=f"DRY RUN — AMP {opcode} simulated",
            last_time=now,
            confirmed=(action == "record"),
        )
        return True, f"Dry run ({opcode}); no command sent."

    if not opcode:
        st.update(last_action=action.upper(), last_result="AMP opcode not configured", last_time=now, confirmed=False)
        return False, f"{action.title()} AMP command is not configured."

    key = session_key(device)
    with ACTION_WAITING_LOCK:
        ACTION_WAITING[key] = ACTION_WAITING.get(key, 0) + 1
    try:
        with lock_for(device):
            ok, result, parsed_state, parsed_tc = tcp_send_amp(device, opcode, read_timeout=0.22, bypass_backoff=True)
    finally:
        with ACTION_WAITING_LOCK:
            ACTION_WAITING[key] -= 1
            if ACTION_WAITING[key] <= 0:
                ACTION_WAITING.pop(key, None)

    st.update(last_action=f"{action.upper()} [{opcode}]", last_result=result, last_time=now, online=ok)
    if parsed_tc:
        record_tc(st, parsed_tc, did)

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
    elif action == "stop":
        st["state"] = "Stopped"
        st["confirmed"] = False

    return True, result


def dispatch_actions_concurrent(ids: list[str], action: str) -> list[dict]:
    """Execute transport actions across multiple channels simultaneously.
    Channels that share one AMP session (same IP + Vtr) get the command once, not once each."""
    jobs: list[tuple[str, dict | None]] = []
    seen_sessions: dict[tuple, str] = {}
    results: dict[str, dict] = {}
    for did in ids:
        d = find_device(did)
        if not d or not d.get("enabled", True):
            results[did] = {"id": did, "ok": False, "message": "Unknown or disabled recorder"}
            continue
        d = dict(d)
        key = session_key(d)
        if key[0] != "id" and key in seen_sessions:
            results[did] = {"id": did, "ok": False,
                            "message": f"Skipped: same IP/channel as {seen_sessions[key]} (check machine IPs)"}
            continue
        seen_sessions[key] = did
        jobs.append((did, d))

    def _run_one(job) -> dict:
        did, d = job
        try:
            ok, msg = send_action(d, action)
        except Exception as exc:
            ok, msg = False, f"Internal error: {exc}"
        return {"id": did, "ok": ok, "message": msg}

    if len(jobs) <= 1:
        for r in map(_run_one, jobs):
            results[r["id"]] = r
    else:
        for r in ACTION_POOL.map(_run_one, jobs):
            results[r["id"]] = r
    return [results[did] for did in ids if did in results]


def find_device(device_id: str):
    with CONFIG_LOCK:
        for d in CONFIG.get("devices", []):
            if d.get("id") == device_id:
                return d
    return None


@app.before_request
def _guard_request():
    # 1) DNS rebinding: a hostile site that re-points its own domain at 127.0.0.1 arrives with
    #    its own Host header. Only serve requests addressed to this controller.
    if request.host not in ALLOWED_HOSTS:
        return jsonify(error="Forbidden host"), 403
    if request.method == "POST":
        # 2) CSRF: browsers always send Origin on cross-site POSTs. Without this check any web page
        #    open on this PC could POST /api/gang {"action":"stop"} and stop every recording.
        origin = request.headers.get("Origin")
        if origin is not None and origin not in ALLOWED_ORIGINS:
            return jsonify(error="Forbidden origin"), 403
        if origin is None:
            site = request.headers.get("Sec-Fetch-Site")
            if site and site not in ("same-origin", "none"):
                return jsonify(error="Forbidden origin"), 403
        # 3) Require a real JSON body (a cross-site "simple" form/text POST can't send this
        #    content type without a CORS preflight, which this server never approves).
        if request.path != "/api/bye" and not request.is_json:
            return jsonify(error="Content-Type must be application/json"), 415
    if SHUTDOWN_EVENT.is_set() and request.path.startswith("/api/") and request.path != "/api/shutdown":
        return jsonify(error="Controller is shutting down"), 503
    return None


@app.after_request
def _security_headers(resp):
    # Clickjacking: no other site may frame the controller and trick a click onto STOP.
    resp.headers["X-Frame-Options"] = "DENY"
    resp.headers["Content-Security-Policy"] = "frame-ancestors 'none'"
    resp.headers["X-Content-Type-Options"] = "nosniff"
    resp.headers["Referrer-Policy"] = "no-referrer"
    if request.path.startswith("/api/"):
        resp.headers["Cache-Control"] = "no-store"
    return resp


@app.errorhandler(ValueError)
def _bad_value(exc):
    return jsonify(error=str(exc)), 400


def json_body() -> dict:
    data = request.get_json(silent=True)
    return data if isinstance(data, dict) else {}


def request_shutdown(reason: str = "requested"):
    """Signal shutdown once; the HTTP server is stopped from a separate thread so the
    current request can still return its response."""
    if SHUTDOWN_EVENT.is_set():
        return
    SHUTDOWN_EVENT.set()
    print(f"Shutdown {reason} — closing AMP sessions and stopping server...")

    def _stop_server():
        time.sleep(0.4)  # let the HTTP response flush to the browser
        if SERVER is not None:
            SERVER.shutdown()  # makes serve_forever() return in __main__
        else:
            os._exit(0)
    threading.Thread(target=_stop_server, daemon=True, name="amp-shutdown").start()


def final_cleanup():
    """Stop polling, close every pooled AMP socket, release worker threads."""
    SHUTDOWN_EVENT.set()
    if POLL_THREAD is not None and POLL_THREAD.is_alive():
        POLL_THREAD.join(timeout=3.0)
    DETECT_POOL.shutdown(wait=True, cancel_futures=True)
    ACTION_POOL.shutdown(wait=True, cancel_futures=True)
    _close_all_sessions()
    print("All AMP TCP sessions closed. Controller stopped.")


def client_watchdog_loop():
    """Auto-shutdown when the last browser tab running the UI has gone away."""
    global _CLIENT_EVER_SEEN
    while not SHUTDOWN_EVENT.wait(1.0):
        if not CONFIG.get("auto_shutdown", True):
            continue
        now = time.monotonic()
        with CLIENT_LOCK:
            for cid, t_bye in list(CLIENTS_LEAVING.items()):
                if now - t_bye >= BYE_GRACE_S:
                    CLIENTS_LEAVING.pop(cid, None)
                    CLIENTS.pop(cid, None)
            for cid, t_seen in list(CLIENTS.items()):
                if now - t_seen >= HEARTBEAT_TIMEOUT_S:
                    CLIENTS.pop(cid, None)
            empty = _CLIENT_EVER_SEEN and not CLIENTS
        if empty:
            request_shutdown("(web UI closed)")
            return


@app.post("/api/heartbeat")
def api_heartbeat():
    global _CLIENT_EVER_SEEN
    cid = clean_text(json_body().get("client_id"), 64)
    if cid:
        with CLIENT_LOCK:
            if cid in CLIENTS or len(CLIENTS) < MAX_CLIENTS:
                CLIENTS[cid] = time.monotonic()
                CLIENTS_LEAVING.pop(cid, None)
                _CLIENT_EVER_SEEN = True
    return jsonify(ok=True, auto_shutdown=bool(CONFIG.get("auto_shutdown", True)))


@app.post("/api/bye")
def api_bye():
    """Sent via navigator.sendBeacon when a tab closes/navigates away."""
    data = request.get_json(force=True, silent=True)
    cid = clean_text((data if isinstance(data, dict) else {}).get("client_id"), 64)
    if cid:
        with CLIENT_LOCK:
            if cid in CLIENTS:
                CLIENTS_LEAVING[cid] = time.monotonic()
    return ("", 204)


@app.post("/api/shutdown")
def api_shutdown():
    request_shutdown("requested from web UI")
    return jsonify(ok=True, message="Controller shutting down; AMP sessions closed.")


@app.get("/api/health")
def api_health():
    with SESSION_LOCK:
        active_sessions = len(SESSION_CACHE)
    return jsonify(
        ok=True,
        live_mode=bool(CONFIG.get("live_mode", False)),
        active_sessions=active_sessions,
    )


def _config_payload() -> dict:
    with CONFIG_LOCK:
        return {
            "live_mode": CONFIG.get("live_mode", False),
            "use_amp_framing": CONFIG.get("use_amp_framing", True),
            "poll_enabled": CONFIG.get("poll_enabled", True),
            "poll_interval_ms": CONFIG.get("poll_interval_ms", 1000),
            "poll_min_ms": POLL_MIN_MS,
            "auto_shutdown": CONFIG.get("auto_shutdown", True),
            "tc_fps": CONFIG.get("tc_fps", "auto"),
            "machine_count": CONFIG.get("machine_count", 1),
            "warnings": network_warnings(CONFIG),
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
            ],
        }


@app.get("/api/config")
def api_config():
    return jsonify(_config_payload())


@app.get("/api/state")
def api_state():
    with CONFIG_LOCK:
        ids = [d["id"] for d in CONFIG.get("devices", [])]
    now = time.monotonic()
    out = {}
    for did in ids:
        st = dict(state_for(did))
        mono = st.pop("tc_mono", 0.0)
        st["tc_age_ms"] = round((now - mono) * 1000) if mono else None
        out[did] = st
    return jsonify(out)


def _clean_ids(raw) -> list[str]:
    if not isinstance(raw, list):
        return []
    out: list[str] = []
    for x in raw[:MAX_MACHINES * 4]:
        if isinstance(x, str) and x not in out:
            out.append(x)
    return out


@app.post("/api/action")
def api_action():
    data = json_body()
    action = data.get("action")
    if action not in ("record", "stop"):
        return jsonify(error="Invalid action"), 400
    ids = _clean_ids(data.get("ids"))
    if not ids:
        return jsonify(error="No channel ids given"), 400
    return jsonify(results=dispatch_actions_concurrent(ids, action))


@app.post("/api/gang")
def api_gang():
    action = json_body().get("action")
    if action not in ("record", "stop"):
        return jsonify(error="Invalid action"), 400
    with CONFIG_LOCK:
        ids = [d["id"] for d in CONFIG.get("devices", []) if d.get("enabled", True) and d.get("gang", False)]
    return jsonify(results=dispatch_actions_concurrent(ids, action))


@app.post("/api/gang/select-all")
def api_gang_select_all():
    """Set gang=state only on enabled channels; omit/leave disabled channels untouched."""
    target_gang = as_bool(json_body().get("gang", True), True)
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
    data = json_body()
    changed = False
    reset_sessions = False
    with CONFIG_LOCK:
        for key in ("live_mode", "use_amp_framing", "poll_enabled", "auto_shutdown"):
            if key in data:
                val = as_bool(data[key])
                if val != CONFIG.get(key):
                    CONFIG[key] = val
                    changed = True
                    if key == "use_amp_framing" or (key == "live_mode" and not val):
                        reset_sessions = True
        if "tc_fps" in data:
            fps = str(data["tc_fps"])
            if fps not in TC_FPS_CHOICES:
                raise ValueError(f"Unknown frame rate {fps!r}")
            if fps != CONFIG.get("tc_fps", "auto"):
                CONFIG["tc_fps"] = fps
                changed = True
        if "timecode_command" in data:
            tc_cmd = clean_opcode(data["timecode_command"], "timecode")
            if tc_cmd not in TC_SOURCES:
                raise ValueError(f"Timecode source must be one of {', '.join(TC_SOURCES)}")
            for dev in CONFIG.get("devices", []):
                if dev.get("timecode_command") != tc_cmd:
                    dev["timecode_command"] = tc_cmd
                    changed = True
        if "poll_interval_ms" in data:
            new_ms = as_int(data["poll_interval_ms"], CONFIG.get("poll_interval_ms", 1000), POLL_MIN_MS, POLL_MAX_MS)
            if new_ms != CONFIG.get("poll_interval_ms", 1000):
                CONFIG["poll_interval_ms"] = new_ms
                changed = True
        if "machine_count" in data:
            count = as_int(data["machine_count"], CONFIG.get("machine_count", 1), 1, MAX_MACHINES)
            if count != CONFIG.get("machine_count", 1):
                keep = {(int(d.get("machine_number", 1)), d.get("channel")): d for d in CONFIG.get("devices", [])}
                rebuilt = []
                for machine in range(1, count + 1):
                    for ch in range(1, 5):
                        rebuilt.append(keep.get((machine, f"CH{ch}")) or new_device(machine, ch))
                removed = {d["id"] for d in CONFIG.get("devices", [])} - {d["id"] for d in rebuilt}
                for did in removed:
                    STATE.pop(did, None)
                CONFIG["devices"] = rebuilt
                CONFIG["machine_count"] = count
                mirror_networks(CONFIG)
                changed = True
                reset_sessions = True
        if changed:
            save_config(CONFIG)
        if reset_sessions:
            _close_all_sessions()
        return jsonify(
            live_mode=CONFIG.get("live_mode", False),
            use_amp_framing=CONFIG.get("use_amp_framing", True),
            poll_enabled=CONFIG.get("poll_enabled", True),
            poll_interval_ms=CONFIG.get("poll_interval_ms", 1000),
            auto_shutdown=CONFIG.get("auto_shutdown", True),
            machine_count=CONFIG.get("machine_count", 1),
        )


@app.post("/api/devices")
def api_devices():
    """operation=update: change one channel. operation=bulk: the SETTINGS table in one request,
    one validation pass, one file write and at most one session reset (it used to be up to 40
    parallel requests, each rewriting the config and dropping every AMP socket)."""
    data = json_body()
    op = data.get("operation")
    with CONFIG_LOCK:
        if op == "update":
            items = [data]
        elif op == "bulk":
            items = data.get("devices")
            if not isinstance(items, list):
                raise ValueError("devices must be a list")
        else:
            return jsonify(error="Unsupported operation"), 400

        # Validate everything on copies first so a bad row can't leave the config half-saved.
        staged = []
        for item in items:
            if not isinstance(item, dict):
                raise ValueError("each device must be an object")
            d = find_device(item.get("id"))
            if not d:
                return jsonify(error=f"Device not found: {item.get('id')!r}"), 404
            copy = dict(d)
            try:
                ch_changed, ch_reset = apply_device_fields(copy, item)
            except ValueError as exc:
                raise ValueError(f"{d.get('name') or d['id']}: {exc}")
            staged.append((d, copy, ch_changed, ch_reset))

        changed = reset_sessions = False
        for d, copy, ch_changed, ch_reset in staged:
            if ch_changed:
                d.clear()
                d.update(copy)
                changed = True
            reset_sessions |= ch_reset
        if mirror_networks(CONFIG):
            changed = reset_sessions = True
        if changed:
            save_config(CONFIG)
        if reset_sessions:
            _close_all_sessions()
        return jsonify(ok=True, changed=changed, warnings=network_warnings(CONFIG))


@app.get("/")
def index():
    resp = send_from_directory(APP_DIR, "index.html", max_age=0)
    resp.headers["Cache-Control"] = "no-cache"
    return resp


def open_browser_once(url: str = f"http://{HTTP_HOST}:{HTTP_PORT}"):
    global _BROWSER_OPENED
    if _BROWSER_OPENED:
        return
    if os.environ.get("WERKZEUG_RUN_MAIN") not in (None, "true"):
        return
    _BROWSER_OPENED = True
    threading.Timer(0.8, lambda: webbrowser.open(url, new=2)).start()


if __name__ == "__main__":
    from werkzeug.serving import make_server

    logging.getLogger("werkzeug").setLevel(logging.ERROR)
    POLL_THREAD = threading.Thread(target=background_poll_loop, daemon=True, name="amp-poller")
    POLL_THREAD.start()
    threading.Thread(target=client_watchdog_loop, daemon=True, name="amp-ui-watchdog").start()
    threading.Thread(target=tc_detect_loop, daemon=True, name="amp-tc-detect").start()
    SERVER = make_server(HTTP_HOST, HTTP_PORT, app, threaded=True)
    print("Universal GVG AMP Controller starting. LIVE MODE is " + ("ON" if CONFIG.get("live_mode") else "OFF (dry run)") + ".")
    print(f"Open http://{HTTP_HOST}:{HTTP_PORT}   (use EXIT CONTROLLER in the UI, close the tab, or Ctrl+C to exit)")
    open_browser_once(f"http://{HTTP_HOST}:{HTTP_PORT}")
    try:
        SERVER.serve_forever()
    except KeyboardInterrupt:
        print("\nCtrl+C received.")
    finally:
        SHUTDOWN_EVENT.set()
        try:
            SERVER.server_close()
        except OSError:
            pass
        final_cleanup()
