# server.py
import os
import re
import time
import asyncio
from datetime import datetime, timezone
from typing import Optional, Dict, Any

import serial
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
import uvicorn

# ----------------------------- Config ---------------------------------

SERIAL_PORT = os.getenv("SERIAL_PORT", "COM3")  # e.g., COM3 on Windows, /dev/ttyUSB0 on Linux
BAUD_RATE = int(os.getenv("BAUD_RATE", "9600"))
SERIAL_TIMEOUT = float(os.getenv("SERIAL_TIMEOUT", "0.2"))  # seconds

PORT = int(os.getenv("PORT", "4000"))  # Node defaults to http://localhost:5000/last
HOST = os.getenv("HOST", "0.0.0.0")

# Stable detection heuristics
STABLE_DELTA_KG = float(os.getenv("STABLE_DELTA_KG", "0.005"))  # 5 g tolerance
STABLE_MIN_MS = int(os.getenv("STABLE_MIN_MS", "800"))          # hold time
STABLE_MIN_COUNT = int(os.getenv("STABLE_MIN_COUNT", "3"))      # min samples in window

# ----------------------------- App ------------------------------------

app = FastAPI()
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# --------------------------- Shared State -----------------------------

def now_iso():
    return datetime.now(timezone.utc).isoformat()

STATE = {
    "connected": False,
    "last_raw": None,     # dict: { grossKg, stable, at, tagId? }
    "last_stable": None,  # dict: { grossKg, tagId, at }
    "last_updated_at": 0.0,
    "error": None,
}

# A few helpers to detect stability and remember tags
RECENT = []  # list[(t:float, w:float)]
CURRENT_TAG: Optional[str] = None
LAST_STABLE_WEIGHT: Optional[float] = None

# Regex for weight and tag detection (generic, adjust for your device if needed)
RE_WEIGHT = re.compile(r'([+-]?\d+(?:\.\d+)?)\s*(kg|g|t|tons?)?', re.IGNORECASE)
RE_STABLE_TOKEN = re.compile(r'\bS(T|table)?\b', re.IGNORECASE)   # "S", "ST", "Stable"
RE_UNSTABLE_TOKEN = re.compile(r'\bU(N|nstable)?\b', re.IGNORECASE)  # "U", "UN", "Unstable"
RE_TAG = re.compile(r'(?:tag|rfid|id|uid)[:\s#-]*([A-F0-9]{6,}|[0-9]{6,})', re.IGNORECASE)

# ---------------------------- Parser ----------------------------------

def parse_line_for_tag(line: str) -> Optional[str]:
    # 1) Common "TAG: 123ABC..." formats
    m = RE_TAG.search(line)
    if m:
        return m.group(1).strip()

    # 2) Fallback: a clean long token that looks like a tag (hex/decimal, no spaces)
    token = line.strip()
    if (
        8 <= len(token) <= 32 and
        re.fullmatch(r'[A-Fa-f0-9]+', token) and
        'kg' not in token.lower()
    ):
        return token
    return None

def parse_line_for_weight(line: str):
    """
    Returns tuple (weight_kg: Optional[float], stable_hint: Optional[bool])
    """
    # Detect stable/unstable words from the device output
    stable_hint = None
    if RE_STABLE_TOKEN.search(line):
        stable_hint = True
    elif RE_UNSTABLE_TOKEN.search(line):
        stable_hint = False

    m = RE_WEIGHT.search(line)
    if not m:
        return None, stable_hint

    val = float(m.group(1))
    unit = (m.group(2) or "").lower()

    # Normalize to kg
    if unit in ("g",):
        val = val / 1000.0
    elif unit in ("t", "ton", "tons"):
        val = val * 1000.0
    # else assume kg or unspecified -> already kg

    return val, stable_hint

# --------------------------- Updaters ---------------------------------

def update_raw(weight_kg: float, stable_hint: Optional[bool]):
    global STATE

    STATE["connected"] = True
    STATE["last_updated_at"] = time.monotonic()
    raw = {
        "grossKg": round(weight_kg, 3),
        "stable": bool(stable_hint) if stable_hint is not None else False,
        "at": now_iso(),
    }
    if CURRENT_TAG:
        raw["tagId"] = CURRENT_TAG
    STATE["last_raw"] = raw

def consider_stable(weight_kg: float, stable_hint: Optional[bool]):
    """
    Decide whether to set last_stable based on hint or windowed stability.
    """
    global LAST_STABLE_WEIGHT, STATE

    t = time.monotonic()
    # Maintain recent window
    RECENT.append((t, weight_kg))
    # Keep last ~2 seconds
    cutoff = t - max(2.0, STABLE_MIN_MS / 1000.0 * 2)
    while RECENT and RECENT[0][0] < cutoff:
        RECENT.pop(0)

    # If device explicitly says stable -> trust it
    is_stable = (stable_hint is True)

    # Otherwise, infer stability from recent weights
    if stable_hint is None:
        # check last STABLE_MIN_COUNT points within STABLE_MIN_MS and within delta
        window = [(ts, w) for ts, w in RECENT if ts >= t - (STABLE_MIN_MS / 1000.0)]
        if len(window) >= STABLE_MIN_COUNT:
            w_min = min(w for _, w in window)
            w_max = max(w for _, w in window)
            if (w_max - w_min) <= STABLE_DELTA_KG:
                is_stable = True

    # Update last_stable if we got a new stable reading
    if is_stable:
        prev = STATE["last_stable"]
        tag = CURRENT_TAG
        need_update = False
        if prev is None:
            need_update = True
        else:
            if abs(weight_kg - float(prev.get("grossKg", 0))) > STABLE_DELTA_KG:
                need_update = True
            elif (tag or "") != (prev.get("tagId") or ""):
                need_update = True

        if need_update:
            STATE["last_stable"] = {
                "grossKg": round(weight_kg, 3),
                "tagId": tag,
                "at": now_iso(),
            }
            LAST_STABLE_WEIGHT = weight_kg

# ----------------------- Serial Reader Task ---------------------------

async def serial_reader():
    """
    Background task: open serial and read lines forever, with reconnects.
    """
    global STATE, CURRENT_TAG
    ser = None

    while True:
        try:
            if ser is None or not ser.is_open:
                ser = serial.Serial(SERIAL_PORT, BAUD_RATE, timeout=SERIAL_TIMEOUT)
                STATE["connected"] = True
                STATE["error"] = None
                # give device a breath
                await asyncio.sleep(0.1)

            # Read a line without blocking the event loop
            raw_bytes = await asyncio.to_thread(ser.readline)
            if not raw_bytes:
                # no data this cycle, mark disconnected if stale
                if time.monotonic() - STATE["last_updated_at"] > 3.0:
                    STATE["connected"] = False
                await asyncio.sleep(0.01)
                continue

            try:
                line = raw_bytes.decode("utf-8", errors="ignore").strip()
            except Exception:
                line = str(raw_bytes).strip()

            if not line:
                continue

            # Try tag then weight
            tag = parse_line_for_tag(line)
            if tag:
                CURRENT_TAG = tag

            weight, stable_hint = parse_line_for_weight(line)
            if weight is not None:
                update_raw(weight, stable_hint)
                consider_stable(weight, stable_hint)

        except serial.SerialException as e:
            STATE["connected"] = False
            STATE["error"] = f"SerialException: {e}"
            ser = None
            await asyncio.sleep(1.0)
        except Exception as e:
            # Keep going on unexpected errors
            STATE["error"] = f"Error: {e}"
            await asyncio.sleep(0.1)

# ----------------------------- Routes ---------------------------------

@app.get("/last")
async def get_last() -> Dict[str, Any]:
    # Auto-mark disconnected if no updates recently
    connected = STATE["connected"] and (time.monotonic() - STATE["last_updated_at"] < 3.0)
    return {
        "connected": bool(connected),
        "lastRaw": STATE["last_raw"],
        "lastStable": STATE["last_stable"],
        "error": STATE["error"],
    }

@app.get("/health")
async def health():
    return {"ok": True}

# Optional: quick simulator endpoints (useful for testing without hardware)
@app.post("/simulate/stable")
async def simulate_stable(grossKg: float, tagId: Optional[str] = None):
    global CURRENT_TAG
    CURRENT_TAG = tagId or CURRENT_TAG
    STATE["last_stable"] = {
        "grossKg": round(float(grossKg), 3),
        "tagId": CURRENT_TAG,
        "at": now_iso(),
    }
    STATE["last_raw"] = {
        "grossKg": round(float(grossKg), 3),
        "stable": True,
        "at": now_iso(),
        **({"tagId": CURRENT_TAG} if CURRENT_TAG else {}),
    }
    STATE["connected"] = True
    STATE["last_updated_at"] = time.monotonic()
    return {"ok": True, "last": await get_last()}

@app.on_event("startup")
async def on_startup():
    asyncio.create_task(serial_reader())

if __name__ == "__main__":
    uvicorn.run("server:app", host=HOST, port=PORT, reload=True)