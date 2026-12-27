# -*- coding: utf-8 -*-
"""
₿ BTC 지표 콘솔 (v2) — Flask 백엔드

- 피클 미니앱 표준 구조: index.html + app.py, 모든 API는 /api/ 아래.
- Python 표준 라이브러리 + flask / requests 만 사용.
- GET /api/load : 앱 시작 시 window.initialData 로 들어가는 안정적인 초기 데이터(SQLite 캐시의 마지막 번들).
- GET /api/live : 실시간 갱신(소스별 TTL·강제 간격 준수). 페이지 로드 직후 / visibilitychange / 새로고침 버튼에서 호출.
- 외부 호출은 모두 서버(app.py)에서만 한다(페이지는 외부로 직접 fetch 하지 않음).
- 응답 크기는 192KB 이하로 유지한다(차트 캔들 포함, 검증 스크립트로 확인).

데이터 원칙
- 실제로 응답을 확인한 무료·무키 API만 "실시간(live)"으로 표시한다.
- 호출 실패 시: 직전 캐시 → 없으면 원본 스냅샷(2026-12-24 21:10 KST 기준, 기준일 명시) → 그래도 없으면 "미확인".
- 값을 지어내지 않는다.
"""
from __future__ import annotations

import csv
import io
import json
import math
import os
import sqlite3
import time
import traceback
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone, timedelta

import requests
from flask import Flask, Response, jsonify, send_from_directory

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.environ.get("DATA_DIR") or os.getcwd()
DB_PATH = os.path.join(DATA_DIR, "btc_signal_cache.sqlite3")

KST = timezone(timedelta(hours=9))
UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0 Safari/537.36"
)

app = Flask(__name__)

# ───────────────────────────── 공통 상수 ─────────────────────────────

APP_TITLE = "₿ BTC 지표 콘솔"
DISCLAIMER_TOP = "참고용 지표 · 리스크 관리 대시보드 — 매매 권유가 아닙니다."
DISCLAIMER_BOTTOM = (
    "이 화면은 참고용 지표 정리·리스크 관리 대시보드이며 매매 권유가 아닙니다. "
    "투자 판단과 책임은 본인에게 있습니다."
)
RISK_LOSS_LIMIT_PCT = 1.0   # 1회 허용 손실률(%)
RISK_MAX_WEIGHT_PCT = 15.0  # ATR 참고 비중 상한(%)

# 원본 스냅샷(2026-12-24 21:10 KST 촬영, 스레드 첨부 8장) — 실패 시 폴백 및 기준 표기용
SNAPSHOT_AT = "2026-12-24 21:10 KST"
SNAPSHOT_DATE = "2026-12-24"
SNAP = {
    "vix": {"value": 15.61, "pct": -0.45},
    "dxy": {"value": 106.23, "pct": -0.13},
    "us10y": {"value": 5.028},
    "indexEnv": 39,
    "indices": {
        "kospi": {"value": 5246.43, "pct": 0.44},
        "kosdaq": {"value": 737.23, "pct": -0.45},
        "nasdaq": {"value": 25028.96, "pct": 1.14},
        "sp500": {"value": 7378.44, "pct": 0.82},
    },
    "btc": {
        "usd": 48817, "pct": 2.48, "krw": 65166000, "fx": 1335,
        "realizedLth": 42838, "realized": 46563, "ma200w": 69070, "ma200wHi": 73214,
    },
    "cnn": {"value": 49, "state": "중립", "date": "12-24"},
}

NASDAQ_FG_SNAPSHOT = {
    "value": 62,
    "state": "탐욕",
    "asOf": "2026-12-23",
    "compare": [
        {"label": "전일", "value": 56},
        {"label": "1주", "value": 21},
        {"label": "1개월", "value": 14},
        {"label": "1년", "value": 84},
    ],
    "axes": [
        {"name": "지수 모멘텀", "value": 36},
        {"name": "하락 변동성", "value": 100},
        {"name": "RSI", "value": 66},
        {"name": "52주 고점", "value": 38},
        {"name": "단기 추세", "value": 84},
        {"name": "장기 추세", "value": 46},
    ],
    "stats": {"min": 2, "avg": 26.9, "max": 65},
    "rangeText": "11-11 → 12-23 · 30일",
    "source": "나스닥 종합 일봉 + Cboe VXN 6축 산출(원본 스냅샷 값)",
}


def src(kind: str, label: str, as_of: str | None = None) -> dict:
    return {"kind": kind, "label": label, "asOf": as_of}


SRC_SNAPSHOT = src("snapshot", "원본 스냅샷", SNAPSHOT_AT)
SRC_UNKNOWN = src("unknown", "미확인", None)


# ───────────────────────────── SQLite 캐시 ─────────────────────────────

def _connect() -> sqlite3.Connection:
    os.makedirs(DATA_DIR, exist_ok=True)
    con = sqlite3.connect(DB_PATH, timeout=6.0)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA busy_timeout=5000")
    con.execute(
        "CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at REAL NOT NULL)"
    )
    return con


def cache_get(key: str):
    try:
        con = _connect()
        row = con.execute("SELECT value, updated_at FROM kv WHERE key=?", (key,)).fetchone()
        con.close()
        if not row:
            return None
        return {"value": json.loads(row[0]), "updated_at": float(row[1])}
    except Exception:
        return None


def cache_set(key: str, value) -> None:
    try:
        con = _connect()
        payload = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
        con.execute(
            "INSERT INTO kv(key,value,updated_at) VALUES(?,?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
            (key, payload, time.time()),
        )
        con.commit()
        con.close()
    except Exception as exc:  # 캐시 실패가 응답을 막지는 않는다
        print("[cache_set]", key, exc)


# ───────────────────────────── 시간·숫자 도우미 ─────────────────────────────

def now_kst() -> datetime:
    return datetime.now(KST)


def kst_str(dt: datetime | None = None, fmt: str = "%Y-%m-%d %H:%M") -> str:
    dt = dt or now_kst()
    return dt.astimezone(KST).strftime(fmt)


def epoch_kst(ts: float, fmt: str = "%Y-%m-%d %H:%M") -> str:
    return datetime.fromtimestamp(ts, KST).strftime(fmt)


def iso_to_kst(raw: str | None, fmt: str = "%Y-%m-%d %H:%M KST") -> str | None:
    if not raw:
        return None
    try:
        return datetime.fromisoformat(raw.replace("Z", "+00:00")).astimezone(KST).strftime(fmt)
    except Exception:
        return None


def js_round(x):
    if x is None:
        return None
    return int(math.floor(x + 0.5)) if x >= 0 else -int(math.floor(-x + 0.5))


def clamp(v, lo, hi):
    return max(lo, min(hi, v))


def map_range(x, lo, hi):
    if hi == lo:
        return 50.0
    return clamp(((x - lo) / (hi - lo)) * 100.0, 0.0, 100.0)


def mean(values):
    if not values:
        return None
    return sum(values) / len(values)


def fmt_krw(v, digits: int | None = None):
    if v is None or not isinstance(v, (int, float)) or not math.isfinite(v):
        return "미확인"
    sign = "−" if v < 0 else ""
    a = abs(v)
    if digits is None:
        digits = 0 if a >= 1000 else (1 if a >= 100 else 2)
    return f"{sign}₩{a:,.{digits}f}"


def fmt_krw_compact(v):
    if v is None or not isinstance(v, (int, float)) or not math.isfinite(v):
        return "미확인"
    a = abs(v)
    sign = "−" if v < 0 else ""
    if a >= 1e8:
        q = a / 1e8
        return f"{sign}{q:,.{2 if q < 100 else 0}f}억"
    if a >= 1e4:
        q = a / 1e4
        return f"{sign}{q:,.{1 if q < 100 else 0}f}만"
    return f"{sign}{a:,.0f}"


def fmt_usd(v):
    if v is None or not isinstance(v, (int, float)) or not math.isfinite(v):
        return "미확인"
    sign = "−" if v < 0 else ""
    a = abs(v)
    digits = 0 if a >= 1000 else 2
    return f"{sign}${a:,.{digits}f}"


def fmt_pct(v, digits: int = 2):
    if v is None or not isinstance(v, (int, float)) or not math.isfinite(v):
        return "미확인"
    sign = "+" if v > 0 else ("−" if v < 0 else "")
    return f"{sign}{abs(v):,.{digits}f}%"


def fmt_rr(rr):
    if rr is None or not isinstance(rr, (int, float)) or not math.isfinite(rr):
        return "미확인"
    digits = 2 if abs(rr) < 1 else 1
    return f"1:{rr:,.{digits}f}"


def pct_of(value, base):
    if value is None or base in (None, 0):
        return None
    return (value / base - 1.0) * 100.0


# ───────────────────────────── 지표 계산 (v1 엔진 이식) ─────────────────────────────

class C:
    """캔들: [t, o, h, l, c, v]"""
    __slots__ = ("t", "o", "h", "l", "c", "v")

    def __init__(self, arr):
        self.t, self.o, self.h, self.l, self.c, self.v = arr


def to_candles(rows):
    return [C(a) for a in rows] if rows else []


def sma_at(values, index, n):
    if index < n - 1 or index >= len(values):
        return None
    return sum(values[index - n + 1:index + 1]) / n


def stdev_at(values, index, n, m=None):
    if index < n - 1:
        return None
    if m is None:
        m = sma_at(values, index, n)
    if m is None:
        return None
    s = sum((values[i] - m) ** 2 for i in range(index - n + 1, index + 1))
    return math.sqrt(s / n)


def bollinger_at(values, index, n=20, k=2.0):
    mid = sma_at(values, index, n)
    sd = stdev_at(values, index, n, mid)
    if mid is None or sd is None:
        return None
    upper = mid + k * sd
    lower = mid - k * sd
    c = values[index]
    denom = upper - lower
    percent_b = 50.0 if denom == 0 else ((c - lower) / denom) * 100.0
    return {
        "mid": mid, "upper": upper, "lower": lower,
        "lower25": mid - 2.5 * sd, "upper25": mid + 2.5 * sd,
        "percentB": percent_b, "widthPct": (denom / mid) * 100.0 if mid else None,
    }


def rsi_series(values, n=14):
    out = [None] * len(values)
    if len(values) <= n:
        return out
    gain = loss = 0.0
    for i in range(1, n + 1):
        d = values[i] - values[i - 1]
        if d >= 0:
            gain += d
        else:
            loss -= d
    avg_gain = gain / n
    avg_loss = loss / n
    out[n] = 100.0 if avg_loss == 0 else 100.0 - 100.0 / (1.0 + avg_gain / avg_loss)
    for i in range(n + 1, len(values)):
        d = values[i] - values[i - 1]
        avg_gain = (avg_gain * (n - 1) + max(d, 0.0)) / n
        avg_loss = (avg_loss * (n - 1) + max(-d, 0.0)) / n
        out[i] = 100.0 if avg_loss == 0 else 100.0 - 100.0 / (1.0 + avg_gain / avg_loss)
    return out


def stoch_k_at(candles, index, n=14):
    if index < n - 1:
        return None
    hh = -math.inf
    ll = math.inf
    for i in range(index - n + 1, index + 1):
        hh = max(hh, candles[i].h)
        ll = min(ll, candles[i].l)
    if hh == ll:
        return 50.0
    return ((candles[index].c - ll) / (hh - ll)) * 100.0


def cci_at(candles, index, n=20):
    if index < n - 1:
        return None
    tp = [(candles[i].h + candles[i].l + candles[i].c) / 3.0 for i in range(index - n + 1, index + 1)]
    m = sum(tp) / n
    md = sum(abs(x - m) for x in tp) / n
    if md == 0:
        return 0.0
    return (tp[-1] - m) / (0.015 * md)


def _tr_at(candles, i):
    if i == 0:
        return candles[0].h - candles[0].l
    prev = candles[i - 1].c
    return max(candles[i].h - candles[i].l, abs(candles[i].h - prev), abs(candles[i].l - prev))


def atr_at(candles, index, n=14):
    if index < n:
        return None
    atr = sum(_tr_at(candles, i) for i in range(1, n + 1)) / n
    for i in range(n + 1, index + 1):
        atr = (atr * (n - 1) + _tr_at(candles, i)) / n
    return atr


def high_of_prev(candles, n):
    ln = len(candles)
    if ln < 2:
        return None
    end = ln - 2
    start = max(0, end - n + 1)
    return max(candles[i].h for i in range(start, end + 1))


def low_of_last(candles, n):
    ln = len(candles)
    if ln == 0:
        return None
    return min(c.l for c in candles[max(0, ln - n):])


def high_of_last(candles, n):
    ln = len(candles)
    if ln == 0:
        return None
    return max(c.h for c in candles[max(0, ln - n):])


def compute_technicals(candles):
    n = len(candles)
    if n < 30:
        return None
    closes = [c.c for c in candles]
    last = n - 1
    price = closes[last]
    rsi = rsi_series(closes, 14)[last]
    atr = atr_at(candles, last, 14)
    box_top = high_of_prev(candles, 20)
    swing_high = high_of_prev(candles, 10)
    low20 = low_of_last(candles, 20)
    high20 = high_of_last(candles, 20)
    avg60 = sma_at(closes, last, 60)
    vol_ratio = None
    if n >= 23:
        done = n - 2
        avg = sum(candles[i].v for i in range(done - 20, done)) / 20.0
        if avg > 0:
            vol_ratio = candles[done].v / avg
    bb = bollinger_at(closes, last, 20, 2)
    return {
        "price": price,
        "ma5": sma_at(closes, last, 5),
        "ma20": sma_at(closes, last, 20),
        "ma60": avg60,
        "ma100": sma_at(closes, last, 100),
        "bb": bb,
        "rsi14": rsi,
        "stochK": stoch_k_at(candles, last, 14),
        "cci": cci_at(candles, last, 20),
        "atr14": atr,
        "atrPct": (atr / price) * 100.0 if (atr is not None and price > 0) else None,
        "boxTop": box_top,
        "swingHigh": swing_high,
        "low20": low20,
        "high20": high20,
        "rebound20Pct": ((price - low20) / low20) * 100.0 if (low20 and low20 > 0) else None,
        "avg60": avg60,
        "volRatio": vol_ratio,
        "pricePos20": ((price - low20) / (high20 - low20)) * 100.0 if (low20 is not None and high20 is not None and high20 > low20) else None,
        "lastDate": candles[last].t[:10],
        "lastBarTime": candles[last].t,
    }


def compute_weekly(weekly, price):
    empty = {
        "ma20w": None, "ma20wSlopePct": None, "ma200w": None, "diffPct": None,
        "above": None, "rsi": None, "ret4w": None, "trendCount": None, "trendTotal": 4,
    }
    if not weekly or len(weekly) < 25 or price is None:
        return empty
    closes = [c.c for c in weekly]
    last = len(weekly) - 1
    ma20w = sma_at(closes, last, 20)
    ma20w_prev = sma_at(closes, last - 5, 20)
    ma200w = sma_at(closes, last, 200) if len(weekly) >= 200 else None
    rsi = rsi_series(closes, 14)[last]
    ret4w = (closes[last] / closes[last - 4] - 1.0) * 100.0 if closes[last - 4] else None
    slope_pct = (ma20w / ma20w_prev - 1.0) * 100.0 if (ma20w and ma20w_prev) else None
    trend_count = None
    if ma20w is not None and slope_pct is not None and rsi is not None and ret4w is not None:
        trend_count = sum([price > ma20w, slope_pct > 0, rsi >= 50, ret4w > 0])
    return {
        "ma20w": ma20w, "ma20wSlopePct": slope_pct, "ma200w": ma200w,
        "diffPct": pct_of(price, ma20w), "above": (price > ma20w) if ma20w is not None else None,
        "rsi": rsi, "ret4w": ret4w, "trendCount": trend_count, "trendTotal": 4,
    }


# ───────────────────────────── 외부 소스 ─────────────────────────────

def http_get(url, timeout=3.0, headers=None):
    h = {"User-Agent": UA, "Accept": "application/json, text/csv, */*"}
    if headers:
        h.update(headers)
    r = requests.get(url, headers=h, timeout=timeout)
    r.raise_for_status()
    return r


# 1) Upbit ───────────────────────────────────────────────────────────
UPBIT = "https://api.upbit.com/v1"


def _map_candle(raw):
    kst = raw["candle_date_time_kst"]
    t = kst[:10] if len(kst) <= 13 else kst[:16].replace("T", " ")
    return [
        t,
        int(round(float(raw["opening_price"]))),
        int(round(float(raw["high_price"]))),
        int(round(float(raw["low_price"]))),
        int(round(float(raw["trade_price"]))),
        round(float(raw["candle_acc_trade_volume"]), 2),
    ]


def fetch_upbit_ticker():
    r = http_get(f"{UPBIT}/ticker?markets=KRW-BTC", timeout=3.0)
    data = r.json()
    if not isinstance(data, list) or not data:
        raise ValueError("빈 응답")
    d = data[0]
    return {
        "price": d["trade_price"],
        "change": d["signed_change_price"],
        "changePct": d["signed_change_rate"] * 100.0,
        "prevClose": d["prev_closing_price"],
        "open": d["opening_price"],
        "high": d["high_price"],
        "low": d["low_price"],
        "vol24h": d["acc_trade_volume_24h"],
        "val24h": d["acc_trade_price_24h"],
        "high52w": d.get("highest_52_week_price"),
        "high52wDate": d.get("highest_52_week_date"),
        "low52w": d.get("lowest_52_week_price"),
        "low52wDate": d.get("lowest_52_week_date"),
        "tradeAt": f"{d['trade_date_kst'][:4]}-{d['trade_date_kst'][4:6]}-{d['trade_date_kst'][6:8]} "
                   f"{d['trade_time_kst'][:2]}:{d['trade_time_kst'][2:4]}:{d['trade_time_kst'][4:6]} KST",
    }


def _upbit_page(path, count, to=None):
    q = f"market=KRW-BTC&count={count}" + (f"&to={to}" if to else "")
    r = http_get(f"{UPBIT}{path}?{q}", timeout=3.2)
    data = r.json()
    if not isinstance(data, list) or not data:
        raise ValueError("빈 응답")
    return data


def fetch_upbit_daily():
    """일봉 730개(200+200+200+130). Upbit는 최신→과거 순으로 준다."""
    pages = []
    to = None
    for count in (200, 200, 200, 130):
        p = _upbit_page("/candles/days", count, to)
        pages.append(p)
        oldest = p[-1]
        to = oldest["candle_date_time_utc"]
        time.sleep(0.16)
    allc = [c for p in pages for c in p]
    seen = set()
    asc = []
    for raw in reversed(allc):
        m = _map_candle(raw)
        if m[0] in seen:
            continue
        seen.add(m[0])
        asc.append(m)
    return {"t": asc}


def _upbit_series(path, count):
    data = _upbit_page(path, count)
    asc = [_map_candle(r) for r in reversed(data)]
    seen = set()
    out = []
    for m in asc:
        if m[0] in seen:
            continue
        seen.add(m[0])
        out.append(m)
    return {"t": out}


def fetch_upbit_weekly():
    return _upbit_series("/candles/weeks", 200)


def fetch_upbit_monthly():
    return _upbit_series("/candles/months", 60)


def fetch_upbit_60m():
    return _upbit_series("/candles/minutes/60", 200)


# 2) CoinGecko ───────────────────────────────────────────────────────
def fetch_cg_price():
    url = (
        "https://api.coingecko.com/api/v3/simple/price?ids=bitcoin&vs_currencies=usd,krw"
        "&include_24hr_change=true&include_last_updated_at=true"
    )
    d = http_get(url, timeout=3.0).json().get("bitcoin") or {}
    if not isinstance(d.get("usd"), (int, float)):
        raise ValueError("응답 형식 오류")
    return {
        "usd": d["usd"],
        "usdChangePct": d.get("usd_24h_change"),
        "krw": d.get("krw"),
        "krwChangePct": d.get("krw_24h_change"),
        "lastUpdatedAt": d.get("last_updated_at"),
    }


def fetch_cg_markets():
    url = (
        "https://api.coingecko.com/api/v3/coins/markets?vs_currency=usd&ids=bitcoin"
        "&price_change_percentage=24h"
    )
    arr = http_get(url, timeout=3.0).json()
    if not isinstance(arr, list) or not arr:
        raise ValueError("빈 응답")
    d = arr[0]
    return {
        "price": d.get("current_price"),
        "mcap": d.get("market_cap"),
        "vol24hUsd": d.get("total_volume"),
        "high24h": d.get("high_24h"),
        "low24h": d.get("low_24h"),
        "ath": d.get("ath"),
        "athChangePct": d.get("ath_change_percentage"),
        "changePct": d.get("price_change_percentage_24h"),
        "lastUpdated": d.get("last_updated"),
    }


def fetch_cg_global():
    d = http_get("https://api.coingecko.com/api/v3/global", timeout=3.0).json().get("data") or {}
    mcap = d.get("total_market_cap") or {}
    dom = d.get("market_cap_percentage") or {}
    if "btc" not in dom:
        raise ValueError("도미넌스 필드 없음")
    return {
        "btcDominance": dom.get("btc"),
        "totalMcapUsd": mcap.get("usd"),
        "totalMcapChangePct": d.get("market_cap_change_percentage_24h_usd"),
        "updatedAt": d.get("updated_at"),
    }


# 2-b) CoinPaprika — CoinGecko 무료 호출 한도(429) 대비 폴백
def fetch_paprika():
    q = http_get("https://api.coinpaprika.com/v1/tickers/btc-bitcoin?quotes=USD", timeout=3.0).json()
    usd = (q.get("quotes") or {}).get("USD") or {}
    if not isinstance(usd.get("price"), (int, float)):
        raise ValueError("Paprika 가격 없음")
    g = http_get("https://api.coinpaprika.com/v1/global", timeout=3.0).json()
    last = q.get("last_updated")
    try:
        ts = datetime.fromisoformat(last.replace("Z", "+00:00")).timestamp() if last else time.time()
    except Exception:
        ts = time.time()
    return {
        "price": usd.get("price"),
        "changePct": usd.get("percent_change_24h"),
        "mcap": usd.get("market_cap"),
        "vol24hUsd": usd.get("volume_24h"),
        "ath": usd.get("ath_price"),
        "athChangePct": usd.get("percent_from_price_ath"),
        "dominance": g.get("bitcoin_dominance_percentage"),
        "totalMcapUsd": g.get("market_cap_usd"),
        "totalMcapChangePct": g.get("market_cap_change_24h"),
        "updatedAt": ts,
    }


# 3) Alternative.me 공포탐욕 ──────────────────────────────────────────
FNG_KO = {
    "Extreme Fear": "극단공포", "Fear": "공포", "Neutral": "중립",
    "Greed": "탐욕", "Extreme Greed": "극단탐욕",
}


def fetch_fng():
    r = http_get("https://api.alternative.me/fng/?limit=366&format=json", timeout=3.5)
    rows = (r.json() or {}).get("data") or []
    if not rows:
        raise ValueError("응답 비어 있음")
    pts = []
    for row in rows:
        ts = int(row["timestamp"])
        date = datetime.fromtimestamp(ts, KST).strftime("%Y-%m-%d")
        pts.append([date, int(row["value"]), FNG_KO.get(row.get("value_classification", ""), row.get("value_classification", ""))])
    return {"points": pts}  # 최신 → 과거


# 4) Frankfurter (ECB 환율) ──────────────────────────────────────────
DXY_CONST = 50.14348112


def _dxy_from_rates(r):
    try:
        eurusd = 1.0 / r["EUR"]
        gbpusd = 1.0 / r["GBP"]
        return (
            DXY_CONST
            * eurusd ** -0.576
            * r["JPY"] ** 0.136
            * gbpusd ** -0.119
            * r["CAD"] ** 0.091
            * r["SEK"] ** 0.042
            * r["CHF"] ** 0.036
        )
    except Exception:
        return None


def fetch_fx_ecb():
    end = now_kst().date()
    start = end - timedelta(days=16)
    url = (
        f"https://api.frankfurter.dev/v1/{start.isoformat()}..{end.isoformat()}"
        "?base=USD&symbols=EUR,JPY,GBP,CAD,SEK,CHF,KRW"
    )
    data = http_get(url, timeout=3.0).json()
    rates = data.get("rates") or {}
    dates = sorted(rates.keys())
    if not dates:
        raise ValueError("환율 응답 비어 있음")
    last = dates[-1]
    prev = dates[-2] if len(dates) > 1 else None
    dxy = _dxy_from_rates(rates[last])
    if dxy is None:
        raise ValueError("환율 항목 부족")
    return {
        "date": last, "prevDate": prev,
        "dxy": dxy, "dxyPrev": _dxy_from_rates(rates[prev]) if prev else None,
        "usdkrw": rates[last].get("KRW"), "usdkrwPrev": rates[prev].get("KRW") if prev else None,
    }


# 5) Yahoo Finance 차트(무키) ────────────────────────────────────────
YAHOO_SYMBOLS = {
    "vix": ("^VIX", "1mo"),
    "tnx": ("^TNX", "1mo"),
    "spx": ("^GSPC", "1y"),
    "nasdaq": ("^IXIC", "1mo"),
    "dow": ("^DJI", "1mo"),
    "kospi": ("^KS11", "1mo"),
    "kosdaq": ("^KQ11", "1mo"),
    "gold": ("GC=F", "1mo"),
    "dxy": ("DX-Y.NYB", "1mo"),
    "usdkrw": ("KRW=X", "1mo"),
}


def _yahoo_chart(symbol, range_, interval="1d"):
    from urllib.parse import quote
    url = (
        f"https://query1.finance.yahoo.com/v8/finance/chart/{quote(symbol, safe='')}"
        f"?range={range_}&interval={interval}"
    )
    r = http_get(url, timeout=3.0)
    res = (r.json().get("chart") or {}).get("result")
    if not res:
        raise ValueError("Yahoo 결과 없음")
    res0 = res[0]
    meta = res0.get("meta") or {}
    ts = res0.get("timestamp") or []
    q = ((res0.get("indicators") or {}).get("quote") or [{}])[0]
    closes = q.get("close") or []
    vols = q.get("volume") or []
    rows = []
    for i, t in enumerate(ts):
        c = closes[i] if i < len(closes) else None
        if c is None:
            continue
        d = datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%d")
        v = vols[i] if i < len(vols) else None
        rows.append((d, float(c), float(v) if v is not None else None))
    if not rows:
        raise ValueError("Yahoo 시계열 없음")
    price = meta.get("regularMarketPrice")
    if price is None:
        price = rows[-1][1]
    return {"meta": meta, "rows": rows, "price": float(price)}


def fetch_yahoo():
    symbols = {}
    errors = []
    raw = {}

    def one(key):
        sym, rng = YAHOO_SYMBOLS[key]
        return key, _yahoo_chart(sym, rng)

    with ThreadPoolExecutor(max_workers=10) as ex:
        futs = {ex.submit(one, k): k for k in YAHOO_SYMBOLS}
        for fut in as_completed(futs):
            k = futs[fut]
            try:
                _, data = fut.result()
                raw[k] = data
            except Exception as exc:
                errors.append(f"{YAHOO_SYMBOLS[k][0]}: {type(exc).__name__}")

    for k, data in raw.items():
        rows = data["rows"]
        price = data["price"]
        prev = rows[-2][1] if len(rows) >= 2 else None
        ts = data["meta"].get("regularMarketTime")
        symbols[k] = {
            "price": price,
            "prevClose": prev,
            "changePct": pct_of(price, prev),
            "date": rows[-1][0],
            "time": epoch_kst(ts, "%Y-%m-%d %H:%M") if ts else None,
            "ok": True,
        }
    if not symbols:
        raise RuntimeError("Yahoo 전 심볼 실패: " + "; ".join(errors[:3]))

    spx = raw.get("spx")
    vix = raw.get("vix")
    return {
        "symbols": symbols,
        "errors": errors,
        "spx": {
            "dates": [r[0] for r in spx["rows"]],
            "closes": [round(r[1], 2) for r in spx["rows"]],
            "vols": [r[2] for r in spx["rows"]],
        } if spx else None,
        "vixHist": {
            "dates": [r[0] for r in vix["rows"]],
            "closes": [round(r[1], 2) for r in vix["rows"]],
        } if vix else None,
    }


# 6) 미 재무부 일일 고시 금리(10년) ──────────────────────────────────
def fetch_treasury():
    year = now_kst().year
    url = (
        "https://home.treasury.gov/resource-center/data-chart-center/interest-rates/"
        f"daily-treasury-rates.csv/{year}/all?type=daily_treasury_yield_curve"
        f"&field_tdr_date_value={year}&page&_format=csv"
    )
    text = http_get(url, timeout=4.0).text
    rows = list(csv.reader(io.StringIO(text)))
    if len(rows) < 2:
        raise ValueError("CSV 비어 있음")
    header = [h.strip() for h in rows[0]]
    try:
        idx = header.index("10 Yr")
    except ValueError:
        raise ValueError("10 Yr 컬럼 없음")
    latest = rows[1]
    mm, dd, yyyy = latest[0].split("/")
    return {"date": f"{yyyy}-{mm}-{dd}", "y10": float(latest[idx])}


# 7) CNN Fear & Greed ────────────────────────────────────────────────
CNN_COMPONENTS = [
    ("market_momentum_sp500", "S&P 모멘텀"),
    ("stock_price_strength", "주가 강도"),
    ("stock_price_breadth", "시장 폭"),
    ("put_call_options", "풋/콜 옵션"),
    ("market_volatility_vix", "VIX 변동성"),
    ("junk_bond_demand", "정크본드 수요"),
    ("safe_haven_demand", "안전자산 수요"),
]


def fetch_cnn():
    r = http_get(
        "https://production.dataviz.cnn.io/index/fearandgreed/graphdata",
        timeout=4.0,
        headers={"Accept": "application/json", "Referer": "https://edition.cnn.com/", "Origin": "https://edition.cnn.com"},
    )
    d = r.json()
    fg = d.get("fear_and_greed") or {}
    if "score" not in fg:
        raise ValueError("fear_and_greed 없음")
    comps = []
    for key, name in CNN_COMPONENTS:
        c = d.get(key) or {}
        if "score" in c:
            comps.append({"name": name, "value": round(float(c["score"]), 1)})
    hist = ((d.get("fear_and_greed_historical") or {}).get("data") or [])[-45:]
    return {
        "score": float(fg["score"]),
        "rating": fg.get("rating"),
        "timestamp": fg.get("timestamp"),
        "prevClose": fg.get("previous_close"),
        "prevWeek": fg.get("previous_1_week"),
        "prevMonth": fg.get("previous_1_month"),
        "prevYear": fg.get("previous_1_year"),
        "components": comps,
        "hist": [[epoch_kst(x["x"] / 1000.0, "%Y-%m-%d"), round(float(x["y"]), 1)] for x in hist if x.get("x") and x.get("y") is not None],
    }


# 8) OKX 파생(펀딩비·미결제약정·롱숏) ───────────────────────────────
def fetch_okx_funding():
    d = http_get("https://www.okx.com/api/v5/public/funding-rate?instId=BTC-USDT-SWAP", timeout=3.0).json()
    row = (d.get("data") or [None])[0]
    if not row:
        raise ValueError("OKX 펀딩 응답 없음")
    return {
        "rate": float(row["fundingRate"]),
        "nextTime": int(row["fundingTime"]) / 1000.0,
        "nextRate": float(row.get("nextFundingRate") or 0) if row.get("nextFundingRate") else None,
    }


def fetch_okx_oi():
    d = http_get("https://www.okx.com/api/v5/public/open-interest?instType=SWAP&instId=BTC-USDT-SWAP", timeout=3.0).json()
    row = (d.get("data") or [None])[0]
    if not row:
        raise ValueError("OKX OI 응답 없음")
    return {"oiCcy": float(row["oiCcy"]), "oiUsd": float(row["oiUsd"]), "ts": int(row["ts"]) / 1000.0}


def fetch_okx_ls():
    d = http_get(
        "https://www.okx.com/api/v5/rubik/stat/contracts/long-short-account-ratio?ccy=BTC&period=1D", timeout=3.0
    ).json()
    rows = d.get("data") or []
    if not rows:
        raise ValueError("OKX 롱숏 응답 없음")
    latest = rows[0]
    prev = rows[1] if len(rows) > 1 else None
    return {
        "ratio": float(latest[1]),
        "prevRatio": float(prev[1]) if prev else None,
        "ts": int(latest[0]) / 1000.0,
    }


# 9) mempool.space (BTC 네트워크) ──────────────────────────────────
def fetch_mempool():
    out = {}
    with ThreadPoolExecutor(max_workers=3) as ex:
        f_fee = ex.submit(lambda: http_get("https://mempool.space/api/v1/fees/recommended", timeout=3.0).json())
        f_h = ex.submit(lambda: int(http_get("https://mempool.space/api/blocks/tip/height", timeout=3.0).text.strip()))
        f_d = ex.submit(lambda: http_get("https://mempool.space/api/v1/difficulty-adjustment", timeout=3.0).json())
        try:
            fee = f_fee.result()
            out["fees"] = {k: fee.get(k) for k in ("fastestFee", "halfHourFee", "hourFee", "economyFee")}
        except Exception:
            out["fees"] = None
        try:
            out["height"] = f_h.result()
        except Exception:
            out["height"] = None
        try:
            dd = f_d.result()
            out["difficulty"] = {
                "progressPct": dd.get("progressPercent"),
                "changePct": dd.get("difficultyChange"),
                "remainingBlocks": dd.get("remainingBlocks"),
                "estimatedRetarget": dd.get("estimatedRetargetDate"),
                "previousRetarget": dd.get("previousRetarget"),
            }
        except Exception:
            out["difficulty"] = None
    if out.get("fees") is None and out.get("height") is None and out.get("difficulty") is None:
        raise RuntimeError("mempool.space 전 항목 실패")
    return out


# ───────────────────────────── 소스 목록 (TTL, 최소 강제 간격, fetcher) ─────────────────────────────
# key, ttl(초), min_force_gap(초), fetcher
SOURCES = [
    ("upbit_ticker", 5, 2, fetch_upbit_ticker),
    ("upbit_daily", 120, 20, fetch_upbit_daily),
    ("upbit_weekly", 300, 60, fetch_upbit_weekly),
    ("upbit_monthly", 600, 120, fetch_upbit_monthly),
    ("upbit_60m", 120, 20, fetch_upbit_60m),
    ("cg_price", 90, 20, fetch_cg_price),
    ("cg_markets", 600, 120, fetch_cg_markets),
    ("cg_global", 900, 180, fetch_cg_global),
    ("paprika", 90, 20, fetch_paprika),
    ("fng", 1800, 300, fetch_fng),
    ("fx_ecb", 6 * 3600, 600, fetch_fx_ecb),
    ("yahoo", 60, 15, fetch_yahoo),
    ("treasury", 6 * 3600, 1800, fetch_treasury),
    ("cnn", 1800, 300, fetch_cnn),
    ("okx_funding", 60, 10, fetch_okx_funding),
    ("okx_oi", 120, 20, fetch_okx_oi),
    ("okx_ls", 600, 120, fetch_okx_ls),
    ("mempool", 120, 30, fetch_mempool),
]


def _get_source(key, ttl, gap, fetcher, force, cached_map):
    now = time.time()
    c = cached_map.get(key)
    if c and (now - c["updated_at"]) < ttl:
        return key, c["value"], {"ok": True, "stale": False, "from_cache": True, "at": c["updated_at"]}
    if c and force and (now - c["updated_at"]) < gap:
        return key, c["value"], {"ok": True, "stale": False, "from_cache": True, "at": c["updated_at"]}
    try:
        val = fetcher()
        cache_set(key, val)
        return key, val, {"ok": True, "stale": False, "from_cache": False, "at": time.time()}
    except Exception as exc:
        if c:
            return key, c["value"], {
                "ok": False, "stale": True, "from_cache": True, "at": c["updated_at"],
                "error": f"{type(exc).__name__}: {str(exc)[:70]}",
            }
        return key, None, {"ok": False, "stale": False, "from_cache": False, "at": None,
                           "error": f"{type(exc).__name__}: {str(exc)[:70]}"}


def refresh_sources(force=False):
    cached_map = {}
    keys = [s[0] for s in SOURCES]
    try:
        con = _connect()
        rows = con.execute(
            "SELECT key, value, updated_at FROM kv WHERE key IN (%s)" % ",".join("?" for _ in keys), keys
        ).fetchall()
        con.close()
        for k, v, u in rows:
            try:
                cached_map[k] = {"value": json.loads(v), "updated_at": float(u)}
            except Exception:
                pass
    except Exception:
        pass

    src_values = {}
    status = {}
    with ThreadPoolExecutor(max_workers=min(20, len(SOURCES))) as ex:
        futs = [ex.submit(_get_source, k, ttl, gap, fn, force, cached_map) for k, ttl, gap, fn in SOURCES]
        for fut in as_completed(futs):
            try:
                k, val, st = fut.result()
                src_values[k] = val
                status[k] = st
            except Exception:
                traceback.print_exc()
    return src_values, status


# ───────────────────────────── 번들 빌드 ─────────────────────────────

def fg_state_of(v):
    if v is None:
        return "미확인", "muted"
    if v <= 24:
        return "극단공포", "fear"
    if v <= 44:
        return "공포", "fear"
    if v <= 55:
        return "중립", "neutral"
    if v <= 75:
        return "탐욕", "greed"
    return "극단탐욕", "greed"


CNN_RATING_KO = {
    "extreme fear": "극단공포", "fear": "공포", "neutral": "중립",
    "greed": "탐욕", "extreme greed": "극단탐욕",
}


def fg_tone_from_state(state):
    if state in ("극단공포", "공포"):
        return "fear"
    if state in ("탐욕", "극단탐욕"):
        return "greed"
    if state == "중립":
        return "neutral"
    return "muted"


def crypto_fg_series(daily):
    """업비트 BTC 일봉으로 자체 6축 공포탐욕 산출 (v1과 동일 산식, 임의 보정 없음)."""
    n = len(daily)
    closes = [c.c for c in daily]
    rsi = rsi_series(closes, 14)
    out = [None] * n
    if n < 366:
        return out
    # 365봉 최고가 슬라이딩 최대 (deque)
    from collections import deque
    dq = deque()
    hi52 = [0.0] * n
    for i in range(n):
        while dq and daily[dq[-1]].h <= daily[i].h:
            dq.pop()
        dq.append(i)
        while dq and dq[0] < i - 364:
            dq.popleft()
        hi52[i] = daily[dq[0]].h
    for i in range(364, n):
        if closes[i - 20] == 0:
            continue
        r20 = (closes[i] / closes[i - 20] - 1.0) * 100.0
        ma5 = sma_at(closes, i, 5)
        ma20 = sma_at(closes, i, 20)
        ma60 = sma_at(closes, i, 60)
        ma200 = sma_at(closes, i, 200)
        if None in (ma5, ma20, ma60, ma200) or rsi[i] is None:
            continue
        rets = [math.log(closes[k] / closes[k - 1]) for k in range(i - 19, i + 1) if closes[k - 1] > 0 and closes[k] > 0]
        if len(rets) < 20:
            continue
        m = sum(rets) / len(rets)
        sd = math.sqrt(sum((r - m) ** 2 for r in rets) / len(rets))
        vol_ann = sd * math.sqrt(365) * 100.0
        ratio = closes[i] / hi52[i] if hi52[i] > 0 else 0.0
        axes_raw = [
            map_range(r20, -20, 20),
            100.0 - map_range(vol_ann, 15, 80),
            map_range(rsi[i], 30, 70),
            map_range(ratio, 0.7, 1.0),
            map_range(((ma5 - ma20) / ma20) * 100.0, -5, 5),
            map_range(((ma60 - ma200) / ma200) * 100.0, -15, 15),
        ]
        axes = [js_round(clamp(v, 0, 100)) for v in axes_raw]
        out[i] = {"composite": js_round(sum(axes) / len(axes)), "axes": axes}
    return out


FG_AXIS_NAMES = ["지수 모멘텀", "하락 변동성", "RSI", "52주 고점", "단기 추세", "장기 추세"]


def status_of(score):
    if score is None:
        return "판정 보류", "지표 값이 모자라 판정을 보류합니다"
    if score >= 80:
        return "지표 우호", "여러 지표가 같은 방향을 가리킵니다"
    if score >= 60:
        return "분할 관찰", "일부 지표 우호 · 나눠서 보는 구간"
    if score >= 40:
        return "상충 구간", "지표 엇갈림 · 방향 확인 필요"
    return "관망·현금 방어", "지표 비우호 · 현금 비중 점검"


def verdict_of(score):
    if score is None:
        return "미확인"
    if score >= 60:
        return "우호"
    if score >= 40:
        return "중립"
    return "비우호"


def weighted(parts):
    s = 0.0
    w = 0.0
    for v, wt in parts:
        if v is None:
            continue
        s += clamp(v, 0, 100) * wt
        w += wt
    if w == 0:
        return None
    return js_round(s / w)


def compute_scores(t, w, macro_vals):
    price = t["price"]

    def rel(ref, span):
        return map_range(((price - ref) / ref) * 100.0, -span, span) if ref else None

    trend = weighted([
        (rel(t["ma20"], 8), 0.28),
        (rel(t["ma60"], 12), 0.22),
        (rel(t["ma100"], 15), 0.18),
        (rel(w["ma20w"], 15), 0.17),
        (map_range(w["ma20wSlopePct"], -5, 5) if w["ma20wSlopePct"] is not None else None, 0.15),
    ])
    mean_rev = weighted([
        (100.0 - map_range(t["rsi14"], 20, 80) if t["rsi14"] is not None else None, 0.35),
        (100.0 - clamp(t["bb"]["percentB"], 0, 100) if t["bb"] else None, 0.25),
        (100.0 - map_range(t["cci"], -200, 200) if t["cci"] is not None else None, 0.20),
        (100.0 - t["stochK"] if t["stochK"] is not None else None, 0.20),
    ])
    flow = weighted([
        (map_range(t["volRatio"], 0.5, 1.5) if t["volRatio"] is not None else None, 0.40),
        (t["pricePos20"], 0.35),
        (map_range(t["rebound20Pct"], 0, 15) if t["rebound20Pct"] is not None else None, 0.25),
    ])
    esc = macro_vals["escape_count"]
    macro_score = None
    if esc is not None:
        s = 100.0 - 24.0 * esc
        vix = macro_vals["vix"]
        dxy = macro_vals["dxy"]
        u10 = macro_vals["us10y"]
        if vix is not None:
            if vix < 18:
                s += 6
            elif vix >= 28:
                s -= 20
            elif vix >= 22:
                s -= 8
        if dxy is not None and dxy >= 106:
            s -= 6
        if u10 is not None and u10 >= 5:
            s -= 6
        macro_score = js_round(clamp(s, 0, 100))
    total = weighted([(trend, 0.30), (mean_rev, 0.25), (flow, 0.25), (macro_score, 0.20)])
    return {"trend": trend, "meanReversion": mean_rev, "flow": flow, "macro": macro_score, "total": total}


def consensus_of(perspectives):
    valid = [p for p in perspectives if p["score"] is not None]
    if not valid:
        return {"donut": None, "majority": "미확인", "agreeCount": 0}
    counts = {}
    for p in valid:
        counts[p["verdict"]] = counts.get(p["verdict"], 0) + 1
    majority = "중립"
    best = -1
    for v in ("중립", "우호", "비우호"):
        c = counts.get(v, 0)
        if c > best:
            best = c
            majority = v
    wsum = 0.0
    agree = 0
    for p in valid:
        if p["verdict"] == majority:
            agree += 1
            wsum += clamp(1.0 - abs(p["score"] - 50) / 50.0, 0, 1)
    return {"donut": js_round((wsum / len(valid)) * 100.0), "majority": majority, "agreeCount": agree}


def max_weight_from_atr(atr_pct):
    if atr_pct is None or atr_pct <= 0:
        return None
    raw = (RISK_LOSS_LIMIT_PCT / (2.0 * atr_pct)) * 100.0
    return math.floor(min(RISK_MAX_WEIGHT_PCT, raw) * 10) / 10.0


def level_of(value, price, note=None):
    return {"value": value, "pct": pct_of(value, price), "note": note}


def build_bundle(src_values, status):
    """소스 값 딕셔너리 → 화면이 그리는 전체 번들."""
    now = now_kst()
    ticker = src_values.get("upbit_ticker")
    daily_rows = (src_values.get("upbit_daily") or {}).get("t") or []
    weekly_rows = (src_values.get("upbit_weekly") or {}).get("t") or []
    monthly_rows = (src_values.get("upbit_monthly") or {}).get("t") or []
    min60_rows = (src_values.get("upbit_60m") or {}).get("t") or []
    cg_price = src_values.get("cg_price")
    cg_mkt = src_values.get("cg_markets")
    cg_glob = src_values.get("cg_global")
    paprika = src_values.get("paprika")
    cg_ok = bool(cg_price or cg_mkt or cg_glob)
    fng = src_values.get("fng")
    fx_ecb = src_values.get("fx_ecb")
    yahoo = src_values.get("yahoo") or {}
    ysym = yahoo.get("symbols") or {}
    treasury = src_values.get("treasury")
    cnn = src_values.get("cnn")
    okx_funding = src_values.get("okx_funding")
    okx_oi = src_values.get("okx_oi")
    okx_ls = src_values.get("okx_ls")
    mempool = src_values.get("mempool")

    daily = to_candles(daily_rows)
    weekly = to_candles(weekly_rows)
    monthly = to_candles(monthly_rows)
    minute60 = to_candles(min60_rows)

    t = compute_technicals(daily) if daily else None
    price = ticker["price"] if ticker else (t["price"] if t else None)
    w = compute_weekly(weekly, price)
    tk_at = ticker.get("tradeAt") if ticker else None

    errors = []
    stale = []
    for k, st in status.items():
        if not st.get("ok"):
            msg = st.get("error") or "실패"
            # CoinGecko 무료 한도(429)는 Paprika 폴백이 받아주므로 오류 배너를 띄우지 않는다
            if k in ("cg_price", "cg_markets", "cg_global") and paprika:
                continue
            if st.get("stale"):
                stale.append(f"{k} ({msg}) — 이전 캐시 사용")
            else:
                errors.append(f"{k} ({msg})")

    # ── 거시 입력값 (실시간 우선 → ECB 폴백 → 스냅샷 폴백) ──
    y_vix = ysym.get("vix")
    if y_vix:
        vix_val, vix_pct, vix_src, vix_asof = y_vix["price"], y_vix["changePct"], src("live", "Yahoo Finance ^VIX (지연 호가)", y_vix.get("date")), y_vix.get("date")
        vix_note = "Yahoo Finance 실시간 조회 (지연 호가)"
    else:
        vix_val, vix_pct, vix_src, vix_asof = SNAP["vix"]["value"], SNAP["vix"]["pct"], SRC_SNAPSHOT, SNAPSHOT_AT
        vix_note = "Yahoo 조회 실패 — 원본 스냅샷"

    y_dxy = ysym.get("dxy")
    fx_dxy = (fx_ecb or {}).get("dxy")
    fx_dxy_prev = (fx_ecb or {}).get("dxyPrev")
    if y_dxy:
        dxy_val, dxy_prev, dxy_src, dxy_asof = y_dxy["price"], y_dxy["prevClose"], src("live", "Yahoo Finance DX-Y.NYB (지연 호가)", y_dxy.get("date")), y_dxy.get("date")
        dxy_note = "ICE 달러인덱스 실시간 조회"
    elif fx_dxy:
        dxy_val, dxy_prev = fx_dxy, fx_dxy_prev
        dxy_src = src("live", "Frankfurter ECB 환율 6종 산출 프록시", fx_ecb.get("date"))
        dxy_asof = fx_ecb.get("date")
        dxy_note = "Yahoo 조회 실패 — ECB 고시 환율 산출(일 1회 갱신, 시장 호가 아님)"
    else:
        dxy_val, dxy_prev, dxy_src, dxy_asof = SNAP["dxy"]["value"], None, SRC_SNAPSHOT, SNAPSHOT_AT
        dxy_note = "달러인덱스 조회 실패 — 원본 스냅샷"
    dxy_pct = pct_of(dxy_val, dxy_prev) if dxy_prev else None

    y_tnx = ysym.get("tnx")
    if y_tnx:
        u10_val, u10_pct, u10_src, u10_asof = y_tnx["price"], y_tnx["changePct"], src("live", "Yahoo Finance ^TNX (지연 호가)", y_tnx.get("date")), y_tnx.get("date")
        u10_note = "미 10년물 금리 실시간 조회"
    elif treasury:
        u10_val, u10_pct = treasury["y10"], None
        u10_src = src("live", "미 재무부 일일 고시 금리", treasury.get("date"))
        u10_asof = treasury.get("date")
        u10_note = "Yahoo 조회 실패 — 미 재무부 일일 고시"
    else:
        u10_val, u10_pct, u10_src, u10_asof = SNAP["us10y"]["value"], None, SRC_SNAPSHOT, SNAPSHOT_AT
        u10_note = "금리 조회 실패 — 원본 스냅샷"

    # ── S&P 500: 200일선·20일선·거래량 조건 ──
    spx_live = ysym.get("spx") and yahoo.get("spx")
    spx_ma200 = spx_ma20 = spx_above200 = spx_above20 = None
    spx_3day = spx_vol_met = None
    spx_3day_txt = spx_vol_txt = "미확인 · 지수 일봉 없음"
    vix_5d_met = None
    vix_5d_txt = "미확인 · VIX 일별 이력 없음"
    if spx_live:
        closes = yahoo["spx"]["closes"]
        vols = yahoo["spx"]["vols"]
        dates = yahoo["spx"]["dates"]
        if len(closes) >= 200:
            spx_ma200 = sma_at(closes, len(closes) - 1, 200)
            spx_above200 = closes[-1] >= spx_ma200
        if len(closes) >= 20:
            spx_ma20 = sma_at(closes, len(closes) - 1, 20)
            spx_above20 = closes[-1] >= spx_ma20
        if len(closes) >= 23:
            ok_days = 0
            for idx in range(len(closes) - 3, len(closes)):
                m20 = sma_at(closes, idx, 20)
                if m20 is not None and closes[idx] > m20:
                    ok_days += 1
            spx_3day = ok_days == 3
            spx_3day_txt = f"최근 3거래일 중 {ok_days}일 20일선 위 마감 ({dates[-1]})"
            avg_prev = mean([v for v in vols[len(vols) - 21:len(vols) - 1] if v is not None])
            v_last = vols[-1]
            up = closes[-1] > closes[-2]
            if avg_prev and v_last is not None:
                ratio = v_last / avg_prev
                spx_vol_met = (ratio >= 1.2) and up
                spx_vol_txt = f"거래량 {ratio:.2f}배 · 전일 대비 {'상승' if up else '하락'}"
            else:
                spx_vol_txt = "거래량 미확인"
    vix_hist = yahoo.get("vixHist")
    if vix_hist and len(vix_hist["closes"]) >= 5:
        last5 = vix_hist["closes"][-5:]
        below = sum(1 for v in last5 if v < 18)
        vix_5d_met = below == 5
        vix_5d_txt = f"최근 5거래일 {min(last5):.2f}~{max(last5):.2f} · {below}/5일 18 미만"

    # ── 탈출/회복 조건 ──
    esc_conditions = [
        {"label": "VIX 22 이상", "valueText": f"{vix_val:.2f} ({'Yahoo' if y_vix else '스냅샷'})", "met": vix_val >= 22},
        {"label": "달러인덱스 106 이상", "valueText": f"{dxy_val:.2f} ({'Yahoo' if y_dxy else ('ECB 산출' if fx_dxy else '스냅샷')})", "met": dxy_val >= 106},
        {"label": "미 10년물 5% 이상", "valueText": f"{u10_val:.3f}% ({'^TNX' if y_tnx else ('재무부' if treasury else '스냅샷')})", "met": u10_val >= 5},
        {
            "label": "S&P 500 200일선 하회",
            "valueText": (f"{closes[-1]:,.2f} vs 200일선 {spx_ma200:,.2f} ({(closes[-1]/spx_ma200-1)*100:+.1f}%)" if spx_above200 is not None else "미확인 · 지수 일봉 200봉 필요"),
            "met": (not spx_above200) if spx_above200 is not None else None,
        },
    ]
    esc_count = sum(1 for c in esc_conditions if c["met"] is True)
    esc_known = sum(1 for c in esc_conditions if c["met"] is not None)

    rec_conditions = [
        {"label": "S&P 500 20일선 위 3일 연속 마감", "valueText": spx_3day_txt, "met": spx_3day},
        {"label": "VIX 18 미만 5일 유지", "valueText": vix_5d_txt, "met": vix_5d_met},
        {"label": "거래량 동반 반등 (20봉 평균 1.2배)", "valueText": spx_vol_txt, "met": spx_vol_met},
    ]
    rec_count = sum(1 for c in rec_conditions if c["met"] is True)
    rec_known = sum(1 for c in rec_conditions if c["met"] is not None)

    esc_action = ("신규 참고 중단 검토 · 현금 비중 최대" if esc_count >= 4 else
                  "신규 비중 확대 자제 · 반등 시 분할 정리 참고" if esc_count == 3 else
                  "현금 50% 이상 · 신규 비중 30% 이하" if esc_count == 2 else
                  "관찰 · 현금 40~50% 참고")
    rec_action = "반등 확인 — 지지 확인된 자리만 분할 참고" if rec_count >= 2 else "반등 확인 전까지 대기"

    cash_rows = [
        {"label": "탈출 0~1단계", "text": "현금 40~50%", "active": esc_count <= 1},
        {"label": "탈출 2단계", "text": "현금 50% 이상", "active": esc_count == 2},
        {"label": "탈출 3단계", "text": "현금 60~70%", "active": esc_count == 3},
        {"label": "탈출 4단계", "text": "현금화 검토", "active": esc_count >= 4},
        {"label": "회복 2단계 이상 + 탈출 1단계 이하", "text": "30~40%까지 낮춰 볼 수 있음", "active": (rec_count >= 2 and esc_count <= 1)},
    ]
    active_row = next((r for r in cash_rows if r["active"]), None)

    defense_badge = ("방어 최우선 · 신규 참고 최소화" if esc_count >= 4 else
                     "방어 우선 · 반등 시 분할 정리" if esc_count == 3 else
                     "현금 방어 대기 (FOMO 금지)" if esc_count == 2 else
                     "관찰 · 현금 40~50%" if esc_count == 1 else "여유 · 지표 관찰")
    defense_tone = "danger" if esc_count >= 3 else ("warn" if esc_count == 2 else "ok")

    if spx_above200 is None:
        index_env_badge = "S&P 500 200일선 미확인"
    else:
        index_env_badge = f"S&P 500 200일선 {'위' if spx_above200 else '아래'} · 20일선 {'위' if spx_above20 else '아래'}"

    # ── BTC/USD·시가총액·도미넌스 (CoinGecko 우선, 429/실패 시 CoinPaprika 폴백) ──
    usd_price = cg_price["usd"] if cg_price else (paprika["price"] if paprika else None)
    usd_pct = cg_price.get("usdChangePct") if cg_price else (paprika.get("changePct") if paprika else None)
    usd_src_label = "CoinGecko BTC/USD" if cg_price else ("CoinPaprika BTC/USD (폴백)" if paprika else None)
    usd_src_asof = (epoch_kst(cg_price["lastUpdatedAt"]) if (cg_price and cg_price.get("lastUpdatedAt")) else (epoch_kst(paprika["updatedAt"]) if paprika else None))
    mcap_val = cg_mkt.get("mcap") if cg_mkt else (paprika.get("mcap") if paprika else None)
    vol24h_usd = cg_mkt.get("vol24hUsd") if cg_mkt else (paprika.get("vol24hUsd") if paprika else None)
    high24h_usd = cg_mkt.get("high24h") if cg_mkt else None
    low24h_usd = cg_mkt.get("low24h") if cg_mkt else None
    ath_val = cg_mkt.get("ath") if cg_mkt else (paprika.get("ath") if paprika else None)
    ath_chg = cg_mkt.get("athChangePct") if cg_mkt else (paprika.get("athChangePct") if paprika else None)
    dom_val = cg_glob.get("btcDominance") if cg_glob else (paprika.get("dominance") if paprika else None)
    total_mcap = cg_glob.get("totalMcapUsd") if cg_glob else (paprika.get("totalMcapUsd") if paprika else None)
    total_mcap_chg = cg_glob.get("totalMcapChangePct") if cg_glob else (paprika.get("totalMcapChangePct") if paprika else None)
    market_src = src("live", "CoinGecko BTC 시가총액·도미넌스", epoch_kst(cg_glob["updatedAt"]) if (cg_glob and cg_glob.get("updatedAt")) else None) if (cg_mkt or cg_glob) else (src("live", "CoinPaprika BTC 시가총액·도미넌스 (폴백)", epoch_kst(paprika["updatedAt"]) if paprika else None) if paprika else SRC_UNKNOWN)

    macro_metrics = {}

    # VIX
    macro_metrics["vix"] = {
        "key": "vix",
        "title": "VIX",
        "valueText": f"{vix_val:.2f}",
        "changeText": fmt_pct(vix_pct),
        "changeTone": "up" if (vix_pct or 0) >= 0 else "down",
        "badge": ("위험" if vix_val >= 28 else "경계" if vix_val >= 22 else "주의" if vix_val >= 18 else "안정"),
        "badgeTone": ("danger" if vix_val >= 28 else "warn" if vix_val >= 22 else "ok"),
        "line": ("28 이상 — 변동성 급등, 방어 우선" if vix_val >= 28 else
                 "22 이상 — VIX 경고, 현금 방어 점검" if vix_val >= 22 else
                 "18~22 — 변동성 주의 구간" if vix_val >= 18 else
                 "18 미만 — 변동성 낮음, 추세 지속 여건"),
        "gauge": {"min": 0, "max": 45, "value": vix_val, "marks": [{"at": 22, "label": "22"}, {"at": 28, "label": "28"}, {"at": 40, "label": "40"}], "tone": "gold"},
        "src": vix_src,
        "extraLines": [f"{vix_note} · 기준일 {vix_asof}"] if vix_asof not in (None, "") else [vix_note],
    }
    # DXY
    macro_metrics["dxy"] = {
        "key": "dxy",
        "title": "달러인덱스",
        "valueText": f"{dxy_val:.2f}",
        "changeText": fmt_pct(dxy_pct) if dxy_pct is not None else None,
        "changeTone": "up" if (dxy_pct or 0) >= 0 else "down",
        "badge": "106 저항 돌파" if dxy_val >= 106 else "106 미만",
        "badgeTone": "warn" if dxy_val >= 106 else "ok",
        "line": ("106 이상 — 달러 강세, 위험자산 압박·현금 방어" if dxy_val >= 106 else "106 미만 — 달러 압박 완화 구간"),
        "gauge": {"min": 100, "max": 110, "value": dxy_val, "marks": [{"at": 106, "label": "106 저항"}], "tone": "blue"},
        "src": dxy_src,
        "extraLines": [f"{dxy_note} · 기준일 {dxy_asof}"] if dxy_asof else [dxy_note],
    }
    # US10Y
    macro_metrics["us10y"] = {
        "key": "us10y",
        "title": "미 10년물",
        "valueText": f"{u10_val:.3f}%",
        "changeText": fmt_pct(u10_pct) if u10_pct is not None else None,
        "changeTone": "up" if (u10_pct or 0) >= 0 else "down",
        "badge": "5%대 · 긴축 압박" if u10_val >= 5 else "5% 미만",
        "badgeTone": "warn" if u10_val >= 5 else "ok",
        "line": ("5% 이상 — 할인율 상승, 성장주·위험자산 부담" if u10_val >= 5 else "5% 미만 — 금리 부담 완화 구간"),
        "gauge": {"min": 3, "max": 6, "value": u10_val, "marks": [{"at": 4.5, "label": "4.5"}, {"at": 5.0, "label": "5.0"}], "tone": "purple"},
        "src": u10_src,
        "extraLines": [f"{u10_note} · 기준일 {u10_asof}"] + ([f"미 재무부 일일 고시 10Y {treasury['y10']:.2f}% ({treasury['date']})"] if treasury and y_tnx else []),   # noqa: E501
    }
    # BTC macro metric
    if price is not None and t is not None:
        above200 = w["ma200w"] is not None and price >= w["ma200w"]
        gap = pct_of(price, w["ma200w"]) if w["ma200w"] else None
        gmin = min(price, w["ma200w"]) * 0.7 if w["ma200w"] else price * 0.7
        gmax = max(price, w["ma200w"]) * 1.15 if w["ma200w"] else price * 1.3
        extra = []
        if w["ma200w"] is not None:
            extra.append(f"200주선 {fmt_krw(w['ma200w'])} · 이격 {fmt_pct(gap, 1)}")
        else:
            extra.append("200주선 미확인 · 주봉 데이터 부족")
        if w["trendCount"] is not None:
            extra.append(f"주봉 추세 {w['trendCount']}/{w['trendTotal']} (20주선 위 · 20주선 상승 · 주봉 RSI≥50 · 4주 등락>0)")
        extra.append("실현가격: 미확인 · 온체인 API 필요 (원본 12-24 스냅샷 $46,563)")
        macro_metrics["btc"] = {
            "key": "btc",
            "title": "비트코인",
            "valueText": fmt_usd(usd_price) if usd_price is not None else fmt_krw(price),
            "changeText": fmt_pct(usd_pct) if usd_pct is not None else fmt_pct(ticker["changePct"] if ticker else None),
            "changeTone": "up" if ((usd_pct if usd_pct is not None else (ticker["changePct"] if ticker else 0)) or 0) >= 0 else "down",
            "badge": "200주선 위" if above200 else "200주선 아래",
            "badgeTone": "ok" if above200 else "warn",
            "line": f"₩{price:,.0f} · 업비트 KRW 실시간" + (f" · USD {fmt_usd(usd_price)}" if usd_price is not None else ""),
            "gauge": {"min": gmin, "max": gmax, "value": price, "marks": [{"at": w["ma200w"], "label": ""}] if w["ma200w"] else [], "tone": "gold"},
            "src": src("live", "Upbit KRW-BTC 시세·주봉" + (" · CoinGecko USD" if usd_price is not None else ""), t["lastDate"]),
            "extraLines": extra,
        }
    else:
        s = SNAP["btc"]
        macro_metrics["btc"] = {
            "key": "btc", "title": "비트코인", "valueText": fmt_usd(s["usd"]), "changeText": fmt_pct(s["pct"]),
            "changeTone": "up" if s["pct"] >= 0 else "down", "badge": "실현가격 아래", "badgeTone": "warn",
            "line": f"₩{s['krw']:,} · 환율 {s['fx']} · 원본 스냅샷",
            "gauge": {"min": s["realizedLth"] * 0.9, "max": s["ma200wHi"] * 1.05, "value": s["usd"],
                      "marks": [{"at": s["realizedLth"], "label": "LTH"}, {"at": s["realized"], "label": "실현"}, {"at": s["ma200w"], "label": "200주"}], "tone": "gold"},
            "src": SRC_SNAPSHOT,
            "extraLines": [f"LTH {s['realizedLth']:,} · 실현가격 {s['realized']:,} · 200주 {s['ma200w']:,} / {s['ma200wHi']:,}"],
        }

    macro = {
        "defenseBadge": defense_badge,
        "defenseTone": defense_tone,
        "indexEnvBadge": index_env_badge,
        "metrics": macro_metrics,
        "escape": {"count": esc_count, "known": esc_known, "total": 4, "conditions": esc_conditions, "action": esc_action},
        "recovery": {"count": rec_count if rec_known > 0 else None, "known": rec_known, "total": 3, "conditions": rec_conditions, "action": rec_action},
        "cashGuide": {"stage": esc_count, "text": active_row["text"] if active_row else "현금 비중 점검", "rows": cash_rows},
        "summaryLine": f"{index_env_badge} · VIX {vix_val:.2f} · DXY {dxy_val:.2f} · 10Y {u10_val:.3f}%",
    }

    # ── 지표·히어로·체크리스트·스코어카드 ──
    macro_vals = {"escape_count": esc_count if esc_known > 0 else None, "vix": vix_val, "dxy": dxy_val, "us10y": u10_val}
    entry1v = t["bb"]["lower"] if (t and t["bb"]) else None
    atr_price = t["atr14"] if t else None
    entry2v = entry1v * 0.9 if entry1v is not None else None
    stopv = entry2v - 0.5 * atr_price if (entry2v is not None and atr_price is not None) else None
    target1v = t["swingHigh"] if t else None
    target2v = t["boxTop"] if t else None
    rr = (target1v - entry1v) / (entry1v - stopv) if (entry1v is not None and stopv is not None and target1v is not None and entry1v > stopv) else None
    rr_now = (target1v - price) / (price - stopv) if (price is not None and stopv is not None and target1v is not None and price > stopv) else None
    atr_pct = t["atrPct"] if t else None
    max_weight = max_weight_from_atr(atr_pct)

    if t and w["ma20w"] is not None:
        scores = compute_scores(t, w, macro_vals)
    elif t:
        scores = compute_scores(t, w, macro_vals)
    else:
        scores = {"trend": None, "meanReversion": None, "flow": None, "macro": None, "total": None}
    st_status, st_desc = status_of(scores["total"])
    below100 = (price < t["ma100"]) if (price is not None and t and t["ma100"] is not None) else None
    no_avg_active = (below100 is True) or (esc_count >= 2)

    buy_strict_met = None
    if t:
        buy_strict_met = sum([
            (t["bb"]["percentB"] if t["bb"] else 99) <= 2,
            (t["stochK"] if t["stochK"] is not None else 99) <= 15,
            (t["cci"] if t["cci"] is not None else 0) <= -130,
            (t["rsi14"] if t["rsi14"] is not None else 99) <= 28,
        ])
    relaxed_applies = (below100 is False)
    no_averaging = None
    if t:
        lines = []
        if esc_count >= 2:
            lines.append(f"탈출 {esc_count}단계에서는 평단 대비 추가 매수를 하지 않습니다.")
        if below100:
            lines.append(
                f"100일선({fmt_krw(t['ma100'])}) 아래라 하락 추세 구간입니다. 눌림 참고는 쓰지 않고, 극단 4/4(패닉)만 봅니다 — 현재 {buy_strict_met if buy_strict_met is not None else '미확인'}/4."
            )
        else:
            lines.append(
                f"100일선 위(눌림 구간)이지만 탈출 {esc_count}단계라 추가 매수를 하지 않습니다 — 현재 {'완화 기준' if relaxed_applies else '엄격 기준'} {buy_strict_met if buy_strict_met is not None else '미확인'}/4."
            )
        no_averaging = {"active": no_avg_active, "lines": lines}

    daily_asof = f"{t['lastDate']} (당일 봉 진행 중)" if t else None
    hero = {
        "score": scores["total"],
        "status": st_status,
        "statusDesc": st_desc,
        "escape": esc_count if esc_known > 0 else None,
        "escapeKnown": esc_known,
        "escapeUnknown": 4 - esc_known,
        "recovery": rec_count if rec_known > 0 else None,
        "recoveryKnown": rec_known,
        "recoveryUnknown": 3 - rec_known,
        "timeframeNote": "BTC · 일봉",
        "entry1": level_of(entry1v, price, "볼린저 하단(20,2)"),
        "stop": level_of(stopv, price, "2차 참고가 − 0.5 ATR"),
        "target1": level_of(target1v, price, "10봉 스윙 고점"),
        "rr": rr,
        "atrPct": atr_pct,
        "maxWeightPct": max_weight,
        "lossLimitPct": RISK_LOSS_LIMIT_PCT,
        "noAveraging": no_averaging,
        "src": src("live", "Upbit 일봉 지표", daily_asof) if t else SRC_UNKNOWN,
    }

    safety_boxes = [
        {"key": "breakout", "title": "상단 돌파·홀딩", "value": target2v, "pct": pct_of(target2v, price), "note": "20봉 최고 · 직전 박스 상단", "tone": "blue"},
        {"key": "tp", "title": "1차 분할 익절", "value": target1v, "pct": pct_of(target1v, price), "note": "직전 고점 · 10봉 스윙 고점", "tone": "gold"},
        {"key": "support", "title": "깨지면 안 되는 지지", "value": entry1v, "pct": pct_of(entry1v, price),
         "note": (f"볼린저 하단 · 확장 밴드(2.5σ) 하단 {fmt_krw(t['bb']['lower25'])}" if (t and t["bb"]) else "볼린저 하단"), "tone": "mint"},
        {"key": "stop", "title": "최종 손절", "value": stopv, "pct": pct_of(stopv, price), "note": "2차 참고가 − 0.5 ATR · 종가 이탈 시 계획 무효", "tone": "red"},
    ]

    def series_obj(tf, rows, label, as_of):
        if not rows:
            return None
        return {"tf": tf, "candles": rows, "src": src("live", label, as_of)}

    chart = {
        "series": {
            "D": series_obj("D", daily_rows, "Upbit KRW-BTC 일봉", daily_asof),
            "W": series_obj("W", weekly_rows, "Upbit KRW-BTC 주봉", weekly_rows[-1][0][:10] if weekly_rows else None),
            "M": series_obj("M", monthly_rows, "Upbit KRW-BTC 월봉", monthly_rows[-1][0][:10] if monthly_rows else None),
            "60m": series_obj("60m", min60_rows, "Upbit KRW-BTC 60분봉", min60_rows[-1][0] if min60_rows else None),
        },
        "safetyTitle": "가격 안전장치 4 · 역추세(과매도 참고)",
        "safetyState": ("하락 추세 · 관망" if below100 else "추세 유지 · 관찰") if below100 is not None else "미확인",
        "safetyBoxes": safety_boxes,
        "ma100": t["ma100"] if t else None,
        "hasData": bool(daily),
        "unknownNote": None if daily else "일봉 캔들 미확인 · Upbit 호출 실패",
    }

    # 체크리스트
    def cond(label, val, th, le=True):
        if val is None:
            return {"label": label, "valueText": "미확인", "met": None}
        vt = f"{val:.1f}" if abs(val) < 1000 else f"{val:.0f}"
        return {"label": label, "valueText": vt, "met": (val <= th) if le else (val >= th)}

    strict_items = [
        cond("볼린저 %B ≤ 2", t["bb"]["percentB"] if (t and t["bb"]) else None, 2),
        cond("스토캐스틱 %K ≤ 15", t["stochK"] if t else None, 15),
        {"label": "CCI ≤ −130", "valueText": f"{t['cci']:.0f}" if (t and t["cci"] is not None) else "미확인", "met": (t["cci"] <= -130) if (t and t["cci"] is not None) else None},
        cond("RSI 14 ≤ 28", t["rsi14"] if t else None, 28),
    ]
    relaxed_items = [
        cond("%B ≤ 12", t["bb"]["percentB"] if (t and t["bb"]) else None, 12),
        cond("%K ≤ 22", t["stochK"] if t else None, 22),
        {"label": "CCI ≤ −100", "valueText": f"{t['cci']:.0f}" if (t and t["cci"] is not None) else "미확인", "met": (t["cci"] <= -100) if (t and t["cci"] is not None) else None},
        cond("RSI 14 ≤ 36", t["rsi14"] if t else None, 36),
    ]
    sell_items = [
        {"label": "%B ≥ 96", "valueText": f"{t['bb']['percentB']:.1f}" if (t and t["bb"]) else "미확인", "met": (t["bb"]["percentB"] >= 96) if (t and t["bb"]) else None},
        {"label": "%K ≥ 88", "valueText": f"{t['stochK']:.1f}" if (t and t["stochK"] is not None) else "미확인", "met": (t["stochK"] >= 88) if (t and t["stochK"] is not None) else None},
        {"label": "CCI ≥ +140", "valueText": f"{t['cci']:.0f}" if (t and t["cci"] is not None) else "미확인", "met": (t["cci"] >= 140) if (t and t["cci"] is not None) else None},
        {"label": "RSI 14 ≥ 75", "valueText": f"{t['rsi14']:.1f}" if (t and t["rsi14"] is not None) else "미확인", "met": (t["rsi14"] >= 75) if (t and t["rsi14"] is not None) else None},
    ]
    strict_count = sum(1 for i in strict_items if i["met"] is True)
    relaxed_count = sum(1 for i in relaxed_items if i["met"] is True)
    active_count = relaxed_count if relaxed_applies else strict_count
    sell_count = sum(1 for i in sell_items if i["met"] is True)
    pos20 = t["pricePos20"] if t else None
    position_low15 = (pos20 <= 15) if pos20 is not None else None
    verdict_line = None
    if price is not None and entry1v is not None and entry2v is not None:
        if price > entry1v:
            verdict_line = (
                f"지금은 참고 가격대 자리가 아닙니다. 1차 {fmt_krw(entry1v)}까지 {((1 - entry1v / price) * 100):.1f}% 더 내려와야 하고, "
                f"2차는 {fmt_krw(entry2v)}입니다 — 현재 조건 충족 {active_count}/4."
            )
        else:
            verdict_line = (
                f"현재가가 1차 참고가 아래입니다 — {'완화' if relaxed_applies else '엄격'} 기준 {active_count}/4 충족"
                + (" · 네 조건 동시 충족(극단 구간)" if active_count == 4 else " · 네 조건이 모두 겹칠 때만 후보로 표시합니다")
                + "."
            )
    checklist = {
        "asOfNote": (f"일봉 기준일 {daily_asof} · 730봉 중 최근 창 사용" if t else "일봉 데이터 미확인"),
        "src": src("live", "Upbit KRW-BTC 일봉 지표", daily_asof) if t else SRC_UNKNOWN,
        "strict": {"items": strict_items, "count": strict_count if t else None},
        "relaxed": {"items": relaxed_items, "count": relaxed_count if t else None, "applies": relaxed_applies if below100 is not None else None},
        "positionLow15": position_low15,
        "positionText": (f"20봉 범위 내 현재 위치 {pos20:.1f}% (하위 15% 구간 {'해당' if position_low15 else '아님'})" if pos20 is not None else None),
        "sell": {"items": sell_items, "count": sell_count if t else None, "rule": "4개 중 3개 이상 충족 시 과열 참고 · 이후 10봉 쿨다운"},
        "ma100": {"value": t["ma100"] if t else None, "diffPct": pct_of(price, t["ma100"]) if (t and t["ma100"]) else None, "above": (not below100) if below100 is not None else None},
        "weekly20": {"value": w["ma20w"], "diffPct": w["diffPct"], "slopePct": w["ma20wSlopePct"], "below": (not w["above"]) if w["above"] is not None else None},
        "atrPct": atr_pct,
        "maxWeightPct": max_weight,
        "lossLimitPct": RISK_LOSS_LIMIT_PCT,
        "plan": {
            "entry1": level_of(entry1v, price),
            "entry2": level_of(entry2v, price, "1차 참고가 −10% 패닉 분할"),
            "target1": level_of(target1v, price, "10봉 스윙 고점"),
            "target2": level_of(target2v, price, "20봉 최고 · 직전 박스 상단"),
            "stop": level_of(stopv, price, "2차 참고가 − 0.5 ATR"),
            "rr": rr,
            "rrNow": rr_now,
        },
        "verdictLine": verdict_line,
        "entryRule": "1차 참고는 종가가 그 자리 위에서 마감(장중 이탈 후 회복)하고 거래량이 20봉 평균 1.2배 이상일 때 비중 50% 참고. 2차는 1차 확인 후에만 비중 30%, 하락 추세면 총 비중 30% 상한. 매매 권유가 아닙니다.",
    }

    # 스코어카드
    perspectives = [
        {"name": "추세 추종", "score": scores["trend"], "verdict": verdict_of(scores["trend"])},
        {"name": "평균 회귀·역발상", "score": scores["meanReversion"], "verdict": verdict_of(scores["meanReversion"])},
        {"name": "수급·가격행동", "score": scores["flow"], "verdict": verdict_of(scores["flow"])},
        {"name": "매크로·리스크", "score": scores["macro"], "verdict": verdict_of(scores["macro"])},
    ]
    cons = consensus_of(perspectives)
    concl_head = {"우호": "지표 우호 구간", "비우호": "관망 구간", "중립": "관찰 구간"}.get(cons["majority"], "미확인")
    risk_line = ("현금 비중 확대 구간 — 신규 참고는 최소화" if esc_count >= 3 else
                 "현금 방어 대기 (FOMO 금지)" if esc_count == 2 else
                 "관찰 구간 — 현금 40~50% 참고" if esc_count == 1 else
                 "여유 구간 — 현금 40~50% 참고")
    conclusion_sub = (f"4개 관점 중 {cons['majority']} {cons['agreeCount']}개(가중 {cons['donut']}%) · {risk_line}" if cons["donut"] is not None else "관점 점수 미확인")

    fake_breakout = None
    if daily and len(daily) > 30:
        fake_breakout = False
        for i in range(len(daily) - 1, len(daily) - 11, -1):
            prior_high = max(daily[k].h for k in range(max(0, i - 20), i))
            if daily[i].h > prior_high and daily[i].c < prior_high:
                fake_breakout = True
                break
    below_ma20 = (price < t["ma20"]) if (price is not None and t and t["ma20"] is not None) else None
    second_drop = None
    if below_ma20 is not None and t and t["rebound20Pct"] is not None:
        second_drop = below_ma20 and t["rebound20Pct"] < 10
    above_avg60 = (price >= t["avg60"]) if (price is not None and t and t["avg60"] is not None) else None
    structure = [
        {
            "ok": None if fake_breakout is None else (not fake_breakout),
            "title": "Fake 돌파 미확인" if fake_breakout is None else ("Fake 돌파 주의" if fake_breakout else "Fake 돌파 없음"),
            "detail": "일봉 미확인" if fake_breakout is None else ("최근 10봉 안에 윗꼬리로 직전 20봉 고점을 찍고 밀린 자리가 있습니다" if fake_breakout else "최근 10봉 안에 윗꼬리로 직전 20봉 고점을 찍고 밀린 자리가 없습니다"),
        },
        {
            "ok": None if second_drop is None else (not second_drop),
            "title": "2차 하락 신호 미확인" if second_drop is None else ("2차 하락 신호 주의" if second_drop else "2차 하락 신호 없음"),
            "detail": (f"저점 대비 {t['rebound20Pct']:.1f}% 반등 · 20일선 {'아래(재이탈)' if below_ma20 else '위'}" if (t and t["rebound20Pct"] is not None and below_ma20 is not None) else "일봉 미확인"),
        },
        {
            "ok": above_avg60,
            "title": "평균 단가 미확인" if above_avg60 is None else ("평균 단가 위" if above_avg60 else "평균 단가 아래"),
            "detail": (f"60봉 평균 단가 {fmt_krw(t['avg60'])} {'위' if above_avg60 else '아래'} — {'본전 정리 압력은 낮습니다' if above_avg60 else '본전 정리 압력이 높습니다'}" if (t and t["avg60"] is not None) else "일봉 미확인"),
        },
    ]
    rsi = t["rsi14"] if t else None
    trend_fit = weighted([
        (scores["trend"], 0.6),
        (100 if w["above"] else 0 if w["above"] is not None else None, 0.15),
        (clamp(100 - abs(rsi - 60) * 4, 0, 100) if rsi is not None else None, 0.25),
    ])
    contrarian_fit = weighted([
        (scores["meanReversion"], 0.8),
        (clamp(100 - abs(atr_pct - 4) * 12, 0, 100) if atr_pct is not None else None, 0.2),
    ])
    defensive_fit = weighted([
        (scores["macro"], 0.5),
        ((100 if below100 else (60 if below_ma20 else 20)) if below100 is not None else None, 0.3),
        ((100 if esc_count >= 2 else 60 if esc_count == 1 else 30) if esc_known > 0 else None, 0.2),
    ])
    cash_text = macro["cashGuide"]["text"]
    personas = [
        {
            "id": "trend", "name": "추세추종형", "fit": trend_fit,
            "situation": "20·60·100일선 정배열과 주봉 20주선 위에서 추세가 이어질 때",
            "entry": (f"{fmt_krw(entry1v)} 부근 분할 참고 · 최대 {max_weight if max_weight is not None else '미확인'}%" if entry1v is not None else "참고 가격대 미확인"),
            "stop": (f"손절 참고가 {fmt_krw(stopv)}" if stopv is not None else "손절 참고가 미확인"),
            "target": (f"1차 {fmt_krw(target1v)} · 2차 {fmt_krw(target2v)} 분할 참고" if (target1v is not None and target2v is not None) else "참고 목표 미확인"),
            "principle": "물타기·추격 금지, 20일선 아래 이탈 시 관점 재점검",
        },
        {
            "id": "contrarian", "name": "역발상 분할형", "fit": contrarian_fit,
            "situation": "RSI·%B·CCI가 과매도 구간까지 내려왔을 때",
            "entry": (f"1차 {fmt_krw(entry1v)} · 2차 {fmt_krw(entry2v)} 분할 참고" if (entry1v is not None and entry2v is not None) else "참고 가격대 미확인"),
            "stop": (f"손절 참고가 {fmt_krw(stopv)}" if stopv is not None else "손절 참고가 미확인"),
            "target": (f"1차 {fmt_krw(target1v)} 부근 분할 정리 참고" if target1v is not None else "참고 목표 미확인"),
            "principle": "극단 4/4 동시 충족 때만 소액 분할 · 물타기 금지",
        },
        {
            "id": "defensive", "name": "보수적 방어형", "fit": defensive_fit,
            "situation": "탈출 2단계 이상이거나 VIX·DXY·금리 압박이 겹칠 때",
            "entry": (f"현금 비중 가이드({cash_text}) 적용 · {fmt_krw(entry1v)} 이하에서만 30% 이하 소액 참고" if entry1v is not None else f"현금 비중 가이드({cash_text}) 적용"),
            "stop": (f"손절 참고가 {fmt_krw(stopv)}" if stopv is not None else "손절 참고가 미확인"),
            "target": (f"{fmt_krw(target1v)} 부근 분할 정리 참고" if target1v is not None else "참고 목표 미확인"),
            "principle": "물타기·추격 금지, 반등 시 분할 정리 후 하위 지지 재확인",
        },
    ]
    scorecard = {
        "donut": cons["donut"],
        "donutNote": "자체 산식 · 4관점 합의(가중)",
        "conclusion": concl_head,
        "conclusionSub": conclusion_sub,
        "perspectives": perspectives,
        "structure": structure,
        "personas": personas,
        "src": src("live", "자체 산식(지표 4관점 가중평균) · Upbit 일봉", daily_asof) if t else SRC_UNKNOWN,
    }

    # ── 시세·시장 카드 ──
    fx_usdkrw = ysym.get("usdkrw")
    fx_val = fx_usdkrw["price"] if fx_usdkrw else (fx_ecb.get("usdkrw") if fx_ecb else None)
    if fx_usdkrw:
        fx_src = src("live", "Yahoo Finance USD/KRW (지연 호가)", fx_usdkrw.get("date"))
        fx_pct = fx_usdkrw.get("changePct")
        fx_date = fx_usdkrw.get("date")
    elif fx_ecb and fx_ecb.get("usdkrw"):
        fx_src = src("live", "Frankfurter ECB 환율", fx_ecb.get("date"))
        fx_pct = pct_of(fx_ecb["usdkrw"], fx_ecb.get("usdkrwPrev"))
        fx_date = fx_ecb.get("date")
    else:
        fx_src, fx_pct, fx_date = SRC_SNAPSHOT, SNAP["btc"]["pct"], SNAPSHOT_AT
        fx_val = SNAP["btc"]["fx"]

    premium_pct = None
    if price is not None and usd_price is not None and fx_val:
        premium_pct = (price / (usd_price * fx_val) - 1.0) * 100.0

    quote_krw = None
    if ticker:
        quote_krw = {
            "price": ticker["price"], "change": ticker["change"], "changePct": ticker["changePct"],
            "prevClose": ticker["prevClose"], "open": ticker["open"], "high": ticker["high"], "low": ticker["low"],
            "vol24h": ticker["vol24h"], "val24h": ticker["val24h"],
            "high52w": ticker["high52w"], "high52wDate": ticker["high52wDate"],
            "low52w": ticker["low52w"], "low52wDate": ticker["low52wDate"],
            "at": ticker["tradeAt"],
            "src": src("live", "Upbit KRW-BTC", ticker["tradeAt"]),
        }
    elif t:
        quote_krw = {
            "price": t["price"], "change": None, "changePct": None, "prevClose": None,
            "open": daily[-1].o, "high": daily[-1].h, "low": daily[-1].l, "vol24h": daily[-1].v, "val24h": None,
            "high52w": None, "high52wDate": None, "low52w": None, "low52wDate": None,
            "at": f"{t['lastBarTime']} (일봉 종가)", "src": src("live", "Upbit 일봉 현재 봉", t["lastDate"]),
        }

    quote = {
        "krw": quote_krw,
        "usd": ({"price": usd_price, "changePct": usd_pct, "src": src("live", usd_src_label, usd_src_asof)} if usd_price is not None else None),
        "cgKrw": cg_price.get("krw") if cg_price else None,
        "fx": {"usdkrw": fx_val, "changePct": fx_pct, "date": fx_date, "src": fx_src},
        "premiumPct": premium_pct,
        "mcap": mcap_val,
        "vol24hUsd": vol24h_usd,
        "high24h": high24h_usd,
        "low24h": low24h_usd,
        "ath": ath_val,
        "athChangePct": ath_chg,
        "dominance": dom_val,
        "totalMcap": total_mcap,
        "totalMcapChangePct": total_mcap_chg,
        "src": market_src,
        "candleClose": t["price"] if t else None,
    }

    # 지수 그리드 (8개)
    def idx_live(key, name, dec=2):
        q = ysym.get(key)
        if not q:
            return None
        return {"key": key, "name": name, "value": q["price"], "changePct": q["changePct"], "date": q.get("date"),
                "src": src("live", "Yahoo Finance (지연 호가)", q.get("date")), "decimals": dec}

    indices = []
    snap_names = {"kospi": "코스피", "kosdaq": "코스닥", "nasdaq": "나스닥", "sp500": "S&P 500"}
    for key, name in [("kospi", "코스피"), ("kosdaq", "코스닥"), ("nasdaq", "나스닥"), ("sp500", "S&P 500"), ("dow", "다우존스")]:
        item = idx_live("spx" if key == "sp500" else key, name, 2)
        if item:
            item["key"] = key
        if item:
            indices.append(item)
        elif key in SNAP["indices"]:
            indices.append({"key": key, "name": name, "value": SNAP["indices"][key]["value"], "changePct": SNAP["indices"][key]["pct"],
                            "date": SNAPSHOT_DATE, "src": SRC_SNAPSHOT, "decimals": 2})
        else:
            indices.append({"key": key, "name": name, "value": None, "changePct": None, "date": None, "src": SRC_UNKNOWN, "decimals": 2})
    gold = idx_live("gold", "금 (COMEX 선물)", 1)
    indices.append(gold if gold else {"key": "gold", "name": "금 (COMEX 선물)", "value": None, "changePct": None, "date": None, "src": SRC_UNKNOWN, "decimals": 1})
    if ysym.get("dxy"):
        indices.append({"key": "dxy", "name": "달러인덱스", "value": dxy_val, "changePct": dxy_pct, "date": y_dxy.get("date"), "src": dxy_src, "decimals": 2})
    else:
        indices.append({"key": "dxy", "name": "달러인덱스", "value": dxy_val, "changePct": dxy_pct, "date": dxy_asof, "src": dxy_src, "decimals": 2})
    if fx_val is not None:
        indices.append({"key": "usdkrw", "name": "원/달러", "value": fx_val, "changePct": fx_pct, "date": fx_date, "src": fx_src, "decimals": 2})
    else:
        indices.append({"key": "usdkrw", "name": "원/달러", "value": None, "changePct": None, "date": None, "src": SRC_UNKNOWN, "decimals": 2})

    # ── 공포탐욕 ──
    fg_tabs = []
    # 1) 암호화폐 (자체 6축)
    crypto_tab = {
        "id": "crypto", "label": "암호화폐",
        "value": None, "state": "미확인", "valueTone": "muted",
        "compare": [{"label": l, "value": None, "state": "미확인", "tone": "muted"} for l in ("전일", "1주", "1개월", "1년")],
        "axes": [{"name": n, "value": None} for n in FG_AXIS_NAMES],
        "bars30": None, "rangeText": None, "stats": None, "refLine": None,
        "sourceLine": "업비트 BTC/KRW 일봉 6축 산출(임의 보정 없음)",
        "asOf": None, "unknownNote": None, "kind": "live", "src": SRC_UNKNOWN,
    }
    if daily and len(daily) >= 366:
        series = crypto_fg_series(daily)
        last = len(daily) - 1
        cur = series[last]
        if cur:
            crypto_tab["value"] = cur["composite"]
            st, tone = fg_state_of(cur["composite"])
            crypto_tab["state"], crypto_tab["valueTone"] = st, tone
            crypto_tab["axes"] = [{"name": n, "value": cur["axes"][i]} for i, n in enumerate(FG_AXIS_NAMES)]

            def pick(offset):
                p = series[last - offset] if last - offset >= 0 else None
                if not p:
                    return {"value": None, "state": "미확인", "tone": "muted"}
                s2, t2 = fg_state_of(p["composite"])
                return {"value": p["composite"], "state": s2, "tone": t2}

            crypto_tab["compare"] = [
                {"label": "전일", **pick(1)}, {"label": "1주", **pick(7)},
                {"label": "1개월", **pick(30)}, {"label": "1년", **pick(365)},
            ]
            bars = [series[k]["composite"] for k in range(last - 29, last + 1) if series[k]]
            if len(bars) == 30:
                crypto_tab["bars30"] = bars
            if bars:
                crypto_tab["stats"] = {"min": min(bars), "avg": round(sum(bars) / len(bars), 1), "max": max(bars)}
            crypto_tab["rangeText"] = f"{daily[last - 29].t[5:10]} → {daily[last].t[5:10]} · 30일"
            crypto_tab["asOf"] = daily[last].t[:10]
            crypto_tab["src"] = src("live", "Upbit 일봉 자체 6축 산출", daily[last].t[:10])
        else:
            crypto_tab["unknownNote"] = "일봉 366봉 이상 필요 — 현재 데이터로 산출 불가"
            crypto_tab["kind"] = "unknown"
    else:
        crypto_tab["unknownNote"] = "일봉 데이터 미확인 (Upbit 호출 실패)"
        crypto_tab["kind"] = "unknown"
    if fng and fng.get("points"):
        p = fng["points"]

        def pick_fng(i):
            if i < len(p):
                return f"{p[i][1]} {p[i][2]}"
            return "미확인"
        crypto_tab["refLine"] = (
            f"참고값 · Alternative.me 암호화폐 공포탐욕 {p[0][1]} ({p[0][2]}) · {p[0][0]} — "
            f"전일 {pick_fng(1)} · 1주 {pick_fng(7)} · 1개월 {pick_fng(30)} · 1년 {pick_fng(365)}"
        )
    else:
        crypto_tab["refLine"] = "참고값 · Alternative.me 암호화폐 공포탐욕: 미확인 (호출 실패)"
    fg_tabs.append(crypto_tab)

    # 2) 미국 CNN (실시간) — 실패 시 스냅샷
    if cnn:
        score = js_round(cnn["score"])
        rating = (cnn.get("rating") or "neutral").lower()
        state = CNN_RATING_KO.get(rating, "중립")
        comp_map = [("전일", cnn.get("prevClose")), ("1주", cnn.get("prevWeek")), ("1개월", cnn.get("prevMonth")), ("1년", cnn.get("prevYear"))]
        compare = []
        for label, v in comp_map:
            if v is None:
                compare.append({"label": label, "value": None, "state": "미확인", "tone": "muted"})
            else:
                rv = js_round(v)
                s2, t2 = fg_state_of(rv)
                compare.append({"label": label, "value": rv, "state": s2, "tone": t2})
        hist = cnn.get("hist") or []
        bars = [js_round(h[1]) for h in hist[-30:]]
        stats = {"min": min(bars), "avg": round(sum(bars) / len(bars), 1), "max": max(bars)} if bars else None
        range_txt = (f"{hist[-30][0][5:]} → {hist[-1][0][5:]} · 30일" if len(hist) >= 2 else None)
        raw_ts = cnn.get("timestamp") or ""
        as_of = iso_to_kst(raw_ts) or raw_ts
        as_of_date = iso_to_kst(raw_ts, "%Y-%m-%d")
        fg_tabs.append({
            "id": "cnn", "label": "미국 CNN",
            "value": score, "state": state, "valueTone": fg_tone_from_state(state),
            "compare": compare,
            "axes": [{"name": c["name"], "value": js_round(c["value"])} for c in (cnn.get("components") or [])],
            "bars30": bars if len(bars) == 30 else None,
            "rangeText": range_txt, "stats": stats, "refLine": None,
            "sourceLine": "CNN Business Fear & Greed (S&P 500 기준 · 7개 구성지표)",
            "asOf": as_of_date, "asOfFull": as_of, "unknownNote": None, "kind": "live",
            "src": src("live", "CNN Business Fear & Greed", as_of),
        })
    else:
        fg_tabs.append({
            "id": "cnn", "label": "미국 CNN",
            "value": SNAP["cnn"]["value"], "state": SNAP["cnn"]["state"], "valueTone": "neutral",
            "compare": [{"label": l, "value": None, "state": "미확인", "tone": "muted"} for l in ("전일", "1주", "1개월", "1년")],
            "axes": [], "bars30": None, "rangeText": None, "stats": None, "refLine": None,
            "sourceLine": "CNN Business Fear & Greed (S&P 500 기준)",
            "asOf": "2026-" + SNAP["cnn"]["date"], "unknownNote": "CNN 호출 실패 — 원본 스냅샷(2026-12-24, 49 중립)으로 표시",
            "kind": "snapshot", "src": SRC_SNAPSHOT,
        })

    # 3) 나스닥 (원본 스냅샷)
    fg_tabs.append({
        "id": "nasdaq", "label": "나스닥",
        "value": NASDAQ_FG_SNAPSHOT["value"], "state": NASDAQ_FG_SNAPSHOT["state"], "valueTone": "greed",
        "compare": [{"label": c["label"], "value": c["value"], "state": fg_state_of(c["value"])[0], "tone": fg_state_of(c["value"])[1]} for c in NASDAQ_FG_SNAPSHOT["compare"]],
        "axes": NASDAQ_FG_SNAPSHOT["axes"], "bars30": None,
        "rangeText": f"{NASDAQ_FG_SNAPSHOT['rangeText']} (원본 스냅샷에 일별 값 없음)",
        "stats": NASDAQ_FG_SNAPSHOT["stats"], "refLine": None,
        "sourceLine": NASDAQ_FG_SNAPSHOT["source"], "asOf": NASDAQ_FG_SNAPSHOT["asOf"], "unknownNote": None,
        "kind": "snapshot", "src": SRC_SNAPSHOT,
    })
    # 4) 코스피 / 5) 다우존스 — 미확인
    for tid, label in (("kospi", "코스피"), ("dow", "다우존스")):
        fg_tabs.append({
            "id": tid, "label": label,
            "value": None, "state": "미확인", "valueTone": "muted",
            "compare": [{"label": l, "value": None, "state": "미확인", "tone": "muted"} for l in ("전일", "1주", "1개월", "1년")],
            "axes": [{"name": n, "value": None} for n in FG_AXIS_NAMES],
            "bars30": None, "rangeText": None, "stats": None, "refLine": None,
            "sourceLine": "지수 일봉 미연결", "asOf": None,
            "unknownNote": "미확인 · 지수 1년 일봉 + 변동성 지수 6축 산출은 이번 버전에서 미연동",
            "kind": "unknown", "src": SRC_UNKNOWN,
        })
    feargreed = {"tabs": fg_tabs}

    # ── BTC 네트워크·파생 ──
    net_items = []
    if okx_funding:
        rate = okx_funding["rate"]
        rate_pct = rate * 100.0
        ann = rate * 3 * 365 * 100.0
        badge = "롱 쏠림 · 과열 주의" if rate_pct > 0.01 else ("숏 쏠림" if rate_pct < -0.01 else "중립")
        net_items.append({
            "key": "funding", "title": "펀딩비 (BTC-USDT 무기한)",
            "valueText": f"{rate_pct:+.4f}% / 8h",
            "badge": badge, "badgeTone": "warn" if rate_pct > 0.01 or rate_pct < -0.01 else "ok",
            "lines": [f"연환산 {ann:+.2f}% · 다음 정산 {epoch_kst(okx_funding['nextTime'], '%m-%d %H:%M')} KST"],
            "src": src("live", "OKX 파생 (BTC-USDT-SWAP)", epoch_kst(time.time())),
        })
    else:
        net_items.append({"key": "funding", "title": "펀딩비 (BTC-USDT 무기한)", "valueText": "미확인", "badge": "미확인", "badgeTone": "muted", "lines": ["OKX 파생 API 호출 실패"], "src": SRC_UNKNOWN})
    if okx_oi:
        net_items.append({
            "key": "oi", "title": "미결제약정 (OKX 무기한)",
            "valueText": f"{okx_oi['oiCcy']:,.0f} BTC",
            "badge": "OKX 파생", "badgeTone": "ok",
            "lines": [f"${okx_oi['oiUsd']/1e9:,.2f}B · 기준 {epoch_kst(okx_oi['ts'], '%m-%d %H:%M')} KST"],
            "src": src("live", "OKX 파생", epoch_kst(okx_oi["ts"])),
        })
    else:
        net_items.append({"key": "oi", "title": "미결제약정 (OKX 무기한)", "valueText": "미확인", "badge": "미확인", "badgeTone": "muted", "lines": ["OKX API 호출 실패"], "src": SRC_UNKNOWN})
    if okx_ls:
        r = okx_ls["ratio"]
        prev = okx_ls.get("prevRatio")
        badge = "롱 쏠림" if r >= 2 else ("숏 쏠림" if r < 1 else "균형")
        lines = [f"전일 {prev:.2f}" if prev else "전일 값 미확인", "OKX 상위 계좌 롱/숏 비율(일간)"]
        net_items.append({"key": "ls", "title": "롱/숏 계좌 비율", "valueText": f"{r:.2f}", "badge": badge, "badgeTone": "warn" if r >= 2 or r < 1 else "ok", "lines": lines,
                          "src": src("live", "OKX 파생 통계", epoch_kst(okx_ls["ts"]))})
    else:
        net_items.append({"key": "ls", "title": "롱/숏 계좌 비율", "valueText": "미확인", "badge": "미확인", "badgeTone": "muted", "lines": ["OKX 통계 API 호출 실패"], "src": SRC_UNKNOWN})
    if mempool:
        fees = mempool.get("fees")
        diff = mempool.get("difficulty")
        lines = []
        if mempool.get("height"):
            lines.append(f"최신 블록 높이 {mempool['height']:,}")
        if fees:
            lines.append(f"수수료 빠른 {fees.get('fastestFee')} · 30분 {fees.get('halfHourFee')} · 1시간 {fees.get('hourFee')} sat/vB")
        if diff:
            est = epoch_kst(diff["estimatedRetarget"] / 1000.0, "%m-%d %H:%M") if diff.get("estimatedRetarget") else "미확인"
            lines.append(f"난이도 조정 {diff['changePct']:+.2f}% · 진행 {diff['progressPct']:.1f}% · 남은 블록 {diff['remainingBlocks']} · 예상 {est} KST")
        net_items.append({"key": "mempool", "title": "BTC 네트워크", "valueText": (f"블록 {mempool['height']:,}" if mempool.get("height") else "부분 확인"),
                          "badge": "mempool", "badgeTone": "ok", "lines": lines, "src": src("live", "mempool.space", None)})
    else:
        net_items.append({"key": "mempool", "title": "BTC 네트워크", "valueText": "미확인", "badge": "미확인", "badgeTone": "muted", "lines": ["mempool.space 호출 실패"], "src": SRC_UNKNOWN})
    # 온체인(실현가격·LTH) — 무료·무키 API 없음
    net_items.append({
        "key": "onchain", "title": "온체인 실현가격 · LTH",
        "valueText": "미확인",
        "badge": "미확인", "badgeTone": "muted",
        "lines": [
            "무료·무키 공개 API 없음 (Glassnode·CryptoQuant 등 유료 데이터 필요)",
            f"원본 12-24 스냅샷 참고: 실현가격 ${SNAP['btc']['realized']:,} · LTH ${SNAP['btc']['realizedLth']:,} · 200주선 ${SNAP['btc']['ma200w']:,} / ${SNAP['btc']['ma200wHi']:,}",
        ],
        "src": SRC_UNKNOWN,
    })
    network = {"items": net_items}

    # ── 출처 목록 ──
    def st_of(k):
        s2 = status.get(k) or {}
        return s2

    sources = [
        {"name": "Upbit KRW-BTC — 현재가·24h 시·고·저·거래대금·52주 고저", "kind": "live" if ticker else "unknown",
         "asOf": (ticker or {}).get("tradeAt") if ticker else None, "note": "GET api.upbit.com/v1/ticker?markets=KRW-BTC"},
        {"name": "Upbit KRW-BTC — 일봉 730 · 주봉 200 · 월봉 60 · 60분봉 200", "kind": "live" if daily else "unknown",
         "asOf": daily[-1].t[:10] if daily else None, "note": "지표(MA·볼린저·RSI·스토캐스틱·CCI·ATR) 전부 서버 직접 계산"},
        {"name": "CoinGecko — BTC/USD 가격", "kind": "live" if cg_price else "unknown",
         "asOf": epoch_kst(cg_price["lastUpdatedAt"]) if (cg_price and cg_price.get("lastUpdatedAt")) else None,
         "note": "/simple/price (무료 호출 한도 429 시 직전 캐시 → CoinPaprika 폴백)"},
        {"name": "CoinGecko — BTC 시가총액·24h 거래대금·ATH·도미넌스", "kind": "live" if (cg_mkt or cg_glob) else "unknown",
         "asOf": epoch_kst(cg_glob["updatedAt"]) if (cg_glob and cg_glob.get("updatedAt")) else None,
         "note": "/coins/markets · /global (429 시 직전 캐시 → CoinPaprika 폴백)"},
        {"name": "CoinPaprika — BTC/USD·시가총액·도미넌스 (CoinGecko 폴백)", "kind": "live" if paprika else "unknown",
         "asOf": epoch_kst(paprika["updatedAt"]) if paprika else None, "note": "/tickers/btc-bitcoin · /global (무키)"}, 
        {"name": "Alternative.me — 암호화폐 공포탐욕 지수(현재+1년 이력)", "kind": "live" if fng else "unknown",
         "asOf": fng["points"][0][0] if (fng and fng.get("points")) else None, "note": "api.alternative.me/fng (참고값)"},
        {"name": "Frankfurter (ECB 환율) — DXY 산출 프록시·USD/KRW 폴백", "kind": "live" if fx_ecb else "unknown",
         "asOf": fx_ecb.get("date") if fx_ecb else None, "note": "ECB 일일 고시(일 1회) · Yahoo 실패 시 폴백"},
        {"name": "Yahoo Finance — VIX(^VIX)·미 10년물(^TNX)·S&P 500(^GSPC 1년)·나스닥·다우·코스피·코스닥·금(GC=F)·달러인덱스(DX-Y.NYB)·USD/KRW(KRW=X)",
         "kind": "live" if ysym else "unknown", "asOf": next((v.get("date") for v in ysym.values() if v.get("date")), None),
         "note": "무키 chart API · 지연 호가, 미국장 마감 기준일(VIX·금리·지수 조건 계산에 사용)"},
        {"name": "미 재무부 일일 고시 금리 — 10년물", "kind": "live" if treasury else "unknown",
         "asOf": treasury.get("date") if treasury else None, "note": "^TNX 실패 시 폴백 · 화면 병기"},
        {"name": "CNN Business Fear & Greed — 미국 주식 공포탐욕(점수·구성지표·30일)", "kind": "live" if cnn else "snapshot",
         "asOf": (iso_to_kst((cnn or {}).get("timestamp")) or SNAPSHOT_AT) if cnn else SNAPSHOT_AT, "note": "production.dataviz.cnn.io graphdata"},
        {"name": "OKX 파생 — 펀딩비·미결제약정·롱숏 계좌 비율", "kind": "live" if (okx_funding or okx_oi or okx_ls) else "unknown",
         "asOf": epoch_kst(time.time()), "note": "BTC-USDT-SWAP 공개 API"},
        {"name": "mempool.space — 블록 높이·수수료·난이도 조정", "kind": "live" if mempool else "unknown",
         "asOf": epoch_kst(time.time()), "note": "BTC 네트워크 공개 API"},
        {"name": "원본 스냅샷 (2026-12-24 21:10 KST) — 실패 항목 폴백 + 온체인·나스닥 6축 기준값", "kind": "snapshot",
         "asOf": SNAPSHOT_AT, "note": "실시간 아님 · 기준일 명시해 항상 구분 표시"},
        {"name": "온체인 실현가격·LTH", "kind": "unknown", "asOf": None, "note": "무료·무키 API 없음 — 미확인 처리"},
    ]

    meta = {
        "version": "2.0.0",
        "title": APP_TITLE,
        "builtAtKst": kst_str(now, "%Y-%m-%d %H:%M:%S KST"),
        "dayKst": now.strftime("%Y-%m-%d"),
        "disclaimerTop": DISCLAIMER_TOP,
        "disclaimerBottom": DISCLAIMER_BOTTOM,
        "errors": errors + [f"Yahoo 일부 심볼: {e}" for e in (yahoo.get("errors") or [])],
        "stale": stale,
        "snapshotAt": SNAPSHOT_AT,
        "liveSources": ["Upbit", "CoinGecko", "Alternative.me", "Frankfurter", "Yahoo Finance", "US Treasury", "CNN", "OKX", "mempool.space"],
    }

    return {
        "meta": meta,
        "quote": quote,
        "indices": indices,
        "hero": hero,
        "macro": macro,
        "checklist": checklist,
        "scorecard": scorecard,
        "feargreed": feargreed,
        "network": network,
        "chart": chart,
        "sources": sources,
    }


BUNDLE_KEY = "bundle_v2"


def build_and_save(force=False):
    src_values, status = refresh_sources(force=force)
    bundle = build_bundle(src_values, status)
    cache_set(BUNDLE_KEY, bundle)
    return bundle


# ───────────────────────────── 라우트 ─────────────────────────────

def _json_response(obj, max_bytes=192 * 1024):
    payload = json.dumps(obj, ensure_ascii=False, separators=(",", ":"))
    raw = payload.encode("utf-8")
    if len(raw) > max_bytes:
        # 안전장치: 차트 캔들 길이를 줄여 192KB 이하로 맞춘다 (정상 데이터면 여기까지 오지 않음)
        chart = obj.get("chart") if isinstance(obj, dict) else None
        if chart and isinstance(chart.get("series"), dict):
            for tf in ("60m", "M", "W"):
                s = chart["series"].get(tf)
                if s and isinstance(s.get("candles"), list):
                    s["candles"] = s["candles"][-100:]
            raw = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    resp = Response(raw, mimetype="application/json; charset=utf-8")
    resp.headers["Cache-Control"] = "no-store"
    resp.headers["X-Payload-Bytes"] = str(len(raw))
    return resp


@app.get("/")
def index():
    return send_from_directory(BASE_DIR, "index.html")


@app.get("/favicon.ico")
def favicon():
    return ("", 204)


@app.get("/api/load")
def api_load():
    """앱 시작 시 window.initialData 로 들어가는 안정적인 초기 데이터.
    SQLite 캐시의 마지막 번들을 그대로 돌려준다(매 호출 타임스탬프 변동 없음).
    캐시가 없을 때(첫 실행)만 한 번 실제 수집한다."""
    c = cache_get(BUNDLE_KEY)
    if c and isinstance(c.get("value"), dict) and c["value"].get("hero"):
        return _json_response(c["value"])
    try:
        bundle = build_and_save(force=True)
    except Exception as exc:
        traceback.print_exc()
        return _json_response({"meta": {"errors": [f"초기 수집 실패: {type(exc).__name__}: {exc}"], "title": APP_TITLE}}), 200
    return _json_response(bundle)


@app.get("/api/live")
def api_live():
    """실시간 갱신. force=1 이면 짧은 TTL(시세·Yahoo·CoinGecko 가격)을 강제 간격 내에서 다시 조회."""
    force = request_args_bool("force")
    try:
        bundle = build_and_save(force=force)
    except Exception as exc:
        traceback.print_exc()
        c = cache_get(BUNDLE_KEY)
        if c and isinstance(c.get("value"), dict):
            b = c["value"]
            b.setdefault("meta", {})["errors"] = [f"갱신 실패 — 이전 캐시 유지: {type(exc).__name__}: {exc}"]
            return _json_response(b)
        return _json_response({"meta": {"title": APP_TITLE, "errors": [f"갱신 실패: {type(exc).__name__}: {exc}"]}}), 200
    return _json_response(bundle)


def request_args_bool(name):
    from flask import request
    return (request.args.get(name) or "").lower() in ("1", "true", "yes")


@app.get("/api/health")
def api_health():
    return jsonify(ok=True, dataDir=DATA_DIR, time=kst_str(fmt="%Y-%m-%d %H:%M:%S KST"))


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "5077"))
    app.run(host="127.0.0.1", port=port, debug=False, threaded=True)
