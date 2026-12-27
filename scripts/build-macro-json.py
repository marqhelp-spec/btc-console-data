#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
build-macro-json.py — GitHub Actions + GitHub Pages 용 매크로 지표 JSON 생성기 (0원)

토스 WebView(정적 HTML/JS)에서 직접 호출할 수 없는 매크로 지표를 서버 쪽에서 모아
정적 JSON(macro.json)으로 발행한다. 계산·수집 로직은 btc-signal-miniapp/app.py 를
그대로 옮겨 둔 scripts/btc_core.py 의 fetch_* 함수를 재사용한다(값 가공 없음).

  · yahoo    : Yahoo Finance 차트(VIX ^VIX · 미 10년물 ^TNX · S&P 500 ^GSPC 1년 · 나스닥 · 다우 ·
               코스피 · 코스닥 · 금 GC=F · 달러인덱스 DX-Y.NYB · USD/KRW KRW=X + S&P/VIX 일별 이력)
  · treasury : 미 재무부 일일 고시 금리(10년물)  ← ^TNX 실패 시 폴백·병기
  · cnn      : CNN Business Fear & Greed (점수·구성지표·30일 이력)
  · okx_ls   : OKX 롱/숏 계좌 비율(rubik 통계 — 응답에 Access-Control-Allow-Origin 이 없어 브라우저 직접 호출 불가)

출력(macro.json):
  { "meta": { version, builtAtKst, builtAtMs, sources:[...], errors:[...] },
    "yahoo": {...}|null, "treasury": {...}|null, "cnn": {...}|null, "okx_ls": {...}|null }

실패 원칙: 값 지어내기 금지 — 실패한 소스는 null + meta.errors 에 사유. 4개 전부 실패하면
파일을 덮어쓰지 않고 exit 1(직전 정상 파일 유지).

사용:
  python3 scripts/build-macro-json.py --out macro.json --pretty
  python3 scripts/build-macro-json.py --out src/data/macro.fallback.json --pretty   # 앱 내장 폴백용
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import traceback
from datetime import datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import btc_core as core  # noqa: E402  (app.py 원본 로직)

KST = timezone(timedelta(hours=9))
VERSION = "1.0.0"
SOURCES = [("yahoo", core.fetch_yahoo), ("treasury", core.fetch_treasury), ("cnn", core.fetch_cnn), ("okx_ls", core.fetch_okx_ls)]


def try_fetch(name, fn, errors):
    t0 = time.time()
    try:
        val = fn()
        print(f"[ok]   {name} ({time.time() - t0:.2f}s)")
        return val
    except Exception as exc:  # noqa: BLE001
        msg = f"{name}: {type(exc).__name__}: {str(exc)[:160]}"
        errors.append(msg)
        print(f"[fail] {msg}", file=sys.stderr)
        traceback.print_exc()
        return None


def main() -> int:
    ap = argparse.ArgumentParser(description="macroe indicator JSON builder for btc-console (GitHub Pages)")
    ap.add_argument("--out", default="macro.json", help="output path (default: macro.json)")
    ap.add_argument("--pretty", action="store_true", help="indent=2 로 저장")
    ap.add_argument("--stdout", action="store_true", help="파일 대신 stdout 으로 출력")
    args = ap.parse_args()

    now = datetime.now(KST)
    errors: list[str] = []
    data = {
        "meta": {
            "version": VERSION,
            "builtAtKst": now.strftime("%Y-%m-%d %H:%M:%S KST"),
            "builtAtMs": int(time.time() * 1000),
            "sources": [k for k, _ in SOURCES],
            "errors": errors,
        },
    }
    for name, fn in SOURCES:
        data[name] = try_fetch(name, fn, errors)

    ok_count = sum(1 for k, _ in SOURCES if data.get(k) is not None)
    print(f"macro sources ok: {ok_count}/{len(SOURCES)}")
    if ok_count == 0:
        print("모든 매크로 소스 실패 — 파일을 쓰지 않고 종료합니다(직전 정상 파일 유지).", file=sys.stderr)
        return 1

    payload = json.dumps(data, ensure_ascii=False, indent=2 if args.pretty else None, separators=None if args.pretty else (",", ":"))
    if args.stdout:
        print(payload)
        return 0

    out_path = os.path.abspath(args.out)
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    tmp = out_path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(payload)
    os.replace(tmp, out_path)
    print(f"wrote {out_path} ({len(payload.encode('utf-8'))} bytes)")

    # 부분 실패 시에도 exit 0 (파일은 유효한 부분 JSON) — 실패 항목은 meta.errors·null 로 남는다.
    return 0


if __name__ == "__main__":
    sys.exit(main())
