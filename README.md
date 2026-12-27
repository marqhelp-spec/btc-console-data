# btc-console-data

**BTC 지표 콘솔**(토스 미니앱 `btc-console`)의 매크로 지표 정적 JSON 공급 레포입니다. (런타임 서버 0 · 0원)

- GitHub Actions `.github/workflows/macro-brief.yml` 이 10분마다 `macro.json` 을 갱신해 커밋합니다.
- **GitHub Pages** 설정: Settings → Pages → Source = `Deploy from a branch` · Branch = `main` · 폴더 `/ (root)`
- 앱이 읽는 주소: `https://marqhelp-spec.github.io/btc-console-data/macro.json`

## 수집 항목 (토스 WebView 에서 직접 호출 불가 — CORS 차단/서버 크롤링)
- `yahoo`: VIX(^VIX) · 미 10년물(^TNX) · S&P 500(^GSPC 1년) · 나스닥 · 다우 · 코스피 · 코스닥 · 금(GC=F) · 달러인덱스(DX-Y.NYB) · USD/KRW(KRW=X) + S&P/VIX 일별 이력
- `treasury`: 미 재무부 일일 고시 금리(10년물)
- `cnn`: CNN Business Fear & Greed
- `okx_ls`: OKX 롱/숏 계좌 비율(rubik)

## 수동 실행
Actions 탭 → `macro-brief` → Run workflow. 로컬 실행: `python3 scripts/build-macro-json.py --out macro.json --pretty`
(필요: `pip install requests==2.34.2 flask==3.1.3`)

실패 원칙: 4개 소스 전부 실패 시 파일을 덮어쓰지 않고 step 이 실패합니다(직전 정상 JSON 유지). 부분 실패는 `null` + `meta.errors`.
