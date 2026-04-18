# Upbit Async Algo Trading System

## 프로젝트 개요
업비트 Open API 기반 Python 알고리즘 트레이딩 시스템입니다. 실시간 전체 시장 감시(경량 1차 + 후보 정밀 2차), 점수형 전략, 리스크 엔진, 주문 안전장치, 상태 복구, 백테스트를 포함합니다.

기본 모드는 반드시 `dry-run`이며, `live`는 2단계 안전 플래그가 모두 맞을 때만 실제 주문이 허용됩니다.

## 기능 설명
- 비동기 `asyncio` 기반 엔진
- Upbit REST + WebSocket 동시 사용
- JWT Bearer 인증
- 전체 시장 경량 스캔 + 후보 승격 구조
- 전략: `trend_momentum_volume_score_v1`
- 리스크 엔진 분리 (포지션 수 제한, 손실 제한, 쿨다운, 스프레드/최소주문 필터)
- 주문 엔진 분리 (identifier, stale order 취소, dry-run/live 경로 분리)
- SQLite 저장소 (캔들/체결/호가/주문/포지션/점수 로그/상태)
- 백테스트 모드 + CSV/TXT 리포트

## 폴더 구조
```text
app/
  config/
  exchange/
  data/
  strategy/
  scoring/
  trader/
  risk/
  portfolio/
  execution/
  backtest/
  storage/
  monitoring/
  utils/
tests/
scripts/
main.py
.env.example
README.md
```

## 설치 방법
1. Python 3.11+ 준비
2. 의존성 설치
```bash
python -m venv .venv
source .venv/bin/activate  # Windows: .venv\\Scripts\\activate
pip install -r requirements.txt
```
3. 환경 변수 파일 생성
```bash
cp .env.example .env
```

## 환경변수 설명
주요 변수:
- `MODE`: `dry-run` | `live` | `backtest`
- `UPBIT_ACCESS_KEY`, `UPBIT_SECRET_KEY`
- `WATCH_MARKETS` (예: `KRW,BTC,USDT`)
- `NO_TRADE_MARKETS` (예: `KRW-BTC,KRW-ETH,KRW-DOGE`, 데이터 수집만 하고 주문 차단)
- `ENTRY_SCORE_THRESHOLD`
- `STOP_LOSS_PCT`, `TAKE_PROFIT_PCT`
- `POSITION_SIZE_PCT`, `MAX_POSITIONS`
- `SYMBOL_COOLDOWN_SEC`, `BLOCKED_HOURS`
- `DB_PATH`, `LOG_LEVEL`, `LOG_JSON`
- `LIVE_CONFIRM`, `LIVE_PHRASE_INPUT`

## dry-run 실행 방법
```bash
python main.py
```
`MODE=dry-run`일 때 실시간 수집/점수 계산/주문 엔진 로직은 동일하게 수행하고, 외부 주문 호출만 차단합니다.

## 데이터 스냅샷 저장 방법
```bash
python scripts/export_data_snapshot.py
```
생성 파일:
- `reports/snapshots/<timestamp>/summary.md`
- `reports/snapshots/<timestamp>/market_overview.csv`
- `reports/snapshots/<timestamp>/top_candidates.csv`
- `reports/snapshots/<timestamp>/top_candidates_1h_context.csv`
- `reports/snapshots/<timestamp>/accounts.json`
- `reports/snapshots/<timestamp>/open_orders.json`
- `reports/memory/trading_memory.json` (누적 메모리)

## backtest 실행 방법
```bash
python main.py --mode backtest
# 또는
python scripts/run_backtest.py
```
결과는 `backtest_reports/`에 CSV/TXT로 저장됩니다.

### 3개월 1분 리플레이 백테스트
```bash
python scripts/run_minute_replay_backtest.py --markets KRW-BTC,KRW-ETH,KRW-DOGE --days 90
```
- 1분봉 데이터를 과거 3개월치 수집한 뒤, 분 단위로 순차 재생하며 매수/미매수/청산을 판단합니다.
- 결과 파일:
  - `backtest_reports/replay/<timestamp>/<market>/*_replay_summary.csv`
  - `backtest_reports/replay/<timestamp>/<market>/*_replay_trades.csv`
  - `backtest_reports/replay/<timestamp>/<market>/*_replay_report.txt`

## live 실행 시 주의사항
기본값은 주문 차단입니다. 아래를 모두 만족해야 실주문이 나갑니다.
- `MODE=live`
- `LIVE_CONFIRM=true`
- `LIVE_PHRASE_INPUT`이 `LIVE_CONFIRM_PHRASE`와 정확히 일치

## 리스크 관리 설명
- 1회 주문 금액: 고정 금액 또는 총자산 비율
- 동시 보유 종목 수 제한
- 동일 종목 쿨다운
- 스프레드/최소주문 금액 필터
- 일일 손실 제한 / 연속 손실 제한
- stale order 자동 취소

## 전략 설명
`trend_momentum_volume_score_v1`
- 1시간봉: EMA20/EMA50 기반 상위 추세 확인
- 5분봉: 눌림 후 EMA20 재돌파, RSI, MACD, 거래량 급증
- 체결 매수 우위/호가 imbalance 보조 반영
- 점수 합산 후 임계치 이상일 때만 진입 검토

## 테스트 실행
```bash
pytest -q
```
포함 테스트:
- 인증 유틸
- 주문 수량 계산
- 점수 엔진
- 리스크 조건
- dry-run 동작
- 상태 복구
- 백테스트 기본 검증

## 보안/안전 원칙
- API 키/시크릿/JWT 로그 출력 금지
- 민감정보 마스킹 유틸 제공
- 기본값 `dry-run`
- `live` 이중 확인 플래그

## 향후 개선 항목
- WebSocket candle 채널 기반 증분 캔들 업데이트 고도화
- myOrder/myAsset 이벤트와 내부 포지션 완전 동기화
- Postgres/Parquet 저장소 플러그인
- 파라미터 스윕/워크포워드 백테스트 자동화
- 알림 채널(텔레그램/슬랙) 확장
- ML 점수 모델 인터페이스 구현
