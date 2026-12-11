#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
국내 증시 수급 대시보드 — data.json 실시간 자동 갱신
=====================================================

· 표준 라이브러리만 사용합니다 (pip install 불필요, GitHub Actions에서 3~5초).
· 네이버 금융 공개 엔드포인트에서 실시간 시세·수급·업종·순위를 받아
  index.html이 읽는 data.json 을 갱신합니다.
· 주말·휴장일에는 아무 것도 하지 않고 종료합니다(커밋 없음).
· 이미 있는 날짜 항목은 서사(context·articles·카드 문장 등)를 보존하고
  숫자(지수·수급·시세·지표)만 새 값으로 바꿉니다.
· 새 날짜는 실시간 데이터로 요약을 새로 만듭니다.
· 어떤 엔드포인트가 실패해도 스크립트는 죽지 않습니다(이전 값 유지 + 경고).

· 🗂 charts.json 분리(2026-11-25): 일봉(charts, 약 2.1MB)은 data.json 에서 빼
  `charts.json`({날짜: charts})에 따로 저장한다. 화면이 60초마다 다시 받는 본문이
  가벼워지고, index.html 은 차트가 필요할 때 ./charts.json 을 한 번만 받아 쓴다.
  data.json 에 charts 가 남아 있는 예전 형식도 읽어 charts.json 으로 옮긴다.

· 📈 차트 탭 고도화(2026-11-24): charts 에 거래량(vols·천주 단위)과 코스피·코스닥
  일봉 종가(index)를 함께 담아 화면이 거래량 서브차트와 RS(지수 대비 상대강도)를
  추정 없이 그린다. 주봉은 화면에서 날짜 기준으로 정확히 집계한다.

· 조건식 × 당일 수급 교집합: 일봉 120거래일(거래량 포함)을 메모리에서 계산해
  등록된 조건식(SCANNER_DEFS)마다 통과 + 거래대금 기준 이상 종목을 골라
  data.json 최신 날짜 항목에 담는다(첫 조건식 = '양매수 주도주').
  포착·관찰 종목의 차트 구조와 과거 유사 지점 5일 반응도 조건식마다 함께 담는다.
  새 조건식은 SCANNER_DEFS 에 항목 하나만 추가하면 대시보드에 자동으로 늘어난다.
  원본 조건식 문구(영웅문 원문)는 SCANNER_DEFS 의 rawRules·rawFormula·rawIntersection
  으로 함께 담기고, 화면의 `원본 조건식` 팝업이 그대로 보여준다.
  **저장은 암호문만**: 이 결과 전체(scanners·conditionHits·conditionScan·chartReactions)를
  `scannersEncrypted`(PBKDF2-SHA256 300k → AES-256-GCM) 한 덩어리로만 남긴다.
  키는 저장소 밖 `../.scanner_key` 또는 환경변수 SCANNER_KEY — 저장소(Public)에는 절대 적지 않는다.
  키가 없는 실행(GitHub Actions)은 스캔을 새로 저장하지 않고 기존 `scannersEncrypted`를 그대로 보존한다.
  (charts.stocks 는 [시,고,저,종] 4개 그대로 — 거래량은 charts.vols 에 종목코드별
   천주 단위 정수 배열로만 담는다. 조건식 스캔용 series 는 지금처럼 메모리에서만 쓴다)

· v1.50 데이터 4종(2026-12-10):
  (1) `krxAlerts` — 종목별 KRX 시장경보 단계·지정일·지정 전일 종가·거래정지 기준가(원).
      리포트가 `krxAlerts.items[]`({code,name,stage,since,baseClose})를 직접 넣어 확인값을 남길 수 있고,
      넣지 않으면 featuredStocks·watchlist·investorNews 문구의 단계 낱말로 자동 감지한다(이어 받기).
  (2) `sectorTimeline` — 장중(09:00~15:35) 10분 간격 주도 섹터 점유율 스냅샷(화면 시간 칩).
  (3) `watchlist[].flow`·`flowBadges` — 키움 세부 수급(투신·연기금·기관·외인) 순매수 배지.
  (4) `hotFlow` — [0198] 실시간 인기 1~20위 ∩ 키움 세부 수급(교차 배지).
  키움 표(kiwoom_flow·kiwoom_hot_rank)를 못 읽으면 (3)(4)는 키를 넣지 않는다 — 화면이 배지를 숨긴다.

사용법
  python3 scripts/update_market.py            # 자동 (주말·휴장일·거래시간 판단)
  python3 scripts/update_market.py --force    # 수동 강제 갱신 (workflow_dispatch)
  python3 scripts/update_market.py --charts-only     # data.json 은 두고 일봉만 재생성(charts.json)
  python3 scripts/update_market.py --scan-only [--date YYYY-MM-DD]  # 조건식 스캔만 재계산
  python3 scripts/verify_scan.py [--live]     # 스캔 결과 검증(정적/독립 재계산)
"""

from __future__ import annotations

import base64
import hashlib
import html as html_lib
import json
import math
import os
import re
import secrets
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

# ---------------------------------------------------------------- 기본 설정
KST = timezone(timedelta(hours=9))
ROOT = Path(__file__).resolve().parent.parent
DATA_PATH = ROOT / "data.json"
CHARTS_PATH = ROOT / "charts.json"       # 일봉(charts) 분리 파일 — data.json 은 60초마다 다시 받는 본문

API = "https://m.stock.naver.com/api"
POLL_BASE = "https://polling.finance.naver.com/api/realtime/domestic"
POLL = POLL_BASE + "/index"
FCHART = "https://fchart.stock.naver.com/sise.nhn"

UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36")

HEADERS = {
    "User-Agent": UA,
    "Referer": "https://m.stock.naver.com/",
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "ko-KR,ko;q=0.9,en;q=0.8",
    "Cache-Control": "no-cache",
}

MAX_DATES = 20          # 보관할 최대 거래일 수 (data.json 용량 관리)
CHART_DAYS = 130        # 일봉 조회 개수 (60일선·RSI·MACD 계산용)

# 전 종목 시세 인덱스(allStocks) — 📋 바로묻기가 상위 50 밖 종목도 찾도록
ALL_STOCK_CAP = 300     # 시장별 최대 종목 수 (KOSPI 300 + KOSDAQ 300)
ALL_MV_KEEP = 150       # 시가총액 상위 150위 안이면 거래대금과 무관하게 우선 포함
ALL_STOCKS_MARK = "__ALLSTOCKS_JSON__"   # data.json 한 줄 압축 저장용 자리표시자

# 차트(일봉) — 대시보드 모달의 📈 차트 탭이 쓰는 실측 일봉
CHARTS_DAYS = 120         # 종목당 보관 일봉 수(약 6개월 — 5·20·60일선 계산·주봉 24주·확대/축소에 충분)
CHARTS_MIN_BARS = 20      # 이보다 짧으면(신규상장·거래정지) 차트를 만들지 않는다
CHARTS_MARK = "__CHARTS_JSON__"
VOL_UNIT = 1000           # 거래량 저장 단위(주) — 천주 단위로 반올림해 담는다(용량 3,000KB 상한)
CHARTS_MAX_BYTES = 2_880_000   # charts 압축 본문 상한 — 넘으면 거래량(vols)을 빼고 저장한다
INDEX_SYMBOLS = (("KOSPI", "코스피"), ("KOSDAQ", "코스닥"))   # RS(상대강도) 기준 지수

# 주도 섹터 점유율(sectorDominance) — 화면 막대·카드 (모수 = 당일 등락률 +2% 이상 종목 거래대금)
RISE_MIN_PCT = 2.0       # 모수에 넣는 최소 당일 등락률(%) — 2026-11-23 사용자 확정("바꿔줘")
                         #   +1.99%는 제외, +2.00%는 포함 (이상 기준)
DOM_TOP = 3              # 기본 주도 섹터 수
DOM_TOP_MAX = 4          # 4번째 섹터 점유율이 DOM_FOURTH_SHARE 이상이면 4개까지
DOM_FOURTH_SHARE = 5.0   # 4번째 섹터를 넣는 최소 점유율(%) — 테마 통합 후 8~9% 테마가 10% 문턱에
                         #   걸려 개별이슈로 사라지던 문제로 10.0 → 5.0 (2026-11-23 사용자 지적)
DOM_STOCKS = 5           # 섹터 카드에 담는 종목 수(거래대금 순)
DOM_IND_STOCKS = 6       # 개별이슈 카드에 담는 종목 수

# ── 시총 대비 회전율(2026-11-27) — 화면의 「자금순 | 회전율순」 전환 ───────────────
# 거래대금은 큰 종목이 늘 이기므로, 같은 수급을 **시가총액 대비 거래대금**으로도 본다.
# 초소형 품절주(시총 300억에 거래대금 200억 = 회전율 66%)가 섹터 회전율을 통째로
# 왜곡하지 않도록 집계 모수에 **거래대금 TURNOVER_MIN_VALUE억 이상**을 둔다.
TURNOVER_MIN_VALUE = 300     # 회전율 집계 최소 거래대금(억) — 이 미만 종목은 분자·분모 모두 제외
                             #   100 → 300 (2026-11-27 사용자 확정 — 초소형 품절주 잡음 제거)
                             #   ※ 회전율 카드는 실행 시각과 무관하게 항상 300억 고정
                             #     (2026-12-02 복원 — 시간대별 하한은 조건식·52주 후보에만)
TURNOVER_STOCKS = 5          # 회전율순 종목 목록 크기(섹터 카드 한 칸)
TURNOVER_SECTOR_MAX = 4      # 회전율순으로 보여줄 섹터 수(막대·카드는 4개까지)
TURNOVER_SECTOR_MIN_COUNT = 2  # 회전율순 섹터 최소 종목 수 — 1종목짜리 섹터는 순위에서 뺀다

# ── 시간대별 거래대금 하한 (2026-12-02 사용자 확정) ─────────────────────────────
# 300억 고정 하한은 09~10시대에 아직 거래대금이 쌓이지 않은 그날의 주도주를 놓친다.
#   09:00~09:59 → 100억 · 10:00~12:59 → 200억 · 13:00 이후(정규장 마감·애프터) → 300억 유지
# 조건식 4종(눌림 후 재돌파·종가베팅 핵심·주도돌파 100점·주도섹터 대장주)과 52주 일봉
# 후보(edge_candidate_codes)가 이 값을 쓰고, 13:00 이후와 마감 뒤에는 기존 300억 그대로다.
# 회전율 집계(TURNOVER_MIN_VALUE)는 이 하한을 쓰지 않는다 — 회전율 카드는 300억 고정
# (2026-12-02: 회전율 카드만 300억 고정으로 복원, 조건식·52주 후보는 시간대별 유지).
VALUE_FLOOR_MORNING = 100     # 09:59까지 (장 시작 직후)
VALUE_FLOOR_MIDDAY = 200      # 10:00~12:59
VALUE_FLOOR_DAY = 300         # 13:00~ (2026-11-27 정한 기준 유지)
VALUE_FLOOR = VALUE_FLOOR_DAY  # 실행 시각 기준 값 — set_value_floor(now)가 정한다


def value_floor_at(now) -> int:
    """실행 시각(now)의 최소 거래대금(억) — 09:59까지 100 · 12:59까지 200 · 13:00부터 300."""
    hm = now.hour * 60 + now.minute
    if hm < 10 * 60:
        return VALUE_FLOOR_MORNING
    if hm < 13 * 60:
        return VALUE_FLOOR_MIDDAY
    return VALUE_FLOOR_DAY

# ── NXT 프리마켓(08:00~08:50) — 장전 탭 「🌅 NXT 프리장 수급」 카드 ───────────────
# 정규장 집계(sectorDominance·allStocks)와 완전히 분리된 preMarket 블록만 갱신한다.
# 소스: 네이버 polling API 의 overMarketPriceInfo(tradingSessionType=PRE_MARKET)
PRE_MARKET_START = 8 * 60        # 08:00 KST
PRE_MARKET_END = 8 * 60 + 50     # 08:50 KST (NXT 프리마켓 종료)
# 프리장 섹터 점유율의 모수도 정규장과 같은 방식으로 상승 종목만 잡는다(+1%↑) —
#   전체 체결을 모수로 쓰면 하락 대형주(SK하이닉스 -1.33% 등)의 거래대금이 섹터 1위를 만드는 착시가 생긴다.
#   정규장은 +2%↑ 이지만 프리장은 표본이 적고 변동성이 커서 +1%↑ 로 둔다(2026-11-27 사용자 확정 "1+2 조합").
PRE_RISE_MIN_PCT = 1.0           # 프리장 모수 최소 등락률(%) — +0.99% 제외, +1.00% 포함
PRE_VALUE_TOP = 10               # 거래대금 상위 종목 수(프리장 전체 체결 기준)
PRE_RISE_TOP = 10                # 상승률 상위 종목 수
PRE_SECTOR_TOP = 5               # 점유율 막대 섹터 수
PRE_SECTOR_STOCKS = 3            # 섹터 카드에 담는 종목 수
PRE_TAIL_MIN_SHARE = 3.0         # 나머지 섹터를 묶을 최소 섹터 점유율(%) — 이보다 작으면 개별이슈
PRE_MIN_VALUE = 0.3              # 상승률 상위 후보 최소 프리장 거래대금(억) — 잡음 제거
PRE_REASON_CODES = 18            # 상승 사유(뉴스 헤드라인)를 붙일 최대 종목 수
PRE_REASON_LEN = 52              # 사유 문장 길이 상한(글자)
PRE_QUOTE_WORKERS = 10           # 프리장 시세 병렬 스레드 수

# ── 기관·외국인 연속 순매수(investorStreak) + 종목 뉴스 악재 스캔 ────────────────
# 599종목을 매번 긁으면 갱신이 느려진다 — 화면에 실제로 노출되는 종목(주도 섹터 카드·
# 관찰 5선·조건식 포착)만 병렬로 받는다. 실패한 종목은 배지만 빠지고 나머지는 그대로.
INVESTOR_TREND_URL = API + "/stock/{code}/trend"        # itemCode·bizdate·foreignerPureBuyQuant·organPureBuyQuant
INVESTOR_NEWS_URL = API + "/news/stock/{code}"          # [{items:[{title, body, mobileNewsUrl, datetime, officeName}]}]
INVESTOR_TIMEOUT = 4          # 종목당 타임아웃(초)
INVESTOR_WORKERS = 12         # 병렬 수집 스레드 수 (27종목×2요청 ≈ 2.6초)
INVESTOR_MAX_CODES = 48       # 한 실행에서 수집할 최대 종목 수(갱신 시간 상한)
INVESTOR_DAYS = 10            # trend API 가 주는 최근 거래일(최대 10)
INVESTOR_RECENT = 5           # recent5 에 담는 거래일 수
INVESTOR_MIN_STREAK = 2       # 배지를 붙이는 최소 연속 일수
INVESTOR_TTL_MIN = 30         # 연속매수 캐시 유효 시간(분) — 순매수 수량은 하루 한 번 바뀐다
NEWS_TTL_MIN = 15             # 뉴스 캐시 유효 시간(분)
NEWS_COUNT = 3                # 종목당 수집 기사 수

# 종목 뉴스에 섞여 오는 무관 기사 — 제목에 종목명이 없을 때만 이 단어로 거른다.
# (아파트 분양 홍보·견본주택 안내처럼 그 종목과 상관없는 부동산 기사)
NEWS_JUNK_WORDS = (
    "분양", "모델하우스", "견본주택", "청약", "입주자모집",
    "아파트", "오피스텔", "파크밸리", "단독주택",
)

# 악재 키워드 — 종목 뉴스 제목·요약에서 찾는다(사전에 없는 단어는 만들지 않는다)
NEWS_BAD_WORDS = (
    "유상증자", "전환사채", "CB", "BW", "신주인수권", "3자배정", "횡령", "배임",
    "투자경고", "투자주의환기", "거래정지", "감사의견", "실적쇼크",
    "관리종목", "불성실공시", "상장폐지", "파산", "회생절차",
    "압수수색", "경영권분쟁", "무상감자", "감자결정", "소송",
    "리콜", "단기과열", "공매도과열", "목표가하향",
)
# 영문 약어는 단어 경계로만 — 'CBE'·'BWTS' 같은 낱말 안에서는 잡지 않는다
NEWS_BAD_ASCII = {
    "CB": r"(?<![A-Za-z0-9])CB(?![A-Za-z0-9])",
    "BW": r"(?<![A-Za-z0-9])BW(?![A-Za-z0-9])",
}

# ── 실전 테마 매핑 ─────────────────────────────────────────────────────────────
# 네이버 업종명(`기계`·`화장품`·`소프트웨어` …)은 같은 테마를 여러 업종으로 찢어 놓는다.
# 그래서 수급이 로봇·보안·중국(소비)에 몰려도 `기계`·`소프트웨어`·`화장품`이 작은 조각으로
# 흩어져 `개별이슈`에 묻혔다. **등락률 기준(+2% 이상)과 모수는 그대로 두고 분류 이름만** 실전
# 테마로 바꾼다 — 테마에 없는 종목은 네이버 업종명을 그대로 쓴다.
#   · 로봇      : 기계 업종의 로봇주 + 다른 업종으로 빠진 로봇주 (이름에 로봇/로보틱스 포함 자동)
#   · 보안      : 사이버·정보보안주 (네이버 업종이 소프트웨어·IT서비스 등으로 흩어져 있다)
#   · 양자암호  : 양자내성암호(PQC)·양자키분배(QKD) 관련주 (통신장비·컴퓨터와주변기기·IT서비스 등으로 찢어져 있다)
#   · 원전      : 원전 기자재·계측·정비 (기계·전기유틸리티·에너지장비·우주항공과국방 등으로 찢어져 있다)
#   · 전력기기  : 전선·변압기·차단기·전력망 기자재 (네이버 업종 `전기장비`에 ESS·커패시티와
#                 한 칸에 섞여 있다 — 2026-12-02 분리)
#   · 2차전지    : 셀·소재·장비 밸류체인 (전기제품·화학·전자장비·석유와가스로 찢어져 있다)
#   · 중국·소비 : 화장품 업종 전체 + 엔터·미디어 / 여행·카지노·면세
# 테마는 서로 합치지 않고 **한 종목 = 한 테마**만 갖는다(2026-11-30 사용자 확정 — 4개 독립 테마).
ROBOT = "로봇"
SECURITY = "보안"
QUANTUM = "양자암호"
POWER = "전력기기"
NUCLEAR = "원전"
BATTERY = "2차전지"
CHINA_CONSUMER = "중국·소비"
THEME_NAMES = (ROBOT, SECURITY, QUANTUM, POWER, NUCLEAR, BATTERY, CHINA_CONSUMER)


def _norm_name(name) -> str:
    """종목명 비교용 — 공백 제거·대문자 (GKL·JYP Ent. 같은 표기 차이 흡수)."""
    return re.sub(r"\s+", "", str(name or "")).upper()


# 로봇 — 이름에 로봇/로보틱스가 없어 자동 매칭이 안 되는 로봇주(부품·감속기·로봇비전 포함)
ROBOT_NAMES = {
    "에이엘로봇", "로보티즈", "레인보우로보틱스", "휴림로봇", "코스모로보틱스", "두산로보틱스",
    "유일로보틱스", "티로보틱스", "에스피지", "현대무벡스", "제닉스로보틱스", "고영",
    "빅웨이브로보틱스", "삼현", "클로봇", "씨메스", "케이엔알시스템", "엔젤로보틱스",
    "뉴로메카", "로보스타", "에스비비테크", "로킷헬스케어", "피앤에스로보틱스", "아이로보틱스",
}
# 보안 — 사이버·정보보안(네이버 업종: 소프트웨어·IT서비스·통신장비 등으로 분산)
#   2026-11-30: 양자암호로 뺀 `아톤`·`드림시큐리티`는 이 명단에서 제거(1종목 1테마),
#   누락돼 있던 `에스넷`(네트워크·보안 인프라)·`라닉스`(영상보안 반도체)를 보강.
#   `이스트소프트`는 알약(보안)보다 AI·SW 재료로 움직여 네이버 업종(소프트웨어)을 그대로 둔다.
SECURITY_NAMES = {
    "안랩", "지니언스", "지슨", "한싹", "라온시큐어", "샌즈랩", "파수", "파수AI", "시큐브",
    "윈스", "모니터랩", "시큐레터", "이글루", "이글루코퍼레이션", "케이사인",
    "한국정보인증", "카티스", "인스웨이브", "에스넷", "라닉스",
}
# 양자암호 — 양자내성암호(PQC)·양자키분배(QKD)·양자통신 장비·인증
#   (네이버 업종: 통신장비·소프트웨어·컴퓨터와주변기기·IT서비스·상업서비스와공급품으로 분산)
QUANTUM_NAMES = {
    "엑스게이트", "아이씨티케이", "한국첨단소재", "케이씨에스", "우리로", "코위버",
    "드림시큐리티", "시큐센", "아톤",
}
# 원전 — 원전 기자재·계측·정비 (전력기기 대형주는 `전기장비` 업종을 그대로 둔다)
#   2026-12-02: 전력기기 독립 테마로 빼면서 `보성파워텍` 은 NUCLEAR_NAMES 에서 제거(1종목 1테마).
NUCLEAR_NAMES = {
    "두산에너빌리티", "한전기술", "한전KPS", "우리기술", "비에이치아이", "우진", "우진엔텍",
    "일진파워", "서전기전", "에너토크", "한신기계", "오르비텍", "태웅", "SNT에너지",
}
# 전력기기 — 전선·변압기·차단기·전력망 기자재 (네이버 업종 `전기장비` 한 칸에 ESS·커패시티와 섞여 있다)
#   2026-12-02 사용자 요청: "KBI메탈·대원전선·가온전선·산일전기·LS ELECTRIC·효성중공업·
#   HD현대일렉트릭·일진전기·제룡전기·대한전선·보성파워텍·광명전기·세명전기·제일전기공업 등을
#   독립 실전 테마로" — 같은 전기장비 안의 지주(LS)·전선(LSelectric에너지)·기자재(선도전기·
#   제룡산업·제일일렉트릭)까지 포함해 전력망 밸류체인을 한 묶음으로 본다.
#   (비나텍·서진시스템처럼 ESS·커패시티 성격은 넣지 않는다 — 2차전지·전기장비로 남긴다.)
POWER_NAMES = {
    "KBI메탈", "대원전선", "가온전선", "산일전기", "LS ELECTRIC", "효성중공업",
    "HD현대일렉트릭", "일진전기", "제룡전기", "대한전선", "보성파워텍", "광명전기",
    "세명전기", "제일전기공업", "LS", "선도전기", "LS에코에너지", "제룡산업",
    "제일일렉트릭",
}
# 2차전지 — 셀·양극/음극/분리막/전해질 소재·장비·재활용 밸류체인
BATTERY_NAMES = {
    "LG에너지솔루션", "삼성SDI", "SK이노베이션", "에코프로", "에코프로비엠", "포스코퓨처엠",
    "엘앤에프", "에코프로머티", "엔켐", "코스모신소재", "나노신소재", "대주전자재료", "천보",
    "더블유씨피", "피엔티", "성일하이텍", "새빗켐", "광무", "중앙첨단소재", "레이크머티리얼즈",
    "이수스페셜티케미컬", "SK아이이테크놀로지", "롯데에너지머티리얼즈",
}
# 중국·소비 — 엔터·미디어 / 여행·카지노·면세 (화장품은 업종 전체를 아래에서 묶는다)
CHINA_CONSUMER_NAMES = {
    "스튜디오드래곤", "CJ ENM", "CJ CGV", "하이브", "에스엠", "JYP Ent.", "와이지엔터테인먼트",
    "디어유", "노랑풍선", "모두투어", "참좋은여행", "파라다이스", "GKL", "롯데관광개발",
    "호텔신라", "실리콘투", "마녀공장", "아모레퍼시픽",
    "아모레G", "한국화장품", "한국콜마", "코스맥스", "코스메카코리아", "에이피알", "달바글로벌",
}
ROBOT_SET = {_norm_name(n) for n in ROBOT_NAMES}
SECURITY_SET = {_norm_name(n) for n in SECURITY_NAMES}
QUANTUM_SET = {_norm_name(n) for n in QUANTUM_NAMES}
POWER_SET = {_norm_name(n) for n in POWER_NAMES}
NUCLEAR_SET = {_norm_name(n) for n in NUCLEAR_NAMES}
BATTERY_SET = {_norm_name(n) for n in BATTERY_NAMES}
CHINA_CONSUMER_SET = {_norm_name(n) for n in CHINA_CONSUMER_NAMES}
CHINA_CONSUMER_SECTORS = {"화장품"}   # 네이버 업종 `화장품`은 통째로 중국·소비


def theme_of(name, sector) -> str:
    """종목 하나의 표시 분류 — 실전 테마가 있으면 테마명, 없으면 네이버 업종명.

    한 종목은 한 테마에만 들어간다(1종목 1테마 — 명단이 겹치면 위쪽 테마가 이긴다).
    순서: 로봇(이름 자동) → 양자암호 → 보안 → 전력기기 → 원전 → 2차전지 → 중국·소비 → 네이버 업종.
    """
    key = _norm_name(name)
    if key in ROBOT_SET or "로봇" in key or "로보틱스" in key:
        return ROBOT
    if key in QUANTUM_SET:
        return QUANTUM
    if key in SECURITY_SET:
        return SECURITY
    if key in POWER_SET:
        return POWER
    if key in NUCLEAR_SET:
        return NUCLEAR
    if key in BATTERY_SET:
        return BATTERY
    if key in CHINA_CONSUMER_SET or str(sector or "") in CHINA_CONSUMER_SECTORS:
        return CHINA_CONSUMER
    return str(sector or "")

# 조건식 × 당일 수급 교집합 — 키움 조건식 A·B·C·D·E + 거래대금 300억 이상
#   2026-12-04(v1.24) 사용자 확정 — "조건식 포착종목에 너무 많은 종목이 픽된다, 필터를 걸어야"
#   → 조건식마다 고유 특성에 맞는 필터를 따로 둔다(아래 SCAN_/TREND_/EDGE_/LEADER_ 상수).
SCAN_MIN_VALUE = 300      # 조건식 기본 교집합 최소 거래대금(억 원) — 6종 모두 300억(눌림목 150억)
SCAN_FETCH = 130          # 스캔용 일봉 조회 개수(보관 120봉에 여유를 둔다)
SCAN_KEYS = ("scanners", "conditionHits", "conditionScan", "chartReactions")
# 조건식 필터 세대 — 조건식별 맞춤 필터 기준을 바꿀 때마다 올린다.
#   마지막 스캔의 값과 다르면 다음 실행에서 스캔을 한 번 다시 만든다(scan_needs_rebuild).
SCAN_FILTER_VER = "v1.55"      # 2026-12-11 — 7번째 `파워 종가베팅`(10점 만점·1,200억 보정) · 이름 변경

# ── 종가베팅 핵심 지표 — 52주 신고가·앞전 매물대 소화·오후장 수급 ────────────────
#   2026-11-24 사용자 확정: "종가매매 핵심 2가지(4번 오후장 돈 유입/분봉 우상향,
#   6번 52주 신고가 근접·앞전 매물대 소화)"를 대시보드에 추가한다.
#   · 52주 신고가는 일봉 250거래일이 필요해 전 종목(120봉)으로는 계산할 수 없다
#     → 거래대금 300억 이상 + 관찰·카드 종목만 260거래일 일봉을 따로 받아 계산한다
#   · 오후장 수급은 장중 분봉 실측(네이버 fchart 분봉) — 13:00 이전에는 계산하지 않는다
SCAN_BARS = 260           # 52주 계산용 일봉 조회 수(250거래일 + 여유)
HIGH52_BARS = 250         # 52주 = 약 250거래일
SHELF_DAYS = 60           # 앞전 매물대 = 최근 60거래일 최대 거래량일
EDGE_MIN_VALUE = 300      # 종가베팅 핵심 교집합 최소 거래대금(억 원)
EDGE_REL_MIN = 2.0        # '지수 대비 강세' 기준(%p) — 종목 등락률 − 소속 지수 등락률
# ── 조건식별 맞춤 필터 (2026-12-04 v1.24 사용자 확정) ──────────────────────────
#   "각 조건식별로 특성이 달라서 조건식별로 조건을 달아야 된다" — 6종이 서로 다른 자리를
#   노리는 만큼 거래대금·등락률·주도섹터·고점 이탈을 조건식마다 다르게 잡는다.
#   · 당일 고점 대비 값 = 마지막 봉(당일) 고가 대비 현재가 — 장대 윗꼬리(고점에서 밀린) 제외
#   · 주도섹터 순위 = 그날 sectorDominance 점유율 순위(1위부터) + 회전율 상위 섹터를 이어 붙임
# ── 양매수 주도주 (2026-12-10 v1.53 — 세력꿈틀이 자리) ─────────────────────────
#   "외국인과 기관이 같은 날 함께 사는 주도섹터 상승주" — 수급이 두 주체에서 겹치는 자리만.
DUAL_MIN_VALUE = 300           # 양매수 주도주 교집합 최소 거래대금(억 원)
DUAL_SECTOR_TOP = 3            # 당일 주도섹터 상위 3개 테마 안
DUAL_CHG_RANGE = (1.5, 15.0)   # 당일 등락률 +1.5%~+15%(싱겁거나 과열된 자리 제외)
DUAL_HIGH_GAP = -3.5           # 당일 고점 대비 -3.5% 이내(윗꼬리 제외)
DUAL_MAX_AGE_DAYS = 6          # 수급 기준일이 6일 넘게 오래되면 판정하지 않는다(연휴 여유)

# ── 파워 종가베팅 (2026-12-11 v1.55) — 7번째 조건식(id: donjari-closing-scan) ────────
#   @detailcpbetting '돈자리' 종가베팅 화면(12/7~10 후보)을 역추적해 옮긴 자리.
#   2026-12-11 사용자 확정:
#    (1) 이름 `돈자리 종배` → `파워 종가베팅` (id 는 호환을 위해 그대로 둔다)
#    (2) 거래대금 하한 1,500억 → 1,200억 — 우리 allStocks 는 KRX 단일 거래대금이라
#        NXT 통합 1,500억(원작 기준)을 KRX 기준으로 낮춰 잡는다(한국피아이엠 1,322억 · 로보티즈 1,209억)
#    (3) 8점 → 10점 만점 감점제. 7점↑ 🟢 최우선 / 5~6점 🟡 후보 / 4점↓ ⚪ 약함
DONJARI_ID = "donjari-closing-scan"   # 7번째 조건식 id(이름만 바뀌었다 — 성적표 이력은 이름 별칭으로 잇는다)
DONJARI_NAME = "파워 종가베팅"
DONJARI_SCORE_BASE = 10        # 기본 10점에서 위험 요인만큼 깎는다(0~10)
DONJARI_MIN_VALUE = 1200       # 교집합 하한 — 하루 거래대금 1,200억 이상(NXT 통합 1,500억 급)
DONJARI_PREF_VALUE = 1600      # 우대 기준 — 1,600억 미만은 -1점
DONJARI_SECTOR_TOP = 8         # 당일 주도섹터 상위 8개 테마 안(상위 5개 밖은 -1점)
DONJARI_SECTOR_PREF = 5        # 점수 우대 — 이 밖이면 -1점
DONJARI_TAIL_GAP = -4.0        # 고가 밀착 — 당일 고점 대비 -4% 이내(윗꼬리 4%↓)
DONJARI_TAIL_STEP = (-8.0, -12.0)   # 윗꼬리 -8%↓ -2점 · -12%↓ -3점
DONJARI_CHG_STEPS = (3.0, 7.0, 10.0)   # 당일 상승 강도 — +3% 미만 -3 · +3~7% -2 · +7~10% -1 · +10%↑ 0
DONJARI_VOL_DROP = 1.0         # 전일 대비 거래량비 — 1.0 미만이면 -1점(거래 줄어든 종가)
DONJARI_OVERHEAT = 45.0        # 20일선 이격 과열 — +45%↑ -1점
DONJARI_OVERHEAT_FREE_CHG = 10.0   # 당일 +10%↑ 상승이면 과열 감점 면제(오늘 벌어진 이격은 돌파 추세로 본다)
DONJARI_TOP = 12               # 화면 표시 상위 종목 수(점수 → 당일 상승 → 거래대금 순)
DONJARI_GRADES = ((7, "🟢 최우선", "best"), (5, "🟡 후보", "mid"))
DONJARI_GRADE_WEAK = ("⚪ 약함", "weak")

# ── 눌림 후 재돌파 (2026-12-10 v1.53 — 추세지속주 자리) ───────────────────────
#   "강한 거래대금으로 고점을 만든 뒤 1~3일 쉬고, 그 고점을 거래량과 함께 다시 넘는 자리".
REBREAK_MIN_VALUE = 300        # 눌림 후 재돌파 교집합 최소 거래대금(억 원)
REBREAK_HI_BARS = 6            # 단기 고점을 찾는 창(오늘을 뺀 최근 5거래일 중 최고 고가)
REBREAK_ADJ = (1, 3)           # 고점 이후 눌림 일수
REBREAK_HI_VALUE = 300         # 고점일 거래대금 하한(억 원) — '강한 거래대금으로 만든 고점'
REBREAK_PULL = (-12.0, -2.0)   # 눌림 폭(고점 종가 대비) — 너무 얕거나(안 쉼) 무너진 자리 제외
REBREAK_VOL_X = 1.2            # 재돌파 거래량 = 최근 5일 평균의 1.2배 이상
REBREAK_CHG_RANGE = (3.0, 15.0)  # 당일 등락률 +3%~+15%
REBREAK_HIGH_GAP = -3.0        # 당일 고점 대비 -3% 이내
REBREAK_MAX_SPREAD = 20.0      # 과열 이격 제외 — 5·20일선 이격 20% 이상은 뺀다
INVESTOR_FETCH_MAX = 48        # 조건식이 필요로 하는 수급을 한 실행에서 새로 받을 최대 종목 수
INVESTOR_FETCH_WORKERS = 8     # 수급 조회 병렬 수
EDGE_SECTOR_TOP = 3           # 종가베팅 핵심 — 당일 주도섹터 상위 3개 테마 안
EDGE_CHG_RANGE = (3.0, 15.0)  # 종가베팅 핵심 — 당일 등락률 +3%~+15%
EDGE_HIGH_GAP = -3.0          # 종가베팅 핵심 — 당일 고점 대비 -3% 이내(윗꼬리 제외)
EDGE_OVERHEAT_CHG = 20.0      # 종가베팅 핵심 — +20% 이상 극단 과열은 제외(실전 기준 · v1.53)
# ── 종가베팅 시장 경계 배지 (2026-12-10 v1.53) ────────────────────────────────
#   "지수가 밀리거나 FOMC·CPI·동시만기 같은 큰 이벤트가 걸린 날엔 종배를 작게" —
#   화면이 종가베팅 핵심 위에 경계 배지를 띄우는 기준이다(판정 조건이 아니라 안내).
GUARD_INDEX_DROP = -1.0        # 코스피 또는 코스닥이 -1.0% 이하일 때
# ── 조건식 전체 장세 가드 (2026-12-11 v1.54) ───────────────────────────────────
#   "안 좋은 장엔 매매 줄이기"(사용자 12-11 06:29) — 3대 기준을 조건식 7종 전체에 적용.
#   ① 추세 이탈: 코스피·코스닥 중 하나라도 5·20일선 역배열(5일선 < 20일선)
#   ② 급락·수급 이탈: 당일 -1.5% 이하 또는 코스피+코스닥 외인·기관 동반 순매도 -3,000억 이상
#   ③ 대형 매크로 이벤트: FOMC·CPI·동시만기 등 당일/전일(오늘·내일 일정 + 동시만기 자동 판정)
#   1개 ⚠️ 주의(비중 절반) · 2개↑ 🛑 경계(컷 강화·관망) — 포착 판정은 건드리지 않는 안내다.
PULSE_DROP = -1.5              # ② 당일 지수 급락 기준(%)
PULSE_DUAL_SELL = -3000        # ② 외인+기관 동반 순매도 합(억 원, 코스피+코스닥)
PULSE_EVENT_WORDS = ("FOMC", "CPI", "PCE", "동시만기", "선물·옵션 만기", "옵션만기",
                     "금리 결정", "기준금리", "연준", "리밸런싱", "고용보고서", "GDP")
PULSE_TEXT = {1: "⚠️ 주의 · 비중 절반 권장", 2: "🛑 경계 · 컷 강화·관망 권장"}
GUARD_EVENT_STARS = 3          # 오늘·내일 일정의 중요도 ★★★ 이상
GUARD_EVENT_WORDS = ("FOMC", "CPI", "PCE", "고용", "실업", "금리", "연준", "동시만기",
                     "만기", "선물·옵션", "리밸런싱", "청약", "선거", "관세", "GDP")
LEADER_HIGH_GAP = -4.0        # 주도섹터 대장주 — 당일 고점 대비 -4% 이내
PULLBACK_SECTOR_DAYS = 5      # 급등후 눌림목 — 최근 5거래일 이내 주도섹터 이력
EDGE_NEAR_PCT = 10.0      # 52주 신고가 '근접' 기준(고점 대비 -10% 이내)
EDGE_DEEP_MAX = 160       # 250거래일 일봉을 받을 최대 종목 수(갱신 시간 상한)
PM_START_MIN = 13 * 60          # 오후장 시작 13:00
PM_JUDGE_MIN = 13 * 60 + 30     # 오후장 비중 판정 시작 13:30 (30분 이상 쌓인 뒤)
PM_END_MIN = 15 * 60 + 30       # 정규장 마감 15:30
PM_SHARE_MIN = 30.0       # '오후장 유입' 기준 — 13:00 이후 거래대금 비중(%)
PM_MAX_FETCH = 40         # 한 실행에서 분봉을 받을 최대 종목 수(오후장 판정 후보 우선)
# 시각이 안 되어 일부러 판정하지 않는 상태(대기) — 이때만 'pending'으로 목록에 남는다.
# 분봉을 못 받은 '미측정'은 대기와 다르다: 대기로 통과시키면 끝나고도 대기 표시가 남는다.
PM_WAIT_STATES = ("오전장 진행 중", "오후장 초반", "휴장")
PM_MISS_STATE = "분봉 미측정"   # 분봉 조회 실패·한도 초과 — 판정 불가(통과 아님)
SCAN_REFRESH_MIN = 25     # 오후장 판정 중 스캔을 다시 계산하는 간격(분)

# ── 주도돌파 100점 (2026-11-27) — 승률·기대수익이 높은 쪽을 100점으로 채점 ──────
#   2026-11-27 사용자 요청: "승률 기대수익이 높은쪽으루볼수있는 조건식쪽에 추가해주고
#   100점만점 으로 해서 몇점정도 될지도 표시해줘" — 같은 날 120거래일 D+1 백테스트에서
#   정배열 + 강한 상승(레인보우로보틱스 정배열 +8%↑ → D+1 62.5% · 평균 +2.30%)이
#   반도체 단순 반등(50% · -1.33%)·눌림(30%)보다 나왔던 결과를 조건식으로 옮긴다.
BREAKOUT_MIN_VALUE = 300  # 당일 거래대금 교집합(억 원)
BREAKOUT_TOP = 7          # 점수 내림차순 상위 종목 수 — 15 → 7 (v1.24, 상위 5~7종목만)
BREAKOUT_WIN_BARS = 120   # D+1 승률 백테스트 창(거래일)
BREAKOUT_STRONG = 5.0     # 1차 유사 강세일 — 정배열 + 당일 +5% 이상
BREAKOUT_STRONG_WIDE = 3.0  # 표본이 모자랄 때 2차 기준 — 정배열 + 당일 +3% 이상
BREAKOUT_MIN_SAMPLES = 3  # 이보다 적으면 더 넓은 기준으로 다시 센다
BREAKOUT_CAP = {"lead": 40, "trend": 25, "win": 25, "flow": 10}   # 100점 배분(2026-11-27 개편)
BREAKOUT_MIN_SCORE = 51   # 목록에 올릴 최소 점수 — 51점 초과(52점 이상)만
#   2026-11-27 사용자 요청 2차: "주도 40 · 정배열 25 · 승률 25 · 수급 10" 배점으로 바꾸고
#   목록은 51점 초과만 남긴다. 2026-12-04(v1.24) 표시 종목을 점수 상위 7종목까지로 줄인다.
#   · 커트라인은 51점 그대로 — 80점으로 올려 봤더니 12-03 실측 최고 점수가 58점이라
#     목록이 항상 비었다(배점상 80점은 사실상 도달 불가). 정예는 '상위 7종목' 컷이 맡는다.
# ── 급등후 눌림목 (2026-11-28) — 11/27 무료강의 '눌림 매매'를 조건식으로 ────────
#   2026-11-28 사용자 요청: "2(급등후 눌림목) 추가해주고 조건식이 점점 늘어서 한화면에
#   안나오는데 한화면에서 선택해서 종목 볼수 있게 구성해줘" — 강의 노트의 "급등 후 반등
#   없이 빠진 종목은 지지선, 고점 대비 -5~10%권에서 2~3% 반등을 한 번 준다", "재료 후
#   5일 이내 장대양봉", "눌림 종배는 거래대금이 무조건 줄어야 함"을 종가베팅(다음 날
#   오전 반등) 관점의 조건식으로 옮긴다. 11/27 실측: 안랩 -7.4% · 지니언스 -10.0% ·
#   마녀공장 -8.4%가 이 규칙으로 포착된다.
#   2026-11-28 사용자 요청 2차: "급등후 눌림목이 2~5거래일이나 6~7거래일이나 똑같지 않나" —
#   급등일 창을 2~5 → 2~7거래일로 넓힌다(11/27 포착 3종목 → 6종목: 지니언스·안랩·마녀공장·
#   JYP Ent.·에스엠·스튜디오드래곤). 화면에는 종목명 옆에 '며칠 전 급등' 배지를 붙여
#   2~5거래일(기본 창)과 6~7거래일(확대 창)을 한눈에 구분한다.
#   2026-11-28 사용자 요청 3차: "정배열을 조건으로 넣어줘 그리고 이평선 이격도도 체크할수 있어?"
#   — 단기 이평 정배열(5>10>20)을 필수 조건 E로 넣고, 종목마다 이평선 이격도를 실어
#   화면 칩·모달로 보여준다.
#   2026-11-28 사용자 요청 4차(#14018): "이격도가 종가기준이 아니고 이평선끼리 이격도로 바꿔줘"
#   — 이격도는 종가 대비가 아니라 **이평선끼리의 벌어짐**이다.
#     5·10  = (5이평 − 10이평) ÷ 10이평 × 100
#     10·20 = (10이평 − 20이평) ÷ 20이평 × 100
#     5·20  = (5이평 − 20이평) ÷ 20이평 × 100
#   `이격과열`은 5·20 이격 20%↑(5일선과 20일선이 20% 이상 벌어진 자리).
PULLBACK_MIN_VALUE = 150      # 당일 거래대금 교집합(억 원) — 100 → 150 (v1.24, 눌림일 거래량 감소 감안)
PULLBACK_SURGE_MIN = 10.0     # 급등일 종가 등락률 하한(%)
PULLBACK_SURGE_GAP = (2, 7)   # 급등일 위치 — 오늘을 뺀 2~7거래일 전(강의 '5일 룰'을 7거래일로 넓힘)
PULLBACK_DROP_RANGE = (-10.0, -4.0)   # 최근 10거래일 고점 대비 눌림 폭(%), 안쪽이면 통과
                                      #   -11~-4 → -10~-4 (v1.24 — 너무 깊게 빠진 자리는 뺀다)
PULLBACK_HIGH_DAYS = 10       # 눌림 기준 고점 창(거래일, 오늘 고가 포함)
PULLBACK_MA20_TOL = 0.97      # 20일선 지지 — 오늘 종가가 20이평의 97% 이상
PULLBACK_MA_TRIPLE = (5, 10, 20)      # 필수 조건 E — 단기 이평 정배열(5 > 10 > 20)
PULLBACK_MA_OVERHEAT = 20.0   # 5·20 이격((5이평−20이평)÷20이평) 과열 기준(%) — 이 이상이면 '이격과열'
# ── 주도섹터 대장주 (2026-11-30) — 주도 섹터 안에서 거래대금이 가장 큰 1~3위만 ────
#   2026-11-30 사용자 요청: "👑 주도섹터 대장주 조건식 추가" — 주도 섹터(점유율 상위 3~4개)와
#   시총 대비 회전율 상위 섹터(2종목↑) 안에서 거래대금 1~3위이면서 당일 300억↑ · +3.0%↑인
#   종목만 '그 섹터의 대장주'로 본다. 네이버 증권 실시간 검색 상위 30에 들면 검색 순위를
#   이유 줄에 함께 적는다(조회 실패는 빈 맵 — 검색 순위 없이 계산).
#   과거 날짜는 그날 sectorDominance(화면 카드와 같은 종목·같은 순서)만으로 같은 기준을 다시
#   세어 1회 백필한다 — 네이버 실시간 검색 순위는 그날 값이 없으므로 비운다.
LEADER_ID = "sector-leader"
LEADER_NAME = "주도섹터 대장주"
LEADER_MIN_VALUE = 300        # 당일 거래대금 교집합(억 원)
LEADER_MIN_CHG = 3.0          # 당일 등락률 하한(%)
LEADER_SECTOR_RANK = 3        # 섹터 내 거래대금 순위 상한(1~3위)
LEADER_TOP = 15               # 목록 상한 — 거래대금 내림차순
LEADER_SEARCH_SIZE = 30       # 네이버 실시간 검색 상위 N(그 안의 순위만 안다)
LEADER_SEARCH_URL = "https://m.stock.naver.com/api/stocks/searchTop/all"
PULLBACK_WIN_BARS = 120       # D+1 승률 백테스트 창(거래일)
MINUTE_URL = FCHART + "?symbol={code}&timeframe=minute&count=400&requestType=0"

# 조건식(scanners) 잠금 — data.json 에는 암호문만 남기고 평문 키는 저장하지 않는다.
# 키는 저장소 **밖** 파일(/workspace/kr-market-project/.scanner_key) 또는 환경변수만 쓴다.
# (Public 저장소이므로 index.html·이 스크립트·워크플로 어디에도 비밀번호를 적지 않는다)
SCAN_ENC_KEY = "scannersEncrypted"
SCAN_ITER = 300000                      # PBKDF2-SHA256 반복 (웹 프런트와 같아야 한다)
SCAN_KEY_PATH = ROOT.parent / ".scanner_key"

WARNINGS: list[str] = []


def log(*args) -> None:
    print(*args, flush=True)


def warn(msg: str) -> None:
    WARNINGS.append(msg)
    print(f"  ! {msg}", flush=True)


# ---------------------------------------------------------------- HTTP 유틸
def get_text(url: str, encoding: str = "utf-8", timeout: int = 12, tries: int = 3):
    """URL 본문을 문자열로. 실패하면 None (예외로 죽지 않음)."""
    last = None
    for attempt in range(tries):
        try:
            req = urllib.request.Request(url, headers=HEADERS)
            with urllib.request.urlopen(req, timeout=timeout) as res:
                return res.read().decode(encoding, "replace")
        except Exception as exc:            # noqa: BLE001 - 네트워크 오류 전부 흡수
            last = exc
            time.sleep(0.5 * (attempt + 1))
    warn(f"요청 실패 {url.split('?')[0]} ({type(last).__name__})")
    return None


def get_json(url: str, timeout: int = 12, tries: int = 3):
    text = get_text(url, "utf-8", timeout, tries)
    if text is None:
        return None
    try:
        return json.loads(text)
    except Exception:                       # noqa: BLE001
        warn(f"JSON 파싱 실패 {url.split('?')[0]}")
        return None


# ---------------------------------------------------------------- 숫자/포맷
def to_int(value):
    """'1,234' / '+2,758' / '-1,561' / 1234 → int, 실패 시 None."""
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return int(value)
    s = str(value).strip().replace(",", "").replace("+", "")
    if s in ("", "-", "N/A"):
        return None
    try:
        return int(float(s))
    except ValueError:
        return None


def to_float(value):
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    s = str(value).strip().replace(",", "").replace("+", "").replace("%", "")
    if s in ("", "-", "N/A"):
        return None
    try:
        return float(s)
    except ValueError:
        return None


def comma(n) -> str:
    if n is None:
        return "—"
    return f"{int(round(n)):,}"


def eok_text(v) -> str:
    if v is None:
        return "—"
    return f"{int(v):+,}억"


def turnover_text(eok_value) -> str:
    """억 원 숫자 → '7,866억' / '4.0조'."""
    if eok_value is None:
        return "—"
    v = float(eok_value)
    if v >= 10000:
        return f"{v / 10000:.1f}조"
    if v >= 1000:
        return f"{int(round(v)):,}억"
    if v >= 10:
        return f"{int(round(v))}억"
    return f"{v:.1f}억"


def hangeul_turnover(stock: dict) -> str:
    """네이버가 주는 '7,196억원' / '1조 1,829억원' → '7,196억' / '1조 1,829억'."""
    raw = stock.get("accumulatedTradingValueKrwHangeul")
    if raw:
        return str(raw).replace("원", "").strip()
    value = to_int(stock.get("accumulatedTradingValueRaw"))
    if value:
        return turnover_text(value / 1e8)
    return "—"


def pct_text(v) -> str:
    if v is None:
        return "—"
    return f"{v:+.2f}%"


# ---------------------------------------------------------------- 업종 그룹
GROUP_RULES = [
    ("semi", ("삼성전자", "SK하이닉스", "SK스퀘어", "한미반도체", "DB하이텍", "이오테크닉스",
              "주성엔지니어링", "원익", "리노공업", "HPSP", "티씨케이", "솔브레인",
              "동진쎄미켐", "네패스", "제주반도체", "에이디테크놀로지", "가온칩스",
              "에이피알", "유진테크", "피에스케이", "케이씨텍", "월덱스", "하나머티리얼즈")),
    ("parts", ("삼성전기", "LG이노텍", "대덕전자", "비에이치", "이수페타시스", "심텍",
               "해성디에스", "코리아써키트", "인터플렉스", "엘컴텍", "티엘비")),
    ("enter", ("CJ ENM", "JYP", "에스엠", "하이브", "YG", "스튜디오드래곤", "하나투어",
               "모두투어", "롯데관광", "호텔신라", "파라다이스", "제주항공", "진에어",
               "티웨이", "강원랜드", "초록뱀", "에이스토리", "콘텐트리중앙", "쇼박스",
               "키이스트", "SM", "F&F", "삼화네트웍스", "판타지오", "iMBC", "아이엠비씨")),
    ("robot", ("로봇", "두산로보틱스", "레인보우로보틱스", "에이엘로봇", "휴림로봇",
               "유진로봇", "클로봇", "로보티즈", "로보스타")),
    ("bio", ("바이오", "제약", "셀트리온", "유한양행", "알테오젠", "HLB", "SK바이오팜",
             "삼천당제약", "한미약품", "종근당", "대웅제약", "녹십자", "휴젤", "메디톡스")),
]

GROUP_LABEL = {
    "semi": "반도체",
    "parts": "전자부품",
    "enter": "엔터·여행",
    "robot": "AI로봇",
    "bio": "바이오",
    "etc": "기타",
}

ETF_PREFIX = ("KODEX", "TIGER", "ARIRANG", "ACE ", "PLUS ", "HANARO", "KBSTAR",
              "RISE ", "SOL ", "TIME ", "BNK", "히어로즈", "마이다스", "WON ", "파워")


_RANGE_HM = re.compile(r"\d{1,2}:\d{2}[^~\n]{0,16}~[^~\n]{0,16}\d{1,2}:\d{2}")


def _retime(text, hm):
    """'종목 시세 10:44 · 업종 등락 10:50 기준' → 현재 시각으로.

    · '18:00~06:00'·'12/3 08:50~12/4 08:50'처럼 **구간**을 이루는 시각은 스냅샷 시각이
      아니라 거래 세션 시간이다 — 실행 시각으로 덮으면 없던 시간이 생긴다(2026-12-07).
    · 그래서 '~'로 이어진 시각 두 개는 한 덩어리로 보고 그대로 둔다.
    """
    if not text or not hm:
        return text
    s = str(text)
    protected = [m.span() for m in _RANGE_HM.finditer(s)]

    def swap(m):
        for start, end in protected:
            if start <= m.start() and m.end() <= end:
                return m.group(0)
        return hm

    return re.sub(r"(?<!\d)\d{1,2}:\d{2}(?!\d)", swap, s)


def _card_key(name: str) -> str:
    """'방송·엔터' → '방송' — 업종명과 앞 두 글자로 맞춘다."""
    return re.sub(r"[^가-힣A-Za-z]", "", str(name or ""))[:2]


def _hm_minutes(hm):
    """'16:30' → 990분. 시각이 없거나 형식이 다르면 None."""
    m = re.search(r"(\d{1,2}):(\d{2})", str(hm or ""))
    if not m:
        return None
    hour, minute = int(m.group(1)), int(m.group(2))
    if hour > 23 or minute > 59:
        return None
    return hour * 60 + minute


def session_window(window):
    """'10:00~16:30' → ('10:00', '16:30'). 형식이 다르면 (None, None)."""
    m = re.search(r"(\d{1,2}:\d{2})\s*~\s*(\d{1,2}:\d{2})", str(window or ""))
    if not m:
        return None, None
    return m.group(1), m.group(2)


def closed_at(window, stamp_hm):
    """세션 마감 시각을 지난 실행이면 마감 시각('16:30'), 아직이면 None.

    마감된 세션에 실행 시각(예: 20:27)을 찍으면 실제로 없던 시각의 종가
    ('20:27 종가')를 표기하게 되므로, 표기는 세션 마감 시각으로 고정한다.
    """
    _start, end = session_window(window)
    stamp_min, end_min = _hm_minutes(stamp_hm), _hm_minutes(end)
    if stamp_min is None or end_min is None:
        return None
    return end if stamp_min > end_min else None


def _freeze_text(text, hm):
    """마감된 세션의 시간 표기를 마감 시각으로 고정 — '20:27 기준' → '16:30 마감 기준'."""
    if not text or not hm:
        return text
    out = _retime(text, hm)
    return re.sub(r"(\d{1,2}:\d{2})\s*(?:장전|장중|장후|마감\s*)?기준",
                  lambda m: f"{m.group(1)} 마감 기준", out)


def _freeze_block(value, hm):
    """세션 블록(문자열·목록·딕트) 안의 시간 표기를 마감 시각으로 고정."""
    if isinstance(value, str):
        return _freeze_text(value, hm)
    if isinstance(value, list):
        return [_freeze_block(v, hm) for v in value]
    if isinstance(value, dict):
        return {k: _freeze_block(v, hm) for k, v in value.items()}
    return value


def _is_turnover_card(card: dict) -> bool:
    """cmain이 업종 등락률이 아니라 거래대금(조·억)을 보여주는 카드인지."""
    if re.search(r"[조억]", str(card.get("cmain") or "")):
        return True
    return "자금" in str(card.get("csub") or "")


INDUSTRY_SHORT = {
    "방송과엔터테인먼트": "방송·엔터",
    "호텔,레스토랑,레저": "호텔·레저",
    "반도체와반도체장비": "반도체",
    "디스플레이장비및부품": "디스플레이",
    "전자장비와기기": "전자장비",
    "생명과학도구및서비스": "바이오",
    "건강관리장비와용품": "헬스케어",
    "무역회사와판매업체": "유통",
    "음식료품": "음식료",
    "전기제품": "전기제품",
    "운송장비·부품": "운송장비",
    "종이와목재": "종이목재",
    "기계·장비": "기계",
    "IT서비스": "IT서비스",
    "통신서비스": "통신",
    "오락·문화": "엔터",
}


def short_industry(name: str) -> str:
    """카드 헤더용 짧은 업종명 — '방송과엔터테인먼트' → '방송·엔터'."""
    n = str(name or "").strip()
    if n in INDUSTRY_SHORT:
        return INDUSTRY_SHORT[n]
    n2 = n.replace(",", "·")
    if len(n2) > 10:
        parts = [p for p in n2.split("·") if p]
        if len(parts) >= 2:
            return parts[0][:6] + "·" + parts[1][:4]
        return n2[:8]
    return n2


def group_key(name: str) -> str:
    plain = str(name).replace(" ", "").upper()
    for key, words in GROUP_RULES:
        for word in words:
            if word.replace(" ", "").upper() in plain:
                return key
    return "etc"


def is_etf(name: str) -> bool:
    upper = str(name).upper()
    if any(upper.startswith(prefix.upper()) for prefix in ETF_PREFIX):
        return True
    return any(word in name for word in ("레버리지", "인버스", "선물", "합성"))


# ---------------------------------------------------------------- 수집
def fetch_index(market: str):
    """KOSPI / KOSDAQ 실시간 지수."""
    data = get_json(f"{POLL}/{market}")
    if not data or not data.get("datas"):
        return None
    idx = data["datas"][0]
    return {
        "market": market,
        "name": idx.get("stockName") or market,
        "value": idx.get("closePrice"),
        "chg": to_float(idx.get("fluctuationsRatioRaw") or idx.get("fluctuationsRatio")),
        "diff": to_int(idx.get("compareToPreviousClosePriceRaw")),
        "open": idx.get("openPrice"),
        "high": idx.get("highPrice"),
        "low": idx.get("lowPrice"),
        "prevClose": to_int(idx.get("closePriceRaw")) - (to_int(idx.get("compareToPreviousClosePriceRaw")) or 0)
        if to_int(idx.get("closePriceRaw")) is not None else None,
        "volume": idx.get("accumulatedTradingVolume"),
        "turnover_eok": (to_int(idx.get("accumulatedTradingValueRaw")) or 0) / 1e8 or None,
        "status": idx.get("marketStatus"),
        "traded_at": idx.get("localTradedAt"),
    }


def fetch_realtime_stocks(codes):
    """여러 종목 실시간 시세 (KRX 정규장 기준 · 30개씩 묶어 요청)."""
    out = {}
    codes = [str(c) for c in codes if c]
    for i in range(0, len(codes), 30):
        chunk = codes[i:i + 30]
        data = get_json(f"{POLL_BASE}/stock/" + ",".join(chunk))
        for d in (data or {}).get("datas") or []:
            code = d.get("itemCode")
            price = to_int(d.get("closePriceRaw"))
            diff = to_int(d.get("compareToPreviousClosePriceRaw")) or 0
            exchange = (d.get("stockExchangeType") or {}).get("nameKor") or ""
            out[code] = {
                "code": code,
                "name": d.get("stockName"),
                "market": "KOSPI" if "코스피" in exchange else ("KOSDAQ" if "코스닥" in exchange else exchange),
                "price": price,
                "open": to_int(d.get("openPriceRaw")),
                "high": to_int(d.get("highPriceRaw")),
                "low": to_int(d.get("lowPriceRaw")),
                "chg": to_float(d.get("fluctuationsRatioRaw")),
                "volume": to_int(d.get("accumulatedTradingVolumeRaw")),
                "value_eok": (to_int(d.get("accumulatedTradingValueRaw")) or 0) / 1e8 or None,
                "mv_eok": _mcap_eok(d.get("marketValueFullRaw") or d.get("marketValueRaw")),
                "prevClose": (price - diff) if price is not None else None,
                "traded_at": d.get("localTradedAt"),
            }
    return out


def fetch_trend(market: str):
    """투자자별 당일 누적 순매수 (억 원)."""
    data = get_json(f"{API}/index/{market}/trend")
    if not isinstance(data, dict):
        return None
    return {
        "market": market,
        "bizdate": data.get("bizdate"),
        "individual": to_int(data.get("personalValue")),
        "foreign": to_int(data.get("foreignValue")),
        "institution": to_int(data.get("institutionalValue")),
    }


def fetch_industries():
    data = get_json(f"{API}/stocks/industry")
    groups = (data or {}).get("groups") or []
    rows = []
    for g in groups:
        rate = to_float(g.get("changeRate"))
        if rate is None or float(g.get("totalCount") or 0) < 3:
            continue
        rows.append({
            "no": g.get("no"),
            "name": g.get("name"),
            "chg": rate,
            "rise": to_int(g.get("riseCount")) or 0,
            "fall": to_int(g.get("fallCount")) or 0,
            "total": to_int(g.get("totalCount")) or 0,
        })
    rows.sort(key=lambda x: x["chg"], reverse=True)
    return rows


def fetch_industry_stocks(no):
    data = get_json(f"{API}/stocks/industry/{no}?page=1&pageSize=30")
    return (data or {}).get("stocks") or []


def fetch_rank(kind: str, market: str, size: int = 40):
    data = get_json(f"{API}/stocks/{kind}/{market}?page=1&pageSize={size}")
    return (data or {}).get("stocks") or []


def fetch_market_values(market: str, pages=(1, 2, 3)):
    out = []
    for page in pages:
        data = get_json(f"{API}/stocks/marketValue/{market}?page={page}&pageSize=100")
        out.extend((data or {}).get("stocks") or [])
    return out


def fetch_sector_map():
    """종목코드 → 업종(짧은 이름). 네이버 업종 그룹 79개 목록에서 종목을 모은다."""
    data = get_json(f"{API}/stocks/industry?page=1&pageSize=100")
    groups = [g for g in (data or {}).get("groups") or [] if g.get("no") is not None]
    if not groups:
        return {}

    def one(group):
        rows = []
        total = to_int(group.get("totalCount")) or 0
        pages = 2 if total > 100 else 1
        for page in range(1, pages + 1):
            got = (get_json(f"{API}/stocks/industry/{group['no']}?page={page}&pageSize=100", tries=1) or {})
            rows.extend(got.get("stocks") or [])
        return group.get("name") or "", rows

    mapping: dict[str, str] = {}
    with ThreadPoolExecutor(max_workers=10) as pool:
        futures = [pool.submit(one, g) for g in groups]
        for fut in futures:
            name, rows = fut.result()
            short = short_industry(name) if name else ""
            for st in rows:
                code = st.get("itemCode")
                if code and short and code not in mapping:
                    mapping[code] = short
    return mapping


def _mcap_eok(raw):
    """시가총액 원 → 억 원 정수. 값이 없거나 0이면 None(회전율을 만들지 않는다)."""
    n = to_int(raw)
    if not n or n <= 0:
        return None
    return int(round(n / 1e8))


def _turnover_pct(value_eok, mcap_eok):
    """시총 대비 회전율(%) = 거래대금 ÷ 시가총액 × 100 — 시총이 없으면 None."""
    if value_eok is None or mcap_eok is None:
        return None
    try:
        v, m = float(value_eok), float(mcap_eok)
    except (TypeError, ValueError):
        return None
    if m <= 0:
        return None
    return round(v / m * 100, 2)


def _row_mcap(row):
    return row[7] if isinstance(row, list) and len(row) > 7 else None


def _row_turn(row):
    return row[8] if isinstance(row, list) and len(row) > 8 else None


def _fill_missing_mcaps(rows):
    """시총 상위 500 밖에서 거래대금 순으로 들어온 종목의 시총을 polling 으로 채운다.

    allStocks 요소 [7]=시총(억), [8]=회전율(%). 30종목씩 한 번에 받으므로 보통 1~2회 요청이다.
    실패하면 그대로 None — 회전율을 지어내지 않는다.
    """
    missing = [r for r in (rows or []) if isinstance(r, list) and _row_mcap(r) is None]
    codes = [str(r[0]) for r in missing if r and r[0]]
    if not codes:
        return
    got = {}
    for i in range(0, len(codes), 30):
        data = get_json(f"{POLL_BASE}/stock/" + ",".join(codes[i:i + 30]), tries=1) or {}
        for d in data.get("datas") or []:
            mv = _mcap_eok(d.get("marketValueFullRaw"))
            if mv and d.get("itemCode"):
                got[str(d["itemCode"])] = mv
    for r in missing:
        while len(r) < 9:
            r.append(None)
        r[7] = got.get(str(r[0]))
        r[8] = _turnover_pct(r[5], r[7])


def build_all_stocks(mv_by_market, movers, sector_map):
    """KOSPI·KOSDAQ 전 종목 시세 인덱스
    — [[코드, 이름, 시장, 현재가, 등락%, 거래대금(억), 업종, 시총(억), 회전율(%)]].

    소스: 시가총액 상위 500(KOSPI·KOSDAQ 각각) + 당일 상승·하락 상위(movers),
    그중 시가총액 150위 안은 무조건, 나머지는 거래대금 순으로 시장당 300종목까지.
    · 8번째(인덱스 7)는 시가총액(억 원) — marketValue 를 그대로 억 단위로 옮긴 실측값
    · 9번째(인덱스 8)는 회전율(%) = 거래대금 ÷ 시총 × 100 (시총 없으면 None)
      기존 화면·코드는 앞 7개만 읽으므로 과거 날짜(7개)와도 함께 동작한다.
    """
    movers_by_market = {"KOSPI": [], "KOSDAQ": []}
    for s in movers or []:
        exchange = (s.get("stockExchangeType") or {}).get("nameKor") or ""
        market = "KOSPI" if "코스피" in exchange else ("KOSDAQ" if "코스닥" in exchange else "")
        if market:
            movers_by_market[market].append(s)

    rows = []
    for market in ("KOSPI", "KOSDAQ"):
        cand: dict[str, dict] = {}
        for i, s in enumerate(mv_by_market.get(market) or []):
            code = s.get("itemCode")
            if not code or s.get("stockEndType") != "stock":
                continue
            cand[code] = {"s": s, "mv": i}
        for s in movers_by_market[market]:
            code = s.get("itemCode")
            if not code or s.get("stockEndType") != "stock":
                continue
            cand.setdefault(code, {"s": s, "mv": 10 ** 6})

        def order(v):
            big = 0 if v["mv"] < ALL_MV_KEEP else 1
            trade = -(to_int(v["s"].get("accumulatedTradingValueRaw")) or 0)
            return (big, trade)

        picked = []
        for v in sorted(cand.values(), key=order)[:ALL_STOCK_CAP]:
            s = v["s"]
            name = str(s.get("stockName") or "").strip()[:24]
            price = to_int(s.get("closePriceRaw"))
            if not name or not price or is_etf(name):
                continue
            chg = to_float(s.get("fluctuationsRatio"))
            value_eok = round((to_int(s.get("accumulatedTradingValueRaw")) or 0) / 1e8)
            mcap = _mcap_eok(s.get("marketValueRaw"))
            picked.append([s.get("itemCode"), name, market, price,
                           round(chg, 2) if chg is not None else None,
                           value_eok, sector_map.get(s.get("itemCode"), ""),
                           mcap, _turnover_pct(value_eok, mcap)])
        picked.sort(key=lambda r: -r[5])
        rows.extend(picked)
    _fill_missing_mcaps(rows)
    return rows


# ---------------------------------------------------------------- 주도 섹터 점유율
def _large_eok(v) -> str:
    """억 단위 금액을 읽기 좋게 — 30,954 → '3조954억', 897 → '897억'."""
    v = int(round(v or 0))
    if v >= 10000:
        jo, eok = divmod(v, 10000)
        return f"{jo:,}조{eok:,}억" if eok else f"{jo:,}조"
    return f"{v:,}억"


def _dom_stock(s):
    """섹터 카드 종목 한 개 — 시총(억)·회전율(%)까지. 없으면 None(화면은 — 표시)."""
    return {"code": s[0], "name": s[1], "market": s[2], "price": s[3],
            "chg": s[4], "valueEok": s[5],
            "marketCap": _row_mcap(s), "turnoverPct": _row_turn(s)}


def _sector_turnover(stocks):
    """섹터 회전율 — 거래대금 합 ÷ 시총 합 × 100(가중), 종목 평균도 함께.

    · 가중 회전율이 카드·막대의 기준값이다(대형주 한 종목이 섹터를 좌우하는 것을 막는다)
    · 시총을 모르는 종목이 하나라도 있으면 그 종목은 분자·분모 모두에서 뺰다
      — 반쪽 시총으로 나누어 회전율을 부풀리지 않는다
    """
    known = [s for s in stocks if _row_mcap(s) and s[5] is not None]
    mc = sum(_row_mcap(s) for s in known)
    val = sum(s[5] or 0 for s in known)
    tps = [_row_turn(s) for s in stocks if _row_turn(s) is not None]
    return {
        "marketCapEok": int(round(mc)) if known else None,
        "turnoverPct": round(val / mc * 100, 2) if mc else None,
        "avgTurnoverPct": round(sum(tps) / len(tps), 2) if tps else None,
    }


def _turnover_stocks(stocks, cap=TURNOVER_STOCKS, min_value=TURNOVER_MIN_VALUE):
    """섹터 안에서 회전율 높은 순 종목 목록 — 화면의 「회전율순」 종목 줄.

    섹터 회전율 집계와 **같은 모수**(거래대금 min_value억 이상)만 쓴는다 —
    집계에서 뺀 초소형주를 종목 목록에서만 다시 올리지 않는다.
    회전율 카드의 모수는 실행 시각과 무관하게 300억 고정(TURNOVER_MIN_VALUE)이다.
    """
    pool = [s for s in stocks if _row_turn(s) is not None and (s[5] or 0) >= min_value]
    return [_dom_stock(s) for s in sorted(pool, key=lambda s: -(_row_turn(s) or 0))[:cap]]


def _dom_block(name, stocks, cap=DOM_STOCKS):
    """섹터 하나(또는 개별이슈 묶음)의 카드 데이터 — allStocks 실측값만."""
    values = [s[5] for s in stocks]
    chgs = [s[4] for s in stocks if s[4] is not None]
    picked = sorted(stocks, key=lambda s: -s[5])[:cap]
    block = {
        "name": name,
        "valueEok": int(sum(values)),
        "count": len(stocks),
        "rise": sum(1 for c in chgs if c > 0),
        "fall": sum(1 for c in chgs if c < 0),
        "chg": round(sum(chgs) / len(chgs), 2) if chgs else None,
        "stocks": [_dom_stock(s) for s in picked],
    }
    block.update(_sector_turnover(stocks))
    return block


def _is_rising_at(row, pct) -> bool:
    """allStocks 한 줄이 당일 등락률 pct 이상인지 — 등락률이 없으면 False.

    경계는 이상(>=) — +1.99%는 제외, +2.00%는 포함.
    """
    try:
        return float(row[4]) >= pct
    except (TypeError, ValueError, IndexError):
        return False


def _is_rising(row) -> bool:
    """allStocks 한 줄이 당일 등락률 RISE_MIN_PCT(+2.0%) 이상인지."""
    return _is_rising_at(row, RISE_MIN_PCT)


def _rise_label() -> str:
    """모수 기준 표기 — '+2%↑' (RISE_MIN_PCT 가 정수면 소수점 없이)."""
    pct = f"{RISE_MIN_PCT:g}"
    return f"+{pct}%↑"


def _pre_rise_label() -> str:
    """프리장 모수 기준 표기 — '+1%↑'."""
    return f"+{PRE_RISE_MIN_PCT:g}%↑"


def build_turnover_block(rows, rise_min, asof, rise_label="", stock_fn=None,
                         stock_cap=DOM_STOCKS, ind_cap=DOM_IND_STOCKS,
                         min_value=TURNOVER_MIN_VALUE):
    """시총 대비 회전율 기준의 섹터 순위 — 「자금순」과 **같은 모양**의 블록.

    · 모수: 업종이 있는 종목 중 ① 거래대금 min_value(TURNOVER_MIN_VALUE=300억) 이상
      ② 당일 등락률 rise_min 이상(정규장 +2%, 프리장 +1%) — 초소형 품절주 왜곡 방지
    · 섹터 회전율 = 섹터 모수 종목 거래대금 합 ÷ 시총 합 × 100 (가중)
    · 순서는 섹터 회전율 높은 순, 최대 TURNOVER_SECTOR_MAX개. 주도 3개로 자르면
      자금은 적지만 도는 섹터가 사라지므로 회전율 기준은 4개까지 둔다
    · 모수 종목이 TURNOVER_SECTOR_MIN_COUNT(2)개 미만인 섹터는 순위에서 뺀다 —
      한 종목의 하루 회전을 섹터 회전율처럼 보여 주지 않는다. 뺀 종목은 「개별이슈」로
      내려보내 점유 합계는 그대로 둔다
    · stocks(거래대금순)와 topTurnover(회전율순)를 함께 담아 화면이 정렬만 전환한다
    · min_value 기본값은 TURNOVER_MIN_VALUE(300억) — 실행 시각에 따라 낮아지지 않는다
    """
    stock_fn = stock_fn or _dom_stock
    pool = [r for r in (rows or [])
            if isinstance(r, list) and len(r) > 7 and r[6] and r[7]
            and (r[5] or 0) >= min_value and _is_rising_at(r, rise_min)]
    if not pool:
        return None
    total = sum(r[5] for r in pool)
    total_mc = sum(r[7] for r in pool)
    if total <= 0 or total_mc <= 0:
        return None

    groups: dict[str, list] = {}
    for r in pool:
        groups.setdefault(theme_of(r[1], r[6]), []).append(r)

    def tp(stocks):
        mc = sum(s[7] for s in stocks if s[7])
        return (sum(s[5] for s in stocks) / mc * 100) if mc else 0.0

    ranked = sorted(groups.items(), key=lambda kv: -tp(kv[1]))
    # 1종목짜리 섹터는 건너뛰고, 자격(2종목↑)을 갖춘 섹터로 TURNOVER_SECTOR_MAX개를 채운다
    picked = [(name, stocks) for name, stocks in ranked
              if len(stocks) >= TURNOVER_SECTOR_MIN_COUNT][:TURNOVER_SECTOR_MAX]
    sectors = []
    used = 0.0
    for name, stocks in picked:
        block = _dom_block(name, stocks, stock_cap)
        block["stocks"] = [stock_fn(s) for s in sorted(stocks, key=lambda s: -s[5])[:stock_cap]]
        turn_pool = [s for s in stocks if _row_turn(s) is not None and (s[5] or 0) >= min_value]
        block["topTurnover"] = [stock_fn(s) for s in
                                sorted(turn_pool, key=lambda s: -(_row_turn(s) or 0))[:stock_cap]]
        block["share"] = round(block["valueEok"] / total * 100, 1)
        used += block["share"]
        sectors.append(block)
    if not sectors:
        return None

    # 카드에 못 든 종목(섹터 수 초과 + 1종목 섹터)은 모두 「개별이슈」로
    used_names = {name for name, _stocks in picked}
    rest = [r for name, stocks in ranked if name not in used_names for r in stocks]
    individual = None
    if rest:
        individual = _dom_block("개별이슈", rest, ind_cap)
        ind_pool = [s for s in rest if _row_turn(s) is not None and (s[5] or 0) >= min_value]
        individual["topTurnover"] = [stock_fn(s) for s in
                                     sorted(ind_pool, key=lambda s: -(_row_turn(s) or 0))[:ind_cap]]
        individual["share"] = round(100.0 - used, 1)

    label = rise_label or f"+{rise_min:g}%↑"
    return {
        "asOf": asof,
        "basisMode": "riseTurnover",
        "minValueEok": min_value,
        "minSectorCount": TURNOVER_SECTOR_MIN_COUNT,
        "riseMinPct": rise_min,
        "universe": len(pool),
        "valueEok": int(round(total)),
        "marketCapEok": int(round(total_mc)),
        "turnoverPct": round(total / total_mc * 100, 2),
        "basis": (f"거래대금 {min_value}억↑ · {label} 상승 {len(pool):,}종목 · "
                  f"{TURNOVER_SECTOR_MIN_COUNT}종목↑ 섹터 {len(sectors)}개 · "
                  f"합계 {_large_eok(total)} · 시총 {_large_eok(total_mc)}"),
        "rule": (f"회전율 = 섹터 거래대금 ÷ 섹터 시가총액 × 100 "
                 f"(모수: 거래대금 {min_value}억↑ · {label} 상승 종목 · "
                 f"{TURNOVER_SECTOR_MIN_COUNT}종목↑ 섹터)"),
        "sectors": sectors,
        "individual": individual,
    }


def build_sector_dominance(all_stocks, now):
    """주도 섹터 점유율 — **당일 +2% 이상 상승 종목**의 거래대금 비중을 섹터별로 계산한다.

    · 모수: 전 종목 인덱스(allStocks) 중 당일 등락률이 RISE_MIN_PCT(+2.0%) 이상인 종목이면서
      업종이 붙고 거래대금이 있는 종목. 하락·보합·+2% 미만 종목의 거래대금은 넣지 않는다.
      화면에 그 모수(종목 수·금액)를 그대로 적는다 — 시장 전체 거래대금이 아니다.
    · 분류: `theme_of()`가 실전 테마(로봇·보안·양자암호·전력기기·원전·2차전지·중국·소비)를 먼저 붙이고, 테마에 없는
      종목만 네이버 업종명을 쓴다(네이버 업종이 테마를 여러 업종으로 찢어 놓기 때문).
    · 점유율 = 섹터 합산 거래대금 ÷ +2% 이상 종목 거래대금 × 100 (한 자리 반올림)
    · 상위 3개(4번째 섹터가 5% 이상이면 4개)를 주도 섹터로, 나머지 +2% 이상 종목을
      `개별이슈`로 묶어 합계가 정확히 100.0%가 되게 한다
    · 등락률은 섹터 종목의 단순 평균(실측 등락률만), 추정·보간 없음
    · +2% 이상 종목이 하나도 없는 날은 None — 화면은 이 패널을 숨긴다
    """
    rows = [r for r in (all_stocks or [])
            if isinstance(r, list) and len(r) >= 7 and r[6] and (r[5] or 0) > 0
            and _is_rising(r)]
    total = sum(r[5] for r in rows)
    if not rows or total <= 0:
        return None

    groups: dict[str, list] = {}
    for r in rows:
        groups.setdefault(theme_of(r[1], r[6]), []).append(r)

    ranked = sorted(groups.items(), key=lambda kv: -sum(r[5] for r in kv[1]))
    top = DOM_TOP
    if len(ranked) > DOM_TOP:
        fourth = sum(r[5] for r in ranked[DOM_TOP][1]) / total * 100
        if fourth >= DOM_FOURTH_SHARE:
            top = DOM_TOP_MAX

    sectors = []
    for name, stocks in ranked[:top]:
        block = _dom_block(name, stocks)
        block["topTurnover"] = _turnover_stocks(stocks)
        sectors.append(block)
    used = 0.0
    for item in sectors:
        item["share"] = round(item["valueEok"] / total * 100, 1)
        used += item["share"]

    rest = [r for _name, stocks in ranked[top:] for r in stocks]
    individual = _dom_block("개별이슈", rest, DOM_IND_STOCKS) if rest else None
    if individual:
        individual["share"] = round(100.0 - used, 1)
    elif sectors:
        # 남는 종목이 없으면 마지막 섹터에서 반올림 잔차를 흡수해 100.0%로 맞춘다
        sectors[-1]["share"] = round(sectors[-1]["share"] + (100.0 - used), 1)

    asof = now.strftime("%H:%M")
    return {
        "asOf": asof,
        "basis": f"{_rise_label()} {len(rows):,}종목 · 거래대금 {_large_eok(total)}",
        "basisMode": "rise",
        "totalEok": int(total),
        "universe": len(rows),
        "sectors": sectors,
        "individual": individual,
        "rule": f"점유율 = 섹터 합산 거래대금 ÷ {_rise_label()} 종목 거래대금",
        # 시총 대비 회전율 — 화면의 「자금순 | 회전율순」 두 번째 기준
        "turnover": build_turnover_block(all_stocks, RISE_MIN_PCT, asof,
                                        rise_label=_rise_label()),
    }


# ---------------------------------------------------------------- NXT 프리마켓

def _pre_market_rows(datas, industry_map):
    """polling 응답 → 프리장 체결 행
    [코드, 이름, 시장, 현재가, 등락%, 거래대금(억), 업종, 시총(억), 회전율(%)].

    overMarketPriceInfo 의 tradingSessionType 이 PRE_MARKET 인 것만 쓴다 — 정규장·애프터장
    값이 섞이지 않게 하는 첫 번째 방어선이다. 프리장 체결이 없는 종목(NXT 미상장 등)은 빠진다.
    """
    rows = []
    for d in datas or []:
        over = d.get("overMarketPriceInfo") or {}
        if str(over.get("tradingSessionType") or "") != "PRE_MARKET":
            continue
        price = to_int(over.get("overPrice"))
        chg = to_float(over.get("fluctuationsRatio"))
        value = (to_int(over.get("accumulatedTradingValueRaw")) or 0) / 1e8
        volume = to_int(over.get("accumulatedTradingVolumeRaw")) or 0
        if not price or value <= 0:
            continue
        code = str(d.get("itemCode") or "").strip()
        if not code:
            continue
        exchange = (d.get("stockExchangeType") or {}).get("nameKor") or ""
        market = "KOSPI" if "코스피" in exchange else ("KOSDAQ" if "코스닥" in exchange else exchange)
        mcap = _mcap_eok(d.get("marketValueFullRaw") or d.get("marketValueRaw"))
        rows.append([code, d.get("stockName") or code, market, price,
                     round(chg, 2) if chg is not None else None, value,
                     industry_map.get(code) or "", mcap, _turnover_pct(value, mcap)])
    return rows


def _pre_stock(row, reasons):
    """프리장 종목 한 줄 — 화면·캡처가 같이 쓰는 모양."""
    return {
        "code": row[0], "name": row[1], "market": row[2],
        "price": row[3], "priceText": comma(row[3]),
        "chg": row[4], "valueEok": int(round(row[5])),
        "valueText": turnover_text(row[5]) or _large_eok(row[5]),
        "marketCap": _row_mcap(row), "turnoverPct": _row_turn(row),
        "reason": reasons.get(row[0]) or "",
    }


def _pre_news_reason(code, name=""):
    """종목 최신 뉴스 헤드라인 한 줄 — 그 종목 기사만. 확인 안 되면 빈 문자열.

    네이버 종목 뉴스에는 시황·애프터마켓 리뷰처럼 종목과 무관한 기사도 섞여 온다.
    제목·요약에 **종목명이 있는 기사**만 사유로 쓰고(제목>요약), 없으면 비워 둔다 —
    엉뚱한 기사를 재료처럼 붙이지 않기 위한 장치다.
    """
    arts = fetch_investor_news(code, name) or []
    plain = str(name or "").replace(" ", "")
    best, best_score = "", 0
    for a in arts:
        title = (a.get("title") or "").strip()
        body = (a.get("body") or "").strip()
        if len(title) < 8:
            continue
        score = 0
        if plain:
            if plain in title.replace(" ", ""):
                score = 3
            elif plain in body.replace(" ", ""):
                score = 2
        if not score:
            continue
        if score < best_score:
            continue
        best, best_score = title, score
        if score == 3:
            break
    return best[:PRE_REASON_LEN].rstrip()


def build_pre_market(now, old_entry):
    """NXT 프리마켓(08:00~08:50) 수급 요약 — 정규장 블록과 분리 저장할 preMarket 본문.

    · 모수: 전 종목 인덱스(allStocks, 직전 실행분)의 종목코드 + 관찰 5선. 병렬 polling 으로
      프리마켓 체결분만 골라 담는다(30종목씩 10스레드 — 599종목 ≈ 2초).
    · 점유율 = 섹터 프리장 합산 거래대금 ÷ **프리장 +1%↑ 상승 종목** 거래대금
      (전체 체결을 모수로 쓰면 하락 대형주가 섹터 1위를 만드는 착시 — 2026-11-27 수정)
    · 종목 리스트(거래대금·상승률 상위)는 프리장 전체 체결 그대로 — 거래대금 상위에는
      하락 대형주도 들어갈 수 있으므로 basis/label 에 기준을 명시한다
    · 등락률은 프리장 체결 종목의 실측값 단순 평균, 상승 사유는 네이버 종목 뉴스 최신 헤드라인 1줄
    """
    industry_map = {}
    codes = []
    for r in (old_entry or {}).get("allStocks") or []:
        if isinstance(r, list) and r:
            code = str(r[0])
            codes.append(code)
            if len(r) >= 7 and r[6]:
                industry_map[code] = r[6]
    for w in (old_entry or {}).get("watchlist") or []:
        if w.get("ticker"):
            codes.append(str(w["ticker"]))
    codes = list(dict.fromkeys(c for c in codes if c))
    if not codes:
        log("  · 프리장 모수(전 종목 인덱스)가 없어 프리장 수급을 건너뜁니다")
        return None

    def chunk_call(chunk):
        data = get_json(f"{POLL_BASE}/stock/" + ",".join(chunk), tries=2)
        return (data or {}).get("datas") or []

    datas, chunks = [], [codes[i:i + 30] for i in range(0, len(codes), 30)]
    with ThreadPoolExecutor(max_workers=PRE_QUOTE_WORKERS) as pool:
        for got in pool.map(chunk_call, chunks):
            datas.extend(got or [])

    rows = [r for r in _pre_market_rows(datas, industry_map)
            if not is_etf(r[1] or "")]
    if not rows:
        log("  · NXT 프리마켓 체결 데이터가 없습니다(휴장·장전 아님)")
        return None

    total = sum(r[5] for r in rows)
    if total <= 0:
        return None
    chgs = [r[4] for r in rows if r[4] is not None]

    # 섹터 점유율 모수 — 프리장 +1%↑ 상승 종목만 (실전 테마 우선, 나머지는 네이버 업종)
    rise_dom = [r for r in rows if r[4] is not None and r[4] >= PRE_RISE_MIN_PCT]
    total_rise = sum(r[5] for r in rise_dom)
    groups: dict[str, list] = {}
    for r in rise_dom:
        groups.setdefault(theme_of(r[1], r[6]) or "기타", []).append(r)
    ranked = sorted(groups.items(), key=lambda kv: -sum(x[5] for x in kv[1]))

    value_top = sorted(rows, key=lambda r: -r[5])[:PRE_VALUE_TOP]
    rise_rows = [r for r in rows if r[5] >= PRE_MIN_VALUE and r[4] is not None]
    rise_top = sorted(rise_rows, key=lambda r: -(r[4] or 0))[:PRE_RISE_TOP]

    # 상승 사유 — 화면에 노출되는 종목만 (거래대금 상위 → 상승률 상위 순, 중복 제거)
    reason_codes = []
    reason_names = {}
    for r in value_top + rise_top:
        if r[0] not in reason_codes:
            reason_codes.append(r[0])
            reason_names[r[0]] = r[1]
    for _name, stocks in ranked[:PRE_SECTOR_TOP]:
        for r in sorted(stocks, key=lambda x: -x[5])[:PRE_SECTOR_STOCKS]:
            if r[0] not in reason_codes:
                reason_codes.append(r[0])
                reason_names[r[0]] = r[1]
    reason_codes = reason_codes[:PRE_REASON_CODES]
    reasons = {}
    if reason_codes:
        with ThreadPoolExecutor(max_workers=6) as pool:
            got = list(pool.map(_pre_news_reason, reason_codes,
                                [reason_names.get(c, "") for c in reason_codes]))
        reasons = {c: t for c, t in zip(reason_codes, got) if t}

    sectors = []
    if total_rise > 0:
        for name, stocks in ranked[:PRE_SECTOR_TOP]:
            block = _dom_block(name, stocks, PRE_SECTOR_STOCKS)
            block["share"] = round(block["valueEok"] / total_rise * 100, 1)
            block["stocks"] = [_pre_stock(r, reasons)
                               for r in sorted(stocks, key=lambda x: -x[5])[:PRE_SECTOR_STOCKS]]
            block["topTurnover"] = [_pre_stock(r, reasons) for r in
                                    sorted([r for r in stocks if _row_turn(r) is not None],
                                           key=lambda x: -(_row_turn(x) or 0))[:PRE_SECTOR_STOCKS]]
            sectors.append(block)
    used = sum(s["share"] for s in sectors)
    rest = [r for _name, stocks in ranked[PRE_SECTOR_TOP:] for r in stocks]
    individual = None
    if rest and (100.0 - used) >= PRE_TAIL_MIN_SHARE:
        individual = _dom_block("개별이슈", rest, DOM_IND_STOCKS)
        individual["share"] = round(100.0 - used, 1)
        individual["stocks"] = [_pre_stock(r, reasons)
                                for r in sorted(rest, key=lambda x: -x[5])[:DOM_IND_STOCKS]]
    elif sectors:
        sectors[-1]["share"] = round(sectors[-1]["share"] + (100.0 - used), 1)

    block = {
        "asOf": now.strftime("%H:%M"),
        "collectedAt": now.isoformat(timespec="seconds"),
        "window": "08:00~08:50",
        "label": "NXT 프리마켓",
        "universe": len(rows),
        "riseUniverse": len(rise_dom),
        "riseEok": int(round(total_rise)),
        "totalEok": int(round(total)),
        "totalText": _large_eok(total),
        "riseTotalText": _large_eok(total_rise),
        "riseCount": sum(1 for c in chgs if c > 0),
        "fallCount": sum(1 for c in chgs if c < 0),
        "avgChg": round(sum(chgs) / len(chgs), 2) if chgs else None,
        "sectors": sectors,
        "individual": individual,
        "valueTop": [_pre_stock(r, reasons) for r in value_top],
        "riseTop": [_pre_stock(r, reasons) for r in rise_top],
        "valueTopLabel": "프리장 전체 체결 거래대금 상위",
        "riseTopLabel": f"{_pre_rise_label()} · 프리장 {PRE_MIN_VALUE}억↑ 상승률 상위",
        "reasonCount": len(reasons),
        "basisMode": "rise",
        "basis": f"{_pre_rise_label()} {len(rise_dom):,}종목 · 거래대금 {_large_eok(total_rise)}",
        "rule": f"점유율 = 섹터 프리장 합산 거래대금 ÷ 프리장 {_pre_rise_label()} 종목 거래대금",
        "source": "네이버 금융 NXT 프리마켓 시세",
        # 시총 대비 회전율(프리장) — 모수는 거래대금 300억↑ · +1%↑ 종목(정규장과 같은 기준)
        "turnover": build_turnover_block(
            rows, PRE_RISE_MIN_PCT, now.strftime("%H:%M"), rise_label=_pre_rise_label(),
            stock_fn=lambda s: _pre_stock(s, reasons),
            stock_cap=PRE_SECTOR_STOCKS, ind_cap=PRE_SECTOR_STOCKS,
            min_value=TURNOVER_MIN_VALUE),   # 프리장 회전율도 300억 고정(하루의 결론과 같은 기준)
    }
    return block


def pre_market_update(now):
    """프리장(08:00~08:50) 전용 갱신 — 오늘 항목의 preMarket 블록만 바꾼다.

    정규장 집계(sessions·sectorDominance·allStocks·watchlist)는 손대지 않는다.
    개장(09:00) 뒤에 도는 실행은 이 경로로 들어오지 않으므로 정규장 값을 덮어쓸 수 없다.
    """
    date_str = now.strftime("%Y-%m-%d")
    # 전체 사본 — 공개 data.json(무료 범위)이면 유료 필드를 Supabase market_days 에서 덧입힌다
    old_data, full_ok = load_market_data(date_str)
    if not full_ok:
        return 1
    old_entry = next((d for d in old_data if d.get("date") == date_str), None)

    started = time.time()
    block = build_pre_market(now, old_entry)
    if not block:
        return 0

    if old_entry is None:
        old_entry = {"date": date_str, "label": now.strftime("%Y-%m-%d"),
                     "shortLabel": now.strftime("%m/%d"), "sessions": [],
                     "defaultSession": "pre"}
        old_data.insert(0, old_entry)
    old_entry["preMarket"] = block
    old_entry["updatedAt"] = now.isoformat(timespec="seconds")

    by_date = {d.get("date"): d for d in old_data if d.get("date")}
    data = [by_date[k] for k in sorted(by_date, reverse=True)][:MAX_DATES]
    # 2026-12-07 — 진단 탭이 장전(08:00~08:50)에 직전 거래일 전수 시세를 쓸 수 있게
    #   가장 최근 다른 날짜 **하루치 allStocks 만** 남긴다(나머지는 종전대로 버린다).
    keep_all = next((d.get("date") for d in data
                     if d is not old_entry and d.get("allStocks")), None)
    for d in data:
        if d is not old_entry and d.get("date") != keep_all:
            d.pop("allStocks", None)
            d.pop("charts", None)
    scrub_scan_plaintext(data)
    changed, _charts_changed, _text = save_data_files(data, load_charts_cache())
    segs = [f"{s['name']} {s['share']}%" for s in block["sectors"]]
    if block.get("individual"):
        segs.append(f"개별이슈 {block['individual']['share']}%")
    log(f"  · preMarket {block['asOf']} 기준 · 체결 {block['universe']}종목 · "
        f"{block['totalText']} · 모수 {block.get('basis', '')} · "
        f"사유 {block['reasonCount']}종목 ({time.time() - started:.1f}초)")
    log("    프리장 섹터 점유율: " + (" | ".join(segs) or "—"))
    log(f"    거래대금 1위 {block['valueTop'][0]['name']} "
        f"{block['valueTop'][0]['valueText']}" if block.get("valueTop") else "    거래대금 상위 없음")
    if changed:
        log("    data.json 갱신 완료(정규장 블록은 그대로)")
    else:
        log("    data.json 변경 없음")
    return 0


# ---------------------------------------------------------------- 기관·외인 연속매수
def _clean_text(value, limit: int = 0) -> str:
    """뉴스 제목·요약에서 HTML 태그·엔티티를 걷어낸 평문."""
    s = html_lib.unescape(str(value or ""))
    s = re.sub(r"<[^>]+>", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s[:limit].rstrip() if limit and len(s) > limit else s


def scan_bad_keywords(text: str) -> list[str]:
    """글에서 악재 키워드를 찾는다 — 등장한 키워드 목록(중복 없음).

    · 한글 키워드는 부분 문자열, 영문 약어(CB·BW)는 단어 경계로만 본다
    · 사전(NEWS_BAD_WORDS)에 있는 말만 돌려준다 — 문장을 새로 해석하지 않는다
    """
    s = _clean_text(text)
    if not s:
        return []
    found = []
    for word in NEWS_BAD_WORDS:
        pattern = NEWS_BAD_ASCII.get(word)
        if pattern:
            hit = bool(re.search(pattern, s))
        else:
            hit = word in s
        if hit and word not in found:
            found.append(word)
    return found


def _streak(values) -> int:
    """최신일 우선 순매수 수량 목록 → 연속 순매수 일수(순매도 연속이면 음수).

    · 첫날(최신)이 순매수가 아니면 순매도 연속을 음수로 센다
    · 0(보합)은 연속을 끊는다 — 없는 수를 이어 붙이지 않는다
    """
    if not values:
        return 0
    first = values[0]
    if not first:
        return 0
    sign = 1 if first > 0 else -1
    n = 0
    for v in values:
        if v is not None and v * sign > 0:
            n += 1
        else:
            break
    return sign * n


def build_investor_streak(rows):
    """trend API 응답 → 종목 하나의 연속매수 요약(실패·빈 값이면 None).

    반환: {asOf, days, frgnStreak, instStreak, dualStreak, recent5, instDetail}
      · frgnStreak / instStreak : 연속 순매수 일수(순매도 연속이면 음수)
      · dualStreak              : 외국인·기관이 같은 날 모두 순매수인 연속 일수(아니면 0)
      · recent5                 : 최근 5거래일 [{dt, frgn, orgn}] — **오래된 → 최신** 순
      · instDetail              : 키움 REST ka10059(투신·연기금) 세분화 자리 — 지금은 None
    """
    clean = []
    for r in rows or []:
        if not isinstance(r, dict):
            continue
        dt = str(r.get("bizdate") or "")
        if len(dt) != 8 or not dt.isdigit():
            continue
        clean.append({"dt": dt,
                      "frgn": to_int(r.get("foreignerPureBuyQuant")),
                      "orgn": to_int(r.get("organPureBuyQuant"))})
    if not clean:
        return None
    clean.sort(key=lambda x: x["dt"], reverse=True)
    clean = clean[:INVESTOR_DAYS]
    dual = 0
    for c in clean:
        if c["frgn"] is not None and c["orgn"] is not None and c["frgn"] > 0 and c["orgn"] > 0:
            dual += 1
        else:
            break
    recent = list(reversed(clean[:INVESTOR_RECENT]))      # 오래된 → 최신
    return {
        "asOf": clean[0]["dt"],
        "days": len(clean),
        "frgnStreak": _streak([c["frgn"] for c in clean]),
        "instStreak": _streak([c["orgn"] for c in clean]),
        "dualStreak": dual,
        "recent5": [{"dt": c["dt"], "frgn": c["frgn"], "orgn": c["orgn"]} for c in recent],
        "instDetail": None,
    }


def _dot_date(dt: str) -> str:
    """'20261120' → '2026.11.20'."""
    return f"{dt[:4]}.{dt[4:6]}.{dt[6:8]}" if len(dt) == 8 else dt


def fetch_investor_trend(code: str):
    """종목별 외국인·기관 순매수 수량(최근 거래일, 최신 우선). 실패 시 None."""
    data = get_json(INVESTOR_TREND_URL.format(code=code), timeout=INVESTOR_TIMEOUT, tries=1)
    return data if isinstance(data, list) and data else None


def fetch_investor_streak_map(codes, now=None) -> dict:
    """종목 여러 개의 연속 순매수를 병렬로 받아 {code: build_investor_streak 결과} 로 돌려준다.

    · 조건식(양매수 주도주)이 판정에 쓰는 수급 — 화면 배지용 investorStreak(최대 48종목)과
      달리 조건식 후보만 골라 받는다(2026-12-10 v1.53)
    · 한 종목이 실패해도 나머지는 그대로 돌려준다(실패 종목은 아예 넣지 않는다 —
      없는 수급을 통과로 보지 않게)
    """
    codes = [str(c) for c in (codes or []) if c][:INVESTOR_FETCH_MAX]
    out: dict = {}
    if not codes:
        return out
    stamp = (now or datetime.now(KST)).isoformat(timespec="seconds")
    with ThreadPoolExecutor(max_workers=INVESTOR_FETCH_WORKERS) as pool:
        futures = {code: pool.submit(fetch_investor_trend, code) for code in codes}
        for code, fut in futures.items():
            try:
                rows = fut.result(timeout=INVESTOR_TIMEOUT + 3)
            except Exception:                    # noqa: BLE001 — 한 종목 실패는 건너뛴다
                continue
            block = build_investor_streak(rows)
            if block:
                block["at"] = stamp
                out[code] = block
    return out


def fetch_investor_news(code: str, name: str = ""):
    """종목 뉴스 제목·요약 — 무관 기사를 걸러 최신 순 최대 NEWS_COUNT 건. 실패 시 None.

    · 네이버 종목 뉴스에는 그 종목과 무관한 아파트 분양 홍보·일반 시황 기사가 섞여 온다.
      제목에 종목명이 없으면서 부동산 분양·홍보 키워드(NEWS_JUNK_WORDS)가 있는 기사는 버린다.
      (건설사 본인 분양 기사는 제목에 종목명이 있어 남는다)
    · 남은 기사는 제목 속 종목명(1순위) > 요약 속 종목명(2순위) > 나머지(3순위) 로 정렬해
      그 종목 직접 기사가 먼저 3건에 들게 한다 — 같은 순위끼리는 최신 순.
    · 응답 전체를 훑은 뒤 3건을 고른다(처음 3건에서 끊으면 걸러낸 만큼 빈자리가 생긴다).
    """
    data = get_json(INVESTOR_NEWS_URL.format(code=code), timeout=INVESTOR_TIMEOUT, tries=1)
    if data is None:
        return None
    raw = []
    for group in data if isinstance(data, list) else []:
        if not isinstance(group, dict):
            continue
        for it in group.get("items") or []:
            if isinstance(it, dict):
                raw.append(it)
    if not raw:
        return []
    plain = str(name or "").replace(" ", "")
    seen, ranked = set(), []
    # idx = 최신 순서 — 같은 순위끼리는 최신 기사가 먼저 남게 하는 tie-break
    for idx, it in enumerate(sorted(raw, key=lambda x: str(x.get("datetime") or ""), reverse=True)):
        key = str(it.get("id") or it.get("articleId") or it.get("title") or "")
        if not key or key in seen:
            continue
        seen.add(key)
        title = _clean_text(it.get("titleFull") or it.get("title"), 140)
        body = _clean_text(it.get("body"), 90)
        in_title = bool(plain) and plain in title.replace(" ", "")
        if not in_title and any(w in title for w in NEWS_JUNK_WORDS):
            continue                        # 종목명 없는 부동산 분양·홍보 기사 — 무관
        in_body = bool(plain) and plain in body.replace(" ", "")
        ranked.append((1 if in_title else 2 if in_body else 3, idx, {
            "title": title,
            "body": body,
            "url": str(it.get("mobileNewsUrl") or ""),
            "office": _clean_text(it.get("officeName"), 20),
            "dt": str(it.get("datetime") or ""),
        }))
    ranked.sort(key=lambda x: (x[0], x[1]))
    return [art for _rank, _idx, art in ranked[:NEWS_COUNT]]


def build_news_check(articles):
    """기사 목록 → 악재 키워드 스캔 결과(종목 하나).

    · 제목과 요약을 함께 스캔하고, 걸린 키워드를 기사마다 남긴다
    · 키워드가 하나도 없으면 flagged=False — '특이 악재 뉴스 미확인'
    """
    items = []
    words = []
    for a in articles or []:
        hits = scan_bad_keywords((a.get("title") or "") + " " + (a.get("body") or ""))
        for w in hits:
            if w not in words:
                words.append(w)
        items.append({"title": a.get("title") or "", "body": a.get("body") or "",
                      "url": a.get("url") or "", "office": a.get("office") or "",
                      "dt": a.get("dt") or "", "hit": hits})
    return {"checked": len(items), "flagged": bool(words), "keywords": words, "items": items}


def investor_target_codes(dominance, watchlist, scan_hits, cached):
    """연속매수를 수집할 종목 — 화면에 노출되는 종목만(중복 제거, 최대 INVESTOR_MAX_CODES).

    주도 섹터 카드(섹터 + 개별이슈) → 관찰 5선 → 조건식 포착 → 지난 실행에 있던 종목 순.
    마지막 순서(캐시)는 잠금 키 없이 도는 실행에서도 배지가 사라지지 않게 한다.
    """
    out = []
    def add(code):
        code = str(code or "").strip()
        if code and code not in out:
            out.append(code)
    blocks = list((dominance or {}).get("sectors") or [])
    if (dominance or {}).get("individual"):
        blocks.append(dominance["individual"])
    for block in blocks:
        for st in block.get("stocks") or []:
            add(st.get("code"))
    for w in watchlist or []:
        add(w.get("ticker"))
    for h in scan_hits or []:
        add(h.get("code"))
    for code in (cached or {}).get("order") or []:
        add(code)
    return out[:INVESTOR_MAX_CODES]


def _cache_age_min(stamp, now):
    """캐시 생성 시각(iso) → 지난 분. 읽을 수 없으면 None(오래된 것으로 본다)."""
    try:
        t = datetime.fromisoformat(str(stamp or ""))
        if t.tzinfo is None:
            t = t.replace(tzinfo=KST)
        return (now - t).total_seconds() / 60
    except (TypeError, ValueError):
        return None


def build_investor_blocks(codes, cached_streak, cached_news, now, names=None):
    """(investorStreak, investorNews) — 캐시가 신선하면 그대로 쓰고 모자란 종목만 병렬 수집.

    names(코드→종목명)는 뉴스 무관 기사 필터·종목 기사 우선 정렬에 쓴다.

    · 5분마다 40종목×2요청을 다시 받지 않도록 종목별 생성 시각(`at`)으로 캐시를 판단한다
    · 수집에 실패한 종목은 이전 값을 그대로 유지한다(0이나 빈 배지를 만들지 않는다)
    · 갱신 시간은 ThreadPoolExecutor 로 묶어 2~3초 안에 끝나게 한다
    """
    codes = [str(c) for c in (codes or []) if c][:INVESTOR_MAX_CODES]
    if not codes:
        return None, None
    streak_src = ((cached_streak or {}).get("stocks") or {})
    news_src = ((cached_news or {}).get("stocks") or {})

    def fresh(src, code, ttl):
        item = src.get(code)
        if not isinstance(item, dict):
            return False
        age = _cache_age_min(item.get("at"), now)
        return age is not None and 0 <= age <= ttl

    need_streak = [c for c in codes if not fresh(streak_src, c, INVESTOR_TTL_MIN)]
    need_news = [c for c in codes if not fresh(news_src, c, NEWS_TTL_MIN)]
    streaks = {c: dict(streak_src[c]) for c in codes
               if c in streak_src and c not in need_streak}
    news = {c: dict(news_src[c]) for c in codes
            if c in news_src and c not in need_news}
    fetched = reused = 0
    started = time.time()

    if need_streak or need_news:
        with ThreadPoolExecutor(max_workers=INVESTOR_WORKERS) as pool:
            f_streak = {c: pool.submit(fetch_investor_trend, c) for c in need_streak}
            news_names = names or {}
            f_news = {c: pool.submit(fetch_investor_news, c, news_names.get(c, ""))
                      for c in need_news}
            for c, fut in f_streak.items():
                try:
                    rows = fut.result(timeout=INVESTOR_TIMEOUT + 3)
                except Exception:           # noqa: BLE001 — 한 종목 실패는 배지만 빠진다
                    rows = None
                item = build_investor_streak(rows) if rows else None
                if item:
                    item["at"] = now.isoformat(timespec="seconds")
                    streaks[c] = item
                    fetched += 1
                elif c in streak_src:
                    streaks[c] = dict(streak_src[c])     # 이번엔 실패 — 이전 값 유지
                    reused += 1
            for c, fut in f_news.items():
                try:
                    arts = fut.result(timeout=INVESTOR_TIMEOUT + 3)
                except Exception:           # noqa: BLE001
                    arts = None
                if arts:
                    item = build_news_check(arts)
                    item["at"] = now.isoformat(timespec="seconds")
                    news[c] = item
                    fetched += 1
                elif arts == [] and c not in news_src:
                    # 뉴스가 정말 없는 날 — '확인했고 없다'를 남긴다
                    news[c] = {"checked": 0, "flagged": False, "keywords": [], "items": [],
                               "at": now.isoformat(timespec="seconds")}
                    fetched += 1
                elif c in news_src:
                    news[c] = dict(news_src[c])
                    reused += 1

    order = [c for c in codes if c in streaks]
    if not order:
        return None, None
    as_dates = sorted({streaks[c].get("asOf") for c in order if streaks[c].get("asOf")})
    as_of = as_dates[-1] if as_dates else ""
    streak_block = {
        "asOf": as_of,
        "basis": (_dot_date(as_of) + " 기준 · 최근 " +
                  str(max((streaks[c].get("days") or 0) for c in order)) + "거래일 수량"),
        "rule": (f"최근 거래일부터 연속 순매수 일수(순매도 연속은 음수) · "
                 f"{INVESTOR_MIN_STREAK}일↑만 배지 · 단위 주"),
        "minStreak": INVESTOR_MIN_STREAK,
        "order": order,
        "stocks": {c: streaks[c] for c in order},
    }
    news_items = {c: news[c] for c in codes if c in news}
    news_at = max((v.get("at") or "" for v in news_items.values()), default="")
    news_block = {
        # 생성 시각은 새로 받은 종목이 있을 때만 움직인다 — 캐시만 쓴 실행은 data.json 을 바꾸지 않도록
        "asOf": (news_at[5:16].replace("T", " ") if news_at else ""),
        "rule": (f"종목 뉴스 최신 {NEWS_COUNT}건(종목명 없는 부동산 분양·홍보 기사 제외) "
                 "제목·요약 악재 키워드 스캔"),
        "keywords": list(NEWS_BAD_WORDS),
        "stocks": news_items,
    }
    log(f"    연속매수·뉴스 수집: 요청 {len(need_streak)}+{len(need_news)}건 · "
        f"새로 받음 {fetched} · 이전 값 유지 {reused} · {time.time() - started:.1f}초")
    return streak_block, news_block


def fetch_chart(code: str, count: int = CHART_DAYS):
    """일봉 [{'d','o','h','l','c','v'}] — 실패 시 None."""
    url = f"{FCHART}?symbol={code}&timeframe=day&count={count}&requestType=0"
    text = get_text(url, "euc-kr", timeout=15)
    if not text:
        return None
    rows = []
    for m in re.finditer(r'item data="([^"]+)"', text):
        parts = m.group(1).split("|")
        if len(parts) < 6:
            continue
        try:
            rows.append({
                "d": parts[0],
                "o": int(parts[1]),
                "h": int(parts[2]),
                "l": int(parts[3]),
                "c": int(parts[4]),
                "v": int(parts[5]),
            })
        except ValueError:
            continue
    return rows or None


# ---------------------------------------------------------------- 차트(일봉) 데이터
def charts_fresh(cached, codes, now):
    """이미 받아 둔 charts 를 그대로 써도 되는지.

    · 같은 날 마감(15:40) 뒤에 만든 최종본이면 다시 받지 않는다
      (5분마다 599종목 일봉을 다시 받으면 GitHub Actions가 감당하지 못한다)
    · 마감 전에 만든 것이면 그대로 쓰고, 마감 뒤 첫 실행에서 정식 종가로 한 번 더 만든다
    """
    if not isinstance(cached, dict) or not cached.get("stocks"):
        return False
    as_of = str(cached.get("asOf") or "")
    if not as_of:
        return False
    # 보관 일봉이 줄었으면(과거 30일본 등) 120거래일로 다시 받는다
    if int(cached.get("days") or 0) < CHARTS_DAYS:
        return False
    # 거래량·지수 시계열이 없는 예전 형식이면 한 번 다시 만든다(📈 차트 탭 거래량·RS)
    if "vols" not in cached or "index" not in cached:
        return False
    have = {str(k) for k in cached["stocks"].keys()}
    missing = len(set(codes) - have)
    if missing > max(3, int(len(codes) * 0.02)):
        return False                      # 새로 편입된 종목이 많으면 다시 만든다
    today = now.strftime("%Y%m%d")
    minutes = now.hour * 60 + now.minute
    try:
        gen = datetime.fromisoformat(str(cached.get("generatedAt") or ""))
        if gen.tzinfo is None:            # 예전 형식(오프셋 없음)도 KST로 읽는다
            gen = gen.replace(tzinfo=KST)
        gen_minutes = gen.hour * 60 + gen.minute
    except Exception:                     # noqa: BLE001
        gen = None
        gen_minutes = -1
    # 방금 만든 것을 다시 받지 않는다 — 일부 종목 조회가 실패해도 5분마다 599종목×120봉을
    # 다시 받는 일이 없도록 20분간은 그대로 쓴다(다음 실행에서 보완된다).
    # 개장 전에는 오늘 봉이 없어 asOf가 어제로 남으므로, 이 검사를 asOf 검사보다 먼저 둔다.
    if gen is not None and 0 <= (now - gen).total_seconds() < 20 * 60:
        return True
    if as_of < today:
        return False                      # 지난 봉이면 새로 받는다
    if gen_minutes >= 15 * 60 + 40:
        return True                       # 마감 뒤 만든 최종본
    if minutes < 15 * 60 + 40:
        return True                       # 아직 마감 전 — 장중 봉으로 그대로 사용
    return False                          # 마감 뒤 첫 실행에서 정식 종가로 재생성


def fetch_index_closes(symbol: str, count: int = CHARTS_DAYS):
    """지수 일봉 종가 — {날짜: 종가} (실패 시 None). 네이버 금융 일봉 그대로."""
    url = f"{FCHART}?symbol={symbol}&timeframe=day&count={count}&requestType=0"
    text = get_text(url, "euc-kr", timeout=15)
    if not text:
        return None
    out = {}
    for m in re.finditer(r'item data="([^"]+)"', text):
        parts = m.group(1).split("|")
        if len(parts) < 5:
            continue
        try:
            out[parts[0]] = round(float(parts[4]), 2)
        except ValueError:
            continue
    return out or None


def build_index_series(dates):
    """지수 종가를 종목 일봉 dates 축에 그대로 맞춘 배열 — {KOSPI: [...], KOSDAQ: [...]}

    · 없는 날짜는 null(보간·추정 금지) — 화면은 null 구간을 선으로 잇지 않는다
    · 두 지수 모두 절반 이상이 맞을 때만 담는다(어긋난 지수로 RS 를 만들지 않는다)
    """
    out = {}
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = {sym: pool.submit(fetch_index_closes, sym, CHARTS_DAYS) for sym, _ in INDEX_SYMBOLS}
        for sym, name in INDEX_SYMBOLS:
            try:
                closes = futures[sym].result() or {}
            except Exception:               # noqa: BLE001
                closes = {}
            if not closes:
                continue
            series = [closes.get(d) for d in dates]
            hit = sum(1 for v in series if v is not None)
            if hit < len(dates) * 0.5:
                warn(f"{name} 지수 일봉이 종목 날짜와 맞지 않아 RS 계산에서 뺐니다({hit}/{len(dates)})")
                continue
            out[sym] = {"name": name, "c": series}
    return out


def build_charts(codes, cached, now, need_series=False):
    """(data.json charts, 스캔용 일봉 series) — 종목별 최근 일봉 OHLC + 거래량 경량 배열.

    · 네이버 금융 일봉(fchart) 실측값만 넣는다. 없는 봉은 보간·추정하지 않는다
    · 날짜 배열을 한 벌만 두고 종목은 [[시,고,저,종], ...] 만 저장한다(용량 절감)
    · 거래량은 charts.vols 에 종목코드별 정수 배열(천주 단위 반올림)로 따로 담는다
      — 📈 차트 서브차트용. charts.stocks 는 [시,고,저,종] 4개를 그대로 유지한다
    · 코스피·코스닥 일봉 종가(charts.index)를 같은 날짜 축으로 담아 RS 를 정확히 계산한다
    · 봉 날짜가 기준 날짜와 어긋나는 종목(거래정지·신규상장)은 넣지 않는다
    """
    codes = [str(c) for c in (codes or []) if c]
    if not codes:
        return (cached or None), {}
    if charts_fresh(cached, codes, now) and not need_series:
        return cached, {}

    rows_by_code = {}
    with ThreadPoolExecutor(max_workers=10) as pool:
        futures = {code: pool.submit(fetch_chart, code, CHARTS_DAYS) for code in codes}
        for code, future in futures.items():
            rows = future.result() or []
            if len(rows) >= CHARTS_MIN_BARS:
                rows_by_code[code] = rows[-CHARTS_DAYS:]
    if not rows_by_code:
        warn("일봉 차트 데이터를 받지 못했습니다 — 기존 charts 유지")
        return (cached or None), {}

    counts = {}
    for rows in rows_by_code.values():
        counts[rows[-1]["d"]] = counts.get(rows[-1]["d"], 0) + 1
    latest = max(counts, key=counts.get)
    base = next(rows for rows in rows_by_code.values() if rows[-1]["d"] == latest)
    dates = [r["d"] for r in base]

    stocks = {}
    vols = {}
    for code, rows in rows_by_code.items():
        if [r["d"] for r in rows] != dates:
            continue                      # 봉 날짜가 어긋나면 그리지 않는다(가짜 봉 금지)
        stocks[code] = [[r["o"], r["h"], r["l"], r["c"]] for r in rows]
        vols[code] = [int(round((r.get("v") or 0) / VOL_UNIT)) for r in rows]
    if not stocks:
        return (cached or None), {}

    index = build_index_series(dates)
    charts = {
        "asOf": latest,
        "basis": f"{latest[:4]}-{latest[4:6]}-{latest[6:]} 종가",
        "generatedAt": now.isoformat(timespec="seconds"),
        "days": len(dates),
        "dates": dates,
        "stocks": stocks,
        "vols": vols,
        "volUnit": VOL_UNIT,
        "index": index,
    }
    # 3,000KB 상한 — 넘으면 거래량을 빼고 일봉만 담는다(차트는 계속 뜨고 거래량·RS만 빠짐)
    if len(json.dumps(charts, ensure_ascii=False, separators=(",", ":")).encode()) > CHARTS_MAX_BYTES:
        warn(f"charts 용량 초과({len(json.dumps(charts, ensure_ascii=False)) / 1024:.0f}KB) — 거래량 시계열을 뺏니다")
        charts["vols"] = {}
    series = {code: rows for code, rows in rows_by_code.items() if code in stocks}
    return charts, series


# ---------------------------------------------------------------- 52주·매물대용 깊은 일봉
def deep_signal_series(codes, workers: int = 10):
    """52주 신고가 계산용 250거래일 일봉 — 후보(거래대금 하한↑ + 관찰·카드)만 받는다.

    · 전 종목(599)을 250봉으로 받으면 전송량이 2배가 되므로 후보만 따로 받는다
    · 120거래일 미만(신규상장·거래정지)은 넣지 않는다 — 52주라는 이름을 흘리지 않는다
    · 실패한 종목은 그냥 빠진다(그 종목만 52주 지표를 못 붙이고 나머지는 그대로)
    """
    codes = [str(c) for c in dict.fromkeys(codes or []) if c][:EDGE_DEEP_MAX]
    if not codes:
        return {}
    out = {}
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {code: pool.submit(fetch_chart, code, SCAN_BARS) for code in codes}
        for code, future in futures.items():
            try:
                rows = future.result() or []
            except Exception:               # noqa: BLE001
                rows = []
            if len(rows) >= CHARTS_DAYS:
                out[code] = rows[-SCAN_BARS:]
    return out


def edge_candidate_codes(all_stocks, extra_codes):
    """52주 일봉을 받을 후보 — 당일 거래대금 실행 시각 하한(VALUE_FLOOR억) 이상 + 관찰·카드 종목.

    하한이 내려간 오전에는 후보가 늘어난다 — 조건식(종가베팅·주도돌파)이 250거래일 일봉으로
    계산되므로, 하한을 넘은 종목은 빠짐없이 52주·매물대를 계산할 수 있어야 한다(EDGE_DEEP_MAX 상한).
    """
    cand = []
    for row in all_stocks or []:
        if not row or not row[0]:
            continue
        if (row[5] or 0) >= VALUE_FLOOR:
            cand.append(str(row[0]))
    cand.extend(str(c) for c in (extra_codes or ()) if c)
    return list(dict.fromkeys(cand))[:EDGE_DEEP_MAX]


def index_change_map(entry, kospi=None, kosdaq=None):
    """지수 등락률 {'KOSPI': x, 'KOSDAQ': y} — 실행 시점 값 우선, 없으면 data.json indices."""
    out = {}
    if kospi and kospi.get("chg") is not None:
        out["KOSPI"] = kospi["chg"]
    if kosdaq and kosdaq.get("chg") is not None:
        out["KOSDAQ"] = kosdaq["chg"]
    if not out:
        for item in (entry or {}).get("indices") or []:
            name = str(item.get("name") or "")
            if "코스피" in name:
                out.setdefault("KOSPI", item.get("chg"))
            elif "코스닥" in name:
                out.setdefault("KOSDAQ", item.get("chg"))
    return out


def scan_built_info(entry, key):
    """마지막 스캔의 계산 시각과 필터 세대 — 복호화해 읽고 바로 버린다(없으면 (None, None)).

    조건식 평문은 저장하지 않으므로, 갱신 여부 판단을 위해 잠금을 열어
    `scanners[].updatedAt`·`filterVer` 만 읽고 바로 버린다.
    · 예전에는 시간대별 거래대금 하한(minValue)을 비교했지만, v1.24 부터 하한은 조건식마다
      고정값이다 — 대신 필터 세대(SCAN_FILTER_VER)를 비교해 필터를 바꾼 배포 뒤 한 번만
      스캔을 다시 만든다(오전마다 헛되이 599종목을 다시 계산하던 낭비도 없어진다).
    """
    if not key or not isinstance(entry, dict):
        return None, None
    blob = entry.get(SCAN_ENC_KEY)
    if not (isinstance(blob, dict) and blob.get("ct")):
        return None, None
    try:
        payload = decrypt_scan_payload(blob, key)
        scanners = [s for s in payload.get("scanners") or [] if isinstance(s, dict)]
        stamps = [s.get("updatedAt") for s in scanners if s.get("updatedAt")]
        vers = [str(s.get("filterVer") or "") for s in scanners]
        built = datetime.fromisoformat(max(stamps)) if stamps else None
        return built, (min(vers) if vers else "")
    except Exception:                       # noqa: BLE001 - 키가 다르면 갱신 판단만 건너뛴다
        return None, None


def scan_built_at(entry, key):
    """마지막 스캔 계산 시각 — 잠금 키가 있으면 복호화해 읽는다(없으면 None)."""
    return scan_built_info(entry, key)[0]


def scan_needs_rebuild(entry, key, now) -> bool:
    """오후장 수급은 시각이 지나면 값이 달라진다 — 장중·마감 뒤 스캔을 다시 계산할지.

    · 13:30~15:30: 마지막 스캔이 25분보다 오래되면 다시 계산(오후 비중·등락률 갱신)
    · 15:30 이후: 장중에 만든 스캔이면 한 번 다시 계산(마감 확정 분봉으로)
    · 조건식 필터 세대(SCAN_FILTER_VER)가 마지막 스캔과 다르면 다시 계산 — 필터를 바꾼
      배포(v1.24 등) 뒤 첫 실행에서 새 기준으로 한 번 다시 만든다
      (v1.24 부터 거래대금 하한은 조건식마다 고정값이라 시간대별 비교는 쓰지 않는다)
    · 키가 없는 실행(Actions cron)은 복호화·재암호화가 안 되므로 항상 False
    """
    if not key:
        return False
    built, built_ver = scan_built_info(entry, key)
    if built is not None and str(built_ver or "") != SCAN_FILTER_VER:
        return True
    if built is None:
        return False
    if built.tzinfo is None:
        built = built.replace(tzinfo=KST)
    if built.date() != now.date():
        return False
    hm = now.hour * 60 + now.minute
    bhm = built.hour * 60 + built.minute
    if PM_JUDGE_MIN <= hm <= PM_END_MIN:
        return (now - built).total_seconds() >= SCAN_REFRESH_MIN * 60
    if hm > PM_END_MIN and bhm < PM_END_MIN:
        return True
    return False


# ---------------------------------------------------------------- 조건식 × 수급 교집합
def _mean(values):
    return sum(values) / len(values) if values else None


def _mmdd(d) -> str:
    """'20261120' → '11/20'."""
    s = str(d or "")
    return f"{s[4:6]}/{s[6:]}" if len(s) == 8 else s


def day_high_gap(rows, ctx=None):
    """당일 고점 대비 현재 위치(%) — 장대 윗꼬리(고점에서 밀린) 종목을 거르는 값.

    · 고점 = 마지막 봉(당일) 고가. 현재가 = allStocks 실시간 price(ctx) → 없으면 마지막 종가
    · 현재가가 일봉 고가보다 높으면(일봉이 몇 분 늦음) 고점을 현재가로 본다 → 0%
    · 봉이 없으면 None — 없는 값을 지어내지 않는다(그 조건은 판정 불가로 남긴다)
    """
    if not rows:
        return None
    high = rows[-1].get("h")
    price = (ctx or {}).get("price") or rows[-1].get("c")
    if not high or not price:
        return None
    high = max(float(high), float(price))
    if high <= 0:
        return None
    return (float(price) / high - 1.0) * 100.0


def sector_gate(ctx, top):
    """당일 주도섹터 상위 top개 테마 안인지 — (통과, 순위, 판정가능).

    · 순위는 build_condition_scan 이 만든 sector_rank(점유율 순위 + 회전율 상위 섹터)
    · 그날 주도섹터 집계가 없으면(장 시작 직후·휴장) 판정하지 않고 거르지도 않는다 —
      판정할 수 없는 조건으로 종목을 떨어뜨리면 '왜 안 잡혔는지' 설명할 수 없다
    """
    rank_map = (ctx or {}).get("sector_rank_map")
    if not isinstance(rank_map, dict):
        rank_map = {}
    theme = str((ctx or {}).get("theme") or (ctx or {}).get("sector") or "")
    if not rank_map:
        return True, None, False
    rank = rank_map.get(theme)
    return bool(rank and rank <= top), rank, True


def chg_in_range(chg, lo, hi):
    """당일 등락률이 lo~hi% 안인지 — 값이 없으면 False(판정 불가를 통과로 보지 않는다)."""
    if chg is None:
        return False
    try:
        v = float(chg)
    except (TypeError, ValueError):
        return False
    return float(lo) <= v <= float(hi)


def dual_buy_scan(rows, ctx=None):
    """양매수 주도주 — 외국인·기관이 같은 날 함께 순매수한 주도섹터 상승주 (v1.53).

    A [수급] 최근 발표일 외국인·기관 **동반 순매수** — investorStreak.dualStreak ≥ 1
              (수급 자료가 없거나 너무 오래됐으면 판정하지 않는다 — 통과로 보지 않는다)
    B [당일] 소속 테마가 당일 주도섹터 상위 3개 안 (그날 집계가 없으면 거르지 않는다)
    C [당일] 당일 등락률 +1.5%~+15% — 싱겁거나 이미 과열된 자리 제외
    D [당일] 당일 고점 대비 -3.5% 이내 — 윗꼬리로 밀린 자리 제외
    조건식: A and B and C and D — 당일 거래대금 300억↑ 교집합
    """
    if not rows or len(rows) < 21:
        return None
    closes = [r["c"] for r in rows]
    ma20 = _mean(closes[-20:])
    ctx = ctx or {}
    inv = ctx.get("investor") or {}
    dual = inv.get("dualStreak")
    as_of = str(inv.get("asOf") or "")
    fresh = False
    if as_of and len(as_of) == 8 and rows[-1].get("d"):
        try:
            gap_days = (datetime.strptime(str(rows[-1]["d"]), "%Y%m%d")
                        - datetime.strptime(as_of, "%Y%m%d")).days
            fresh = 0 <= gap_days <= DUAL_MAX_AGE_DAYS
        except ValueError:
            fresh = False
    cond_a = bool(dual and int(dual) >= 1 and fresh)
    sector_ok, sector_rank, sector_judged = sector_gate(ctx, DUAL_SECTOR_TOP)
    chg = ctx.get("chg")
    high_gap = day_high_gap(rows, ctx)
    cond = {
        "A": cond_a,
        "B": bool(sector_ok),
        "C": chg_in_range(chg, DUAL_CHG_RANGE[0], DUAL_CHG_RANGE[1]),
        "D": high_gap is not None and high_gap >= DUAL_HIGH_GAP,
    }
    gap20 = (closes[-1] / ma20 - 1) * 100 if ma20 else None
    bits = []
    if cond_a:
        bits.append(f"외인·기관 동반 {int(dual)}일")
    elif inv:
        bits.append("외인·기관 동반 아님")
    else:
        bits.append("수급 미확인")
    if sector_judged and sector_rank:
        bits.append(f"주도섹터 {sector_rank}위")
    if chg is not None:
        bits.append(f"당일 {chg:+.2f}%")
    if high_gap is not None:
        bits.append(f"고점 {high_gap:+.1f}%")
    return {
        "gap": round(gap20, 2) if gap20 is not None else None,
        "conditions": cond,
        "pass": all(cond.values()),
        "highGap": round(high_gap, 2) if high_gap is not None else None,
        "ma20dist": round(gap20, 2) if gap20 is not None else None,
        "sector": str(ctx.get("theme") or "") or None,
        "sectorRank": sector_rank,
        "dualStreak": int(dual) if dual is not None else None,
        "investorAsOf": as_of or None,
        "line2": " · ".join(bits),
        "reason": " · ".join(bits),
    }


def dual_buy_preselect(rows, ctx=None):
    """양매수 주도주 — 수급을 받기 전에 가격 조건(섹터·등락률·고점)만 먼저 본다.

    build_condition_scan 이 이 함수로 후보를 골라 그 종목의 외인·기관 순매매만 받는다
    (599종목 전수 수급은 받지 않는다). 판정 기준은 dual_buy_scan 의 B·C·D 와 같다.
    """
    if not rows or len(rows) < 21:
        return False
    ctx = ctx or {}
    sector_ok, _rank, _judged = sector_gate(ctx, DUAL_SECTOR_TOP)
    chg = ctx.get("chg")
    high_gap = day_high_gap(rows, ctx)
    return (bool(sector_ok)
            and chg_in_range(chg, DUAL_CHG_RANGE[0], DUAL_CHG_RANGE[1])
            and high_gap is not None and high_gap >= DUAL_HIGH_GAP)


def donjari_scan(rows, ctx=None):
    """파워 종가베팅 — 당일 주도섹터 · 강한 거래대금 · 상승 마감 (v1.55, 7번째 조건식).

    포착(하드 조건) — 당일 거래대금 1,200억↑(NXT 통합 1,500억 급) · 당일 상승 마감 · 당일 주도섹터 상위 8개
    그 위에서 10점 만점 감점제로 등급을 매긴다(수치가 아니라 위험 요인을 깎는 방식):
      · 윗꼬리: 당일 고점 대비 -4% 초과 -1점 · -8% 초과 -2점 · -12% 초과 -3점
      · 거래대금: 1,600억 미만 -1점
      · 상승 강도: 당일 +3% 미만 -3점 · +3~+7% -2점 · +7~+10% -1점 · +10%↑ 감점 없음
      · 거래량: 전일 대비 거래량비 1.0 미만 -1점(거래가 줄어든 종가)
      · 이평: 종가 5일선 아래 -2점 · 20일선 아래 -1점
      · 주도섹터 5위 밖 -1점
      · 과열: 20일선 이격 +45%↑ -1점(단 당일 +10%↑ 상승은 돌파 추세로 보고 면제)
    등급: 7점↑ 🟢 최우선 · 5~6점 🟡 후보 · 4점↓ ⚪ 약함 — 감점 사유를 함께 남겨
    '왜 이 점수인지' 화면에서 바로 보이게 한다(추정 없이 일봉·거래대금 실측만).
    애프터(NXT) 등락률은 표시만 하고 점수에는 넣지 않는다(2026-12-11 확정).
    """
    if not rows or len(rows) < 21:
        return None
    ctx = ctx or {}
    closes = [r["c"] for r in rows]
    ma5 = _mean(closes[-5:])
    ma20 = _mean(closes[-20:])
    chg = ctx.get("chg")
    value = ctx.get("value_eok")
    tail = day_high_gap(rows, ctx)
    sector_ok, sector_rank, sector_judged = sector_gate(ctx, DONJARI_SECTOR_TOP)

    above5 = bool(ma5 and closes[-1] >= ma5)
    above20 = bool(ma20 and closes[-1] >= ma20)
    aligned = bool(ma5 and ma20 and ma5 > ma20)
    gap20 = (closes[-1] / ma20 - 1) * 100 if ma20 else None
    # 애프터(NXT) 등락률 — 정규장 종가 대비. NXT 시세가 있는 실행에서만 실린다(없으면 None)
    after_price = ctx.get("after_price")
    after_chg = None
    if after_price and closes[-1]:
        try:
            after_chg = (float(after_price) / float(closes[-1]) - 1) * 100
        except (TypeError, ValueError, ZeroDivisionError):
            after_chg = None
    # 전일 대비 거래량비 — 거래가 줄어든 종가를 깎는다
    vol_ratio = None
    if len(rows) >= 2 and rows[-1].get("v") and rows[-2].get("v"):
        try:
            vol_ratio = float(rows[-1]["v"]) / float(rows[-2]["v"])
        except (TypeError, ValueError, ZeroDivisionError):
            vol_ratio = None

    chg_v = None
    if chg is not None:
        try:
            chg_v = float(chg)
        except (TypeError, ValueError):
            chg_v = None

    score = DONJARI_SCORE_BASE
    pen = []                     # 감점 사유 — 화면에 그대로 보여 준다
    if tail is not None:
        if tail < DONJARI_TAIL_STEP[1]:
            score -= 3; pen.append(f"윗꼬리 {tail:.1f}% (-3)")
        elif tail < DONJARI_TAIL_STEP[0]:
            score -= 2; pen.append(f"윗꼬리 {tail:.1f}% (-2)")
        elif tail < DONJARI_TAIL_GAP:
            score -= 1; pen.append(f"윗꼬리 {tail:.1f}% (-1)")
    if value is not None and value < DONJARI_PREF_VALUE:
        score -= 1; pen.append(f"대금 {value:,.0f}억 (-1)")
    if chg_v is not None:
        s1, s2, s3 = DONJARI_CHG_STEPS
        if chg_v < s1:
            score -= 3; pen.append(f"당일 상승 {chg_v:+.1f}% 약함 (-3)")
        elif chg_v < s2:
            score -= 2; pen.append(f"당일 상승 {chg_v:+.1f}% (-2)")
        elif chg_v < s3:
            score -= 1; pen.append(f"당일 상승 {chg_v:+.1f}% (-1)")
    if vol_ratio is not None and vol_ratio < DONJARI_VOL_DROP:
        score -= 1; pen.append(f"거래량 {vol_ratio:.2f}배 (-1)")
    if not above5:
        score -= 2; pen.append("5일선 아래 (-2)")
    if not above20:
        score -= 1; pen.append("20일선 아래 (-1)")
    if sector_judged and sector_rank and sector_rank > DONJARI_SECTOR_PREF:
        score -= 1; pen.append(f"주도섹터 {sector_rank}위 (-1)")
    if gap20 is not None and gap20 >= DONJARI_OVERHEAT:
        if chg_v is not None and chg_v >= DONJARI_OVERHEAT_FREE_CHG:
            pass                 # 오늘 +10%↑ 강한 상승으로 벌어진 이격 — 돌파 추세로 본다
        else:
            score -= 1; pen.append(f"20일선 +{gap20:.0f}% 과열 (-1)")
    score = max(0, min(DONJARI_SCORE_BASE, score))

    grade_text, grade_cls = DONJARI_GRADE_WEAK
    for cut, label, cls in DONJARI_GRADES:
        if score >= cut:
            grade_text, grade_cls = label, cls
            break

    # 오픈/고가/저가/종가 모양 — 감점 사유 옆에 붙는 보조 수치
    last = rows[-1]
    body = None
    if last.get("o") and last.get("c"):
        body = (last["c"] / last["o"] - 1) * 100
    cond = {
        "A": bool(sector_ok),
        "B": value is not None and value >= DONJARI_MIN_VALUE,
        "C": tail is not None and tail >= DONJARI_TAIL_GAP,
        "D": bool(above5 and above20 and aligned),
        "E": chg_v is not None and chg_v > 0,
    }
    # 포착은 A·B·E 로만 정한다 — C(고가 밀착)·D(정배열)는 점수로 깎는 위험 요인이다
    passed = bool(cond["A"] and cond["B"] and cond["E"])
    bits = []
    if sector_judged and sector_rank:
        bits.append(f"주도섹터 {sector_rank}위")
    if value is not None:
        bits.append(f"대금 {value:,.0f}억")
    if tail is not None:
        bits.append(f"고점 {tail:+.1f}%")
    if chg_v is not None:
        bits.append(f"당일 {chg_v:+.2f}%")
    if pen:
        penal_text = "감점 " + " · ".join(pen)
    else:
        penal_text = "감점 없음"
    return {
        "gap": round(gap20, 2) if gap20 is not None else None,
        "conditions": cond,
        "pass": passed,
        "djScore": int(score),
        "djGrade": grade_text,
        "djGradeClass": grade_cls,
        "djPenalty": pen,
        "djTail": round(tail, 2) if tail is not None else None,
        "djVolRatio": round(vol_ratio, 2) if vol_ratio is not None else None,
        "maAlign": aligned,
        "ma5dist": round((closes[-1] / ma5 - 1) * 100, 2) if ma5 else None,
        "ma20dist": round(gap20, 2) if gap20 is not None else None,
        "bodyPct": round(body, 2) if body is not None else None,
        "afterChg": round(after_chg, 2) if after_chg is not None else None,
        "sector": str(ctx.get("theme") or "") or None,
        "sectorRank": sector_rank,
        "djPenaltyText": penal_text,
        "line2": " · ".join(bits),
        "reason": " · ".join(bits) + " · " + penal_text,
    }


def donjari_preselect(rows, ctx=None):
    """파워 종가베팅 — 가격·섹터·거래대금 조건만 먼저 보는 후보 선별(수급을 쓰지 않는다)."""
    if not rows or len(rows) < 21:
        return False
    ctx = ctx or {}
    chg = ctx.get("chg")
    value = ctx.get("value_eok")
    sector_ok, _rank, _judged = sector_gate(ctx, DONJARI_SECTOR_TOP)
    return (bool(sector_ok)
            and value is not None and float(value) >= DONJARI_MIN_VALUE
            and chg is not None and float(chg) > 0)


def rebreak_scan(rows, ctx=None):
    """눌림 후 재돌파 — 강한 고점 뒤 1~3일 쉬고 그 고점을 거래량과 함께 다시 넘는 종목 (v1.53).

    A [일] 단기 고점 — 오늘을 뺀 최근 5거래일 중 최고 고가일이 1~3거래일 전이고
              그날 거래대금이 300억 이상(강한 거래대금으로 만든 고점)
    B [일] 눌림 — 고점일 종가 대비 -12%~-2% 조정(너무 얕으면 안 쉰 것, -12% 아래는 무너진 것)
    C [당일] 재돌파 — 종가가 고점일 종가를 넘고 5일선 위(직전 단기 고점·5일선 재돌파)
    D [당일] 거래량 — 오늘 거래량이 최근 5일 평균의 1.2배 이상(재돌파에 실린 거래량)
    E [당일] 등락률 +3%~+15%
    F [당일] 고점 대비 -3% 이내
    G [과열 제외] 5·20일선 이격 20% 미만 — 이미 벌어진 자리에서의 늦은 추격 제외
    조건식: A and B and C and D and E and F and G — 당일 거래대금 300억↑ 교집합
    """
    if not rows or len(rows) < 25:
        return None
    closes = [r["c"] for r in rows]
    highs = [r["h"] for r in rows]
    vols = [r["v"] for r in rows]
    dates = [r["d"] for r in rows]
    n = len(closes)
    ctx = ctx or {}
    if not closes[-2]:
        return None
    chg = ctx.get("chg")
    if chg is None:
        chg = (closes[-1] / closes[-2] - 1) * 100
    high_gap = day_high_gap(rows, ctx)
    lo, hi = n - 1 - REBREAK_HI_BARS, n - 2          # 오늘을 뺀 최근 5거래일
    hi_i = max(range(lo, hi + 1), key=lambda i: highs[i])
    adj = (n - 1) - hi_i - 1                          # 고점 이후 눌림 일수
    if adj < 1 or hi_i + 1 > n - 2:
        return None                                   # 고점이 오늘 바로 전봉 — 눌림 구간이 없다
    hi_value = (closes[hi_i] * vols[hi_i] / 1e8) if vols[hi_i] else 0.0
    pull_low = min(closes[hi_i + 1:n - 1])            # 눌림 구간 최저 종가
    pull_pct = (pull_low / closes[hi_i] - 1) * 100 if closes[hi_i] else None
    ma5 = _mean(closes[-5:])
    ma20 = _mean(closes[-20:])
    vol5 = _mean(vols[-6:-1])
    spread = (ma5 - ma20) / ma20 * 100 if ma20 else None
    vol_ratio = (vols[-1] / vol5) if vol5 else None
    cond = {
        "A": REBREAK_ADJ[0] <= adj <= REBREAK_ADJ[1] and hi_value >= REBREAK_HI_VALUE,
        "B": pull_pct is not None and REBREAK_PULL[0] <= pull_pct <= REBREAK_PULL[1],
        "C": closes[-1] > closes[hi_i] and bool(ma5) and closes[-1] > ma5,
        "D": vol_ratio is not None and vol_ratio >= REBREAK_VOL_X,
        "E": chg_in_range(chg, REBREAK_CHG_RANGE[0], REBREAK_CHG_RANGE[1]),
        "F": high_gap is not None and high_gap >= REBREAK_HIGH_GAP,
        "G": spread is not None and spread < REBREAK_MAX_SPREAD,
    }
    bits = [f"단기 고점 {_mmdd(dates[hi_i])} {adj}일 전"]
    if pull_pct is not None:
        bits.append(f"눌림 {pull_pct:+.1f}%")
    if vol_ratio is not None:
        bits.append(f"거래량 {vol_ratio:.1f}배")
    bits.append(f"당일 {chg:+.2f}%")
    if high_gap is not None:
        bits.append(f"고점 {high_gap:+.1f}%")
    if spread is not None:
        bits.append(f"5·20 이격 {spread:+.1f}%")
    return {
        "gap": round(spread, 2) if spread is not None else None,
        "conditions": cond,
        "pass": all(cond.values()),
        "highGap": round(high_gap, 2) if high_gap is not None else None,
        "ma20dist": round((closes[-1] / ma20 - 1) * 100, 2) if ma20 else None,
        "volRatio": round(vol_ratio, 2) if vol_ratio is not None else None,
        "ma5_20SpreadPct": round(spread, 2) if spread is not None else None,
        "rebreak": {"date": dates[hi_i], "daysAgo": adj,
                    "high": highs[hi_i], "close": closes[hi_i],
                    "valueEok": round(hi_value, 1)},
        "line2": " · ".join(bits),
        "reason": " · ".join(bits),
    }

# ---------------------------------------------------------------- 종가베팅 핵심 지표
#  ① 52주 신고가 근접(high52)  ② 앞전 매물대 소화(shelf)  ③ 오후장 수급(pm)
#  모두 일봉·분봉 실측값만 쓴다 — 모자란 봉은 "계산 불가"로 두고 추정하지 않는다.
def high52_signal(rows, bars: int = HIGH52_BARS, price=None):
    """52주(250거래일) 신고가 대비 이격과 위치 — 당일 봉을 뺀 직전 고가와 비교.

    · 고점 기준: 당일 봉을 제외한 최근 250거래일 최고가(장중 고가)
      → 오늘 장중에 신고가를 찍고 밀린 경우도 '이격'이 정직하게 나온다
    · price: 현재가(allStocks 실시간 값) — 장중에는 일봉 마지막 종가가 늦을 수 있다
    · state: 돌파 / 신고가 근접(-5% 이내) / 10% 이내(-10% 이내) / ""(멀다)
    · todayBreak: 오늘 고가가 직전 52주 고가를 넘었는지(장중 신고가 경신)
    """
    if not rows or len(rows) < 61:
        return None
    win = rows[-(bars + 1):-1]                 # 당일 봉 제외
    if not win:
        return None
    hi_row = max(win, key=lambda r: r["h"])
    hi = hi_row["h"]
    close = price or rows[-1]["c"]
    if not hi or not close:
        return None
    gap = (close / hi - 1) * 100
    if close >= hi:
        state = "돌파"
    elif gap >= -5.0:
        state = "신고가 근접"
    elif gap >= -EDGE_NEAR_PCT:
        state = "10% 이내"
    else:
        state = ""
    return {
        "high": hi,
        "highDate": hi_row["d"],
        "price": close,
        "gap": round(gap, 2),
        "state": state,
        "near": gap >= -EDGE_NEAR_PCT,
        "todayBreak": bool(rows[-1]["h"] > hi),
        "bars": len(win),
        "partial": len(win) < bars,      # 상장 이력이 짧아 52주를 다 못 쓴 경우
    }


def volume_shelf(rows, days: int = SHELF_DAYS, price=None):
    """앞전 매물대 소화 — 최근 60거래일 최대 거래량일(직전 대량 매물대) 위 안착 여부.

    · 당일 봉은 빼고 센다(오늘 대량 거래는 '앞전' 매물대가 아니다)
    · overHigh(완전 소화): 현재가 ≥ 그날 고가 · overClose(부분): 현재가 ≥ 그날 종가
    """
    if not rows or len(rows) < days + 1:
        return None
    win = rows[-(days + 1):-1]
    shelf = max(win, key=lambda r: r["v"])
    close = price or rows[-1]["c"]
    if not shelf["v"] or not close or not shelf["h"]:
        return None
    over_close = close >= shelf["c"]
    over_high = close >= shelf["h"]
    return {
        "date": shelf["d"],
        "close": shelf["c"],
        "high": shelf["h"],
        "vol": shelf["v"],
        "value_eok": round(shelf["c"] * shelf["v"] / 1e8, 1),
        "overClose": over_close,
        "overHigh": over_high,
        "gapHigh": round((close / shelf["h"] - 1) * 100, 2),
        "state": "매물대 소화" if over_high else ("종가 위" if over_close else ""),
        "days": len(win),
    }


def fetch_minute_bars(code: str, day: str):
    """장중 분봉 [(HHMM, 가격, 누적거래량)] — 당일 봉만. 실패하면 None.

    네이버 fchart 분봉은 `YYYYMMDDHHMM|null|null|null|가격|누적거래량` 형식이고,
    거래량은 그날 누적값이다 — 분당 거래량은 앞 봉과의 차이로 구한다.
    """
    text = get_text(MINUTE_URL.format(code=code), "euc-kr", timeout=15)
    if not text:
        return None
    out = {}
    for m in re.finditer(r'item data="([^"]+)"', text):
        parts = m.group(1).split("|")
        if len(parts) < 6 or len(parts[0]) < 12:
            continue
        stamp = parts[0]
        if not stamp.startswith(day):
            continue
        try:
            hm = int(stamp[8:10]) * 60 + int(stamp[10:12])
            price = int(parts[4])
            cum = int(parts[5])
        except ValueError:
            continue
        if price <= 0:
            continue
        out[hm] = (price, cum)
    return [(hm, out[hm][0], out[hm][1]) for hm in sorted(out)] or None


class AfternoonFlow:
    """오후장(13:00 이후) 거래대금 비중·등락률 — 장중 분봉 실측.

    09:00~13:00 오전장에는 **억지로 계산하지 않는다**. `pass=None`(대기)으로 두고
    화면은 `오전장 진행 중`으로 표시한다. 13:30 이전 30분 남짓도 비중을 판정하기에
    이르므로 `오후장 초반`으로 대기 처리한다.
    """

    def __init__(self, now: datetime, limit: int = PM_MAX_FETCH):
        self.now = now
        self.limit = limit
        self.phase = self._phase()
        self.cache: dict[str, dict | None] = {}
        self.fetched = 0
        self.planning = False          # 후보 선별 단계 — 분봉을 받지 않고 대기로만 답한다
        self.skipped: set[str] = set()  # 한도·실패로 분봉을 못 받은 종목

    def _phase(self) -> str:
        if self.now.weekday() >= 5:
            return "휴장"
        hm = self.now.hour * 60 + self.now.minute
        if hm < PM_START_MIN:
            return "오전장 진행 중"
        if hm < PM_JUDGE_MIN:
            return "오후장 초반"
        if hm < PM_END_MIN:
            return "오후장 실측 중"
        return "오후장 마감"

    def pending(self) -> bool:
        return self.phase in ("오전장 진행 중", "오후장 초반", "휴장")

    def _measure(self, code: str):
        bars = fetch_minute_bars(code, self.now.strftime("%Y%m%d"))
        if not bars:
            return None
        px13 = None
        for hm, px, _cum in bars:
            if hm <= PM_START_MIN:
                px13 = px
        pm = [b for b in bars if PM_START_MIN <= b[0] <= PM_END_MIN]
        if not pm or px13 is None:
            return None
        value = 0.0                      # 13:00 이후 분당 (누적거래량 차이 × 가격) 합
        prev = None
        for hm, px, cum in bars:
            if hm < PM_START_MIN:
                prev = cum
                continue
            if hm > PM_END_MIN:
                break
            if prev is not None and cum > prev:
                value += (cum - prev) * px
            prev = cum
        end_hm, end_px, _c = pm[-1]
        return {"px13": px13, "px": end_px, "valueWon": value,
                "at": f"{end_hm // 60:02d}:{end_hm % 60:02d}"}

    def _measure_safe(self, code: str):
        try:
            return self._measure(code)
        except Exception as exc:            # noqa: BLE001 - 분봉 실패는 조건만 비운다
            warn(f"분봉 조회 실패 {code}({type(exc).__name__})")
            return None

    def warm(self, codes, workers: int = 8) -> None:
        """판정 시각(13:30) 이후 후보 종목 분봉을 미리 병렬로 받아 둔다.

        오전장·오후장 초반에는 아예 호출하지 않는다 — 억지 계산 금지.
        """
        if self.pending() or not codes:
            return
        todo = [str(c) for c in codes if str(c) not in self.cache][:self.limit]
        if not todo:
            return
        with ThreadPoolExecutor(max_workers=workers) as pool:
            for code, res in zip(todo, pool.map(self._measure_safe, todo)):
                self.cache[code] = res
                self.fetched += 1

    def get(self, code: str, value_eok=None):
        """종목 하나의 오후장 수급 — 판정 전이면 status만 돌려준다(API 호출 없음).

        돌려주는 세 가지를 화면·판정이 구분한다.
        · 대기(pass=None, status=PM_WAIT_STATES) : 13:30 전·휴장 — 아직 판정하지 않음
        · 미측정(pass=None, status=PM_MISS_STATE) : 분봉 실패·한도 초과 — 판정 불가
        · 판정(pass=True/False, pmShare·chgPm)     : 13:00~15:30 분봉 실측
        """
        if self.pending():
            return {"status": self.phase, "pass": None,
                    "basis": "13:00부터 분봉 실측(오전장은 계산하지 않음)"}
        if self.planning and code not in self.cache:
            # 후보 선별 — 분봉 없이 '아직 판정 전'으로 답해 후보만 모은다(호출 없음)
            return {"status": self.phase, "pass": None, "planned": True,
                    "basis": "후보 선별 단계(분봉 미조회)"}
        if code not in self.cache:
            if self.fetched >= self.limit:
                self.skipped.add(code)
                return {"status": PM_MISS_STATE, "pass": None, "measured": False,
                        "basis": f"분봉 조회 한도({self.limit}종목) 초과"}
            self.fetched += 1
            try:
                self.cache[code] = self._measure(code)
            except Exception as exc:        # noqa: BLE001 - 분봉 실패는 조건만 비운다
                warn(f"분봉 조회 실패 {code}({type(exc).__name__})")
                self.cache[code] = None
        base = self.cache.get(code)
        if not base:
            self.skipped.add(code)
            return {"status": PM_MISS_STATE, "pass": None, "measured": False,
                    "basis": "분봉을 받지 못해 미판정"}
        chg = (base["px"] / base["px13"] - 1) * 100 if base["px13"] else None
        share = None
        if value_eok:
            share = (base["valueWon"] / 1e8) / float(value_eok) * 100
        inflow = share is not None and share >= PM_SHARE_MIN
        up = chg is not None and chg > 0
        return {
            "status": self.phase,
            "pmShare": round(min(max(share, 0.0), 100.0), 1) if share is not None else None,
            "chgPm": round(chg, 2) if chg is not None else None,
            "px13": base["px13"],
            "px": base["px"],
            "at": base["at"],
            "inflow": bool(inflow),
            "up": bool(up),
            "pass": bool(inflow and up),
            "basis": "13:00~15:30 분봉 실측",
        }


def closing_edge_scan(rows, ctx):
    """종가베팅 핵심 — 52주 신고가 근접/매물대 소화 + 수급·강세 + 오후장 유입.

    A [일] 52주(250거래일) 신고가 대비 -10% 이내(돌파 포함)
    B [일] 직전 60일 최대 거래량일(앞전 매물대) 고가 위 = 매물대 소화
    C [수급] 외인·기관 2일 이상 연속 순매수 또는 지수 대비 +2%p 강세
    D [분봉] 13:00 이후 거래대금 비중 30% 이상 + 13:00 대비 우상향
    E [당일] 주도섹터 상위 3개 테마 안 (그날 집계가 없으면 거르지 않는다 — v1.24)
    F [당일] 당일 등락률 +3%~+15% — 종배로 담을 만한 상승폭만 (v1.24)
              +20% 이상 극단 과열은 제외한다(v1.53 — 실전 기준)
    G [당일] 당일 고점 대비 -3% 이내 — 윗꼬리로 밀린 종목 제외 (v1.24)
    조건식: (A or B) and C and D and E and F and G — 당일 거래대금 300억↑ 교집합
    13:00 이전에는 D를 판정하지 않는다(pending) — 대기 상태로 목록에 남기고 화면에 표시.

    v1.53 실전 기준 — 장 막판까지 당일 중심가((고가+저가)/2)·시가 위를 지킨 종목에
    **우선순위 가점**을 준다(판정 조건이 아니라 정렬·표시용): edgePriority 2 = 중심가·시가
    모두 유지, 1 = 한쪽만, 0 = 둘 다 아래(과열 제외). 화면은 점수 높은 종목을 먼저 보여 준다.
    """
    if not rows or len(rows) < 61:
        return None
    w52 = (ctx or {}).get("w52") or high52_signal(rows, price=(ctx or {}).get("price"))
    shelf = (ctx or {}).get("shelf") or volume_shelf(rows, price=(ctx or {}).get("price"))
    if not w52 and not shelf:
        return None
    chg = (ctx or {}).get("chg")
    index_chg = (ctx or {}).get("index_chg")
    rel = (chg - index_chg) if (chg is not None and index_chg is not None) else None
    inv = (ctx or {}).get("investor") or {}
    streak = max(int(inv.get("dualStreak") or 0), int(inv.get("instStreak") or 0),
                 int(inv.get("frgnStreak") or 0))
    pm = (ctx or {}).get("pm") or {}
    pm_status = str(pm.get("status") or "")
    unmeasured = pm.get("pass") is None
    # 대기 = 시각이 안 됐거나(오전장·휴장) 후보 선별 단계 — 그때만 D 없이 목록에 남긴다.
    # 분봉을 못 받은 '미측정'은 대기가 아니다(끝나고도 대기로 남던 원인).
    pending = bool(unmeasured and (pm_status in PM_WAIT_STATES or pm.get("planned")))
    high_gap = day_high_gap(rows, ctx)
    sector_ok, sector_rank, sector_judged = sector_gate(ctx, EDGE_SECTOR_TOP)
    # 장 막판 유지(중심가·시가) — 실전 우선순위 가점 (v1.53)
    last = rows[-1]
    price = (ctx or {}).get("price") or last.get("c")
    day_high, day_low = last.get("h"), last.get("l")
    center = ((day_high + day_low) / 2) if (day_high and day_low) else None
    hold_center = bool(price is not None and center is not None and price >= center)
    hold_open = bool(price is not None and last.get("o") and price >= last["o"])
    overheat = chg is not None and chg >= EDGE_OVERHEAT_CHG
    priority = 0 if overheat else (2 if (hold_center and hold_open) else 1)
    cond = {
        "A": bool(w52 and w52["near"]),
        "B": bool(shelf and shelf["overHigh"]),
        "C": bool(streak >= INVESTOR_MIN_STREAK or (rel is not None and rel >= EDGE_REL_MIN)),
        "D": bool(pm.get("pass") is True),
        "E": bool(sector_ok),
        "F": chg_in_range(chg, EDGE_CHG_RANGE[0], EDGE_CHG_RANGE[1]) and not overheat,
        "G": high_gap is not None and high_gap >= EDGE_HIGH_GAP,
    }
    passed = ((cond["A"] or cond["B"]) and cond["C"] and (cond["D"] or pending)
              and cond["E"] and cond["F"] and cond["G"])
    bits = []
    if w52 and w52["state"]:
        bits.append(f"52주 {w52['gap']:+.1f}%")
    if streak >= INVESTOR_MIN_STREAK:
        bits.append(f"외인·기관 {streak}일 연속")
    elif rel is not None:
        bits.append(f"지수 대비 {rel:+.1f}%p")
    if pending:
        bits.append("오후장 대기")
    elif pm.get("pass"):
        bits.append(f"오후 비중 {pm.get('pmShare')}% · {pm.get('chgPm'):+.1f}%")
    elif unmeasured:
        bits.append("오후장 미측정")
    if sector_judged and sector_rank:
        bits.append(f"주도섹터 {sector_rank}위")
    if chg is not None:
        bits.append(f"당일 {chg:+.2f}%")
    if high_gap is not None:
        bits.append(f"당일 고점 {high_gap:+.1f}%")
    if priority == 2:
        bits.append("중심가·시가 유지")
    elif priority == 1 and price is not None:
        bits.append("시가 아래" if not hold_open else "중심가 아래")
    return {
        "gap": round(rel, 2) if rel is not None else 0.0,
        "highGap": round(high_gap, 2) if high_gap is not None else None,
        "sector": str((ctx or {}).get("theme") or "") or None,
        "sectorRank": sector_rank,
        "conditions": cond,
        "pass": bool(passed),
        "pending": bool(pending),
        "edgePriority": priority,
        "holdCenter": hold_center,
        "holdOpen": hold_open,
        "center": round(center) if center is not None else None,
        "openPrice": last.get("o"),
        "line2": " · ".join(bits),
    }


# ---------------------------------------------------------------- 종가베팅 시장 경계 (v1.53)
def event_items(entry, keys=("todayEvents", "tomorrowEvents")):
    """data.json 항목의 오늘·내일 일정 항목만 꺼낸다 — 시장 경계 배지의 입력.

    · `todayEvents`(장전·장중) · `tomorrowEvents`(마감 뒤) 둘 다 같은 모양이다
      ({date, when, label, items:[{title, cat, stars, time}]})
    · 없는 값은 지어내지 않는다(목록이 없으면 배지 판단에서 뺀다)
    """
    out = []
    for key in keys:
        blk = (entry or {}).get(key)
        if not isinstance(blk, dict):
            continue
        when = str(blk.get("when") or "") or ("today" if key == "todayEvents" else "tomorrow")
        for item in blk.get("items") or []:
            if not isinstance(item, dict):
                continue
            out.append({"title": str(item.get("title") or ""),
                        "cat": str(item.get("cat") or ""),
                        "stars": to_int(item.get("stars")) or 0,
                        "time": str(item.get("time") or ""),
                        "when": when})
    return out


def _index_reverse(index_series):
    """지수 5·20일선 역배열 — [(이름, 5이평, 20이평)] (자료가 20거래일보다 짧으면 건너뜀)."""
    out = []
    for key, name in (("KOSPI", "코스피"), ("KOSDAQ", "코스닥")):
        ser = (index_series or {}).get(key) or {}
        closes = [float(c) for c in (ser.get("c") or []) if c]
        if len(closes) < 20:
            continue
        ma5, ma20 = _mean(closes[-5:]), _mean(closes[-20:])
        if ma5 and ma20 and ma5 < ma20:
            out.append((name, round(ma5, 2), round(ma20, 2)))
    return out


def _flow_dual_sell(flows):
    """코스피+코스닥 외인·기관 동반 순매도 — (동반여부, 외인합, 기관합) 억 원."""
    frgn, orgn, seen = 0.0, 0.0, False
    for blk in flows or []:
        if not isinstance(blk, dict):
            continue
        for row in blk.get("rows") or []:
            try:
                eok = float((row or {}).get("eok"))
            except (TypeError, ValueError):
                continue
            name = str((row or {}).get("name") or "")
            if "외국" in name:
                frgn += eok; seen = True
            elif "기관" in name:
                orgn += eok; seen = True
    if seen and frgn < 0 and orgn < 0 and (frgn + orgn) <= PULSE_DUAL_SELL:
        return True, frgn, orgn
    return False, frgn, orgn


def _second_thursday(date_str):
    """선물·옵션 동시만기일(매월 두 번째 목요일) 여부 — date_str 'YYYY-MM-DD'."""
    try:
        d = datetime.strptime(str(date_str)[:10], "%Y-%m-%d")
    except (TypeError, ValueError):
        return False
    if d.weekday() != 3:                 # 목요일
        return False
    return 8 <= d.day <= 14              # 두 번째 목요일(8~14일)


def _major_events(events, date_str=""):
    """대형 매크로 이벤트 — 오늘·내일 일정 중 FOMC·CPI·동시만기 같은 말이 있는 항목 + 동시만기 자동 판정.

    · '★3 실적발표'처럼 무거워 보이지만 종배 방향을 정하지는 않는 일정은 잡지 않는다
    · 동시만기일은 달력으로 계산해 일정 자료에 없어도 잡힌다(당일·전일 모두)
    """
    hot = []
    if _second_thursday(date_str):
        hot.append("선물·옵션 동시만기일")
    for ev in events or []:
        title = str((ev or {}).get("title") or "")
        if not title:
            continue
        if any(w in title for w in PULSE_EVENT_WORDS):
            if hot and "동시만기" in title and any("동시만기" in h for h in hot):
                continue                    # 달력으로 잡힌 동시만기와 같은 일정 — 두 번 쓰지 않는다
            if title not in hot:
                hot.append(title)
    return hot


def market_pulse(index_chg, events, *, flows=None, index_series=None, date_str=""):
    """조건식 전체 장세 가드 — 안 좋은 장 3대 기준으로 오늘 매매를 줄일까 (v1.54).

    ① 추세 이탈: 코스피·코스닥 중 하나라도 5·20일선 역배열(5일선 < 20일선)
    ② 급락·수급 이탈: 코스피·코스닥 중 하나라도 당일 -1.5% 이하,
                       또는 코스피+코스닥 외인·기관 동반 순매도 합 -3,000억 이하
    ③ 대형 매크로 이벤트: FOMC·CPI·동시만기 등 당일/전일(일정 + 동시만기 달력)
    0개 정상 · 1개 ⚠️ 주의(비중 절반) · 2개↑ 🛑 경계(컷 강화·관망)
    포착 판정은 건드리지 않는다 — 화면이 조건식 위에 띄우는 안내다.
    """
    chips = []
    # ① 추세
    rev = _index_reverse(index_series)
    if rev:
        chips.append({"k": "추세",
                      "text": " · ".join(f"{n} 5·20 역배열" for n, _a, _b in rev),
                      "detail": " · ".join(f"{n} 5일 {a:,.2f} < 20일 {b:,.2f}" for n, a, b in rev)})
    # ② 급락·수급
    weak = []
    for name, key in (("코스피", "KOSPI"), ("코스닥", "KOSDAQ")):
        try:
            v = float((index_chg or {}).get(key))
        except (TypeError, ValueError):
            continue
        if v <= PULSE_DROP:
            weak.append(f"{name} {v:+.1f}%")
    dual, frgn, orgn = _flow_dual_sell(flows)
    if weak or dual:
        parts = weak[:]
        detail = []
        if dual:
            parts.append(f"외인·기관 동반 -{abs(frgn + orgn):,.0f}억")
            detail.append(f"코스피+코스닥 외국인 {frgn:+,.0f}억 · 기관 {orgn:+,.0f}억")
        chips.append({"k": "급락·수급", "text": " · ".join(parts), "detail": " · ".join(detail)})
    # ③ 대형 이벤트
    hot = _major_events(events, date_str)
    if hot:
        chips.append({"k": "이벤트",
                      "text": " · ".join(hot[:2]) + (" 외" if len(hot) > 2 else ""),
                      "detail": " · ".join(hot)})
    level = min(len(chips), 2)
    text = PULSE_TEXT.get(level, "")
    exit_guide = ("NXT 기준: 시가/중심가 이탈 시 즉시 컷 · 신규 진입은 관망" if level >= 2
                  else "NXT 기준: 시가/중심가 이탈 시 당일 컷")
    return {"level": level, "active": level >= 1,
            "label": "정상" if level == 0 else text.split(" · ")[0],
            "reasons": [c["text"] for c in chips],
            "chips": chips,
            "index": {k: (index_chg or {}).get(k) for k in ("KOSPI", "KOSDAQ")},
            "events": hot[:6],
            "rule": f"5·20 역배열 / 당일 -{abs(PULSE_DROP):.1f}%↓ 또는 외인·기관 -{abs(PULSE_DUAL_SELL):,}억↑ / "
                    "FOMC·CPI·동시만기 같은 대형 일정",
            "text": text, "exitGuide": exit_guide}


def market_guard(index_chg, events, **kw):
    """종가베팅 시장 경계 — v1.54부터 조건식 전체 장세 가드(market_pulse)와 같은 판정을 쓴다.

    · 예전 호출부·테스트 호환을 위해 이름과 `active`·`text`·`exitGuide` 키는 그대로 둔다
    · 1단계(주의)도 `active` 로 본다 — 화면은 단계별 문구를 쓴다
    """
    return market_pulse(index_chg, events, **kw)


# ---------------------------------------------------------------- 주도돌파 100점
def _cap(value, hi):
    """0~hi 사이로 자른다(점수 계산용 — 음수는 0)."""
    if value is None:
        return 0.0
    return max(0.0, min(float(value), float(hi)))


def d1_signal_days(rows, strong=None, window=BREAKOUT_WIN_BARS):
    """정배열 + 강한 상승일 → (신호일 index, 그날 등락률, 다음날 종가 수익률) 목록.

    · 신호일 i: 그 시점의 20·60이평이 정배열(종가 > 20이평 > 60이평)이고
      종가 등락률이 strong% 이상(strong=None 이면 등락률 조건 없이 정배열만)
    · D+1 = 바로 다음 거래일 종가 수익률((다음 종가 ÷ 신호일 종가 − 1)×100)
    · 창: 최근 window 거래일 — 마지막 봉은 다음 봉이 없어 신호에서 빠진다
    · 각 날의 이평은 그 시점 값으로 계산한다(미래 참조 없음)
    """
    closes = [r["c"] for r in rows or []]
    n = len(closes)
    if n < 62:
        return []
    start = max(60, n - window - 1)
    out = []
    for i in range(start, n - 1):
        ma20 = _mean(closes[i - 19:i + 1])
        ma60 = _mean(closes[i - 59:i + 1])
        if not ma20 or not ma60 or not (closes[i] > ma20 > ma60):
            continue
        prev = closes[i - 1]
        if not prev:
            continue
        chg = (closes[i] / prev - 1) * 100
        if strong is not None and chg < strong:
            continue
        nxt = closes[i + 1]
        if not nxt:
            continue
        out.append((i, round(chg, 2), round((nxt / closes[i] - 1) * 100, 2)))
    return out


def d1_winrate(rows, window=BREAKOUT_WIN_BARS):
    """유사 강세일 D+1 승률·평균 수익률 — 표본이 적으면 기준을 넓혀 다시 센다.

    정배열 +5%↑ → (3건 미만이면) 정배열 +3%↑ → (그래도 3건 미만이면) 정배열 상승일.
    n·m·rate·avg 는 실측값만, 어느 기준으로 셌는지(rule)를 함께 돌려준다.
    """
    tiers = ((BREAKOUT_STRONG, f"정배열 +{BREAKOUT_STRONG:.0f}%↑"),
             (BREAKOUT_STRONG_WIDE, f"정배열 +{BREAKOUT_STRONG_WIDE:.0f}%↑"),
             (None, "정배열 상승일"))
    for strong, label in tiers:
        sigs = d1_signal_days(rows, strong, window) or []
        if len(sigs) >= BREAKOUT_MIN_SAMPLES or strong is None:
            gains = [g for _i, _c, g in sigs]
            n = len(gains)
            up = sum(1 for g in gains if g > 0)
            avg = _mean(gains) if gains else None
            return {
                "n": n, "m": up,
                "rate": round(up / n * 100, 1) if n else None,
                "avg": round(avg, 2) if avg is not None else None,
                "rule": label,
            }
    return {"n": 0, "m": 0, "rate": None, "avg": None, "rule": "표본 없음"}


def breakout_score_scan(rows, ctx):
    """주도돌파 100점 — 정배열 상승 추세 + 지수 대비 강세 종목을 100점으로 채점한다.

    A [일] 0봉전 종가 > 20이평 > 60이평 (정배열 상승 추세)
    B [당일] 종목 등락률 > 소속 지수 등락률 (지수 대비 초과 강세)
    C [당일] 종목 등락률 > 0% (상승)
    조건식: A and B and C — 당일 거래대금 300억↑ 교집합(SCANNER_DEFS.minValue)

    점수(총 100) = 주도 섹터·지수 초과 40 + 정배열·이평 돌파 25
                 + 유사 강세일 D+1 승률·기대수익 25 + 거래대금·회전율 10
    점수가 BREAKOUT_MIN_SCORE(51)를 넘지 못하면 목록에서 뺀다.
    """
    ctx = ctx or {}
    closes = [r["c"] for r in rows or []]
    n = len(closes)
    if n < 61:                                # 60이평 + 당일 봉
        return None
    ma20 = _mean(closes[-20:])
    ma60 = _mean(closes[-60:])
    ma120 = _mean(closes[-120:]) if n >= 120 else None
    if not ma20 or not ma60:
        return None
    close = closes[-1]
    chg = ctx.get("chg")
    index_chg = ctx.get("index_chg")
    rel = (chg - index_chg) if (chg is not None and index_chg is not None) else None
    cond = {
        "A": bool(close > ma20 > ma60),
        "B": bool(rel is not None and rel > 0),
        "C": bool(chg is not None and chg > 0),
    }
    passed = cond["A"] and cond["B"] and cond["C"]

    # ── 1) 정배열·이평 돌파 (25) ─────────────────────────────────────────────
    trend = 0
    if close > ma20:
        trend += 5
    if ma20 > ma60:
        trend += 7
    if ma120 and ma60 > ma120:
        trend += 7
    if ma120 and close >= ma120:
        trend += 3
    fresh = False                              # 최근 5봉 안 20·60이평 상향 돌파
    for i in range(max(60, n - 5), n):
        if i < 61:
            continue
        prev20 = _mean(closes[i - 21:i])
        cur20 = _mean(closes[i - 20:i + 1])
        prev60 = _mean(closes[i - 61:i])
        cur60 = _mean(closes[i - 60:i + 1])
        if not (prev20 and cur20 and prev60 and cur60):
            continue
        if (closes[i - 1] <= prev20 and closes[i] > cur20) or \
           (closes[i - 1] <= prev60 and closes[i] > cur60):
            fresh = True
            break
    if fresh:
        trend += 3
    trend = int(_cap(trend, BREAKOUT_CAP["trend"]))

    # ── 2) 주도 섹터·지수 초과 강도 (40) ─────────────────────────────────────
    lead = 0.0
    if rel is not None:
        lead += 16 * _cap(rel / 8.0, 1)                     # 지수 대비 +8%p = 만점
    rank = ctx.get("sector_rank")
    if rank and rank <= (ctx.get("dominance_top") or 0):
        lead += 11                                          # 주도 섹터(상위 3~4) 소속
    share = ctx.get("sector_share")
    if share:
        lead += 8 * _cap(share / 20.0, 1)                   # 섹터 점유율 20% = 만점
    if chg is not None:
        lead += 5 * _cap(chg / 5.0, 1)                      # 당일 상승 강도(+5% = 만점)
    lead = int(round(_cap(lead, BREAKOUT_CAP["lead"])))

    # ── 3) 유사 강세일 D+1 실측 승률·기대수익 (25) ───────────────────────────
    wr = d1_winrate(rows)
    nn, mm = int(wr.get("n") or 0), int(wr.get("m") or 0)
    conf = nn / (nn + 4.0)                                  # 표본 신뢰도(1건 0.2 · 7건 0.64)
    adjusted = (mm + 2.0) / (nn + 4.0) if nn else 0.5       # 표본 적으면 50%로 수축
    win = 15 * _cap((adjusted - 0.40) / 0.40, 1)            # 승률 40%→0 · 80%→15
    if wr.get("avg") is not None:
        win += 10 * _cap((wr["avg"] + 1.0) / 5.0, 1) * conf  # 평균 +4%→만점 · -1%→0
    win = int(round(_cap(win, BREAKOUT_CAP["win"])))

    # ── 4) 거래대금·시총 대비 회전율 (10) ────────────────────────────────────
    value_eok = float(ctx.get("value_eok") or 0)
    flow = 0.0
    if value_eok > BREAKOUT_MIN_VALUE:
        flow += 6 * _cap(math.log(value_eok / BREAKOUT_MIN_VALUE)
                         / math.log(2000 / BREAKOUT_MIN_VALUE), 1)
    turn = ctx.get("turn")
    if turn:
        flow += 4 * _cap(float(turn) / 5.0, 1)              # 회전율 5% = 만점
    flow = int(round(_cap(flow, BREAKOUT_CAP["flow"])))

    parts = {"lead": lead, "trend": trend, "win": win, "flow": flow}
    score = min(100, sum(parts.values()))
    # 51점 초과만 목록에 올린다(52점 이상) — 조건을 맞아도 점수가 낮으면 제외
    passed = bool(passed and score > BREAKOUT_MIN_SCORE)
    rate_text = (f"{wr['rate']:.1f}% ({mm}/{nn})" if wr.get("rate") is not None
                 else "표본 없음")
    avg_text = (f"{wr['avg']:+.2f}%" if wr.get("avg") is not None else "—")
    detail = (f"주도 {lead} · 정배열 {trend} · 승률 {win} · 수급 {flow}")
    bits = []
    if rel is not None:
        bits.append(f"지수 대비 {rel:+.1f}%p")
    bits.append(f"D+1 승률 {rate_text}")
    bits.append(f"평균 {avg_text}")
    return {
        "gap": round(rel, 2) if rel is not None else 0.0,
        "conditions": cond,
        "pass": bool(passed),
        "line2": " · ".join(bits),
        "score": score,
        "scoreParts": parts,
        "scoreDetail": detail,
        "winRate": rate_text,
        "avgD1": avg_text,
        "winN": nn,
        "winM": mm,
        "winRule": wr.get("rule") or "",
        "relPct": round(rel, 2) if rel is not None else None,
    }


# ---------------------------------------------------------------- 급등후 눌림목
def ma_alignment(closes, i):
    """i봉 기준 단기 이평(5·10·20)과 **이평선끼리의 이격도** — 정배열 여부까지 한 번에.

    이격도는 종가 대비가 아니라 이평선끼리 얼마나 벌어졌는지다.
    · ma5_10SpreadPct  = (5이평 − 10이평) ÷ 10이평 × 100
    · ma10_20SpreadPct = (10이평 − 20이평) ÷ 20이평 × 100
    · ma5_20SpreadPct  = (5이평 − 20이평) ÷ 20이평 × 100
    · maAlign = 5이평 > 10이평 > 20이평 (단기 정배열 — 5·10·10·20 이격이 모두 플러스)
    · maOverheat = 5·20 이격 ≥ PULLBACK_MA_OVERHEAT (눌려도 추세가 과열된 자리)
    """
    fast, mid, slow = PULLBACK_MA_TRIPLE
    if i < slow - 1 or i >= len(closes):
        return None
    ma5 = _mean(closes[i - fast + 1:i + 1])
    ma10 = _mean(closes[i - mid + 1:i + 1])
    ma20 = _mean(closes[i - slow + 1:i + 1])
    if not (ma5 and ma10 and ma20):
        return None
    spread5_10 = (ma5 / ma10 - 1) * 100
    spread10_20 = (ma10 / ma20 - 1) * 100
    spread5_20 = (ma5 / ma20 - 1) * 100
    return {
        "ma5": round(ma5, 2), "ma10": round(ma10, 2), "ma20": round(ma20, 2),
        "ma5_10SpreadPct": round(spread5_10, 2),
        "ma10_20SpreadPct": round(spread10_20, 2),
        "ma5_20SpreadPct": round(spread5_20, 2),
        "maAlign": bool(ma5 > ma10 > ma20),
        "maOverheat": bool(spread5_20 >= PULLBACK_MA_OVERHEAT),
    }


def pullback_state(closes, opens, highs, vols, i):
    """i봉을 '오늘'로 봤을 때 급등후 눌림목 자리인지 — i 시점 값만 쓴다(미래 참조 없음).

    A [일] 오늘을 뺀 2~7거래일 전에 종가 +10%↑ 양봉(장대양봉)
    B [당일] 오늘 거래량 < 전일 거래량 (눌림 종배 — 거래대금이 줄어야 함)
    C [일] 최근 10거래일 고점(오늘 고가 포함) 대비 오늘 종가 -4~-11%
    D [일] 오늘 종가 ≥ 20이평 × 0.97 (20일선 지지)
    E [일] 5이평 > 10이평 > 20이평 (단기 이평 정배열 — 눌려도 추세는 살아 있어야)

    급등일이 창 밖이면 None — '급등을 하지 않은 종목'과 구분하기 위한 값이다.
    """
    if i < 30 or i >= len(closes):
        return None
    surge_i = surge_gap = None
    for gap in range(PULLBACK_SURGE_GAP[0], PULLBACK_SURGE_GAP[1] + 1):
        j = i - gap
        if j < 1:
            continue
        prev = closes[j - 1]
        if not prev:
            continue
        if closes[j] >= prev * (1 + PULLBACK_SURGE_MIN / 100.0) and closes[j] > opens[j]:
            surge_i, surge_gap = j, gap       # 가장 최근 급등일 하나만 쓴다
            break
    if surge_i is None:
        return None
    hi = max(highs[i - PULLBACK_HIGH_DAYS + 1:i + 1])
    drop = (closes[i] / hi - 1) * 100 if hi else None
    ma = ma_alignment(closes, i) or {}
    ma20 = _mean(closes[i - 19:i + 1])
    prev_vol = vols[i - 1] if i >= 1 else None
    surge_prev = closes[surge_i - 1]
    surge_pct = (closes[surge_i] / surge_prev - 1) * 100 if surge_prev else None
    cond = {
        "A": True,
        "B": bool(prev_vol and vols[i] < prev_vol),
        "C": bool(drop is not None and PULLBACK_DROP_RANGE[0] <= drop <= PULLBACK_DROP_RANGE[1]),
        "D": bool(ma20 and closes[i] >= ma20 * PULLBACK_MA20_TOL),
        "E": bool(ma.get("maAlign")),
    }
    return {
        "conditions": cond,
        "pass": all(cond.values()),
        "drop": drop,
        "high10": hi,
        "ma20": ma20,
        "ma": ma,
        "surge_i": surge_i,
        "surgeGap": surge_gap,
        "surgePct": surge_pct,
        "volRatio": (vols[i] / prev_vol) if prev_vol else None,
    }


def pullback_d1(rows, window=PULLBACK_WIN_BARS):
    """같은 눌림목 자리의 D+1 종가 수익률 — 실측 승률·평균(표본 수 함께).

    · 창: 최근 window 거래일(마지막 봉은 다음 봉이 없어 신호에서 빠진다)
    · 신호일 i 도 그 시점 값만으로 판정한다(미래 참조 없음)
    """
    closes = [r["c"] for r in rows or []]
    opens = [r["o"] for r in rows or []]
    highs = [r["h"] for r in rows or []]
    vols = [r["v"] for r in rows or []]
    n = len(closes)
    if n < 32:
        return {"n": 0, "m": 0, "rate": None, "avg": None, "rule": "표본 없음"}
    start = max(30, n - window - 1)
    gains = []
    for i in range(start, n - 1):
        st = pullback_state(closes, opens, highs, vols, i)
        if not st or not st["pass"]:
            continue
        nxt = closes[i + 1]
        if not nxt:
            continue
        gains.append(round((nxt / closes[i] - 1) * 100, 2))
    count = len(gains)
    if not count:
        return {"n": 0, "m": 0, "rate": None, "avg": None, "rule": "같은 눌림목 자리"}
    up = sum(1 for g in gains if g > 0)
    avg = sum(gains) / count
    return {"n": count, "m": up, "rate": round(up / count * 100, 1),
            "avg": round(avg, 2), "rule": "같은 눌림목 자리"}


def pullback_scan(rows, ctx=None):
    """급등후 눌림목 — 급등 뒤 거래량이 줄며 고점에서 -4~-10% 눌린 20일선 위 정배열 종목.

    조건식: A and B and C and D and E and F — 당일 거래대금 150억↑ 교집합(v1.24)
    (E = 단기 이평 5>10>20 정배열 — 눌려도 추세가 살아 있는 자리만 남긴다)
    (F = 최근 5거래일 이내 그 테마가 주도섹터였던 이력 — v1.24. 그날 이력 자료가 없으면 거르지 않는다)
    결과에는 눌림 폭·급등일/등락률·이평선끼리의 이격(5·10·10·20·5·20)·거래량 비율,
    최근 120거래일 같은 자리의 D+1 승률·평균 수익률을 함께 싣는다(화면 칩·한 줄 요약이 쓴다).
    """
    closes = [r["c"] for r in rows or []]
    opens = [r["o"] for r in rows or []]
    highs = [r["h"] for r in rows or []]
    vols = [r["v"] for r in rows or []]
    dates = [r["d"] for r in rows or []]
    n = len(closes)
    if n < 31:
        return None
    # 주도섹터 이력 — 그 종목 테마가 최근 5거래일 안에 주도섹터였나(자료가 없으면 판정 불가 → 거르지 않음)
    theme = str((ctx or {}).get("theme") or (ctx or {}).get("sector") or "")
    hist = (ctx or {}).get("sector_history")
    hist_set = set(hist) if isinstance(hist, (set, frozenset, list, tuple)) else set()
    hist_judged = bool(hist_set and theme)
    hist_ok = (theme in hist_set) if hist_judged else True
    st = pullback_state(closes, opens, highs, vols, n - 1)
    if st is None:
        # 급등일이 창 안에 없는 종목 — A 미충족. 실측 종목 수(scanned)에는 남긴다.
        #  이평 이격도는 급등 여부와 상관없이 실측해 둔다(모달에서 그대로 보여준다).
        ma = ma_alignment(closes, n - 1) or {}
        ma20 = _mean(closes[-20:])
        return {"gap": 0.0,
                "conditions": {"A": False, "B": bool(vols[-1] < vols[-2]),
                               "C": False,
                               "D": bool(ma20 and closes[-1] >= ma20 * PULLBACK_MA20_TOL),
                               "E": bool(ma.get("maAlign")),
                               "F": bool(hist_ok)},
                "pass": False, "line2": "",
                **{k: v for k, v in ma.items() if k not in ("ma5", "ma10", "ma20")}}
    drop = st["drop"] or 0.0
    ma20dist = ((closes[-1] / st["ma20"]) - 1) * 100 if st["ma20"] else None
    mas = {k: v for k, v in (st.get("ma") or {}).items()
           if k not in ("ma5", "ma10", "ma20")}
    cond = dict(st["conditions"])
    cond["F"] = bool(hist_ok)
    passed = bool(st["pass"] and hist_ok)
    bits = [f"고점 {drop:+.1f}%",
            f"급등 {_mmdd(dates[st['surge_i']])} {st['surgePct']:+.1f}%"]
    if hist_judged and hist_ok:
        bits.append(f"주도섹터 {PULLBACK_SECTOR_DAYS}일 이력")
    if not mas.get("maAlign") and ma20dist is not None:
        # 정배열·이격은 화면 칩(.sc-ma)과 모달 `이평선 이격도`가 맡는다 — 줄 요약에는 넣지 않는다.
        #  정배열이 아닌 참고용 항목(모달 reactions)만 20일선 이격을 글자로 남긴다.
        bits.append(f"20일선 {ma20dist:+.1f}%")
    out = {
        "gap": round(drop, 2),
        "conditions": cond,
        "pass": passed,
        "sector": theme or None,
        "sectorHistory": bool(hist_judged and hist_ok),
        "pullback": {"pct": round(drop, 2), "high": st["high10"],
                     "days": PULLBACK_HIGH_DAYS},
        "surge": {"date": dates[st["surge_i"]], "pct": round(st["surgePct"] or 0.0, 2),
                  "daysAgo": st["surgeGap"]},
        "ma20dist": round(ma20dist, 2) if ma20dist is not None else None,
        "volRatio": round(st["volRatio"], 3) if st["volRatio"] is not None else None,
        **mas,
    }
    if passed:
        wr = pullback_d1(rows)
        nn, mm = int(wr.get("n") or 0), int(wr.get("m") or 0)
        rate_text = (f"{wr['rate']:.1f}% ({mm}/{nn})" if wr.get("rate") is not None
                     else "표본 없음")
        avg_text = f"{wr['avg']:+.2f}%" if wr.get("avg") is not None else "—"
        bits.append(f"D+1 {rate_text}" + (f" · 평균 {avg_text}" if wr.get("avg") is not None else ""))
        out.update({"winRate": rate_text, "avgD1": avg_text, "winN": nn, "winM": mm,
                    "winRule": wr.get("rule") or "같은 눌림목 자리"})
    out["line2"] = " · ".join(bits)
    return out


# ---------------------------------------------------------------- 주도섹터 대장주
def fetch_naver_search_top(size: int = LEADER_SEARCH_SIZE) -> dict:
    """네이버 증권 실시간 검색 상위 — {종목코드: 순위(1부터)}.

    검색 순위는 '그 섹터 대장주를 사람들이 지금 얼마나 찾는지'를 보여 주는 참고값이다.
    조회가 실패하면 빈 맵을 돌려주고 순위 없이 계산한다(조건 판정에는 쓰지 않는다).
    """
    url = f"{LEADER_SEARCH_URL}?page=1&pageSize={int(size)}"
    try:
        payload = get_json(url, timeout=8, tries=2)
    except Exception as exc:                # noqa: BLE001 — 검색 순위는 참고값, 실패는 격리
        warn(f"네이버 실시간 검색 상위 조회 실패({type(exc).__name__}) — 검색 순위 없이 계산")
        return {}
    out = {}
    for idx, stock in enumerate((payload or {}).get("stocks") or [], 1):
        code = str((stock or {}).get("itemCode") or "").strip()
        if code and code not in out:
            out[code] = idx
    return out


def leader_sector_rows(dominance) -> list:
    """주도 섹터 + 회전율 상위 섹터의 종목 줄 — [(섹터명, [종목...])].

    · 주도 섹터(sectorDominance.sectors)를 먼저 쓰고, 회전율 블록(turnover.sectors)에만
      있는 섹터(예: 보안)는 그 블록의 종목으로 채운다 — 같은 섹터는 점유율 블록이 우선
    · 두 블록의 stocks 는 그 섹터에서 거래대금 큰 순서다(화면 카드와 같은 순서·같은 종목)
      → 앞의 세 종목이 곧 섹터 내 거래대금 1~3위다
    """
    sd = dominance if isinstance(dominance, dict) else {}
    blocks, order = {}, []
    pools = list(sd.get("sectors") or [])
    pools += list((sd.get("turnover") or {}).get("sectors") or [])
    for sector in pools:
        name = str((sector or {}).get("name") or "")
        if not name or name == "개별이슈" or name in blocks:
            continue
        stocks = [s for s in (sector.get("stocks") or []) if (s or {}).get("code")]
        if not stocks:
            continue
        blocks[name] = stocks
        order.append(name)
    return [(name, blocks[name]) for name in order]


def leader_rank_map(dominance) -> dict:
    """{종목코드: {sector, rank, valueEok, chg, price, name}} — 섹터 내 거래대금 1~3위만.

    한 종목이 두 섹터 블록에 나오더라도(점유율·회전율 중복) 앞에서 만난 순위를 쓴다.
    """
    out = {}
    for name, stocks in leader_sector_rows(dominance):
        for rank, stock in enumerate(stocks[:LEADER_SECTOR_RANK], 1):
            code = str((stock or {}).get("code") or "")
            if not code or code in out:
                continue
            out[code] = {"sector": name, "rank": rank,
                         "valueEok": stock.get("valueEok"), "chg": stock.get("chg"),
                         "price": stock.get("price"), "name": stock.get("name"),
                         "market": stock.get("market")}
    return out


def leader_scan(rows, ctx):
    """주도섹터 대장주 — 주도 섹터 안 거래대금 1~3위 + 당일 300억↑ · +3.0%↑.

    A 주도 섹터 소속(점유율 상위 섹터 또는 회전율 상위 2종목↑ 섹터)
    B 섹터 내 거래대금 1~3위
    C 당일 거래대금 300억↑
    D 당일 등락률 +3.0%↑
    E 당일 고점 대비 -4% 이내 — 대장주라도 윗꼬리로 밀린 자리는 뺀다 (v1.24)
    조건식: A and B and C and D and E — minValue 교집합(LEADER_MIN_VALUE)과 같은 기준을 쓴다
    이유 줄(line2)에는 `반도체 1위 · 거래대금 3조1,813억 · 당일 +8.29% · 네이버 검색 2위`처럼
    섹터·순위·대금·등락·검색 순위를 그대로 적는다(검색 순위는 조회됐을 때만).
    """
    ctx = ctx or {}
    lead = ctx.get("leader") or {}
    sector = str(lead.get("sector") or "")
    rank = lead.get("rank")
    chg = ctx.get("chg")
    if chg is None:
        chg = lead.get("chg")
    value_eok = ctx.get("value_eok")
    if value_eok is None:
        value_eok = lead.get("valueEok")
    value_eok = float(value_eok) if value_eok is not None else None
    naver = ctx.get("naverRank")
    high_gap = day_high_gap(rows, ctx)
    cond = {
        "A": bool(sector),
        "B": bool(rank) and rank <= LEADER_SECTOR_RANK,
        "C": value_eok is not None and value_eok >= LEADER_MIN_VALUE,
        "D": chg is not None and chg >= LEADER_MIN_CHG,
        "E": high_gap is not None and high_gap >= LEADER_HIGH_GAP,
    }
    bits = []
    if sector and rank:
        bits.append(f"{sector} {rank}위")
    if value_eok is not None:
        bits.append(f"거래대금 {_large_eok(value_eok)}")
    if chg is not None:
        bits.append(f"당일 {chg:+.2f}%")
    if high_gap is not None:
        bits.append(f"고점 {high_gap:+.1f}%")
    if naver:
        bits.append(f"네이버 검색 {naver}위")
    return {"gap": None,
            "conditions": cond,
            "pass": all(cond.values()),
            "highGap": round(high_gap, 2) if high_gap is not None else None,
            "line2": " · ".join(bits),
            "reason": " · ".join(bits),
            "sector": sector or None,
            "sectorRank": rank if lead else None,
            "naverSearchRank": naver}


# ---------------------------------------------------------------- 조건식 정의
#  등록된 조건식 — 여기에 항목 하나만 더하면 data.json·대시보드에 자동으로 늘어난다.
#   · evaluate(rows): 일봉 리스트 → 조건 판정 dict (계산 불가면 None)
#   · evaluate(rows, ctx): ctx 가 필요한 조건식(52주·오후장 같은 외부 실측값)
#   · pick(scan)    : 그 dict 로 "조건 통과" 여부 판정
#   · minValue      : 당일 거래대금 교집합 기준(억 원)
#   · rules         : 화면에 그대로 보여줄 필터 기준 카드(키·짧은 라벨·설명)
#   · deep          : 250거래일 일봉이 필요한 조건식(거래대금 300억↑ 종목만 따로 받아 계산)
#   · ctx / pm      : 수급·지수·분봉 같은 실행 시점 값을 쓰는 조건식(오후장 수급 포함)
def build_scanner_defs(floor=None):
    """등록된 조건식 6종의 정의.

    · 2026-12-04(v1.24): 조건식마다 **자기 하한**을 고정값으로 갖는다
      (양매수 주도주·눌림 후 재돌파·종가베팅 핵심·주도돌파 100점·주도섹터 대장주 300억 /
      급등후 눌림목 150억). 2026-12-10 v1.53 에서 세력꿈틀이·추세지속주 자리를
      양매수 주도주·눌림 후 재돌파로 바꿨다(나머지 4종은 그대로).
      예전처럼 실행 시각에 따라 하한을 낮추지 않는다 — 조건식별 맞춤 필터가 기준이고,
      화면 문구(intersection·rawNote·rules)도 같은 고정값을 적는다.
    · floor 인자는 남겨 둔다(호출부·기존 테스트 호환). 값은 이제 52주 일봉을 받을 후보를
      고르는 edge_candidate_codes 에만 쓰인다(조건식 포착 기준은 고정).
    """
    _ = floor          # 조건식 하한은 더 이상 실행 시각에 따라 달라지지 않는다(고정값 사용)
    return [
        {
            "id": "dual-buy-lead",
            "name": "양매수 주도주",
            "summary": "외국인·기관이 같은 날 함께 순매수(동반)한 종목 중 당일 주도섹터 "
                       f"상위 {DUAL_SECTOR_TOP}개 테마 안 · 등락률 "
                       f"+{DUAL_CHG_RANGE[0]:g}~+{DUAL_CHG_RANGE[1]:g}% · "
                       f"당일 고점 대비 {DUAL_HIGH_GAP:.1f}% 이내 — "
                       f"거래대금 {DUAL_MIN_VALUE}억↑ 수급이 겹친 주도주",
            "formula": "A and B and C and D",
            "minValue": DUAL_MIN_VALUE,
            "ctx": True,
            "preselect": dual_buy_preselect,   # 수급(외인·기관)을 미리 받을 후보를 가리는 가격 조건
            "rules": [
                {"key": "A", "label": "외인·기관 동반 순매수",
                 "detail": "최근 발표일(전일) 외국인과 기관이 같은 날 모두 순매수 — "
                           "수급이 두 주체에서 겹친 자리만. 수급 자료가 없거나 6일 넘게 "
                           "오래되면 판정하지 않는다(통과로 보지 않음)"},
                {"key": "B", "label": f"주도섹터 상위 {DUAL_SECTOR_TOP}개",
                 "detail": f"그 종목 테마가 당일 주도섹터 순위 {DUAL_SECTOR_TOP}위 이내 "
                           "(점유율 순위 + 회전율 상위 섹터. 그날 집계가 없으면 거르지 않는다)"},
                {"key": "C", "label": f"등락률 +{DUAL_CHG_RANGE[0]:g}~+{DUAL_CHG_RANGE[1]:g}%",
                 "detail": "당일 등락률이 이 범위 — 싱겁게 오른 자리와 이미 과열된 자리 제외"},
                {"key": "D", "label": f"고점 대비 {DUAL_HIGH_GAP:.1f}% 이내",
                 "detail": f"현재가가 당일 고점 대비 {abs(DUAL_HIGH_GAP):.1f}% 안쪽 — "
                           "윗꼬리로 밀린 자리(설거지) 제외"},
                {"key": "E", "label": f"당일 거래대금 {DUAL_MIN_VALUE}억↑",
                 "detail": f"당일 누적 거래대금이 {DUAL_MIN_VALUE}억 이상 — 돈이 실제로 오간 자리"},
            ],
            "intersection": f"당일 거래대금 {DUAL_MIN_VALUE}억+ · 주도섹터 상위 {DUAL_SECTOR_TOP}개 · "
                            f"등락률 +{DUAL_CHG_RANGE[0]:g}~+{DUAL_CHG_RANGE[1]:g}% · "
                            f"당일 고점 대비 {DUAL_HIGH_GAP:.1f}% 이내",
            # ── 시루 자체 조건식(영웅문 원문 아님) — 화면 `원본 조건식` 팝업에 그대로 보여줄 문구 ──
            "rawSource": "시루 자체 조건식 (외인·기관 수급 실측 + 일봉·섹터 실측)",
            "rawTarget": "120거래일 일봉 보유 종목 전체(감시 599종목) — 수급은 후보만 조회",
            "rawRules": [
                {"key": "A", "text": "[수급] 최근 발표일 외국인 순매수 수량 > 0 이고 기관 순매수 수량 > 0 "
                                     "(같은 날 동반 순매수 — 연속 일수를 함께 표시)"},
                {"key": "B", "text": f"[당일] 소속 테마가 주도섹터 순위 {DUAL_SECTOR_TOP}위 이내 "
                                     "(점유율 상위 + 회전율 상위 섹터)"},
                {"key": "C", "text": f"[당일] 등락률 +{DUAL_CHG_RANGE[0]:g}%~+{DUAL_CHG_RANGE[1]:g}%"},
                {"key": "D", "text": f"[당일] 현재가 ≥ 당일 고점 × {1 + DUAL_HIGH_GAP / 100:.3f} "
                                     f"(고점 대비 {abs(DUAL_HIGH_GAP):.1f}% 이내)"},
                {"key": "E", "text": f"[당일] 누적 거래대금 {DUAL_MIN_VALUE}억 이상"},
            ],
            "rawFormula": "A and B and C and D",
            "rawIntersection": f"당일 거래대금 {DUAL_MIN_VALUE}억+ 교집합 · 주도섹터 상위 {DUAL_SECTOR_TOP}개 · "
                                f"등락률 +{DUAL_CHG_RANGE[0]:g}~+{DUAL_CHG_RANGE[1]:g}% · "
                                f"당일 고점 대비 {DUAL_HIGH_GAP:.1f}% 이내",
            "rawNote": "외국인·기관 수급은 네이버 종목별 순매매(최근 30거래일)를 실측합니다. "
                       "장중에는 그날 수급이 발표되기 전이라 직전 거래일 값이 기준이고, "
                       "기준일이 6일 넘게 오래되면 그 종목은 판정하지 않습니다. "
                       "A~D를 모두 만족하고 당일 거래대금이 "
                       f"{DUAL_MIN_VALUE}억 이상인 종목만 포착으로 남깁니다.",
            "evaluate": dual_buy_scan,
            "pick": lambda scan: bool(scan["pass"]),
        },
        {
            "id": "pullback-rebreak",
            "name": "눌림 후 재돌파",
            "summary": f"강한 거래대금({REBREAK_HI_VALUE}억↑)으로 만든 단기 고점 뒤 "
                       f"{REBREAK_ADJ[0]}~{REBREAK_ADJ[1]}일 눌림({REBREAK_PULL[1]:.0f}~"
                       f"{REBREAK_PULL[0]:.0f}%)을 거쳐 당일 그 고점과 5일선을 "
                       f"거래량 {REBREAK_VOL_X:g}배로 다시 넘는 종목 — "
                       f"등락률 +{REBREAK_CHG_RANGE[0]:g}~+{REBREAK_CHG_RANGE[1]:g}% · "
                       f"고점 대비 {REBREAK_HIGH_GAP:.0f}% 이내 · 5·20 이격 "
                       f"{REBREAK_MAX_SPREAD:.0f}% 미만 · 거래대금 {REBREAK_MIN_VALUE}억↑",
            "formula": "A and B and C and D and E and F and G",
            "minValue": REBREAK_MIN_VALUE,
            "ctx": True,
            "rules": [
                {"key": "A", "label": f"단기 고점 {REBREAK_ADJ[0]}~{REBREAK_ADJ[1]}일 전",
                 "detail": f"오늘을 뺀 최근 {REBREAK_HI_BARS - 1}거래일 중 최고 고가일이 "
                           f"{REBREAK_ADJ[0]}~{REBREAK_ADJ[1]}거래일 전이고 그날 거래대금이 "
                           f"{REBREAK_HI_VALUE}억 이상(강한 거래대금으로 만든 고점)"},
                {"key": "B", "label": f"눌림 {REBREAK_PULL[1]:.0f}~{REBREAK_PULL[0]:.0f}%",
                 "detail": f"고점일 종가 대비 눌림 구간 최저 종가가 {REBREAK_PULL[1]:.0f}%~"
                           f"{REBREAK_PULL[0]:.0f}% — 너무 얕으면 안 쉰 것, 더 빠지면 무너진 것"},
                {"key": "C", "label": "고점·5일선 재돌파",
                 "detail": "당일 종가가 고점일 종가를 넘고 5일선 위 — 직전 단기 고점을 다시 넘은 자리"},
                {"key": "D", "label": f"거래량 {REBREAK_VOL_X:g}배",
                 "detail": f"당일 거래량이 최근 5일 평균의 {REBREAK_VOL_X:g}배 이상 — "
                           "재돌파에 거래량이 실렸는지"},
                {"key": "E", "label": f"등락률 +{REBREAK_CHG_RANGE[0]:g}~+{REBREAK_CHG_RANGE[1]:g}%",
                 "detail": "당일 등락률이 이 범위"},
                {"key": "F", "label": f"고점 대비 {REBREAK_HIGH_GAP:.0f}% 이내",
                 "detail": f"현재가가 당일 고점 대비 {abs(REBREAK_HIGH_GAP):.0f}% 안쪽 — 윗꼬리 제외"},
                {"key": "G", "label": f"5·20 이격 {REBREAK_MAX_SPREAD:.0f}% 미만",
                 "detail": f"5일선·20일선 이격(=(5이평−20이평)÷20이평)이 {REBREAK_MAX_SPREAD:.0f}% 미만 "
                           "— 이미 벌어진 자리에서의 늦은 추격 제외"},
            ],
            "intersection": f"당일 거래대금 {REBREAK_MIN_VALUE}억+ · 고점일 거래대금 {REBREAK_HI_VALUE}억+",
            "rawSource": "시루 자체 조건식 (일봉 실측 — 고점·눌림·재돌파)",
            "rawTarget": "120거래일 일봉 보유 종목 전체(감시 599종목)",
            "rawRules": [
                {"key": "A", "text": f"[일] 0봉전 기준 최근 {REBREAK_HI_BARS - 1}봉(1~"
                                     f"{REBREAK_HI_BARS - 2}봉전) 중 최고가 봉이 "
                                     f"{REBREAK_ADJ[0]}~{REBREAK_ADJ[1]}봉전이고 그 봉의 거래대금 ≥ "
                                     f"{REBREAK_HI_VALUE}억"},
                {"key": "B", "text": f"[일] 고점봉 종가 대비 고점 이후 최저 종가가 "
                                     f"{REBREAK_PULL[1]:.0f}%~{REBREAK_PULL[0]:.0f}%"},
                {"key": "C", "text": "[일] 0봉전 종가 > 고점봉 종가 이고 0봉전 종가 > 5이평"},
                {"key": "D", "text": f"[일] 0봉전 거래량 ≥ 1~5봉전 평균 거래량 × {REBREAK_VOL_X:g}"},
                {"key": "E", "text": f"[당일] 등락률 +{REBREAK_CHG_RANGE[0]:g}%~+{REBREAK_CHG_RANGE[1]:g}%"},
                {"key": "F", "text": f"[당일] 현재가 ≥ 당일 고점 × {1 + REBREAK_HIGH_GAP / 100:.2f} "
                                     f"(고점 대비 {abs(REBREAK_HIGH_GAP):.0f}% 이내)"},
                {"key": "G", "text": f"[과열] (5이평 − 20이평) ÷ 20이평 < {REBREAK_MAX_SPREAD:.0f}%"},
            ],
            "rawFormula": "A and B and C and D and E and F and G",
            "rawIntersection": f"당일 거래대금 {REBREAK_MIN_VALUE}억+ 교집합 · "
                                f"고점일 거래대금 {REBREAK_HI_VALUE}억+",
            "rawNote": "고점은 오늘을 뺀 최근 5거래일 중 가장 높은 고가 봉이고, 그 봉에서 오늘까지가 "
                       f"눌림 구간({REBREAK_ADJ[0]}~{REBREAK_ADJ[1]}거래일)입니다. "
                       "눌림 구간의 최저 종가가 고점 종가보다 "
                       f"{REBREAK_PULL[1]:.0f}~{REBREAK_PULL[0]:.0f}% 낮아야 '쉬었다가'로 보고, "
                       "당일 종가가 그 고점 종가를 넘으면서 5일선 위로 올라서고 거래량이 "
                       f"5일 평균의 {REBREAK_VOL_X:g}배 이상이어야 재돌파로 봅니다. "
                       f"5·20일선 이격이 {REBREAK_MAX_SPREAD:.0f}% 이상인 과열 자리는 뺍니다. "
                       "급등후 눌림목과 달리 여기는 '눌림이 끝나고 다시 오르는 첫날'만 잡습니다"
                       "(눌림목은 거래량이 줄며 쉬는 자리, 재돌파는 거래량이 늘며 넘는 자리).",
            "evaluate": rebreak_scan,
            "pick": lambda scan: bool(scan["pass"]),
        },
        {
            "id": "closing-edge",
            "name": "종가베팅 핵심",
            "summary": "52주 신고가 -10% 이내(돌파·근접) 또는 앞전 매물대(60일 최대 거래량일) 소화 "
                       "+ 외인·기관 2일↑ 연속 순매수 또는 지수 대비 +2%p 강세 "
                       "+ 오후장(13:00 이후) 거래대금 비중 30%↑·13:00 대비 우상향 — "
                       f"당일 주도섹터 상위 {EDGE_SECTOR_TOP}개 테마 안 · "
                       f"등락률 +{EDGE_CHG_RANGE[0]:g}~+{EDGE_CHG_RANGE[1]:g}% · "
                       f"당일 고점 대비 {EDGE_HIGH_GAP:.0f}% 이내(윗꼬리 제외) · 거래대금 {EDGE_MIN_VALUE}억↑",
            "formula": "(A or B) and C and D and E and F and G",
            "minValue": EDGE_MIN_VALUE,
            "deep": True,
            "ctx": True,
            "pm": True,
            "sortBy": "edge",       # v1.53 — 장 막판 중심가·시가 유지 종목을 먼저(우선순위 가점)
            "exitGuide": "NXT 기준: 시가/중심가 이탈 시 당일 컷",
            "priorityRule": "장 막판 당일 중심가((고가+저가)/2)·시가 위 유지 = 우선 표시 "
                            "(+20% 이상 극단 과열은 제외)",
            "rules": [
                {"key": "A", "label": "52주 신고가 -10% 이내",
                 "detail": "당일 봉을 뺀 250거래일 최고가 대비 현재가 -10% 이내(돌파 포함)"},
                {"key": "B", "label": "앞전 매물대 소화",
                 "detail": "최근 60거래일 최대 거래량일 고가 위에 현재가 안착"},
                {"key": "C", "label": "수급 또는 지수 대비 강세",
                 "detail": f"외인·기관 {INVESTOR_MIN_STREAK}일 이상 연속 순매수 또는 종목 등락률이 "
                           f"소속 지수보다 +{EDGE_REL_MIN:.0f}%p 이상"},
                {"key": "D", "label": "오후장 유입·우상향",
                 "detail": f"13:00 이후 거래대금 비중 {PM_SHARE_MIN:.0f}% 이상 + 13:00 대비 플러스 "
                           "(13:00 이전은 '오전장 진행 중'으로 대기)"},
                {"key": "E", "label": f"주도섹터 상위 {EDGE_SECTOR_TOP}개",
                 "detail": f"그 종목 테마가 당일 주도섹터 순위 {EDGE_SECTOR_TOP}위 이내 "
                           "(점유율 순위 + 회전율 상위 섹터. 그날 집계가 없으면 거르지 않는다)"},
                {"key": "F", "label": f"등락률 +{EDGE_CHG_RANGE[0]:g}~+{EDGE_CHG_RANGE[1]:g}%",
                 "detail": "당일 등락률이 이 범위 — 종배로 담을 만한 상승폭만"},
                {"key": "G", "label": f"고점 대비 {EDGE_HIGH_GAP:.0f}% 이내",
                 "detail": "현재가가 당일 고점 대비 3% 안쪽 — 윗꼬리로 밀린 자리 제외"},
            ],
            "intersection": f"당일 거래대금 {EDGE_MIN_VALUE}억+ · 주도섹터 상위 {EDGE_SECTOR_TOP}개 · "
                            f"등락률 +{EDGE_CHG_RANGE[0]:g}~+{EDGE_CHG_RANGE[1]:g}% · "
                            f"당일 고점 대비 {EDGE_HIGH_GAP:.0f}% 이내",
            "rawSource": "시루 자체 조건식 (일봉 250거래일 + 장중 분봉 실측)",
            "rawTarget": f"당일 거래대금 {EDGE_MIN_VALUE}억 이상 종목(250거래일 일봉 보유분)",
            "rawRules": [
                {"key": "A", "text": f"[일]0봉전 종가 ≥ (직전 250거래일 최고가 × 0.9) — 52주 신고가 -10% 이내"},
                {"key": "B", "text": "[일]0봉전 종가 ≥ 최근 60거래일 최대 거래량일 고가 (앞전 매물대 소화)"},
                {"key": "C", "text": "외인·기관 2일 이상 연속 순매수 또는 (종목 등락률 − 소속 지수 등락률) ≥ +2%p"},
                {"key": "D", "text": "[분봉] 13:00 이후 거래대금 비중 ≥ 30% 이고 13:00 대비 등락률 > 0%"},
                {"key": "E", "text": f"[당일] 소속 테마가 주도섹터 순위 {EDGE_SECTOR_TOP}위 이내"},
                {"key": "F", "text": f"[당일] 등락률 +{EDGE_CHG_RANGE[0]:g}%~+{EDGE_CHG_RANGE[1]:g}%"},
                {"key": "G", "text": f"[당일] 현재가 ≥ 당일 고점 × {1 + EDGE_HIGH_GAP / 100:.2f} (고점 대비 3% 이내)"},
            ],
            "rawFormula": "(A or B) and C and D and E and F and G",
            "rawIntersection": f"당일 거래대금 {EDGE_MIN_VALUE}억+ 교집합 · 주도섹터 상위 {EDGE_SECTOR_TOP}개 · "
                                f"등락률 +{EDGE_CHG_RANGE[0]:g}~+{EDGE_CHG_RANGE[1]:g}% · 당일 고점 대비 {EDGE_HIGH_GAP:.0f}% 이내",
            "rawNote": "D(오후장 수급)는 13:00부터 분봉으로 실측합니다. 그 전에는 판정하지 않고 "
                       "'오전장 진행 중'으로 표시하며, A·B·C를 통과한 종목을 대기 상태로 보여줍니다. "
                       f"v1.24부터 당일 주도섹터 상위 {EDGE_SECTOR_TOP}개 테마 안 · "
                       f"등락률 +{EDGE_CHG_RANGE[0]:g}~+{EDGE_CHG_RANGE[1]:g}% · 당일 고점 대비 "
                       f"{EDGE_HIGH_GAP:.0f}% 이내(윗꼬리 제외)를 함께 봅니다 — 실제 종배로 담을 자리만 남깁니다.",
            "evaluate": closing_edge_scan,
            "pick": lambda scan: bool(scan["pass"]),
        },
        {
            "id": "breakout-100",
            "name": "주도돌파 100점",
            "summary": "종가 > 20이평 > 60이평 정배열 상승 추세 + 소속 지수 대비 초과 상승(당일 +)"
                       " — 주도 40·정배열 25·승률 25·수급 10 배점으로 100점 만점 채점, "
                       f"{BREAKOUT_MIN_SCORE}점 초과 종목만(점수 내림차순 상위 {BREAKOUT_TOP}종목)",
            "formula": "A and B and C",
            "minValue": BREAKOUT_MIN_VALUE,
            "deep": True,
            "ctx": True,
            "sortBy": "score",
            "limit": BREAKOUT_TOP,
            "rules": [
                {"key": "A", "label": "종가 > 20 > 60이평",
                 "detail": "0봉전 종가 > 20이평 > 60이평(정배열 상승 추세)"},
                {"key": "B", "label": "지수 대비 초과 상승",
                 "detail": "당일 등락률 − 소속 지수(코스피·코스닥) 등락률 > 0%p"},
                {"key": "C", "label": "당일 상승", "detail": "당일 등락률 > 0%"},
            ],
            "intersection": f"당일 거래대금 {BREAKOUT_MIN_VALUE}억+ · {BREAKOUT_MIN_SCORE}점 초과"
                            f" · 점수 상위 {BREAKOUT_TOP}종목",
            "rawSource": "시루 자체 조건식 (일봉 250거래일 실측 · 100점 채점)",
            "rawTarget": f"당일 거래대금 {BREAKOUT_MIN_VALUE}억 이상 종목(250거래일 일봉 보유분)",
            "rawRules": [
                {"key": "A", "text": "[일]0봉전 종가 > 20이평 > 60이평 (정배열 상승 추세)"},
                {"key": "B", "text": "[당일] 등락률 − 소속 지수 등락률 > 0%p (지수 대비 초과 강세)"},
                {"key": "C", "text": "[당일] 등락률 > 0% (상승 마감)"},
                {"key": "점수1", "text": "주도 섹터·지수 초과 40점 — 지수 대비 초과 최대 16(+8%p 만점) · "
                                      "주도 섹터(상위권) 11 · 섹터 점유율 최대 8(20% 만점) · "
                                      "당일 상승 강도 최대 5(+5% 만점)"},
                {"key": "점수2", "text": "정배열·이평 돌파 25점 — 종가>20이평 5 · 20>60이평 7 · "
                                      "60>120이평 7 · 종가≥120이평 3 · 최근 5봉 내 20·60이평 돌파 3"},
                {"key": "점수3", "text": "D+1 승률·기대수익 25점 — 최근 120거래일 '정배열 +5%↑' 다음날 "
                                      "승률 15 + 평균 수익률 10 (표본 3건 미만이면 +3%↑ → 정배열 전체로 확대, "
                                      "표본이 적을수록 50%로 수축하고 평균 수익률 점수는 표본 수에 비례해 줄입니다)"},
                {"key": "점수4", "text": "거래대금·회전율 10점 — 당일 거래대금 300억~2,000억 6 · "
                                      "시총 대비 회전율 5% 이상 4"},
                {"key": "필터", "text": f"점수 {BREAKOUT_MIN_SCORE}점 초과만 목록에 올림(점수 상위 {BREAKOUT_TOP}종목)"},
            ],
            "rawFormula": f"A and B and C and score > {BREAKOUT_MIN_SCORE}",
            "rawIntersection": f"당일 거래대금 {BREAKOUT_MIN_VALUE}억+ 교집합 · "
                                f"점수 {BREAKOUT_MIN_SCORE}점 초과 · 점수 내림차순 상위 {BREAKOUT_TOP}종목",
            "rawNote": "점수는 일봉 실측값만으로 계산합니다(추정·보정 없음). D+1 승률은 그 종목의 "
                       "과거 정배열 강세일 다음날 종가가 오른 비율이고, 표본이 적으면 넓은 기준으로 "
                       "다시 세어 표본 수를 함께 표시합니다.",
            "evaluate": breakout_score_scan,
            "pick": lambda scan: bool(scan["pass"]),
        },
        {
            "id": "pullback",
            "name": "급등후 눌림목",
            # 화면 설명은 두 줄까지만 보인다 — 정배열까지 앞쪽에 오도록 짧게 쓴다
            "summary": f"{PULLBACK_SURGE_GAP[0]}~{PULLBACK_SURGE_GAP[1]}거래일 전 "
                       f"+{PULLBACK_SURGE_MIN:.0f}%↑ 급등 뒤 거래량 감소 · 고점 대비 "
                       f"{PULLBACK_DROP_RANGE[1]:.0f}~{PULLBACK_DROP_RANGE[0]:.0f}% 눌림 · "
                       "20일선 위 · 이평 5>10>20 정배열(이격=이평선끼리) · "
                       f"최근 {PULLBACK_SECTOR_DAYS}거래일 주도섹터 이력 — "
                       "종가베팅(다음 날 오전 반등)",
            "formula": "A and B and C and D and E and F",
            "minValue": PULLBACK_MIN_VALUE,
            "ctx": True,
            "pm": True,
            "rules": [
                {"key": "A", "label": "최근 7거래일 +10%↑ 급등",
                 "detail": f"오늘을 뺀 {PULLBACK_SURGE_GAP[0]}~{PULLBACK_SURGE_GAP[1]}거래일 전에 "
                           f"종가 +{PULLBACK_SURGE_MIN:.0f}% 이상 양봉(장대양봉)"},
                {"key": "B", "label": "거래량 감소",
                 "detail": "오늘 거래량 < 전일 거래량 (눌림 종배 — 거래대금이 줄어야 함)"},
                {"key": "C", "label": f"고점 대비 {PULLBACK_DROP_RANGE[1]:.0f}~{PULLBACK_DROP_RANGE[0]:.0f}%",
                 "detail": f"최근 {PULLBACK_HIGH_DAYS}거래일 최고가(오늘 고가 포함) 대비 "
                           f"오늘 종가가 {PULLBACK_DROP_RANGE[1]:.0f}%~{PULLBACK_DROP_RANGE[0]:.0f}%"},
                {"key": "D", "label": "20일선 지지",
                 "detail": f"오늘 종가 ≥ 20이평 × {PULLBACK_MA20_TOL} (20일선 3% 이내)"},
                {"key": "E", "label": "단기 이평 정배열 5>10>20",
                 "detail": "오늘 5이평 > 10이평 > 20이평 — 눌려도 상승 추세는 살아 있는 자리만"},
                {"key": "F", "label": f"주도섹터 {PULLBACK_SECTOR_DAYS}일 이력",
                 "detail": f"그 종목 테마가 최근 {PULLBACK_SECTOR_DAYS}거래일 안에 주도섹터(점유율 상위·"
                           "회전율 상위 섹터)였던 적이 있어야 — 눌림이 먹히는 자리는 최근 돈이 몰렸던 테마"},
            ],
            "intersection": f"당일 거래대금 {PULLBACK_MIN_VALUE}억+ · 최근 {PULLBACK_SECTOR_DAYS}거래일 주도섹터 이력",
            "rawSource": "시루 자체 조건식 (일봉 실측 · 11/27 강의 노트 '눌림 매매' 재현)",
            "rawTarget": "120거래일 일봉 보유 종목 전체(감시 599종목)",
            "rawRules": [
                {"key": "A", "text": f"[일] {PULLBACK_SURGE_GAP[0]}~{PULLBACK_SURGE_GAP[1]}봉전 종가 ≥ "
                                      f"(그 전일 종가 × {1 + PULLBACK_SURGE_MIN / 100:.2f}) — 종가 "
                                      f"+{PULLBACK_SURGE_MIN:.0f}%↑ 양봉(장대양봉)"},
                {"key": "B", "text": "[일] 0봉전 거래량 < 1봉전 거래량 (거래대금 감소)"},
                {"key": "C", "text": f"[일] 0봉전 종가가 최근 {PULLBACK_HIGH_DAYS}봉 최고가 대비 "
                                      f"{PULLBACK_DROP_RANGE[1]:.0f}%~{PULLBACK_DROP_RANGE[0]:.0f}% (눌림 폭)"},
                {"key": "D", "text": f"가격-이동평균 비교:[일]0봉전 종가 ≥ 20이평 × {PULLBACK_MA20_TOL} "
                                      "(20일선 지지·이탈 아님)"},
                {"key": "E", "text": "주가이평배열:[일]0봉전 5이평 > 10이평 > 20이평 "
                                      "(단기 이평 정배열)"},
                {"key": "F", "text": f"[섹터] 최근 {PULLBACK_SECTOR_DAYS}거래일 안에 소속 테마가 주도섹터 "
                                      "(점유율 상위·회전율 상위 섹터)였던 이력"},
            ],
            "rawFormula": "A and B and C and D and E and F",
            "rawIntersection": f"당일 거래대금 {PULLBACK_MIN_VALUE}억+ 교집합 · "
                                f"최근 {PULLBACK_SECTOR_DAYS}거래일 주도섹터 이력",
            "rawNote": f"급등일은 오늘을 뺀 {PULLBACK_SURGE_GAP[0]}~{PULLBACK_SURGE_GAP[1]}거래일 전"
                       "(강의의 5일 룰을 7거래일까지 넓힘)에서 가장 최근 하나만 봅니다. "
                       "종목명 옆 배지의 숫자가 급등일이 며칠 전인지이고, 6~7일 전은 확대 창입니다. "
                       f"눌림 폭은 최근 {PULLBACK_HIGH_DAYS}거래일 고점(오늘 고가 포함) 대비 종가이고, "
                       f"지지는 20이평 {PULLBACK_MA20_TOL * 100:.0f}% 이상이고, 5·10·20이평이 5>10>20 "
                       "정배열인 종목만 봅니다(눌려도 추세가 살아 있는 자리). "
                       "종목 줄의 `5·10`·`10·20`·`5·20` 칩은 이평선끼리 얼마나 벌어졌는지입니다 — "
                       "5·10 = (5이평−10이평)÷10이평, 10·20 = (10이평−20이평)÷20이평, "
                       "5·20 = (5이평−20이평)÷20이평 (종가 대비 이격이 아님). "
                       f"`5·20`이 {PULLBACK_MA_OVERHEAT:.0f}% 이상이면 `이격과열`로 표시합니다. "
                       f"v1.24부터 거래대금 {PULLBACK_MIN_VALUE}억 이상이면서 그 테마가 최근 "
                       f"{PULLBACK_SECTOR_DAYS}거래일 안에 주도섹터였던 종목만 봅니다(돈이 몰렸던 테마가 "
                       "쉬어가는 자리). 그날 주도섹터 이력 자료가 없으면 이 조건은 거르지 않습니다. "
                       "D+1 승률은 그 종목의 최근 "
                       f"{PULLBACK_WIN_BARS}거래일 같은 자리 다음날 종가 기준입니다.",
            "evaluate": pullback_scan,
            "pick": lambda scan: bool(scan["pass"]),
        },
        {
            "id": LEADER_ID,
            "name": LEADER_NAME,
            "summary": "주도 섹터(점유율 상위)·회전율 상위 섹터 안에서 당일 거래대금 1~3위 "
                       f"+ 당일 거래대금 {LEADER_MIN_VALUE}억↑ · 등락률 +{LEADER_MIN_CHG:g}%↑ · "
                       f"당일 고점 대비 {LEADER_HIGH_GAP:.0f}% 이내 — 네이버 실시간 검색 순위를 "
                       "이유 줄에 함께 표시",
            "formula": "A and B and C and D and E",
            "minValue": LEADER_MIN_VALUE,
            "ctx": True,
            "naverSearch": True,
            "noPm": True,            # 오후장 수급은 이 조건식의 판정·표시에 쓰지 않는다(행의 '오후장' 배지 금지)
            "limit": LEADER_TOP,
            "rules": [
                {"key": "A", "label": "주도 섹터 소속",
                 "detail": "주도 섹터 점유율 상위(3~4개) 또는 시총 대비 회전율 상위 2종목↑ 섹터"},
                {"key": "B", "label": "섹터 내 거래대금 1~3위",
                 "detail": f"그 섹터에서 당일 거래대금 순위 {LEADER_SECTOR_RANK}위 이내"},
                {"key": "C", "label": f"당일 거래대금 {LEADER_MIN_VALUE}억↑",
                 "detail": f"당일 거래대금 {LEADER_MIN_VALUE}억 이상"},
                {"key": "D", "label": f"당일 +{LEADER_MIN_CHG:g}%↑",
                 "detail": f"당일 등락률 +{LEADER_MIN_CHG:g}% 이상(주도 섹터 안에서도 강한 상승)"},
                {"key": "E", "label": f"고점 대비 {LEADER_HIGH_GAP:.0f}% 이내",
                 "detail": f"현재가가 당일 고점 대비 {abs(LEADER_HIGH_GAP):.0f}% 안쪽 — 대장주라도 윗꼬리로 밀린 자리는 제외"},
            ],
            "intersection": f"당일 거래대금 {LEADER_MIN_VALUE}억↑ · "
                            f"주도 섹터 내 거래대금 1~{LEADER_SECTOR_RANK}위 · "
                            f"당일 고점 대비 {LEADER_HIGH_GAP:.0f}% 이내 · "
                            f"거래대금 내림차순 상위 {LEADER_TOP}종목",
            "rawSource": "시루 자체 조건식 (주도 섹터 점유율·회전율 + 당일 시세 실측)",
            "rawTarget": "주도 섹터·회전율 상위 섹터의 종목(거래대금 순위 1~3위)",
            "rawRules": [
                {"key": "A", "text": "[섹터] 주도 섹터 점유율 상위 3~4개 또는 시총 대비 회전율 상위 "
                                      "2종목↑ 섹터에 소속"},
                {"key": "B", "text": f"[섹터] 그 섹터 안 당일 거래대금 순위 {LEADER_SECTOR_RANK}위 이내"},
                {"key": "C", "text": f"[당일] 누적 거래대금 {LEADER_MIN_VALUE}억 이상"},
                {"key": "D", "text": f"[당일] 등락률 +{LEADER_MIN_CHG:g}% 이상"},
                {"key": "E", "text": f"[당일] 현재가 ≥ 당일 고점 × {1 + LEADER_HIGH_GAP / 100:.2f} "
                                      f"(고점 대비 {abs(LEADER_HIGH_GAP):.0f}% 이내 — v1.24)"},
                {"key": "표시", "text": f"네이버 증권 실시간 검색 상위 {LEADER_SEARCH_SIZE} 안에 들면 "
                                           "검색 순위를 이유 줄에 함께 표시(조건 판정에는 쓰지 않음)"},
            ],
            "rawFormula": "A and B and C and D and E",
            "rawIntersection": f"당일 거래대금 {LEADER_MIN_VALUE}억+ 교집합 · "
                                f"주도 섹터 내 1~{LEADER_SECTOR_RANK}위 · "
                                f"당일 고점 대비 {LEADER_HIGH_GAP:.0f}% 이내 · "
                                f"거래대금 내림차순 상위 {LEADER_TOP}종목",
            "rawNote": "주도 섹터와 회전율 섹터의 종목 목록은 점유율·회전율 카드에 보이는 그 종목·그 "
                       "순서입니다(그 섹터에서 거래대금 큰 순서). 그래서 종목 줄의 `반도체 2위`는 그날 "
                       "반도체 카드의 두 번째 종목이라는 뜻입니다. 네이버 실시간 검색 순위는 참고"
                       "표시이고, 과거 날짜는 그날의 검색 순위가 없어 비워 둡니다.",
            "evaluate": leader_scan,
            "pick": lambda scan: bool(scan["pass"]),
        },
        {
            "id": "donjari-closing-scan",
            "name": DONJARI_NAME,
            "summary": "당일 주도섹터 상위 "
                       f"{DONJARI_SECTOR_TOP}개 테마 안 · 거래대금 {DONJARI_MIN_VALUE:,}억↑"
                       f"({DONJARI_PREF_VALUE:,}억↑ 우대) · 상승 마감 — 당일 고점 대비 "
                       f"{DONJARI_TAIL_GAP:.0f}% 이내(윗꼬리 감점) · 5·20일선 기준으로 "
                       "10점 만점 감점제 → 🟢 최우선(7점↑) / 🟡 후보(5~6점) / ⚪ 약함(4점↓)",
            "formula": "A and B and E",
            "minValue": DONJARI_MIN_VALUE,
            "ctx": True,
            "noPm": True,            # 오후장 분봉은 판정에 쓰지 않는다(확정 종가·거래대금 기준)
            "sortBy": "donjari",     # 점수(등급) → 당일 상승 → 거래대금 순
            "limit": DONJARI_TOP,
            "exitGuide": "NXT 기준: 시가/중심가 이탈 시 당일 컷",
            "priorityRule": "10점 만점 감점제 — 기본 10점에서 위험 요인(윗꼬리·거래대금·상승 강도·거래량·이평·과열)만큼 깎고, "
                            "7점↑ 🟢 최우선 · 5~6점 🟡 후보 · 4점↓ ⚪ 약함",
            "rules": [
                {"key": "A", "label": f"주도섹터 상위 {DONJARI_SECTOR_TOP}개",
                 "detail": f"그 종목 테마가 당일 주도섹터 순위 {DONJARI_SECTOR_TOP}위 이내 "
                           "(점유율 순위 + 회전율 상위 섹터. 그날 집계가 없으면 거르지 않음)"},
                {"key": "B", "label": f"거래대금 {DONJARI_MIN_VALUE:,}억↑",
                 "detail": f"당일 거래대금 {DONJARI_MIN_VALUE:,}억 이상(강한 돈이 오간 자리 · NXT 통합 "
                           f"1,500억 급). {DONJARI_PREF_VALUE:,}억 미만이면 10점에서 -1점"},
                {"key": "C", "label": f"고가 밀착(윗꼬리 {abs(DONJARI_TAIL_GAP):.0f}%↓)",
                 "detail": f"당일 고점 대비 {DONJARI_TAIL_GAP:.0f}% 이내 종가 — 윗꼬리가 길수록 "
                           "감점(-1 ~ -3). 포착 자체는 막지 않고 점수로만 깎는다"},
                {"key": "D", "label": "5·20일선",
                 "detail": "종가 5일선 아래 -2점 · 20일선 아래 -1점(5·20 정배열은 표시값)"},
                {"key": "E", "label": "당일 상승 마감",
                 "detail": "당일 등락률 > 0%. 상승 강도는 +3% 미만 -3 · +3~7% -2 · +7~10% -1 · +10%↑ 0점"},
            ],
            "intersection": f"당일 거래대금 {DONJARI_MIN_VALUE:,}억+ · 주도섹터 상위 {DONJARI_SECTOR_TOP}개 · "
                            f"상승 마감 · 감점제 10점 만점(점수 → 당일 상승 → 거래대금 순 상위 {DONJARI_TOP}종목)",
            "rawSource": "시루 자체 조건식 (@detailcpbetting '돈자리' 12/7~10 후보 역추적)",
            "rawTarget": f"당일 거래대금 {DONJARI_MIN_VALUE:,}억 이상 · 주도섹터 상위 {DONJARI_SECTOR_TOP}개 종목",
            "rawRules": [
                {"key": "A", "text": f"[당일] 소속 테마가 주도섹터 순위 {DONJARI_SECTOR_TOP}위 이내 "
                                     "(점유율 상위 + 회전율 상위 섹터)"},
                {"key": "B", "text": f"[당일] 누적 거래대금 ≥ {DONJARI_MIN_VALUE:,}억"},
                {"key": "C", "text": f"[감점] 종가 < 당일 고점 × {1 + DONJARI_TAIL_GAP / 100:.2f} "
                                     "→ -1 ~ -3점 (윗꼬리 길이)"},
                {"key": "D", "text": "[감점] 종가 < 5이평 -2 · 종가 < 20이평 -1"},
                {"key": "E", "text": "[감점] 당일 상승 +3% 미만 -3 · +3~7% -2 · +7~10% -1 · +10%↑ 0"},
                {"key": "F", "text": "[감점] 전일 대비 거래량비 1.0 미만 -1 · 주도섹터 5위 밖 -1 · "
                                     "20일선 이격 +45%↑ -1(당일 +10%↑은 면제)"},
                {"key": "점수", "text": "기본 10점에서 위험 요인만큼 차감 → 7점↑ 🟢 최우선 · 5~6점 🟡 후보 · "
                                       "4점↓ ⚪ 약함 (감점 사유를 함께 저장)"},
            ],
            "rawFormula": "A and B and E",
            "rawIntersection": f"당일 거래대금 {DONJARI_MIN_VALUE:,}억+ 교집합 · 주도섹터 상위 "
                                f"{DONJARI_SECTOR_TOP}개 · 상승 마감 · 감점제 등급",
            "rawNote": "12/7~11 @detailcpbetting '돈자리' 종가베팅 후보를 일봉으로 역추적해 옮겼습니다 — "
                       "최우선 종목은 거래대금이 크고 당일 상승이 강했으며, 약함은 5일선 아래에서 나왔습니다. "
                       "그래서 점수는 맞고 틀림이 아니라 위험 요인을 깎는 감점제(10점 만점)이고, "
                       "포착 자체는 A·B·E(주도섹터·거래대금·상승 마감)로 정합니다. "
                       "거래대금은 우리 allStocks 가 KRX 단일 값이라 NXT 통합 1,500억 급인 1,200억을 하한으로 잡았습니다. "
                       "후보 옆 `애프터`는 정규장 종가 대비 NXT 등락률입니다(NXT 시세가 있을 때만 · 점수에는 넣지 않음).",
            "evaluate": donjari_scan,
            "pick": lambda scan: bool(scan["pass"]),
        },
]

SCANNER_DEFS = build_scanner_defs()



def chart_pattern(rows):
    """현재 차트 구조 — 실측 수치로 확인되는 것만 태그로. (태그들, 한 줄 문장)"""
    closes = [r["c"] for r in rows]
    highs = [r["h"] for r in rows]
    lows = [r["l"] for r in rows]
    opens = [r["o"] for r in rows]
    vols = [r["v"] for r in rows]
    n = len(closes)
    if n < 61:
        return [], "일봉이 60거래일보다 짧아 구조를 판별하지 않았습니다."
    ma20 = _mean(closes[-20:])
    ma60 = _mean(closes[-60:])
    prev_ma20 = _mean(closes[-21:-1])
    gap = abs(ma20 - ma60) / min(ma20, ma60) * 100
    close = closes[-1]
    bull = close > opens[-1]
    tags = []

    # 1) 20·60이평 수렴 — 2% 안이면 수렴, 그중 종가가 두 이평 위면 돌파
    if gap <= 2.0 and close > max(ma20, ma60):
        tags.append(f"20·60이평 {gap:.1f}% 수렴 돌파")
    elif gap <= 2.0:
        tags.append(f"20·60이평 {gap:.1f}% 수렴 구간")

    # 2) 20일선 관계 (전일 종가가 20일선 아래였다가 오늘 위로 = 돌파)
    if closes[-2] <= prev_ma20 and close > ma20:
        tags.append("20일선 상향 돌파")
    elif close > ma20:
        tags.append("20일선 위 유지")
    else:
        tags.append("20일선 아래")

    # 3) 직전 고점(당일 봉 제외) 대비
    hi20 = max(highs[-21:-1])
    hi60 = max(highs[-61:-1])
    if close >= hi60:
        tags.append(f"직전 60일 고점({comma(hi60)}원) 돌파")
    elif close >= hi20:
        tags.append(f"직전 20일 고점({comma(hi20)}원) 돌파")
    elif close >= hi20 * 0.97:
        tags.append(f"20일 고점 {100 * (hi20 - close) / hi20:.1f}% 이내")

    # 4) 거래량 — 20일 평균 대비 배수
    vol20 = _mean(vols[-21:-1])
    if vol20:
        ratio = vols[-1] / vol20
        if ratio >= 1.5:
            tags.append(f"거래량 20일 평균 {ratio:.1f}배 {'양봉' if bull else '음봉'}")

    # 5) 20일선 눌림 후 반등 — 최근 5봉 안에서 저가가 20일선 1.5% 안에 닿았고 오늘 양봉 상승
    touched = False
    for i in range(max(19, n - 6), n - 1):
        m = _mean(closes[i - 19:i + 1])
        if m and abs(lows[i] - m) / m <= 0.015:
            touched = True
            break
    if touched and bull and close > closes[-2] and close > ma20:
        tags.append("20일선 눌림 후 반등")

    return tags, " · ".join(tags)


def reaction_backtest(rows):
    """최근 120거래일(마지막 5일 제외) 같은 신호의 5거래일 내 실제 반응.

    신호: 20일선 상향 돌파(전일 종가<=20이평, 당일 종가>20이평)
          또는 20일 평균 대비 거래량 1.5배 이상 양봉
    """
    if not rows or len(rows) < 40:
        return None
    closes = [r["c"] for r in rows]
    highs = [r["h"] for r in rows]
    opens = [r["o"] for r in rows]
    vols = [r["v"] for r in rows]
    dates = [r["d"] for r in rows]
    n = len(closes)
    start = max(21, n - 120)
    signals = []
    for i in range(start, n - 5):           # 마지막 5일은 앞을 볼 수 없으므로 제외
        prev_ma20 = _mean(closes[i - 20:i])
        cur_ma20 = _mean(closes[i - 19:i + 1])
        cross = closes[i - 1] <= prev_ma20 and closes[i] > cur_ma20
        prev_vol20 = _mean(vols[i - 20:i])
        surge = bool(prev_vol20) and vols[i] >= 1.5 * prev_vol20 and closes[i] > opens[i]
        if not (cross or surge):
            continue
        gain = (max(highs[i + 1:i + 6]) / closes[i] - 1) * 100
        signals.append({
            "date": dates[i],
            "kind": "20일선 돌파" if cross else "거래량 급증 양봉",
            "both": bool(cross and surge),
            "gain": round(gain, 2),
        })
    window = f"최근 {n}거래일"
    count = len(signals)
    if not count:
        return {"n": 0, "m": 0, "rate": None, "avg": None, "best": None, "worst": None,
                "window": window, "samples": [],
                "summary": f"{window} 내 같은 신호가 없어 과거 반응을 셀 수 없습니다.",
                "recentText": ""}
    gains = [s["gain"] for s in signals]
    up = sum(1 for g in gains if g > 0)
    best = max(signals, key=lambda s: s["gain"])
    worst = min(signals, key=lambda s: s["gain"])
    avg = sum(gains) / count
    recent = signals[-3:][::-1]
    return {
        "n": count,
        "m": up,
        "rate": round(up / count * 100),
        "avg": round(avg, 2),
        "best": {"date": best["date"], "gain": best["gain"], "kind": best["kind"]},
        "worst": {"date": worst["date"], "gain": worst["gain"]},
        "window": window,
        "samples": recent,
        "summary": (f"{window} 내 20일선 돌파·수급 유입 {count}회 중 {up}회({round(up / count * 100)}%)가 "
                    f"5거래일 내 추가 상승, 평균 고점 {avg:+.1f}% "
                    f"(최대 {best['gain']:+.1f}%, 최소 {worst['gain']:+.1f}%)"),
        "recentText": "최근 신호: " + " · ".join(
            f"{_mmdd(s['date'])} {s['kind']} → 5일 고점 {s['gain']:+.1f}%" for s in recent),
    }


def scanner_meta(definition: dict) -> dict:
    """정의 → data.json 에 남길 메타(화면이 그대로 그리는 값).

    원본 조건식 문구(rawRules·rawFormula·rawIntersection)는 있으면 그대로 싣는다 —
    화면의 `원본 조건식` 팝업이 영웅문 원문을 그대로 보여주는 근거다.
    """
    meta = {
        "id": definition["id"],
        "name": definition["name"],
        "summary": definition.get("summary", ""),
        "formula": definition.get("formula", ""),
        "minValue": definition.get("minValue", SCAN_MIN_VALUE),
        "rules": definition.get("rules", []),
        "intersection": definition.get("intersection", ""),
    }
    for key in ("rawSource", "rawTarget", "rawRules", "rawFormula", "rawIntersection", "rawNote"):
        if definition.get(key):
            meta[key] = definition[key]
    return meta


def row_value_eok(code, rows, info):
    """조건식이 쓰는 당일 거래대금(억 원) — allStocks 누적값 우선, 없으면 마지막 봉 종가×거래량."""
    row = info.get(code) or []
    if len(row) > 5 and row[5] is not None:
        return float(row[5])
    if rows and rows[-1].get("v"):
        return round(rows[-1]["c"] * rows[-1]["v"] / 1e8, 1)
    return None


def scan_row_ctx(code, rows, info, base, *, value_eok=None, pm=None, deep_map=None):
    """조건식 하나가 받는 ctx — 종목 한 줄 + 그날 섹터·수급·지수 실측값.

    build_scanner_scan 과 수급 후보 선별(build_condition_scan)이 같은 ctx 를 쓰도록 모았다
    — 후보 선별과 본 계산이 다른 기준으로 갈리지 않게(2026-12-10 v1.53).
    """
    base = base or {}
    row = info.get(code) or []
    sector = row[6] if len(row) > 6 else ""
    theme = theme_of(row[1] if len(row) > 1 else "", sector)
    sector_rank = base.get("sector_rank") or {}
    sector_share = base.get("sector_share") or {}
    if value_eok is None:
        value_eok = row_value_eok(code, rows, info)
    dmap = (deep_map or {}).get(code) or {}
    market = row[2] if len(row) > 2 else ""
    return {
        "code": code,
        "market": market,
        "name": row[1] if len(row) > 1 else "",
        "chg": row[4] if len(row) > 4 else None,
        "value_eok": value_eok,
        "index_chg": (base.get("index_chg") or {}).get(market),
        "investor": (base.get("investor") or {}).get(code),
        "price": row[3] if len(row) > 3 else None,
        "w52": dmap.get("w52"),
        "shelf": dmap.get("shelf"),
        "pm": pm,
        "sector": sector,
        "theme": theme,
        "mcap": row[7] if len(row) > 7 else None,
        "turn": row[8] if len(row) > 8 else None,
        "sector_rank": sector_rank.get(theme),
        "sector_rank_map": sector_rank,
        "sector_share": sector_share.get(theme),
        "dominance_top": base.get("dominance_top") or 0,
        "leader": (base.get("leader_map") or {}).get(code),
        "naverRank": (base.get("naver_rank") or {}).get(code),
        "sector_history": base.get("sector_history") or set(),
        "after_price": (base.get("after_price") or {}).get(code),
    }


def build_scanner_scan(definition, series, info, extra_codes, now, *, deep_series=None,
                       deep_map=None, ctx_base=None, plan=None, captured_at=None):
    """조건식 하나 — 통과 + 거래대금 기준 이상 종목과 모달용 차트 반응.

    · plan: 리스트를 주면 '후보 선별 단계' — 차트·백테스트를 계산하지 않고
      오후장 판정이 필요한 종목(대기 항목 = pm 사용 조건식의 통과 후보)만 담는다
      (분봉 한도를 후보에게 먼저 쓰기 위해 build_condition_scan 이 두 번 돌린다)

    · series 는 메모리의 일봉(거래량 포함) — data.json에는 결과만 저장
    · 거래대금은 allStocks(당일 누적) 값을 쓰고, 없으면 마지막 봉 종가×거래량으로 계산
    · deep 조건식은 250거래일 일봉(deep_series)으로 계산하고, 52주·매물대 같은
      실측값(deep_map)은 모든 조건식의 종목 항목에 같이 붙인다(행 배지·모달용)
    """
    evaluate = definition.get("evaluate") or dual_buy_scan   # 등록된 6종은 모두 evaluate 를 갖는다
    pick = definition.get("pick") or (lambda scan: bool(scan.get("pass")))
    min_value = definition.get("minValue", SCAN_MIN_VALUE)
    use_ctx = bool(definition.get("ctx"))
    base = ctx_base or {}
    flow = base.get("pm_flow")
    pm_codes = set(base.get("pm_codes") or ())
    src = deep_series if (definition.get("deep") and deep_series) else series
    scanned = 0
    hits = []
    reactions = {}
    last_dates = {}
    for code, rows in src.items():
        row = info.get(code) or []
        market = row[2] if len(row) > 2 else ""
        value_eok = row_value_eok(code, rows, info)
        dmap = (deep_map or {}).get(code) or {}
        pm = None
        if flow and not definition.get("noPm") and (definition.get("pm") or code in pm_codes):
            pm = flow.get(code, value_eok)
        ctx = None
        if use_ctx:
            ctx = scan_row_ctx(code, rows, info, base, value_eok=value_eok, pm=pm,
                               deep_map=deep_map)
        scan = evaluate(rows, ctx) if use_ctx else evaluate(rows)
        if not scan:
            continue
        scanned += 1
        last_dates[rows[-1]["d"]] = last_dates.get(rows[-1]["d"], 0) + 1
        is_extra = code in extra_codes
        passed = bool(pick(scan))
        if plan is not None:
            # 후보 선별 — 분봉 판정이 필요한 종목(D만 남은 통과 후보)만 모은다
            if passed and (value_eok or 0) >= min_value:
                plan.append(code)
            continue
        if not passed and not is_extra:
            continue
        pat_rows = rows[-CHARTS_DAYS:]          # 차트 구조·과거 반응은 늘 최근 120거래일 기준
        tags, text = chart_pattern(pat_rows)
        back = reaction_backtest(pat_rows)
        # 최초 포착 시각 — 같은 날 먼저 잡힌 종목은 그 시각을 그대로 쓴다(capturedAt)
        cap = None
        if passed:
            cap = (captured_at or {}).get((definition.get("name") or "", str(code)))
            if not cap:
                cap = now.strftime("%H:%M")
        item = {
            "code": code,
            "name": (row[1] if len(row) > 1 and row[1] else code),
            "market": market,
            "price": (row[3] if len(row) > 3 else None),
            "chg": (row[4] if len(row) > 4 else None),
            "value_eok": round(value_eok, 1) if value_eok is not None else None,
            "valueText": turnover_text(value_eok),
            "gap": scan["gap"],
            "conditions": scan["conditions"],
            "passed": passed,
            "pattern": tags,
            "patternText": text,
            "backtest": back,
        }
        if cap:
            item["capturedAt"] = cap
        if scan.get("pending"):
            item["pending"] = True
        if dmap.get("w52"):
            item["w52"] = dmap["w52"]
        if dmap.get("shelf"):
            item["shelf"] = dmap["shelf"]
        if pm:
            item["pm"] = pm
        if passed and (value_eok or 0) >= min_value:
            summary = tags[0] if tags else text
            if back and back.get("n"):
                summary += f" · 과거 {back['m']}/{back['n']}회 5일 내 상승"
            item["summary"] = summary
            hits.append(item)
        if scan.get("line2"):
            item["line2"] = scan["line2"]
        for key in ("score", "scoreParts", "scoreDetail", "winRate", "avgD1",
                    "winN", "winM", "winRule", "relPct",
                    "pullback", "surge", "ma20dist", "volRatio",
                    "ma5_10SpreadPct", "ma10_20SpreadPct", "ma5_20SpreadPct",
                    "maAlign", "maOverheat", "highGap", "sectorHistory",
                    "sector", "sectorRank", "naverSearchRank", "reason",
                    "dualStreak", "investorAsOf",
                    "edgePriority", "holdCenter", "holdOpen", "center", "openPrice",
                    "djScore", "djGrade", "djGradeClass", "djPenalty", "djPenaltyText", "djTail",
                    "bodyPct", "afterChg"):
            if scan.get(key) is not None:
                item[key] = scan[key]
        if is_extra and not passed:
            reactions[code] = item
        elif is_extra and (value_eok or 0) < min_value:
            reactions[code] = item        # 조건은 맞아도 거래대금 미달이면 모달용으로만
    if definition.get("sortBy") == "score":
        # 점수 조건식은 점수 내림차순 — 같으면 거래대금 큰 쪽 먼저
        hits.sort(key=lambda h: (-(h.get("score") or 0), -(h.get("value_eok") or 0)))
    elif definition.get("sortBy") == "donjari":
        # 파워 종가베팅 — 등급 점수(10점 만점) 내림차순, 같으면 당일 상승 → 거래대금 순
        #   (초대형주가 대금만으로 후보를 밀어내지 않게 상승폭을 먼저 본다)
        hits.sort(key=lambda h: (-(h.get("djScore") or 0), -(h.get("chg") or 0),
                                 -(h.get("value_eok") or 0)))
    elif definition.get("sortBy") == "edge":
        # 종가베팅 — 장 막판 중심가·시가를 유지한 종목(edgePriority 2)을 먼저, 같으면 거래대금 순
        hits.sort(key=lambda h: (-(h.get("edgePriority") or 0), -(h.get("value_eok") or 0)))
    else:
        hits.sort(key=lambda h: -(h.get("value_eok") or 0))
    limit = definition.get("limit")
    passed_total = len(hits)
    if limit:
        hits = hits[:int(limit)]
    bar_date = max(last_dates, key=last_dates.get) if last_dates else ""
    result = scanner_meta(definition)
    result.update({
        "asOf": bar_date,
        "basis": f"{bar_date[:4]}-{bar_date[4:6]}-{bar_date[6:]} 종가" if len(bar_date) == 8 else "",
        "updatedAt": now.isoformat(timespec="seconds"),
        "filterVer": SCAN_FILTER_VER,
        "scanned": scanned,
        "passed": len(hits),
        "passedTotal": passed_total,
        "hits": hits,
        "reactions": reactions,
    })
    if definition.get("sortBy"):
        result["sortBy"] = definition["sortBy"]
    if definition.get("exitGuide"):
        result["exitGuide"] = definition["exitGuide"]
    if definition.get("priorityRule"):
        result["priorityRule"] = definition["priorityRule"]
    if limit:
        result["limit"] = int(limit)
    if definition.get("pm") and flow:
        # 오후장 수급 판정 상태 — 화면이 '오전장 진행 중'·'오후장 실측 중'을 그대로 보여준다
        result["phase"] = flow.phase
        result["pmBasis"] = (f"13:00 이후 거래대금 비중 {PM_SHARE_MIN:.0f}%↑ · 13:00 대비 우상향")
        result["pmMeasured"] = flow.fetched
        missed = [it for it in list(hits) + list(reactions.values())
                  if (it.get("pm") or {}).get("measured") is False]
        if missed:
            result["pmMissed"] = len(missed)     # 분봉을 못 받아 판정하지 못한 목록 항목
    return result


def recent_sector_history(entries, today, days=PULLBACK_SECTOR_DAYS):
    """최근 N거래일(오늘 포함) 주도섹터 테마 집합 — 급등후 눌림목의 '주도섹터 이력' 필터.

    · data.json 의 날짜별 항목 `sectorDominance` 에서 점유율 상위 섹터와 회전율 상위 섹터 이름을 모은다
      (화면·주도섹터 대장주가 '주도 섹터'로 부르는 이름과 같은 기준)
    · 그날 집계가 없는 날은 건너뛴다 — 없는 값을 지어내지 않는다
    · 오늘(today)도 포함한다. 돌려주는 값이 비면 화면·계산 모두 이 필터를 적용하지 않는다
    """
    out: set[str] = set()
    by_date = {str(e.get("date")): e for e in (entries or [])
               if isinstance(e, dict) and str(e.get("date") or "") <= str(today)}
    for date in sorted(by_date)[-int(days):]:
        dom = by_date[date].get("sectorDominance") or {}
        pools = list(dom.get("sectors") or []) + list((dom.get("turnover") or {}).get("sectors") or [])
        for sec in pools:
            name = str((sec or {}).get("name") or "")
            if name and name != "개별이슈":
                out.add(name)
    return out


def sector_rank_all(all_stocks, dominance=None):
    """당일 주도섹터 **전체 순위** — 점유율(상승 종목 거래대금 합) 순서 그대로 1위부터.

    · 화면 점유율 카드(sectorDominance.sectors)는 상위 3~4개만 남기지만,
      조건식 필터('당일 주도섹터 상위 5개 테마')는 그 뒤 순위도 필요해 같은 규칙으로 전체를 다시 줄 세운다
      (점유율 = 섹터 합산 거래대금 ÷ +2% 이상 종목 거래대금 — build_sector_dominance 와 같은 모수·같은 순서)
    · 회전율 상위 섹터(turnover.sectors) 중 점유율 순위에 없는 이름은 뒤에 이어 붙인다
      — 주도 섹터 대장주·회전율 카드가 '주도 섹터'로 보는 이름을 놓치지 않게
    · 상승 종목이 없는 날은 카드·회전율 섹터만으로 순위를 만든다
    """
    rows = [r for r in (all_stocks or [])
            if isinstance(r, list) and len(r) >= 7 and r[6] and (r[5] or 0) > 0 and _is_rising(r)]
    total = sum(r[5] for r in rows)
    rank: dict[str, int] = {}
    if rows and total > 0:
        groups: dict[str, float] = {}
        for r in rows:
            name = theme_of(r[1], r[6])
            groups[name] = groups.get(name, 0.0) + r[5]
        for i, (name, _v) in enumerate(sorted(groups.items(), key=lambda kv: -kv[1]), 1):
            if name and name != "개별이슈":
                rank[name] = i
    nxt = len(rank) + 1
    pools = list((dominance or {}).get("sectors") or [])
    pools += list(((dominance or {}).get("turnover") or {}).get("sectors") or [])
    for sec in pools:
        name = str((sec or {}).get("name") or "")
        if not name or name == "개별이슈" or name in rank:
            continue
        rank[name] = nxt
        nxt += 1
    return rank


def build_condition_scan(series, all_stocks, extra_codes, now, *, deep_series=None,
                         index_chg=None, investor=None, dominance=None, captured_at=None,
                         sector_history=None, events=None, index_series=None, flows=None,
                         date_str="", close_basis=False):
    """등록된 조건식 전부(SCANNER_DEFS)를 계산해 스캔 결과를 만든다.

    반환값은 메모리에서만 쓰는 모양이다 — 저장은 apply_scan 이 암호화해
    `scannersEncrypted` 한 덩어리로만 남긴다(평문 키는 data.json 에 남기지 않는다).
    · deep_series: 거래대금 300억↑ 종목의 250거래일 일봉(52주 신고가 계산용)
    · index_chg  : {'KOSPI': 3.7, 'KOSDAQ': 2.75} — 지수 대비 강세 판정
    · investor   : 직전 실행의 investorStreak.stocks — 외인·기관 연속 순매수 판정
    · dominance  : 당일 주도 섹터 점유율(sectorDominance) — 주도돌파 100점의 '주도 섹터' 점수
    · captured_at: {(조건식명, 종목코드): "HH:MM"} — 같은 날 이미 잡힌 종목의 최초 포착 시각
                   (없는 종목은 이번 실행 시각으로 새로 적는다)
    · sector_history: 최근 5거래일 주도섹터 테마 이름 집합(급등후 눌림목 F 조건) — 없으면 거르지 않는다
    · events     : 오늘·내일 일정 항목(event_items) — 종가베팅 `시장 경계` 배지의 입력
    · index_series: 지수 일봉(차트의 index) — 장세 가드의 5·20 역배열 판정(없으면 이 판정을 건너뛴다)
    · flows      : 그날 수급(코스피·코스닥 외인/기관) — 가드의 '동반 순매도' 판정
    · close_basis: True 면 allStocks 의 현재가·등락률을 **일봉 정규장 종가**로 바꿔 계산한다
                   (애프터 마감 뒤 재스캔할 때 NXT 값이 섞이지 않게 — 12/10 확정 재스캔)
    · date_str   : 판정 기준일(장세 가드의 동시만기 판정)
    """
    if not series:
        return None
    ymd = str(date_str or "").replace("-", "")
    info = {}
    after_prices = {}
    for row in all_stocks or []:
        if not (row and row[0]):
            continue
        code = str(row[0])
        after_prices[code] = row[3] if len(row) > 3 else None
        info[code] = row
    if close_basis:
        patched = {}
        for code, row in info.items():
            bars = series.get(code) or []
            r = list(row)
            if len(bars) >= 2 and (not ymd or str(bars[-1].get("d")) == ymd):
                last, prev = bars[-1], bars[-2]
                if last.get("c"):
                    r[3] = last["c"]
                    if prev.get("c"):
                        r[4] = round((last["c"] / prev["c"] - 1) * 100, 2)
                if last.get("v"):                    # 거래대금도 정규장 봉 기준(종가×거래량)
                    r[5] = round(last["c"] * last["v"] / 1e8, 1)
            patched[code] = r
        info = patched
        after_prices = {c: v for c, v in after_prices.items()
                        if v and (info.get(c) or [None] * 4)[3] and abs(v - info[c][3]) > 1e-9}
    deep_map = {}
    for code, rows in (deep_series or {}).items():
        row = info.get(code) or []
        price = row[3] if len(row) > 3 else None
        sig = {"w52": high52_signal(rows, price=price),
               "shelf": volume_shelf(rows, price=price)}
        if sig["w52"] or sig["shelf"]:
            deep_map[code] = sig
    # 오후장 수급은 거래대금 큰 종목부터 — 13:00 이후에만 분봉을 받는다(오전장엔 호출 없음)
    flow = AfternoonFlow(now)
    ordered = sorted(((deep_series or {}).keys()),
                     key=lambda c: -((info.get(c) or [None] * 6)[5] or 0))
    pm_codes = set(str(c) for c in (extra_codes or ()))
    # 주도 섹터 — 이름→순위·점유율 (theme_of 로 묶은 이름 그대로)
    #   · 순위: 점유율 **전체** 순위(sector_rank_all) — 화면 카드가 상위 3~4개만 남기지 않고,
    #     '당일 주도섹터 상위 5개 테마' 같은 조건식별 필터가 실제로 5개까지 셀 수 있게 한다
    sector_rank = sector_rank_all(all_stocks, dominance)
    sector_share = {}
    for sec in (dominance or {}).get("sectors") or []:
        sec_name = str((sec or {}).get("name") or "")
        if sec_name and sec_name != "개별이슈" and sec.get("share") is not None:
            sector_share[sec_name] = sec["share"]
    ctx_base = {"pm_flow": flow, "pm_codes": pm_codes,
                "index_chg": index_chg or {}, "investor": investor or {},
                "sector_rank": sector_rank, "sector_share": sector_share,
                "sector_history": set(sector_history or ()),
                "dominance_top": len((dominance or {}).get("sectors") or []),
                "leader_map": leader_rank_map(dominance),
                "naver_rank": {},
                "after_price": after_prices} 
    if any(defn.get("naverSearch") for defn in SCANNER_DEFS):
        ctx_base["naver_rank"] = fetch_naver_search_top()
        if ctx_base["naver_rank"]:
            log(f"    네이버 실시간 검색 상위 {len(ctx_base['naver_rank'])}종목 확보 — "
                f"주도섹터 대장주 이유 줄에 검색 순위 표시")

    # ── 0단계: 수급이 판정에 필요한 조건식(양매수 주도주)의 후보 수급을 미리 받는다 ──────
    #   investorStreak 은 화면에 노출되는 종목(최대 48)만 담아 조건식 후보를 다 덮지 못한다.
    #   그래서 가격 조건(섹터·등락률·고점·거래대금)만 통과한 후보를 먼저 골라 그 종목의
    #   외인·기관 순매매를 그 자리에서 받는다(2026-12-10 v1.53). 이미 있는 수급은 다시 받지 않는다.
    invest_map = dict(ctx_base.get("investor") or {})
    pool: list[str] = []
    for defn in SCANNER_DEFS:
        pre = defn.get("preselect")
        if not pre:
            continue
        floor_value = defn.get("minValue", SCAN_MIN_VALUE)
        for code, rows in series.items():
            if code in invest_map or not rows:
                continue
            value_eok = row_value_eok(code, rows, info)
            if (value_eok or 0) < floor_value:
                continue
            ctx = scan_row_ctx(code, rows, info, ctx_base, value_eok=value_eok)
            if pre(rows, ctx):
                pool.append(code)
    new_codes = [c for c in sorted(dict.fromkeys(pool),
                                   key=lambda c: -(row_value_eok(c, series.get(c) or [], info) or 0))
                 if c not in invest_map][:INVESTOR_FETCH_MAX]
    if new_codes:
        fetched = fetch_investor_streak_map(new_codes, now)
        invest_map.update(fetched)
        log(f"    조건식 수급 조회 {len(fetched)}/{len(new_codes)}종목 "
            f"(후보 {len(set(pool))}종목 · 기존 수급 {len(ctx_base.get('investor') or {})}종목)")
    ctx_base["investor"] = invest_map

    # ── 1단계: 오후장 판정 후보를 먼저 찾는다 ───────────────────────────────────
    # 분봉은 종목당 한 번씩 비용이 든다. 예전에는 거래대금 상위 24종목만 받아서,
    # 그보다 작은 종목(종가베팅 핵심의 실제 후보)은 끝나고도 '대기'로 남았다.
    # 이제는 A·B·C를 통과해 D만 남은 종목을 먼저 모아 그쪽에 분봉을 먼저 쓴다.
    plan: list[str] = []
    if not flow.pending():
        flow.planning = True
        try:
            for defn in SCANNER_DEFS:
                if not defn.get("pm"):
                    continue                 # 분봉이 판정에 쓰이는 조건식만
                build_scanner_scan(defn, series, info, extra_codes, now,
                                   deep_series=deep_series, deep_map=deep_map,
                                   ctx_base=ctx_base, plan=plan)
        finally:
            flow.planning = False
        priority: list[str] = []

        def _queue(codes):
            for c in codes:
                c = str(c)
                if c and c not in priority:
                    priority.append(c)

        # 관찰·카드(모달 표시) → 오후장 판정 후보(거래대금 큰 순) → 나머지 상위 거래대금
        _queue(extra_codes or ())
        _queue(sorted(dict.fromkeys(plan),
                      key=lambda c: -((info.get(c) or [None] * 6)[5] or 0)))
        _queue(ordered)
        flow.warm(priority)
        # 실측한 종목(후보·거래대금 상위)은 모달에도 오후장 수치를 그대로 보여준다
        pm_codes.update(flow.cache.keys())
        if flow.fetched:
            log(f"    오후장 분봉 {flow.fetched}종목 실측"
                + (f"(판정 후보 {len(set(plan))}종목 우선)" if plan else ""))
        if flow.skipped:
            log(f"    분봉 한도({flow.limit}종목) 밖 {len(flow.skipped)}종목은 오후장 수치 없음")

    scanners = [build_scanner_scan(defn, series, info, extra_codes, now,
                                  deep_series=deep_series, deep_map=deep_map,
                                  ctx_base=ctx_base, captured_at=captured_at)
                for defn in SCANNER_DEFS]
    if plan:
        # 후보가 분봉 한도를 넘으면 판정 없이 빠진다 — 조용히 사라지지 않게 남긴다
        lost = [c for c in dict.fromkeys(plan) if (flow.get(c) or {}).get("measured") is False]
        if lost:
            log(f"    · 오후장 분봉 한도({flow.limit}종목)로 판정 못 한 후보 {len(lost)}종목")
            for defn, res in zip(SCANNER_DEFS, scanners):
                if defn.get("pm"):
                    res["pmDropped"] = len(lost)
    # ── 장세 가드 (v1.54) — 3대 기준으로 오늘 매매를 줄일지. 조건식 7종에 같은 값을 싣는다 ──
    guard = market_pulse(index_chg or {}, events or [], flows=flows,
                         index_series=index_series, date_str=date_str)
    for res in scanners:
        res["marketGuard"] = guard
        if res.get("id") == "closing-edge" and not res.get("exitGuide"):
            res["exitGuide"] = guard["exitGuide"]
    if guard["active"]:
        log("    장세 가드 — " + " · ".join(guard["reasons"]) + f" ({guard['text']})")
    primary = scanners[0] if scanners else None
    if not primary:
        return None
    meta = {
        "id": primary["id"],
        "name": primary["name"],
        "asOf": primary["asOf"],
        "basis": primary["basis"],
        "scanned": primary["scanned"],
        "passed": primary["passed"],
        "minValue": primary["minValue"],
        "rule": primary["formula"],
        "at": primary["updatedAt"],
    }
    return {"hits": primary["hits"], "meta": meta,
            "reactions": primary["reactions"], "scanners": scanners}


def scanner_key() -> str | None:
    """조건식 잠금 키 — 환경변수 SCANNER_KEY 우선, 없으면 저장소 밖 키 파일.

    키가 없으면(Actions·CI) 스캔 결과를 새로 저장하지 않고 기존 암호문을 그대로 둔다.
    """
    env = (os.environ.get("SCANNER_KEY") or "").strip()
    if env:
        return env
    try:
        text = SCAN_KEY_PATH.read_text(encoding="utf-8").strip()
    except OSError:
        return None
    return text or None


def encrypt_scan_payload(payload, password: str):
    """PBKDF2-SHA256 300k → AES-256-GCM. 브라우저 Web Crypto 와 같은 포맷:
    {v, alg, kdf, iter, salt, iv, ct} (base64)
    """
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM

    salt = secrets.token_bytes(16)
    iv = secrets.token_bytes(12)
    key = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, SCAN_ITER, 32)
    raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    ct = AESGCM(key).encrypt(iv, raw, None)
    return {
        "v": 1, "alg": "AES-256-GCM", "kdf": "PBKDF2-SHA256", "iter": SCAN_ITER,
        "salt": base64.b64encode(salt).decode(),
        "iv": base64.b64encode(iv).decode(),
        "ct": base64.b64encode(ct).decode(),
    }


def decrypt_scan_payload(blob, password: str):
    """scannersEncrypted 를 푼다 — 검증 스크립트·로컬 확인용(화면은 Web Crypto 로 푼다)."""
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM

    key = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"),
                              base64.b64decode(blob["salt"]),
                              int(blob.get("iter") or SCAN_ITER), 32)
    raw = AESGCM(key).decrypt(base64.b64decode(blob["iv"]), base64.b64decode(blob["ct"]), None)
    return json.loads(raw.decode("utf-8"))


def strip_scan_plaintext(obj):
    """조건식 평문 키를 지운다(scannersEncrypted 는 건드리지 않는다)."""
    if not isinstance(obj, dict):
        return obj
    for key in SCAN_KEYS:
        obj.pop(key, None)
    return obj


def scrub_scan_plaintext(data):
    """data.json 전체에서 조건식 평문 노출을 없앤다 — 저장 직전 안전장치."""
    for entry in data or []:
        if isinstance(entry, dict):
            strip_scan_plaintext(entry)


def legacy_scan_payload(src):
    """옛 기록(평문 scanners/conditionHits)을 암호화할 payload 모양으로 바꾼다."""
    if not isinstance(src, dict):
        return None
    if src.get("scanners") is None and src.get("conditionHits") is None:
        return None
    return {
        "scanners": src.get("scanners"),
        "conditionHits": src.get("conditionHits"),
        "conditionScan": src.get("conditionScan"),
        "chartReactions": src.get("chartReactions"),
    }


CAPTURE_HM_RE = re.compile(r"^\d{2}:\d{2}$")


def carried_capture_times(entry):
    """직전 갱신분(scannersEncrypted)의 (조건식명, 종목코드) → 최초 포착 시각(HH:MM).

    · 같은 날 다시 스캔해도 처음 잡힌 시각을 유지하려고 old_entry 에서 꺼낸다
      (5분 크론이 돌 때마다 포착 시각이 갱신되면 '언제 처음 잡혔나'를 잃는다)
    · 잠금 키가 없거나 복호화에 실패하면 빈 dict — 이번 실행 시각부터 새로 센다
      (추정해서 채우지 않는다)
    """
    if not isinstance(entry, dict):
        return {}
    pw = scanner_key()
    blob = entry.get(SCAN_ENC_KEY)
    if not pw or not isinstance(blob, dict) or not blob.get("ct"):
        return {}
    try:
        payload = decrypt_scan_payload(blob, pw)
    except Exception:               # noqa: BLE001 - 키 회전·손상된 암호문은 새로 시작
        return {}
    out = {}
    for sc in (payload or {}).get("scanners") or []:
        name = str(sc.get("name") or "")
        for h in sc.get("hits") or []:
            code = str(h.get("code") or "")
            hm = str(h.get("capturedAt") or "")
            if name and code and CAPTURE_HM_RE.match(hm):
                out[(name, code)] = hm
    return out


def apply_scan(entry, result, password: str | None = None):
    """스캔 결과를 **암호문으로만** 항목에 붙인다.

    · 결과가 없으면 아무 것도 하지 않는다
    · 잠금 키가 없으면(키 파일 없는 Actions) 저장하지 않고 False — 평문 저장 금지
    """
    if not result:
        return False
    password = password or scanner_key()
    if not password:
        log(f"  · 잠금 키가 없어 스캔 결과를 저장하지 않습니다(평문 저장 금지) — "
            f"기존 {SCAN_ENC_KEY} 유지")
        return False
    payload = {
        "scanners": result.get("scanners"),
        "conditionHits": result.get("hits"),
        "conditionScan": result.get("meta"),
        "chartReactions": result.get("reactions"),
    }
    try:
        entry[SCAN_ENC_KEY] = encrypt_scan_payload(payload, password)
    except Exception as exc:                # noqa: BLE001 - 암호화 실패 시 평문 금지
        warn(f"스캔 암호화 실패({type(exc).__name__}) — 평문으로 저장하지 않습니다")
        return False
    strip_scan_plaintext(entry)
    return True


def carry_scan(entry, *sources):
    """이번 실행에서 스캔을 계산하지 못했습니다 — 가장 최근 스캔을 그대로 옮긴다.

    암호문(scannersEncrypted)은 복호화하지 않고 그대로 옮긴다 — Actions 실행에서도
    절대 지우거나 덮어쓰지 않는다. 옛 평문 기록은 키가 있을 때만 그 자리에서 암호화한다.
    """
    for src in sources:
        if not isinstance(src, dict):
            continue
        enc = src.get(SCAN_ENC_KEY)
        if isinstance(enc, dict) and enc.get("ct"):
            entry[SCAN_ENC_KEY] = enc
            strip_scan_plaintext(entry)
            return True
        payload = legacy_scan_payload(src)
        if payload:
            password = scanner_key()
            if not password:
                warn(f"{src.get('date')} 스캔이 평문인데 잠금 키가 없어 옮기지 못했습니다")
                continue
            entry[SCAN_ENC_KEY] = encrypt_scan_payload(payload, password)
            strip_scan_plaintext(entry)
            return True
    strip_scan_plaintext(entry)
    return False


def serialize_data(data):
    """data.json 본문 문자열 — allStocks 는 배열이라 한 줄 압축으로 둔다.

    charts(일봉)는 여기서 쓰지 않는다 — collect_charts 로 charts.json 에 따로 저장한다.
    """
    saved = []
    for entry in data:
        for key, mark in (("allStocks", ALL_STOCKS_MARK),):
            value = entry.get(key)
            if isinstance(value, (list, dict)) and value:
                entry[key] = mark
                saved.append((entry, key, mark, value))
    text = json.dumps(data, ensure_ascii=False, indent=2) + "\n"
    for entry, key, mark, value in saved:
        entry[key] = value
        text = text.replace(f'"{mark}"',
                            json.dumps(value, ensure_ascii=False, separators=(",", ":")), 1)
    return text


def load_charts_cache():
    """charts.json — {날짜: charts}. 없거나 깨졌으면 빈 dict(다시 받는다)."""
    if not CHARTS_PATH.exists():
        return {}
    try:
        raw = json.loads(CHARTS_PATH.read_text(encoding="utf-8"))
    except Exception:                       # noqa: BLE001
        warn("charts.json 파싱 실패 — 차트를 새로 받습니다")
        return {}
    if not isinstance(raw, dict):
        return {}
    return {str(date): charts for date, charts in raw.items()
            if isinstance(charts, dict) and charts.get("stocks")}


def collect_charts(data, base=None):
    """data.json 항목의 charts 를 걷어 charts.json 본문({날짜: charts})으로 모은다.

    · data.json 은 60초마다 다시 받는 본문이라 2.4MB 차트를 빼 두고,
      화면(index.html)은 ./charts.json 을 한 번만 받아 쓴다
    · 지난 날짜 항목에는 차트를 두지 않는다(용량 관리) — data.json 에 남은 날짜만 유지
    """
    by_date = {}
    for date, charts in (base or {}).items():
        if isinstance(charts, dict) and charts.get("stocks"):
            by_date[str(date)] = charts
    for entry in data:
        charts = entry.pop("charts", None)
        if isinstance(charts, dict) and charts.get("stocks"):
            by_date[str(entry.get("date"))] = charts
    keep = {str(entry.get("date")) for entry in data}
    return {date: charts for date, charts in by_date.items() if date in keep}


def serialize_charts(by_date):
    """charts.json 본문 — 날짜별로 한 줄에 압축한다(파일 전체가 2.4MB라 전송·diff 최소화)."""
    rows = ["  " + json.dumps(date) + ": " +
            json.dumps(by_date[date], ensure_ascii=False, separators=(",", ":"))
            for date in sorted(by_date, reverse=True)]
    return "{\n" + ",\n".join(rows) + "\n}\n" if rows else "{}\n"


def stage_charts_in_ci():
    """GitHub Actions 에서 charts.json 을 스테이징한다.

    · 워크플로의 `git add data.json` 만으로는 새로 만들어진 charts.json 이 커밋되지 않아,
      배포본이 지난 날짜 차트에 멈춘다. GitHub App 에 workflows 권한이 없어
      워크플로 파일을 고칠 수 없는 동안의 보완책이다.
    · 권한이 생겨 워크플로가 charts.json 을 직접 add 하게 되면 이 함수는 지워도 된다(중복 add 는 무해).
    """
    if os.environ.get("GITHUB_ACTIONS") != "true":
        return
    try:
        done = subprocess.run(["git", "add", "charts.json"], cwd=str(ROOT),
                              capture_output=True, text=True, timeout=30)
        if done.returncode == 0:
            log("    charts.json 스테이징 완료(워크플로 git add 보완)")
        else:
            log("    charts.json 스테이징 실패 — 다음 실행에서 다시 시도")
    except Exception:                            # noqa: BLE001
        log("    charts.json 스테이징 실패 — 다음 실행에서 다시 시도")


# ---------------------------------------------------------------- Supabase 동기화 (데이터 잠금)
# · data.json 을 저장한 뒤 최근 10일을 Supabase market_days 로 upsert 한다.
#   대시보드·앱은 쿠폰 인증을 거친 get_market_data RPC 로 같은 데이터를 받는다.
#   공개 data.json 은 아직 그대로 두므로 이 단계가 실패해도 화면은 예전처럼 동작한다.
# · 키는 절대 저장소에 적지 않는다 — 환경변수 SUPABASE_SERVICE_KEY 또는
#   워크스페이스 전용 파일(/workspace/android-build/supabase_service.env)에서만 읽는다.
# · sb_secret_… 키는 Authorization: Bearer 를 붙이면 403 이라 apikey 헤더만 보낸다.
SUPABASE_URL_DEFAULT = "https://ngvvnsmtfjllqqbmuwyl.supabase.co"
SUPABASE_ENV_FILES = (
    Path("/workspace/android-build/supabase_service.env"),
    Path(__file__).resolve().parent.parent.parent / "android-build" / "supabase_service.env",
)
SUPABASE_DAYS = 10
_SUPABASE_STATE = {"checked": False, "key": "", "url": ""}


def supabase_config():
    """(url, service_key) — 없으면 ("", ""). 매 실행 한 번만 파일을 읽는다."""
    if _SUPABASE_STATE["checked"]:
        return _SUPABASE_STATE["url"], _SUPABASE_STATE["key"]
    _SUPABASE_STATE["checked"] = True
    key = (os.environ.get("SUPABASE_SERVICE_KEY") or "").strip()
    url = (os.environ.get("SUPABASE_URL") or "").strip()
    if not key:
        for path in SUPABASE_ENV_FILES:
            try:
                if not path.exists():
                    continue
                for line in path.read_text(encoding="utf-8").splitlines():
                    line = line.strip()
                    if line.startswith("#") or "=" not in line:
                        continue
                    name, value = line.split("=", 1)
                    value = value.strip().strip('"').strip("'")
                    if name.strip() == "SUPABASE_SERVICE_KEY" and value:
                        key = value
                    elif name.strip() == "SUPABASE_URL" and value and not url:
                        url = value
                if key:
                    break
            except Exception:                     # noqa: BLE001 — 파일을 못 읽으면 그냥 넘어간다
                continue
    _SUPABASE_STATE["key"] = key
    _SUPABASE_STATE["url"] = (url or SUPABASE_URL_DEFAULT).rstrip("/")
    return _SUPABASE_STATE["url"], _SUPABASE_STATE["key"]


def _supabase_call(url, key, method="GET", payload=None, prefer=None):
    """PostgREST 한 번 호출 — 본문 문자열을 돌려준다(실패는 예외)."""
    headers = {"apikey": key, "Content-Type": "application/json"}
    if not key.startswith("sb_secret_"):
        headers["Authorization"] = "Bearer " + key
    if prefer:
        headers["Prefer"] = prefer
    data = None
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    with urllib.request.urlopen(req, timeout=30) as res:
        return res.read().decode("utf-8", "replace")


def _iso_ts(value):
    """ISO 시각 문자열 → 비교용 타임스탬프(초). 못 읽으면 None."""
    try:
        at = datetime.fromisoformat(str(value))
    except (TypeError, ValueError):
        return None
    if at.tzinfo is None:
        at = at.replace(tzinfo=KST)
    return at.timestamp()


def supabase_sync(data) -> None:
    """data.json 최근 10일을 market_days 로 upsert — 실패해도 본 작업은 계속한다."""
    url, key = supabase_config()
    if not key:
        return                                     # 키 없음 — 조용히 건너뛴다
    try:
        rows = [r for r in (data or []) if isinstance(r, dict) and r.get("date")]
        rows.sort(key=lambda r: str(r.get("date")))
        rows = rows[-SUPABASE_DAYS:]
        if not rows:
            return
        base = url + "/rest/v1/market_days"
        # 이미 같은 날짜·같은 updatedAt 이 올라가 있으면 다시 올리지 않는다(업로드량 절감)
        known = {}
        try:
            raw = _supabase_call(
                base + "?select=date,updatedAt:payload->>updatedAt&limit=60", key)
            for item in json.loads(raw or "[]"):
                if isinstance(item, dict) and item.get("date"):
                    known[str(item["date"])] = str(item.get("updatedAt") or "")
        except Exception:                          # noqa: BLE001 — 못 읽으면 전부 올린다
            known = {}
        todo = [r for r in rows if known.get(str(r["date"])) != str(r.get("updatedAt") or "")]
        #   · 서버 사본이 더 새로우면 올리지 않는다(v1.57) — 리포트가 Supabase 에 먼저 들어가고
        #     공개 data.json 푸시가 늦은 사이에 5분 크론이 돌면, 장전 서사가 섞인 옛 payload 로
        #     최신 리포트 사본을 돌려놓을 수 있었다(ustamp 오래된 쪽이 이기는 사고).
        stale = [r for r in todo
                 if (_iso_ts(known.get(str(r["date"]))) or 0) > (_iso_ts(r.get("updatedAt")) or 0)]
        if stale:
            todo = [r for r in todo if r not in stale]
            log("    Supabase: 서버가 더 새로워 " + str(len(stale)) + "일 건너뜀 (" +
                ", ".join(str(r["date"]) for r in stale) + ")")
        if not todo:
            log(f"    Supabase: 최근 {len(rows)}일 이미 최신 — 업로드 생략")
            return
        body = [{"date": r["date"], "payload": r} for r in todo]
        _supabase_call(base + "?on_conflict=date", key, method="POST", payload=body,
                       prefer="resolution=merge-duplicates,return=minimal")
        log(f"    Supabase: {len(todo)}일 업로드 ({todo[0]['date']} ~ {todo[-1]['date']})")
    except Exception as exc:                       # noqa: BLE001 — 업로드 실패가 갱신을 막지 않는다
        warn(f"Supabase 업로드 실패({type(exc).__name__}) — data.json 은 정상 저장됨")


# ---------------------------------------------------------------- 공개 data.json (무료 범위만)
# · Supabase market_days 에는 **전체** payload 를 올리고, GitHub Pages 가 그대로 내려보내는
#   공개 data.json 에는 무료 화면이 쓰는 필드만 남긴다 — 주소를 직접 열어도 유료 내용이 안 보이게.
# · 기본 무료 = 리포트(미장 테마판·구간 이슈 요약) · 심플 상단(지수·수급·주도 섹터 점유율 막대·범례·
#   특징주·유동성) · 진단 탭(전 종목 시세·연속 수급·종목 뉴스) · 공지/FAQ/제보.
# · 유료 6종 = 간밤 국내 관련주 · 관찰 5선/수급 시나리오 · 상세(세션 카드·전수 랭킹·기사) ·
#   내 종목 · 조건식(암호문은 그대로 둔다 — 비밀번호가 있어야 풀린다) · 스레드.
PUBLIC_MARK = "publicView"
PUBLIC_DROP_KEYS = ("watchlist", "context", "articles", "stages", "threads")
PUBLIC_SECTOR_KEYS = ("name", "valueEok", "count", "rise", "fall", "chg", "share",
                      "marketCapEok", "turnoverPct", "avgTurnoverPct")
PUBLIC_SESSION_KEYS = ("key", "tab", "code", "name", "window", "mode", "strip", "issue")
PUBLIC_CARD_KEYS = ("medal", "accent", "name", "cmain", "csub", "stats")
PUBLIC_OV_ITEM_KEYS = ("kicker", "title", "when", "summary", "us", "usNote", "caveat", "sources")
# 유료 필드 — 공개본에서 빠지므로, 5분 시세 갱신이 서사를 이어 쓰려면 Supabase 에서 다시 받아야 한다
# · articles·watchlistAsOf 도 공개본에 없다(PUBLIC_DROP_KEYS·스크립트가 만들지 않는 서사) —
#   여기 없으면 시세 갱신이 merge_entry 로 되돌릴 원본을 못 찾아 기사 링크와 관찰 5선 교체
#   시각을 지운다(2026-12-08: 15:44 리포트 직후 15:45 크론이 articles 14건을 0으로 되돌림).
# · 2026-12-11 v1.57 — `stages` 가 목록에 없었다. 공개 data.json 에 stages 가 없어(PUBLIC_DROP_KEYS)
#   5분 갱신의 old_entry 에도 없고, merge_entry 가 되돌릴 원본을 찾지 못해 새 payload 에서 빠진다
#   — 다음 업로드 때 Supabase 사본에서도 사라질 수 있다(12/11 19:00 payload 37키 중 공개본에 없고
#   PAID_FIELDS 에도 없던 유일한 키가 stages 였다).
#   공개본이 버리는 키(PUBLIC_DROP_KEYS)와 리포트만 만드는 서사 키를 모두 넣고,
#   아래 assert 로 '버리는데 안 되받는 키'가 생기면 즉시 드러나게 한다.
PAID_FIELDS = ("watchlist", "context", "sessions", "sectorDominance", "preMarket",
               "overnightThemes", "threads", "articles", "watchlistAsOf",
               "stages", "marketEvents", "issue", "featuredStocks", "featuredAsOf",
               "liquidityNote", "todayEvents", "tomorrowEvents", "usMarket")
assert set(PUBLIC_DROP_KEYS) <= set(PAID_FIELDS), (
    "공개본에서 빠지는 키는 반드시 PAID_FIELDS 에 있어야 한다 "
    "— 없으면 5분 크론이 Supabase 사본에서 그 서사를 지운다"
)


def _public_sector(item):
    """섹터 묶음 요약만 — `stocks`·`topTurnover`(섹터별 종목 카드)는 유료라 뺀다."""
    if not isinstance(item, dict):
        return item
    return {k: item[k] for k in PUBLIC_SECTOR_KEYS if k in item}


def _public_dominance(blk, drop=("sectors", "individual", "turnover")):
    if not isinstance(blk, dict):
        return blk
    out = {k: v for k, v in blk.items() if k not in drop}
    if isinstance(blk.get("sectors"), list):
        out["sectors"] = [_public_sector(s) for s in blk["sectors"]]
    if isinstance(blk.get("individual"), dict):
        out["individual"] = _public_sector(blk["individual"])
    if isinstance(blk.get("turnover"), dict):
        # 회전율순 막대·범례는 무료 화면(심플)의 기준 전환 그대로 쓴다 — 종목 줄만 뺐다
        out["turnover"] = _public_dominance(blk["turnover"])
    return out


def _public_sessions(sessions):
    """세션은 구간 이름·창구·한 줄 스트립·이슈 요약까지만(카드 서사·종목 줄은 상세 몫)."""
    out = []
    for s in sessions or []:
        if not isinstance(s, dict):
            continue
        m = {k: s[k] for k in PUBLIC_SESSION_KEYS if k in s}
        cards = [{k: c[k] for k in PUBLIC_CARD_KEYS if k in c}
                 for c in (s.get("cards") or []) if isinstance(c, dict)]
        if cards:
            m["cards"] = cards
        out.append(m)
    return out


def _public_overnight(o):
    """간밤 재료는 제목·요약·미국 반응까지 — 국내 관련주(stocks)·연관 테마·동반 강세는 유료."""
    if not isinstance(o, dict):
        return o
    out = {k: v for k, v in o.items() if k != "items"}
    out["items"] = [{k: it[k] for k in PUBLIC_OV_ITEM_KEYS if k in it}
                    for it in (o.get("items") or []) if isinstance(it, dict)]
    return out


def public_entry(entry):
    """보고서 한 항목 → 공개 data.json 용(무료 범위만). 원본은 건드리지 않는다."""
    if not isinstance(entry, dict):
        return entry
    out = {k: v for k, v in entry.items() if k not in PUBLIC_DROP_KEYS}
    if "sessions" in out:
        out["sessions"] = _public_sessions(entry.get("sessions"))
    if isinstance(out.get("sectorDominance"), dict):
        out["sectorDominance"] = _public_dominance(out["sectorDominance"])
    if isinstance(out.get("preMarket"), dict):
        out["preMarket"] = _public_dominance(
            out["preMarket"], drop=("sectors", "individual", "valueTop", "riseTop"))
    if isinstance(out.get("overnightThemes"), dict):
        out["overnightThemes"] = _public_overnight(out["overnightThemes"])
    out[PUBLIC_MARK] = True
    return out


def public_view(data):
    return [public_entry(e) for e in (data or []) if isinstance(e, dict)]


def _is_public_file(data):
    """공개본(무료 범위만) data.json 인가 — public_entry 가 남기는 표시로 판단한다."""
    return any(isinstance(e, dict) and e.get(PUBLIC_MARK) for e in (data or []))


# ---------------------------------------------------------------- 유료 필드 되받기 (market_days)
def supabase_paid_slice(dates):
    """market_days 에서 **유료 필드만** 골라 온다 — {date: {field: value}}.

    · 공개 data.json 에는 유료 필드가 없으므로, 5분 시세 갱신이 관찰 5선·시나리오·
      세션 카드·섹터 종목을 이어 쓰려면 직전 전체 사본이 필요하다. 그 사본은 Supabase 에 있다.
    · payload 전체(약 500KB/일)가 아니라 JSON 경로로 유료 필드만 받는다(약 20KB/일).
    · 실패·키 없음은 예외 대신 빈 dict — 호출부가 '이번 실행은 쓰지 않음'으로 판단한다.
    """
    url, key = supabase_config()
    dates = [str(d) for d in (dates or []) if d]
    if not key or not dates:
        return {}
    cols = ",".join(["date"] + [f"{f}:payload->{f}" for f in PAID_FIELDS])
    query = ("/rest/v1/market_days?select=" + urllib.parse.quote(cols, safe=",->()") +
             "&date=in.(" + ",".join(dates) + ")")
    try:
        raw = _supabase_call(url + query, key)
        rows = json.loads(raw or "[]")
    except Exception as exc:                     # noqa: BLE001 — 실패는 호출부가 판단한다
        warn(f"Supabase 유료 필드 조회 실패({type(exc).__name__})")
        return {}
    out = {}
    for row in rows if isinstance(rows, list) else []:
        if isinstance(row, dict) and row.get("date"):
            out[str(row["date"])] = row
    return out


def load_market_data(date_str=""):
    """작업용 전체 data — 공개 data.json 이면 유료 필드를 Supabase 에서 덧입힌다.

    반환 (data, ok). ok=False 면 호출부는 **파일을 쓰지 않는다** — 빈 서사로 덮어써
    관찰 5선·시나리오·섹터 종목을 잃는 것보다 이번 실행을 건너뛰는 편이 낫다.
    """
    data = []
    if DATA_PATH.exists():
        try:
            loaded = json.loads(DATA_PATH.read_text(encoding="utf-8"))
            if isinstance(loaded, list):
                data = loaded
        except Exception as exc:            # noqa: BLE001
            warn(f"기존 data.json 파싱 실패({type(exc).__name__}) — 새로 작성합니다.")
    if not data or not _is_public_file(data):
        return data, True                  # 아직 전체 사본(전환 전·로컬) — 그대로 쓴다

    # 메모리에서는 표시를 걷어낸다 — 새로 만든 항목과 비교(변경 없음 판정)가 어긋나지 않게.
    # 저장할 때 save_data_files → public_entry 가 다시 붙인다.
    for d in data:
        if isinstance(d, dict):
            d.pop(PUBLIC_MARK, None)

    dates = []
    for d in ([date_str] if date_str else []) + [x.get("date") for x in data[:2] if isinstance(x, dict)]:
        if d and str(d) not in dates:
            dates.append(str(d))
    slices = supabase_paid_slice(dates)
    need = str(date_str or (data[0].get("date") if isinstance(data[0], dict) else ""))
    if any(str(d.get("date")) == need for d in data if isinstance(d, dict)) and not slices.get(need):
        warn("공개 data.json 의 유료 필드를 Supabase에서 받지 못했습니다 — 이번 실행은 건너뜁니다(서사 보존)")
        return data, False
    filled = 0
    for d in data:
        if not isinstance(d, dict):
            continue
        row = slices.get(str(d.get("date")))
        if not isinstance(row, dict):
            continue
        for f in PAID_FIELDS:
            if f in row and row[f] is not None:
                d[f] = row[f]
        filled += 1
    if filled:
        log(f"  · 유료 필드 {filled}일치 Supabase에서 이어 받기")
    return data, True


def save_data_files(data, charts_base=None):
    """data.json + charts.json 을 함께 쓴다(내용이 바뀐 파일만).

    · data.json 은 GitHub Pages 가 그대로 내려보내는 **공개 파일**이다 — 무료 화면이 쓰는
      필드만 담고, 유료 6종의 내용(관찰 5선·시나리오·상세·섹터 종목·스레드)은 빼고 쓴다.
      전체 payload 는 supabase_sync 가 market_days 로 올린다(쿠폰 인증 RPC 의 원본).
    · 반환: (data_changed, charts_changed, data_text) — 텍스트는 공개본 기준.
    """
    charts_by_date = collect_charts(data, charts_base)
    text = serialize_data(public_view(data))
    previous = DATA_PATH.read_text(encoding="utf-8") if DATA_PATH.exists() else ""
    data_changed = text != previous
    charts_text = serialize_charts(charts_by_date)
    previous_charts = CHARTS_PATH.read_text(encoding="utf-8") if CHARTS_PATH.exists() else ""
    charts_changed = charts_text != previous_charts
    if data_changed:
        DATA_PATH.write_text(text, encoding="utf-8")
    if charts_changed:
        CHARTS_PATH.write_text(charts_text, encoding="utf-8")
        stage_charts_in_ci()
    return data_changed, charts_changed, text


# ---------------------------------------------------------------- 지표 계산
def ema(values, period):
    k = 2 / (period + 1)
    out = [values[0]]
    for v in values[1:]:
        out.append(v * k + out[-1] * (1 - k))
    return out


def rsi(closes, period=14):
    gains, losses = [], []
    for i in range(1, len(closes)):
        diff = closes[i] - closes[i - 1]
        gains.append(max(diff, 0))
        losses.append(max(-diff, 0))
    if len(gains) < period:
        return None
    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period
    for i in range(period, len(gains)):
        avg_gain = (avg_gain * (period - 1) + gains[i]) / period
        avg_loss = (avg_loss * (period - 1) + losses[i]) / period
    if avg_loss == 0:
        return 100.0
    return 100 - 100 / (1 + avg_gain / avg_loss)


def atr(rows, period=14):
    trs = []
    for i in range(1, len(rows)):
        trs.append(max(rows[i]["h"] - rows[i]["l"],
                       abs(rows[i]["h"] - rows[i - 1]["c"]),
                       abs(rows[i]["l"] - rows[i - 1]["c"])))
    if len(trs) < period:
        return None
    value = sum(trs[:period]) / period
    for tr in trs[period:]:
        value = (value * (period - 1) + tr) / period
    return value


def indicators(rows, today_str):
    """완료된 일봉만으로 지표 계산 (오늘 부분 봉 제외)."""
    hist = [r for r in rows if r["d"] != today_str]
    if len(hist) < 30:
        hist = rows[:-1] if len(rows) > 2 else rows
    closes = [r["c"] for r in hist]
    if len(closes) < 20:
        return None

    def ma(n):
        return sum(closes[-n:]) / n if len(closes) >= n else None

    ma5, ma20, ma60 = ma(5), ma(20), ma(60)
    sd = math.sqrt(sum((c - ma20) ** 2 for c in closes[-20:]) / 20) if ma20 else None
    bb_up = ma20 + 2 * sd if sd else None
    bb_lo = ma20 - 2 * sd if sd else None

    macd_line, macd_sig = None, None
    if len(closes) >= 35:
        e12, e26 = ema(closes, 12), ema(closes, 26)
        macd_series = [a - b for a, b in zip(e12, e26)]
        macd_line = macd_series[-1]
        macd_sig = ema(macd_series, 9)[-1]

    stoch = None
    if len(hist) >= 20:
        window = hist[-14:]
        hh = max(r["h"] for r in window)
        ll = min(r["l"] for r in window)
        if hh > ll:
            stoch = 100 * (hist[-1]["c"] - ll) / (hh - ll)

    return {
        "ma5": ma5,
        "ma20": ma20,
        "ma60": ma60,
        "bbUp": bb_up,
        "bbLo": bb_lo,
        "rsi": rsi(closes),
        "macd": macd_line,
        "macdSig": macd_sig,
        "stoch": stoch,
        "atr": atr(hist),
        "pct1m": (closes[-1] / closes[-21] - 1) * 100 if len(closes) > 21 else None,
        "hi60": max(r["h"] for r in hist[-60:]) if len(hist) >= 20 else None,
        "lo60": min(r["l"] for r in hist[-60:]) if len(hist) >= 20 else None,
        "prevDate": hist[-1]["d"],
        "prevClose": hist[-1]["c"],
        "closes": closes,
    }


def signal_rows(ind, price):
    """모달의 '지표 스냅샷' 8칸."""
    if not ind:
        return []
    rows = []
    for label, key, name in (("20일선", "ma20", "20일선"), ("60일선", "ma60", "60일선")):
        ma = ind.get(key)
        if ma:
            gap = (price / ma - 1) * 100 if price else 0
            side = "위" if gap >= 0 else "아래"
            rows.append({"k": label, "v": f"{comma(ma)}원 · {abs(gap):.1f}% {side}"})
    if ind.get("rsi") is not None:
        r = ind["rsi"]
        tone = "과매수권" if r >= 70 else ("과매도권" if r <= 30 else
                                          ("중립선 위" if r >= 50 else "중립선 아래"))
        rows.append({"k": "RSI(14)", "v": f"{r:.1f} · {tone}"})
    if ind.get("macd") is not None:
        rows.append({"k": "MACD", "v": f"{ind['macd']:,.0f} · 시그널 {ind['macdSig']:,.0f}"})
    if ind.get("bbUp") and ind.get("bbLo") and price:
        pb = (price - ind["bbLo"]) / (ind["bbUp"] - ind["bbLo"]) * 100
        zone = "밴드 상단 쪽" if pb >= 70 else ("밴드 하단 쪽" if pb <= 30 else "밴드 중간")
        rows.append({"k": "볼린저 %B", "v": f"{pb:.0f} · {zone}"})
    if ind.get("stoch") is not None:
        k = ind["stoch"]
        tone = "과열권" if k >= 80 else ("과매도권" if k <= 20 else "중립")
        rows.append({"k": "스토캐스틱", "v": f"%K {k:.1f} · {tone}"})
    if ind.get("atr") and price:
        rows.append({"k": "ATR 변동성", "v": f"일 {ind['atr'] / price * 100:.2f}%"})
    if ind.get("pct1m") is not None:
        rows.append({"k": "최근 1개월", "v": f"{ind['pct1m']:+.1f}%"})
    return rows


def technical_text(name, info, ind, quote):
    """새 종목용 기술적 분석 서사(지표·시세에서 기계적으로 생성)."""
    if not ind:
        return {}
    price = to_int(quote.get("price")) if quote else None
    day = quote.get("day") or {}
    # 상장한 지 얼마 안 된 종목은 60일선(때로는 20일선)이 없다 — None 로 나눠 5분 갱신이
    # 통째로 죽지 않게 있는 지표만 쓴다(2026-12-08 빅웨이브로보틱스 상장 49일).
    ma20, ma60 = ind.get("ma20"), ind.get("ma60")
    trend = ""
    if price:
        head = ""
        if ind.get("prevClose") and ind.get("prevDate"):
            head = (f"{comma(ind['prevClose'])}원({ind['prevDate'][4:6]}/{ind['prevDate'][6:]}) 종가 이후 "
                    f"오늘은 {comma(day.get('open'))}원 출발, {comma(day.get('high'))}원~{comma(day.get('low'))}원 "
                    f"범위에서 {comma(price)}원입니다. ")
        ma_bits = []
        if ma20:
            ma_bits.append(f"20일선 {comma(ma20)}원 대비 {(price / ma20 - 1) * 100:+.1f}%")
        if ma60:
            ma_bits.append(f"60일선 {comma(ma60)}원 대비 {(price / ma60 - 1) * 100:+.1f}%")
        trend = head + (", ".join(ma_bits) + " 위치입니다." if ma_bits else "")
    support = " · ".join(x for x in [
        f"{comma(day.get('low'))}원(오늘 저가)" if day.get("low") else "",
        f"{comma(ind.get('lo60'))}원(60일 최저)" if ind.get("lo60") else "",
        f"{comma(ind.get('ma20'))}원(20일선)" if ind.get("ma20") else "",
    ] if x)
    resistance = " · ".join(x for x in [
        f"{comma(day.get('high'))}원(오늘 고가)" if day.get("high") else "",
        f"{comma(ind.get('hi60'))}원(60일 최고)" if ind.get("hi60") else "",
        f"{comma(ind.get('ma60'))}원(60일선)" if ind.get("ma60") else "",
    ] if x)
    volume = (f"거래량 {comma(quote.get('volume'))}주, 거래대금 {quote.get('turnover') or '—'}. "
              f"시가 {comma(day.get('open'))}원 → 고가 {comma(day.get('high'))}원 → "
              f"저가 {comma(day.get('low'))}원 → 현재 {comma(price)}원." if price else "")
    checkpoint = "① " + " ② ".join(x for x in [
        f"{comma(day.get('low'))}원(오늘 저가) 유지 여부" if day.get("low") else "",
        f"{comma(ind.get('ma20'))}원(20일선) 회복 여부" if ind.get("ma20") else "",
        f"거래대금 {quote.get('turnover') or '—'} 흐름이 이어지는지" if quote else "",
    ] if x)
    return {
        "trend": trend,
        "support": support,
        "resistance": resistance,
        "volumeFlow": volume,
        "checkpoint": checkpoint,
        "signals": signal_rows(ind, price),
    }


# ---------------------------------------------------------------- 지수 → 대시보드
def market_state(kospi_chg):
    if kospi_chg is None:
        return "혼조"
    if kospi_chg >= 0.3:
        return "상승장"
    if kospi_chg <= -0.3:
        return "하락장"
    return "보합장"


def time_bucket(now: datetime):
    """(stamp 접미사, asOf 표현, 기본 세션)"""
    hm = now.strftime("%H:%M")
    minutes = now.hour * 60 + now.minute
    if minutes < 9 * 60:
        return hm, "장전", "pre"
    if minutes < 15 * 60 + 30:
        return hm, "장중", "krx"
    if minutes < 20 * 60:
        return hm, "장후", "aft"
    return hm, "마감", "aft"


def flow_caption(trend):
    if not trend:
        return ""
    parts_neg, parts_pos = [], []
    for name, value in (("외국인", trend.get("foreign")),
                        ("기관", trend.get("institution")),
                        ("개인", trend.get("individual"))):
        if value is None:
            continue
        (parts_pos if value > 0 else parts_neg).append(f"{name} {value:+,}억")
    if parts_neg and parts_pos:
        return " · ".join(parts_neg) + " vs " + " · ".join(parts_pos)
    return " · ".join(parts_neg + parts_pos)


def build_flows(trends):
    flows = []
    for market in ("코스피", "코스닥"):
        t = trends.get("KOSPI" if market == "코스피" else "KOSDAQ")
        if not t:
            continue
        rows = []
        for name, key in (("기관", "institution"), ("외국인", "foreign"), ("개인", "individual")):
            value = t.get(key)
            if value is None:
                continue
            rows.append({"name": name, "eok": value})
        if not rows:
            continue
        flows.append({"market": market, "caption": flow_caption(t), "rows": rows})
    return flows


def build_indices(kospi, kosdaq, trends):
    out = []
    for raw, market in ((kospi, "코스피"), (kosdaq, "코스닥")):
        if not raw:
            continue
        t = trends.get("KOSPI" if market == "코스피" else "KOSDAQ") or {}
        sub = []
        for name, key in (("기관", "institution"), ("외국인", "foreign"), ("개인", "individual")):
            value = t.get(key)
            if value is None:
                continue
            sub.append({"k": name, "v": eok_text(value), "cls": "up" if value > 0 else "down"})
        chg = raw.get("chg")
        if chg is None:
            note = ""
        elif chg > 0:
            note = f"장중 {chg:+.2f}% · 상승 흐름"
        else:
            note = f"장중 {chg:+.2f}% · {raw.get('low') or ''}원 저점"
        out.append({
            "name": market,
            "value": raw.get("value") or "",
            "chg": chg,
            "badge": raw.get("market"),
            "note": note,
            "sub": sub,
        })
    return out


# ---------------------------------------------------------------- 세션 카드
def build_rank_up(up_stocks, turned_at):
    items = []
    for s in up_stocks:
        name = s.get("stockName")
        if not name or s.get("stockEndType") != "stock" or is_etf(name):
            continue
        chg = to_float(s.get("fluctuationsRatio"))
        if chg is None:
            continue
        note = None
        price_state = (s.get("compareToPreviousPrice") or {}).get("text")
        if price_state == "상한":
            note = "상한가"
        elif price_state == "하한":
            note = "하한가"
        items.append({
            "name": name,
            "g": group_key(name),
            "chg": round(chg, 2),
            "tv": hangeul_turnover(s),
            "note": note,
        })
        if len(items) >= 12:
            break
    return {
        "kind": "count",
        "title": "상승률 상위",
        "tag": "확산",
        "caption": "종목 수로 보는 확산",
        "sub": f"상승률 상위 {len(items)}종목 · {turned_at} 기준",
        "items": items,
    }


def build_rank_value(value_stocks, turned_at):
    items = []
    for i, s in enumerate(value_stocks, start=1):
        name = s.get("stockName")
        chg = to_float(s.get("fluctuationsRatio"))
        eok = (to_int(s.get("accumulatedTradingValueRaw")) or 0) / 1e8
        item = {
            "name": name,
            "g": group_key(name),
            "chg": round(chg, 2) if chg is not None else None,
            "tv": hangeul_turnover(s),
            "eok": int(round(eok)),
        }
        state = (s.get("compareToPreviousPrice") or {}).get("text")
        if state == "상한":
            item["note"] = "상한가"
        if s.get("newlyListed"):
            item["note"] = "신규상장"
        items.append(item)
        if len(items) >= 13:
            break
    return {
        "kind": "value",
        "title": "거래대금 상위",
        "tag": "자금",
        "caption": "거래대금 비중으로 보는 자금",
        "sub": f"거래대금 상위 {len(items)}종목 · {turned_at} 기준",
        "items": items,
    }


def sector_card(medal, accent, industry, stocks, turned_at):
    picks = sorted(stocks, key=lambda s: to_int(s.get("accumulatedTradingValueRaw")) or 0,
                   reverse=True)[:4]
    rows = []
    for s in picks:
        chg = to_float(s.get("fluctuationsRatio"))
        rows.append({
            "name": s.get("stockName"),
            "ticker": s.get("itemCode"),
            "price": s.get("closePrice") or "",
            "chg": round(chg, 2) if chg is not None else None,
            "turnover": hangeul_turnover(s),
        })
    rate = industry["chg"]
    return {
        "medal": medal,
        "accent": accent,
        "name": short_industry(industry["name"]),
        "cmain": f"{rate:+.2f}%",
        "csub": f"{industry['rise']}종목 상승",
        "issue": f"<b>{short_industry(industry['name'])} {rate:+.2f}%</b> — 상승 업종 상위, "
                 f"{industry['total']}종목 중 {industry['rise']}종목 상승",
        "stocks": rows,
        "foot": f"종목 시세 {turned_at} · 업종 등락 {turned_at} 기준",
    }


def build_sessions(now, kospi, kosdaq, trends, industries, up_stocks, value_stocks,
                   industry_stocks, turned_at):
    stamp_hm, phase, default_session = time_bucket(now)
    k_chg = (kospi or {}).get("chg")
    q_chg = (kosdaq or {}).get("chg")
    k_trend = trends.get("KOSPI") or {}
    q_trend = trends.get("KOSDAQ") or {}

    # --- 장전 ---
    pre_cards = [{
        "medal": "🥇",
        "accent": "violet",
        "name": "오늘의 출발",
        "cmain": f"코스피 {(kospi or {}).get('value') or '—'}",
        "csub": f"{pct_text(k_chg)} 현재",
        "issue": (f"코스피는 시가 {(kospi or {}).get('open') or '—'}로 출발해 "
                  f"현재 {(kospi or {}).get('value') or '—'} ({pct_text(k_chg)})입니다."),
        "stats": [
            {"k": "시가", "v": (kospi or {}).get("open") or "—"},
            {"k": "고가", "v": (kospi or {}).get("high") or "—"},
            {"k": "저가", "v": (kospi or {}).get("low") or "—"},
        ],
        "foot": f"네이버 금융 실시간 · {turned_at}",
    }, {
        "medal": "🥈",
        "accent": "indigo",
        "name": "수급 스냅샷",
        "cmain": f"외국인 {eok_text(k_trend.get('foreign'))}",
        "csub": "코스피 누적",
        "issue": (f"코스피는 외국인 {eok_text(k_trend.get('foreign'))} · "
                  f"기관 {eok_text(k_trend.get('institution'))} · "
                  f"개인 {eok_text(k_trend.get('individual'))}입니다."),
        "notes": [
            f"코스피 거래대금 {turnover_text((kospi or {}).get('turnover_eok'))} · "
            f"코스닥 {turnover_text((kosdaq or {}).get('turnover_eok'))}",
            f"코스닥 외국인 {eok_text(q_trend.get('foreign'))} · 기관 {eok_text(q_trend.get('institution'))} · "
            f"개인 {eok_text(q_trend.get('individual'))}",
            f"코스피 {pct_text(k_chg)} · 코스닥 {pct_text(q_chg)}",
        ],
        "foot": f"{turned_at} 누적 기준",
    }]
    pre = {
        "key": "pre",
        "tab": "장전 이슈",
        "code": "PRE",
        "name": "장전",
        "window": "08:00~08:50",
        "mode": "summary",
        "strip": f"{turned_at} 기준 · 코스피 {pct_text(k_chg)} · 코스닥 {pct_text(q_chg)} · NXT 프리마켓 08:00~08:50",
        "cards": pre_cards,
        "note": "프리마켓 수급은 NXT 체결분 기준이며, 정규장 수급과는 별도로 집계됩니다.",
    }

    # --- 정규장 ---
    cards = []
    accents = ("rose", "amber")
    medals = ("🥇", "🥈")
    for industry in (industries or [])[:2]:
        stocks = industry_stocks.get(industry["no"]) or []
        if stocks:
            cards.append(sector_card(medals[len(cards)], accents[len(cards)], industry, stocks, turned_at))
    if not cards:
        # 업종 데이터를 못 받았을 때: 거래대금 상위 종목으로 대체 카드
        picks = value_stocks[:4]
        if picks:
            cards.append({
                "medal": "🥇",
                "accent": "rose",
                "name": "거래대금 주도",
                "cmain": hangeul_turnover(picks[0]),
                "csub": "거래대금 1위",
                "issue": f"<b>{picks[0].get('stockName')}</b>가 거래대금 1위입니다. 업종 데이터를 받지 못해 종목 기준으로 대체했습니다.",
                "stocks": [{
                    "name": s.get("stockName"),
                    "price": s.get("closePrice") or "",
                    "chg": to_float(s.get("fluctuationsRatio")),
                    "turnover": hangeul_turnover(s),
                } for s in picks],
                "foot": f"종목 시세 {turned_at} 기준",
            })
    krx = {
        "key": "krx",
        "tab": "정규장 · 수급",
        "code": "정규장",
        "name": "정규장",
        "window": "09:00~15:30",
        "mode": "full",
        "strip": (f"{turned_at} 기준 · 코스피 {pct_text(k_chg)} · 코스닥 {pct_text(q_chg)} · "
                  f"거래대금 상위 {len(value_stocks[:13])}종목"),
        "cards": cards,
        "up": build_rank_up(up_stocks, turned_at),
        "value": build_rank_value(value_stocks, turned_at),
    }

    # --- 애프터장 ---
    aft = {
        "key": "aft",
        "tab": "애프터장 · 테마",
        "code": "AFT",
        "name": "애프터장",
        "window": "15:40~20:00",
        "mode": "summary",
        "noCta": True,
        "strip": f"{turned_at} 기준 · 정규장 15:30 마감 · NXT 애프터마켓 15:40~20:00",
        "cards": [{
            "medal": "🌙",
            "accent": "violet",
            "name": "애프터장 시간표",
            "cmain": "15:40~20:00",
            "csub": "NXT 애프터마켓",
            "issue": ("정규장은 15:30 마감하고, <b>NXT 애프터마켓은 15:40~20:00</b>에 이어집니다. "
                      "애프터장 체결분은 다음 정규장 시가에 영향을 줄 수 있습니다."),
            "stats": [
                {"k": "정규장", "v": "09:00~15:30"},
                {"k": "애프터", "v": "15:40~20:00"},
                {"k": "NXT 정규", "v": "09:00:30~15:20"},
            ],
            "foot": "한국거래소·넥스트레이드 거래시간",
        }, {
            "medal": "📊",
            "accent": "indigo",
            "name": "정규장 마감 스냅샷",
            "cmain": f"코스피 {pct_text(k_chg)}",
            "csub": f"코스닥 {pct_text(q_chg)}",
            "issue": (f"정규장 기준 코스피 {(kospi or {}).get('value') or '—'} ({pct_text(k_chg)}), "
                      f"코스닥 {(kosdaq or {}).get('value') or '—'} ({pct_text(q_chg)})입니다."),
            "notes": [
                f"코스피 고가 {(kospi or {}).get('high') or '—'} · 저가 {(kospi or {}).get('low') or '—'}",
                f"거래대금 코스피 {turnover_text((kospi or {}).get('turnover_eok'))} · "
                f"코스닥 {turnover_text((kosdaq or {}).get('turnover_eok'))}",
                f"투자자별(코스피) 외국인 {eok_text(k_trend.get('foreign'))} · "
                f"기관 {eok_text(k_trend.get('institution'))} · 개인 {eok_text(k_trend.get('individual'))}",
            ],
            "foot": f"{turned_at} 자동 갱신 기준",
        }],
        "note": "애프터장(NXT) 세부 테마별 수급은 정규장 마감 후 다음 갱신에서 채워집니다.",
    }

    return [pre, krx, aft], default_session


# ---------------------------------------------------------------- 관찰 5선
def build_watch_item(rank, info, quote, ind, why):
    return {
        "rank": rank,
        "name": info.get("name") or quote.get("name"),
        "ticker": info.get("code"),
        "market": quote.get("market") or "",
        "sector": GROUP_LABEL.get(group_key(info.get("name") or ""), "기타"),
        "price": comma(quote.get("price")),
        "turnover": info.get("turnover") or quote.get("turnover") or "—",
        "turnoverRank": quote.get("turnoverRank") or "",
        "marketCap": quote.get("marketCap"),
        "turnoverPct": quote.get("turnoverPct"),
        "chg": quote.get("chg"),
        "prevClose": comma(quote.get("prevClose") or info.get("prevClose")),
        "day": {
            "open": quote.get("day", {}).get("open") or info.get("open"),
            "high": quote.get("day", {}).get("high") or info.get("high"),
            "low": quote.get("day", {}).get("low") or info.get("low"),
            "close": quote.get("day", {}).get("close") or quote.get("price"),
        },
        "why": why,
        "technical": technical_text(info.get("name"), info, ind, quote),
    }


# ---------------------------------------------- 관찰 5선 급변 감지(로그 전용)
# 2026-12-02: 30분 피클 점검을 접고 5분 크론이 '관찰 5선 수급 이탈'을 대신 본다.
#   · data.json 스키마는 건드리지 않는다 — 경고 로그만 남기고, 교체 판단은 리포트 때 사람이 한다.
#   · 비교 기준은 같은 날 data.json 에 저장된 직전 갱신값(등락률)과 전일 종가다.
WATCH_DROP_MIN_PP = 4.0        # 직전 갱신 대비 -4%p 이상 밀리면 급락
WATCH_FALL_MIN_PCT = -4.0      # 전일 종가 대비 -4% 아래면 급락
WATCH_HIGH_DROP_PCT = -4.0     # 당일 고점 대비 -4% 아래로 밀리면 윗꼬리 급락


def watch_alerts(watchlist, prev_watchlist=None):
    """관찰 5선 급변 줄 목록 — 직전 갱신·전일 종가·당일 고점과 비교한다.

    · 2026-12-03: 당일 고점 대비 -4% 이상 밀린 경우(윗꼬리 급락)를 추가했다.
      등락률이 아직 플러스여도 고점에서 4% 넘게 빠지면 장중 매물이 나온 자리라 같이 알린다.
      시세(w.day)·현재가가 둘 다 있을 때만 계산하며, 없는 날(장전)은 이 줄을 만들지 않는다.
    """
    prev_chg = {}
    for w in prev_watchlist or []:
        if isinstance(w, dict) and w.get("name"):
            prev_chg[w["name"]] = to_float(w.get("chg"))
    lines = []
    for w in watchlist or []:
        if not isinstance(w, dict):
            continue
        name = w.get("name")
        chg = to_float(w.get("chg"))
        if not name or chg is None:
            continue
        base = prev_chg.get(name)
        if base is not None:
            moved = chg - base
            if moved <= -WATCH_DROP_MIN_PP:
                lines.append(f"{name} {base:+.2f}% → {chg:+.2f}% "
                             f"({moved:+.1f}%p · 직전 갱신 대비 급락)")
                continue
            if base >= 0 > chg:
                lines.append(f"{name} {base:+.2f}% → {chg:+.2f}% (플러스→마이너스 전환)")
                continue
        if chg <= WATCH_FALL_MIN_PCT:
            lines.append(f"{name} {chg:+.2f}% (전일 종가 대비)")
            continue
        # 윗꼬리 급락 — 당일 고점에서 -4% 이상 밀림 (등락률과 별개로 한 번 더 본다)
        day = w.get("day") or {}
        high = to_float(day.get("high"))
        price = to_float(w.get("price"))
        if high and price and high > 0:
            draw = (price / high - 1) * 100
            if draw <= WATCH_HIGH_DROP_PCT:
                lines.append(f"{name} {int(round(price)):,}원 — 당일 고점 {int(round(high)):,}원 "
                             f"대비 {draw:+.1f}% (윗꼬리 급락)")
    return lines


# ---------------------------------------------------------------- 🛡️ KRX 시장경보 (v1.50)
# · 초보자용 표기: 단계(투자주의 → 경고예고 → 투자경고 → 투자위험 · 단기과열)와
#   "다음 단계는 무엇인지"를 화면이 쉬운 말로 풀어 쓴다(문장은 index.html).
# · **투자경고**는 지정 전일 종가 대비 2일간 +40%면 1일 매매거래정지라, 그 기준가를
#   원 단위로 계산해 함께 싣는다(금액이 메인 · 남은 %는 화면이 현재가로 계산).
# · 지정 전일 종가는 **확정 종가**만 쓴다 — 전일 항목의 allStocks(마감 시세)나 관찰 5선
#   시세에서 그 종목의 종가를 찾고, 없으면 금액을 만들지 않는다(추정 금지).
# · 수집원 두 갈래: ① 리포트가 넣어 둔 krxAlerts(사람 확인값 — 이어 받는다)
#                  ② data.json 문구(featuredStocks·watchlist·investorNews)의 단계 낱말
KRX_STAGES = ("투자주의", "경고예고", "투자경고", "투자위험", "단기과열")
# 같은 종목에 두 낱말이 겹치면 더 센 단계를 쓴다(투자위험 > 투자경고 > 경고예고 > 단기과열 > 투자주의)
KRX_STAGE_RANK = {"투자위험": 5, "투자경고": 4, "경고예고": 3, "단기과열": 2, "투자주의": 1}
KRX_WARN_RATIO = 1.40       # 투자경고 → 지정 전일 종가 대비 2일간 +40% = 1일 매매거래정지


def krx_stage_of(*texts):
    """문구들에서 KRX 시장경보 단계 낱말을 고른다 — 없으면 None.

    · '투자경고'가 '투자주의'보다 세다. '경고예고'는 투자경고 **전** 단계다.
    · 낱말이 붙어 있는 '투자주의환기'(DART 공시)는 시장경보 단계가 아니므로 뺀다.
    """
    best = None
    for t in texts:
        s = str(t or "")
        if not s:
            continue
        s = s.replace("투자주의환기", " ")
        for stage in KRX_STAGES:
            if stage in s and (best is None or KRX_STAGE_RANK[stage] > KRX_STAGE_RANK[best]):
                best = stage
    return best


def price_tick(price) -> int:
    """KRX 호가단위 — 기준가를 원 단위로 딱 떨어뜨릴 때 쓴다."""
    p = abs(float(price or 0))
    if p < 2000:
        return 1
    if p < 5000:
        return 5
    if p < 20000:
        return 10
    if p < 50000:
        return 50
    if p < 200000:
        return 100
    if p < 500000:
        return 500
    return 1000


def krx_stop_price(base_close):
    """지정 전일 종가 → 투자경고 거래정지 기준가(원). 호가단위로 반올림."""
    if not base_close or base_close <= 0:
        return None
    raw = float(base_close) * KRX_WARN_RATIO
    tick = price_tick(raw)
    return int(round(raw / tick) * tick)


def _prev_close_map(prev_entry):
    """전일 확정 종가 색인 — {코드: 종가, 이름: 종가}. allStocks 마감 시세 + 관찰 5선만."""
    out = {}
    if not isinstance(prev_entry, dict):
        return out
    for r in prev_entry.get("allStocks") or []:
        if isinstance(r, list) and len(r) >= 4 and r[0] and r[3]:
            try:
                out[str(r[0])] = int(float(r[3]))
                if r[1]:
                    out.setdefault(str(r[1]), int(float(r[3])))
            except (TypeError, ValueError):
                continue
    for w in prev_entry.get("watchlist") or []:
        if not isinstance(w, dict):
            continue
        px = to_int(w.get("krxClose")) or to_int(w.get("price"))
        if px:
            if w.get("ticker"):
                out.setdefault(str(w["ticker"]), px)
            if w.get("name"):
                out.setdefault(str(w["name"]), px)
    return out


def build_krx_alerts(entry, old_entry, prev_entry, now):
    """data.json `krxAlerts` — 종목별 단계 · 지정일 · 지정 전일 종가 · 거래정지 기준가(원).

    · 이어 받기: 오늘 항목(old_entry)에 이미 있던 값 → 어제 항목(prev_entry)의 값 순서.
      지정일 기준 종가는 하루만 있으면 되므로, 5분 크론이 몇 번 돌아도 값이 흔들리지 않는다.
    · 새로 붙이기: featuredStocks·watchlist·investorNews 문구에 단계 낱말이 있는 종목.
      지정 전일 종가는 전일 allStocks 종가에서만 가져온다 — 없으면 baseClose·stopPrice 를 비운다.
    """
    prev_close = _prev_close_map(prev_entry)
    items = {}

    def key_of(code, name):
        return str(code or name or "").strip()

    def carry(src):
        blk = (src or {}).get("krxAlerts")
        for it in (blk or {}).get("items") or []:
            if not isinstance(it, dict) or not (it.get("name") or it.get("code")):
                continue
            k = key_of(it.get("code"), it.get("name"))
            if k and k not in items:
                items[k] = dict(it)
                items[k].pop("remainPct", None)      # 남은 %는 화면이 현재가로 계산한다

    carry(old_entry)
    carry(prev_entry)

    def touch(code, name, stage, source):
        if not name:
            return
        k = key_of(code, name)
        cur = items.get(k) or {}
        if KRX_STAGE_RANK.get(stage, 0) >= KRX_STAGE_RANK.get(cur.get("stage"), 0):
            if not cur.get("stage"):
                cur["since"] = now.strftime("%Y-%m-%d")      # 오늘 처음 본 단계 — 지정일로 적는다
            cur["stage"] = stage
        cur.setdefault("name", name)
        if code and not cur.get("code"):
            cur["code"] = str(code)
        cur.setdefault("source", source)
        if cur.get("baseClose") is None:
            base = prev_close.get(str(code)) if code else None
            base = base or prev_close.get(str(name))
            if base:
                cur["baseClose"] = int(base)
                cur["baseDate"] = str((prev_entry or {}).get("date") or "")
        items[k] = cur

    for f in entry.get("featuredStocks") or []:
        if isinstance(f, dict):
            st = krx_stage_of(f.get("badge"), f.get("reason"), f.get("theme"))
            if st:
                touch(f.get("code"), f.get("name"), st, "특징주")
    for w in entry.get("watchlist") or []:
        if isinstance(w, dict):
            tech = (w.get("technical") or {}).get("checkpoint")
            st = krx_stage_of(w.get("badge"), w.get("why"), tech)
            if st:
                touch(w.get("ticker"), w.get("name"), st, "관찰 5선")
    news = (entry.get("investorNews") or {}).get("stocks") or {}
    for code, v in news.items():
        if not isinstance(v, dict):
            continue
        st = krx_stage_of(" ".join(v.get("keywords") or []))
        if st:
            touch(code, v.get("name"), st, "종목 뉴스")

    out_items = []
    for it in items.values():
        if not it.get("stage"):
            continue
        base = it.get("baseClose")
        if it["stage"] == "투자경고" and base:
            it["stopPrice"] = krx_stop_price(base)
            it["stopPct"] = 40.0
        out_items.append(it)
    if not out_items:
        return None
    out_items.sort(key=lambda x: (-KRX_STAGE_RANK.get(x.get("stage"), 0), str(x.get("name") or "")))
    #   · asOf 는 **날짜만** — 분 단위를 넣으면 시세가 그대로인 5분에도 data.json 이 바뀌어
    #     야간·장전에 쓸데없는 커밋이 쌓인다(변경 없음 판정이 흔들린다).
    return {"asOf": now.strftime("%Y-%m-%d"), "items": out_items}


# ---------------------------------------------------------------- 🕒 주도테마 타임라인 (v1.50)
# · 5분 크론이 장중(09:00~15:35)에 주도 섹터 점유율을 **10분 간격**으로 한 줄씩 남긴다.
#   화면(심플·상세)은 그 줄들을 시간 칩으로 되감아 오전→오후 자금 이동을 한눈에 보여 준다.
# · 섹터 묶음·점유율은 sectorDominance 실측값 그대로 — 새로 계산하는 숫자는 없다.
TL_STEP_MIN = 10         # 스냅샷 간격(분)
TL_MAX_STEPS = 42        # 09:00~15:30 을 10분 간격으로 ≈ 39줄
TL_TOP = 4               # 한 시점에 남길 섹터 수(1~4위)
TL_FROM_MIN = 9 * 60     # 장 시작 09:00 — 그 전에는 오늘 타임라인을 만들지 않는다
TL_TO_MIN = 15 * 60 + 35  # 종가 단일가 종료 15:35 — 그 뒤에는 더 쌓지 않는다


def sector_timeline_step(entry, now):
    """지금 이 순간의 한 줄 — 주도 섹터 1~4위 점유율."""
    dom = entry.get("sectorDominance") or {}
    sectors = [s for s in (dom.get("sectors") or []) if isinstance(s, dict) and s.get("name")]
    if not sectors:
        return None
    top = [{"name": s.get("name"), "share": s.get("share"), "chg": s.get("chg")}
           for s in sectors[:TL_TOP]]
    return {"hm": now.strftime("%H:%M"), "asOf": str(dom.get("asOf") or ""),
            "top": top, "lead": top[0]["name"], "leadShare": top[0]["share"]}


def accumulate_sector_timeline(entry, old_entry, now):
    """오늘 타임라인에 이번 실행의 한 줄을 더한다(장중 밖·변화 없음이면 그대로).

    · 장 시작 전(09:00 미만)·마감 뒤(15:35 초과)에는 줄을 더하지 않는다 — 남은 줄만 이어 쓴다
    · 직전 줄과 1위 섹터·점유율이 같고 10분이 안 됐으면 건너뛴다(같은 그림을 쌓지 않는다)
    """
    old_blk = (old_entry or {}).get("sectorTimeline")
    rows = list((old_blk or {}).get("items") or []) if isinstance(old_blk, dict) else []
    rows = [r for r in rows if isinstance(r, dict) and r.get("hm")]

    mins = now.hour * 60 + now.minute
    if not (TL_FROM_MIN <= mins <= TL_TO_MIN):
        return (old_blk if rows else None)

    step = sector_timeline_step(entry, now)
    if not step:
        return (old_blk if rows else None)
    last = rows[-1] if rows else None
    if last:
        try:
            last_min = int(str(last.get("hm"))[:2]) * 60 + int(str(last.get("hm"))[3:5])
        except (TypeError, ValueError):
            last_min = None
        #   · 5분 크론이므로 **10분이 안 됐으면 무조건 건너뛴다** — 변화만 보고 쌓으면
        #     09:00~15:30 이 78줄이 되어 상한(42)에 걸려 오전 장이 잘려 나간다.
        if last_min is not None and (mins - last_min) < TL_STEP_MIN:
            return {"date": (old_blk or {}).get("date"), "items": rows}
    rows.append(step)
    rows = rows[-TL_MAX_STEPS:]
    return {"date": now.strftime("%Y-%m-%d"), "items": rows}


# ---------------------------------------------------------------- 📊 키움 세부 수급 (관찰 5선 · [0198])
# · kiwoom_flow · kiwoom_hot_rank 는 고정 IP 서버(scripts/kiwoom_sync.py)가 5분마다 쌓는 표다.
#   여기서는 **마지막 한 벌**만 service_role 키로 읽어, 화면 배지에 필요한 숫자만 data.json 에 싣는다.
# · 금액 단위는 키움 원본 그대로 백만원 — 화면이 억원(÷100)으로 바꿔 적는다.
FLOW_ATTRS = ("frgn", "orgn", "invtrt", "penfnd", "samo", "fnnc")


def _sb_rows(query):
    """PostgREST GET — 실패·키 없음은 빈 목록(이번 실행은 배지 없이 계속)."""
    url, key = supabase_config()
    if not key:
        return []
    try:
        raw = _supabase_call(url + "/rest/v1/" + query, key)
        rows = json.loads(raw or "[]")
        return rows if isinstance(rows, list) else []
    except Exception as exc:                      # noqa: BLE001 — 배지는 없어도 시세 갱신은 계속
        log(f"  · 키움 수급 읽기 실패({type(exc).__name__}) — 이번 실행은 배지 없이 갑니다")
        return []


def fetch_kiwoom_flow():
    """kiwoom_flow 마지막 스냅샷 → {코드: {name, dt, frgn, orgn, invtrt, penfnd, samo, fnnc}}."""
    rows = _sb_rows("kiwoom_flow?select=trade_date,payload&order=as_of.desc&limit=1")
    if not rows:
        return {}
    payload = (rows[0] or {}).get("payload") or {}
    out = {}
    for s in payload.get("stocks") or []:
        if not isinstance(s, dict) or not s.get("code"):
            continue
        today = s.get("today") or {}
        row = {k: today.get(k) for k in FLOW_ATTRS}
        if all(v is None for v in row.values()):
            continue
        row["name"] = s.get("name")
        row["dt"] = today.get("dt") or ""
        out[str(s["code"])] = row
    return out


def flow_badges(flow) -> list:
    """수급 배지 낱말 — 투신·연기금·기관·외인 순매수만(음수는 배지 없음)."""
    if not isinstance(flow, dict):
        return []
    out = []
    if (flow.get("invtrt") or 0) > 0:
        out.append("투신+")
    if (flow.get("penfnd") or 0) > 0:
        out.append("연기금+")
    if (flow.get("orgn") or 0) > 0:
        out.append("기관+")
    if (flow.get("frgn") or 0) > 0:
        out.append("외인+")
    return out


def attach_watch_flow(watchlist, flows):
    """관찰 5선 카드에 키움 세부 수급 배지용 숫자를 붙인다(없는 종목은 그대로)."""
    if not flows:
        return 0
    n = 0
    for w in watchlist or []:
        if not isinstance(w, dict):
            continue
        code = str(w.get("ticker") or "")
        f = flows.get(code)
        if not f:
            continue
        w["flow"] = {k: f.get(k) for k in FLOW_ATTRS}
        w["flowDt"] = f.get("dt") or ""
        badges = flow_badges(f)
        if badges:
            w["flowBadges"] = badges
            n += 1
    return n


def build_hot_flow(flows):
    """[0198] 실시간 인기 1~20위 ∩ 키움 세부 수급 — 교차 배지용 {코드: 수급}.

    · 조회 순위는 kiwoom_hot_rank 마지막 한 벌(공개 카드와 같은 값).
    · 순위에 오른 종목 중 키움 수급이 수집된 것만 싣는다(수집 대상은 5분 크론이 정한다).
    """
    rows = _sb_rows("kiwoom_hot_rank?select=trade_date,tm,payload&order=as_of.desc&limit=1")
    if not rows or not flows:
        return None
    row = rows[0] or {}
    payload = row.get("payload") or {}
    items = {}
    for it in (payload.get("items") or [])[:20]:
        code = str((it or {}).get("code") or "")
        f = flows.get(code)
        if not code or not f:
            continue
        items[code] = {k: f.get(k) for k in FLOW_ATTRS}
    if not items:
        return None
    return {"dt": str(row.get("trade_date") or payload.get("dt") or ""),
            "tm": str(row.get("tm") or payload.get("tm") or ""),
            "items": items}


# ---------------------------------------------------------------- 수급 순환
ROT_WINDOW = 40          # 순환 후보 판정에 쓰는 거래대금 상위 범위
ROT_MAX_STOCKS = 3       # 섹터 카드에 보여줄 종목 수
ROT_RANK_MAP = 60        # 실시간 숫자 갱신용 거래대금 순위 맵 크기


def _ranked_values(value_stocks):
    """거래대금 순위를 붙인 종목 행 — rank는 전체 거래대금 순위(1부터)."""
    rows = []
    for i, s in enumerate(value_stocks, start=1):
        name = s.get("stockName")
        if not name or is_etf(name):
            continue
        rows.append({
            "rank": i,
            "name": name,
            "g": group_key(name),
            "chg": to_float(s.get("fluctuationsRatio")),
            "eok": int(round((to_int(s.get("accumulatedTradingValueRaw")) or 0) / 1e8)),
            "tv": hangeul_turnover(s),
        })
    return rows


def _avg_chg(rows):
    vals = [r["chg"] for r in rows if r["chg"] is not None]
    return sum(vals) / len(vals) if vals else 0.0


def _rot_stocks(rows):
    return [{
        "name": r["name"],
        "chg": round(r["chg"], 2) if r["chg"] is not None else None,
        "tv": r["tv"],
        "rank": r["rank"],
    } for r in rows[:ROT_MAX_STOCKS]]


def _rotation_macro(kospi, kosdaq, trends, industries):
    """'큰 판의 배경' — 지수·수급·업종 실데이터만으로 한 상자를 만든다.

    뉴욕·달러처럼 이 스크립트가 받아오지 않는 값은 넣지 않는다(확인된 값만).
    """
    facts = []
    k = kospi or {}
    q = kosdaq or {}
    if k.get("value") or q.get("value"):
        facts.append({
            "k": "지수",
            "v": (f"코스피 {k.get('value') or '—'} ({pct_text(k.get('chg'))}) · "
                  f"코스닥 {q.get('value') or '—'} ({pct_text(q.get('chg'))})"),
        })
    k_trend = (trends or {}).get("KOSPI") or {}
    q_trend = (trends or {}).get("KOSDAQ") or {}
    if k_trend:
        line = (f"코스피 외국인 {eok_text(k_trend.get('foreign'))} · "
                f"기관 {eok_text(k_trend.get('institution'))} · "
                f"개인 {eok_text(k_trend.get('individual'))}")
        if q_trend.get("foreign") is not None:
            line += f" / 코스닥 외국인 {eok_text(q_trend.get('foreign'))}"
        facts.append({"k": "수급", "v": line})
    if industries:
        best = industries[0]
        losers = [i for i in industries if i["chg"] < 0]
        worst = min(losers, key=lambda x: x["chg"]) if losers else None
        facts.append({
            "k": "업종",
            "v": (f"상승 1위 {INDUSTRY_SHORT.get(best['name'], best['name'])} {best['chg']:+.2f}%"
                  + (f" · 하위 {INDUSTRY_SHORT.get(worst['name'], worst['name'])} {worst['chg']:+.2f}%"
                     if worst else "")),
        })
    if not facts:
        return None
    title = (f"{INDUSTRY_SHORT.get(industries[0]['name'], industries[0]['name'])}로 쏠린 자금 — "
             "지수와 따로 움직이는 하루"
             if industries else "지수·수급으로 보는 오늘의 배경")
    return {"label": "큰 판의 배경", "title": title, "facts": facts}


def _rotation_risk(kospi, kosdaq, trends, sessions=None):
    """'체크 변수' — 시간표와 수급 리스크를 오늘 데이터로 채운다."""
    items = []
    k = kospi or {}
    k_trend = (trends or {}).get("KOSPI") or {}
    if k.get("low"):
        items.append(f"코스피 오늘 저가 {k.get('low')} 지지 여부 — 이탈하면 다음 지지선 확인")
    if k_trend.get("foreign") is not None:
        items.append(f"외국인 코스피 {eok_text(k_trend.get('foreign'))} 순매도가 줄어드는지")
    krx = next((s for s in sessions or [] if s.get("key") == "krx"), None)
    aft = next((s for s in sessions or [] if s.get("key") == "aft"), None)
    if krx and krx.get("window"):
        tail = f" → 애프터마켓 {aft['window']}" if aft and aft.get("window") else ""
        items.append(f"정규장 {krx['window']} 마감{tail}까지 수급이 유지되는지")
    else:
        items.append("정규장 마감 후 NXT 애프터마켓까지 수급이 이어지는지")
    return {"label": "체크 변수", "title": "시간표와 수급 리스크", "items": items}


def build_rotation(value_stocks, kospi=None, kosdaq=None, trends=None,
                   industries=None, sessions=None):
    """거래대금 상위권에서 2종목 이상이 함께 오간 섹터로 수급 순환(A→B·C)을 만든다.

    · macro     = 큰 판의 배경(지수·수급·업종 실데이터)
    · A         = 오늘 가장 많은 자금이 몰린 섹터(거래대금 합계 1위)
    · B·C       = 상위 ROT_WINDOW위 안에 2종목 이상이 있는 다른 섹터, 평균 등락 높은 순
    · riskCheck = 시간표·수급 리스크
    · 확인되지 않은 재료·수치는 쓰지 않는다(거래대금·등락률만).
    """
    rows = [r for r in _ranked_values(value_stocks) if r["rank"] <= ROT_WINDOW]
    groups: dict[str, list] = {}
    for r in rows:
        groups.setdefault(r["g"], []).append(r)
    named = {g: rs for g, rs in groups.items() if g != "etc" and len(rs) >= 2}
    if len(named) < 2:
        return None
    order = sorted(named.items(), key=lambda kv: sum(x["eok"] for x in kv[1]), reverse=True)
    a_key, a_rows = order[0]
    alts = sorted(((_avg_chg(rs), g, rs) for g, rs in order[1:]), key=lambda x: x[0], reverse=True)

    a_total = sum(x["eok"] for x in a_rows)
    a_avg = _avg_chg(a_rows)
    if a_avg >= 0:
        a_trigger = (f"섹터 평균 {a_avg:+.2f}%가 플러스로 유지되는지가 1차 기준입니다. "
                     "대표 종목이 상승분을 반납하면 수급이 다음 섹터로 옮겨갑니다.")
    else:
        a_trigger = (f"섹터 평균이 이미 {a_avg:+.2f}%로 밀렸습니다. 대표 종목이 전일 종가를 "
                     "회복하지 못하면 자금이 B·C 쪽으로 옮겨가는 흐름이 이어집니다.")
    rot = {
        "title": "수급 순환 시나리오",
        "tagline": "큰 판 → A → B·C",
        "a": {
            "label": "A",
            "sector": GROUP_LABEL.get(a_key, a_key),
            "meta": (f"상위 {ROT_WINDOW}위 안 {len(a_rows)}종목 · 합계 {a_total:,}억 · "
                     f"평균 {a_avg:+.2f}%"),
            "stocks": _rot_stocks(a_rows),
            "why": (f"거래대금 상위 {ROT_WINDOW}위 가운데 {a_total:,}억이 이 섹터에서 오갔습니다. "
                    + ", ".join(f"{x['name']} {x['tv']}" for x in a_rows[:3])
                    + " 순으로 자금이 집중됐습니다."),
            "triggerLabel": "이탈 신호",
            "trigger": a_trigger,
        },
        "candidates": [],
        "note": (f"거래대금 상위 {ROT_WINDOW}위 안에서 2종목 이상이 함께 오간 섹터만 후보로 골랐습니다."),
    }
    for label, (avg, g, rs) in zip(("B", "C"), alts[:2]):
        total = sum(x["eok"] for x in rs)
        rot["candidates"].append({
            "label": label,
            "sector": GROUP_LABEL.get(g, g),
            "meta": f"상위 {ROT_WINDOW}위 안 {len(rs)}종목 · 합계 {total:,}억 · 평균 {avg:+.2f}%",
            "stocks": _rot_stocks(rs),
            "reason": (f"{GROUP_LABEL.get(g, g)} {len(rs)}종목이 거래대금 상위 {ROT_WINDOW}위에 함께 올랐고 "
                       f"평균 {avg:+.2f}%입니다("
                       + ", ".join(f"{x['name']} {x['chg']:+.2f}%" for x in rs[:3] if x["chg"] is not None)
                       + ")."),
            "trigger": ("섹터 평균 등락이 플러스로 유지될 때 후보로 봅니다." if avg >= 0
                        else "낙폭과대 반등 후보 — 대표 종목이 전일 종가를 회복할 때 유효합니다."),
        })
    macro = _rotation_macro(kospi, kosdaq, trends, industries)
    if macro:
        rot["macro"] = macro
    risk = _rotation_risk(kospi, kosdaq, trends, sessions)
    if risk:
        rot["riskCheck"] = risk
    return rot


def _refresh_rotation(rot, ranks):
    """수급 순환 시나리오의 서사는 두고 종목 숫자(현재가 등락·거래대금·순위)만 갱신한다.

    · 통째로 복제한 뒤 stocks 의 숫자만 바꾸므로 macro·riskCheck·title·tagline·note 는
      손대지 않고 그대로 보존된다(아래에서 한 번 더 명시적으로 보장).
    """
    clone = json.loads(json.dumps(rot, ensure_ascii=False))
    for key in ("title", "tagline", "macro", "riskCheck", "note"):
        if key in rot and key not in clone:
            clone[key] = json.loads(json.dumps(rot[key], ensure_ascii=False))
    blocks = [clone.get("a") or {}] + [c for c in clone.get("candidates") or [] if isinstance(c, dict)]
    for block in blocks:
        for st in block.get("stocks") or []:
            live = ranks.get(st.get("name"))
            if not live:
                continue
            if live.get("chg") is not None:
                st["chg"] = live["chg"]
            if live.get("tv"):
                st["tv"] = live["tv"]
            if live.get("rank"):
                st["rank"] = live["rank"]
    return clone


# ---------------------------------------------------------------- 문맥(context)
def build_context(now, kospi, kosdaq, trends, industries, value_stocks, prev_entry,
                  sessions=None):
    k_chg = (kospi or {}).get("chg")
    q_chg = (kosdaq or {}).get("chg")
    k_trend = trends.get("KOSPI") or {}
    top = industries[0] if industries else None
    losers = [i for i in industries if i["chg"] < 0]
    worst = min(losers, key=lambda x: x["chg"]) if losers else None
    leaders = value_stocks[:3]

    headline = (f"코스피 <em>{pct_text(k_chg)}</em> · 코스닥 <em>{pct_text(q_chg)}</em> — "
                + (f"자금은 <em>{top['name']}</em>에 몰렸습니다." if top and top["chg"] > 0
                   else "업종 전반이 약세입니다.") if k_chg is not None else "실시간 시세를 불러오지 못했습니다.")

    reasons = []
    reasons.append({
        "title": f"지수 — 코스피 {(kospi or {}).get('value') or '—'} ({pct_text(k_chg)}), "
                 f"코스닥 {(kosdaq or {}).get('value') or '—'} ({pct_text(q_chg)})",
        "body": (f"코스피는 시가 {(kospi or {}).get('open') or '—'}로 출발, "
                 f"고가 {(kospi or {}).get('high') or '—'} · 저가 {(kospi or {}).get('low') or '—'} 범위에서 "
                 f"현재 {(kospi or {}).get('value') or '—'}입니다. "
                 f"코스피는 외국인 {eok_text(k_trend.get('foreign'))}, 기관 {eok_text(k_trend.get('institution'))}, "
                 f"개인 {eok_text(k_trend.get('individual'))} 순매수 구조입니다."),
    })
    if top:
        reasons.append({
            "title": f"{top['name']} {top['chg']:+.2f}% — 상승 업종 1위"
                     + (f", {worst['name']} {worst['chg']:+.2f}%는 하위" if worst else ""),
            "body": (f"{top['total']}종목 중 {top['rise']}종목이 올랐습니다. "
                     + (f"반대로 {worst['name']}은 {worst['chg']:+.2f}%로 "
                        f"{worst['total']}종목 중 {worst['fall']}종목이 내렸습니다. " if worst else "")
                     + "업종 등락은 지수보다 테마 자금 흐름을 먼저 보여줍니다."),
        })
    if leaders:
        names = ", ".join(f"{s.get('stockName')} {hangeul_turnover(s)}" for s in leaders)
        reasons.append({
            "title": "거래대금 집중 — " + ", ".join(s.get("stockName") or "" for s in leaders),
            "body": (f"거래대금 상위는 {names} 순입니다. "
                     f"코스피 거래대금은 {turnover_text((kospi or {}).get('turnover_eok'))}, "
                     f"코스닥은 {turnover_text((kosdaq or {}).get('turnover_eok'))}입니다."),
        })

    ctx = {
        "kicker": "오늘 달라진 이유",
        "headline": headline,
        "reasons": reasons,
    }

    if prev_entry:
        p_idx = {i.get("name"): i for i in prev_entry.get("indices") or []}
        p_k, p_q = p_idx.get("코스피"), p_idx.get("코스닥")
        paras = []
        if p_k:
            paras.append(f"코스피는 {p_k.get('value')} ({pct_text(p_k.get('chg'))})로 마감했습니다."
                         + (f" 코스닥은 {p_q.get('value')} ({pct_text(p_q.get('chg'))})." if p_q else ""))
        p_flow = (prev_entry.get("flows") or [{}])[0]
        if p_flow.get("caption"):
            paras.append(f"직전 거래일 수급은 {p_flow.get('caption')}였습니다.")
        ctx["prev"] = {
            "tag": prev_entry.get("shortLabel") or prev_entry.get("date"),
            "title": prev_entry.get("label") or "직전 거래일",
            "paras": paras or [prev_entry.get("label") or ""],
        }

    checkpoints = []
    if kospi:
        checkpoints.append(f"코스피 오늘 저가 {(kospi or {}).get('low') or '—'} 지지 여부 — 이탈 시 다음 지지선 확인")
        checkpoints.append(f"외국인 {eok_text(k_trend.get('foreign'))} · 기관 {eok_text(k_trend.get('institution'))} "
                           f"매매가 순매수로 돌아서는지")
    if top:
        checkpoints.append(f"{top['name']} {top['chg']:+.2f}% 흐름이 오후까지 이어지는지(차익실현 여부)")
    if leaders:
        checkpoints.append(f"거래대금 1위 {leaders[0].get('stockName')} "
                           f"({hangeul_turnover(leaders[0])})의 가격 흐름")
    krx_s = next((s for s in sessions or [] if s.get("key") == "krx"), None)
    aft_s = next((s for s in sessions or [] if s.get("key") == "aft"), None)
    if krx_s and aft_s and krx_s.get("window") and aft_s.get("window"):
        checkpoints.append(f"정규장 {krx_s['window']} 마감 후 NXT 애프터마켓({aft_s['window']}) 수급")
    else:
        checkpoints.append("정규장 15:30 마감 후 NXT 애프터마켓(15:40~20:00) 수급")
    ctx["next"] = {"tag": "체크포인트", "title": "오늘 남은 시간", "items": checkpoints}
    rotation = build_rotation(value_stocks, kospi, kosdaq, trends, industries, sessions)
    if rotation:
        ctx["rotation"] = rotation
    return ctx


def build_stages(now, date_str, default_session):
    hm = now.strftime("%H:%M")
    minutes = now.hour * 60 + now.minute
    stages = [{
        "time": hm,
        "name": "실시간 자동 갱신",
        "status": "done",
        "statusShort": "완료",
        "statusText": f"{date_str} {hm} 자동 갱신",
    }]
    if minutes < 15 * 60 + 30:
        stages.append({"time": "15:30", "name": "정규장 마감", "status": "waiting",
                       "statusShort": "대기", "statusText": "정규장 15:30 마감"})
    else:
        stages.append({"time": "15:30", "name": "정규장 마감", "status": "done",
                       "statusShort": "완료", "statusText": "정규장 15:30 마감"})
    stages.append({"time": "20:05", "name": "NXT 마감 요약", "status": "scheduled",
                   "statusShort": "예정", "statusText": f"{date_str} 20:05 자동 갱신"})
    return stages


# ---------------------------------------------------------------- 항목 조립
DEFAULT_DISCLAIMER = ("본 대시보드는 당일 거래대금·수급·재료 기반 객관적 관찰 정리이며, "
                      "특정 종목 매수·투자 추천이 아닙니다.")


def build_new_entry(now, kospi, kosdaq, trends, industries, industry_stocks,
                    up_stocks, value_stocks, watch_quotes, prev_entry):
    date_str = now.strftime("%Y-%m-%d")
    stamp_hm, phase, default_session = time_bucket(now)
    k_chg = (kospi or {}).get("chg")
    sessions, default_session = build_sessions(
        now, kospi, kosdaq, trends, industries, up_stocks, value_stocks,
        industry_stocks, stamp_hm)

    prev_date = None
    for q in watch_quotes.values():
        if q.get("prevDate"):
            prev_date = q["prevDate"]
            break
    if prev_date:
        indicator_basis = f"{prev_date[:4]}-{prev_date[4:6]}-{prev_date[6:]} 종가"
    else:
        indicator_basis = "직전 거래일 종가"

    weekday = "월화수목금토일"[now.weekday()]
    label = f"{date_str} ({weekday})"

    watchlist = []
    for i, q in enumerate(list(watch_quotes.values())[:5], start=1):
        chg = q.get("chg")
        why = (f"거래대금 {q.get('turnover')}으로 {q.get('turnoverRank') or '상위'}"
               f" — 오늘 가장 많은 자금이 오간 종목입니다. 현재 {q.get('price') and comma(q['price'])}원 "
               f"({pct_text(chg)}).")
        watchlist.append(build_watch_item(i, {"name": q.get("name"), "code": q.get("code")}, q,
                                          q.get("ind"), why))

    return {
        "date": date_str,
        "updatedAt": now.isoformat(timespec="seconds"),
        "defaultSession": default_session,
        "label": label,
        "shortLabel": now.strftime("%m/%d"),
        "asOf": f"{date_str} {stamp_hm} {phase} 기준",
        "stamp": f"{stamp_hm} {phase}",
        "marketState": market_state(k_chg),
        "priceBasis": f"{stamp_hm} {phase} 시세 기준",
        "indicatorBasis": indicator_basis,
        "rangeLabels": {"title": f"당일 {stamp_hm}까지 범위", "close": "현재가"},
        "axis": ["08:00", "15:30", "20:00"],
        "indices": build_indices(kospi, kosdaq, trends),
        "flows": build_flows(trends),
        "sessions": sessions,
        "context": build_context(now, kospi, kosdaq, trends, industries, value_stocks,
                                 prev_entry, sessions),
        "_value_ranks": {r["name"]: r for r in _ranked_values(value_stocks)[:ROT_RANK_MAP]},
        "articles": [],
        "stages": build_stages(now, date_str, default_session),
        "watchlist": watchlist,
        "disclaimer": DEFAULT_DISCLAIMER,
    }


def written_after_close(entry):
    """그 항목이 정규장 마감(15:30) 뒤에 쓰였는지 — updatedAt 의 시각으로 본다.

    · 정규장이 끝난 뒤의 자동 갱신(15:3x~ · 20:xx NXT 마감)은 애프터 시세를 싣는다. 그때
      관찰 5선의 정규장 시·고·저·종가(day)와 정규장 종가(krxClose/krxChg)까지 덮으면
      12/2 대원전선처럼 정규장 상한가 11,020원(+29.95%)이 애프터 10,820원(+27.59%)으로
      바뀐 채 남는다(2026-12-03 제보 · 2026-12-06 수정).
    · 장전(06~08시)·장중에 쓰인 항목은 아직 확정 전이므로 False — 새 값을 쓴다.
    """
    if not isinstance(entry, dict):
        return False
    gen = entry.get("updatedAt")
    if not gen:
        return False
    try:
        at = datetime.fromisoformat(str(gen))
    except ValueError:
        return False
    if at.tzinfo is None:
        at = at.replace(tzinfo=KST)
    at = at.astimezone(KST)
    return at.hour * 60 + at.minute >= PM_END_MIN


def merge_entry(new, old):
    """기존 날짜 항목의 서사는 보존하고 숫자만 새 값으로."""
    out = {k: v for k, v in new.items() if not k.startswith("_")}
    if not old:
        return out
    #   · 2026-12-11 v1.57 — allow-list 를 뒤집어 **기본 보존**으로 바꿨다. 예전에는 여기 적힌
    #     키만 되살려서, 새 서사 필드(stages 등)가 생길 때마다 5분 크론이 조용히 지웠다.
    #     이제 new 가 만들지 않은 키는 old 에서 그대로 살린다(화면을 다시 짜는 키만 아래 NEVER).
    NEVER_RESTORE = {"charts", PUBLIC_MARK, "updatedAt", "date", "defaultSession"}
    for key, value in old.items():
        if key in NEVER_RESTORE or key in out or str(key).startswith("_"):
            continue
        out[key] = value
    #   · new 도 만드는 키지만 서사는 사람이 쓴 것이 정답인 것 — 예전 목록 그대로 old 를 쓴다
    #     (label·shortLabel 은 리포트 제목, context·stages·threads 는 세션 서사, 일정·특징주·유동성은
    #      [리포트 업데이트]가 채우는 글이다. 5분 크론은 숫자만 바꾸고 글은 건드리지 않는다.)
    for key in ("label", "shortLabel", "context", "articles", "disclaimer", "rangeLabels",
                "axis", "stages", "issue", "threads", "preMarket", "usMarket",
                "overnightThemes", "liquidityNote", "featuredStocks", "featuredAsOf",
                "watchlistAsOf", "tomorrowEvents", "todayEvents", "marketEvents"):
        if key in old:
            out[key] = old[key]

    # defaultSession 은 보존하지 않는다 — 실행 시각의 세션(09:00 전 pre, 09:00~15:29 krx,
    # 15:30 이후 aft)으로 자동 전환되어야, 장이 열린 뒤에도 이전 세션 탭에 멈춰 있지 않는다.
    # (과거 날짜를 볼 때는 index.html 이 그 날짜에 저장된 defaultSession 을 그대로 연다.)
    if new.get("defaultSession"):
        out["defaultSession"] = new["defaultSession"]
    elif old.get("defaultSession"):
        out["defaultSession"] = old["defaultSession"]

    # 애프터장 마감 서사(수동·에이전트 병합, mode="full")는 스크립트가 만들 수 없으므로
    # 이미 들어 있으면 자동 갱신이 덮어쓰지 않도록 그대로 유지한다.
    old_aft = next((s for s in (old.get("sessions") or [])
                    if isinstance(s, dict) and s.get("key") == "aft"), None)
    if isinstance(old_aft, dict) and old_aft.get("mode") == "full":
        merged = []
        for s in (out.get("sessions") or []):
            merged.append(old_aft if (isinstance(s, dict) and s.get("key") == "aft") else s)
        if merged:
            out["sessions"] = merged
        for key in ("asOf", "stamp", "priceBasis"):
            if old.get(key):
                out[key] = old[key]
        # 관찰 5선의 정규장 시·고·저·종가(day)·정규장 종가(krxClose/krxChg)는
        # 애프터장 마감 뒤 자동 갱신에서 NXT 값으로 덮이므로 사람이 확인한 값을 유지한다.
        keep = {w.get("name"): w for w in (old.get("watchlist") or []) if isinstance(w, dict)}
        for w in (out.get("watchlist") or []):
            src = keep.get(w.get("name"))
            if not src:
                continue
            for f in ("day", "krxClose", "krxChg"):
                if src.get(f) is not None:
                    w[f] = src[f]

    # 정규장 마감 뒤에 쓰인 항목은 애프터 갱신이 와도 정규장 확정값을 지킨다.
    #   · 위 블록은 애프터 결산(mode="full")이 이미 들어온 경우에만 돌아서, 20:50 자동 갱신이
    #     먼저 돌면 15:40 정규장 종가가 NXT 값으로 덮였다(12/2 관찰 5선 종가 문제).
    #   · 지키는 것은 확정된 정규장 값(day·krxClose·krxChg)뿐 — 가격(price)·등락률(chg)은
    #     애프터 시세로 두고 priceBasis 가 기준을 말한다.
    if written_after_close(old):
        #   · 같은 확정값이 하나 더 있다 — 주도 섹터 점유율(sectorDominance)과 거래대금·회전율(turnover).
        #     화면·문구는 "점유율은 정규장 마감 집계"라고 말하는데, 20:50 갱신이 +2%↑ 종목 유니버스를
        #     애프터 시세로 다시 세면 정규장 1위 섹터가 뒤집힌다(12/2 반도체 56% → 전력기기 25.4%).
        #     sectorDominance 안의 turnover(시총 대비 회전율)도 이 블록째로 지킨다(2026-12-06 v1.34).
        for f in ("sectorDominance", "turnover"):
            if old.get(f) is not None:
                out[f] = old[f]
        closed_keep = {w.get("name"): w for w in (old.get("watchlist") or [])
                       if isinstance(w, dict)}
        for w in (out.get("watchlist") or []):
            src = closed_keep.get(w.get("name"))
            if not src:
                continue
            for f in ("day", "krxClose", "krxChg"):
                if src.get(f) is not None:
                    w[f] = src[f]

    # 수급 순환 시나리오: 기존 서사는 그대로 두고 종목 숫자만 실시간 값으로
    old_ctx = old.get("context")
    if isinstance(old_ctx, dict) and isinstance(old_ctx.get("rotation"), dict):
        ranks = new.get("_value_ranks") or {}
        if ranks:
            ctx = dict(old_ctx)
            ctx["rotation"] = _refresh_rotation(old_ctx["rotation"], ranks)
            out["context"] = ctx

    stamp_hm = (re.match(r"(\d{1,2}:\d{2})", str(new.get("stamp") or "")) or [None, None])[1]
    krx_window = next((s.get("window") for s in (old.get("sessions") or [])
                       if isinstance(s, dict) and s.get("key") == "krx"), None) \
        or next((s.get("window") for s in (new.get("sessions") or [])
                 if isinstance(s, dict) and s.get("key") == "krx"), None)
    krx_closed = closed_at(krx_window, stamp_hm)
    if isinstance(out.get("rangeLabels"), dict) and stamp_hm:
        labels = dict(out["rangeLabels"])
        if krx_closed:
            # 정규장이 끝난 뒤에는 실행 시각(20:27)이 아니라 정규장 구간을 쓴다
            labels["title"] = f"당일 정규장({krx_window}) 범위"
            labels["close"] = "종가"
        elif labels.get("title") and "~" not in str(labels["title"]):
            # '정규장(10:00~16:30)'처럼 고정된 구간은 실행 시각으로 바꾸지 않는다
            labels["title"] = _retime(labels["title"], stamp_hm)
        out["rangeLabels"] = labels

    # 지수: 이름으로 값만 갱신, 기존에만 있는 지수(수능일 시간표 등)는 유지
    new_names = {ix.get("name") for ix in new.get("indices", [])}
    merged = []
    old_by_name = {ix.get("name"): ix for ix in old.get("indices") or []}
    for ix in new.get("indices", []):
        prev = old_by_name.get(ix.get("name"))
        if not prev:
            merged.append(ix)
            continue
        m = dict(prev)
        m["value"] = ix["value"]
        m["chg"] = ix["chg"]
        if ix.get("sub"):
            m["sub"] = ix["sub"]
        if not m.get("note"):
            m["note"] = ix.get("note", "")
        merged.append(m)
    for ix in old.get("indices") or []:
        if ix.get("name") not in new_names:
            merged.append(ix)
    out["indices"] = merged

    # 세션: 카드 서사 유지, 순위표·기준시각·수급만 갱신
    old_sessions = {s.get("key"): s for s in old.get("sessions") or []}
    sessions = []
    for s in new.get("sessions", []):
        prev = old_sessions.get(s.get("key"))
        if not prev:
            sessions.append(s)
            continue
        m = dict(prev)
        # 상단 이슈 배너(session.issue)는 사람이 쓴 서사다 — 자동 갱신은 숫자만 바꾸고
        # issue 는 건드리지 않는다(dict(prev) 복사로 유지되지만 의도를 명시해 둔다).
        if prev.get("issue"):
            m["issue"] = prev["issue"]
        # 이미 마감된 세션(정규장 마감 후·애프터장 마감 후)은 실행 시각이 아니라
        # 세션 마감 시각으로 표기를 고정한다 — '20:27 종가' 같은 표기를 막는다.
        frozen = closed_at(m.get("window") or s.get("window"), stamp_hm)
        # 정규장 세션만 기준시각·순위표를 실시간으로 교체 (장전·애프터장 서사는 유지)
        if s.get("key") == "krx":
            for key in ("strip", "up", "value"):
                if s.get(key):
                    m[key] = _freeze_block(s[key], frozen) if frozen else s[key]
        elif not m.get("up") and s.get("up"):
            m["up"] = s["up"]
            m["value"] = s.get("value")
        cards = []
        for card in m.get("cards") or []:
            card = dict(card)
            metric = (new.get("_industry_metric") or {}).get(_card_key(card.get("name")))
            # 거래대금(조·억)·'자금' 카드는 업종 등락률(+2.61%)로 덮지 않는다
            if metric and not _is_turnover_card(card):
                card["cmain"] = f"{metric['chg']:+.2f}%"
                card["metric_chg"] = metric["chg"]
                # 스크립트가 만든 업종 카드 문구('N종목 상승')만 갱신한다 —
                # 마감 리포트가 쓴 '17종목 5,709억 · 점유율 28.8%' 같은 서사는 건드리지 않는다.
                if re.match(r"^\d+\s*종목\s*상승$", str(card.get("csub") or "")):
                    card["csub"] = f"{metric['rise']}종목 상승"
            if card.get("stocks"):
                # 애프터장은 20:00 마감 뒤 네이버가 'NXT 애프터 집계'가 아닌 다른 기준
                # (정규장 일별 합계)로 값을 돌려줘 검증된 NXT 거래대금(예: SK하이닉스 1.17조)이
                # 3.0조로 덮인다. 마감된 애프터 카드는 거래대금을 건드리지 않는다.
                keep_turnover = frozen is not None and s.get("key") == "aft"
                updated = []
                for stock in card["stocks"]:
                    live = (new.get("_prices", {}).get(str(stock.get("ticker")))
                            if stock.get("ticker") else None) \
                        or new.get("_prices", {}).get(stock.get("name"))
                    if live:
                        stock = dict(stock)
                        stock["price"] = live.get("price_text") or stock.get("price")
                        if live.get("chg") is not None:
                            stock["chg"] = live["chg"]
                        if live.get("turnover") and not keep_turnover:
                            stock["turnover"] = live["turnover"]
                    updated.append(stock)
                card["stocks"] = updated
            if card.get("metric_chg") is not None:
                if card.get("foot"):
                    card["foot"] = re.sub(r"(업종\s*)[+-]?\d+\.\d+%",
                                          lambda m: f"{m.group(1)}{card['metric_chg']:+.2f}%",
                                          card["foot"])
                card.pop("metric_chg", None)
            if stamp_hm and card.get("foot") and s.get("key") != "pre":
                # 장전 카드의 foot 에는 '18:00~06:00 야간 세션' 같은 **거래 시간**이 적혀 있다 —
                # 실행 시각으로 덮으면 '08:50~08:50'처럼 없던 시간이 된다(2026-12-07).
                # 장전 세션 카드는 전일·야간 기록이라 실행 시각으로 다시 찍지 않는다.
                card["foot"] = (_freeze_text(card["foot"], frozen) if frozen
                                else _retime(card["foot"], stamp_hm))
            cards.append(card)
        if cards:
            m["cards"] = cards
        sessions.append(m)
    out["sessions"] = sessions

    # 관찰 5선: 가격·지표 갱신, 선정 이유·섹터 서사 유지
    live_watch = {w.get("ticker"): w for w in new.get("watchlist") or []}
    merged_watch = []
    for item in old.get("watchlist") or []:
        fresh = live_watch.get(item.get("ticker"))
        if not fresh:
            merged_watch.append(item)
            continue
        m = dict(item)
        for key in ("price", "chg", "prevClose", "day", "turnover", "rank",
                    "marketCap", "turnoverPct"):
            if fresh.get(key) not in (None, "", "—"):
                m[key] = fresh[key]
        tech = dict(item.get("technical") or {})
        if fresh.get("technical"):
            tech["signals"] = fresh["technical"].get("signals") or tech.get("signals", [])
            for key in ("trend", "support", "resistance", "checkpoint"):
                if not tech.get(key):
                    tech[key] = fresh["technical"].get(key, "")
            # 거래량·캔들 흐름만은 순수 수치 요약이라 실시간 값으로 매번 교체
            if fresh["technical"].get("volumeFlow"):
                tech["volumeFlow"] = fresh["technical"]["volumeFlow"]
        m["technical"] = tech
        merged_watch.append(m)
    # 기존 목록에 없던 신규 종목은 뒤에 붙임
    used = {w.get("ticker") for w in merged_watch}
    for w in new.get("watchlist") or []:
        if w.get("ticker") not in used:
            merged_watch.append(w)
    out["watchlist"] = merged_watch[:5]
    return out


# ---------------------------------------------------------------- 메인
DYNAMIC_KEYS = ("updatedAt", "stamp", "asOf", "priceBasis", "rangeLabels")


def _without_dynamic(entry):
    """시각 표기만 다른지 비교하기 위한 사본."""
    clone = json.loads(json.dumps(entry, ensure_ascii=False))
    for key in DYNAMIC_KEYS:
        clone.pop(key, None)
    return clone


def charts_only(argv):
    """--charts-only — data.json 은 그대로 두고 일봉(charts)만 다시 만든다."""
    now = datetime.now(KST)
    data, full_ok = load_market_data()
    if not full_ok:
        log("  · 유료 필드를 Supabase에서 되받지 못했습니다 — 이번 작업은 건너뜁니다.")
        return 1
    if not isinstance(data, list) or not data:
        log("  · data.json 이 없거나 형식이 아닙니다.")
        return 1
    entry = data[0]
    codes = [row[0] for row in (entry.get("allStocks") or []) if row]
    if not codes:
        log("  · allStocks 가 없어 차트를 만들 수 없습니다.")
        return 1
    charts_base = load_charts_cache()
    cached = entry.get("charts") or charts_base.get(str(entry.get("date")))
    charts, _ = build_charts(codes, cached, now)
    if not charts:
        log("  · 차트 생성 실패 — data.json 그대로 둡니다.")
        return 1
    charts_base[str(entry.get("date"))] = charts
    data_changed, charts_changed, text = save_data_files(data, charts_base)
    if not data_changed and not charts_changed:
        log("  · 변경 없음 — data.json 그대로 둡니다.")
        return 0
    log(f"  · charts 갱신: {charts['asOf']} · {len(charts['stocks'])}종목 · "
        f"data.json {len(text.encode()) / 1024:.1f}KB · "
        f"charts.json {CHARTS_PATH.stat().st_size / 1024:.1f}KB · 경고 {len(WARNINGS)}건")
    return 0


def scan_only(argv):
    """--scan-only [--date YYYY-MM-DD] [--close-basis] — 조건식×수급 스캔과 차트 반응만 다시 만든다.

    · data.json 의 다른 필드(서사·마감 시각·closingPattern 등)는 절대 건드리지 않는다
      — 쓰기 전에 스캔 필드만 빼고 비교해 다르면 중단한다
    · 대상 항목은 --date(없으면 가장 최근 날짜)이고, 거래대금은 그 항목의 allStocks
    · --close-basis: 현재가·등락률을 일봉 정규장 종가로 바꿔 계산 — 애프터 마감 뒤
      재스캔에서 NXT 값이 섞이지 않게 한다(12/10 확정 종가 재스캔)
    """
    now = datetime.now(KST)
    set_value_floor(now)                  # --scan-only 도 실행 시각의 하한을 쓴다
    target = ""
    close_basis = False
    for i, arg in enumerate(argv):
        if arg.startswith("--date="):
            target = arg.split("=", 1)[1].strip()
        elif arg == "--date" and i + 1 < len(argv):
            target = argv[i + 1].strip()
        elif arg == "--close-basis":
            close_basis = True
    data, full_ok = load_market_data()
    if not full_ok:
        log("  · 유료 필드를 Supabase에서 되받지 못했습니다 — 이번 작업은 건너뜁니다.")
        return 1
    if not isinstance(data, list) or not data:
        log("  · data.json 이 없거나 형식이 아닙니다.")
        return 1
    entry = next((d for d in data if str(d.get("date")) == target), None) if target else data[0]
    if entry is None:
        log(f"  · data.json 에 {target} 항목이 없습니다.")
        return 1
    rows = entry.get("allStocks") or []
    if not rows:
        log(f"  · {entry.get('date')} 항목에 allStocks 가 없어 거래대금을 확인할 수 없습니다.")
        return 1
    codes = [str(r[0]) for r in rows if r]
    extra = set()                     # 모달용 반응은 관찰 5선·카드 종목만(용량 관리)
    for w in entry.get("watchlist") or []:
        if w.get("ticker"):
            extra.add(str(w["ticker"]))
    for sess in entry.get("sessions") or []:
        for card in sess.get("cards") or []:
            for st in card.get("stocks") or []:
                if st.get("ticker"):
                    extra.add(str(st["ticker"]))
    log(f"[scan_only] {entry.get('date')} · 일봉 {len(codes)}종목 조회 중…")
    series = {}
    with ThreadPoolExecutor(max_workers=10) as pool:
        futures = {code: pool.submit(fetch_chart, code, SCAN_FETCH) for code in codes}
        for code, future in futures.items():
            bars = future.result() or []
            if len(bars) >= 116:
                series[code] = bars[-CHARTS_DAYS:]
    deep_series = deep_signal_series(edge_candidate_codes(rows, extra))
    log(f"  · 52주·매물대용 250거래일 일봉 {len(deep_series)}종목")
    result = build_condition_scan(series, rows, extra, now, deep_series=deep_series,
                                 index_chg=index_change_map(entry),
                                 investor=(entry.get("investorStreak") or {}).get("stocks"),
                                 dominance=entry.get("sectorDominance"),
                                 captured_at=carried_capture_times(entry),
                                 sector_history=recent_sector_history([entry] + data, entry.get("date")),
                                 index_series=((load_charts_cache().get(str(entry.get("date"))) or {}).get("index")),
                                 flows=entry.get("flows"),
                                 date_str=str(entry.get("date") or ""),
                                 close_basis=close_basis,
                                 events=event_items(entry))
    if not result or not result["meta"].get("asOf"):
        log("  · 일봉을 받지 못해 스캔을 만들지 않았습니다 — data.json 그대로 둡니다.")
        return 1

    # 다른 필드가 한 글자라도 바뀌면 쓰지 않는다(서사·마감 시각·closingPattern 보존)
    # · 스캔 저장분(scannersEncrypted)은 매번 새 salt 로 암호화되므로 비교에서 뺀다
    def without_scan(obj):
        clone = json.loads(json.dumps(obj, ensure_ascii=False))
        for key in SCAN_KEYS + (SCAN_ENC_KEY,):
            clone.pop(key, None)
        return json.dumps(clone, ensure_ascii=False, sort_keys=True)

    before = without_scan(entry)
    if not apply_scan(entry, result):
        log("  · 스캔을 암호화해 저장하지 못했습니다 — data.json 그대로 둡니다.")
        return 1
    if without_scan(entry) != before:
        log("  · 스캔 외 필드가 바뀌었습니다 — 쓰기를 중단합니다.")
        return 1
    scrub_scan_plaintext(data)
    data_changed, charts_changed, text = save_data_files(data, load_charts_cache())
    if not data_changed and not charts_changed:
        log("  · 변경 없음 — data.json 그대로 둡니다.")
        return 0
    meta = result["meta"]
    log(f"  · 스캔 갱신: {meta['basis']} · {meta['scanned']}종목 계산 · "
        f"조건식 {len(result['scanners'])}개 · {len(text.encode()) / 1024:.1f}KB")
    for scanner in result["scanners"]:
        log(f"    [{scanner['name']}] {scanner['basis']} · {len(scanner['hits'])}종목 포착 "
            f"(거래대금 {scanner['minValue']}억+ · {scanner['formula']})")
        for hit in scanner["hits"]:
            if hit.get("score") is not None:
                log(f"      {hit['name']}({hit['code']}) {hit['score']}점/100 · {hit['valueText']} · "
                    f"D+1 {hit.get('winRate')} · 평균 {hit.get('avgD1')} · {hit.get('scoreDetail')}")
            else:
                log(f"      {hit['name']}({hit['code']}) {hit['valueText']} · 이격 {hit['gap']}% · {hit['summary']}")
        log(f"      모달용 차트 반응 {len(scanner['reactions'])}종목")
    if WARNINGS:
        log(f"    경고 {len(WARNINGS)}건")
    return 0


def leader_backfill_result(entry, now):
    """과거 날짜 한 건의 `주도섹터 대장주` 결과 — 그날 sectorDominance 만으로 다시 센다.

    · 화면 카드와 같은 종목 목록·같은 순서(거래대금 내림차순)라 섹터 내 1~3위가 그대로 맞는다
    · 그날의 네이버 실시간 검색 순위는 남아 있지 않으므로 naverSearchRank 는 비운다
    · 일봉(차트 구조·과거 반응)은 그날 시점 일봉이 없어 계산하지 않는다 — 성적표가 쓰는
      종목·포착가·날짜만 정확하면 되고, 없는 값을 지어내지 않는다
    """
    defn = next((d for d in SCANNER_DEFS if d.get("id") == LEADER_ID), None)
    if not defn:
        return None
    dominance = entry.get("sectorDominance") or {}
    ranks = leader_rank_map(dominance)
    date = str(entry.get("date") or "")
    ymd = date.replace("-", "")
    hits = []
    for code, lead in ranks.items():
        value_eok = lead.get("valueEok")
        value_eok = float(value_eok) if value_eok is not None else None
        chg = lead.get("chg")
        sector, rank = lead.get("sector") or "", lead.get("rank")
        bits = [f"{sector} {rank}위"]
        if value_eok is not None:
            bits.append(f"거래대금 {_large_eok(value_eok)}")
        if chg is not None:
            bits.append(f"당일 {chg:+.2f}%")
        if not (value_eok is not None and value_eok >= LEADER_MIN_VALUE
                and chg is not None and chg >= LEADER_MIN_CHG):
            continue
        reason = " · ".join(bits)
        hits.append({
            "code": code, "name": lead.get("name") or code,
            "market": lead.get("market") or "",
            "price": lead.get("price"),
            "chg": chg,
            "value_eok": round(value_eok, 1),
            "valueText": turnover_text(value_eok),
            "gap": None,
            "conditions": {"A": True, "B": True, "C": True, "D": True},
            "passed": True,
            "pattern": [], "patternText": "", "backtest": None,
            "summary": reason, "line2": reason, "reason": reason,
            "sector": sector, "sectorRank": rank, "naverSearchRank": None,
        })
    hits.sort(key=lambda h: -(h.get("value_eok") or 0))
    result = scanner_meta(defn)
    result.update({
        "asOf": ymd,
        "basis": f"{date} 종가" if len(ymd) == 8 else "",
        "updatedAt": str(entry.get("updatedAt") or now.isoformat(timespec="seconds")),
        "scanned": len(ranks),
        "passed": len(hits), "passedTotal": len(hits),
        "hits": hits[:LEADER_TOP], "reactions": {},
        "limit": LEADER_TOP,
        "backfilled": True,
    })
    return result


def backfill_leader(argv):
    """과거 날짜 항목에 6번째 조건식 `주도섹터 대장주`를 1회 채워 넣는다.

    · 그날 항목에 이미 들어 있으면 건드리지 않는다(여러 번 돌려도 안전)
    · 스캔은 암호문으로만 저장 — 기존 payload 에 항목 하나를 더해 같은 키로 다시 암호화한다
    · 스캔 암호문 말고 다른 필드가 한 글자라도 바뀌면 쓰기를 중단한다
    """
    now = datetime.now(KST)
    password = scanner_key()
    if not password:
        log("  · 잠금 키가 없어 과거 날짜를 채우지 않습니다.")
        return 1
    data, full_ok = load_market_data()
    if not full_ok:
        log("  · 유료 필드를 Supabase에서 되받지 못했습니다 — 이번 작업은 건너뜁니다.")
        return 1
    if not isinstance(data, list) or not data:
        log("  · data.json 이 없거나 형식이 아닙니다.")
        return 1

    def rest(entry):
        return json.dumps({k: v for k, v in entry.items() if k != SCAN_ENC_KEY},
                          ensure_ascii=False, sort_keys=True)

    before = {id(e): rest(e) for e in data}
    filled, skipped = [], []
    for entry in data:
        if not isinstance(entry, dict):
            continue
        blob = entry.get(SCAN_ENC_KEY)
        if not (isinstance(blob, dict) and blob.get("ct")):
            continue
        date = str(entry.get("date") or "")
        try:
            payload = decrypt_scan_payload(blob, password)
        except Exception as exc:            # noqa: BLE001
            warn(f"{date} 스캔을 풀지 못해 건너뜁니다({type(exc).__name__})")
            skipped.append(date)
            continue
        scanners = payload.get("scanners")
        if not isinstance(scanners, list) or not scanners:
            skipped.append(date)
            continue
        if any(s.get("id") == LEADER_ID or s.get("name") == LEADER_NAME for s in scanners):
            continue
        dominance = entry.get("sectorDominance") or {}
        if not leader_sector_rows(dominance):
            log(f"  · {date}: 주도 섹터 기록이 없어 채우지 않습니다")
            skipped.append(date)
            continue
        result = leader_backfill_result(entry, now)
        scanners.append(result)
        payload["scanners"] = scanners
        entry[SCAN_ENC_KEY] = encrypt_scan_payload(payload, password)
        filled.append((date, len(result["hits"])))

    if not filled:
        log("  · 채울 과거 날짜가 없습니다(이미 모두 들어 있거나 섹터 기록이 없음).")
        return 0
    for entry in data:
        if id(entry) in before and rest(entry) != before[id(entry)]:
            log(f"  · {entry.get('date')} 스캔 외 필드가 바뀌었습니다 — 쓰기를 중단합니다.")
            return 1
    scrub_scan_plaintext(data)
    data_changed, _charts_changed, text = save_data_files(data, load_charts_cache())
    for date, n in filled:
        log(f"  · {date}: {LEADER_NAME} {n}종목 백필")
    if skipped:
        log(f"  · 건너뜀: {', '.join(skipped)}")
    log(f"  · data.json {'갱신' if data_changed else '변경 없음'} "
        f"({len(text.encode()) / 1024:.1f}KB)")
    return 0


def set_value_floor(now) -> int:
    """실행 시각에 맞는 거래대금 하한을 정하고 조건식 정의의 하한·문구까지 다시 만든다.

    · main()·scan_only()가 시작할 때 한 번 부른다(과거 백필·차트 전용 경로는 300억 그대로).
    · 조건식 정의를 새 리스트로 갈아 끼운다 — minValue 와 화면 문구(intersection·rawTarget·
      rawNote·rules)가 같은 하한을 적어야 '표시 300억 · 계산 100억'이 되지 않는다.
    """
    global VALUE_FLOOR, SCANNER_DEFS
    VALUE_FLOOR = value_floor_at(now)
    SCANNER_DEFS = build_scanner_defs(VALUE_FLOOR)
    return VALUE_FLOOR


def _scan_without_scan(entry):
    clone = json.loads(json.dumps(entry, ensure_ascii=False))
    for key in SCAN_KEYS + (SCAN_ENC_KEY,):
        clone.pop(key, None)
    return json.dumps(clone, ensure_ascii=False, sort_keys=True)


def donjari_backfill_result(entry, series, index_series, now, extra_codes=None, src=None):
    """과거 날짜 한 건의 `파워 종가베팅`(옛 이름 `돈자리 종배`) 결과 — 그날 봉에서 끝나는 일봉으로 다시 센다.

    · 가격·등락률·거래대금은 일봉(정규장) 기준 — 그날 allStocks 가 애프터 시세로 남아 있어도
      성적표가 쓰는 '그날 종가'와 스캔 판정이 어긋나지 않게 한다
    · 섹터 순위·점유율은 그날 sectorDominance·allStocks 로 다시 계산
    · src: 그날 업종·거래대금·섹터 자료 — 공개 data.json 이 오래된 날의 allStocks 를 지워 두어
      Supabase payload·백업 사본에서 가져온 값을 넣는다(없는 값을 지어내지 않는다)
    """
    defn = next((d for d in SCANNER_DEFS if d.get("id") == DONJARI_ID), None)
    if not defn:
        return None
    src = src or entry
    date = str(entry.get("date") or "")
    ymd = date.replace("-", "")
    all_stocks = src.get("allStocks") or []
    if not all_stocks:
        return None
    sliced, info = {}, {}
    for row in all_stocks:
        if not (row and row[0]):
            continue
        code = str(row[0])
        bars = [b for b in (series.get(code) or []) if str(b.get("d")) <= ymd]
        if len(bars) < 21:
            continue
        sliced[code] = bars[-SCAN_FETCH:]
        r = list(row)
        last, prev = bars[-1], bars[-2]
        if last.get("c"):
            r[3] = last["c"]
            if prev.get("c"):
                r[4] = round((last["c"] / prev["c"] - 1) * 100, 2)
            if last.get("v"):
                r[5] = round(last["c"] * last["v"] / 1e8, 1)
        info[code] = r
    if not sliced:
        return None
    dom = src.get("sectorDominance") or {}
    after = {str(r[0]): r[3] for r in all_stocks if r and len(r) > 3}
    after = {c: p for c, p in after.items() if p and c in info and abs(p - info[c][3]) > 1e-9}
    base = {"sector_rank": sector_rank_all(all_stocks, dom),
            "sector_share": {},
            "index_chg": index_change_map(src),
            "investor": (src.get("investorStreak") or {}).get("stocks") or {},
            "sector_history": set(), "dominance_top": len(dom.get("sectors") or []),
            "leader_map": leader_rank_map(dom), "naver_rank": {}, "after_price": after}
    for sec in dom.get("sectors") or []:
        nm = str((sec or {}).get("name") or "")
        if nm and nm != "개별이슈" and sec.get("share") is not None:
            base["sector_share"][nm] = sec["share"]
    res = build_scanner_scan(defn, sliced, info, set(extra_codes or ()), now,
                             ctx_base=base, captured_at=None)
    if not res:
        return None
    res["backfilled"] = True
    res["marketGuard"] = market_pulse(index_change_map(src), event_items(src),
                                      flows=src.get("flows"), index_series=index_series,
                                      date_str=date)
    return res


def _backup_market_sources(since, until):
    """오래된 날짜의 `allStocks`·섹터 자료를 백업 사본에서 모은다 — {date: {필드...}}.

    · 공개 data.json 은 오래된 날의 allStocks 를 용량 때문에 지운다 → 과거 스캔 재계산에
      필요한 그날 업종·거래대금·섹터·지수·일정만 백업에서 가져온다(없는 값은 빈 값)
    · 값은 그날 저장본 그대로다 — 없으면 그 날짜를 건너뛰고 지어내지 않는다
    """
    paths = [Path("/workspace/_prev_data.json"), Path("/workspace/tmp_data_new.json"),
             Path("/workspace/_cron_data.json"),
             Path("/workspace/backups/data.json.before-news-filter-1719.json")]
    bundles = []
    for p in paths:
        if not p.exists():
            continue
        try:
            d = json.loads(p.read_text(encoding="utf-8"))
        except Exception:                       # noqa: BLE001
            continue
        if isinstance(d, list):
            bundles.append(d)
    zip_path = Path("/workspace/backups/pages-backup-latest.zip")
    if zip_path.exists():
        try:
            import zipfile
            with zipfile.ZipFile(zip_path) as z:
                names = [n for n in z.namelist() if n.endswith("data.json")]
                if names:
                    d = json.loads(z.read(names[0]))
                    if isinstance(d, list):
                        bundles.append(d)
        except Exception:                       # noqa: BLE001
            pass
    out = {}
    keys = ("allStocks", "sectorDominance", "indices", "flows", "todayEvents", "tomorrowEvents")
    for bundle in bundles:
        for e in bundle:
            if not isinstance(e, dict):
                continue
            date = str(e.get("date") or "")
            if not (since <= date <= until) or date in out or not e.get("allStocks"):
                continue
            out[date] = {k: e.get(k) for k in keys}
    return out


def _supabase_market_sources(since, until):
    """Supabase market_days payload 에서 오래된 날의 allStocks·섹터 자료를 받아 온다(실패는 빈 값)."""
    url, key = supabase_config()
    if not key:
        return {}
    cols = "date,a:payload->allStocks,d:payload->sectorDominance,i:payload->indices," \
           "f:payload->flows,t:payload->todayEvents,m:payload->tomorrowEvents"
    query = ("/rest/v1/market_days?select=" + urllib.parse.quote(cols, safe=",->:()") +
             f"&date=gte.{since}&date=lte.{until}")
    try:
        rows = json.loads(_supabase_call(url + query, key) or "[]")
    except Exception:                           # noqa: BLE001
        return {}
    out = {}
    for r in rows if isinstance(rows, list) else []:
        if not isinstance(r, dict) or not r.get("date") or not r.get("a"):
            continue
        out[str(r["date"])] = {"allStocks": r.get("a"), "sectorDominance": r.get("d"),
                               "indices": r.get("i"), "flows": r.get("f"),
                               "todayEvents": r.get("t"), "tomorrowEvents": r.get("m")}
    return out


def backfill_donjari(argv):
    """과거 날짜(기본 2026-11-18~2026-12-09) 스캔에 7번째 `파워 종가베팅`만 더 채운다.

    · 기존 6종 결과·chartReactions·차트 반응은 그대로 둔다(암호문을 풀어 항목만 추가)
    · 이미 돈자리 항목이 있으면 건드리지 않는다(여러 번 돌려도 안전)
    · 스캔 암호문 말고 다른 필드가 한 글자라도 바뀌면 쓰기를 중단한다
    """
    now = datetime.now(KST)
    password = scanner_key()
    if not password:
        log("  · 잠금 키가 없어 과거 날짜를 채우지 않습니다.")
        return 1
    since, until = "2026-11-18", "2026-12-09"
    for i, arg in enumerate(argv):
        if arg.startswith("--since="):
            since = arg.split("=", 1)[1]
        elif arg.startswith("--until="):
            until = arg.split("=", 1)[1]
    data, full_ok = load_market_data()
    if not full_ok:
        log("  · 유료 필드를 Supabase에서 되받지 못했습니다 — 이번 작업은 건너뜁니다.")
        return 1
    if not isinstance(data, list) or not data:
        log("  · data.json 이 없거나 형식이 아닙니다.")
        return 1
    targets = []
    for entry in data:
        if not isinstance(entry, dict):
            continue
        date = str(entry.get("date") or "")
        if not (since <= date <= until):
            continue
        blob = entry.get(SCAN_ENC_KEY)
        if not (isinstance(blob, dict) and blob.get("ct")):
            continue
        try:
            payload = decrypt_scan_payload(blob, password)
        except Exception as exc:            # noqa: BLE001
            warn(f"{date} 스캔을 풀지 못해 건너뜁니다({type(exc).__name__})")
            continue
        scanners = payload.get("scanners")
        if not isinstance(scanners, list) or not scanners:
            continue
        if any(s.get("id") == DONJARI_ID for s in scanners):
            log(f"  · {date}: 이미 파워 종가베팅 항목이 있습니다 — 건너뜁니다")
            continue
        targets.append((entry, payload))
    if not targets:
        log("  · 채울 과거 날짜가 없습니다.")
        return 0
    # 오래된 날짜의 allStocks·섹터 자료 — 공개 파일엔 없어 백업·Supabase 에서 모은다
    sources = _backup_market_sources(since, until)
    sources.update({d: v for d, v in _supabase_market_sources(since, until).items()
                    if d not in sources})
    targets = [(e, p, sources.get(str(e.get("date") or "")) or e) for e, p in targets]
    missing = [str(e.get("date")) for e, _p, src in targets
               if not (src is not e or e.get("allStocks"))]
    if missing:
        log("  · 그날 업종·거래대금 자료가 없어 채우지 못하는 날짜: " + ", ".join(missing))
    targets = [(e, p, src) for e, p, src in targets if src is not e or e.get("allStocks")]
    if not targets:
        log("  · 채울 과거 날짜가 없습니다.")
        return 0
    codes = set()
    for _e, _payload, src in targets:
        for row in src.get("allStocks") or []:
            if row and row[0]:
                codes.add(str(row[0]))
    log(f"[backfill_donjari] {len(targets)}일 · 일봉 {len(codes)}종목 조회 중…")
    series = {}
    with ThreadPoolExecutor(max_workers=10) as pool:
        futures = {code: pool.submit(fetch_chart, code, 200) for code in sorted(codes)}
        for code, future in futures.items():
            try:
                bars = future.result() or []
            except Exception:               # noqa: BLE001
                bars = []
            if len(bars) >= 21:
                series[code] = bars
    log(f"  · 일봉 확보 {len(series)}/{len(codes)}종목")
    charts_base = load_charts_cache()
    before = {id(e): _scan_without_scan(e) for e, _p, _s in targets}
    filled = []
    for entry, payload, src in targets:
        date = str(entry.get("date") or "")
        extra = set()
        for w in entry.get("watchlist") or []:
            if w.get("ticker"):
                extra.add(str(w["ticker"]))
        for w in (src.get("watchlist") or []) if src is not entry else []:
            if w.get("ticker"):
                extra.add(str(w["ticker"]))
        res = donjari_backfill_result(entry, series,
                                     (charts_base.get(date) or {}).get("index"), now, extra,
                                     src=src)
        if not res:
            log(f"  · {date}: 일봉이 모자라 채우지 못했습니다")
            continue
        payload.setdefault("scanners", []).append(res)
        entry[SCAN_ENC_KEY] = encrypt_scan_payload(payload, password)
        filled.append((date, res))
        log(f"  · {date}: 파워 종가베팅 {len(res['hits'])}종목 " +
            "/".join(f"{h.get('djGrade')} {h.get('djScore')}점" for h in res["hits"][:3]))
    if not filled:
        log("  · 채운 날짜가 없습니다.")
        return 0
    for entry, _p, _s in targets:
        if _scan_without_scan(entry) != before[id(entry)]:
            log(f"  · {entry.get('date')} 스캔 외 필드가 바뀌었습니다 — 쓰기를 중단합니다.")
            return 1
    scrub_scan_plaintext(data)
    data_changed, charts_changed, text = save_data_files(data, charts_base)
    log(f"  · 파워 종가베팅 과거 {len(filled)}일 채움 · data.json "
        f"{'변경' if data_changed else '변경 없음'} ({len(text.encode()) / 1024:.1f}KB)")
    return 0


def main(argv):
    if "--backfill-donjari" in argv:
        return backfill_donjari(argv)
    if "--backfill-leader" in argv:
        return backfill_leader(argv)
    if "--charts-only" in argv:
        return charts_only(argv)
    if "--scan-only" in argv:
        return scan_only(argv)
    force = "--force" in argv
    now = datetime.now(KST)
    date_str = now.strftime("%Y-%m-%d")
    log(f"[update_market] {now.strftime('%Y-%m-%d %H:%M:%S')} KST · force={force}")

    if now.weekday() >= 5 and not force:
        log("  · 주말 — 갱신하지 않습니다.")
        return 0

    minutes = now.hour * 60 + now.minute
    if not force and not (8 * 60 <= minutes <= 21 * 60):
        log("  · 국내 거래시간(08:00~21:00 KST) 밖 — 갱신하지 않습니다.")
        return 0

    # NXT 프리마켓(08:00~08:50) — 정규장 집계와 분리된 preMarket 블록만 갱신한다.
    # 이 시간대에는 정규장 데이터가 아직 없어 아래 정규장 경로는 어차피 중단되므로, 먼저 돌린다.
    if PRE_MARKET_START <= minutes < PRE_MARKET_END and "--regular" not in argv:
        pre_rc = pre_market_update(now)
        if not force or "--premarket-only" in argv:
            return pre_rc

    # 시간대별 거래대금 하한(09:59까지 100억 · 12:59까지 200억 · 13:00 이후 300억)
    floor = set_value_floor(now)
    log(f"  · 거래대금 하한 {floor}억 ({now.strftime('%H:%M')} 기준 · "
        f"13:00 이후는 {VALUE_FLOOR_DAY}억)")

    started = time.time()

    # 1) 지수·수급
    with ThreadPoolExecutor(max_workers=6) as pool:
        f_kospi = pool.submit(fetch_index, "KOSPI")
        f_kosdaq = pool.submit(fetch_index, "KOSDAQ")
        f_t_kospi = pool.submit(fetch_trend, "KOSPI")
        f_t_kosdaq = pool.submit(fetch_trend, "KOSDAQ")
        f_ind = pool.submit(fetch_industries)
        kospi, kosdaq = f_kospi.result(), f_kosdaq.result()
        trends = {"KOSPI": f_t_kospi.result(), "KOSDAQ": f_t_kosdaq.result()}
        industries = f_ind.result()

    if not kospi and not kosdaq:
        log("  · 지수 데이터를 받지 못했습니다. 갱신 중단(다음 실행에서 재시도).")
        return 1

    traded_at = (kospi or kosdaq or {}).get("traded_at") or ""
    if not force and not traded_at.startswith(date_str):
        log(f"  · 오늘({date_str}) 거래 데이터가 아직 없습니다(휴장일이거나 개장 전). "
            f"마지막 거래 {traded_at[:16]} — 갱신하지 않습니다.")
        return 0

    # 2) 종목 유니버스 + 순위
    with ThreadPoolExecutor(max_workers=8) as pool:
        f_mv = {m: pool.submit(fetch_market_values, m, (1, 2, 3, 4, 5)) for m in ("KOSPI", "KOSDAQ")}
        f_up = {m: pool.submit(fetch_rank, "up", m, 100) for m in ("KOSPI", "KOSDAQ")}
        f_sector = pool.submit(fetch_sector_map)
        f_down = {m: pool.submit(fetch_rank, "down", m, 30) for m in ("KOSPI", "KOSDAQ")}
        f_industry_stocks = {}
        for ind in (industries or [])[:2]:
            f_industry_stocks[ind["no"]] = pool.submit(fetch_industry_stocks, ind["no"])
        mv_by_market = {m: (f.result() or []) for m, f in f_mv.items()}
        up_all = []
        for m, f in f_up.items():
            up_all.extend(f.result() or [])
        sector_map = f_sector.result() or {}
        universe = mv_by_market["KOSPI"] + mv_by_market["KOSDAQ"]
        for m, f in f_down.items():
            universe.extend(f.result() or [])
        industry_stocks = {no: (f.result() or []) for no, f in f_industry_stocks.items()}

    quotes = {}
    for stock in universe:
        code = stock.get("itemCode")
        if not code or code in quotes:
            continue
        quotes[code] = stock
    stocks_only = [s for s in quotes.values()
                   if s.get("stockEndType") == "stock" and not is_etf(s.get("stockName") or "")]
    value_sorted = sorted(stocks_only,
                          key=lambda s: to_int(s.get("accumulatedTradingValueRaw")) or 0,
                          reverse=True)
    up_sorted = [s for s in up_all if s.get("stockEndType") == "stock" and not is_etf(s.get("stockName") or "")]

    # 3) 기존 data — 전체 사본(공개본이면 유료 필드를 Supabase 에서 재구성)
    old_data, full_ok = load_market_data(date_str)
    if not full_ok:
        log("  · 유료 필드를 되받지 못해 이번 갱신을 건너뜁니다(다음 실행에서 재시도).")
        return 1
    old_entry = next((d for d in old_data if d.get("date") == date_str), None)
    prev_entry = next((d for d in old_data if str(d.get("date")) < date_str), None)

    # 4) 관찰 5선 대상: 기존 항목의 티커 유지, 없으면 거래대금 상위
    #    · v1.50 — 키움 세부 수급(투신·연기금 실수급 순매수)이 확인된 후보에 가산점을 준다.
    #      자동으로 5선을 새로 짜는 날(관찰 5선이 비었거나 장 시작 직후) 순서가
    #      '거래대금만 큰 개인 추격주'가 아니라 '돈이 실제로 들어온 종목' 쪽으로 기운다.
    flow_started = time.time()
    kflow = fetch_kiwoom_flow()
    if kflow:
        log(f"  · 키움 세부 수급 {len(kflow)}종목 읽기 ({time.time() - flow_started:.1f}초)")
    targets = []
    if old_entry and old_entry.get("watchlist"):
        for w in old_entry["watchlist"]:
            if w.get("ticker"):
                targets.append((w["ticker"], w.get("name"), w.get("rank")))
    if len(targets) < 5:
        known = {t[0] for t in targets}
        cand = [s for s in value_sorted if s.get("itemCode") not in known]
        if kflow:
            def _flow_bonus(s):
                f = kflow.get(str(s.get("itemCode"))) or {}
                return 1.15 if ((f.get("invtrt") or 0) > 0 or (f.get("penfnd") or 0) > 0) else 1.0
            cand = sorted(cand, key=lambda s: -(to_int(s.get("accumulatedTradingValueRaw")) or 0) * _flow_bonus(s))
        for s in cand:
            targets.append((s["itemCode"], s.get("stockName"), len(targets) + 1))
            if len(targets) >= 5:
                break

    # 5) 관찰 종목 + 카드 종목 시세 (폴링 실시간 배치) + 관찰 종목 일봉
    card_codes, old_card_names = [], set()
    if old_entry:
        for sess in old_entry.get("sessions") or []:
            for card in sess.get("cards") or []:
                for st in card.get("stocks") or []:
                    if st.get("ticker"):
                        card_codes.append(str(st["ticker"]))
                    elif st.get("name"):
                        old_card_names.add(st["name"])

    code_to_name = {s.get("itemCode"): s.get("stockName")
                    for s in quotes.values() if s.get("stockName") and s.get("itemCode")}
    for name in old_card_names:
        for code, stock_name in code_to_name.items():
            if stock_name == name:
                card_codes.append(code)
                break

    target_codes = [code for code, _, _ in targets]
    all_codes = list(dict.fromkeys(target_codes + card_codes))
    realtime = fetch_realtime_stocks(all_codes) if all_codes else {}

    watch_quotes = {}
    price_map = {}
    with ThreadPoolExecutor(max_workers=8) as pool:
        f_chart = {code: pool.submit(fetch_chart, code) for code, _, _ in targets}
        for code, name, rank in targets:
            live = realtime.get(code) or {}
            stock = quotes.get(code) or {}
            rows = f_chart[code].result() or []
            price = live.get("price") or to_int(stock.get("closePriceRaw"))
            chg = live.get("chg")
            if chg is None:
                chg = to_float(stock.get("fluctuationsRatio"))
            day = {}
            if live.get("open"):
                day = {"open": live.get("open"), "high": live.get("high") or live.get("open"),
                       "low": live.get("low") or live.get("open"), "close": price}
            elif rows:
                last = rows[-1]
                day = {"open": last["o"], "high": last["h"], "low": last["l"], "close": price or last["c"]}
            ind = indicators(rows, now.strftime("%Y%m%d")) if rows else None
            rank_no = None
            for i, s in enumerate(value_sorted, start=1):
                if s.get("itemCode") == code:
                    rank_no = i
                    break
            turnover = (turnover_text(live.get("value_eok")) if live.get("value_eok")
                        else (hangeul_turnover(stock) if stock else "—"))
            # 시총·회전율 — 관찰 5선 카드의 「시총 1.2조 · 회전율 8.4%」 배지
            mv_eok = live.get("mv_eok") or _mcap_eok((stock or {}).get("marketValueRaw"))
            val_eok = live.get("value_eok") or (((to_int((stock or {}).get("accumulatedTradingValueRaw")) or 0) / 1e8) or None)
            watch_quotes[code] = {
                "code": code,
                "name": live.get("name") or name or stock.get("stockName"),
                "market": live.get("market") or ("KOSPI" if str(stock.get("sosok")) == "0" else "KOSDAQ"),
                "price": price,
                "price_text": comma(price),
                "chg": round(chg, 2) if chg is not None else None,
                "prevClose": live.get("prevClose") or (rows[-2]["c"] if rows and len(rows) > 1 else None),
                "day": day,
                "volume": live.get("volume") or (rows[-1]["v"] if rows else None),
                "turnover": turnover,
                "turnoverRank": f"전체 {rank_no}위" if rank_no and rank_no <= 20 else "",
                "marketCap": mv_eok,
                "turnoverPct": _turnover_pct(val_eok, mv_eok),
                "ind": ind,
                "prevDate": ind.get("prevDate") if ind else None,
                "rank": rank,
            }

    # 카드 속 종목 시세도 같은 실시간 배치에서 (티커 우선, 없으면 이름 매칭)
    for code in card_codes:
        live = realtime.get(code)
        if not live:
            continue
        price_map[code] = {
            "price_text": comma(live.get("price")),
            "chg": round(live["chg"], 2) if live.get("chg") is not None else None,
            "turnover": turnover_text(live.get("value_eok")) if live.get("value_eok") else None,
        }
        if live.get("name"):
            price_map[live["name"]] = price_map[code]

    # 6) 새 항목 작성
    new_entry = build_new_entry(now, kospi, kosdaq, trends, industries, industry_stocks,
                                up_sorted, value_sorted, watch_quotes, prev_entry)
    industry_metric = {}
    for ind in industries or []:
        industry_metric.setdefault(_card_key(ind["name"]),
                                   {"chg": ind["chg"], "rise": ind["rise"], "fall": ind["fall"]})
    new_entry["_prices"] = price_map
    new_entry["_industry_metric"] = industry_metric
    all_stocks = build_all_stocks(mv_by_market, up_all, sector_map)
    if all_stocks:
        new_entry["allStocks"] = all_stocks
    dominance = build_sector_dominance(all_stocks, now)
    if dominance:
        new_entry["sectorDominance"] = dominance
    entry = merge_entry(new_entry, old_entry)
    # 전일 미장 섹터(usMarket) — 사람이 확인해 넣은 블록이라 자동 계산으로 만들 수 없다.
    # 새 날짜 항목에는 아직 없으므로 직전 기록의 마지막 미장 블록을 이어 받는다.
    # (블록 안의 date·asOf 가 그 미장 마감일을 그대로 말하므로 날짜가 드러난다.)
    if not entry.get("usMarket") and isinstance(prev_entry, dict) and prev_entry.get("usMarket"):
        entry["usMarket"] = prev_entry["usMarket"]
    entry.pop("_prices", None)
    entry.pop("_industry_metric", None)
    entry.pop("_value_ranks", None)
    entry["updatedAt"] = now.isoformat(timespec="seconds")

    # 6-0) v1.50 — 관찰 5선 키움 세부 수급 배지 · KRX 시장경보 · 주도테마 타임라인 · [0198] 교차 배지
    #      · 모두 '이어 받기 → 새 값 덧붙이기' 구조라 5분 크론이 여러 번 돌아도 값이 흔들리지 않는다
    #      · 수급·경보 원본이 없으면(NEXT) 키 자체를 넣지 않는다 — 화면이 카드째 숨긴다
    n_flow = attach_watch_flow(entry.get("watchlist"), kflow)
    krx_alerts = build_krx_alerts(entry, old_entry, prev_entry, now)
    if krx_alerts:
        entry["krxAlerts"] = krx_alerts
    else:
        entry.pop("krxAlerts", None)
    timeline = accumulate_sector_timeline(entry, old_entry, now)
    if timeline and timeline.get("items"):
        entry["sectorTimeline"] = timeline
    else:
        entry.pop("sectorTimeline", None)
    hot_flow = build_hot_flow(kflow)
    if hot_flow:
        entry["hotFlow"] = hot_flow
    else:
        entry.pop("hotFlow", None)
    if n_flow or krx_alerts or timeline or hot_flow:
        log(f"    v1.50 배지 — 관찰 5선 수급 {n_flow}종목 · KRX 경보 "
            f"{len((krx_alerts or {}).get('items') or [])}종목 · 타임라인 "
            f"{len((timeline or {}).get('items') or [])}줄 · [0198] 수급 "
            f"{len((hot_flow or {}).get('items') or {})}종목")

    # 관찰 5선 수급 급변 감지 — data.json 은 그대로 두고 경고 로그만 남긴다.
    # (접은 30분 피클 점검 대신 5분 크론이 장중 관찰 5선 이탈을 알려 주는 자리)
    for line in watch_alerts(entry.get("watchlist"), (old_entry or {}).get("watchlist")):
        warn(f"관찰 5선 급변 — {line}")

    # 6-1) 차트(일봉) — 모달 📈 차트 탭용. 전 종목 인덱스 + 관찰·카드 종목
    chart_codes = [row[0] for row in (all_stocks or []) if row] + target_codes + card_codes
    # merge_entry 는 차트를 넘겨주지 않으므로, 같은 날짜의 이전 data.json 항목이나
    # charts.json(분리 저장분)에서 캐시를 가져온다 — 없으면 599종목 일봉을 새로 받는다
    charts_base = load_charts_cache()
    cached_charts = ((old_entry or {}).get("charts") or charts_base.get(date_str)
                     or entry.get("charts"))
    # 오후장 수급(13:00 이후)은 시각이 지나면 값이 달라진다 — 장중·마감 뒤에는 스캔을 다시 계산
    need_series = scan_needs_rebuild(old_entry, scanner_key(), now)
    if need_series:
        log("  · 오후장 수급 갱신 — 일봉·분봉으로 스캔을 다시 계산합니다")
    charts, series = build_charts(chart_codes, cached_charts, now, need_series=need_series)
    if charts:
        entry["charts"] = charts
    else:
        entry.pop("charts", None)

    # 6-2) 조건식 × 당일 수급 교집합 + 과거 차트 반응 (거래량은 메모리에서만)
    scan = None
    if series:
        extra_all = set(target_codes + card_codes)
        deep_series = deep_signal_series(edge_candidate_codes(all_stocks, extra_all))
        if deep_series:
            log(f"    52주·매물대용 250거래일 일봉 {len(deep_series)}종목")
        scan = build_condition_scan(series, all_stocks, extra_all, now,
                                    deep_series=deep_series,
                                    index_chg=index_change_map(old_entry, kospi, kosdaq),
                                    investor=((old_entry or {}).get("investorStreak") or {}).get("stocks"),
                                    dominance=entry.get("sectorDominance"),
                                    captured_at=carried_capture_times(old_entry),
                                    sector_history=recent_sector_history([entry] + old_data, date_str),
                                    index_series=(charts or {}).get("index"),
                                    flows=entry.get("flows") or (old_entry or {}).get("flows"),
                                    date_str=date_str,
                                    events=event_items(entry if entry.get("todayEvents") or entry.get("tomorrowEvents")
                                                       else old_entry))
        if scan and apply_scan(entry, scan):
            log(f"    조건식×수급: {scan['meta']['scanned']}종목 계산 → {len(scan['hits'])}종목 포착 (암호화 저장)")
            for sc in scan["scanners"]:
                log(f"      [{sc['name']}] {len(sc['hits'])}종목" +
                    (f" · 오후장 수급 {sc.get('phase')}" if sc.get("phase") else ""))
        else:
            carry_scan(entry, old_entry, prev_entry)
    else:
        # 일봉을 새로 받지 않은 실행(20분 캐시) — 직전 스캔을 그대로 이어 쓴다
        carry_scan(entry, old_entry, prev_entry)

    # 6-3) 기관·외국인 연속 순매수 배지 + 종목 뉴스 3건 악재 스캔
    #      화면에 노출되는 종목(주도 섹터 카드·관찰 5선·조건식 포착)만 병렬 수집한다.
    #      잠금 키 없이 도는 실행(5분 cron)은 이전 값을 이어 쓰고 모자란 종목만 새로 받는다.
    invest_started = time.time()
    invest_codes = investor_target_codes(entry.get("sectorDominance"), entry.get("watchlist"),
                                        (scan or {}).get("hits"), (old_entry or {}).get("investorStreak"))
    name_of = {str(r[0]): r[1] for r in (all_stocks or []) if r and len(r) > 1 and r[1]}
    for w in entry.get("watchlist") or []:
        if w.get("ticker") and w.get("name"):
            name_of.setdefault(str(w["ticker"]), w["name"])
    streak_block, news_block = build_investor_blocks(
        invest_codes,
        (old_entry or {}).get("investorStreak"),
        (old_entry or {}).get("investorNews"),
        now,
        names=name_of)
    if streak_block:
        for code, item in streak_block["stocks"].items():
            if name_of.get(code) and not item.get("name"):
                item["name"] = name_of[code]        # 종목명으로도 배지를 찾을 수 있게
        entry["investorStreak"] = streak_block
    if news_block:
        entry["investorNews"] = news_block
    invest_secs = time.time() - invest_started

    # 7) 병합 후 저장 (시각·스탬프만 달라졌으면 커밋하지 않음)
    #    charts 는 charts.json 으로 분리 — 비교도 분리해 data.json 이 늘 달라 보이지 않게 한다
    entry_charts = entry.pop("charts", None)
    if isinstance(entry_charts, dict) and entry_charts.get("stocks"):
        charts_base[date_str] = entry_charts
    if old_entry and _without_dynamic(entry) == _without_dynamic(old_entry):
        # data.json 은 그대로 — 차트만 다시 만들어졌으면 charts.json 만 쓴다
        supabase_sync(old_data)                    # 지난 실행에서 못 올린 날이 있으면 여기서 먼저 채운다
        charts_changed = save_data_files(old_data, charts_base)[1]
        log("  · 시세가 그대로 — data.json 변경 없음" +
            (" · charts.json 만 갱신." if charts_changed else "."))
        return 0
    by_date = {d.get("date"): d for d in old_data if d.get("date")}
    by_date[date_str] = entry
    data = [by_date[k] for k in sorted(by_date, reverse=True)][:MAX_DATES]
    # 전 종목 시세 인덱스는 최신 날짜 + 직전 하루치만 — 나머지는 용량 관리를 위해 비운다
    #   (직전 하루치는 다음 날 아침 진단 탭의 장전 폴백이 쓴다 · 2026-12-07)
    keep_all = next((d.get("date") for d in data
                     if d is not entry and d.get("date") != date_str and d.get("allStocks")), None)
    for d in data:
        if d is not entry and d.get("date") != date_str and d.get("date") != keep_all:
            d.pop("allStocks", None)
            d.pop("charts", None)
            d.pop("investorStreak", None)
            d.pop("investorNews", None)

    # allStocks는 종목 수가 많아 한 줄 압축(다른 필드는 그대로 읽기 좋게 들여쓰기 유지)
    rows = entry.get("allStocks")
    scrub_scan_plaintext(data)              # 조건식 평문은 어떤 경우에도 저장하지 않는다
    # 전체 payload 를 먼저 Supabase 에 올린 뒤, 공개 data.json(무료 범위만)을 쓴다 —
    # 중간에 죽어도 서사가 서버 사본으로 남는다.
    supabase_sync(data)
    data_changed, charts_changed, text = save_data_files(data, charts_base)
    if not data_changed and not charts_changed:
        log("  · 변경 없음 — data.json 그대로 둡니다.")
        return 0

    elapsed = time.time() - started
    log(f"  · data.json 갱신 완료 ({len(data)}개 날짜, {len(text.encode()) / 1024:.1f}KB, {elapsed:.1f}초)")
    if charts_changed:
        log(f"    charts.json {CHARTS_PATH.stat().st_size / 1024:.1f}KB (일봉 분리 저장)")
    if rows:
        log(f"    전 종목 시세 인덱스 {len(rows)}종목 · 업종 매핑 {len(sector_map)}건")
    dom = entry.get("sectorDominance") or {}
    if dom.get("sectors"):
        segs = [f"{s['name']} {s['share']}%" for s in dom["sectors"]]
        if dom.get("individual"):
            segs.append(f"개별이슈 {dom['individual']['share']}%")
        log(f"    주도 섹터 점유율({dom.get('asOf')}): " + " | ".join(segs))
    log(f"    코스피 {(kospi or {}).get('value')} ({pct_text((kospi or {}).get('chg'))}) · "
        f"코스닥 {(kosdaq or {}).get('value')} ({pct_text((kosdaq or {}).get('chg'))})")
    if industries:
        log("    상승 업종: " + ", ".join(f"{i['name']} {i['chg']:+.2f}%" for i in industries[:3]))
    log("    관찰 5선: " + ", ".join(f"{w['name']} {w['price']}" for w in entry.get("watchlist", [])))
    if entry.get("investorStreak"):
        isb = entry["investorStreak"]
        def _badge_on(item):
            item = item or {}
            return ((item.get("dualStreak") or 0) >= INVESTOR_MIN_STREAK
                    or (item.get("instStreak") or 0) >= INVESTOR_MIN_STREAK
                    or (item.get("frgnStreak") or 0) >= INVESTOR_MIN_STREAK)
        on = sum(1 for c in isb.get("order") or [] if _badge_on(isb["stocks"].get(c)))
        flagged = sum(1 for v in ((entry.get("investorNews") or {}).get("stocks") or {}).values()
                      if v.get("flagged"))
        log(f"    연속매수 {len(isb.get('order') or [])}종목 수집({isb.get('asOf')} 기준, "
            f"배지 {on}종목, {invest_secs:.1f}초 추가) · 악재 키워드 감지 {flagged}종목")
    if WARNINGS:
        log(f"    경고 {len(WARNINGS)}건(위 목록) — 해당 부분은 이전 값 또는 대체 값으로 채웠습니다.")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
