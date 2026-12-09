#!/usr/bin/env python3
"""키움 REST API → `📊 세부 수급`(관리자) · `🏆 실시간 인기 종목`(공개) · `📈 진단`(공개) (v1.44)

세 가지 일을 한다.

1) 자동 수집 — 관찰 5선 · 특징주 · 거래대금 상위 · 연속 수급 · 장중 순매수 상위에서
   최대 50종목을 골라 **투신 · 사모펀드 · 연기금등 · 금융투자 · 외국인** 순매수(백만원)를
   Supabase `kiwoom_flow` 에 쌓는다. cron 이 평일 5분마다 실행한다.
2) 실시간 인기 — 같은 실행에서 **ka00198 실시간종목조회순위**(30초 단위, 20종목)를 받아
   Supabase `kiwoom_hot_rank` 에 쌓는다. index.html `✨ 심플` 탭의
   `🏆 실시간 인기 종목 (키움 조회 순위)` 카드가 `get_hot_rank` RPC 로 읽는다(전체 무료 공개).
3) 실시간 조회 — admin.html 의 `🔍 아무 종목 실시간 조회` 가 넣은 `kiwoom_lookup` 큐를
   `--watch-lookup` 이 1.5초 간격으로 집어 **최근 20거래일** 투자자별 순매수를 채운다
   (키움 HTS `[0796] 투자자별 매매동향` 과 같은 표). systemd 상시 서비스로 돈다.
4) 진단 조회(v1.44) — index.html `진단` 탭이 599종목 밖 종목을 넣은 `diag_lookup` 큐도
   같은 `--watch-lookup` 이 집어 **ka10001(현재가·등락률·시총) + ka10081(일봉)** 만으로
   진단 카드 값을 채운다. **투자자별 수급·계좌 정보는 절대 넣지 않는다**(공개 큐).
5) 실시간 인기 1분(v1.44) — `--watch-hot` 은 평일 KST 08:00~20:00 에 60초마다 ka00198 한 번만
   받아 `kiwoom_hot_rank` 에 쌓는다(systemd `kiwoom-hot`). 그 밖 시간·주말에는 대기한다.

    · 공개 data.json · index.html · market_days 에는 **아무것도 쓰지 않는다**
      (공개로 나가는 것은 `kiwoom_hot_rank` 의 조회 순위와 `diag_lookup` 의 시세·일봉뿐 — 개인 정보·수급 없음).
    · admin.html 은 `admin_kiwoom_flow` · `admin_get_kiwoom_lookup` RPC 로만 읽는다(관리자 해시).
    · 키는 환경변수 KIWOOM_APP_KEY / KIWOOM_APP_SECRET 에서만 읽고 로그에 남기지 않는다.

사용
    python3 scripts/kiwoom_sync.py                  # 50종목 + 조회 순위 수집·저장(5분 크론)
    python3 scripts/kiwoom_sync.py --watch-lookup   # kiwoom_lookup · diag_lookup 큐 상시 처리(systemd)
    python3 scripts/kiwoom_sync.py --watch-hot      # ka00198 1분 주기(평일 08:00~20:00, systemd)
    python3 scripts/kiwoom_sync.py --build-master   # stocks_master.json (ka10099, VM 에서)
    python3 scripts/kiwoom_sync.py --build-master --naver   # 같은 파일을 네이버 금융으로(키 없이)
    python3 scripts/kiwoom_sync.py --lookup 005930  # 한 종목 20거래일 표를 터미널에(저장 안 함)
    python3 scripts/kiwoom_sync.py --test           # 토큰·ka10059·ka10065·ka00198 1회씩, 저장 안 함
    python3 scripts/kiwoom_sync.py --codes 005930,000660 --no-save

TR
    au10001  POST /oauth2/token                 토큰 (client_credentials)
    ka10059  POST /api/dostk/stkinfo            종목별투자자기관별 (일자별 20행, 금액: 백만원)
    ka10065  POST /api/dostk/rkinfo             장중투자자별매매상위 (잠정, 금액: 백만원)
    ka00198  POST /api/dostk/stkinfo            실시간종목조회순위 (30초 단위, 20종목)
    ka10099  POST /api/dostk/stkinfo            종목정보 리스트 (code·name·marketName·upName)
    ka10001  POST /api/dostk/stkinfo            주식기본정보 (현재가·등락률·시가총액·거래량)
    ka10081  POST /api/dostk/chart              주식일봉차트 (시가·고가·저가·종가·거래대금)

주의 (키움 명세)
    · ka10059 trde_tp: 0=순매수 / 1=매수 / 2=매도  → 순매수는 0
    · ka10065 trde_tp: 1=순매수 / 2=순매도        → 순매수는 1
    · ka10065 orgn_tp 에는 **사모펀드(3100) 코드가 없다** → 사모 순위는 종목별 표에서만 본다
    · ka10059 cur_prc 의 부호는 '전일 대비 방향'이다 → 종가는 abs(), 대비는 pred_pre
    · 금액 단위는 백만원 → `kiwoom_flow` 화면은 억원(÷100), 실시간 조회 표는 백만원 그대로
    · 토큰은 만료 전 재사용한다(`KIWOOM_TOKEN_FILE`, 기본 /var/lib/kiwoom-sync/token.json —
      쓰기 권한이 없으면 메모리만). cron 과 watch 가 같은 토큰을 나눠 쓴다.
    · 502·503·504 와 네트워크 오류는 0.5초 기다렸다가 최대 2회 더 부른다(v1.46).
      Supabase 쓰기는 재시도하지 않는다(중복 저장 방지). 오류 문장은 HTML 태그를 걷어내 짧게 남긴다.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

KST = timezone(timedelta(hours=9))
BASE = (os.environ.get("KIWOOM_BASE_URL") or "https://api.kiwoom.com").rstrip("/")
SUPABASE_URL_DEFAULT = "https://ngvvnsmtfjllqqbmuwyl.supabase.co"
SUPABASE_ENV_FILES = (
    Path("/workspace/android-build/supabase_service.env"),
    Path(__file__).resolve().parent.parent.parent / "android-build" / "supabase_service.env",
)
DATA_PATH = Path(__file__).resolve().parent.parent / "data.json"
API_SLEEP = 0.40          # 키움 호출 간격(초) — 초당 3회 일시 감축 대응(2.5회/초)
HTTP_TIMEOUT = 20
RETRY_STATUS = (502, 503, 504)   # 키움 게이트웨이 일시 오류 — 같은 요청을 다시 보낸다
RETRY_MAX = 2             # 재시도 횟수(처음 호출 + 2회 = 최대 3번)
RETRY_WAIT = 0.5          # 재시도 전 대기(초)
KEEP_DAYS = 30            # Supabase 보관 기간
MAX_TARGETS = 50          # 자동 수집 종목 상한
HOT_QRY_TP = "5"          # ka00198 구분 — 5=30초 단위(비어 있으면 "1" 1분으로 한 번 더)
HOT_TOP = 20              # 화면에 쌓는 조회 순위 종목 수
HOT_KEEP_DAYS = 3         # 조회 순위 보관 기간(30초·5분마다 쌓이므로 짧게)
TOP_ALLSTOCKS = 30        # allStocks(거래대금 상위)에서 가져올 종목 수
TOP_STREAK = 10           # 기관·외인 연속 순매수 종목 수
LOOKUP_DAYS = 20          # 실시간 조회 표의 거래일 수 (키움 [0796] 과 같게)
LOOKUP_WAIT_MIN = 2       # 이 시간(분) 안에 들어온 pending 만 처리
LOOKUP_STALE_MIN = 5      # 이 시간(분)을 넘긴 pending 은 error 로 정리
TOKEN_FILE = Path(os.environ.get("KIWOOM_TOKEN_FILE") or "/var/lib/kiwoom-sync/token.json")
STOCKLIST_FILE = Path(os.environ.get("KIWOOM_STOCKLIST_FILE") or "/var/lib/kiwoom-sync/stocklist.json")
MASTER_PATH = Path(os.environ.get("KIWOOM_MASTER_FILE") or (Path(__file__).resolve().parent.parent / "stocks_master.json"))
HOT_INTERVAL = 60          # --watch-hot 주기(초)
HOT_FROM, HOT_TO = 8 * 60, 20 * 60   # 08:00~20:00 KST (분)
DIAG_BARS = 25             # 진단 조회에 실어 보내는 일봉 수(지지·저항·윗꼬리 계산용)
NAVER_UA = "Mozilla/5.0 (Linux; Android 13) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Mobile Safari/537.36"
UA_DEFAULT = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
              "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36")

INVESTOR_FIELDS = (
    # (key, ka10059 응답 필드, 화면 이름)
    ("ind", "ind_invsr", "개인"),
    ("frgn", "frgnr_invsr", "외국인"),
    ("orgn", "orgn", "기관계"),
    ("fnnc", "fnnc_invt", "금융투자"),
    ("insrnc", "insrnc", "보험"),
    ("invtrt", "invtrt", "투신"),
    ("etc_fnnc", "etc_fnnc", "기타금융"),
    ("bank", "bank", "은행"),
    ("penfnd", "penfnd_etc", "연기금등"),
    ("samo", "samo_fund", "사모펀드"),
    ("natn", "natn", "국가"),
    ("etc_corp", "etc_corp", "기타법인"),
    ("natfor", "natfor", "내외국인"),
)
FLOW_KEYS = tuple(k for k, _f, _n in INVESTOR_FIELDS)

# ka10065 orgn_tp — 사모펀드(3100)는 이 TR 에 없다.
RANK_INVESTORS = (
    ("invtrt", "3000", "투신"),
    ("penfnd", "6000", "연기금등"),
    ("fnnc", "1000", "금융투자"),
    ("frgn", "9000", "외국인"),
)


class KiwoomError(RuntimeError):
    def __init__(self, message, *, stage="", detail=None):
        super().__init__(message)
        self.stage = stage
        self.detail = detail


# ----------------------------------------------------------------------------- http
_TAG_RE = re.compile(r"<[^>]+>")


def clean_text(v, n=300):
    """로그·DB에 남길 짧은 문장 — HTML 태그(<html>·<body>·<style> …)와 줄바꿈을 걷어낸다.

    502·503 을 내는 프록시가 HTML 오류 페이지를 본문으로 돌려주면 그대로 남으면
    error 칸이 태그로 가득 찬다 — 태그를 공백으로 바꾸고 공백을 하나로 접어 자른다.
    """
    if v is None:
        return ""
    s = v if isinstance(v, str) else json.dumps(v, ensure_ascii=False)
    s = _TAG_RE.sub(" ", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s[:n]


def _http_raw(url, method, headers, data, timeout):
    """HTTP 1회 호출 — (status, headers, body_text). 네트워크 실패는 KiwoomError(stage='network')."""
    req = Request(url, data=data, headers=headers, method=method)
    try:
        with urlopen(req, timeout=timeout) as res:
            raw = res.read().decode("utf-8", "replace")
            status = getattr(res, "status", 200)
            rh = {k.lower(): v for k, v in res.headers.items()}
    except HTTPError as e:
        raw = e.read().decode("utf-8", "replace")
        status = e.code
        rh = {k.lower(): v for k, v in e.headers.items()}
    except (URLError, TimeoutError, OSError) as e:
        raise KiwoomError("네트워크 오류: %s" % clean_text(e, 200), stage="network")
    return status, rh, raw


def http_json(url, method="GET", headers=None, body=None, timeout=HTTP_TIMEOUT):
    """(status, response_headers, parsed_json_or_text) — HTTP 오류도 본문을 돌려준다.

    키움 API(BASE) 호출이 502·503·504(게이트웨이 일시 오류)나 네트워크 오류면
    0.5초 대기 후 최대 RETRY_MAX(2)회 다시 보낸다.
    Supabase 등 다른 호스트는 재시도하지 않는다 — 502 뒤에 실제로 저장됐을 수 있어
    같은 POST 를 두 번 보내면 스냅샷·큐 행이 중복된다.
    """
    data = None
    hdrs = dict(headers or {})
    hdrs.setdefault("User-Agent", "kiwoom-sync/1.41")
    hdrs.setdefault("Accept", "application/json, text/plain, */*")
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        hdrs.setdefault("Content-Type", "application/json;charset=UTF-8")

    tries = (RETRY_MAX + 1) if str(url).startswith(BASE) else 1
    for attempt in range(tries):
        net_err = None
        try:
            status, rh, raw = _http_raw(url, method, hdrs, data, timeout)
        except KiwoomError as e:
            net_err = e
            status, rh, raw = 0, {}, ""
        retryable = net_err is not None or status in RETRY_STATUS
        if not retryable or attempt + 1 >= tries:
            break
        time.sleep(RETRY_WAIT)
    if net_err is not None:
        raise net_err

    try:
        parsed = json.loads(raw) if raw else None
    except ValueError:
        parsed = raw
    return status, rh, parsed


def _msg_of(j):
    if isinstance(j, dict):
        for k in ("return_msg", "message", "error_description", "error", "detail"):
            v = j.get(k)
            if v:
                return clean_text(v)
        rc = j.get("return_code")
        if rc not in (None, 0, "0"):
            return "return_code=%s" % rc
    if isinstance(j, str) and j.strip():
        return clean_text(j)
    return ""


# ----------------------------------------------------------------------------- kiwoom
def issue_token(app_key, app_secret, ua=None):
    """au10001 — 토큰. 실패하면 키움의 메시지를 그대로 담아 올린다."""
    headers = {"Content-Type": "application/json;charset=UTF-8", "User-Agent": ua or UA_DEFAULT}
    if ua:
        headers["User-Agent"] = ua
    status, rh, j = http_json(
        BASE + "/oauth2/token",
        "POST",
        headers,
        {"grant_type": "client_credentials", "appkey": app_key, "secretkey": app_secret},
    )
    token = j.get("token") if isinstance(j, dict) else None
    if status != 200 or not token:
        raise KiwoomError(
            "토큰 발급 실패 (HTTP %s%s) %s" % (
                status,
                (", " + (rh.get("content-type") or "?") + " · " + (rh.get("server") or "-")),
                _msg_of(j),
            ),
            stage="token",
            detail={**_safe_detail(j), "headers": {k: rh.get(k) for k in ("content-type", "server", "x-cache", "via")}},
        )
    return token, (j.get("expires_dt") or ""), (j.get("return_msg") or "")


def kiwoom_call(api_id, path, body, token, *, stage="", extra_headers=None):
    hdrs = {
        "Content-Type": "application/json;charset=UTF-8",
        "User-Agent": UA_DEFAULT,
        "api-id": api_id,
        "authorization": "Bearer " + token,
    }
    if extra_headers:
        hdrs.update({k: v for k, v in extra_headers.items() if v})
    status, headers, j = http_json(BASE + path, "POST", hdrs, body)
    rc = j.get("return_code") if isinstance(j, dict) else None
    if status != 200 or rc not in (0, "0", None):
        raise KiwoomError(
            "%s 실패 (HTTP %s, return_code=%s) %s" % (api_id, status, rc, _msg_of(j)),
            stage=stage or api_id,
            detail=_safe_detail(j),
        )
    if not isinstance(j, dict):
        raise KiwoomError("%s 응답을 해석할 수 없습니다." % api_id, stage=stage or api_id)
    return j, headers


def _safe_detail(j):
    """로그·DB 에 남겨도 되는 응답만 (토큰·키 제외). HTML 태그는 걷어낸다."""
    if not isinstance(j, dict):
        return clean_text(j)
    return {k: v for k, v in j.items() if k.lower() not in ("token", "appkey", "secretkey", "app_secret")}


_NUM_RE = re.compile(r"[^0-9+-]")


def num(v):
    """'+1,234' · '--6000' 같은 부호 붙은 문자열 → int (실패하면 None)."""
    if v is None:
        return None
    if isinstance(v, (int, float)):
        return int(v)
    s = str(v).strip()
    if not s or s in ("-", "--"):
        return None
    s = _NUM_RE.sub("", s)
    s = s.replace("--", "-")
    try:
        return int(s)
    except ValueError:
        try:
            return int(float(s))
        except ValueError:
            return None


_FLOAT_RE = re.compile(r"[^0-9+.\-]")


def fnum(v):
    """'+29.93' · '-1.20' 처럼 부호·소수점이 붙은 등락률 → float (실패하면 None)."""
    if v is None:
        return None
    if isinstance(v, (int, float)):
        return float(v)
    s = str(v).strip()
    if not s or s in ("-", "--"):
        return None
    s = _FLOAT_RE.sub("", s).replace("--", "-")
    try:
        return float(s)
    except ValueError:
        return None


def ymd(d):
    return d.strftime("%Y%m%d")


def iso_date(d):
    return d.strftime("%Y-%m-%d")


def business_days_back(end, count):
    """end 포함, 주말 제외 count 거래일(공휴일은 모른다 — 빈 응답이면 앞으로 더 간다)."""
    out, d = [], end
    while len(out) < count:
        if d.weekday() < 5:
            out.append(d)
        d -= timedelta(days=1)
    return out


def parse_row(r):
    entry = {"dt": str(r.get("dt") or ""), "date": ""}
    if len(entry["dt"]) == 8:
        entry["date"] = "%s-%s-%s" % (entry["dt"][:4], entry["dt"][4:6], entry["dt"][6:])
    for key, field, _name in INVESTOR_FIELDS:
        entry[key] = num(r.get(field))
    price = num(r.get("cur_prc"))
    entry["price"] = abs(price) if price is not None else None   # 부호는 '전일 대비 방향'
    entry["diff"] = num(r.get("pred_pre"))                      # 전일대비(원)
    entry["sig"] = str(r.get("pre_sig") or "")                 # 1상한 2상승 3보합 4하한 5하락
    entry["chgPct"] = num(r.get("flu_rt"))
    if entry["chgPct"] is not None:
        entry["chgPct"] = entry["chgPct"] / 100.0   # '우측 2자리 소수점'
    entry["qty"] = num(r.get("acc_trde_qty"))
    entry["prica"] = num(r.get("acc_trde_prica"))   # 백만원
    return entry


def stock_rows(token, code, dt, max_pages=4):
    """ka10059 — dt 부터 과거로 일자별 행(보통 20행). cont-yn=Y 면 next-key 로 이어 받는다."""
    out, cont, key = [], "N", ""
    for _page in range(max(1, max_pages)):
        headers = None
        if cont == "Y" and key:
            headers = {"cont-yn": "Y", "next-key": key}
        j, h = kiwoom_call(
            "ka10059",
            "/api/dostk/stkinfo",
            {"dt": ymd(dt), "stk_cd": code, "amt_qty_tp": "1", "trde_tp": "0", "unit_tp": "1"},
            token,
            extra_headers=headers,
        )
        out.extend(parse_row(r) for r in (j.get("stk_invsr_orgn") or []) if isinstance(r, dict))
        cont = str((h or {}).get("cont-yn") or "N").upper()
        key = str((h or {}).get("next-key") or "")
        if cont != "Y" or not key:
            break
        time.sleep(API_SLEEP)
    return out


# ----------------------------------------------------------------------------- ka00198
def parse_hot_item(r):
    """ka00198 item_inq_rank 한 행 → 화면 필드.

    · bigd_rank        — 순위(1부터). 순위 변동이 없으면 rank_chg 가 빈값이고 부호도 빈값이다.
    · past_curr_prc    — 기준 시점 주가(부호 포함) → 절댓값
    · base_comp_chgr   — 기준가 대비 등락률(%, 부호·소수 둘째 자리 포함, 예: '+29.93')
    · base_comp_sign   — 1상한 2상승 3보합 4하한 5하락 (등락률이 0일 때 색을 정한다)
    """
    price = num(r.get("past_curr_prc"))
    return {
        "rank": num(r.get("bigd_rank")),
        "code": str(r.get("stk_cd") or "").strip(),
        "name": str(r.get("stk_nm") or "").strip(),
        "rankChg": num(r.get("rank_chg")) or 0,
        "rankSign": str(r.get("rank_chg_sign") or "").strip(),
        "price": abs(price) if price is not None else None,
        "compSign": str(r.get("base_comp_sign") or "").strip(),
        "chgPct": fnum(r.get("base_comp_chgr")),
        "dt": str(r.get("dt") or "").strip(),
        "tm": str(r.get("tm") or "").strip(),
    }


def collect_hot_rank(token, qry_tp=HOT_QRY_TP, fallback=True):
    """ka00198 — 실시간종목조회순위 상위 20종목. 30초(qry_tp=5)가 비면 1분(1)으로 한 번 더.

    조회 순위는 "지금 사람들이 많이 찾아보는 종목"이다 — 수급·가격 데이터가 아니라 관심도다.
    값이 비어도 실패가 아니다(휴장일·통계 지연) — 빈 목록을 그대로 돌려주고 저장에서 건너뛴다.
    · fallback=False 면 30초가 비어도 다시 부르지 않는다 — `--watch-hot` 은 60초에 1회만 부른다.
    """
    used = str(qry_tp or HOT_QRY_TP)
    j, _h = kiwoom_call("ka00198", "/api/dostk/stkinfo", {"qry_tp": used}, token)
    rows = [r for r in (j.get("item_inq_rank") or []) if isinstance(r, dict)]
    if not rows and fallback and used != "1":
        used = "1"
        time.sleep(API_SLEEP)
        j, _h = kiwoom_call("ka00198", "/api/dostk/stkinfo", {"qry_tp": used}, token)
        rows = [r for r in (j.get("item_inq_rank") or []) if isinstance(r, dict)]

    items = []
    for r in rows:
        it = parse_hot_item(r)
        if it["code"] and it["name"]:
            items.append(it)
        if len(items) >= HOT_TOP:
            break
    first = items[0] if items else {}
    # bigd_rank 가 비어 있으면 받은 순서를 순위로 쓴다
    for i, it in enumerate(items, 1):
        if not it.get("rank"):
            it["rank"] = i
    return {
        "qryTp": used,
        "dt": first.get("dt") or "",
        "tm": first.get("tm") or "",
        "items": items,
    }


def save_hot_rank(url, key, hot):
    """kiwoom_hot_rank 에 한 줄 쌓고, 보관 기간(HOT_KEEP_DAYS)이 지난 줄을 지운다."""
    dt = str(hot.get("dt") or "")
    trade_date = "%s-%s-%s" % (dt[:4], dt[4:6], dt[6:8]) if len(dt) == 8 and dt.isdigit() else None
    row = {
        "as_of": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "qry_tp": hot.get("qryTp") or HOT_QRY_TP,
        "trade_date": trade_date,
        "tm": str(hot.get("tm") or ""),
        "status": "ok",
        "error": "",
        "payload": {
            "source": "kiwoom",
            "qryTp": hot.get("qryTp") or HOT_QRY_TP,
            "dt": dt,
            "tm": str(hot.get("tm") or ""),
            "syncedAt": datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
            "count": len(hot.get("items") or []),
            "items": hot.get("items") or [],
        },
    }
    status, _h, j = http_json(
        url + "/rest/v1/kiwoom_hot_rank",
        "POST",
        dict(sb_headers(key), **{"Content-Type": "application/json", "Prefer": "return=minimal"}),
        row,
    )
    if status not in (200, 201, 204):
        raise KiwoomError("Supabase 저장 실패 (HTTP %s) %s" % (status, _msg_of(j)), stage="supabase")
    cutoff = (datetime.now(timezone.utc) - timedelta(days=HOT_KEEP_DAYS)).strftime("%Y-%m-%dT%H:%M:%SZ")
    try:
        http_json(
            url + "/rest/v1/kiwoom_hot_rank?as_of=lt." + cutoff,
            "DELETE",
            dict(sb_headers(key), **{"Prefer": "return=minimal"}),
        )
    except KiwoomError:
        pass
    return True


def hot_window(now=None):
    """평일(월~금) KST 08:00~20:00 인가 — 이 사이에만 `--watch-hot` 이 키움을 부른다."""
    t = now or datetime.now(KST)
    if t.weekday() >= 5:
        return False
    minutes = t.hour * 60 + t.minute
    return HOT_FROM <= minutes < HOT_TO


def watch_hot(url, key, app_key, app_secret, *, interval=HOT_INTERVAL, once=False):
    """`--watch-hot` — 평일 08:00~20:00 에 60초마다 ka00198 한 번만 받아 쌓는다.

    · 세부 수급(ka10059·ka10065) 50종목 수집은 cron 이 5분마다 따로 돌린다 — 여기서는 하지 않는다.
      (1분마다 50종목을 부르면 초당 5회 한도에 걸린다)
    · 08:00~20:00 밖·주말에는 아무것도 부르지 않고 1분씩 쉰다(NXT 마감 20:00 뒤 조회 순위는 멈춘다).
    · 토큰은 파일에 저장해 cron 과 같이 쓴다 — 매분 토큰을 새로 발급받지 않는다.
    """
    if not key:
        print("::error::SUPABASE_SERVICE_KEY 가 없어 조회 순위를 저장할 수 없습니다.")
        return 2

    state = {"token": token_cache_get()}

    def token(force=False):
        if force or not state["token"]:
            t, exp, _m = issue_token(app_key, app_secret)
            token_cache_put(t, exp)
            state["token"] = t
        return state["token"]

    print("실시간 인기 감시 시작 — 평일 08:00~20:00 · %d초마다 ka00198 1회 · %s" % (int(interval), url))
    was_open = None
    fails = 0
    while True:
        now = datetime.now(KST)
        open_now = hot_window(now)
        if open_now != was_open:
            print("  · %s — %s" % (now.strftime("%m-%d %H:%M"),
                                   "조회 순위 수집 시작" if open_now else "장 밖 — 수집 대기"))
            was_open = open_now

        if not open_now:
            if once:
                print("  · 지금은 08:00~20:00 밖(또는 주말) — 부르지 않습니다.")
                return 0
            time.sleep(max(5, min(interval, 60)))
            continue

        started = time.time()
        try:
            hot = collect_hot_rank(token(), fallback=False)
            if hot["items"]:
                save_hot_rank(url, key, hot)
                fails = 0
                print("  · %s %s — %d종목 저장" % (now.strftime("%H:%M:%S"), hot.get("tm") or "-",
                                                len(hot["items"])))
            else:
                print("  · %s 조회 순위가 비어 있습니다(휴장·통계 지연) — 저장 생략" % now.strftime("%H:%M:%S"))
        except KiwoomError as e:
            fails += 1
            if _is_auth_error(e) and fails <= 2:
                try:
                    token(force=True)
                    print("   · 토큰 재발급 — %s" % e)
                except KiwoomError as te:
                    print("::warning::토큰 재발급 실패 — %s" % te)
            # 같은 실패가 매분 로그를 채우지 않게 5회마다만 경고한다
            if fails in (1, 5, 30):
                print("::warning::ka00198 실패(%d회) — %s" % (fails, e))
            if _is_missing_table(e):
                print("::warning::kiwoom_hot_rank 표가 없습니다 — supabase/kiwoom_hot_rank.sql 을 1회 실행해 주세요.")

        if once:
            return 0
        # 다음 정각까지 — 수집에 걸린 시간만큼 줄인다
        time.sleep(max(2.0, interval - (time.time() - started)))


# ----------------------------------------------------------------------------- supabase
def supabase_config():
    key = (os.environ.get("SUPABASE_SERVICE_KEY") or "").strip()
    url = (os.environ.get("SUPABASE_URL") or "").strip()
    if not key:
        for path in SUPABASE_ENV_FILES:
            try:
                for line in path.read_text(encoding="utf-8").splitlines():
                    if "=" not in line or line.strip().startswith("#"):
                        continue
                    name, value = line.split("=", 1)
                    value = value.strip().strip('"').strip("'")
                    if name.strip() == "SUPABASE_SERVICE_KEY" and value:
                        key = value
                    elif name.strip() == "SUPABASE_URL" and value and not url:
                        url = value
                if key:
                    break
            except OSError:
                continue
    return (url or SUPABASE_URL_DEFAULT).rstrip("/"), key


def sb_headers(key):
    return {"apikey": key, "Authorization": "Bearer " + key}


def sb_get(url, key, query):
    status, _h, j = http_json(url + "/rest/v1/" + query, "GET", sb_headers(key))
    if status != 200:
        raise KiwoomError("Supabase 읽기 실패 (HTTP %s) %s" % (status, _msg_of(j)), stage="supabase")
    return j


def sb_patch(url, key, query, body):
    status, _h, j = http_json(
        url + "/rest/v1/" + query,
        "PATCH",
        dict(sb_headers(key), **{"Content-Type": "application/json", "Prefer": "return=minimal"}),
        body,
    )
    if status not in (200, 204):
        raise KiwoomError("Supabase 수정 실패 (HTTP %s) %s" % (status, _msg_of(j)), stage="supabase")
    return True


# ----------------------------------------------------------------------------- token 재사용
def token_cache_get():
    """만료 10분 전까지는 저장된 토큰을 그대로 쓴다(cron·watch 가 같은 토큰을 나눠 쓴다)."""
    try:
        j = json.loads(TOKEN_FILE.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    token = j.get("token")
    try:
        exp = float(j.get("expiresAt") or 0)
    except (TypeError, ValueError):
        return None
    return token if token and exp - 600 > time.time() else None


def token_cache_put(token, expires_dt, ttl_sec=6 * 3600):
    exp = time.time() + ttl_sec
    if expires_dt:
        try:
            exp = datetime.strptime(str(expires_dt), "%Y%m%d%H%M%S").replace(tzinfo=KST).timestamp()
        except ValueError:
            pass
    try:
        TOKEN_FILE.parent.mkdir(parents=True, exist_ok=True)
        TOKEN_FILE.write_text(json.dumps({"token": token, "expiresAt": exp}), encoding="utf-8")
        TOKEN_FILE.chmod(0o600)
    except OSError:
        pass
    return exp


# ----------------------------------------------------------------------------- 종목 목록(ka10099)
_STOCK_LIST = {"at": 0.0, "rows": []}


def norm_name(s):
    return re.sub(r"\s+", "", str(s or "")).upper()


def stock_list(token, max_age=12 * 3600, force=False):
    """코스피+코스닥 전 종목 [(code, name, market)] — 파일·메모리 12시간 캐시. 종목명→코드 해석용."""
    now = time.time()
    if not force and _STOCK_LIST["rows"] and now - _STOCK_LIST["at"] < max_age:
        return _STOCK_LIST["rows"]
    if not force:
        try:
            j = json.loads(STOCKLIST_FILE.read_text(encoding="utf-8"))
            at = float(j.get("at") or 0)
            rows = j.get("rows") or []
            if rows and now - at < max_age:
                _STOCK_LIST.update(at=at, rows=rows)
                return rows
        except (OSError, ValueError):
            pass

    rows, errors = {}, []
    for mrkt_tp, market in (("0", "KOSPI"), ("10", "KOSDAQ")):
        cont, key = "N", ""
        try:
            for _page in range(10):
                headers = {"cont-yn": "Y", "next-key": key} if (cont == "Y" and key) else None
                j, h = kiwoom_call("ka10099", "/api/dostk/stkinfo", {"mrkt_tp": mrkt_tp}, token,
                                   extra_headers=headers)
                for it in (j.get("list") or []):
                    if not isinstance(it, dict):
                        continue
                    code = str(it.get("code") or "").strip()
                    if code:
                        rows[code] = [code, it.get("name") or code, market]
                cont = str((h or {}).get("cont-yn") or "N").upper()
                key = str((h or {}).get("next-key") or "")
                if cont != "Y" or not key:
                    break
                time.sleep(API_SLEEP)
        except KiwoomError as e:
            errors.append("%s: %s" % (market, e))
            if _is_auth_error(e):
                raise
        time.sleep(API_SLEEP)

    if not rows:
        raise KiwoomError("종목 목록을 받지 못했습니다 — %s" % ("; ".join(errors) or "응답 없음"),
                          stage="resolve")
    out = sorted(rows.values(), key=lambda r: r[0])
    _STOCK_LIST.update(at=now, rows=out)
    try:
        STOCKLIST_FILE.parent.mkdir(parents=True, exist_ok=True)
        STOCKLIST_FILE.write_text(json.dumps({"at": now, "rows": out}, ensure_ascii=False),
                                  encoding="utf-8")
    except OSError:
        pass
    return out


def _num_of(v):
    try:
        return float(v or 0)
    except (TypeError, ValueError):
        return 0.0


# ----------------------------------------------------------------------------- 종목 마스터
# stocks_master.json — 진단 탭 자동완성이 쓰는 코스피·코스닥 전 종목.
#   [[코드, 이름, 시장, 업종명], …] · 갱신은 `--build-master`(키움 ka10099) 또는 `--naver`(키움 없이).
#   · ka10099 는 list[].code / name / marketName / upName 을 준다 — 업종명이 응답에 있다.
#   · 키움 IP 제한(8050)으로 로컬에서 못 부르면 네이버 금융으로 같은 모양을 만든다.
MASTER_MARKETS = (("0", "KOSPI"), ("10", "KOSDAQ"))


def build_master_kiwoom(token):
    """ka10099 — 코스피·코스닥 전 종목 [코드, 이름, 시장, 업종명]. cont-yn/next-key 로 끝까지 받는다."""
    rows, errors = {}, []
    for mrkt_tp, market in MASTER_MARKETS:
        cont, key, got = "N", "", 0
        try:
            for _page in range(30):
                headers = {"cont-yn": "Y", "next-key": key} if (cont == "Y" and key) else None
                j, h = kiwoom_call("ka10099", "/api/dostk/stkinfo", {"mrkt_tp": mrkt_tp}, token,
                                   extra_headers=headers)
                for it in (j.get("list") or []):
                    if not isinstance(it, dict):
                        continue
                    code = str(it.get("code") or "").strip()
                    name = str(it.get("name") or "").strip()
                    if not code or not name:
                        continue
                    up = str(it.get("upName") or "").strip()
                    rows[code] = [code, name, market, up]
                    got += 1
                cont = str((h or {}).get("cont-yn") or "N").upper()
                key = str((h or {}).get("next-key") or "")
                if cont != "Y" or not key:
                    break
                time.sleep(API_SLEEP)
            print("  · ka10099 %s %d종목" % (market, got))
        except KiwoomError as e:
            errors.append("%s: %s" % (market, e))
            if _is_auth_error(e):
                raise
        time.sleep(API_SLEEP)
    if not rows:
        raise KiwoomError("종목 마스터를 받지 못했습니다 — %s" % ("; ".join(errors) or "응답 없음"),
                          stage="master")
    return sorted(rows.values(), key=lambda r: r[0])


def _naver_json(path, tries=3):
    url = "https://m.stock.naver.com" + path
    last = None
    for i in range(max(1, tries)):
        try:
            status, _h, j = http_json(url, "GET", {"User-Agent": NAVER_UA,
                                                   "Referer": "https://m.stock.naver.com/"})
            if status == 200 and isinstance(j, (dict, list)):
                return j
            last = "HTTP %s" % status
        except KiwoomError as e:
            last = str(e)
        time.sleep(0.8 * (i + 1))
    raise KiwoomError("네이버 응답을 받지 못했습니다(%s) — %s" % (path, last), stage="naver")


def _naver_industry_groups():
    """업종 목록 [(no, 이름)] — m.stock.naver.com api/stocks/industry."""
    j = _naver_json("/api/stocks/industry?page=1&pageSize=100")
    groups = []
    for g in (j.get("groups") or []):
        try:
            no = int(g.get("no"))
        except (TypeError, ValueError):
            continue
        name = str(g.get("name") or "").strip()
        if no and name:
            groups.append((no, name))
    return groups


def _naver_industry_stocks(no, total=0):
    """업종 하나의 종목 [(코드, 이름, 시장)] — pageSize=100 으로 끝까지."""
    out, page = [], 1
    total = int(total or 0)
    while page <= 30:
        j = _naver_json("/api/stocks/industry/%d?page=%d&pageSize=100" % (no, page))
        batch = [x for x in (j.get("stocks") or []) if isinstance(x, dict)]
        if not batch:
            break
        for x in batch:
            code = str(x.get("itemCode") or "").strip()
            name = str(x.get("stockName") or "").strip()
            if not code or not name or str(x.get("stockEndType") or "") != "stock":
                continue
            out.append((code, name, "KOSDAQ" if str(x.get("sosok")) == "1" else "KOSPI"))
        total = int(j.get("totalCount") or total or 0)
        if (total and len(out) >= total) or len(batch) < 100:
            break
        page += 1
        time.sleep(0.25)
    return out


def build_master_naver():
    """네이버 금융으로 전 종목 + 업종명 — 키움 키·IP 등록 없이 돌릴 수 있는 같은 모양의 마스터."""
    rows, errors = {}, []
    groups = _naver_industry_groups()
    print("  · 네이버 업종 %d개" % len(groups))
    for i, (no, name) in enumerate(groups, 1):
        try:
            items = _naver_industry_stocks(no)
        except KiwoomError as e:
            errors.append("%s: %s" % (name, e))
            continue
        for code, nm, market in items:
            rows[code] = [code, nm, market, name]
        if i % 20 == 0:
            print("    … 업종 %d/%d · %d종목" % (i, len(groups), len(rows)))
        time.sleep(0.2)

    # 업종에 안 잡힌 종목(신규·관리종목 등)은 시장 목록으로 채운다 — 업종명은 빈 값.
    for market in ("KOSPI", "KOSDAQ"):
        page, added = 1, 0
        while page <= 60:
            j = _naver_json("/api/stocks/marketValue/%s?page=%d&pageSize=100" % (market, page))
            batch = [x for x in (j.get("stocks") or []) if isinstance(x, dict)]
            if not batch:
                break
            for x in batch:
                code = str(x.get("itemCode") or "").strip()
                name = str(x.get("stockName") or "").strip()
                if not code or not name or str(x.get("stockEndType") or "") != "stock":
                    continue
                if code in rows:
                    continue
                rows[code] = [code, name, market, ""]
                added += 1
            if len(batch) < 100:
                break
            page += 1
            time.sleep(0.25)
        print("  · %s 목록에서 업종 없는 종목 %d개 추가" % (market, added))
    if errors:
        print("::warning::업종 일부 실패 — %s" % "; ".join(errors[:3]))
    if not rows:
        raise KiwoomError("네이버에서 종목을 받지 못했습니다.", stage="naver")
    return sorted(rows.values(), key=lambda r: r[0])


def write_master(rows, source):
    """stocks_master.json 저장 — {"updatedAt", "source", "count", "rows"}."""
    payload = {
        "updatedAt": datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
        "source": source,
        "count": len(rows),
        "rows": rows,
    }
    MASTER_PATH.parent.mkdir(parents=True, exist_ok=True)
    MASTER_PATH.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
                           encoding="utf-8")
    return MASTER_PATH


def check_master(rows, required=("304100", "402030")):
    """필수 종목이 마스터에 있는지 확인 — 없으면 ValueError(배포 전에 눈에 띄게)."""
    codes = {r[0] for r in rows}
    missing = [c for c in required if c not in codes]
    if missing:
        raise ValueError("stocks_master.json 에 빠진 종목: %s" % ", ".join(missing))
    return True


def build_master(args, token=None):
    """`--build-master` — 키움(ka10099) 우선, 실패·--naver 면 네이버."""
    source, rows = "", []
    if not args.naver and token:
        try:
            rows = build_master_kiwoom(token)
            source = "kiwoom"
        except KiwoomError as e:
            print("::warning::ka10099 실패 — 네이버로 대체합니다. %s" % e)
            rows = []
    if not rows:
        rows = build_master_naver()
        source = "naver"

    check_master(rows)
    path = write_master(rows, source)
    print("  · %s 저장 — %d종목 (%s)" % (path, len(rows), source))
    for code in ("304100", "402030"):
        hit = next((r for r in rows if r[0] == code), None)
        print("    %s → %s" % (code, ("%s / %s" % (hit[1], hit[3] or "업종 없음")) if hit else "없음"))
    return 0


def _all_stocks_list(all_stocks):
    """allStocks → [(code, name, market, 거래대금)] — 배열·딕셔너리 둘 다 받는다.

    배열 모양: [코드, 이름, 시장, 현재가, 등락률, 거래량, 섹터, 거래대금, 회전율]
    """
    out = []
    for a in all_stocks or []:
        if isinstance(a, (list, tuple)) and len(a) >= 2:
            code = str(a[0] or "").strip()
            if not code:
                continue
            value = a[7] if len(a) >= 8 else (a[5] if len(a) >= 6 else 0)
            out.append((code, str(a[1] or code), str(a[2] or ""), _num_of(value)))
        elif isinstance(a, dict):
            code = str(a.get("code") or a.get("ticker") or "").strip()
            if not code:
                continue
            value = a.get("value")
            if value is None:
                value = a.get("valueEok") or a.get("trdeValue") or 0
            out.append((code, str(a.get("name") or code), str(a.get("market") or ""), _num_of(value)))
    return out


def _streak_targets(streak, limit=TOP_STREAK):
    """기관·외인 연속 순매수(순매도는 음수) → [(code, name)] — 연속이 긴 순."""
    rows = []
    for code, v in ((streak or {}).get("stocks") or {}).items():
        if not isinstance(v, dict):
            continue
        frgn = v.get("frgnStreak") or 0
        inst = v.get("instStreak") or 0
        if frgn <= 0 and inst <= 0:
            continue
        score = (v.get("dualStreak") or 0) * 10 + frgn + inst
        rows.append((score, str(code).strip(), v.get("name") or code))
    rows.sort(key=lambda r: -r[0])
    return [(c, n) for _s, c, n in rows[:limit] if c]


def dedupe_targets(targets, max_count=MAX_TARGETS):
    """중복 제거 — 앞에 온 종류(관찰 → 특징 → 수급 …)를 먼저 남긴다."""
    seen, unique = set(), []
    for t in targets:
        code = str(t.get("code") or "").strip()
        if not code or code in seen:
            continue
        seen.add(code)
        unique.append(t)
    return unique[:max_count]


def load_targets(url, key, codes_arg):
    """자동 수집 대상 — 관찰 5선 · 특징주 · 거래대금 상위 30 · 연속 수급 10 (중복 제거, 최대 50).

    Supabase `market_days`(비공개 원본) 한 줄에서 모든 목록을 읽는다.
    조건식 포착 종목(`scannersEncrypted`)은 AES 로 잠겨 있어 서버에서 열 수 없다 — 대신
    공개된 `investorStreak`(기관·외인 연속 순매수)과 장중 순매수 상위를 함께 쓴다.
    """
    targets, trade_date = [], None
    if codes_arg:
        for code in codes_arg:
            targets.append({"code": code, "name": code, "market": "", "kind": "직접", "rank": None})
        return targets, None

    if url and key:
        try:
            rows = sb_get(url, key, "market_days?select=date,payload&order=date.desc&limit=1")
            if rows:
                payload = rows[0].get("payload") or {}
                trade_date = rows[0].get("date") or payload.get("date")
                for i, w in enumerate(payload.get("watchlist") or [], 1):
                    code = str(w.get("ticker") or "").strip()
                    if code:
                        targets.append({
                            "code": code, "name": w.get("name") or code,
                            "market": w.get("market") or "", "kind": "관찰",
                            "rank": w.get("rank") or i,
                        })
                for i, s in enumerate(payload.get("featuredStocks") or [], 1):
                    code = str(s.get("code") or "").strip()
                    if code:
                        targets.append({
                            "code": code, "name": s.get("name") or code,
                            "market": s.get("market") or "", "kind": "특징",
                            "rank": i, "theme": s.get("theme") or "",
                        })
                # 거래대금 상위 30 — allStocks 는 [코드, 이름, 시장, …, 거래대금] 배열
                top = sorted(_all_stocks_list(payload.get("allStocks")), key=lambda r: -r[3])
                for i, (code, name, market, _value) in enumerate(top[:TOP_ALLSTOCKS], 1):
                    targets.append({"code": code, "name": name, "market": market,
                                    "kind": "수급", "rank": i})
                for i, (code, name) in enumerate(_streak_targets(payload.get("investorStreak")), 1):
                    targets.append({"code": code, "name": name, "market": "",
                                    "kind": "연속수급", "rank": i})
        except KiwoomError as e:
            print("::warning::market_days 종목 목록을 읽지 못했습니다 — %s" % e)

    if not targets:
        # 마지막 수단 — 저장소의 공개 data.json(특징주 + 거래대금 상위).
        try:
            data = json.loads(DATA_PATH.read_text(encoding="utf-8"))
            if isinstance(data, list) and data:
                payload = data[0]
                trade_date = payload.get("date") or trade_date
                for i, s in enumerate(payload.get("featuredStocks") or [], 1):
                    code = str(s.get("code") or "").strip()
                    if code:
                        targets.append({
                            "code": code, "name": s.get("name") or code,
                            "market": s.get("market") or "", "kind": "특징", "rank": i,
                        })
                top = sorted(_all_stocks_list(payload.get("allStocks")), key=lambda r: -r[3])
                for i, (code, name, market, _value) in enumerate(top[:TOP_ALLSTOCKS], 1):
                    targets.append({"code": code, "name": name, "market": market,
                                    "kind": "수급", "rank": i})
        except (OSError, ValueError):
            pass

    if not targets:
        targets = [{"code": "005930", "name": "삼성전자", "market": "KOSPI", "kind": "기본", "rank": 1}]

    return dedupe_targets(targets), trade_date


def ranking_targets(rankings, per_investor=3):
    """장중 순매수 상위(ka10065)에 올라온 종목 — 투자자별 상위 몇 개씩 수집 대상에 더한다."""
    out = []
    for box in (rankings or {}).values():
        for it in (box.get("items") or [])[:per_investor]:
            code = str(it.get("code") or "").strip()
            if code:
                out.append({"code": code, "name": it.get("name") or code, "market": "",
                            "kind": "순매수상위", "rank": None, "theme": ""})
    return out


def load_previous(url, key):
    if not url or not key:
        return None
    try:
        rows = sb_get(url, key, "kiwoom_flow?select=trade_date,payload&order=as_of.desc&limit=1")
        return rows[0] if rows else None
    except KiwoomError:
        return None


def recent_ok_snapshot(url, key, minutes=30):
    """최근 N분 안에 정상 동기화가 있었는지 — 다른 실행(고정 IP 서버)의 성공을 실패로 덮지 않는다."""
    if not url or not key:
        return False
    try:
        rows = sb_get(url, key, "kiwoom_flow?select=as_of,status&order=as_of.desc&limit=1")
        if not rows or rows[0].get("status") != "ok":
            return False
        ts = str(rows[0].get("as_of") or "").replace("Z", "+00:00")
        when = datetime.fromisoformat(ts)
        if when.tzinfo is None:
            when = when.replace(tzinfo=timezone.utc)
        return (datetime.now(timezone.utc) - when).total_seconds() < minutes * 60
    except (KiwoomError, ValueError):
        return False


def _is_missing_table(e):
    msg = str(e)
    return any(x in msg for x in ("PGRST205", "Could not find the table", "42P01", "does not exist"))


def save_snapshot(url, key, snapshot):
    status, _h, j = http_json(
        url + "/rest/v1/kiwoom_flow",
        "POST",
        dict(sb_headers(key), **{"Content-Type": "application/json", "Prefer": "return=minimal"}),
        snapshot,
    )
    if status not in (200, 201, 204):
        raise KiwoomError("Supabase 저장 실패 (HTTP %s) %s" % (status, _msg_of(j)), stage="supabase")
    # 보관 기간이 지난 스냅샷은 지운다(실패해도 수집 결과에는 영향 없음).
    cutoff = (datetime.now(timezone.utc) - timedelta(days=KEEP_DAYS)).strftime("%Y-%m-%dT%H:%M:%SZ")
    try:
        http_json(
            url + "/rest/v1/kiwoom_flow?as_of=lt." + cutoff,
            "DELETE",
            dict(sb_headers(key), **{"Prefer": "return=minimal"}),
        )
    except KiwoomError:
        pass


# ----------------------------------------------------------------------------- collect
def resolve_stock(token, query):
    """'005930' · '삼성전자' · '삼성' → {code, name, market}. 모으면 KiwoomError(stage='resolve')."""
    q = str(query or "").strip()
    if not q:
        raise KiwoomError("종목코드나 종목명을 넣어 주세요.", stage="resolve")
    if re.fullmatch(r"[0-9A-Za-z]{6}", q):
        code = q.upper()
        try:
            for c, n, m in stock_list(token):
                if c == code:
                    return {"code": c, "name": n, "market": m}
        except KiwoomError:
            pass
        return {"code": code, "name": code, "market": ""}
    nq = norm_name(q)
    rows = stock_list(token)
    for c, n, m in rows:
        if norm_name(n) == nq:
            return {"code": c, "name": n, "market": m}
    part = [r for r in rows if nq in norm_name(r[1])]
    if len(part) == 1:
        return {"code": part[0][0], "name": part[0][1], "market": part[0][2]}
    if part:
        names = ", ".join("%s(%s)" % (r[1], r[0]) for r in part[:6])
        raise KiwoomError("'%s' 로 여러 종목이 있습니다 — 6자리 코드로 넣어 주세요: %s" % (q, names),
                          stage="resolve")
    raise KiwoomError("'%s' 종목을 찾지 못했습니다 — 6자리 코드로 넣어 주세요." % q, stage="resolve")


def lookup_stock(token, query, days=LOOKUP_DAYS, today=None):
    """한 종목의 최근 N거래일 투자자별 순매수 + 누적 합계 — 키움 [0796] 과 같은 모양.

    ka10059 는 dt 부터 과거로 일자별 행을 돌려준다. 20행이 다 오지 않으면
    직전 영업일로 거슬러 올라가며 한 번씩 더 부른다(주말·휴일 건너뜀).
    """
    st = resolve_stock(token, query)
    end = today or datetime.now(KST).date()
    while end.weekday() >= 5:           # 주말이면 직전 금요일부터
        end -= timedelta(days=1)
    merged = {}

    def add(rows):
        for r in rows:
            if r.get("dt") and r.get("date"):
                merged[r["dt"]] = r

    add(stock_rows(token, st["code"], end))
    if len(merged) < days:
        for d in business_days_back(end, days + 8):
            if len(merged) >= days or d > end:
                continue
            if ymd(d) in merged:
                continue
            try:
                add(stock_rows(token, st["code"], d))
            except KiwoomError as e:
                if _is_auth_error(e):
                    raise
                print("   · %s %s 보충 실패 — %s" % (st["code"], iso_date(d), e))
            time.sleep(API_SLEEP)

    rows = sorted(merged.values(), key=lambda r: r["dt"])[-max(1, days):]
    total = {k: sum((r.get(k) or 0) for r in rows) for k in FLOW_KEYS}
    return {
        "ok": True,
        "code": st["code"],
        "name": st["name"],
        "market": st["market"],
        "days": len(rows),
        "rows": rows,
        "sum": total if rows else None,
        "today": rows[-1] if rows else None,
        "asOf": datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
        "unit": "백만원",
    }


def print_lookup(res):
    """터미널 확인용 표 — admin.html 이 그리는 것과 같은 열"""
    rows = res.get("rows") or []
    if not rows:
        print("  행이 없습니다.")
        return
    print("  %s %s (%s) · 최근 %d거래일 · 단위 백만원" % (res.get("code"), res.get("name"),
                                                 res.get("market") or "-", res.get("days")))
    head = "%s %10s %9s %9s %9s %9s %9s %7s %9s %9s %9s" % (
        "일자", "종가", "대비", "개인", "외국인", "기관계", "금융투자", "보험", "투신", "연기금", "사모")
    print("  " + head)
    tot = res.get("sum") or {}
    print("  %s %10s %9s %9s %9s %9s %9s %7s %9s %9s %9s" % (
        "누적", "", "",
        *[_fmt(tot.get(k)) for k in ("ind", "frgn", "orgn", "fnnc", "insrnc", "invtrt", "penfnd", "samo")]))
    for r in rows:
        print("  %s %10s %9s %9s %9s %9s %9s %7s %9s %9s %9s" % (
            r.get("date") or r.get("dt"),
            ("%d" % r["price"]) if r.get("price") is not None else "-",
            _fmt(r.get("diff")),
            *[_fmt(r.get(k)) for k in ("ind", "frgn", "orgn", "fnnc", "insrnc", "invtrt", "penfnd", "samo")]))


# ----------------------------------------------------------------------------- collect
def previous_recent(prev, code):
    """직전 스냅샷에서 이 종목의 일자별 행을 꺼낸다 — 장중 재수집 때 5일을 다시 안 부르려고."""
    if not prev:
        return []
    payload = prev.get("payload") or {}
    for s in payload.get("stocks") or []:
        if str(s.get("code")) == str(code):
            rows = []
            for r in s.get("days") or []:
                if isinstance(r, dict) and r.get("dt"):
                    rows.append(r)
            return rows
    return []


def collect_stock(token, target, trade_date, days, prev):
    code = target["code"]
    merged = {}

    def add(rows):
        for r in rows:
            if r.get("dt") and r.get("date"):
                merged[r["dt"]] = r

    add(stock_rows(token, code, trade_date))

    for r in previous_recent(prev, code):
        # 직전 스냅샷 행은 숫자 키가 모두 있어야 한다(옛 형식 방어)
        if all(k in r for k in FLOW_KEYS):
            merged.setdefault(r["dt"], r)

    # 5일이 안 차면 직전 영업일을 거슬러 올라가며 채운다(주말 제외, 최대 days-1회).
    if len(merged) < days:
        for d in business_days_back(trade_date, days + 3):
            if len(merged) >= days:
                break
            if ymd(d) in merged or d > trade_date:
                continue
            try:
                add(stock_rows(token, code, d))
            except KiwoomError as e:
                print("   · %s %s 보충 실패 — %s" % (code, iso_date(d), e))
                if "HTTP 429" in str(e):
                    time.sleep(1.0)
            time.sleep(API_SLEEP)
            if ymd(d) == ymd(trade_date):
                continue

    recent = sorted(merged.values(), key=lambda r: r["dt"])[-days:]
    today = next((r for r in recent if r["dt"] == ymd(trade_date)), None)
    if today is None and recent:
        today = recent[-1]          # 휴장일 등 — 마지막 거래일 행을 그대로 쓰고 날짜로 표시
    total = {k: 0 for k in FLOW_KEYS}
    for r in recent:
        for k in FLOW_KEYS:
            if isinstance(r.get(k), int):
                total[k] += r[k]
    return {
        "code": code,
        "name": target.get("name") or code,
        "market": target.get("market") or "",
        "kind": target.get("kind") or "",
        "rank": target.get("rank"),
        "theme": target.get("theme") or "",
        "today": today,
        "recentDays": len(recent),
        "sum": total if recent else None,
        "days": [
            {k: r.get(k) for k in ("dt", "date", "price", "diff", "chgPct") + FLOW_KEYS}
            for r in recent
        ],
    }


def collect_rankings(token):
    out, errors = {}, {}
    for key, orgn_tp, label in RANK_INVESTORS:
        try:
            j, _h = kiwoom_call(
                "ka10065",
                "/api/dostk/rkinfo",
                {"trde_tp": "1", "mrkt_tp": "000", "orgn_tp": orgn_tp, "amt_qty_tp": "1"},
                token,
            )
            items = []
            for r in (j.get("opmr_invsr_trde_upper") or [])[:12]:
                if not isinstance(r, dict):
                    continue
                items.append({
                    "code": str(r.get("stk_cd") or ""),
                    "name": r.get("stk_nm") or "",
                    "net": num(r.get("netslmt")),
                    "buy": num(r.get("buy_qty")),
                    "sell": num(r.get("sel_qty")),
                })
            out[key] = {"label": label, "items": items}
        except KiwoomError as e:
            errors[key] = str(e)
        time.sleep(API_SLEEP)
    return out, errors


def _is_auth_error(e):
    """토큰·앱키·IP 문제면 나머지 종목을 더 불러도 같은 실패다."""
    msg = str(e)
    return e.stage == "token" or any(
        token in msg for token in ("HTTP 401", "HTTP 403", "IP ", "IP주소", "IP 주소",
                                   "인증", "앱키", "토큰", "return_code=8005", "return_code=8006"))


def collect(token, targets, trade_date, days, prev, rankings=None, rank_errors=None):
    stocks, failed = [], []
    for i, t in enumerate(targets, 1):
        try:
            s = collect_stock(token, t, trade_date, days, prev)
            stocks.append(s)
            td = s.get("today") or {}
            print("  [%d/%d] %s %s — %s · 투신 %s · 사모 %s" % (
                i, len(targets), t["code"], s["name"], td.get("date") or "행 없음",
                _fmt(td.get("invtrt")), _fmt(td.get("samo"))))
        except KiwoomError as e:
            failed.append({"code": t["code"], "name": t.get("name"), "error": str(e)})
            print("  [%d/%d] %s %s — 실패: %s" % (i, len(targets), t["code"], t.get("name"), e))
            if _is_auth_error(e):
                # 인증·IP 문제면 나머지 종목도 같은 결과다 — 더 부르지 않는다.
                for rest in targets[i:]:
                    failed.append({"code": rest["code"], "name": rest.get("name"),
                                   "error": "건너뜀 — %s" % e})
                break
        time.sleep(API_SLEEP)
    if rankings is None:
        rankings, rank_errors = collect_rankings(token)
    return stocks, failed, rankings or {}, rank_errors or {}


def _fmt(v):
    return "-" if v is None else "%+d" % v


def _short(v, n=160):
    if v is None:
        return ""
    s = v if isinstance(v, str) else json.dumps(v, ensure_ascii=False)
    return s.replace("\n", " ").replace("\r", " ")[:n]


def lookup_finish(url, key, row_id, *, status, result=None, error=None, code=None, name=None):
    """kiwoom_lookup 한 행의 상태를 바꿔 쓴다(status/result/error/code/name)."""
    body = {"status": status,
            "updated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
    if result is not None:
        body["result"] = result
    if error is not None:
        body["error"] = str(error)[:500]
    if code:
        body["code"] = str(code)
    if name:
        body["name"] = str(name)
    return sb_patch(url, key, "kiwoom_lookup?id=eq.%d" % int(row_id), body)


def _age_min(iso):
    """created_at(ISO) → 지난 시간(분). 해석하지 못하면 0."""
    try:
        when = datetime.fromisoformat(str(iso).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return 0.0
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    return max(0.0, (datetime.now(timezone.utc) - when).total_seconds() / 60.0)


def diag_finish(url, key, row_id, *, status, result=None, error=None):
    """diag_lookup 한 행의 상태를 바꿔 쓴다 — 공개 큐에는 시세·일봉만 들어간다."""
    body = {"status": status,
            "updated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
    if result is not None:
        body["result"] = result
    if error is not None:
        body["error"] = str(error)[:500]
    return sb_patch(url, key, "diag_lookup?id=eq.%d" % int(row_id), body)


def basic_info(token, code):
    """ka10001 — 주식기본정보: 현재가·등락률·거래량·시가총액(억원). 수급·계좌 필드는 없다."""
    j, _h = kiwoom_call("ka10001", "/api/dostk/stkinfo", {"stk_cd": code}, token)
    price = num(j.get("cur_prc"))
    return {
        "code": str(j.get("stk_cd") or code).strip(),
        "name": str(j.get("stk_nm") or "").strip(),
        "price": abs(price) if price is not None else None,
        "chg": fnum(j.get("flu_rt")),
        "sig": str(j.get("pre_sig") or "").strip(),
        "qty": num(j.get("trde_qty")),
        "capEok": _num_of(j.get("mac")),
    }


def daily_chart(token, code, days=DIAG_BARS, base=None):
    """ka10081 — 일봉 [시가, 고가, 저가, 종가] 최근 N개(오름차순) + 마지막 봉의 거래대금(백만원)."""
    d = base or datetime.now(KST).date()
    while d.weekday() >= 5:
        d -= timedelta(days=1)
    j, _h = kiwoom_call("ka10081", "/api/dostk/chart",
                        {"stk_cd": code, "base_dt": ymd(d), "upd_stkpc_tp": "1"}, token)
    rows = [r for r in (j.get("stk_dt_pole_chart_qry") or []) if isinstance(r, dict) and r.get("dt")]
    rows.sort(key=lambda r: str(r.get("dt")))
    bars, dates = [], []
    for r in rows[-max(2, days):]:
        o, h, l, c = (num(r.get("open_pric")), num(r.get("high_pric")),
                      num(r.get("low_pric")), num(r.get("cur_prc")))
        if None in (o, h, l, c):
            continue
        bars.append([abs(o), abs(h), abs(l), abs(c)])
        dates.append(str(r.get("dt")))
    last = rows[-1] if rows else {}
    return {
        "bars": bars,
        "dates": dates,
        "lastDt": str(last.get("dt") or ""),
        "lastValueM": num(last.get("trde_prica")),   # 백만원
        "lastQty": num(last.get("trde_qty")),
    }


def lookup_diag(token, row):
    """`diag_lookup` 한 건 → 진단 카드에 필요한 값만.

    ka10001(현재가·등락률·시가총액·거래량) + ka10081(일봉), 업종명은 마스터에서 받고
    비어 있으면 ka10100(종목정보) 으로 한 번만 더 본다.
    **개인 계좌·투자자별 순매수 같은 비공개 값은 여기에 절대 넣지 않는다.**
    """
    code = str(row.get("code") or "").strip().upper()
    query = str(row.get("query") or "").strip()
    if re.fullmatch(r"[0-9A-Za-z]{6}", query or ""):
        code = code or query.upper()
    if not code:
        st = resolve_stock(token, query)
        code = st["code"]
    info = basic_info(token, code)
    time.sleep(API_SLEEP)
    chart = daily_chart(token, code)

    sector = str(row.get("sector") or "").strip()
    market = ""
    if not sector:
        try:
            j, _h = kiwoom_call("ka10100", "/api/dostk/stkinfo", {"stk_cd": code}, token)
            sector = str(j.get("upName") or "").strip()
            market = str(j.get("marketName") or "").strip()
        except KiwoomError as e:
            print("   · %s 업종명 조회 생략 — %s" % (code, e))

    name = info.get("name") or str(row.get("name") or "").strip() or code
    value_m = chart.get("lastValueM")
    if not value_m and info.get("price") and info.get("qty"):
        value_m = info["price"] * info["qty"] / 1_000_000.0     # 원 / 백만
    value_eok = round((value_m or 0) / 100.0, 1)                # 백만원 → 억원
    cap = round(info.get("capEok") or 0, 0)
    return {
        "ok": True,
        "code": code,
        "name": name,
        "market": market,
        "sector": sector,
        "price": info.get("price"),
        "chg": info.get("chg"),
        "sig": info.get("sig") or "",
        "valueEok": value_eok,
        "capEok": cap,
        "turn": round(value_eok / cap * 100, 2) if cap else None,   # 시총 대비 회전율(%)
        "bars": chart.get("bars") or [],
        "barDates": chart.get("dates") or [],
        "lastDt": chart.get("lastDt") or "",
        "unit": "원",
        "src": "kiwoom",
        "asOf": datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
    }


def watch_lookup(url, key, app_key, app_secret, *, interval=1.5, once=False):
    """`kiwoom_lookup` · `diag_lookup` 의 pending 을 집어 값을 채운다.

    · kiwoom_lookup — admin.html `🔍 아무 종목 실시간 조회` → 20거래일 투자자별 순매수
    · diag_lookup   — index.html `진단` 탭의 599종목 밖 종목 → ka10001+ka10081 시세·일봉만(v1.44)
    1초 폴링이라 응답은 보통 2~4초. SIGTERM 으로 끝나면 systemd 가 Restart=always 로 다시 올린다.
    """
    if not key:
        print("::error::SUPABASE_SERVICE_KEY 가 없어 조회 큐를 읽을 수 없습니다.")
        return 2

    state = {"token": token_cache_get()}

    def token(force=False):
        if force or not state["token"]:
            t, exp, _m = issue_token(app_key, app_secret)
            token_cache_put(t, exp)
            state["token"] = t
        return state["token"]

    print("실시간 조회 큐 감시 시작 — %s · %.1fs 간격 · 최근 %d거래일" % (url, interval, LOOKUP_DAYS))
    print("  · 진단 큐(diag_lookup)도 함께 감시 — ka10001 + ka10081 만 (수급·계좌 없음)")
    last_clean = 0.0
    idle = 0
    fails = 0
    diag_fails = 0
    while True:
        try:
            rows = sb_get(url, key, "kiwoom_lookup?select=id,code,name,created_at&status=eq.pending"
                                       "&order=id.asc&limit=4") or []
            fails = 0
        except KiwoomError as e:
            fails += 1
            if fails in (1, 5, 20):
                print("::warning::조회 큐를 읽지 못했습니다 — %s%s" % (
                    e, " (supabase/kiwoom_lookup.sql 을 실행했는지 확인)" if fails == 1 else ""))
            rows = []

        for row in rows:
            if _age_min(row.get("created_at")) > LOOKUP_WAIT_MIN:
                continue                      # 오래된 큐는 새 요청으로 본다(아래에서 error 정리)
            query = str(row.get("name") or row.get("code") or "").strip()
            for attempt in (0, 1):
                try:
                    res = lookup_stock(token(force=attempt > 0), query, days=LOOKUP_DAYS)
                    lookup_finish(url, key, row["id"], status="done", result=res, error="",
                                  code=res["code"], name=res["name"])
                    print("  · #%s %s %s — %d거래일" % (row["id"], res["code"], res["name"], res["days"]))
                    idle = 0
                    break
                except KiwoomError as e:
                    if attempt == 0 and _is_auth_error(e):
                        print("   · 토큰 재발급 후 재시도 — %s" % e)
                        continue
                    print("   · #%s 실패 — %s" % (row["id"], e))
                    try:
                        lookup_finish(url, key, row["id"], status="error", error=e)
                    except KiwoomError as se:
                        print("::warning::%s" % se)
                    break

        # 진단 큐(diag_lookup) — 599종목 밖 종목의 실시간 진단 카드 (v1.44)
        drows = []
        try:
            drows = sb_get(url, key, "diag_lookup?select=id,query,code,name,sector,created_at"
                                       "&status=eq.pending&order=id.asc&limit=3") or []
            diag_fails = 0
        except KiwoomError as e:
            diag_fails += 1
            if diag_fails in (1, 20):
                print("::warning::진단 큐를 읽지 못했습니다 — %s%s" % (
                    e, " (supabase/diag_lookup.sql 을 실행했는지 확인)" if diag_fails == 1 else ""))
        for row in drows:
            if _age_min(row.get("created_at")) > LOOKUP_WAIT_MIN:
                continue
            for attempt in (0, 1):
                try:
                    res = lookup_diag(token(force=attempt > 0), row)
                    diag_finish(url, key, row["id"], status="done", result=res, error="")
                    print("  · 진단 #%s %s %s — %s원 %s · 일봉 %d" % (
                        row["id"], res["code"], res["name"], res.get("price"),
                        ("%+.2f%%" % res["chg"]) if res.get("chg") is not None else "-",
                        len(res.get("bars") or [])))
                    idle = 0
                    break
                except KiwoomError as e:
                    if attempt == 0 and _is_auth_error(e):
                        print("   · 토큰 재발급 후 재시도 — %s" % e)
                        continue
                    print("   · 진단 #%s 실패 — %s" % (row["id"], e))
                    try:
                        diag_finish(url, key, row["id"], status="error", error=e)
                    except KiwoomError as se:
                        print("::warning::%s" % se)
                    break

        # 5분이 넘은 pending 은 error 로 정리한다(서비스가 꺼져 있던 때 쌓인 것).
        if time.time() - last_clean > 60:
            last_clean = time.time()
            try:
                stale = sb_get(url, key, "kiwoom_lookup?select=id,created_at&status=eq.pending"
                                           "&order=id.asc&limit=20") or []
                for row in stale:
                    if _age_min(row.get("created_at")) > LOOKUP_STALE_MIN:
                        lookup_finish(url, key, row["id"], status="error",
                                      error="시간 초과 — 실시간 조회 서비스(kiwoom-lookup)가 응답하지 않았습니다.")
                        print("   · #%s 시간 초과 정리" % row["id"])
            except KiwoomError as e:
                print("::warning::%s" % e)
            if diag_fails == 0:
                try:
                    stale = sb_get(url, key, "diag_lookup?select=id,created_at&status=eq.pending"
                                               "&order=id.asc&limit=20") or []
                    for row in stale:
                        if _age_min(row.get("created_at")) > LOOKUP_STALE_MIN:
                            diag_finish(url, key, row["id"], status="error",
                                        error="시간 초과 — 키움 실시간 조회 서비스가 응답하지 않았습니다.")
                except KiwoomError:
                    pass

        if once:
            return 0
        if not rows and not drows:
            idle += 1
            if idle % 240 == 0:              # 6분마다 한 줄 — 로그를 짧게 유지
                print("  · 대기 중 — %s" % datetime.now(KST).strftime("%H:%M:%S"))
        # 큐를 못 읽는 동안(SQL 미실행 등)은 간격을 늘려 로그가 쌓이지 않게 한다
        delay = max(0.5, interval) if not fails else min(15.0, max(0.5, interval) * (2 ** min(fails, 4)))
        time.sleep(delay)


# ----------------------------------------------------------------------------- main
def main(argv=None):
    ap = argparse.ArgumentParser(description="키움 REST 세부 수급 → Supabase (관리자 전용)")
    ap.add_argument("--test", action="store_true", help="토큰·ka10059·ka10065 1회씩만 확인하고 저장하지 않는다")
    ap.add_argument("--codes", default="", help="쉼표로 구분한 종목코드 (비우면 관찰·특징·거래대금·연속수급)")
    ap.add_argument("--days", type=int, default=5, help="합계 일수 (기본 5)")
    ap.add_argument("--no-save", action="store_true", help="Supabase 에 저장하지 않는다")
    ap.add_argument("--dry-run", action="store_true", help="수집만 하고 결과 JSON 을 출력한다")
    ap.add_argument("--watch-lookup", action="store_true", help="kiwoom_lookup · diag_lookup 큐를 상시 감시하며 실시간 조회를 처리한다")
    ap.add_argument("--watch-hot", action="store_true", help="ka00198 조회 순위를 평일 08:00~20:00 60초마다 수집한다")
    ap.add_argument("--build-master", action="store_true", help="stocks_master.json(전 종목·업종)을 만들고 저장한다")
    ap.add_argument("--naver", action="store_true", help="--build-master 를 네이버 금융으로 만든다(키움 키·IP 등록 불필요)")
    ap.add_argument("--lookup", default="", help="한 종목(코드·종목명) 최근 20거래일 표를 터미널에 찍는다")
    ap.add_argument("--lookup-days", type=int, default=LOOKUP_DAYS, help="실시간 조회 일수 (기본 20)")
    ap.add_argument("--interval", type=float, default=1.5, help="--watch-lookup 폴링 간격(초, 기본 1.5)")
    ap.add_argument("--once", action="store_true", help="--watch-lookup 을 한 바퀴만 돌린다")
    args = ap.parse_args(argv)

    app_key = (os.environ.get("KIWOOM_APP_KEY") or "").strip()
    app_secret = (os.environ.get("KIWOOM_APP_SECRET") or "").strip()

    # 0-a) 종목 마스터 빌드(--build-master) — --naver 면 키 없이도 된다 --------------------
    if args.build_master:
        token = None
        if not args.naver:
            if not app_key or not app_secret:
                print("::warning::KIWOOM_APP_KEY / KIWOOM_APP_SECRET 이 없어 네이버로 마스터를 만듭니다.")
            else:
                try:
                    token, expires, _m = issue_token(app_key, app_secret)
                    token_cache_put(token, expires)
                    print("  · au10001 토큰 발급 OK (만료 %s)" % (expires or "-"))
                except KiwoomError as e:
                    print("::warning::토큰 발급 실패 — 네이버로 대체합니다. %s" % e)
        print("종목 마스터 생성 — %s" % ("네이버 금융" if not token else "키움 ka10099"))
        try:
            return build_master(args, token)
        except (KiwoomError, ValueError) as e:
            print("::error::%s" % e)
            return 1

    if not app_key or not app_secret:
        print("::error::KIWOOM_APP_KEY / KIWOOM_APP_SECRET 이 없습니다.")
        return 2

    sb_url, sb_key = supabase_config()
    now = datetime.now(KST)
    started = datetime.now(timezone.utc)

    # 0) 실시간 조회 큐 감시 -------------------------------------------------------
    if args.watch_lookup:
        return watch_lookup(sb_url, sb_key, app_key, app_secret,
                            interval=max(0.5, args.interval), once=args.once)

    # 0-2) 실시간 인기 1분 감시(--watch-hot) ------------------------------------
    if args.watch_hot:
        return watch_hot(sb_url, sb_key, app_key, app_secret,
                         interval=HOT_INTERVAL, once=args.once)

    print("키움 REST 세부 수급 동기화 — %s KST" % now.strftime("%Y-%m-%d %H:%M:%S"))
    print("  · 키: 설정됨 (App Key %d자 · Secret %d자)" % (len(app_key), len(app_secret)))

    # 1) 토큰 -------------------------------------------------------------------
    if args.test:
        print("  · 연결 진단 (GET /)")
        try:
            st, rh, b = http_json("https://api.ipify.org?format=json", "GET", {})
            print("    egress IP: %s" % (_short(b, 80)))
        except KiwoomError as e:
            print("    egress IP 확인 실패: %s" % e)
        for label, ua in (("browser", UA_DEFAULT), ("urllib", "Python-urllib/3.12")):
            try:
                st, rh, b = http_json(BASE + "/", "GET", {"User-Agent": ua})
                print("    [%s] HTTP %s · %s · %s" % (label, st, rh.get("content-type") or "?", _short(b)))
            except KiwoomError as e:
                print("    [%s] %s" % (label, e))

    token = expires = msg = None
    token_err = None
    if not args.test:
        token = token_cache_get()
        if token:
            print("  · 저장된 토큰 재사용(만료 전) — %s" % TOKEN_FILE)
    uas = [] if token else ([UA_DEFAULT, "curl/8.5.0"] if args.test else [UA_DEFAULT])
    for ua in uas:
        try:
            token, expires, msg = issue_token(app_key, app_secret, ua)
            print("  · au10001 토큰 발급 OK (만료 %s) %s" % (expires or "-", msg or ""))
            if not args.test:
                token_cache_put(token, expires)
            break
        except KiwoomError as e:
            token_err = e
            print("  · au10001 실패 (UA %s) — %s" % (ua.split("/")[0], e))
    if not token:
        print("::error::%s" % token_err)
        snapshot = {
            "as_of": started.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "trade_date": None,
            "status": "error",
            "error": str(token_err)[:600],
            "payload": {"stage": "token", "detail": getattr(token_err, "detail", None),
                        "warnings": ["토큰 발급 실패"]},
        }
        if not args.test and not args.no_save and sb_key:
            if recent_ok_snapshot(sb_url, sb_key):
                print("  · 최근 30분 안에 정상 동기화가 있어 이 실패를 저장하지 않습니다.")
                return 0
            try:
                save_snapshot(sb_url, sb_key, snapshot)
                print("  · 실패 상태를 Supabase 에 기록했습니다.")
            except KiwoomError as se:
                if _is_missing_table(se):
                    print("::warning::kiwoom_flow 표가 없습니다 — supabase/kiwoom_flow.sql 을 1회 실행해 주세요.")
                else:
                    print("::warning::%s" % se)
        # IP 미등록(8050)은 사용자가 고정 IP를 등록하기 전까지 매시 반복되는 정상적인 차단이다.
        # 자동 실행이 매시간 빨간불·메일을 만들지 않도록 sync 에서는 경고로 끝낸다(관리자 탭에는 실패로 보임).
        blocked_by_ip = "8050" in str(token_err) or "IP가 등록" in str(token_err)
        if blocked_by_ip and not args.test:
            print("::warning::키움 IP 미등록 — 고정 IP를 등록하면 다음 자동 실행부터 정상 수집됩니다.")
            return 0
        return 1

    # 1-1) 한 종목 20거래일 표 확인(--lookup) ------------------------------------
    if args.lookup:
        try:
            res = lookup_stock(token, args.lookup, days=max(1, args.lookup_days))
            print_lookup(res)
            return 0 if res.get("rows") else 1
        except KiwoomError as e:
            print("  · 조회 실패 — %s" % e)
            return 1

    # 1-2) 실시간 종목 조회 순위(ka00198) — 공개 `🏆 실시간 인기 종목` 카드 (v1.41) ------
    #   50종목 수집보다 먼저 받아 바로 저장한다 — 뒤에서 종목 수집이 실패해도 순위는 남는다.
    hot = None
    if args.test:
        try:
            hot = collect_hot_rank(token)
            top = hot["items"][:3]
            print("  · ka00198 조회 순위 %d종목 (qry_tp=%s · %s %s)" % (
                len(hot["items"]), hot["qryTp"], hot["dt"] or "-", hot["tm"] or "-"))
            if top:
                print("    상위 %s" % ", ".join("%s위 %s %s" % (x["rank"], x["name"],
                                                          ("%+.2f%%" % x["chgPct"]) if x.get("chgPct") is not None else "-") for x in top))
        except KiwoomError as e:
            print("  · ka00198 실패 — %s" % e)
    else:
        try:
            hot = collect_hot_rank(token)
            print("  · ka00198 조회 순위 %d종목 (qry_tp=%s · %s %s)" % (
                len(hot["items"]), hot["qryTp"], hot["dt"] or "-", hot["tm"] or "-"))
        except KiwoomError as e:
            hot = None
            print("::warning::ka00198 조회 순위를 받지 못했습니다 — %s" % e)
        if hot and hot["items"] and not args.no_save and not args.dry_run and sb_key:
            try:
                save_hot_rank(sb_url, sb_key, hot)
                print("  · Supabase kiwoom_hot_rank 저장 완료")
            except KiwoomError as e:
                if _is_missing_table(e):
                    print("::warning::kiwoom_hot_rank 표가 없습니다 — supabase/kiwoom_hot_rank.sql 을 "
                          "SQL Editor 에서 1회 실행해 주세요. (심플 탭 카드는 값이 없으면 숨김)")
                else:
                    print("::warning::%s" % e)
        elif hot and not hot["items"]:
            print("  · 조회 순위가 비어 있습니다(휴장·통계 지연) — 이번 회차는 저장하지 않습니다.")

    # 2) 종목 목록 ---------------------------------------------------------------
    codes_arg = [c.strip() for c in args.codes.split(",") if c.strip()]
    if args.test and not codes_arg:
        codes_arg = ["005930"]
    targets, market_date = load_targets(sb_url, sb_key, codes_arg)
    if args.test:
        targets = targets[:1]

    trade_date = now.date()
    if market_date:
        try:
            trade_date = datetime.strptime(market_date, "%Y-%m-%d").date()
        except ValueError:
            pass
    # 오늘이 주말이면 직전 금요일
    while trade_date.weekday() >= 5:
        trade_date -= timedelta(days=1)

    print("  · 기준일 %s · 대상 %d종목 (관찰·특징·거래대금·연속수급)" % (iso_date(trade_date), len(targets)))

    prev = None if args.test else load_previous(sb_url, sb_key)

    # 3) 수집 -------------------------------------------------------------------
    # 장중 순매수 상위(ka10065)를 먼저 받아 그 종목도 수집 대상에 더한다 — 자금이 들어오는 자리를 따라간다.
    rankings, rank_errors = (None, None) if args.test else collect_rankings(token)
    if not args.test:
        before = len(targets)
        targets = dedupe_targets(targets + ranking_targets(rankings))
        if len(targets) > before:
            print("  · 순매수 상위에서 %d종목 추가 → 최대 %d종목" % (len(targets) - before, MAX_TARGETS))

    stocks, failed, rankings, rank_errors = collect(token, targets, trade_date, max(1, args.days), prev,
                                                    rankings, rank_errors)

    ok_count = len(stocks)
    if args.test:
        # 테스트는 원시 응답의 핵심만 더 보여 준다.
        if stocks:
            t = stocks[0]
            print("  · ka10059 %s %s — 최근 %d일 · 당일 행 %s" % (
                t["code"], t["name"], t["recentDays"], (t.get("today") or {}).get("date") or "없음"))
            print("    외국인 %s · 금투 %s · 투신 %s · 사모 %s · 연기금 %s (백만원)" % (
                _fmt((t.get("today") or {}).get("frgn")),
                _fmt((t.get("today") or {}).get("fnnc")),
                _fmt((t.get("today") or {}).get("invtrt")),
                _fmt((t.get("today") or {}).get("samo")),
                _fmt((t.get("today") or {}).get("penfnd"))))
        for key, val in rankings.items():
            top = (val.get("items") or [])[:3]
            print("  · ka10065 %s — %d종목 · 상위 %s" % (
                val["label"], len(val.get("items") or []),
                ", ".join("%s %s" % (x["name"], x["net"]) for x in top)))
        for key, err in rank_errors.items():
            print("  · ka10065 %s 실패 — %s" % (key, err))
        print("결과: %s (테스트 — 저장 안 함)" % ("OK" if ok_count else "실패"))
        return 0 if ok_count else 1

    # 실제 데이터 기준일(휴장일이면 마지막 거래일 행) — 화면 배지가 이 날짜를 쓴다
    row_dates = sorted(
        s["today"]["date"] for s in stocks
        if s.get("today") and s["today"].get("date")
    )
    effective_date = row_dates[-1] if row_dates else iso_date(trade_date)

    # 4) 저장 -------------------------------------------------------------------
    status = "ok"
    warnings = []
    if failed:
        status = "partial" if ok_count else "error"
        warnings.append("%d종목 수집 실패" % len(failed))
    if rank_errors:
        warnings.append("랭킹 일부 실패: " + ", ".join(rank_errors.keys()))
    warnings.append("ka10065 에는 사모펀드 코드가 없어 사모 순위는 종목별 표에서만 봅니다.")

    snapshot = {
        "as_of": started.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "trade_date": effective_date,
        "status": status,
        "error": "" if not failed else (failed[0].get("error") or "")[:600],
        "payload": {
            "source": "kiwoom",
            "basePath": BASE,
            "tradeDate": effective_date,
            "syncedAt": now.strftime("%Y-%m-%d %H:%M:%S"),
            "days": max(1, args.days),
            "stocks": stocks,
            "failed": failed,
            "rankings": rankings,
            "rankErrors": rank_errors,
            "warnings": warnings,
        },
    }

    print("  · 수집 결과 %d종목 OK · %d종목 실패 · 랭킹 %d종" % (ok_count, len(failed), len(rankings)))
    if args.dry_run:
        if hot:
            print("[ka00198 조회 순위]")
            print(json.dumps(hot, ensure_ascii=False)[:2000])
        print(json.dumps(snapshot, ensure_ascii=False)[:4000])
        return 0 if ok_count else 1

    if not sb_key:
        print("::warning::SUPABASE_SERVICE_KEY 가 없어 저장하지 못했습니다.")
        return 1
    try:
        save_snapshot(sb_url, sb_key, snapshot)
        print("  · Supabase kiwoom_flow 저장 완료 (%s)" % status)
    except KiwoomError as e:
        if _is_missing_table(e):
            print("::warning::Supabase kiwoom_flow 표가 없습니다 — supabase/kiwoom_flow.sql 을 SQL Editor 에서 1회 실행해 주세요. (수집은 성공)")
            return 0
        print("::error::%s" % e)
        return 1
    return 0 if ok_count else 1


if __name__ == "__main__":
    sys.exit(main())
