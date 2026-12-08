#!/usr/bin/env python3
"""scripts/kiwoom_sync.py 단위 테스트 — 네트워크 없이 http_json 을 대체한다.

    python3 _tests/test_kiwoom_sync.py
"""

import importlib.util
import json
import os
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
spec = importlib.util.spec_from_file_location("kiwoom_sync", ROOT / "scripts" / "kiwoom_sync.py")
ks = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ks)

ROWS = {
    "20261201": {"dt": "20261201", "cur_prc": "+10000", "flu_rt": "+100",
                 "acc_trde_qty": "100", "acc_trde_prica": "1000",
                 "ind_invsr": "-10", "frgnr_invsr": "+20", "orgn": "+30",
                 "fnnc_invt": "+5", "insrnc": "0", "invtrt": "+6", "etc_fnnc": "0",
                 "bank": "0", "penfnd_etc": "+7", "samo_fund": "+8",
                 "natn": "0", "etc_corp": "0", "natfor": "0"},
    "20261202": {"dt": "20261202", "cur_prc": "+10100", "flu_rt": "+100",
                 "ind_invsr": "-10", "frgnr_invsr": "+20", "orgn": "+30",
                 "fnnc_invt": "+5", "invtrt": "+6", "penfnd_etc": "+7", "samo_fund": "+8"},
    "20261203": {"dt": "20261203", "cur_prc": "+10200", "flu_rt": "+99",
                 "ind_invsr": "-10", "frgnr_invsr": "+20", "orgn": "+30",
                 "fnnc_invt": "+5", "invtrt": "+6", "penfnd_etc": "+7", "samo_fund": "+8"},
    "20261204": {"dt": "20261204", "cur_prc": "+10300", "flu_rt": "+98",
                 "ind_invsr": "-10", "frgnr_invsr": "+20", "orgn": "+30",
                 "fnnc_invt": "+5", "invtrt": "+6", "penfnd_etc": "+7", "samo_fund": "+8"},
    "20261207": {"dt": "20261207", "cur_prc": "+10400", "flu_rt": "+97",
                 "ind_invsr": "-10", "frgnr_invsr": "+25", "orgn": "+35",
                 "fnnc_invt": "+5", "invtrt": "+9", "penfnd_etc": "+7", "samo_fund": "+8"},
}

# ka00198 실시간종목조회순위 응답 행 — 22행을 주어 20행 상한을 확인한다
HOT_ROWS = [
    {"stk_nm": "삼성전자", "stk_cd": "005930", "bigd_rank": "1", "rank_chg": "2",
     "rank_chg_sign": "+", "past_curr_prc": "-74000", "base_comp_sign": "5",
     "base_comp_chgr": "-1.20", "prev_base_sign": "2", "prev_base_chgr": "+0.40",
     "dt": "20261207", "tm": "134512"},
    {"stk_nm": "에코프로", "stk_cd": "086520", "bigd_rank": "2", "rank_chg": "",
     "rank_chg_sign": "", "past_curr_prc": "+129500", "base_comp_sign": "1",
     "base_comp_chgr": "+29.93", "prev_base_sign": "2", "prev_base_chgr": "+5.10",
     "dt": "20261207", "tm": "134512"},
] + [{"stk_nm": "종목%d" % i, "stk_cd": "%06d" % (200000 + i), "bigd_rank": str(i),
      "rank_chg": "1", "rank_chg_sign": "-", "past_curr_prc": "+10000",
      "base_comp_sign": "2", "base_comp_chgr": "+3.21",
      "dt": "20261207", "tm": "134512"} for i in range(3, 23)]


class FakeHTTP:
    def __init__(self, token_ok=True, stock_ok=True, ranking_ok=True, recent_ok=False,
                 hot_ok=True, hot_30_empty=False, hot_table_missing=False):
        self.calls = []
        self.header_log = []
        self.saved = []
        self.hot_saved = []
        self.token_ok = token_ok
        self.stock_ok = stock_ok
        self.ranking_ok = ranking_ok
        self.recent_ok = recent_ok
        self.hot_ok = hot_ok
        self.hot_30_empty = hot_30_empty
        self.hot_table_missing = hot_table_missing

    def __call__(self, url, method="GET", headers=None, body=None, timeout=20):
        self.calls.append((method, url, body))
        self.header_log.append(headers or {})
        if url.endswith("/oauth2/token"):
            if not self.token_ok:
                return 200, {}, {"return_code": 8005, "return_msg": "사용할 수 없는 앱키입니다."}
            return 200, {}, {"token": "fake-token", "expires_dt": "20261208000000", "return_code": 0}
        if "/rest/v1/market_days" in url:
            return 200, {}, [{"date": "2026-12-07", "payload": {
                "watchlist": [{"ticker": "005930", "name": "삼성전자", "market": "KOSPI", "rank": 1}],
                "featuredStocks": [{"code": "000660", "name": "SK하이닉스", "theme": "반도체"}],
            }}]
        if "/rest/v1/kiwoom_hot_rank" in url:
            if method == "POST":
                if self.hot_table_missing:
                    return 404, {}, {"code": "PGRST205",
                                     "message": "Could not find the table 'public.kiwoom_hot_rank' in the schema cache"}
                self.hot_saved.append(body)
                return 201, {}, None
            if method == "DELETE":
                return 204, {}, None
            return 200, {}, []
        if "/rest/v1/kiwoom_flow" in url:
            if method == "POST":
                self.saved.append(body)
                return 201, {}, None
            if method == "DELETE":
                return 204, {}, None
            if "select=as_of" in url:
                if self.recent_ok:
                    from datetime import datetime, timezone
                    return 200, {}, [{"as_of": datetime.now(timezone.utc).isoformat(), "status": "ok"}]
                return 200, {}, []
            return 200, {}, []
        if "api.ipify.org" in url:
            return 200, {}, {"ip": "203.0.113.9"}
        if url.rstrip("/") == "https://api.kiwoom.com":
            return 200, {"content-type": "application/json"}, {"ok": True}
        if "/api/dostk/stkinfo" in url:
            api = (headers or {}).get("api-id")
            if api == "ka00198":
                if not self.hot_ok:
                    return 200, {}, {"return_code": 8005, "return_msg": "IP 주소가 등록되지 않았습니다."}
                rows = [] if (self.hot_30_empty and (body or {}).get("qry_tp") == "5") else HOT_ROWS
                return 200, {}, {"item_inq_rank": rows, "return_code": 0}
            if not self.stock_ok:
                return 200, {}, {"return_code": 8005, "return_msg": "IP 주소가 등록되지 않았습니다."}
            dt = (body or {}).get("dt")
            row = ROWS.get(dt)
            return 200, {}, {"stk_invsr_orgn": [row] if row else [], "return_code": 0}
        if "/api/dostk/rkinfo" in url:
            if not self.ranking_ok:
                return 200, {}, {"return_code": 8005, "return_msg": "ranking 실패"}
            name = {"3000": "투신종목", "6000": "연기금종목", "1000": "금투종목", "9000": "외인종목"}[(body or {}).get("orgn_tp")]
            return 200, {}, {"opmr_invsr_trde_upper": [
                {"stk_cd": "005930", "stk_nm": name, "sel_qty": "-100", "buy_qty": "+400", "netslmt": "+300"}
            ], "return_code": 0}
        raise AssertionError("예상하지 못한 URL: %s" % url)


class KiwoomSyncTest(unittest.TestCase):
    def setUp(self):
        self._orig = ks.http_json
        os.environ["KIWOOM_APP_KEY"] = "TESTKEY1234"
        os.environ["KIWOOM_APP_SECRET"] = "TESTSECRET"
        os.environ["SUPABASE_URL"] = "https://example.supabase.co"
        os.environ["SUPABASE_SERVICE_KEY"] = "service-key"

    def tearDown(self):
        ks.http_json = self._orig

    def test_num_parsing(self):
        self.assertEqual(ks.num("+1,234"), 1234)
        self.assertEqual(ks.num("--6000"), -6000)
        self.assertEqual(ks.num("-39420"), -39420)
        self.assertIsNone(ks.num(""))
        self.assertIsNone(ks.num(None))

    def test_collect_and_save(self):
        fake = FakeHTTP()
        ks.http_json = fake
        code = ks.main(["--days", "5"])
        self.assertEqual(code, 0)
        self.assertEqual(len(fake.saved), 1)
        snap = fake.saved[0]
        self.assertEqual(snap["status"], "ok")
        self.assertEqual(snap["trade_date"], "2026-12-07")
        stocks = snap["payload"]["stocks"]
        self.assertEqual([s["code"] for s in stocks], ["005930", "000660"])
        first = stocks[0]
        self.assertEqual(first["today"]["date"], "2026-12-07")
        self.assertEqual(first["today"]["invtrt"], 9)
        self.assertEqual(first["recentDays"], 5)
        # 20261201~20261207 중 5거래일(주말 제외) 합계 — 투신 6+6+6+6+9 = 33
        self.assertEqual(first["sum"]["invtrt"], 33)
        self.assertEqual(set(snap["payload"]["rankings"]), {"invtrt", "penfnd", "fnnc", "frgn"})
        self.assertEqual(snap["payload"]["rankings"]["invtrt"]["items"][0]["net"], 300)
        # Supabase 저장 요청에는 브라우저 UA 를 쓰지 않는다(sb_secret 키가 401 로 거부된다)
        save_h = [h for (m, u, _b), h in zip(fake.calls, fake.header_log)
                  if "/rest/v1/kiwoom_flow" in u and m == "POST"][0]
        self.assertNotIn("Mozilla", save_h.get("User-Agent", ""))
        kiwoom_h = [h for (m, u, _b), h in zip(fake.calls, fake.header_log)
                    if "/api/dostk/stkinfo" in u][0]
        self.assertIn("Mozilla", kiwoom_h.get("User-Agent", ""))

    def test_token_failure_is_saved_as_error(self):
        fake = FakeHTTP(token_ok=False)
        ks.http_json = fake
        code = ks.main([])
        self.assertEqual(code, 1)
        self.assertEqual(fake.saved[0]["status"], "error")
        self.assertIn("앱키", fake.saved[0]["error"])

    def test_ip_block_message_is_saved(self):
        fake = FakeHTTP(stock_ok=False)
        ks.http_json = fake
        code = ks.main([])
        self.assertEqual(code, 1)
        snap = fake.saved[0]
        self.assertEqual(snap["status"], "error")
        self.assertIn("IP", snap["error"])
        # 첫 종목이 인증/IP 오류면 나머지는 부르지 않는다 (ka00198 조회 순위는 별도 TR)
        stkinfo_calls = [c for c in fake.calls
                         if "/api/dostk/stkinfo" in c[1] and c[2] and "dt" in (c[2] or {})]
        self.assertEqual(len(stkinfo_calls), 1)

    def test_recent_ok_snapshot_is_not_overwritten_by_error(self):
        fake = FakeHTTP(token_ok=False, recent_ok=True)
        ks.http_json = fake
        code = ks.main([])
        self.assertEqual(code, 0)
        self.assertEqual(fake.saved, [])

    def test_test_mode_does_not_save(self):
        fake = FakeHTTP()
        ks.http_json = fake
        code = ks.main(["--test"])
        self.assertEqual(code, 0)
        self.assertEqual(fake.saved, [])
        self.assertEqual(fake.hot_saved, [])
        # --test 는 토큰·ka10059·ka10065 를 모두 한 번씩 확인한다
        self.assertTrue(any("/api/dostk/rkinfo" in c[1] for c in fake.calls))
        # 조회 순위(ka00198)도 같은 진단에서 한 번 확인한다
        self.assertTrue(any(h.get("api-id") == "ka00198" for h in fake.header_log))


# ---------------------------------------------------- 실시간 조회 순위 (v1.41)
class HotRankTest(unittest.TestCase):
    def setUp(self):
        self._orig = ks.http_json
        os.environ["KIWOOM_APP_KEY"] = "TESTKEY1234"
        os.environ["KIWOOM_APP_SECRET"] = "TESTSECRET"
        os.environ["SUPABASE_URL"] = "https://example.supabase.co"
        os.environ["SUPABASE_SERVICE_KEY"] = "service-key"

    def tearDown(self):
        ks.http_json = self._orig

    def test_hot_rank_parsed_and_saved(self):
        fake = FakeHTTP()
        ks.http_json = fake
        self.assertEqual(ks.main([]), 0)
        self.assertEqual(len(fake.hot_saved), 1)
        row = fake.hot_saved[0]
        self.assertEqual(row["qry_tp"], "5")
        self.assertEqual(row["trade_date"], "2026-12-07")
        self.assertEqual(row["tm"], "134512")
        items = row["payload"]["items"]
        self.assertEqual(len(items), 20)                 # 상위 20종목만 쌓는다
        first = items[0]
        self.assertEqual(first["rank"], 1)
        self.assertEqual(first["code"], "005930")
        self.assertEqual(first["name"], "삼성전자")
        self.assertEqual(first["price"], 74000)         # past_curr_prc 부호는 '전일 대비 방향' → 절댓값
        self.assertEqual(first["chgPct"], -1.2)
        self.assertEqual(first["rankChg"], 2)
        self.assertEqual(first["rankSign"], "+")
        self.assertEqual(first["compSign"], "5")
        self.assertEqual(items[1]["chgPct"], 29.93)     # '+29.93' → 29.93 (100으로 나누지 않는다)
        self.assertEqual(items[1]["rankChg"], 0)        # 순위 변동 없음 = 빈값
        self.assertEqual(items[1]["rankSign"], "")
        # 저장 요청에는 브라우저 UA 를 쓰지 않는다(service 키)
        save_h = [h for (m, u, _b), h in zip(fake.calls, fake.header_log)
                  if "/rest/v1/kiwoom_hot_rank" in u and m == "POST"][0]
        self.assertNotIn("Mozilla", save_h.get("User-Agent", ""))
        # 3일 지난 줄 정리 요청도 함께 보낸다
        self.assertTrue(any(m == "DELETE" and "/rest/v1/kiwoom_hot_rank" in u
                            for m, u, _b in fake.calls))
        # 기존 50종목 스냅샷도 그대로 저장된다
        self.assertEqual(len(fake.saved), 1)

    def test_hot_rank_30s_empty_falls_back_to_1min(self):
        fake = FakeHTTP(hot_30_empty=True)
        ks.http_json = fake
        self.assertEqual(ks.main([]), 0)
        asked = [b["qry_tp"] for (m, u, b) in fake.calls
                 if "/api/dostk/stkinfo" in u and (b or {}).get("qry_tp")]
        self.assertEqual(asked, ["5", "1"])
        self.assertEqual(fake.hot_saved[0]["qry_tp"], "1")
        self.assertEqual(len(fake.hot_saved[0]["payload"]["items"]), 20)

    def test_hot_rank_missing_table_is_warning_only(self):
        fake = FakeHTTP(hot_table_missing=True)
        ks.http_json = fake
        self.assertEqual(ks.main([]), 0)      # 표가 없어도 종목 수집은 성공
        self.assertEqual(fake.hot_saved, [])
        self.assertEqual(len(fake.saved), 1)

    def test_hot_rank_failure_does_not_stop_collection(self):
        fake = FakeHTTP(hot_ok=False)
        ks.http_json = fake
        self.assertEqual(ks.main([]), 0)
        self.assertEqual(fake.hot_saved, [])
        self.assertEqual(len(fake.saved), 1)

    def test_parse_hot_item_edges(self):
        it = ks.parse_hot_item({"stk_cd": "000660", "stk_nm": "SK하이닉스", "bigd_rank": "7"})
        self.assertEqual(it["rank"], 7)
        self.assertIsNone(it["price"])
        self.assertIsNone(it["chgPct"])
        self.assertEqual(it["rankChg"], 0)
        self.assertEqual(ks.fnum("+29.93"), 29.93)
        self.assertEqual(ks.fnum("-0.04"), -0.04)
        self.assertIsNone(ks.fnum(""))


# --------------------------------------------------------------- 실시간 조회 (v1.40)
import tempfile  # noqa: E402
from datetime import date, datetime, timedelta, timezone  # noqa: E402


def twenty_business_days(end=date(2026, 12, 7), n=20):
    out, d = [], end
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d)
        d -= timedelta(days=1)
    return list(reversed(out))


def twenty_rows():
    """ka10059 응답 20행 — 키움처럼 최신 행이 앞에 오고, 현재가 부호는 '전일 대비 방향'."""
    rows = []
    for i, d in enumerate(twenty_business_days()):
        up = i % 2 == 0
        rows.append({
            "dt": d.strftime("%Y%m%d"),
            "cur_prc": ("+" if up else "-") + str(10000 + i * 100),
            "pre_sig": "2" if up else "5",
            "pred_pre": ("+" if up else "-") + "50",
            "flu_rt": ("+" if up else "-") + "50",
            "acc_trde_qty": "1000", "acc_trde_prica": "5000",
            "ind_invsr": "-10", "frgnr_invsr": "+20", "orgn": "+30",
            "fnnc_invt": "+5", "insrnc": "0", "invtrt": "+6", "etc_fnnc": "0",
            "bank": "0", "penfnd_etc": "+7", "samo_fund": "+8",
            "natn": "0", "etc_corp": "0", "natfor": "0",
        })
    return list(reversed(rows))


LIST_JSON = {
    "0": [{"code": "005930", "name": "삼성전자"}, {"code": "263860", "name": "지니언스"}],
    "10": [{"code": "053300", "name": "한국정보인증"}, {"code": "000660", "name": "SK하이닉스"}],
}


class LookupFake:
    """ka10099(종목목록) · ka10059(20행) · ka10001/ka10081(진단) · Supabase 큐 GET/PATCH 를 흉내낸다."""

    def __init__(self, pending=None, lookup_ok=True, token_ok=True, diag_pending=None):
        self.pending = list(pending or [])
        self.diag_pending = list(diag_pending or [])
        self.lookup_ok = lookup_ok
        self.token_ok = token_ok
        self.patches = []
        self.diag_patches = []
        self.token_calls = 0
        self.list_calls = 0
        self.stkinfo_calls = 0

    def __call__(self, url, method="GET", headers=None, body=None, timeout=20):
        if url.endswith("/oauth2/token"):
            self.token_calls += 1
            if not self.token_ok:
                return 200, {}, {"return_code": 8005, "return_msg": "사용할 수 없는 앱키입니다."}
            return 200, {}, {"token": "fake-token", "expires_dt": "20261209000000", "return_code": 0}
        if "/rest/v1/kiwoom_lookup" in url:
            if method == "PATCH":
                self.patches.append(body)
                return 204, {}, None
            return 200, {}, self.pending
        if "/rest/v1/diag_lookup" in url:
            if method == "PATCH":
                self.diag_patches.append(body)
                return 204, {}, None
            return 200, {}, self.diag_pending
        if "/api/dostk/chart" in url:
            if not self.lookup_ok:
                return 200, {}, {"return_code": 8005, "return_msg": "IP 주소가 등록되지 않았습니다."}
            rows = []
            for i, d in enumerate(twenty_business_days()[-25:]):
                rows.append({"dt": d.strftime("%Y%m%d"), "cur_prc": "+" + str(10000 + i * 10),
                             "open_pric": "+" + str(9900 + i * 10), "high_pric": "+" + str(10200 + i * 10),
                             "low_pric": "+" + str(9850 + i * 10), "trde_qty": "1234",
                             "trde_prica": "5000"})
            return 200, {}, {"stk_cd": (body or {}).get("stk_cd"),
                             "stk_dt_pole_chart_qry": list(reversed(rows)), "return_code": 0}
        if "/api/dostk/stkinfo" in url:
            api = (headers or {}).get("api-id")
            if api == "ka10099":
                self.list_calls += 1
                return 200, {}, {"list": LIST_JSON.get((body or {}).get("mrkt_tp"), []),
                                 "return_code": 0}
            if api == "ka10001":
                if not self.lookup_ok:
                    return 200, {}, {"return_code": 8005, "return_msg": "IP 주소가 등록되지 않았습니다."}
                return 200, {}, {"stk_cd": (body or {}).get("stk_cd"), "stk_nm": "솔트룩스",
                                 "cur_prc": "-12960", "flu_rt": "+3.40", "pre_sig": "2",
                                 "trde_qty": "1234567", "mac": "12000", "return_code": 0}
            if api == "ka10100":
                return 200, {}, {"code": (body or {}).get("stk_cd"), "upName": "IT서비스",
                                 "marketName": "KOSDAQ", "return_code": 0}
            self.stkinfo_calls += 1
            if not self.lookup_ok:
                return 200, {}, {"return_code": 8005, "return_msg": "IP 주소가 등록되지 않았습니다."}
            return 200, {}, {"stk_invsr_orgn": twenty_rows(), "return_code": 0}
        raise AssertionError("예상하지 못한 URL: %s" % url)


class KiwoomLookupTest(unittest.TestCase):
    def setUp(self):
        self._orig = ks.http_json
        self.tmp = Path(tempfile.mkdtemp())
        self._token_file, self._list_file = ks.TOKEN_FILE, ks.STOCKLIST_FILE
        ks.TOKEN_FILE = self.tmp / "token.json"
        ks.STOCKLIST_FILE = self.tmp / "stocklist.json"
        ks._STOCK_LIST.update(at=0.0, rows=[])
        os.environ["KIWOOM_APP_KEY"] = "TESTKEY1234"
        os.environ["KIWOOM_APP_SECRET"] = "TESTSECRET"
        os.environ["SUPABASE_URL"] = "https://example.supabase.co"
        os.environ["SUPABASE_SERVICE_KEY"] = "service-key"

    def tearDown(self):
        ks.http_json = self._orig
        ks.TOKEN_FILE, ks.STOCKLIST_FILE = self._token_file, self._list_file
        ks._STOCK_LIST.update(at=0.0, rows=[])

    def test_price_sign_is_abs_and_diff_kept(self):
        row = ks.parse_row({"dt": "20261204", "cur_prc": "-10000", "pre_sig": "5",
                            "pred_pre": "-50", "flu_rt": "-50"})
        self.assertEqual(row["price"], 10000)
        self.assertEqual(row["diff"], -50)
        self.assertEqual(row["sig"], "5")
        self.assertLess(row["chgPct"], 0)
        self.assertEqual(ks.parse_row({"cur_prc": "+12000", "pred_pre": "+100"})["price"], 12000)

    def test_lookup_by_name_returns_20_days(self):
        fake = LookupFake([{"id": 7, "code": "지니언스", "name": None,
                            "created_at": datetime.now(timezone.utc).isoformat()}])
        ks.http_json = fake
        self.assertEqual(ks.main(["--watch-lookup", "--once", "--interval", "0.1"]), 0)
        self.assertEqual(len(fake.patches), 1)
        done = fake.patches[0]
        self.assertEqual(done["status"], "done")
        self.assertEqual(done["code"], "263860")
        self.assertEqual(done["name"], "지니언스")
        res = done["result"]
        self.assertEqual(res["days"], 20)
        self.assertEqual(len(res["rows"]), 20)
        self.assertEqual(res["rows"][0]["date"], "2026-11-10")
        self.assertEqual(res["rows"][-1]["date"], "2026-12-07")
        self.assertEqual(res["sum"]["invtrt"], 20 * 6)
        self.assertEqual(res["sum"]["frgn"], 20 * 20)
        self.assertEqual(res["today"]["date"], "2026-12-07")

    def test_lookup_unknown_name_is_error(self):
        fake = LookupFake([{"id": 9, "code": "없는종목", "name": None,
                            "created_at": datetime.now(timezone.utc).isoformat()}])
        ks.http_json = fake
        ks.main(["--watch-lookup", "--once", "--interval", "0.1"])
        self.assertEqual(fake.patches[0]["status"], "error")
        self.assertIn("찾지 못했습니다", fake.patches[0]["error"])

    def test_lookup_ip_block_is_error(self):
        fake = LookupFake([{"id": 11, "code": "005930", "name": "삼성전자",
                            "created_at": datetime.now(timezone.utc).isoformat()}], lookup_ok=False)
        ks.http_json = fake
        ks.main(["--watch-lookup", "--once", "--interval", "0.1"])
        self.assertEqual(fake.patches[0]["status"], "error")
        self.assertIn("IP", fake.patches[0]["error"])

    def test_lookup_cli_and_token_reuse(self):
        fake = LookupFake()
        ks.http_json = fake
        self.assertEqual(ks.main(["--lookup", "005930"]), 0)
        self.assertEqual(ks.main(["--lookup", "005930"]), 0)
        self.assertEqual(fake.token_calls, 1)          # 두 번째는 저장된 토큰 재사용
        self.assertEqual(fake.list_calls, 2)           # 종목 목록도 파일 캐시(코스피·코스닥 1회씩)
        self.assertEqual(fake.stkinfo_calls, 2)

    def test_targets_widened_to_fifty(self):
        all_stocks = [["%06d" % (100000 + i), "종목%d" % i, "KOSPI", 1000, 0.0, 10, "섹터", 1000 - i, 0.1]
                      for i in range(40)]
        payload = {
            "watchlist": [{"ticker": "005930", "name": "삼성전자", "market": "KOSPI", "rank": 1}],
            "featuredStocks": [{"code": "000660", "name": "SK하이닉스", "theme": "반도체"},
                               {"code": "005930", "name": "삼성전자"}],
            "allStocks": all_stocks,
            "investorStreak": {"stocks": {
                "263860": {"name": "지니언스", "frgnStreak": 3, "instStreak": 2},
                "053300": {"name": "한국정보인증", "frgnStreak": -1, "instStreak": 0},
            }},
        }
        ks.http_json = lambda url, method="GET", headers=None, body=None, timeout=20: (
            200, {}, [{"date": "2026-12-07", "payload": payload}])
        targets, trade_date = ks.load_targets("https://example.supabase.co", "key", [])
        self.assertEqual(trade_date, "2026-12-07")
        # 관찰 1 + 특징 1(중복 제거) + 거래대금 상위 30 + 연속수급 1 = 33
        self.assertEqual(len(targets), 33)
        self.assertEqual(len({t["code"] for t in targets}), len(targets))
        self.assertEqual(targets[0], {"code": "005930", "name": "삼성전자", "market": "KOSPI",
                                      "kind": "관찰", "rank": 1})
        self.assertTrue({"관찰", "특징", "수급", "연속수급"} <= {t["kind"] for t in targets})
        self.assertEqual(targets[2]["code"], "100000")   # 거래대금 1,000(가장 큼)
        self.assertEqual(targets[3]["code"], "100001")
        codes = [t["code"] for t in targets]
        self.assertIn("263860", codes)                    # 연속 순매수
        self.assertNotIn("053300", codes)                 # 순매도만인 종목은 제외
        # 상한 50 — 넘치면 앞에 온 종류를 남기고 잘린다
        many = [{"code": "%06d" % i} for i in range(80)]
        self.assertEqual(len(ks.dedupe_targets(many)), ks.MAX_TARGETS)

    def test_ranking_targets_added(self):
        rankings = {"invtrt": {"label": "투신", "items": [
            {"code": "263860", "name": "지니언스", "net": 300},
            {"code": "005930", "name": "삼성전자", "net": 200}]}}
        extra = ks.ranking_targets(rankings)
        self.assertEqual([t["code"] for t in extra], ["263860", "005930"])
        merged = ks.dedupe_targets([{"code": "005930"}] + extra)
        self.assertEqual([t["code"] for t in merged], ["005930", "263860"])

    def test_diag_queue_returns_only_public_quotes(self):
        """diag_lookup — ka10001 + ka10081 만. 수급·계좌 키가 결과에 없어야 한다."""
        fake = LookupFake(diag_pending=[{"id": 21, "query": "304100", "code": "304100",
                                        "name": "솔트룩스", "sector": "IT서비스",
                                        "created_at": datetime.now(timezone.utc).isoformat()}])
        ks.http_json = fake
        self.assertEqual(ks.main(["--watch-lookup", "--once", "--interval", "0.1"]), 0)
        self.assertEqual(len(fake.diag_patches), 1)
        done = fake.diag_patches[0]
        self.assertEqual(done["status"], "done")
        res = done["result"]
        self.assertEqual(res["code"], "304100")
        self.assertEqual(res["name"], "솔트룩스")
        self.assertEqual(res["price"], 12960)             # 부호는 방향 — 절댓값
        self.assertAlmostEqual(res["chg"], 3.40)
        self.assertEqual(res["capEok"], 12000)
        self.assertTrue(len(res["bars"]) >= 20)
        self.assertEqual(len(res["bars"][0]), 4)          # [시가, 고가, 저가, 종가]
        for banned in ("ind", "frgn", "orgn", "invtrt", "samo", "sum", "rows", "account"):
            self.assertNotIn(banned, res)
        self.assertEqual(res["src"], "kiwoom")

    def test_diag_queue_ip_block_is_error(self):
        fake = LookupFake(lookup_ok=False, diag_pending=[{
            "id": 22, "query": "304100", "code": "304100", "name": "솔트룩스", "sector": "",
            "created_at": datetime.now(timezone.utc).isoformat()}])
        ks.http_json = fake
        ks.main(["--watch-lookup", "--once", "--interval", "0.1"])
        self.assertEqual(fake.diag_patches[0]["status"], "error")
        self.assertIn("IP", fake.diag_patches[0]["error"])


class MasterAndWindowTest(unittest.TestCase):
    def setUp(self):
        self._orig = ks.http_json
        self._path = ks.MASTER_PATH
        self.tmp = Path(tempfile.mkdtemp())
        ks.MASTER_PATH = self.tmp / "stocks_master.json"
        os.environ["KIWOOM_APP_KEY"] = "TESTKEY1234"
        os.environ["KIWOOM_APP_SECRET"] = "TESTSECRET"
        os.environ["SUPABASE_URL"] = "https://example.supabase.co"
        os.environ["SUPABASE_SERVICE_KEY"] = "service-key"

    def tearDown(self):
        ks.http_json = self._orig
        ks.MASTER_PATH = self._path

    def test_hot_window_weekday_0800_to_2000(self):
        self.assertTrue(ks.hot_window(datetime(2026, 12, 8, 8, 0, tzinfo=ks.KST)))
        self.assertTrue(ks.hot_window(datetime(2026, 12, 8, 19, 59, tzinfo=ks.KST)))
        self.assertFalse(ks.hot_window(datetime(2026, 12, 8, 7, 59, tzinfo=ks.KST)))
        self.assertFalse(ks.hot_window(datetime(2026, 12, 8, 20, 0, tzinfo=ks.KST)))
        self.assertFalse(ks.hot_window(datetime(2026, 12, 12, 10, 0, tzinfo=ks.KST)))  # 토

    def test_watch_hot_outside_window_does_not_call(self):
        def fake(url, method="GET", headers=None, body=None, timeout=20):
            raise AssertionError("장 밖에서는 키움을 부르면 안 된다: %s" % url)
        ks.http_json = fake
        orig = ks.hot_window
        ks.hot_window = lambda now=None: False
        try:
            self.assertEqual(ks.main(["--watch-hot", "--once"]), 0)
        finally:
            ks.hot_window = orig

    def test_watch_hot_once_saves_rank(self):
        fake = FakeHTTP()
        ks.http_json = fake
        orig = ks.hot_window
        ks.hot_window = lambda now=None: True
        try:
            self.assertEqual(ks.main(["--watch-hot", "--once"]), 0)
        finally:
            ks.hot_window = orig
        self.assertEqual(len(fake.hot_saved), 1)
        self.assertEqual(len(fake.hot_saved[0]["payload"]["items"]), 20)

    def test_build_master_kiwoom_rows_and_file(self):
        def fake(url, method="GET", headers=None, body=None, timeout=20):
            mrkt = (body or {}).get("mrkt_tp")
            rows = {"0": [{"code": "005930", "name": "삼성전자", "marketName": "KOSPI", "upName": "반도체"},
                          {"code": "304100", "name": "솔트룩스", "marketName": "KOSPI", "upName": "IT서비스"}],
                    "10": [{"code": "402030", "name": "코난테크놀로지", "marketName": "KOSDAQ", "upName": "소프트웨어"}]}
            return 200, {}, {"list": rows.get(mrkt, []), "return_code": 0}
        ks.http_json = fake
        rows = ks.build_master_kiwoom("tok")
        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[2], ["402030", "코난테크놀로지", "KOSDAQ", "소프트웨어"])
        self.assertTrue(ks.check_master(rows))
        path = ks.write_master(rows, "kiwoom")
        saved = json.loads(path.read_text(encoding="utf-8"))
        self.assertEqual(saved["count"], 3)
        self.assertEqual(saved["source"], "kiwoom")
        with self.assertRaises(ValueError):
            ks.check_master(rows[:1])

    def test_watch_lookup_reads_diag_queue_when_absent(self):
        """diag_lookup 표가 아직 없어도 kiwoom_lookup 은 그대로 돈다."""
        fake = LookupFake(pending=[{"id": 5, "code": "005930", "name": "삼성전자",
                                    "created_at": datetime.now(timezone.utc).isoformat()}])
        ks.http_json = fake
        self.assertEqual(ks.main(["--watch-lookup", "--once", "--interval", "0.1"]), 0)
        self.assertEqual(fake.patches[0]["status"], "done")
        self.assertEqual(fake.diag_patches, [])


# --------------------------------------------- 502 재시도 · HTML 제거 (v1.46)
class RetryAndCleanTest(unittest.TestCase):
    """키움 ka10059 가 502(HTML 오류 페이지)를 돌려줄 때 — 0.5초 대기 후 2회 재시도, 오류 문장에서 HTML 제거."""

    def setUp(self):
        self._orig_raw = ks._http_raw
        self._orig_sleep = ks.time.sleep

    def tearDown(self):
        ks._http_raw = self._orig_raw
        ks.time.sleep = self._orig_sleep

    def test_kiwoom_call_retries_502_then_succeeds(self):
        seen, sleeps = [], []

        def fake_raw(url, method, headers, data, timeout):
            seen.append(url)
            if len(seen) < 3:
                return 502, {}, "<html><body><h1>502 Bad Gateway</h1></body></html>"
            return 200, {}, json.dumps({"return_code": 0, "stk_invsr_orgn": []})

        ks._http_raw = fake_raw
        ks.time.sleep = lambda s: sleeps.append(s)
        j, _h = ks.kiwoom_call("ka10059", "/api/dostk/stkinfo", {"stk_cd": "005930"}, "tok")
        self.assertEqual(len(seen), 3)                      # 처음 1회 + 재시도 2회
        self.assertEqual(sleeps, [ks.RETRY_WAIT, ks.RETRY_WAIT])
        self.assertEqual(j["return_code"], 0)

    def test_persistent_502_is_three_tries_and_no_html(self):
        seen = []

        def fake_raw(url, method, headers, data, timeout):
            seen.append(url)
            return 502, {}, ("<html>\n<head><style>body{margin:0}</style></head>\n"
                             "<body><h1>502 Bad Gateway</h1><hr>nginx</body></html>")

        ks._http_raw = fake_raw
        ks.time.sleep = lambda s: None
        with self.assertRaises(ks.KiwoomError) as cm:
            ks.kiwoom_call("ka10059", "/api/dostk/stkinfo", {"stk_cd": "005930"}, "tok")
        msg = str(cm.exception)
        self.assertEqual(len(seen), 3)                      # 최대 2회까지만 더 부른다
        self.assertIn("502", msg)
        for bad in ("<", ">", "<html>", "<style>", "\n"):
            self.assertNotIn(bad, msg)
        self.assertIn("502 Bad Gateway", msg)

    def test_503_and_504_are_retried(self):
        for code in (503, 504):
            seen = []

            def fake_raw(url, method, headers, data, timeout, _c=code):
                seen.append(url)
                if len(seen) < 2:
                    return _c, {}, ""
                return 200, {}, json.dumps({"return_code": 0})

            ks._http_raw = fake_raw
            ks.time.sleep = lambda s: None
            j, _h = ks.kiwoom_call("ka00198", "/api/dostk/stkinfo", {"qry_tp": "5"}, "tok")
            self.assertEqual(len(seen), 2)
            self.assertEqual(j["return_code"], 0)

    def test_network_error_is_retried_then_raised(self):
        seen = []

        def flaky(url, method, headers, data, timeout):
            seen.append(url)
            if len(seen) < 2:
                raise ks.KiwoomError("네트워크 오류: timed out", stage="network")
            return 200, {}, json.dumps({"return_code": 0})

        ks._http_raw = flaky
        ks.time.sleep = lambda s: None
        j, _h = ks.kiwoom_call("ka10059", "/api/dostk/stkinfo", {}, "tok")
        self.assertEqual(len(seen), 2)
        self.assertEqual(j["return_code"], 0)

        def dead(url, method, headers, data, timeout):
            raise ks.KiwoomError("네트워크 오류: timed out", stage="network")

        calls = []
        ks._http_raw = lambda *a, **k: (calls.append(1), dead(*a, **k))[1]
        with self.assertRaises(ks.KiwoomError) as cm:
            ks.kiwoom_call("ka10059", "/api/dostk/stkinfo", {}, "tok")
        self.assertEqual(len(calls), 3)
        self.assertEqual(cm.exception.stage, "network")

    def test_supabase_write_is_not_retried(self):
        """Supabase POST 는 502 뒤에 이미 저장됐을 수 있다 — 한 번만 보낸다(기본 retries=0)."""
        calls = []

        def fake_raw(url, method, headers, data, timeout):
            calls.append(method)
            return 502, {}, "<html>502</html>"

        ks._http_raw = fake_raw
        ks.time.sleep = lambda s: None
        status, _h, _j = ks.http_json("https://example.supabase.co/rest/v1/kiwoom_flow",
                                      "POST", {}, {"payload": {}})
        self.assertEqual(len(calls), 1)
        self.assertEqual(status, 502)

    def test_clean_text_strips_tags_and_collapses_space(self):
        html = ("<html>\n <head><style>x{}</style></head>\n<body>\n"
                "<h1>502 Bad Gateway</h1><hr>nginx</body></html>")
        out = ks.clean_text(html)
        for bad in ("<", ">", "\n"):
            self.assertNotIn(bad, out)
        self.assertIn("502 Bad Gateway", out)
        self.assertEqual(out, out.strip())
        self.assertNotIn("  ", out)
        self.assertEqual(len(ks.clean_text("x" * 500)), 300)
        self.assertEqual(ks.clean_text(None), "")
        # 응답 dict 안의 HTML 메시지도 걷어낸다
        self.assertNotIn("<", ks._msg_of({"return_msg": "<b>실패</b>"}))


if __name__ == "__main__":
    unittest.main(verbosity=2)