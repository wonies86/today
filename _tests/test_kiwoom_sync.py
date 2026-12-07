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


class FakeHTTP:
    def __init__(self, token_ok=True, stock_ok=True, ranking_ok=True, recent_ok=False):
        self.calls = []
        self.header_log = []
        self.saved = []
        self.token_ok = token_ok
        self.stock_ok = stock_ok
        self.ranking_ok = ranking_ok
        self.recent_ok = recent_ok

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
        # 첫 종목이 인증/IP 오류면 나머지는 부르지 않는다
        stkinfo_calls = [c for c in fake.calls if "/api/dostk/stkinfo" in c[1]]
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


if __name__ == "__main__":
    unittest.main(verbosity=2)
