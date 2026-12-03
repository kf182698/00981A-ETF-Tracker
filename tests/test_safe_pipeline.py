import contextlib
import csv
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from openpyxl import Workbook
import report_guard as guard
import safe_fetch as fetch
import send_email as mail

ROOT=Path(__file__).resolve().parents[1]

def blob(day="115/12/03", count=550, weight=.0959, code="2330", duplicate=False):
    book=Workbook()
    s=book.active
    s.append([f"資料日期：{day}"])
    s.append(["股票代號","股票名稱","12/3股數","持股權重","12/1股數"])
    s.append([code,"台積電",count,weight,540])
    s["D3"].number_format="0.00%"
    if duplicate:s.append([code,"台積電",count,weight,540])
    b=io.BytesIO();book.save(b);return b.getvalue()

class FetchTests(unittest.TestCase):
    def test_archived_real_issuer_file(self):
        rs=fetch.parse_official((ROOT/"downloads/ETF_Investment_Portfolio_20250807.xlsx").read_bytes(),"2025-08-07")
        self.assertEqual(len(rs),50)
        self.assertEqual(rs["2330"][1],551000)
    def test_marked_percentage_scaled_once(self):
        value=fetch.parse_official(blob(),"2026-12-03")["2330"]
        self.assertEqual(str(value[2]),"9.5900")
    def test_reject_dirty_sources(self):
        for v in [blob(day="115/12/02"),blob(duplicate=True),blob(count=""),blob(weight=None),blob(weight="9.59%"),blob(code="T2330"),b"<html>Error</html>"]:
            with self.subTest(size=len(v)), self.assertRaises(ValueError):
                fetch.parse_official(v,"2026-12-03")
    def test_roc_date_and_ambiguous_date(self):
        self.assertEqual(fetch.extract_date("資料日期：115/12/3"),"2026-12-03")
        with self.assertRaises(ValueError):
            fetch.extract_date("資料日期：115/12/3；資料日期：2026/12/2")
    def test_never_overwrites_published_different_day_content(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td); day="2026-12-03"; raw=blob()
            fetch.publish(root,day,fetch.parse_official(raw,day),raw)
            good=(root/"data_snapshots"/f"{day}.csv").read_bytes()
            fetch.publish(root,day,fetch.parse_official(raw,day),raw)
            bad=blob(count=551)
            with self.assertRaises(ValueError):
                fetch.publish(root,day,fetch.parse_official(bad,day),bad)
            self.assertEqual((root/"data_snapshots"/f"{day}.csv").read_bytes(),good)
    def test_external_override_rejected(self):
        for x in ["https://bad.example/a","http://ezmoney.com.tw/a","https://ezmoney.com.tw@bad.example/a"]:
            with self.assertRaises(ValueError):
                fetch.xlsx_url(x)

class ReportingTests(unittest.TestCase):
    def fixture(self, root, baseline="2026-12-01"):
        for k in ("manifest","reports","data_snapshots"):
            (root/k).mkdir()
        today=root/"data_snapshots/2026-12-03.csv"
        yesterday=root/"data_snapshots"/f"{baseline}.csv"
        today.write_text("股票代號,股票名稱,股數,持股權重\n2330,台積電,100,10\n")
        yesterday.write_text("股票代號,股票名稱,股數,持股權重\n2330,台積電,100,9\n")
        report=root/"reports/change_table_2026-12-03.csv"
        report.write_text("股票代號,股票名稱,今日股數,昨日股數,今日權重%,昨日權重%,買賣超股數,權重Δ%\n2330,台積電,100,100,10,9,0,1\n")
        (root/"manifest/verified_snapshot.json").write_text(json.dumps(dict(date="2026-12-03",sha256=guard.fingerprint(today))))
        return today,report
    def test_historical_report_does_not_render_cost(self):
        current=Path.cwd()
        try:
            os.chdir(ROOT); html=mail.build_html("2026-12-03")
        finally:
            os.chdir(current)
        self.assertIn("2026-12-01",html)
        self.assertIn("非必然為單日",html)
        self.assertIn(guard.COST_NOTICE,html)
        self.assertNotIn("總投資成本",html)
    def test_claim_or_stale_date_skip_and_hash_detects_replacement(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td);today,_=self.fixture(root)
            self.assertTrue(guard.choose_date(root,"2026-12-03"))
            self.assertFalse(guard.choose_date(root,"2026-12-04"))
            (root/"manifest/mail_claims").mkdir()
            (root/"manifest/mail_claims/2026-12-03").touch()
            self.assertFalse(guard.choose_date(root,"2026-12-03"))
            today.write_text(today.read_text()+"\n")
            with self.assertRaises(ValueError):
                guard.choose_date(root,"2026-12-03")
    def test_unchanged_weight_change_and_mocked_send_no_fallback(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td); self.fixture(root, baseline="2026-12-02")
            self.assertEqual(guard.check_change(root,"2026-12-03"),("2026-12-02",True))
            (root/"manifest/mail_claims").mkdir()
            (root/"manifest/mail_claims/2026-12-03").write_text("123\n")
            current=Path.cwd()
            try:
                os.chdir(root)
                with patch.dict(os.environ,dict(REPORT_DATE="2026-12-03",GITHUB_RUN_ID="123",EMAIL_USERNAME="fake",EMAIL_PASSWORD="fake")),patch.object(mail,"today_taipei",return_value="2026-12-03"),patch.object(mail,"send_with_smtp",side_effect=TimeoutError()) as smtp,patch.object(mail,"send_with_sendgrid") as sg:
                    with self.assertRaises(TimeoutError):
                        mail.main()
                    smtp.assert_called_once()
                    self.assertIn("當日持股無異動",smtp.call_args.args[0])
                    self.assertIn("+1.00%",smtp.call_args.args[0])
                    sg.assert_not_called()
            finally:os.chdir(current)
    def test_mismatched_weight_rejected(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td);_,r=self.fixture(root)
            r.write_text(r.read_text().replace(",10,9,",",100,9,"))
            with self.assertRaises(ValueError):
                guard.check_change(root,"2026-12-03")
