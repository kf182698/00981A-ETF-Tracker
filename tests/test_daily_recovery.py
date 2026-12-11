import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, patch

from openpyxl import Workbook
import pandas as pd
import build_prices
import report_guard
import safe_fetch


def workbook(day):
    w = Workbook()
    w.active.append([f"資料日期：{day}"])
    w.active.append(["股票代號", "股票名稱", "股數", "持股權重"])
    w.active.append(["2330", "台積電", "20,216,000", "16.29%"])
    f = io.BytesIO()
    w.save(f)
    return f.getvalue()


class LateRecoveryTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        (self.root / "manifest").mkdir()
        self.marker = self.root / "manifest/verified_snapshot.json"
        self.marker.write_text(json.dumps({"date": "2026-12-04"}))
        self.pointer = self.root / "manifest/effective_date.txt"
        self.pointer.write_text("2026-12-04\n")
        self.raw = workbook("115/12/10")

    def browser_run(self, day, raw, expected="2026-12-11", now="2026-12-11", shares="20,216,000"):
        pw = MagicMock()
        page = pw.chromium.launch.return_value.new_context.return_value.new_page.return_value
        page.locator.return_value.inner_text.return_value = f"資料日期：{day}"
        table = page.locator.return_value.locator.return_value.filter.return_value
        table.locator.return_value.evaluate_all.return_value = [
            ["股票代號","股票名稱","股數","持股權重"], ["2330","台積電",shares,"16.29%"]]
        download = page.expect_download.return_value.__enter__.return_value.value
        download.url = "blob:https://www.ezmoney.com.tw/artifact"
        download.path.return_value.read_bytes.return_value = raw
        with patch("playwright.sync_api.sync_playwright") as playwright, \
                patch.object(safe_fetch, "today_taipei", return_value=now), \
                patch.dict(os.environ, {"HOLDINGS_XLSX_URL": ""}):
            playwright.return_value.__enter__.return_value = pw
            return safe_fetch.run(self.root, expected, archive_previous=True)

    def test_cross_midnight_recovers_but_cannot_publish_or_reserve(self):
        self.assertFalse(self.browser_run("115/12/10", self.raw))
        self.assertFalse(self.browser_run("115/12/10", self.raw))
        self.assertEqual((self.root / "recovery_raw/2026-12-10.xlsx").read_bytes(), self.raw)
        self.assertEqual(self.pointer.read_text(), "2026-12-04\n")
        self.assertEqual(json.loads(self.marker.read_text())["date"], "2026-12-04")
        self.assertFalse(report_guard.choose_date(self.root,"2026-12-11"))
        for folder in ("data", "reports", "manifest/mail_claims", "web"):
            self.assertFalse((self.root / folder).exists())

    def test_page_and_download_disagree(self):
        with self.assertRaises(ValueError):
            self.browser_run("115/12/10", workbook("115/12/09"))
        self.assertFalse((self.root / "recovery_raw").exists())
        self.assertEqual(self.pointer.read_text(), "2026-12-04\n")

    def test_page_and_workbook_same_date_but_shares_disagree(self):
        with self.assertRaisesRegex(ValueError,"逐檔資料不符"):
            self.browser_run("115/12/10", self.raw, shares="1,000")
        self.assertFalse((self.root / "recovery_raw").exists())

    def test_inflight_rollover_archives(self):
        self.assertFalse(self.browser_run("115/12/10", self.raw, "2026-12-10"))
        self.assertTrue((self.root / "recovery_raw/2026-12-10.xlsx").exists())
        self.assertEqual(self.pointer.read_text(), "2026-12-04\n")

    def test_current_day_publishes_with_no_recovery(self):
        self.assertTrue(self.browser_run("115/12/10", self.raw, "2026-12-10", "2026-12-10"))
        self.assertEqual(self.pointer.read_text(), "2026-12-10\n")
        self.assertTrue((self.root / "data_snapshots/2026-12-10.csv").exists())
        self.assertFalse((self.root / "recovery_raw").exists())

    def test_weekend_or_old_data_not_promoted(self):
        self.assertFalse(self.browser_run("115/12/10", self.raw, "2026-12-14", "2026-12-14"))
        self.assertFalse((self.root / "recovery_raw").exists())


class PriceSourceTests(unittest.TestCase):
    def test_wrong_dated_exchange_data_fail_closed(self):
        for fetch, label in [(build_prices._fetch_twse, "115年12月9日 每日收盤行情"),
                             (build_prices._fetch_tpex, "上櫃股票行情")]:
            with patch.object(build_prices.requests, "get") as get:
                get.return_value.json.return_value = {"stat":"OK", "date":"20261209", "tables":[
                    {"title":label,"fields":["代號","收盤"],"data":[["2330","2000"]]}]}
                self.assertTrue(fetch("20261210").empty)
                get.return_value.json.return_value["date"] = "20261210"
                self.assertEqual(fetch("20261210")["收盤價"].tolist(), [2000.0])

    def test_wrong_date_yahoo_missing_and_valid_yahoo_has_target_close(self):
        module = MagicMock()
        module.download.return_value = pd.DataFrame({"Close":[123.0]}, index=pd.DatetimeIndex(["2026-12-09"]))
        with patch.dict(sys.modules,{"yfinance":module}):
            self.assertTrue(build_prices._fetch_yahoo(["2330"],"2026-12-10").empty)
            module.download.return_value = pd.DataFrame({"Close":[123.0, 1900.0]},
                index=pd.DatetimeIndex(["2026-12-09","2026-12-10"]))
            self.assertEqual(build_prices._fetch_yahoo(["2330"],"2026-12-10")["收盤價"].tolist(),[1900.0])

    def test_unknown_price_does_not_block_verified_shares(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            raw = workbook("115/12/10")
            values = safe_fetch.parse_official(raw, "2026-12-10")
            safe_fetch.publish(root,"2026-12-10",values,raw)
            missing = pd.DataFrame(columns=["股票代號","收盤價"])
            with patch.dict(os.environ,{"REPORT_DATE":"2026-12-10"}), \
                patch.object(build_prices,"DATA_DIR",root/"data"), \
                patch.object(build_prices,"PRICE_DIR",root/"prices"), \
                patch.object(build_prices,"_fetch_twse",return_value=missing), \
                patch.object(build_prices,"_fetch_tpex",return_value=missing), \
                patch.object(build_prices,"_fetch_yahoo",return_value=missing):
                build_prices.main()
            self.assertEqual(report_guard.read_snapshot(root/"data_snapshots/2026-12-10.csv"),values)
            self.assertTrue(pd.read_csv(root/"prices/2026-12-10.csv").empty)
