import contextlib
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import build_change_table
import report_guard
import safe_fetch
import send_email

TODAY = "2026-12-03"
BASE = "2026-12-01"
PRIOR = "2026-12-02"


class RolloutTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.previous_cwd = Path.cwd()
        os.chdir(self.root)
        self.addCleanup(os.chdir, self.previous_cwd)
        for name in ("manifest", "data", "data_snapshots", "reports"):
            Path(name).mkdir()
        env = patch.dict(os.environ, {
            "REPORT_DATE": TODAY, "EMAIL_USERNAME": "mock", "EMAIL_PASSWORD": "mock",
            "GITHUB_RUN_ID": "100",
        })
        env.start()
        self.addCleanup(env.stop)
        for m in (report_guard, send_email):
            p = patch.object(m, "today_taipei", return_value=TODAY)
            p.start()
            self.addCleanup(p.stop)
        for func in ("send_with_smtp", "send_with_sendgrid"):
            p = patch.object(send_email, func)
            setattr(self,func,p.start())
            self.addCleanup(p.stop)

    def snapshot(self, day, shares, weight):
        p=self.root / "data_snapshots" / f"{day}.csv"
        p.write_text(f"股票代號,股票名稱,股數,持股權重\n2330,台積電,{shares},{weight}\n",encoding="utf-8")
        return p

    def marker(self, day, p):
        Path("manifest/verified_snapshot.json").write_text(json.dumps(
            dict(date=day, sha256=hashlib.sha256(p.read_bytes()).hexdigest())))

    def select(self):
        import io
        f=io.StringIO()
        with contextlib.redirect_stdout(f), patch.object(sys,"argv",["report_guard.py","select"]):
            report_guard.main()
        return f.getvalue().strip()

    def fixture(self, prior=BASE, current=100, previous=100):
        self.snapshot(prior,previous,9)
        p=self.snapshot(TODAY,current,10)
        self.marker(TODAY,p)
        (Path("data")/f"{TODAY}.csv").write_bytes(p.read_bytes())
        with patch.object(build_change_table,"OUT_DIR",Path("reports")):
            build_change_table.main()

    def workflow(self,run_id):
        day=self.select()
        if not day:
            return False
        report_guard.check_change(Path("."),day)
        claim=Path("manifest/mail_claims")/day
        claim.parent.mkdir(exist_ok=True)
        # Mirror the workflow's reserve-before-send order without Git or secrets.
        claim.write_text(f"{run_id}\n")
        with patch.dict(os.environ,{"GITHUB_RUN_ID":str(run_id)}):
            send_email.main()
        return True

    def test_late_issuer_never_downloads_or_publishes_or_sends(self):
        p=self.snapshot(PRIOR,100,9)
        self.marker(PRIOR,p)
        pw=MagicMock()
        section=pw.chromium.launch.return_value.new_context.return_value.new_page.return_value.locator.return_value
        section.inner_text.return_value="資料日期：115/12/2"
        with patch("playwright.sync_api.sync_playwright") as mocked, patch.object(safe_fetch,"publish") as publish:
            mocked.return_value.__enter__.return_value=pw
            self.assertFalse(safe_fetch.run(Path("."),TODAY))
            publish.assert_not_called()
            pw.chromium.launch.return_value.new_context.return_value.new_page.return_value.expect_download.assert_not_called()
        self.assertFalse(self.workflow(100))
        self.send_with_smtp.assert_not_called()
        self.send_with_sendgrid.assert_not_called()
        self.assertEqual(json.loads(Path("manifest/verified_snapshot.json").read_text())["date"],PRIOR)

    def test_missing_today_cannot_send_even_with_dated_marker(self):
        self.snapshot(PRIOR,100,9)
        Path("manifest/verified_snapshot.json").write_text(json.dumps(dict(date=TODAY,sha256="invalid")))
        with self.assertRaisesRegex(ValueError,"快照與來源驗證記錄不符"):
            self.workflow(100)
        self.send_with_smtp.assert_not_called()
        self.send_with_sendgrid.assert_not_called()

    def test_missing_baseline_cannot_send(self):
        self.marker(TODAY,self.snapshot(TODAY,100,10))
        with self.assertRaisesRegex(ValueError,"缺比較基期"):
            self.workflow(100)
        self.send_with_smtp.assert_not_called()

    def test_same_and_new_run_ids_stop_after_first_mock_delivery(self):
        self.fixture(prior=PRIOR)
        self.assertTrue(self.workflow(100))
        self.assertFalse(self.workflow(100))
        self.assertFalse(self.workflow(101))
        self.send_with_smtp.assert_called_once()
        self.assertIn("當日持股無異動",self.send_with_smtp.call_args.args[0])
        self.send_with_sendgrid.assert_not_called()

    def test_delayed_same_day_fetch_still_sends_once(self):
        from test_daily_recovery import workbook
        self.marker(PRIOR, self.snapshot(PRIOR, 100, 9))
        self.assertFalse(self.workflow(99))
        raw = workbook('115/12/03')
        safe_fetch.publish(self.root, TODAY, safe_fetch.parse_official(raw, TODAY), raw)
        with patch.object(build_change_table, 'OUT_DIR', self.root / 'reports'):
            build_change_table.main()
        self.assertTrue(self.workflow(100))
        self.assertFalse(self.workflow(100))
        self.assertFalse(self.workflow(101))
        self.send_with_smtp.assert_called_once()
        self.send_with_sendgrid.assert_not_called()

    def test_previous_day_archive_never_calls_mail_transport(self):
        from test_daily_recovery import workbook
        self.marker(PRIOR, self.snapshot(PRIOR, 100, 9))
        raw = workbook('115/12/02')
        path = safe_fetch.capture_recovery(self.root, PRIOR, PRIOR, raw)
        self.assertEqual(path.read_bytes(), raw)
        self.assertFalse(self.workflow(100))
        self.send_with_smtp.assert_not_called()
        self.send_with_sendgrid.assert_not_called()
        self.assertFalse((self.root / 'manifest/mail_claims').exists())

    def test_timeout_claim_remains_and_no_resend(self):
        self.fixture(prior=PRIOR)
        self.send_with_smtp.side_effect=TimeoutError("mock ambiguous result")
        with self.assertRaises(TimeoutError):
            self.workflow(100)
        self.assertFalse(self.workflow(100))
        self.assertFalse(self.workflow(101))
        self.send_with_smtp.assert_called_once()
        self.send_with_sendgrid.assert_not_called()

    def test_gap_with_change_labels_share_difference_not_trading(self):
        self.fixture(current=120)
        self.assertTrue(self.workflow(100))
        html=self.send_with_smtp.call_args.args[0]
        self.assertIn(BASE,html)
        self.assertIn(TODAY,html)
        self.assertIn("+20</td>",html)
        self.assertIn("非必然為單日",html)
        self.assertIn("股數變化（較基期）",html)
        self.assertIn("比較區間跨日",html)
        self.assertNotIn("買賣超股數",html)

    def test_gap_with_no_net_change_does_not_say_unchanged_today(self):
        self.fixture()
        self.assertTrue(self.workflow(100))
        html=self.send_with_smtp.call_args.args[0]
        self.assertNotIn("當日持股無異動",html)
        self.assertIn("較基期股數無淨變化",html)
        self.assertIn("+1.00%",html)

if __name__=="__main__":
    unittest.main(verbosity=2)
