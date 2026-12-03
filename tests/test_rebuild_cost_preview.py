from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from scripts.rebuild_cost_preview import replay

class ReplayTests(TestCase):
    def build(self, samples):
        t=TemporaryDirectory()
        self.addCleanup(t.cleanup)
        p=Path(t.name)
        (p/"data_snapshots").mkdir()
        (p/"prices").mkdir()
        for d,q,price in samples:
            (p/"data_snapshots"/f"{d}.csv").write_text("股票代號,股票名稱,股數\n2330,A,"+str(q)+"\n")
            if price:
                (p/"prices"/f"{d}.csv").write_text("股票代號,收盤價\n2330,"+str(price)+"\n")
        return p
    def run_case(self,samples,calendar):
        return replay(self.build(samples), set(map(date.fromisoformat,calendar)))
    def test_missing_purchase_tracks_shares_not_cost(self):
        hs,_,_,_=self.run_case([("2026-11-26",10,100),("2026-11-27",20,None)],["2026-11-26","2026-11-27"])
        self.assertEqual(hs[-1][3:6],(20,None,"unknown"))
    def test_gap_never_uses_last_day_price_as_fill(self):
        hs,es,_,s=self.run_case([("2026-11-25",100,100),("2026-11-27",50,150)],["2026-11-25","2026-11-26","2026-11-27"])
        self.assertEqual(hs[-1][3],50)
        self.assertIsNone(es[-1][8])
        self.assertEqual(s["potential_trading_dates_without_snapshot"],["2026-11-26"])
    def test_replay_idempotent_and_partial_sell(self):
        a=[("2026-11-26",10,100),("2026-11-27",5,130)]
        p=self.build(a)
        dates=set(map(date.fromisoformat,[r[0] for r in a]))
        first=replay(p,dates)
        self.assertEqual(first,replay(p,dates))
        self.assertEqual(first[0][-1][4],500)
        self.assertEqual(first[1][-1][8],150)
    def test_gap_buy_unknown(self):
        hs,_,_,_=self.run_case([("2026-11-25",50,100),("2026-11-27",100,150)],["2026-11-25","2026-11-26","2026-11-27"])
        self.assertEqual(hs[-1][3],100)
        self.assertIsNone(hs[-1][4])
    def test_opening_cost_not_zero(self):
        hs,_,_,s=self.run_case([("2026-11-26",10,None)],["2026-11-26"])
        self.assertIsNone(hs[0][4])
        self.assertEqual(s["opening_unknown"],1)
