"""Read-only-input, snapshot-based research preview; never deploy or send."""
import argparse
import csv
import json
from datetime import date
from decimal import Decimal, InvalidOperation, localcontext
from pathlib import Path

def rows(path):
    with path.open(encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))

def price(value):
    try:
        p = Decimal((value or "").replace(",", "").strip())
        return p if p.is_finite() and p > 0 else None
    except InvalidOperation:
        return None

def load_snapshot(path):
    result = {}
    for r in rows(path):
        code = r["股票代號"].strip()
        v = Decimal(r["股數"].replace(",", "").strip())
        if not code or code in result or not v.is_finite() or v <= 0 or v != v.to_integral_value():
            raise ValueError(f"{path.name}: invalid holding {code!r} / {v}")
        result[code] = (r["股票名稱"].strip(), int(v))
    if not result:
        raise ValueError(f"{path.name}: empty snapshot")
    return result

def load_prices(path):
    result = {}
    if path.exists():
        for r in rows(path):
            code = r["股票代號"].strip()
            if not code or code in result:
                raise ValueError(f"{path.name}: invalid or duplicate price code {code!r}")
            result[code] = price(r.get("收盤價"))
    return result

def replay(data, calendar):
    paths = sorted((data / "data_snapshots").glob("????-??-??.csv"))
    if not paths:
        raise ValueError("No snapshots")
    observed = [date.fromisoformat(p.stem) for p in paths]
    if set(observed) - calendar:
        raise ValueError("Snapshot dates absent from supplied session list")
    missing = sorted(d for d in calendar - set(observed) if observed[0] <= d <= observed[-1])
    old, previous = {}, None
    holding_rows, events, daily = [], [], []
    for d, path in zip(observed, paths):
        snapshot = load_snapshot(path)
        prices = load_prices(data / "prices" / path.name)
        gap = [g.isoformat() for g in missing if previous and previous < g < d]
        new = {}
        for code in sorted(set(old) | set(snapshot)):
            old_name, before, book, reason = old.get(code, ("", 0, Decimal(0), ""))
            name, after = snapshot.get(code, (old_name, 0))
            p = prices.get(code)
            delta = after - before
            if delta > 0:
                if gap or p is None or book is None:
                    if gap or p is None:
                        reason = ";".join(filter(None, [reason, "missing_trading_snapshot" if gap else "", "opening_price_missing" if previous is None and p is None else ("buy_price_missing" if p is None else "")]))
                    book = None
                else:
                    book += delta * p
            if delta < 0:
                sold = -delta
                with localcontext() as ctx:
                    ctx.prec = 40
                    allocated = book * Decimal(sold) / Decimal(before) if book is not None else None
                    guess = None if gap or p is None or allocated is None else p * sold - allocated
                    event_reason = ";".join(filter(None, ["missing_trading_snapshot" if gap else "", "sale_price_missing" if p is None else "", "cost_unknown" if allocated is None else ""]))
                    events.append((d, previous, code, name, sold, int(after == 0), p, allocated, guess, event_reason))
                    if allocated is not None:
                        book -= allocated
            if after:
                new[code] = (name, after, book, reason)
                holding_rows.append((d, code, name, after, book, "estimated" if book is not None else "unknown", reason, p, (p * after) if p is not None else None))
        if {k:v[1] for k,v in new.items()} != {k:v[1] for k,v in snapshot.items()}:
            raise AssertionError(f"Quantity mismatch: {d}")
        daily.append((d, previous, ",".join(gap), len(new), sum(v[2] is None for v in new.values()), 0))
        old, previous = new, d
    summary = dict(first_date=str(observed[0]), last_date=str(observed[-1]), snapshots=len(observed),
                   potential_trading_dates_without_snapshot=list(map(str, missing)),
                   quantity_mismatch_dates=0, opening_unknown=sum(r[4] is None for r in holding_rows if r[0]==observed[0]),
                   latest_unknown=sum(v[2] is None for v in old.values()),
                   sale_events=len(events), sale_estimates_unknown=sum(r[8] is None for r in events),
                   exits=sum(r[5] for r in events), exits_missing_same_day_price=sum(r[5] and r[6] is None for r in events))
    return holding_rows, events, daily, summary

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--repo", required=True, type=Path)
    p.add_argument("--sessions", required=True, type=Path)
    p.add_argument("--output", required=True, type=Path)
    args=p.parse_args()
    calendar={date.fromisoformat(s) for s in args.sessions.read_text().splitlines() if s}
    holdings, events, daily, summary=replay(args.repo,calendar)
    args.output.mkdir(parents=True,exist_ok=False)
    outputs=[
        ("holdings.csv",["date","code","name","shares","estimated_cost","cost_status","reason","snapshot_close","quote_market_value"],holdings),
        ("reductions.csv",["date","previous_snapshot","code","name","net_shares_reduced","exit","snapshot_close","allocated_estimated_cost","estimated_realized_pnl","reason"],events),
        ("daily.csv",["date","previous_snapshot","missing_sessions","holdings","unknown_cost_holdings","quantity_mismatches"],daily)]
    for name, cols, content in outputs:
        with (args.output/name).open("w",encoding="utf-8-sig",newline="") as f:
            w=csv.writer(f); w.writerow(cols);w.writerows(content)
    result=json.dumps(summary, ensure_ascii=False, indent=2)
    (args.output/"summary.json").write_text(result+"\n")
    print(result)
if __name__=="__main__":
    main()
