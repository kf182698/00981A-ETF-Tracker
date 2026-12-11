"""Strict holdings validation and freshness gate for the 00981A report."""
import csv
import hashlib
import json
import os
import re
import sys
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from zoneinfo import ZoneInfo

COST_NOTICE = "成本與損益資料待核對，暫不顯示。"
FIELDS = ["股票代號","股票名稱","股數","持股權重"]

def number(raw, field, integer=False, zero=True):
    s = str(raw).strip().replace(",", "")
    try:
        v = Decimal(s)
    except InvalidOperation as e:
        raise ValueError(f"無效{field}: {raw!r}") from e
    if not v.is_finite() or v < 0 or (not zero and v == 0) or (integer and v != int(v)):
        raise ValueError(f"無效{field}: {raw!r}")
    return int(v) if integer else v

def code(raw):
    s = str(raw).strip()
    if not re.fullmatch(r"[1-9]\d{3}", s):
        raise ValueError(f"無效股票代號: {raw!r}")
    return s

def csv_rows(path, columns):
    with path.open(encoding="utf-8-sig", newline="") as f:
        reader=csv.DictReader(f)
        if not reader.fieldnames or len(reader.fieldnames)!=len(set(reader.fieldnames)) or set(columns)-set(reader.fieldnames):
            raise ValueError(f"{path.name} 欄位不符")
        return list(reader)

def validate_positions(rows):
    result={}
    for raw, name, shares, weight in rows:
        k=code(raw)
        if k in result or not name or not str(name).strip():
            raise ValueError(f"重複代號或名稱缺漏: {k}")
        w=number(weight,"權重")
        result[k]=(str(name).strip(),number(shares,"股數",True,False),w)
    if not result or not 0 < sum(r[2] for r in result.values()) <= 101:
        raise ValueError("持股資料為空或權重合計異常")
    return result

def read_snapshot(path):
    return validate_positions([tuple(r[k] for k in FIELDS) for r in csv_rows(path,FIELDS)])

def fingerprint(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()

def today_taipei():
    return datetime.now(ZoneInfo("Asia/Taipei")).date().isoformat()

def paths_for(root, day):
    if date.fromisoformat(day).isoformat()!=day:
        raise ValueError("非標準日期")
    files=sorted((root/"data_snapshots").glob("????-??-??.csv"))
    prior=[p for p in files if p.stem<day]
    if not prior:
        raise ValueError("缺比較基期")
    return root/"data_snapshots"/f"{day}.csv",prior[-1]

def choose_date(root, day):
    marker=root/"manifest"/"verified_snapshot.json"
    if not marker.exists():
        return False
    value=json.loads(marker.read_text())
    if value.get("date")!=day:
        return False
    snap,_=paths_for(root,day)
    if not snap.is_file() or value.get("sha256")!=fingerprint(snap):
        raise ValueError("快照與來源驗證記錄不符")
    if (root/"manifest"/"mail_claims"/day).exists():
        return False
    return True

def check_change(root, day):
    tp,bp=paths_for(root,day)
    a,b=read_snapshot(tp),read_snapshot(bp)
    f=["股票代號","股票名稱","今日股數","昨日股數","今日權重%","昨日權重%","買賣超股數","權重Δ%"]
    vals=csv_rows(root/"reports"/f"change_table_{day}.csv",f)
    seen=set()
    for r in vals:
        k=code(r["股票代號"])
        if k in seen or k not in a.keys()|b.keys():
            raise ValueError(f"變化表出現重複或多餘代號: {k}")
        seen.add(k)
        ta,tb=a.get(k,("",0,Decimal(0))),b.get(k,("",0,Decimal(0)))
        if (r["股票名稱"].strip()!=(ta[0] or tb[0])
            or number(r["今日股數"],"今日股數",True)!=ta[1]
            or number(r["昨日股數"],"基期股數",True)!=tb[1]
            or abs(number(r["今日權重%"],"今日權重")-ta[2])>Decimal(".000001")
            or abs(number(r["昨日權重%"],"基期權重")-tb[2])>Decimal(".000001")
            or Decimal(r["買賣超股數"])!=ta[1]-tb[1]
            or abs(Decimal(r["權重Δ%"])-(ta[2]-tb[2]))>Decimal(".0050001")):
            raise ValueError(f"變化表與快照不一致: {k}")
    if seen!=a.keys()|b.keys():
        raise ValueError("變化表缺少股票")
    return bp.stem, all(a.get(k,("",0,0))[1]==b.get(k,("",0,0))[1] for k in seen)

def main():
    cmd=sys.argv[1]
    root=Path(".")
    day=os.environ.get("REPORT_DATE") or today_taipei()
    if cmd=="select":
        # Manual dispatch follows the same freshness rule; no historical mail.
        if day!=today_taipei():
            print("[no_send] not_today", file=sys.stderr)
        elif choose_date(root,day):
            print(day)
            return
        elif (root/"manifest"/"mail_claims"/day).is_file():
            print("[no_send] date_already_reserved (not proof of delivery)", file=sys.stderr)
        else:
            print("[no_send] no_verified_snapshot_today", file=sys.stderr)
        print("")
    elif cmd=="validate":
        print(check_change(root,day))
    else:
        raise ValueError(cmd)
if __name__=="__main__":
    main()
