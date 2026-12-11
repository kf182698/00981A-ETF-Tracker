"""Only accept an official, dated XLSX; retain trustworthy existing snapshots."""
import csv
import io
import json
import os
import re
import tempfile
from datetime import date, timedelta
from pathlib import Path
from urllib.parse import urlparse

from openpyxl import Workbook, load_workbook

from report_guard import FIELDS, fingerprint, number, read_snapshot, today_taipei, validate_positions

INFO="https://www.ezmoney.com.tw/ETF/Fund/Info?fundCode=49YTW#asset"

def extract_date(text):
    dates=set()
    for y,m,d in re.findall(r"資料日期\s*[:：]\s*(\d{3,4})[/-](\d{1,2})[/-](\d{1,2})",text):
        yy=int(y)+(1911 if len(y)==3 else 0)
        dates.add(date(yy,int(m),int(d)).isoformat())
    if len(dates)!=1:
        raise ValueError("官網資料日期缺漏或互相衝突")
    return dates.pop()

def parse_official(content, expected):
    if content[:4]!=b"PK\x03\x04" or len(content)>8*1024*1024:
        raise ValueError("官網回傳不是有效 XLSX")
    from zipfile import ZipFile
    with ZipFile(io.BytesIO(content)) as z:
        if sum(f.file_size for f in z.infolist())>64*1024*1024:
            raise ValueError("XLSX 展開容量異常")
    wb=load_workbook(io.BytesIO(content),data_only=True,read_only=True)
    try:
        candidates=[]
        mmdd=date.fromisoformat(expected)
        for sheet in wb:
            if (sheet.max_row or 0)>2000 or (sheet.max_column or 0)>100:
                raise ValueError("XLSX 資料範圍異常")
            rows=list(sheet.iter_rows())
            strings=" ".join(str(c.value) for row in rows for c in row if c.value is not None)
            for i,row in enumerate(rows):
                values=[str(c.value).strip() for c in row]
                must=["股票代號","股票名稱","持股權重"]
                if not all(k in values for k in must):
                    continue
                if any(values.count(k)!=1 for k in must):
                    raise ValueError("XLSX 欄位重複")
                k,n,w=[values.index(k) for k in must]
                shares=[j for j,v in enumerate(values) if re.fullmatch(rf"0?{mmdd.month}/0?{mmdd.day}\s*股數",v) or v in ("股數","持有股數","今日股數")]
                if len(shares)!=1 or extract_date(strings)!=expected:
                    raise ValueError("XLSX 持股日期或股數欄位與官網日期不符")
                out=[]
                for data in rows[i+1:]:
                    if all(c.value is None for c in data):
                        if out: break
                        continue
                    if data[k].value is None and data[n].value is None:
                        if out: break
                        continue
                    cell=data[w]
                    weight=cell.value
                    if isinstance(weight,str) and weight.strip().endswith("%"):
                        if "%" in cell.number_format:
                            raise ValueError("XLSX 權重格式有歧義")
                        weight=weight.strip()[:-1]
                    elif "%" in cell.number_format:
                        if cell.number_format not in ("0%","0.0%","0.00%","0.000%","0.0000%"):
                            raise ValueError("不支援的百分比格式")
                        weight=number(weight,"權重")*100
                    out.append((data[k].value,data[n].value,data[shares[0]].value,weight))
                candidates.append(validate_positions(out))
        if len(candidates)!=1:
            raise ValueError("未找到唯一的股票持股工作表")
        return candidates[0]
    finally:
        wb.close()

def same_or_create(path, render, compare=None):
    path.parent.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(dir=path.parent) as tmp:
        name=Path(tmp)/path.name
        render(name)
        try:
            os.link(name,path)
        except FileExistsError:
            equal=compare(name,path) if compare else name.read_bytes()==path.read_bytes()
            if not equal:
                raise ValueError(f"同日資料不同，拒絕覆寫 {path.name}")

def publish(root, day, values, raw):
    daily=root/"data"/f"{day}.csv"
    snap=root/"data_snapshots"/f"{day}.csv"
    archive=root/"archive"/day[:7]/f"ETF_Investment_Portfolio_{day.replace('-','')}.xlsx"
    original=root/"archive_raw"/day[:7]/f"{day}.xlsx"
    existing=[p for p in (daily,snap) if p.exists() and read_snapshot(p)!=values]
    if existing:
        raise ValueError(f"同日正式持股已存在且不同: {existing[0].name}")
    def render_csv(p):
        with p.open("w",encoding="utf-8-sig",newline="") as f:
            w=csv.writer(f);w.writerow(FIELDS)
            for k,row in sorted(values.items()):w.writerow((k,*row))
    def render_xlsx(p):
        book=Workbook()
        for i, sheet in enumerate((book.active,book.create_sheet("with_prices"))):
            sheet.title=("holdings","with_prices")[i]
            sheet.append(FIELDS+(["收盤價"] if i else []))
            for k,(name,shares,weight) in sorted(values.items()):
                sheet.append([k,name,shares,float(weight)]+([None] if i else []))
        book.save(p)
    def compare_xlsx(p,q):
        def get(fp):
            book=load_workbook(fp,read_only=True,data_only=True)
            try:return validate_positions(list(book["holdings"].values)[1:])
            finally:book.close()
        return get(p)==get(q)
    same_or_create(original,lambda p:p.write_bytes(raw),lambda a,b:parse_official(b.read_bytes(),day)==values)
    same_or_create(archive,render_xlsx,compare_xlsx)
    for p in (daily,snap):
        same_or_create(p,render_csv,lambda a,b:read_snapshot(a)==read_snapshot(b))
    target=root/"manifest"
    target.mkdir(exist_ok=True)
    for name,content in {
        "effective_date.txt":day+"\n",
        "verified_snapshot.json":json.dumps({"date":day,"sha256":fingerprint(snap)},sort_keys=True)+"\n"}.items():
        dst=target/name
        with tempfile.TemporaryDirectory(dir=target) as tmp:
            p=Path(tmp)/name;p.write_text(content);p.replace(dst)

def xlsx_url(url):
    u=urlparse(url)
    if u.scheme!="https" or u.hostname not in {"www.ezmoney.com.tw","ezmoney.com.tw"} or u.username or u.password or u.port not in (None,443):
        raise ValueError("XLSX 網址必須為官方 HTTPS 網址")
    return url

def capture_recovery(root, expected, page_day, content, page_positions=None):
    """Keep old source bytes isolated; never advance manifests or create a report."""
    requested = date.fromisoformat(expected)
    if requested.isoformat() != expected or page_day != expected:
        raise ValueError("補檔要求日期、官網日期不符")
    positions = parse_official(content, expected)
    if page_positions is not None and positions != page_positions:
        raise ValueError("官網頁面與 XLSX 逐檔資料不符")
    path = root / "recovery_raw" / f"{expected}.xlsx"
    same_or_create(path, lambda tmp: tmp.write_bytes(content))
    print(f"[archived] {expected}: {len(positions)} 檔, SHA-256={fingerprint(path)}")
    return path


def run(root, expected, *, archive_previous=False):
    previous = date.fromisoformat(expected) - timedelta(days=1)
    recovered_day = None
    from playwright.sync_api import sync_playwright
    with sync_playwright() as pw:
        browser=pw.chromium.launch()
        try:
            context=browser.new_context(accept_downloads=True,locale="zh-TW")
            page=context.new_page();page.goto(INFO.split("#")[0],wait_until="domcontentloaded",timeout=50000)
            page.get_by_role("link",name="基金投資組合",exact=True).click(timeout=30000)
            section=page.locator("#asset")
            section.get_by_role("button",name="匯出XLSX檔",exact=True).wait_for(timeout=30000)
            day=extract_date(section.inner_text())
            if day!=expected:
                if archive_previous and day == previous.isoformat() and previous.weekday() < 5:
                    recovered_day = day
                else:
                    print(f"[skip] 官方資料日 {day}，不是 {expected}")
                    return False
            table = section.locator("table").filter(has_text="股票代號")
            raw_rows = table.locator("tr").evaluate_all(
                "(rows) => rows.map(r => Array.from(r.cells).map(c => c.innerText.trim()))")
            header = ["股票代號", "股票名稱", "股數", "持股權重"]
            if raw_rows.count(header) != 1:
                raise ValueError("官網持股欄位不符")
            page_positions = validate_positions([
                (code, name, shares, weight.rstrip("%"))
                for code, name, shares, weight in raw_rows[raw_rows.index(header)+1:]
            ])
            override=os.environ.get("HOLDINGS_XLSX_URL")
            if override:
                response=context.request.get(xlsx_url(override),headers={"Referer":INFO},max_redirects=0,timeout=30000)
                if not response.ok: raise RuntimeError(f"XLSX HTTP {response.status}")
                content=response.body()
            else:
                button=section.get_by_role("button",name="匯出XLSX檔",exact=True)
                with page.expect_download(timeout=30000) as event:
                    button.click()
                download=event.value
                # A client-side Blob is permitted only when it originates on the same official host.
                xlsx_url(download.url.removeprefix("blob:"))
                content=download.path().read_bytes()
            if recovered_day:
                capture_recovery(root, recovered_day, day, content, page_positions)
                return False
            values=parse_official(content,day)
            if values != page_positions:
                raise ValueError("官網頁面與 XLSX 逐檔資料不符")
            # A download begun just before midnight must not publish after rollover.
            if archive_previous and day != today_taipei():
                capture_recovery(root, day, day, content, page_positions)
                return False
            publish(root,day,values,content)
            return True
        finally:
            browser.close()

if __name__=="__main__":
    expected=os.environ.get("REPORT_DATE") or today_taipei()
    if expected!=today_taipei():
        raise SystemExit("定期流程只處理台北當日資料")
    ready=run(Path("."),expected,archive_previous=os.environ.get("ARCHIVE_PREVIOUS")=="1")
    if os.environ.get("GITHUB_OUTPUT"):
        with open(os.environ["GITHUB_OUTPUT"],"a") as f:
            f.write(f"ready={str(ready).lower()}\n")
