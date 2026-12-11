# build_prices.py — 產出 prices/YYYY-MM-DD.csv（TWSE/TPEx 優先，缺的用 Yahoo 補）
import math, os, re, tempfile, time
from pathlib import Path
from datetime import date
from urllib.parse import quote
from report_guard import today_taipei
import pandas as pd
import requests

DATA_DIR   = Path("data")
PRICE_DIR  = Path("prices")

TWSE_API_1 = "https://www.twse.com.tw/rwd/zh/afterTrading/MI_INDEX?date={date}&type=ALLBUT0999&response=json"
TWSE_API_2 = "https://www.twse.com.tw/exchangeReport/MI_INDEX?response=json&date={date}&type=ALLBUT0999"
TPEx_API   = "https://www.tpex.org.tw/www/zh-tw/afterTrading/dailyQuotes?date={date}&id=&response=json"

HEADERS = {
    "User-Agent":"Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36"
}

def _norm_date(raw: str) -> str:
    s = (raw or "").strip()
    if not s:
        return today_taipei()
    if re.fullmatch(r"\d{8}", s):
        s = f"{s[:4]}-{s[4:6]}-{s[6:]}"
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", s):
        raise ValueError("REPORT_DATE 必須是 YYYY-MM-DD")
    return date.fromisoformat(s).isoformat()


def _clean_price(x):
    if pd.isna(x):
        return None
    try:
        v = float(str(x).replace(",", "").strip().removeprefix("X"))
    except (ValueError, TypeError):
        return None
    return v if math.isfinite(v) and v > 0 else None


def _dated_response(j, expected):
    raw = str(j.get("date") or "")
    match = re.fullmatch(r"(\d{3,4})[/.-](\d{1,2})[/.-](\d{1,2})", raw)
    if match:
        y,m,d = map(int,match.groups())
        raw = f"{y + (1911 if y < 1911 else 0):04d}{m:02d}{d:02d}"
    return str(j.get("stat", "")).lower() == "ok" and raw == expected

def _extract_code_price_from_table(headers, rows):
    """從一張表提取 (code, close)；欄名容錯：代號/證券代號/股票代號；收盤/收盤價/收盤價(元)/Close"""
    code_idx = price_idx = None
    for i, h in enumerate(headers):
        hh = str(h).strip()
        if code_idx is None and any(k in hh for k in ["證券代號", "股票代號", "代號", "Code"]):
            code_idx = i
        if price_idx is None and any(k in hh for k in ["收盤價", "收盤", "Close"]):
            price_idx = i
    if code_idx is None or price_idx is None:
        return pd.DataFrame(columns=["股票代號","收盤價"])

    out = []
    for r in rows:
        try:
            code = str(r[code_idx]).strip()
            price = _clean_price(r[price_idx])
            if code and re.fullmatch(r"\d{4}", code) and price is not None:
                out.append((code, price))
        except:
            continue
    return pd.DataFrame(out, columns=["股票代號","收盤價"])

def _fetch_twse(date_yyyymmdd: str) -> pd.DataFrame:
    for api in (TWSE_API_1, TWSE_API_2):
        try:
            resp = requests.get(api.format(date=date_yyyymmdd), headers=HEADERS, timeout=30)
            resp.raise_for_status()
            j = resp.json()
            if not _dated_response(j, date_yyyymmdd):
                continue
            if "tables" in j:
                tables = ((t.get("fields", []), t.get("data", [])) for t in j["tables"]
                          if "每日收盤行情" in (t.get("title") or ""))
            else:
                tables = ((j[k], j.get("data"+k[6:],[])) for k in j if k.startswith("fields")
                          and "每日收盤行情" in (j.get("title"+k[6:]) or ""))
            for headers, rows in tables:
                df = _extract_code_price_from_table(headers, rows)
                if not df.empty:
                    return df
        except (requests.RequestException, ValueError, TypeError, AttributeError) as e:
            print("[twse] failed:", e)
    return pd.DataFrame(columns=["股票代號","收盤價"])


def _fetch_tpex(date_yyyymmdd: str) -> pd.DataFrame:
    try:
        source_date = _norm_date(date_yyyymmdd).replace("-", "/")
        resp = requests.get(TPEx_API.format(date=quote(source_date, safe="")), headers=HEADERS, timeout=30)
        resp.raise_for_status()
        j = resp.json()
        if _dated_response(j, date_yyyymmdd):
            for t in j.get("tables", []):
                if t.get("title") == "上櫃股票行情":
                    return _extract_code_price_from_table(t.get("fields", []), t.get("data", []))
    except (requests.RequestException, ValueError, TypeError, AttributeError) as e:
        print("[tpex] failed:", e)
    return pd.DataFrame(columns=["股票代號","收盤價"])

def _fetch_yahoo(codes, date_str):
    """逐檔嘗試 Yahoo（.TW -> .TWO），回傳 DataFrame(code, close)"""
    try:
        import yfinance as yf
    except Exception:
        print("[yahoo] yfinance not installed; skip")
        return pd.DataFrame(columns=["股票代號","收盤價"])

    start = pd.to_datetime(date_str)
    end   = (start + pd.Timedelta(days=1)).strftime("%Y-%m-%d")

    out = []
    for code in codes:
        close = None
        for suf in [".TW", ".TWO"]:
            try:
                df = yf.download(code + suf, start=date_str, end=end, interval="1d", progress=False, auto_adjust=False, threads=False)
                if isinstance(df, pd.DataFrame) and not df.empty and "Close" in df.columns:
                    closes = df["Close"]
                    if isinstance(closes, pd.DataFrame):
                        if list(closes.columns) != [code + suf]:
                            continue
                        closes = closes.iloc[:, 0]
                    if not isinstance(closes.index, pd.DatetimeIndex):
                        continue
                    idx = closes.index
                    if idx.tz is not None:
                        idx = idx.tz_convert("Asia/Taipei")
                    rows = closes[idx.date == start.date()]
                    if len(rows) == 1 and (v := _clean_price(rows.iloc[0])) is not None:
                        close = v
                        break
            except Exception as e:
                print(f"[yahoo] {code}{suf} fail:", e)
                time.sleep(0.5)
        if close is not None:
            out.append((code, close))
    return pd.DataFrame(out, columns=["股票代號","收盤價"])

def main():
    date_str = _norm_date(os.getenv("REPORT_DATE"))
    yyyymmdd = date_str.replace("-", "")
    src = DATA_DIR / f"{date_str}.csv"
    if not src.exists():
        raise SystemExit(f"找不到當日持股 CSV：{src}")

    # 代號清單（字串）
    codes = pd.read_csv(src, encoding="utf-8-sig", dtype={"股票代號": str})["股票代號"].astype(str).str.strip().unique().tolist()

    twse = _fetch_twse(yyyymmdd)
    tpex = _fetch_tpex(yyyymmdd)
    px = pd.concat([twse, tpex], ignore_index=True).drop_duplicates()
    conflicts = px["股票代號"].duplicated(keep=False)
    conflicting_codes = set(px.loc[conflicts, "股票代號"])
    if conflicting_codes:
        print("[prices] conflicting official prices left blank:", sorted(conflicting_codes))
    px = px[~conflicts]

    # Yahoo 補齊缺的
    miss = sorted(set(codes) - set(px["股票代號"]) - conflicting_codes)
    if miss:
        print("[price] missing from TWSE/TPEx:", miss[:10], "..." if len(miss)>10 else "")
        ydf = _fetch_yahoo(miss, date_str)
        px = pd.concat([px, ydf], ignore_index=True).drop_duplicates("股票代號")

    # 最終只保留需要的代號
    px = px[px["股票代號"].isin(codes)].copy()
    px["收盤價"] = pd.to_numeric(px["收盤價"], errors="coerce")

    out = PRICE_DIR / f"{date_str}.csv"
    out.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=out.parent) as tmp:
        temp = Path(tmp) / out.name
        px.to_csv(temp, index=False, encoding="utf-8-sig")
        temp.replace(out)
    print(f"[prices] {len(px)}/{len(codes)} saved -> {out}")

if __name__ == "__main__":
    main()
