# -*- coding: utf-8 -*-
"""
국내/미국 상장 ETF 1주 수익률 Top 10 / Worst 10  ->  docs/data.json

TW5_KR.py(국내), TW5_US.py(미국)의 계산 규칙을 그대로 옮긴 통합 버전입니다.
웹페이지(docs/index.html)가 이 스크립트가 만든 data.json을 읽어서 보여줍니다.

[국내] 네이버 금융 / 레버리지·인버스 제외 / 신규상장(1주 전 종가 없음) 제외 / 거래대금 0 제외
[미국] 나스닥트레이더 ETF 목록 + 야후 파이낸스 / 레버리지·인버스 제외 / 신규상장 제외 / 시총 $50M 이상
- 가격 수익률이며 분배금은 반영하지 않습니다.

[사용법]
  python scripts/build_data.py                # 국내 + 미국
  python scripts/build_data.py --market kr    # 국내만
  python scripts/build_data.py --market us    # 미국만
  (의존성: requests, pandas)

한쪽 시장이 실패해도 다른 시장의 결과는 저장하고, 실패한 쪽은 직전 데이터를 유지한 채
stale(오래된 데이터) 표시를 남깁니다. 실패가 있으면 종료 코드 1로 끝납니다.
"""
import argparse
import datetime as dt
import io
import json
import os
import re
import sys
import time
import traceback
from concurrent.futures import ThreadPoolExecutor

import pandas as pd
import requests
import urllib3

# 회사 보안장비 인증서 문제 대응(로컬 실행용): 윈도우 인증서 저장소 사용 시도. 없으면 건너뜀
try:
    import truststore
    truststore.inject_into_ssl()
except Exception:
    pass
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_OUT = os.path.join(ROOT, "docs", "data.json")
KST = dt.timezone(dt.timedelta(hours=9))

TOP_N = 10
H = {"User-Agent": "Mozilla/5.0"}

# ---- 미국 설정 (TW5_US.py와 동일) ----
MIN_CAP = 50_000_000        # 최소 시가총액(달러) = 5천만달러
MAX_CHECK = 300             # 시총 확인을 위해 위(아래)에서부터 최대 몇 개까지 볼지
CHUNK = 200                 # 진행 상황 표시 단위(종목 수)
WORKERS = 8                 # 동시 요청 수 (너무 키우면 야후가 제한할 수 있음)
US_MIN_DOWNLOAD_RATIO = 0.5  # 가격을 받은 종목이 목록의 이 비율 미만이면 실패로 처리

# ---- 국내 최소 대상 수 (이보다 적으면 데이터 수집 실패로 처리) ----
KR_MIN_FINAL = 100
US_MIN_RET = 500

# 종목명에 아래 패턴이 있으면 '1배가 아닌 ETF'로 보고 제외
KR_EXCLUDE_PATTERN = (
    r"레버리지|인버스|곱버스|\d(?:\.\d)?\s*[Xx]|[Ll]everage|[Ii]nverse|[Bb]ull|[Bb]ear|\d(?:\.\d)?\s*배"
)
US_EXCLUDE_PATTERN = (
    r"\bUltra(?:Pro|Short)\b|\bUltra\b(?![\s-]*Short)"
    r"|(?<![\w.])-?\d(?:\.\d+)?\s*[Xx]\b"
    r"|\bLeverag\w*|\bInverse\b|\bBull\b|\bBear\b|\bDaily Target\b|\bGeared\b|\bDouble\b|\bTriple\b"
    r"|\bShort\b(?![\s-]*(?:Term|Duration|Maturity|Dated|Interest|Horizon|Bond|Treasury|Treasuries"
    r"|Government|Gov|Corporate|Municipal|Muni|Credit|Income|Tenor|Float|Dur)\b)"
)
# 이름만으로 못 거르는 종목이 있으면 티커를 여기에 직접 추가하세요.
KR_EXCLUDE_TICKERS = set()
US_EXCLUDE_TICKERS = set()


def log(*a):
    print(*a, flush=True)


def http_get(url, **kw):
    """인증서 오류(SSLError)가 나면 검증을 끄고 한 번 더 시도 (원본 스크립트와 동일)"""
    kw.setdefault("headers", H)
    kw.setdefault("timeout", 30)
    try:
        return requests.get(url, **kw)
    except requests.exceptions.SSLError:
        return requests.get(url, verify=False, **kw)


# =====================================================================
# 국내 (TW5_KR.py)
# =====================================================================
def kr_get_realtime():
    """전체 ETF 실시간 시세 (1회 호출)"""
    r = http_get("https://finance.naver.com/api/sise/etfItemList.nhn", timeout=15)
    r.encoding = "euc-kr"
    df = pd.DataFrame(r.json()["result"]["etfItemList"])

    # 거래대금 항목 이름이 다를 수 있어(네이버 오타 'amonut' 포함) 여러 후보를 확인
    amt_col = next((c for c in ("amount", "amonut", "tradeAmount") if c in df.columns), None)
    if amt_col is not None:
        amount = pd.to_numeric(df[amt_col], errors="coerce")
    elif "quant" in df.columns:          # 거래대금이 없으면 거래량으로 대체
        amount = pd.to_numeric(df["quant"], errors="coerce")
    else:
        log("※ 거래대금 항목을 찾지 못해 거래 여부 필터를 건너뜁니다. 받은 항목:", list(df.columns))
        amount = pd.Series(1, index=df.index)

    return pd.DataFrame({
        "티커": df["itemcode"],
        "종목명": df["itemname"],
        "현재가": pd.to_numeric(df["nowVal"], errors="coerce"),
        "거래대금": amount,
    })


def kr_get_daily(code, count=20):
    """일봉 종가 목록: [(YYYYMMDD, 종가), ...] 오래된 순"""
    url = (f"https://fchart.stock.naver.com/sise.nhn?symbol={code}"
           f"&timeframe=day&count={count}&requestType=0")
    try:
        txt = http_get(url, timeout=15).text
    except Exception:
        return []
    rows = re.findall(r'data="(\d{8})\|[^|]*\|[^|]*\|[^|]*\|([^|]*)\|', txt)
    return [(d, float(c)) for d, c in rows]


def kr_get_ref_date():
    """가장 최근 거래일 (KODEX 200 일봉의 마지막 날짜로 판단)"""
    rows = kr_get_daily("069500")
    if not rows:
        raise RuntimeError("KODEX 200(069500) 일봉을 받지 못했습니다 (네이버 접속 불가/차단 가능성)")
    return dt.datetime.strptime(rows[-1][0], "%Y%m%d").date()


def kr_get_base_close(code, target_str):
    """기준 종가 -> (날짜, 종가, 신규여부). 기준일 이전 거래일이 없으면 상장 첫날 종가 + 신규=True"""
    rows = kr_get_daily(code)
    if not rows:
        return (None, None, False)
    prior = [(d, c) for d, c in rows if d <= target_str]
    if prior:
        return (prior[-1][0], prior[-1][1], False)
    return (rows[0][0], rows[0][1], True)


def kr_fetch_base(codes, target_str):
    with ThreadPoolExecutor(8) as ex:
        res = list(ex.map(lambda c: kr_get_base_close(c, target_str), codes))
    return pd.DataFrame({
        "티커": list(codes),
        "기준일": [r[0] for r in res],
        "기준종가": [r[1] for r in res],
        "신규": [r[2] for r in res],
    })


def build_kr():
    log("[국내] 시세 받는 중...")
    rt = kr_get_realtime()
    if rt.empty:
        raise RuntimeError("국내 ETF 시세 목록이 비어 있습니다")

    ref_date = kr_get_ref_date()
    target = ref_date - dt.timedelta(days=7)
    target_str = target.strftime("%Y%m%d")
    log(f"[국내] 비교 시점(최근 거래일): {ref_date} / 1주 전 기준일: {target}")

    log(f"[국내] ETF {len(rt)}개의 기준 종가를 받는 중... (1~2분 소요)")
    base = kr_fetch_base(rt["티커"], target_str)

    df = rt.merge(base, on="티커").dropna(subset=["기준종가", "현재가"])
    df = df[(df["거래대금"] > 0) & (df["현재가"] > 0)].copy()
    n_all = len(df)

    # 기준일 이후 신규상장 ETF는 1주 전 종가가 없으므로 순위 대상에서 제외
    n_new = int(df["신규"].sum())
    df = df[~df["신규"]].copy()
    n_old = len(df)

    # 추적배수 1배만 남기기 (레버리지/인버스 제외)
    is_multi = df["종목명"].str.contains(KR_EXCLUDE_PATTERN, regex=True) | df["티커"].isin(KR_EXCLUDE_TICKERS)
    df = df[~is_multi].copy()
    n_ex = n_old - len(df)

    if len(df) < KR_MIN_FINAL:
        raise RuntimeError(f"국내 대상 ETF가 {len(df)}개뿐입니다 (기준 종가 수집 실패 가능성)")

    df["수익률"] = (df["현재가"] / df["기준종가"] - 1) * 100

    def rows(sorted_df):
        t = sorted_df.head(TOP_N)
        return [{"rank": i + 1, "ticker": r["티커"], "name": r["종목명"], "ret": round(float(r["수익률"]), 2)}
                for i, (_, r) in enumerate(t.iterrows())]

    return {
        "ref_date": str(ref_date),
        "target_date": str(target),
        "n_traded": int(n_all),
        "n_new": n_new,
        "n_leveraged": int(n_ex),
        "n_final": int(len(df)),
        "top": rows(df.sort_values("수익률", ascending=False)),
        "worst": rows(df.sort_values("수익률", ascending=True)),
    }


# =====================================================================
# 미국 (TW5_US.py)
# =====================================================================
YS = requests.Session()
YS.headers.update(H)
_crumb = {"v": None}


def ys_get(url, **kw):
    kw.setdefault("timeout", 20)
    try:
        return YS.get(url, **kw)
    except requests.exceptions.SSLError:
        YS.verify = False
        return YS.get(url, **kw)


def us_get_crumb():
    if _crumb["v"]:
        return _crumb["v"]
    try:
        ys_get("https://fc.yahoo.com")                       # 쿠키 받기 (404가 와도 정상)
        r = ys_get("https://query1.finance.yahoo.com/v1/test/getcrumb")
        if r.status_code == 200 and r.text and "<" not in r.text:
            _crumb["v"] = r.text.strip()
    except Exception:
        pass
    return _crumb["v"]


def us_get_etf_list():
    """나스닥 트레이더 상장 종목 파일에서 ETF만 추출 -> DataFrame(티커, 종목명)"""
    url = "https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqtraded.txt"
    text = http_get(url).text
    df = pd.read_csv(io.StringIO(text), sep="|", dtype=str)
    df = df[df["Symbol"].notna()]
    df = df[(df["ETF"] == "Y") & (df["Test Issue"] == "N")]
    out = pd.DataFrame({
        "티커": df["Symbol"].str.strip().str.replace(".", "-", regex=False),
        "종목명": df["Security Name"].str.strip(),
    })
    out = out[~out["티커"].str.contains(r"[\$\^ ]", regex=True)]
    return out.drop_duplicates("티커").reset_index(drop=True)


def us_fetch_chart(sym):
    """야후 차트 데이터에서 최근 1개월 일별 종가 -> (티커, Series 또는 None, 응답코드)"""
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{sym}"
    code = 0
    for attempt in range(3):
        try:
            r = http_get(url, params={"range": "1mo", "interval": "1d"}, timeout=15)
            code = r.status_code
            if code == 429:                                  # 요청 제한: 잠깐 쉬고 재시도
                time.sleep(3 * (attempt + 1))
                continue
            if code != 200:
                return sym, None, code
            j = r.json()["chart"]["result"][0]
            off = j["meta"].get("gmtoffset", 0)
            idx = [dt.datetime.fromtimestamp(t + off, dt.timezone.utc).date() for t in j["timestamp"]]
            s = pd.Series(j["indicators"]["quote"][0]["close"], index=idx, dtype=float)
            return sym, s[~s.index.duplicated(keep="last")], 200
        except Exception:
            code = 0
            time.sleep(1)
    return sym, None, code


def us_get_caps(tickers):
    """시가총액(없으면 순자산) 달러 -> {티커: 값}. 못 구한 종목은 빠진다"""
    caps = {}
    crumb = us_get_crumb()
    if not crumb:
        return caps
    for i in range(0, len(tickers), 40):
        part = tickers[i:i + 40]
        try:
            r = ys_get("https://query1.finance.yahoo.com/v7/finance/quote",
                       params={"symbols": ",".join(part), "crumb": crumb})
            for q in r.json()["quoteResponse"]["result"]:
                v = q.get("marketCap") or q.get("netAssets")
                if v:
                    caps[q["symbol"]] = float(v)
        except Exception:
            pass

    def one(t):                                              # 못 구한 종목은 개별로 한 번 더
        try:
            r = ys_get(f"https://query1.finance.yahoo.com/v10/finance/quoteSummary/{t}",
                       params={"modules": "summaryDetail,defaultKeyStatistics", "crumb": crumb})
            res = r.json()["quoteSummary"]["result"][0]
            sd, ks = res.get("summaryDetail", {}), res.get("defaultKeyStatistics", {})
            for v in (sd.get("totalAssets"), ks.get("totalAssets"), sd.get("marketCap"), ks.get("netAssets")):
                if isinstance(v, dict) and v.get("raw"):
                    return t, float(v["raw"])
        except Exception:
            pass
        return t, None

    missing = [t for t in tickers if t not in caps]
    if missing:
        with ThreadPoolExecutor(WORKERS) as ex:
            for t, v in ex.map(one, missing):
                if v:
                    caps[t] = v
    return caps


def us_preflight():
    """본격적으로 받기 전에 가격/시가총액 조회가 되는지 먼저 확인"""
    log("[미국] 야후 파이낸스 접속 확인 중...")
    sym, s, code = us_fetch_chart("SPY")
    if s is None or s.dropna().empty:
        raise RuntimeError(f"야후 가격 조회 실패 (응답 코드 {code}. 0=접속 불가, 403=차단, 429=요청 제한)")
    caps = us_get_caps(["SPY"])
    if "SPY" not in caps:
        raise RuntimeError("야후 시가총액 조회 실패 (시총 5천만달러 조건을 적용할 수 없음)")
    log(f"[미국] 접속 정상 (SPY {s.dropna().index[-1]} 종가 {s.dropna().iloc[-1]:,.2f})")


def us_download_closes(symbols):
    """일별 종가를 받는다 -> DataFrame(행=날짜, 열=티커). 연속 실패 시 중단"""
    series, n, bad_chunks = {}, len(symbols), 0
    with ThreadPoolExecutor(WORKERS) as ex:
        for i in range(0, n, CHUNK):
            chunk = symbols[i:i + CHUNK]
            t0 = time.time()
            ok = blocked = 0
            for sym, s, code in ex.map(us_fetch_chart, chunk):
                if s is not None:
                    series[sym] = s
                    ok += 1
                elif code in (0, 403, 429):
                    blocked += 1
            log(f"[미국] [{min(i + CHUNK, n)}/{n}] 성공 {ok}개, 접속실패/제한 {blocked}개 ({time.time() - t0:.0f}초)")
            bad_chunks = bad_chunks + 1 if blocked > len(chunk) * 0.8 else 0
            if bad_chunks >= 2:
                log("[미국] 2번 연속으로 대부분 실패해서 중단합니다 (야후가 요청을 제한했을 수 있음)")
                break
            time.sleep(0.5)
    if not series:
        return pd.DataFrame()
    closes = pd.DataFrame(series)
    closes.index = pd.to_datetime(closes.index)
    return closes.sort_index()


def us_compute_returns(closes):
    """
    1주 수익률 계산 -> DataFrame(티커, 수익률), 비교 시점, 1주 전 기준일, 신규상장 수
    - 비교 시점은 '대부분의 종목이 마지막 데이터를 갖고 있는 날짜'
    - 그 날짜에 데이터가 없는 종목은 제외, 기준일 이후 신규상장 종목은 제외하고 개수만 센다
    """
    last_dates = {}
    for t in closes.columns:
        s = closes[t].dropna()
        if not s.empty:
            last_dates[t] = s.index[-1]
    if not last_dates:
        return pd.DataFrame(columns=["티커", "수익률"]), None, None, 0

    dist = pd.Series(last_dates).value_counts()
    ref = max(d for d, c in dist.items() if c == dist.max())     # 가장 많은 날짜(동률이면 더 최근)
    target = ref - pd.Timedelta(days=7)

    rows, n_new = [], 0
    for t, ld in last_dates.items():
        if ld != ref:
            continue
        s = closes[t].dropna()
        prior = s[s.index <= target]
        if not len(prior):                     # 기준일 이후 신규상장 -> 순위 대상 제외
            n_new += 1
            continue
        base = prior.iloc[-1]
        if base <= 0:
            continue
        rows.append((t, float(s.iloc[-1] / base - 1) * 100))
    return pd.DataFrame(rows, columns=["티커", "수익률"]), ref.date(), target.date(), n_new


def us_pick(df_sorted, n):
    """순위 위에서부터 시총을 확인하며 5천만달러 이상인 종목 n개를 고른다"""
    picked, unknown, i = [], 0, 0
    limit = min(len(df_sorted), MAX_CHECK)
    while len(picked) < n and i < limit:
        chunk = df_sorted.iloc[i:i + 20]
        i += 20
        caps = us_get_caps(list(chunk["티커"]))
        for _, row in chunk.iterrows():
            cap = caps.get(row["티커"])
            if cap is None:
                unknown += 1
                continue
            if cap >= MIN_CAP:
                r = row.copy()
                r["시총"] = cap
                picked.append(r)
                if len(picked) >= n:
                    break
    return picked, unknown


def build_us():
    us_preflight()

    log("[미국] ETF 목록을 받는 중...")
    etfs = us_get_etf_list()
    n_all = len(etfs)
    is_multi = etfs["종목명"].str.contains(US_EXCLUDE_PATTERN, regex=True) | etfs["티커"].isin(US_EXCLUDE_TICKERS)
    etfs = etfs[~is_multi].reset_index(drop=True)
    n_ex = n_all - len(etfs)
    log(f"[미국] ETF {n_all}개 중 레버리지/인버스 {n_ex}개 제외 -> {len(etfs)}개")

    log("[미국] 가격을 받는 중... (5분 안팎 걸릴 수 있습니다)")
    closes = us_download_closes(list(etfs["티커"]))
    if closes.empty or closes.shape[1] < len(etfs) * US_MIN_DOWNLOAD_RATIO:
        got = 0 if closes.empty else closes.shape[1]
        raise RuntimeError(f"가격을 받은 종목이 부족합니다 ({got}/{len(etfs)}개). 야후 제한 가능성")

    ret, ref_date, target_date, n_new = us_compute_returns(closes)
    if ref_date is None or len(ret) < US_MIN_RET:
        raise RuntimeError(f"수익률을 계산할 수 있는 종목이 부족합니다 ({len(ret)}개)")
    ret = ret.merge(etfs, on="티커")
    log(f"[미국] 비교 시점: {ref_date} / 1주 전 기준일: {target_date} / 신규상장 {n_new}개 제외 -> {len(ret)}개")

    log("[미국] 시가총액 5천만달러 이상 종목을 고르는 중...")
    top, unk_t = us_pick(ret.sort_values("수익률", ascending=False), TOP_N)
    worst, unk_w = us_pick(ret.sort_values("수익률", ascending=True), TOP_N)

    def rows(picked):
        return [{"rank": i + 1, "ticker": r["티커"], "name": r["종목명"],
                 "ret": round(float(r["수익률"]), 2), "cap": float(r["시총"])}
                for i, r in enumerate(picked)]

    return {
        "ref_date": str(ref_date),
        "target_date": str(target_date),
        "n_listed": int(n_all),
        "n_leveraged": int(n_ex),
        "n_new": int(n_new),
        "n_final": int(len(ret)),
        "n_cap_unknown": int(unk_t + unk_w),
        "top": rows(top),
        "worst": rows(worst),
    }


# =====================================================================
# 실행
# =====================================================================
BUILDERS = {"kr": build_kr, "us": build_us}


def load_old(path):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--market", choices=["kr", "us", "all"], default="all")
    ap.add_argument("--out", default=DEFAULT_OUT)
    args = ap.parse_args()

    old = load_old(args.out)
    data = {"kr": old.get("kr"), "us": old.get("us")}
    failed = False

    for m, fn in BUILDERS.items():
        if args.market not in (m, "all"):
            continue
        try:
            res = fn()
            res["updated_at"] = dt.datetime.now(KST).isoformat(timespec="seconds")
            res["stale"] = False
            res["error"] = None
            data[m] = res
        except Exception as e:
            failed = True
            traceback.print_exc()
            msg = f"{type(e).__name__}: {e}"[:300]
            if data[m]:
                data[m]["stale"] = True            # 직전 데이터는 유지하고 오래됐다는 표시만 남김
                data[m]["error"] = msg
            else:
                data[m] = {"stale": True, "error": msg, "top": [], "worst": []}

    data["generated_at"] = dt.datetime.now(KST).isoformat(timespec="seconds")
    os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=1)
    log(f"저장: {args.out}")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
