# -*- coding: utf-8 -*-
"""
국내/미국 상장 ETF 1주 수익률 Top 10 / Worst 10  ->  docs/data.json

TW5_KR.py(국내), TW5_US.py(미국)의 대상 규칙을 옮기고, 아래를 추가한 통합 버전입니다.
 - 비교 시점을 최근 20거래일 중에서 고를 수 있도록 날짜별 결과를 미리 계산해 저장
 - 기본 기준은 '정규장 종가' (국내·미국 모두 일봉 종가). 장 마감 전에 실행하면 아직 끝나지 않은 오늘 일봉은
   제외하고, 별도의 '장중(현재가)' 항목으로만 저장
 - 국내·미국 모두 분배금 반영(재투자) / 미반영(가격) 두 가지 수익률을 계산하고, 기간 중 지급된 분배금(주당)도 함께 저장
   (미국: 야후 분배 이벤트, 국내: 예탁결제원 SEIBRO 분배금지급현황. 분배락일 = 지급기준일 1영업일 전)
 - 기준일 종가·비교 시점 종가를 함께 저장 (블룸버그 등과 대조용)

[국내] 네이버 금융 / 레버리지·인버스 제외 / 신규상장(1주 전 종가 없음) 제외 / 거래 없는 종목 제외
[미국] 나스닥트레이더 ETF 목록 + 야후 파이낸스 / 레버리지·인버스 제외 / 신규상장 제외 / 시총 $50M 이상(현재 시총 기준)

[사용법]
  python scripts/build_data.py                # 국내 + 미국
  python scripts/build_data.py --market kr    # 국내만
  python scripts/build_data.py --market us    # 미국만
  (의존성: requests, pandas, tzdata)

한쪽 시장이 실패해도 다른 시장의 결과는 저장하고, 실패한 쪽은 직전 데이터를 유지한 채
stale(오래된 데이터) 표시를 남깁니다. 실패가 있으면 종료 코드 1로 끝납니다.
"""
import argparse
import bisect
import collections
import csv
import datetime as dt
import difflib
import math
import io
import json
import os
import re
import sys
import time
import traceback
import xml.etree.ElementTree as ET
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
DEFAULT_CACHE = os.path.join(ROOT, "cache")
KST = dt.timezone(dt.timedelta(hours=9))

TOP_N = 10
NUM_DATES = 20              # 선택 가능한 비교 시점 개수 (최근 거래일 기준)
H = {"User-Agent": "Mozilla/5.0"}

# ---- 국내 설정 ----
KR_BARS = 50                # 일봉 개수
KR_OPEN = dt.time(9, 0)
KR_READY = dt.time(15, 35)  # 이 시각 이후 실행하면 오늘 일봉을 '확정 종가'로 본다
KR_MIN_FINAL = 100          # 대상 ETF가 이보다 적으면 수집 실패로 처리
KR_REF_CODE = "069500"      # 거래일 판단용 (KODEX 200)

# ---- 미국 설정 (TW5_US.py와 동일) ----
KR_CAP_FLOORS = {"0": 0, "100": 100, "300": 300, "500": 500, "1000": 1000}   # 국내 시총 하한(억원)
KR_DEFAULT_FLOOR = "100"                                            # 기본: 순자산 100억원 이상 (상장폐지 기준 50억원 위로 여유를 둔 값)
CAP_FLOORS = {"0": 0, "10": 10_000_000, "30": 30_000_000, "50": 50_000_000, "100": 100_000_000}   # 시총 하한 선택지(달러). "0" = 제한 없음
DEFAULT_FLOOR = "50"                                          # 화면 기본값: 5천만달러 (업계에서 ETF 규모 필터로 흔히 쓰는 기준, 기존 스크립트 규칙과 동일)
MAX_CHECK = 300             # 시총 확인을 위해 위(아래)에서부터 최대 몇 개까지 볼지
CHUNK = 200                 # 진행 상황 표시 단위(종목 수)
WORKERS = 8                 # 동시 요청 수 (너무 키우면 야후가 제한할 수 있음)
US_RANGE = "3mo"
US_TAIL_RATIO = 0.10       # 최신 날짜는 전체의 10%만 있어도 날짜로 인정(잠정 표시)
US_FULL_RATIO = 0.85       # 이보다 적게 반영된 날짜는 화면에 '잠정'이라고 알린다
US_PROVISIONAL_RETRY_HOURS = 24   # 잠정 종가를 자동으로 다시 계산하는 기간 (마감 후 N시간까지)
US_READY = dt.time(16, 15)  # 미국 동부시간 이 시각 이후 실행하면 오늘 일봉을 확정 종가로 본다
US_MIN_DOWNLOAD_RATIO = 0.5
US_MIN_RET = 500

SEIBRO_URL = "https://seibro.or.kr/websquare/engine/proworks/callServletService.jsp"
SEIBRO_REFERER = "https://seibro.or.kr/websquare/control.jsp?w2xPath=/IPORTAL/user/etf/BIP_CNTS06030V.xml&menuNo=179"
SEIBRO_TASK = "ksd.safe.bip.cnts.etf.process.EtfExerInfoPTask"
SEIBRO_PAGE = 30            # 화면과 같은 30건 단위로 받는다
KR_DIVIDENDS = False        # GitHub 서버에서 SEIBRO 접속이 막혀 있어 국내 분배금 반영은 사용하지 않음 (True로 바꾸면 다시 시도)


class _Skip(Exception):
    pass

# 종목명에 아래 패턴이 있으면 '1배가 아닌 ETF'로 보고 제외
KR_EXCLUDE_PATTERN = (
    r"레버리지|인버스|곱버스|\d(?:\.\d)?\s*[Xx]|[Ll]everage|[Ii]nverse|[Bb]ull|[Bb]ear|\d(?:\.\d)?\s*배"
)
US_EXCLUDE_PATTERN = (
    r"\bUltra(?:Pro|Short)\b|\bUltra\b(?![\s-]*Short)"
    r"|(?<![\w.])-?\d(?:\.\d+)?\s*[Xx]\b"
    r"|\bLeverag\w*|\bInverse\b|\bBull\b|\bBear\b|\bDaily Target\b|\bGeared\b|\bDouble\b|\bTriple\b"
    r"|\bWeeklyPay\b"                      # Roundhill WeeklyPay 계열: 이름에 표시는 없지만 1.2배 레버리지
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
# 공통: 날짜별 수익률 계산
# =====================================================================
def trading_dates(df, tail_ratio=None):
    """
    대부분의 종목에 일봉이 있는 날짜만 거래일로 본다 (일부 종목의 이상한 날짜 때문에 흔들리지 않게).
    tail_ratio를 주면 '가장 최근 구간'에 한해 그 비율 이상만 있어도 날짜로 인정한다 (데이터 제공처가 최신일을 덜 채웠을 때 날짜가 통째로 사라지지 않도록)
    """
    cnt = df.notna().sum(axis=1)
    ncols = int(df.notna().any().sum())
    days = [d for d in df.index if cnt[d] >= ncols * 0.5]
    if tail_ratio and days:
        days += [d for d in df.index if d > days[-1] and cnt[d] >= ncols * tail_ratio]
    return days


def coverage(df):
    """날짜별 (일봉이 있는 종목 수, 전체 종목 수)"""
    cnt = df.notna().sum(axis=1)
    return {d: (int(cnt[d]), int(df.notna().any().sum())) for d in df.index}


def returns_on(px, raw, D, tdates, tradable=None):
    """
    비교 시점 D의 1주 수익률.
    - 기준일: D-7일 이전(포함) 마지막 거래일. 종목별로도 그 날짜 이전 마지막 종가 사용
    - D에 종가가 없는 종목(거래정지 등)은 제외, 기준일 이전 종가가 없는 종목(신규상장)은 제외하고 개수만 센다
    px: 수익률 계산에 쓸 가격표, raw: 화면에 보여줄 실제 종가표
    -> (DataFrame[티커, 수익률, 기준종가, 종가], 기준일(date), 신규상장 수) 또는 None
    """
    tgt = D - pd.Timedelta(days=7)
    prior = [d for d in tdates if d <= tgt]
    if not prior:
        return None
    bdate = prior[-1]
    last = px.loc[D]
    valid = last.notna()
    if tradable is not None:
        valid = valid & tradable.reindex(last.index, fill_value=False).astype(bool)
    base = px.loc[:tgt].ffill().iloc[-1]
    n_new = int((valid & base.isna()).sum())
    ok = valid & base.notna() & (base > 0)
    ret = (last[ok] / base[ok] - 1) * 100
    rbase = raw.loc[:tgt].ffill().iloc[-1]
    rlast = raw.loc[D]
    df = pd.DataFrame({
        "티커": list(ret.index),
        "수익률": ret.values,
        "기준종가": rbase.reindex(ret.index).values,
        "종가": rlast.reindex(ret.index).values,
    })
    return df, bdate.date(), n_new


# =====================================================================
# 국내 (TW5_KR.py)
# =====================================================================
def kr_now():
    return dt.datetime.now(KST)


def kr_get_realtime():
    """전체 ETF 실시간 시세 (1회 호출) -> 티커, 종목명, 현재가, 거래대금"""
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

    cap = pd.to_numeric(df["marketSum"], errors="coerce") if "marketSum" in df.columns else pd.Series(float("nan"), index=df.index)
    return pd.DataFrame({
        "티커": df["itemcode"],
        "종목명": df["itemname"],
        "현재가": pd.to_numeric(df["nowVal"], errors="coerce"),
        "거래대금": amount,
        "시총": cap,                                          # 억원 (네이버 marketSum)
    })


def kr_get_daily(code, count=KR_BARS):
    """일봉 목록: [[YYYYMMDD, 종가, 거래량 또는 None], ...] 오래된 순"""
    url = (f"https://fchart.stock.naver.com/sise.nhn?symbol={code}"
           f"&timeframe=day&count={count}&requestType=0")
    try:
        txt = http_get(url, timeout=15).text
    except Exception:
        return []
    rows = re.findall(r'data="(\d{8})\|[^|]*\|[^|]*\|[^|]*\|([^|"]*)(?:\|([^"|]*))?"', txt)
    out = []
    for d, c, v in rows:
        try:
            out.append([d, float(c), float(v) if v not in ("", None) else None])
        except ValueError:
            continue
    return out


def kr_fetch_hist(codes):
    with ThreadPoolExecutor(8) as ex:
        res = list(ex.map(lambda c: (c, kr_get_daily(c)), codes))
    return {c: rows for c, rows in res if rows}


def kr_hist(codes, in_session, today, cache_dir):
    """
    일봉 이력 {티커: rows}.
    장중(in_session)에는 같은 날 이미 받아 둔 캐시를 재사용해서 10분마다 900여 개 종목을 다시 받지 않는다.
    장 마감 후 실행은 오늘의 확정 종가가 필요하므로 항상 새로 받는다.
    """
    path = os.path.join(cache_dir, "kr_daily.json")
    if in_session:
        try:
            with open(path, encoding="utf-8") as f:
                c = json.load(f)
            hist = c["hist"]
            if c.get("tag") == f"session:{today}" and sum(1 for k in codes if k in hist) >= len(codes) * 0.5:
                log(f"[국내] 오늘 받아 둔 일봉 캐시 재사용 ({len(hist)}종목)")
                return hist
        except Exception:
            pass
    log(f"[국내] ETF {len(codes)}개의 일봉을 받는 중... (1~2분 소요)")
    hist = kr_fetch_hist(codes)
    try:
        os.makedirs(cache_dir, exist_ok=True)
        with open(path, "w", encoding="utf-8") as f:
            json.dump({"tag": f"session:{today}" if in_session else f"close:{today}", "hist": hist}, f)
    except Exception:
        pass
    return hist


def kr_frames(hist, drop_str=None):
    cl, vo = {}, {}
    for c, rows in hist.items():
        rr = [r for r in rows if r[0] != drop_str]
        if not rr:
            continue
        idx = [pd.Timestamp(r[0]) for r in rr]
        cl[c] = pd.Series([r[1] for r in rr], index=idx, dtype=float)
        vo[c] = pd.Series([r[2] if r[2] is not None else float("nan") for r in rr], index=idx, dtype=float)
    close = pd.DataFrame(cl).sort_index()
    vol = pd.DataFrame(vo).sort_index().reindex(index=close.index, columns=close.columns)
    return close, vol


# ---------------------------------------------------------------------
# 국내 분배금: 예탁결제원 SEIBRO '분배금지급현황' (로그인 불필요, 지급기준일 기간 조회, 30건 단위)
#   분배락일 = 지급기준일의 1영업일 전 (결제 T+2). 기준일이 휴장이면 그 이전 마지막 거래일을 기준일로 본다
# ---------------------------------------------------------------------
def seibro_post(sess, action, start, end, d_from, d_to):
    body = (f'<reqParam action="{action}" task="{SEIBRO_TASK}">'
            '<MENU_NO value="179"/>'
            '<CMM_BTN_ABBR_NM value="total_search,openall,print,hwp,word,pdf,searchIcon,searchIcon,seach,searchIcon,seach,"/>'
            '<W2XPATH value="/IPORTAL/user/etf/BIP_CNTS06030V.xml"/>'
            '<etf_sort_level_cd value="0"/><etf_big_sort_cd value=""/>'
            f'<START_PAGE value="{start}"/><END_PAGE value="{end}"/>'
            '<etf_sort_cd value=""/><isin value=""/><mngco_custno value=""/><RGT_RSN_DTAIL_SORT_CD value=""/>'
            f'<fromRGT_STD_DT value="{d_from}"/><toRGT_STD_DT value="{d_to}"/></reqParam>')
    last = None
    for attempt in range(3):
        r = None
        try:
            r = sess.post(SEIBRO_URL, data=body.encode("utf-8"), timeout=30)
            r.raise_for_status()
            root = ET.fromstring(r.content.strip())
            if root.tag == "WARNING":
                raise RuntimeError("SEIBRO 오류 응답")
            return root
        except Exception as e:
            last = e
            if r is not None:                                # 원인 파악용: 응답 상태와 앞부분을 남긴다
                snip = re.sub(r"\s+", " ", r.text[:300]).strip()[:160]
                last = f"{type(e).__name__}: {e} | HTTP {r.status_code} {r.headers.get('Content-Type', '')} | 응답 앞부분: {snip}"
                log(f"[국내] SEIBRO 응답 이상 ({attempt + 1}/3): {last}")
            time.sleep(2 * (attempt + 1))
    raise RuntimeError(f"SEIBRO 요청 실패 ({last})")


def kr_get_dividends(d_from, d_to):
    """지급기준일이 [d_from, d_to]인 ETF 분배금 목록 -> [{ISIN, RGT_STD_DT, ESTM_STDPRC, RGT_RSN_DTAIL_NM}, ...]"""
    sess = requests.Session()
    sess.headers.update({
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131 Safari/537.36",
        "Content-Type": 'application/xml; charset="UTF-8"', "Accept": "application/xml, text/xml, */*",
        "Accept-Language": "ko-KR,ko;q=0.9", "Origin": "https://seibro.or.kr", "Referer": SEIBRO_REFERER})
    f, t = d_from.strftime("%Y%m%d"), d_to.strftime("%Y%m%d")
    try:                                                     # 화면을 한 번 열어 세션 쿠키를 받아 둔다 (브라우저와 같은 순서)
        sess.get(SEIBRO_REFERER, headers={"Content-Type": "text/html"}, timeout=30)
    except Exception:
        pass
    root = seibro_post(sess, "exerInfoDtramtPayStatPlistCnt", 1, SEIBRO_PAGE, f, t)
    node = next(root.iter("LIST_CNT"), None)
    if node is None:
        raise RuntimeError("SEIBRO 건수 응답을 해석하지 못했습니다")
    cnt = int(node.get("value") or 0)
    rows, start = [], 1
    while start <= cnt:
        root = seibro_post(sess, "exerInfoDtramtPayStatPlist", start, start + SEIBRO_PAGE - 1, f, t)
        for res in root.iter("result"):
            row = {c.tag: (c.get("value") or "") for c in res}
            if row.get("ISIN"):
                rows.append({k: row.get(k, "") for k in ("ISIN", "RGT_STD_DT", "ESTM_STDPRC", "RGT_RSN_DTAIL_NM")})
        start += SEIBRO_PAGE
        time.sleep(0.3)
    if len(rows) < cnt:
        raise RuntimeError(f"SEIBRO 분배금 {cnt}건 중 {len(rows)}건만 받았습니다")
    return rows


def kr_dividends_cached(d_from, d_to, in_session, today, cache_dir):
    """장중(10분마다) 실행에서는 오늘 받아 둔 분배금 목록을 재사용한다"""
    path = os.path.join(cache_dir, "kr_div.json")
    if in_session:
        try:
            with open(path, encoding="utf-8") as f:
                c = json.load(f)
            if c.get("tag") == str(today) and c.get("from") == str(d_from):
                return c["rows"]
        except Exception:
            pass
    rows = kr_get_dividends(d_from, d_to)
    try:
        os.makedirs(cache_dir, exist_ok=True)
        with open(path, "w", encoding="utf-8") as f:
            json.dump({"tag": str(today), "from": str(d_from), "rows": rows}, f, ensure_ascii=False)
    except Exception:
        pass
    return rows


def kr_ex_dates(rows, cal):
    """SEIBRO 행 -> {종목코드: {분배락일(date): 주당 금액(원)}}. 이익분배만 사용(청산분배 제외)
    cal: 거래일 Timestamp 목록(오름차순). 아직 오지 않은 분배락일은 버린다"""
    out = {}
    if not cal:
        return out
    last = cal[-1]
    nbd = last + pd.offsets.BDay(1)
    for r in rows:
        if r.get("RGT_RSN_DTAIL_NM") != "이익분배":
            continue
        try:
            amt = float(r["ESTM_STDPRC"])
            R = pd.Timestamp(r["RGT_STD_DT"])
            isin = r["ISIN"]
        except Exception:
            continue
        if amt <= 0 or len(isin) != 12:
            continue
        if R > last:
            if R > nbd:
                continue
            ex = last
        else:
            i = bisect.bisect_right(cal, R) - 1
            if i < 1:
                continue
            ex = cal[i - 1]
        d = out.setdefault(isin[3:9], {})
        d[ex.date()] = d.get(ex.date(), 0.0) + amt
    return out


def kr_adjust(close, divs):
    """분배락일에 분배금만큼 떨어진 가격을 재투자한 것으로 보고 과거 종가를 조정 (야후 수정종가와 같은 방식)"""
    adj = close.copy()
    last = close.index[-1].date()
    for code, dd in divs.items():
        if code not in adj.columns:
            continue
        s = close[code]
        for ex, amt in dd.items():
            if ex > last:
                continue
            exts = pd.Timestamp(ex)
            prev = s[s.index < exts].dropna()
            if prev.empty or prev.iloc[-1] <= amt:
                continue
            m = adj.index < exts
            adj.loc[m, code] = adj.loc[m, code] * (1 - amt / prev.iloc[-1])
    return adj


def kr_rows(df, names, caps, divs=None, bdate=None, D=None):
    out = []
    for i, (_, r) in enumerate(df.head(TOP_N).iterrows()):
        c = caps.get(r["티커"])
        row = {"rank": i + 1, "ticker": r["티커"], "name": names.get(r["티커"], r["티커"]),
               "ret": round(float(r["수익률"]), 2),
               "base": round(float(r["기준종가"]), 2), "last": round(float(r["종가"]), 2),
               "cap": (float(c) if c is not None and c == c else None)}
        if divs is not None:
            row["div"] = round(div_sum(divs.get(r["티커"]), bdate, D), 2)
        out.append(row)
    return out


def kr_entry(res_pr, res_tr, names, caps, divs, D):
    """caps: {티커: 시총(억원)}. 시총 정보를 하나도 못 받았으면 하한 선택지는 만들지 않는다.
    res_pr: 가격 수익률(분배금 미반영) / res_tr: 분배금 반영 수익률 (분배금 데이터를 못 받았으면 None)"""
    df, bdate, n_new = res_pr
    has_cap = any(v == v for v in caps.values())

    def keep(frame, fv):
        if fv == 0:
            return frame
        return frame[frame["티커"].map(lambda t: (caps.get(t) if caps.get(t) == caps.get(t) else None) is not None
                                       and caps.get(t) >= fv)]

    floors = {}
    for fk, fv in (KR_CAP_FLOORS if has_cap else {"0": 0}).items():
        sub = keep(df, fv)
        ent = {"n_final": int(len(sub)),
               "pr": {"top": kr_rows(sub.sort_values("수익률", ascending=False), names, caps),
                      "worst": kr_rows(sub.sort_values("수익률", ascending=True), names, caps)}}
        if res_tr is not None:
            st = keep(res_tr[0], fv)
            ent["tr"] = {"top": kr_rows(st.sort_values("수익률", ascending=False), names, caps, divs, bdate, D),
                         "worst": kr_rows(st.sort_values("수익률", ascending=True), names, caps, divs, bdate, D)}
        floors[fk] = ent
    return {"base_date": str(bdate), "n_new": n_new, "n_final": int(len(df)), "floors": floors}


def build_kr(old, args):
    now = kr_now()
    today = now.date()
    in_session = now.weekday() < 5 and KR_OPEN <= now.time() < KR_READY

    log("[국내] ETF 목록/시세 받는 중...")
    rt = kr_get_realtime()
    if rt.empty:
        raise RuntimeError("국내 ETF 시세 목록이 비어 있습니다")
    excl = rt["종목명"].str.contains(KR_EXCLUDE_PATTERN, regex=True) | rt["티커"].isin(KR_EXCLUDE_TICKERS)
    n_lev = int(excl.sum())
    rt = rt[~excl].reset_index(drop=True)
    names = dict(zip(rt["티커"], rt["종목명"]))
    caps = dict(zip(rt["티커"], rt["시총"])) if "시총" in rt.columns else {}

    ref_rows = kr_get_daily(KR_REF_CODE)
    if not ref_rows:
        raise RuntimeError("KODEX 200(069500) 일봉을 받지 못했습니다 (네이버 접속 불가/차단 가능성)")
    last_bar = dt.datetime.strptime(ref_rows[-1][0], "%Y%m%d").date()
    has_today_bar = last_bar == today

    # 장중인데 오늘 거래가 없다(휴장일이거나 장 시작 직후)면, 이미 최신이면 다시 계산하지 않는다
    if in_session and not has_today_bar and old and not old.get("stale") and old.get("dates") \
            and old["dates"][0] == str(last_bar) and not old.get("intraday"):
        log(f"[국내] 오늘은 거래 데이터가 없어 갱신을 생략합니다 (최근 거래일 {last_bar})")
        return None

    hist = kr_hist(list(rt["티커"]), in_session, today, args.cache_dir)
    if len(hist) < len(rt) * 0.5:
        raise RuntimeError(f"일봉을 받은 종목이 부족합니다 ({len(hist)}/{len(rt)}개)")
    # 장중에는 아직 끝나지 않은 오늘 일봉을 빼고, 완성된 종가만 쓴다
    close, vol = kr_frames(hist, drop_str=today.strftime("%Y%m%d") if in_session else None)
    tdates = trading_dates(close)
    if len(tdates) < 5:
        raise RuntimeError("거래일 데이터가 부족합니다")

    # 분배금(예탁결제원 SEIBRO). 못 받아도 가격 수익률(분배금 미반영)은 정상 제공하고, 분배금 반영 탭만 안내 문구를 보여준다
    ts_today = pd.Timestamp(today)
    cal = list(tdates) + ([ts_today] if (in_session and has_today_bar and ts_today > tdates[-1]) else [])
    divs, div_error = None, None
    try:
        if not KR_DIVIDENDS:
            raise _Skip()
        d_from = (tdates[-min(NUM_DATES, len(tdates))] - pd.Timedelta(days=15)).date()
        rows = kr_dividends_cached(d_from, today + dt.timedelta(days=8), in_session, today, args.cache_dir)
        divs = kr_ex_dates(rows, cal)
        log(f"[국내] 분배금 {len(rows)}건 확보 (분배락일 반영 종목 {len(divs)}개)")
    except _Skip:
        pass                                              # 국내는 분배금 반영 순위를 제공하지 않음(수집 안 함)
    except Exception as e:
        div_error = f"{type(e).__name__}: {e}"[:420]
        log(f"[국내] 분배금 수집 실패 -> 분배금 반영 탭 제외: {div_error}")
    adj = kr_adjust(close, divs) if divs is not None else None

    out = {}
    for D in tdates[-NUM_DATES:]:
        res = kr_pair(close, vol, D, tdates)
        if res is None:
            continue
        if D == tdates[-1] and res[0].shape[0] < KR_MIN_FINAL:
            raise RuntimeError(f"국내 대상 ETF가 {len(res[0])}개뿐입니다 (일봉 수집 실패 가능성)")
        if res[0].shape[0] >= KR_MIN_FINAL:
            res_tr = kr_pair(adj, vol, D, tdates, raw=close) if adj is not None else None
            out[str(D.date())] = kr_entry(res, res_tr, names, caps, divs, D)
    if not out:
        raise RuntimeError("계산 가능한 비교 시점이 없습니다")
    dates = sorted(out, reverse=True)
    log(f"[국내] 비교 가능 일자 {len(dates)}개, 최신 {dates[0]} (기준일 {out[dates[0]]['base_date']})")

    intraday = None
    if in_session and has_today_bar:
        ts = ts_today
        cur = rt.set_index("티커")
        c2, v2 = close.copy(), vol.copy()
        c2.loc[ts] = cur["현재가"].reindex(c2.columns)
        v2.loc[ts] = (cur["거래대금"] > 0).astype(float).reindex(c2.columns)
        c2, v2 = c2.sort_index(), v2.sort_index()
        res = kr_pair(c2, v2, ts, tdates + [ts])
        if res is not None and res[0].shape[0] >= KR_MIN_FINAL:
            res_tr = kr_pair(kr_adjust(c2, divs), v2, ts, tdates + [ts], raw=c2) if divs is not None else None
            intraday = kr_entry(res, res_tr, names, caps, divs, ts)
            intraday["date"] = str(today)
            intraday["asof"] = now.isoformat(timespec="minutes")
            log(f"[국내] 장중(현재가) 항목 생성: {intraday['asof']}")

    try:                                                    # 기초자산 (실패해도 순위 데이터에는 영향 없음)
        prev = (old or {}).get("under") if (old or {}).get("under_v") == KR_UNDER_VERSION else {}
        under = kr_get_under(sorted(us_collect_tickers(out, intraday)), prev, names)
    except Exception as ex:
        log(f"[국내] 기초자산을 가져오지 못했습니다: {type(ex).__name__}: {ex}")
        under = (old or {}).get("under") or {}

    return {"dates": dates, "default": dates[0], "cap_default": KR_DEFAULT_FLOOR, "n_leveraged": n_lev, "by_date": out,
            "intraday": intraday, "div_error": div_error, "under": under, "under_v": KR_UNDER_VERSION}


KR_UNDER_VERSION = 2         # 국내 기초자산 추출 규칙을 바꾸면 올린다 -> 저장된 이전 결과를 버리고 다시 받는다

# 국내 ETF 자산 종류 규칙 (종목명 + 네이버 기초지수명에서 위에서부터 먼저 맞는 것). 못 맞추면 '주식'
_KR_CLASS_RULES = [
    (r"비트코인|이더리움|가상자산|암호화폐|크립토|bitcoin|ether(?:eum)?\b", "가상자산"),
    (r"vix|변동성", "변동성"),
    (r"커버드콜|프리미엄|옵션|위클리|covered call|buy-?write", "옵션인컴"),
    (r"달러선물|엔선물|유로선물|위안.*선물|환율|통화선물|usd futures|currency", "통화"),
    (r"골드|금현물|금선물|krx\s*금|은선물|은현물|구리|원유|wti|원자재|농산물|커머디티|gsci|천연가스|탄소배출|팔라듐|백금|\bgold\b|silver|crude|copper|commodit", "원자재"),
    (r"채권|국채|국고채|회사채|단기채|장기채|중기채|통안|금리|cd금리|kofr|sofr|머니마켓|하이일드|크레딧|단기자금|mmf|파킹|treasury|\bbond|aggregate|t-bill", "채권"),
    (r"자산배분|혼합|tdf|밸런스|멀티에셋|올웨더|multi[- ]asset|balanced", "혼합자산"),
]


def kr_asset_class(name, idx=""):
    t = f"{name or ''} {idx or ''}".lower()
    for pat, label in _KR_CLASS_RULES:
        if re.search(pat, t):
            return label
    return "주식"


_KR_BRANDS = {"KODEX", "TIGER", "ACE", "RISE", "SOL", "PLUS", "HANARO", "KOSEF", "ARIRANG", "TIME", "TIMEFOLIO", "KIWOOM", "KBSTAR",
              "KINDEX", "FOCUS", "TRUSTON", "HEROES", "WOORI", "BNK", "MIGHTY", "마이티", "마이다스", "히어로즈", "파워", "대신", "에셋플러스",
              "1Q", "KOACT", "UNICORN", "유니콘", "삼성", "미래에셋", "한화", "신한", "NH", "DAISHIN343", "SMART", "TOP", "ITF"}
_KR_GENERIC = re.compile(r"액티브|active|plus|etf|인덱스|index|\(합성[^)]*\)|\(합성\)|\(h\)|\(uh\)|\btr\b|총수익|지수", re.I)


def kr_core_name(name):
    """종목명에서 운용사 브랜드(KODEX, TIGER 등)와 환헤지 표기를 떼고 남은 핵심 이름. (핵심 이름, 환헤지 여부)"""
    n = re.sub(r"\s+", " ", name or "").strip()
    hedged = bool(re.search(r"\((?:합성\s*)?H\)", n))
    parts = n.split(" ", 1)
    if len(parts) == 2 and (parts[0].upper() in _KR_BRANDS or re.fullmatch(r"[A-Za-z]{3,}", parts[0])):
        n = parts[1]
    n = re.sub(r"\((?:합성\s*)?(?:UH|H)\)|\(합성\)", "", n).strip()
    return n, hedged


def kr_under_text(idx, name):
    """'핵심 종목명 (자산 종류[, 환헤지][, 액티브])' 형식. 예: 미국S&P500 (주식), 국고채3년 (채권), 골드선물 (원자재, 환헤지).
    종목명만으로는 무엇인지 알기 어려운 경우(200, TOP10 처럼 한글이 없고 짧거나, 군더더기만 남는 경우)에는 네이버 기초지수명을 대신 쓴다.
    둘 다 없으면 빈 문자열(화면에 '-')"""
    idx = re.sub(r"\s+", " ", idx or "").strip()
    core, hedged = kr_core_name(name)
    rest = _KR_GENERIC.sub("", core).strip(" -_/")
    vague = len(rest) < 3 or (not re.search(r"[가-힣]", rest) and len(rest) <= 6)
    active = bool(re.search(r"액티브|active", name or "", re.I))
    cls = kr_asset_class(name, idx)
    label = idx if (vague and idx) else (core if not vague else "")
    label = re.sub(r"\s*액티브\s*$", "", label).strip() or label            # 끝의 '액티브'는 태그로 따로 표시
    if not label:
        return cls if cls != "주식" else ""
    tags = [cls] + (["환헤지"] if hedged else []) + (["액티브"] if active else [])
    return f"{label} ({', '.join(tags)})"


def kr_get_under(tickers, old_under, names=None):
    """{티커: 기초자산 짧은 설명}. 이미 조회한 종목은 재사용하고 새 종목만 네이버 모바일 API에서 받는다. 실패는 다음 실행 때 다시 시도"""
    out = dict(old_under or {})
    need = [t for t in tickers if t not in out]
    if not need:
        return out
    samples = []

    def one(t):
        try:
            r = requests.get(f"https://m.stock.naver.com/api/stock/{t}/integration", headers=H, timeout=15)
            if r.status_code != 200:
                return t, None
            idx = ""
            for ti in (r.json().get("totalInfos") or []):
                if ti.get("code") == "etfBaseIdx" or ti.get("key") == "기초지수":
                    idx = ti.get("value") or ""
                    break
            txt = kr_under_text(idx, (names or {}).get(t))
            if len(samples) < 12:
                samples.append(f"  {t} {(names or {}).get(t)}: 기초지수={idx!r} -> {txt!r}")
            return t, txt
        except Exception:
            return t, None

    got = 0
    with ThreadPoolExecutor(min(WORKERS, 6)) as ex:
        for t, v in ex.map(one, need):
            if v is not None:
                out[t] = v
                got += 1
    log(f"[국내] 기초자산 {got}/{len(need)}개 새로 가져옴")
    for line in samples:
        log(line)
    return out


def kr_pair(px, vol, D, tdates, raw=None):
    """px: 수익률 계산용 가격표(분배금 반영이면 조정종가), raw: 화면에 보여줄 실제 종가표"""
    return returns_on(px, raw if raw is not None else px, D, tdates, tradable=(vol.loc[D].fillna(1) > 0))


# =====================================================================
# 미국 (TW5_US.py)
# =====================================================================
YS = requests.Session()
YS.headers.update(H)
_crumb = {"v": None}
_CAPS = {}                   # 시총 조회 결과 캐시 {티커: 값 또는 None}


def us_now():
    """미국 동부시간 현재 시각 (zoneinfo/tzdata가 없으면 None -> 장중 판별 생략)"""
    try:
        from zoneinfo import ZoneInfo
        return dt.datetime.now(ZoneInfo("America/New_York"))
    except Exception:
        log("[미국] 시간대 정보를 불러오지 못해 장중 판별을 생략합니다 (pip install tzdata)")
        return None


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


_DIAG = {"dup": 0, "null_last": 0, "last": {}}   # 점검용: 같은 날짜 일봉이 중복된 종목 수, 마지막 일봉이 빈 값인 종목 수, 마지막 일봉 날짜별 종목 수
_SPLIT_FIXED = set()         # 야후 가격에 분할이 반영되지 않아 직접 보정한 티커
_SPLIT_GUESS = set()         # 그중 야후에 분할 이력조차 없어 가격·거래량 패턴으로 추정해 보정한 티커
_SPLIT_RATIOS = (2, 3, 4, 5, 6, 8, 10, 12, 15, 20, 25, 30, 40, 50, 100)


def fix_splits(series, splits):
    """분할/병합이 가격에 반영되지 않은 경우(분할일 전후 가격 비율이 분할 비율에 가까움)에만 분할일 이전 가격을 보정한다.
    이미 야후가 반영했다면(전후 비율이 1 근처) 건드리지 않는다. splits: [(분할일, 비율)], 비율 = 새 주식 수 / 옛 주식 수 (10대1 분할이면 10). -> (Series, 보정 여부)"""
    import math
    s2, fixed = series.copy(), False
    for d, r in sorted(splits):
        if not r or r <= 0 or abs(math.log(r)) < 0.4:      # 비율이 1.5배 안팎이면 일반 변동과 구분이 어려워 보정하지 않음
            continue
        pre = s2[s2.index < d].dropna()
        post = s2[s2.index >= d].dropna()
        if pre.empty or post.empty or post.iloc[0] <= 0:
            continue
        ratio = float(pre.iloc[-1] / post.iloc[0])
        if ratio <= 0:
            continue
        e_split, e_none = abs(math.log(ratio / r)), abs(math.log(ratio))
        if e_split < e_none and e_split < 0.2:
            s2[s2.index < d] = s2[s2.index < d] / r
            fixed = True
    return s2, fixed


def detect_splits(series, volume, known, recent=15):
    """야후에 분할/병합 이력이 없을 때, 최근 일봉에서 패턴으로 추정한다. 아래를 모두 만족할 때만 인정:
    1) 하루 사이 종가가 정수 배수(2·3·4·5·10·20…)에 가깝게(오차 약 12% 이내) 바뀜  2) 거래량이 반대 방향으로 크게 변함
    (병합이면 거래량 급감, 분할이면 급증)  3) 야후 이력에 같은 시기의 분할이 없음. -> [(날짜, 비율)] (fix_splits와 같은 형식, 병합 1대10이면 0.1)"""
    import math
    out = []
    s = series.dropna()
    if volume is None or len(s) < 8:
        return out
    idx = list(s.index)
    for i in range(max(6, len(idx) - recent), len(idx)):
        d, p0, p1 = idx[i], float(s.iloc[i - 1]), float(s.iloc[i])
        if p0 <= 0 or p1 <= 0 or any(abs((d - kd).days) <= 3 for kd, _ in known):
            continue
        x = p0 / p1
        if 1 / 1.8 < x < 1.8:
            continue
        fwd = x > 1                                          # 가격이 떨어짐 = 분할(주식 수 증가)
        mag = x if fwd else 1 / x
        n = min(_SPLIT_RATIOS, key=lambda q: abs(math.log(mag / q)))
        if abs(math.log(mag / n)) > 0.12:
            continue
        prior = volume.reindex(idx[max(0, i - 6):i]).dropna()
        prior = prior[prior > 0]
        vc = volume.get(d)
        if len(prior) < 3 or vc is None or pd.isna(vc):
            continue
        vm = float(prior.median())
        if (fwd and vc >= 2 * vm) or (not fwd and vc <= 0.5 * vm):
            out.append((d, float(n) if fwd else 1.0 / n))
    return out


def us_fetch_chart(sym):
    """
    야후 일봉 -> (티커, 종가 Series, 수정종가 Series, 응답코드, 분배금 Series)
    종가(close): 주식분할만 반영한 실제 종가 / 수정종가(adjclose): 분배금까지 반영
    분배금: 배당락일(date) -> 주당 금액 (같은 날 여러 건이면 합산)
    """
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{sym}"
    code = 0
    for attempt in range(3):
        try:
            r = http_get(url, params={"range": US_RANGE, "interval": "1d", "events": "div,splits"}, timeout=15)
            code = r.status_code
            if code == 429:                                  # 요청 제한: 잠깐 쉬고 재시도
                time.sleep(3 * (attempt + 1))
                continue
            if code != 200:
                return sym, None, None, code, None
            j = r.json()["chart"]["result"][0]
            off = j["meta"].get("gmtoffset", 0)
            idx = [dt.datetime.fromtimestamp(t + off, dt.timezone.utc).date() for t in j["timestamp"]]
            closes = j["indicators"]["quote"][0]["close"]
            adj = j["indicators"].get("adjclose")
            adjv = adj[0]["adjclose"] if adj and adj[0].get("adjclose") else closes
            s = pd.Series(closes, index=idx, dtype=float)
            a = pd.Series(adjv, index=idx, dtype=float)
            try:                                             # 점검용 집계 (실패해도 무시)
                _DIAG["dup"] += int(s.index.has_duplicates)
                _DIAG["null_last"] += int(pd.isna(s.iloc[-1]))
                ld = str(s.index[-1]); _DIAG["last"][ld] = _DIAG["last"].get(ld, 0) + 1
            except Exception:
                pass
            if s.index.has_duplicates:                       # 같은 날짜가 두 번 오면 빈 값이 아닌 마지막 값을 쓴다
                s, a = s.groupby(level=0).last(), a.groupby(level=0).last()
            keep = ~s.index.duplicated(keep="last")
            dv = {}
            for v in ((j.get("events") or {}).get("dividends") or {}).values():
                try:
                    d = dt.datetime.fromtimestamp(int(v["date"]) + off, dt.timezone.utc).date()
                    dv[d] = dv.get(d, 0.0) + float(v["amount"])
                except Exception:
                    continue
            s, a = s[keep], a[keep]
            vol = None                                       # 거래량: 분할/병합 추정에만 사용 (없어도 무방)
            try:
                vq = j["indicators"]["quote"][0].get("volume")
                if vq:
                    vol = pd.Series(vq, index=idx, dtype=float).groupby(level=0).last()
                    vol = vol[~vol.index.duplicated(keep="last")].reindex(s.index)
            except Exception:
                vol = None
            sp = []                                          # 분할/병합 이력: 야후가 가격에 반영 못 한 경우를 직접 보정
            for v in ((j.get("events") or {}).get("splits") or {}).values():
                try:
                    d = pd.Timestamp(dt.datetime.fromtimestamp(int(v["date"]) + off, dt.timezone.utc).date())
                    sp.append((d, float(v["numerator"]) / float(v["denominator"])))
                except Exception:
                    continue
            s.index, a.index = pd.to_datetime(s.index), pd.to_datetime(a.index)
            if sp:
                s, f1 = fix_splits(s, sp)
                a, f2 = fix_splits(a, sp)
                if f1 or f2:
                    _SPLIT_FIXED.add(sym)
            try:                                             # 야후 이력에 없는 분할/병합은 가격·거래량 패턴으로 추정
                if vol is not None:
                    vol.index = pd.to_datetime(vol.index)
                    g = detect_splits(s, vol, sp)
                    if g:
                        s, f3 = fix_splits(s, g)
                        a, f4 = fix_splits(a, g)
                        if f3 or f4:
                            _SPLIT_FIXED.add(sym); _SPLIT_GUESS.add(sym)
            except Exception:
                pass
            s.index, a.index = [x.date() for x in s.index], [x.date() for x in a.index]
            return sym, s, a, 200, pd.Series(dv, dtype=float)
        except Exception:
            code = 0
            time.sleep(1)
    return sym, None, None, code, None


def us_get_caps(tickers):
    """시가총액(없으면 순자산) 달러 -> {티커: 값}. 못 구한 종목은 빠진다. 한 번 조회한 종목은 다시 조회하지 않는다"""
    need = [t for t in tickers if t not in _CAPS]
    crumb = us_get_crumb() if need else None
    if need and crumb:
        for i in range(0, len(need), 40):
            part = need[i:i + 40]
            try:
                r = ys_get("https://query1.finance.yahoo.com/v7/finance/quote",
                           params={"symbols": ",".join(part), "crumb": crumb})
                for q in r.json()["quoteResponse"]["result"]:
                    v = q.get("marketCap") or q.get("netAssets")
                    if v:
                        _CAPS[q["symbol"]] = float(v)
            except Exception:
                pass

        def one(t):                                          # 못 구한 종목은 개별로 한 번 더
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

        missing = [t for t in need if t not in _CAPS]
        if missing:
            with ThreadPoolExecutor(WORKERS) as ex:
                for t, v in ex.map(one, missing):
                    _CAPS[t] = v
        for t in need:
            _CAPS.setdefault(t, None)
    return {t: _CAPS[t] for t in tickers if _CAPS.get(t)}


def us_preflight():
    """본격적으로 받기 전에 가격/시가총액 조회가 되는지 먼저 확인"""
    log("[미국] 야후 파이낸스 접속 확인 중...")
    sym, s, a, code, _dv = us_fetch_chart("SPY")
    if s is None or s.dropna().empty:
        raise RuntimeError(f"야후 가격 조회 실패 (응답 코드 {code}. 0=접속 불가, 403=차단, 429=요청 제한)")
    caps = us_get_caps(["SPY"])
    if "SPY" not in caps:
        raise RuntimeError("야후 시가총액 조회 실패 (시총 5천만달러 조건을 적용할 수 없음)")
    log(f"[미국] 접속 정상 (SPY {s.dropna().index[-1]} 종가 {s.dropna().iloc[-1]:,.2f})")


def us_download(symbols):
    """일별 종가/수정종가를 받는다 -> (DataFrame, DataFrame, 분배금 dict) (행=날짜, 열=티커). 연속 실패 시 중단"""
    cl, ad, dvs, n, bad_chunks = {}, {}, {}, len(symbols), 0
    with ThreadPoolExecutor(WORKERS) as ex:
        for i in range(0, n, CHUNK):
            chunk = symbols[i:i + CHUNK]
            t0 = time.time()
            ok = blocked = 0
            for sym, s, a, code, dv in ex.map(us_fetch_chart, chunk):
                if s is not None:
                    cl[sym], ad[sym] = s, a
                    if dv is not None and len(dv):
                        dvs[sym] = dv
                    ok += 1
                elif code in (0, 403, 429):
                    blocked += 1
            log(f"[미국] [{min(i + CHUNK, n)}/{n}] 성공 {ok}개, 접속실패/제한 {blocked}개 ({time.time() - t0:.0f}초)")
            bad_chunks = bad_chunks + 1 if blocked > len(chunk) * 0.8 else 0
            if bad_chunks >= 2:
                log("[미국] 2번 연속으로 대부분 실패해서 중단합니다 (야후가 요청을 제한했을 수 있음)")
                break
            time.sleep(0.5)
    if not cl:
        return pd.DataFrame(), pd.DataFrame(), {}
    c, a = pd.DataFrame(cl), pd.DataFrame(ad)
    for d in (c, a):
        d.index = pd.to_datetime(d.index)
    return c.sort_index(), a.reindex(index=c.sort_index().index, columns=c.columns).sort_index(), dvs


# ---------------------------------------------------------------------
# 기초자산(추종지수) 짧은 설명: 야후 펀드 설명에서 지수 이름을 뽑아 영어 그대로 25자 이내로 줄인다 (AI 사용 안 함)
# ---------------------------------------------------------------------
UNDER_VERSION = 8            # 추출 규칙을 바꾸면 올린다 -> 저장된 이전 결과를 버리고 다시 받는다

# 야후 분류(모닝스타 기준) 이름에서 자산 종류를 붙이는 규칙. 위에서부터 먼저 맞는 것을 쓴다
_ASSET_RULES = [
    (r"digital assets|crypto|bitcoin|ether", "Crypto"),
    (r"^trading--.*volatil|volatil", "Volatility"),
    (r"^trading--.*(equity|equities)", "Equity"),              # 'Trading--Leveraged Equity' 등도 기초는 주식
    (r"^trading--.*commodit", "Commodity"),
    (r"^trading--", ""),                                       # 그 외 거래용 분류는 자산 종류를 붙이지 않음
    (r"^equity ", "Equity"),                                   # Equity Energy, Equity Precious Metals 등은 해당 업종 주식
    (r"derivative income|options? trading|buywrite|covered call", "Option Income"),
    (r"^commodit|precious metals(?! equity)|^gold|^silver|^natural gas|^oil\b|agricultur", "Commodity"),
    (r"preferred", "Preferred"),
    (r"currency|^multicurrency", "Currency"),
    (r"allocation|target[- ]date|target[- ]risk|convertibles", "Multi-Asset"),
    (r"long[- ]short|market neutral|managed futures|multistrategy|multialternative|tactical", "Alternative"),
    (r"bond|government|treasur|corporate|muni|inflation|high yield|multisector|mortgage|bank loan|ultrashort|target maturity|emerging markets local|emerging-markets local|short-term|intermediate-term|long-term", "Bond"),
    (r"blend|value|growth|large|mid-cap|small|equity|stock|technology|health|financial|utilities|industrials|communications|consumer|natural resources|infrastructure|real estate|energy|miscellaneous sector|focused|region|stk|foreign|world|china|india|japan|europe|pacific|latin|diversified|global|emerging|asia|miscellaneous region|sector", "Equity"),
]


def us_asset_class(category, holdings=None):
    c = (category or "").lower()
    for pat, label in _ASSET_RULES:
        if c and re.search(pat, c):
            return label
    try:                                                      # 분류로 못 정하면 야후 보유 비중으로
        stock, bond = float(holdings.get("stockPosition") or 0), float(holdings.get("bondPosition") or 0)
        if stock >= 0.6:
            return "Equity"
        if bond >= 0.6:
            return "Bond"
    except Exception:
        pass
    return ""


# 야후 분류가 없을 때 종목명으로 자산 종류만이라도 표기하는 규칙 (위에서부터 먼저 맞는 것)
_NAME_RULES = [
    (r"option income|covered call|buy-?write|premium income|income strategy", "Option Income"),
    (r"\bvix\b|volatility", "Volatility"),
    (r"bitcoin|\bether(?:eum)?\b|crypto|digital asset|solana|\bxrp\b|litecoin|dogecoin|hyperliquid|avalanche|chainlink|cardano|polkadot|\bnear\b|zcash|\bsui\b|\btron\b", "Crypto"),
    (r"\bgold\b|silver|platinum|palladium|copper|crude|\boil\b|natural gas|uranium|commodit|agricultur", "Commodity"),
    (r"bond|treasur|t-bill|fixed income|municipal|\bmuni\b|aggregate|credit", "Bond"),
]


def us_name_class(name):
    n = (name or "").lower()
    for pat, label in _NAME_RULES:
        if re.search(pat, n):
            return label
    return ""


def us_summary_class(summary):
    """야후 분류가 없는 신규 종목용: 펀드 설명문에서 자산 종류만 읽는다 (확실한 표현이 있을 때만)"""
    t = (summary or "").lower()
    if not t:
        return ""
    if re.search(r"covered call|writes? (?:call )?options|option[- ]income|options? premium", t):
        return "Option Income"
    if re.search(r"commodit|futures contracts? on (?:gold|silver|oil|crude)|physical (?:gold|silver|platinum|palladium)", t):
        return "Commodity"
    if re.search(r"treasur|fixed[- ]income|\bbonds?\b|debt securities", t):
        return "Bond"
    if re.search(r"equity securities|common stocks?|\bequities\b|publicly[- ]traded companies|shares of companies|stocks? of", t):
        return "Equity"
    return ""


# ---------------------------------------------------------------------
# 기초자산 한글 설명 (모든 종목에 같은 규칙 적용 → 표기 통일): '지역 + 업종/테마 + 자산 종류 + 전략'
# 재료: 종목명, 야후 분류(모닝스타), 펀드 설명문. AI·외부 사전 없이 아래 규칙만 사용한다.
# ---------------------------------------------------------------------
_K_REGION = [
    (r"\bex[- ]?china\b|china ex|ex-china", None),   # 수식어는 따로 처리
    (r"emerging|\bem\b|emerging mkts", "신흥국"),
    (r"frontier markets?", "프론티어"),
    (r"belgium", "벨기에"), (r"turkey|t[uü]rkiye", "튀르키예"), (r"spain|spanish", "스페인"), (r"italy|italian", "이탈리아"), (r"france|french", "프랑스"),
    (r"netherlands|dutch", "네덜란드"), (r"switzerland|swiss", "스위스"), (r"sweden|swedish", "스웨덴"), (r"poland|polish", "폴란드"), (r"thailand", "태국"),
    (r"malaysia", "말레이시아"), (r"philippines", "필리핀"), (r"singapore", "싱가포르"), (r"hong kong", "홍콩"), (r"south africa", "남아공"), (r"chile", "칠레"),
    (r"argentina", "아르헨티나"), (r"colombia", "콜롬비아"), (r"peru\b", "페루"), (r"new zealand", "뉴질랜드"), (r"norway", "노르웨이"), (r"denmark", "덴마크"),
    (r"finland", "핀란드"), (r"egypt", "이집트"), (r"qatar", "카타르"), (r"\buae\b|emirates", "UAE"), (r"greece", "그리스"), (r"portugal", "포르투갈"), (r"ireland", "아일랜드"),
    (r"developed|\beafe\b|international|\bintl\b|world ex[- ]?u\.?s|ex[- ]?u\.?s\b|foreign", "선진국(미국 제외)"),
    (r"europe|european|stoxx", "유럽"), (r"euro ?zone|\beuro\b", "유로존"),
    (r"japan|nikkei|topix", "일본"), (r"china|chinese|csi ?300|hang seng", "중국"), (r"\bindia\b|indian|nifty", "인도"),
    (r"korea", "한국"), (r"taiwan", "대만"), (r"brazil", "브라질"), (r"mexico", "멕시코"), (r"vietnam", "베트남"),
    (r"indonesia", "인도네시아"), (r"saudi", "사우디"), (r"israel", "이스라엘"), (r"canada|canadian", "캐나다"),
    (r"united kingdom|\buk\b|britain|ftse 100", "영국"), (r"germany|german|\bdax\b", "독일"), (r"australia", "호주"),
    (r"latin america|latam", "중남미"), (r"asean", "아세안"), (r"asia|pacific", "아시아·태평양"),
    (r"global|world(?:wide)?|\bacwi\b", "글로벌"),
    (r"\bu\.?s\.?a?\b|united states|america|s&p ?(?:500|400|600|1500)|nasdaq|russell|dow jones|\bdjia\b|wilshire|\bcrsp\b", "미국"),
    (r"austria", "오스트리아"), (r"kuwait", "쿠웨이트"), (r"africa", "아프리카"), (r"\bbic\b", "브라질·인도·중국"), (r"kokusai", "선진국(일본 제외)"),
    (r"one belt one road", "일대일로 국가"), (r"chinext", "중국 차이넥스트"), (r"developing markets", "신흥국"),
]
_K_SECTOR = [
    (r"cyber", "사이버보안"), (r"semiconductor|\bchips?\b|\bsmh\b", "반도체"), (r"software|saas", "소프트웨어"), (r"cloud", "클라우드"),
    (r"artificial intelligence|\bai\b|machine learning", "인공지능"), (r"robot|automation", "로봇·자동화"), (r"quantum", "양자컴퓨팅"),
    (r"fintech|financial technology", "핀테크"), (r"blockchain|bitcoin (?:miners|mining)|crypto (?:miners|equity|industry)", "블록체인·가상자산 관련"),
    (r"biotech", "바이오테크"), (r"genomic|genetic", "유전체"), (r"pharma", "제약"), (r"medical device|health ?care equip", "의료기기"),
    (r"health ?care|\bhealth\b|medical", "헬스케어"), (r"\bbanks?\b|banking", "은행"), (r"insurance", "보험"), (r"financial", "금융"),
    (r"clean energy|renewable|\bsolar\b|wind energy|hydrogen|fuel cell", "클린에너지"), (r"uranium|nuclear", "우라늄·원자력"),
    (r"lithium|battery|\bev\b|electric vehicle", "리튬·배터리"), (r"rare earth|strategic metals?|critical minerals?", "희토류·전략광물"),
    (r"gold (?:miners?|mining)|\bgdx|junior gold", "금광"), (r"silver (?:miners?|mining)", "은광"), (r"copper (?:miners?|mining)", "구리광산"),
    (r"metals? (?:&|and) mining|miners?|mining", "금속·광산"), (r"steel", "철강"), (r"oil (?:&|and) gas (?:equipment|services?)|oil (?:equipment|services?)|oilfield", "원유서비스"),
    (r"oil (?:&|and) gas|exploration|midstream|\bmlps?\b|pipeline", "석유·가스"), (r"energy|\boil\b", "에너지"), (r"coal", "석탄"),
    (r"aerospace|defense|defence", "항공우주·방산"), (r"shipping|tanker|marine|maritime|\bboat\b", "해운"),
    (r"airline|\bjets?\b|air travel", "항공"), (r"transport|logistics|freight", "운송"), (r"homebuild|construction|housing", "주택·건설"),
    (r"mortgage (?:reit|real estate)", "모기지 리츠"), (r"real estate|\breits?\b|property", "부동산"), (r"infrastructure", "인프라"), (r"utilit", "유틸리티"), (r"materials?", "소재"), (r"industrial", "산업재"),
    (r"consumer discretionary|\bretail\b|apparel|luxury", "경기소비재"), (r"consumer staples|food|beverage", "필수소비재"),
    (r"communication|telecom|\bmedia\b|entertainment", "통신·미디어"), (r"internet|e-?commerce|social media", "인터넷"),
    (r"gaming|esports|video games?", "게임"), (r"cannabis|marijuana|hemp", "대마"), (r"\bwater\b", "물"), (r"agri|farm", "농업"),
    (r"timber|forest|lumber", "목재·산림"), (r"travel|leisure|hotel|cruise", "여행·레저"), (r"photonic|optic|\blyte\b", "포토닉스"),
    (r"\bspace\b", "우주"), (r"drone", "드론"), (r"3d print|additive", "3D프린팅"), (r"metaverse", "메타버스"), (r"cannabis", "대마"),
    (r"carbon (?:credit|allowance|emission)|carbon strategy|global carbon", "탄소배출권"), (r"remote work|work from home|\bwfh\b", "원격근무"),
    (r"memory|\bdram\b|\bnand\b", "메모리 반도체"), (r"mlcc|electronic components", "전자부품"), (r"mag(?:nificent)? ?(?:7|seven)", "매그니피센트7"),
    (r"closed[- ]end", "폐쇄형 펀드"), (r"small modular|reactor", "소형모듈원전(SMR)"),
    (r"nasdaq[- ]?100|\bqqq", "나스닥100"), (r"\binnovation\b|disruptive", "혁신 기업"),
    (r"\btech(?:nology)?\b|\binformation tech", "기술"),
    (r"future security|kensho future security|homeland security|defense tech", "미래 안보·방산 기술"),
    (r"\bnextg\b|\b5g\b|next[- ]?gen(?:eration)? (?:wireless|network|telecom)", "차세대 통신(5G)"),
    (r"harvest|cannabis|marijuana|\bmj\b", "대마·칸나비스"),
    (r"trenchless|underground (?:construction|infrastructure)", "지하 인프라 시공"),
    (r"smart mobility", "스마트 모빌리티"), (r"intelligent structures", "스마트 인프라"), (r"final frontiers", "우주·심해 개척"), (r"new economies", "신경제"),
    (r"pet care", "반려동물"), (r"oncology", "항암"), (r"autism", "자폐 관련 헬스케어"), (r"psychedelic", "환각제 치료제"), (r"nanotech", "나노기술"),
    (r"digital payments?|fintech|payments", "디지털 결제"), (r"disrupt(?:ors?|ive|ion)", "혁신 기술"), (r"transformat(?:ive|ional|ion)", "혁신 기술"),
    (r"connectivity|next gen(?:eration)?", "차세대 연결"), (r"exponential|future of|engineering the future|intelligent machines", "미래 기술"),
    (r"warfare", "미래 전쟁(방산)"), (r"electrification", "전력화"), (r"environmental services|environment", "환경 서비스"),
    (r"\bbdc\b|business development", "BDC(기업대출)"), (r"private equity|alternative asset manager", "상장 사모·대체투자"), (r"capital markets", "자본시장"),
    (r"\bipo\b", "IPO"), (r"\bspac\b", "SPAC"), (r"buy-?back", "자사주 매입"), (r"free cash flow|\bfcf\b", "잉여현금흐름"),
    (r"women|female", "여성 리더십"), (r"christian|faith|biblical", "기독교 가치"), (r"real assets|hard assets|inflation beneficiaries|inflation focused", "실물자산·인플레이션"),
    (r"social sentiment", "소셜 센티먼트"), (r"consumption|consumer brands?", "소비"), (r"quantitative|\bquant\b", "퀀트"), (r"data and digital|exponential data|\bdata\b", "데이터"),
    (r"knowledge leaders|r&d leaders", "지식·연구개발 리더"), (r"\bleaders\b", "리더 기업"), (r"contrarian", "역발상"), (r"texas", "텍사스 기업"),
]
_K_CAP = [(r"total (?:stock )?market|broad market|wilshire 5000|total us", "전체 시장"), (r"small[- ]?(?:&|and|/)?[- ]?mid|\bsmid\b|small/mid", "중소형"), (r"mega[- ]?cap", "초대형"), (r"large[- ]?cap|\blarge\b|\bs&p 500\b", "대형"),
          (r"mid[- ]?cap|\bmid\b|s&p (?:400|midcap)", "중형"), (r"small[- ]?cap|\bsmall(?! modular)\b|micro[- ]?cap|russell 2000|s&p 600", "소형")]
_K_STYLE = [(r"dividend|high yield equity|shareholder yield|\bdiv\b|dividend aristocrat|income equity", "배당"), (r"quality|moat|wide moat|profitab", "우량"),
            (r"momentum", "모멘텀"), (r"low[- ]?vol|minimum[- ]?vol|min vol|defensive", "저변동성"), (r"\bvalue\b", "가치"), (r"\bgrowth\b", "성장"),
            (r"equal[- ]?weight", "동일가중"), (r"multi[- ]?factor|factor", "멀티팩터"), (r"\besg\b|sustainab|\bsri\b|climate", "ESG")]
_K_COIN = [(r"bitcoin|\bbtc\b", "비트코인"), (r"ether(?:eum)?\b|\beth\b", "이더리움"), (r"\bxrp\b|ripple", "리플"), (r"solana|\bsol\b", "솔라나"),
           (r"zcash", "지캐시"), (r"doge", "도지코인"), (r"litecoin", "라이트코인"), (r"hyperliquid|\bhype\b", "하이퍼리퀴드"), (r"chainlink|\blink\b", "체인링크"),
           (r"avalanche|\bavax\b", "아발란체"), (r"\bsui\b", "수이"), (r"\bnear\b", "니어"), (r"\binj\b|injective", "인젝티브"), (r"cardano|\bada\b", "카르다노"), (r"polkadot|\bdot\b", "폴카닷"),
           (r"\btron\b|\btrx\b", "트론"), (r"hedera|\bhbar\b", "헤데라"), (r"stellar|\bxlm\b", "스텔라"), (r"bitcoin cash", "비트코인캐시"), (r"binance|\bbnb\b", "BNB")]
_K_COMM = [(r"electric vehicle metals|battery metals|ev metals", "배터리 금속"), (r"electricity|power futures", "전력"), (r"\bgold\b", "금"), (r"silver", "은"), (r"platinum", "백금"), (r"palladium", "팔라듐"), (r"copper", "구리"), (r"uranium", "우라늄"),
           (r"natural gas|\bnatgas\b", "천연가스"), (r"brent", "브렌트유"), (r"crude|\bwti\b|\boil\b", "원유"), (r"gasoline", "휘발유"),
           (r"wheat|corn|soybean|sugar|coffee|cocoa|cotton|livestock|agricultur|grains?", "농산물"), (r"industrial metals|base metals", "산업금속"),
           (r"precious metals", "귀금속"), (r"carbon (?:credit|allowance|emission|future)|carbon strategy|\bcarbon\b(?! (?:transition|optimi[sz]ed|efficient|aware|neutral|reduction|readiness))(?!.*(?:equity|msci|s&p|russell|index))", "탄소배출권"), (r"lumber", "목재"), (r"energy (?:commodit|futures)", "에너지 원자재")]
_K_STRAT = [
    (r"covered[- ]call|buy-?write|\bcc\b", "커버드콜"), (r"option income|options? premium|premium income|income strategy|yieldmax|yield ?boost|0dte|put[- ]write|growth (?:&|and) income|high income|boosted income|enhanced income|yield prem(?:ium)?|target income|income boost|defined income", "옵션 인컴"),
    (r"buffer|defined (?:outcome|protection|volatility|risk)|structured (?:outcome|alt)|alt(?:ernative)? protection|swan sos|managed (?:risk|volatility)|drawdown|collar(?:ed)?|downside protect|floor|accelerat", "버퍼 전략"), (r"managed futures|trend|systematic", "매니지드 퓨처스"),
    (r"long[/ -]short|market neutral", "롱숏"), (r"stacked|return stacked", "스택드 전략"), (r"risk parity", "리스크패리티"),
    (r"hedged equity|equity hedge", "헤지 전략"), (r"tactical|rotation", "전술적 운용"), (r"currency[- ]hedged|fx[- ]hedged|(?:usd|dollar|euro|yen|eur|jpy)[- ]hedged|hedged (?:to|into) (?:usd|dollar)|adr ?hedged", "환헤지"),
    (r"autocallable", "오토콜러블"), (r"tail risk|\btail\b", "테일리스크 헤지"),
]


def _k_first(rules, text):
    for pat, lab in rules:
        if lab and re.search(pat, text):
            return lab
    return ""


def _k_all(rules, text, limit=2):
    out = []
    for pat, lab in rules:
        if lab and lab not in out and re.search(pat, text):
            out.append(lab)
        if len(out) >= limit:
            break
    return out


_K_CATEGORY = {   # 야후 분류 -> (지역, 한글 설명 조각, 자산) : 이름에서 단서를 못 찾았을 때만 쓰는 최후 수단
    "large blend": ("미국", "대형주", "주식"), "large value": ("미국", "대형 가치주", "주식"), "large growth": ("미국", "대형 성장주", "주식"),
    "mid-cap blend": ("미국", "중형주", "주식"), "mid-cap value": ("미국", "중형 가치주", "주식"), "mid-cap growth": ("미국", "중형 성장주", "주식"),
    "small blend": ("미국", "소형주", "주식"), "small value": ("미국", "소형 가치주", "주식"), "small growth": ("미국", "소형 성장주", "주식"),
    "foreign large blend": ("선진국(미국 제외)", "대형주", "주식"), "foreign small/mid blend": ("선진국(미국 제외)", "중소형주", "주식"),
    "diversified emerging mkts": ("신흥국", "", "주식"), "world large-stock blend": ("글로벌", "대형주", "주식"), "world large stock": ("글로벌", "대형주", "주식"),
    "technology": ("", "기술", "주식"), "health": ("", "헬스케어", "주식"), "financial": ("", "금융", "주식"), "utilities": ("", "유틸리티", "주식"),
    "energy limited partnership": ("미국", "에너지 MLP", "주식"), "real estate": ("", "부동산", "주식"), "global real estate": ("글로벌", "부동산", "주식"),
    "natural resources": ("글로벌", "천연자원", "주식"), "infrastructure": ("글로벌", "인프라", "주식"), "communications": ("", "통신·미디어", "주식"),
    "industrials": ("", "산업재", "주식"), "consumer cyclical": ("", "경기소비재", "주식"), "consumer defensive": ("", "필수소비재", "주식"),
    "equity energy": ("", "에너지", "주식"), "equity precious metals": ("", "귀금속 광산", "주식"), "miscellaneous sector": ("", "", "주식"),
    "long government": ("미국", "장기 국채", "채권"), "intermediate government": ("미국", "중기 국채", "채권"), "short government": ("미국", "단기 국채", "채권"),
    "intermediate core bond": ("미국", "종합채권", "채권"), "intermediate core-plus bond": ("미국", "종합채권", "채권"), "corporate bond": ("미국", "회사채", "채권"),
    "high yield bond": ("미국", "하이일드채", "채권"), "muni national long": ("미국", "장기 지방채", "채권"), "muni national intermediate": ("미국", "중기 지방채", "채권"),
    "muni national short": ("미국", "단기 지방채", "채권"), "inflation-protected bond": ("미국", "물가연동채", "채권"), "ultrashort bond": ("미국", "초단기채", "채권"),
    "short-term bond": ("미국", "단기채", "채권"), "long-term bond": ("미국", "장기채", "채권"), "emerging markets bond": ("신흥국", "", "채권"),
    "bank loan": ("미국", "선순위 대출", "채권"), "preferred stock": ("미국", "우선주", ""), "world bond": ("글로벌", "", "채권"), "multisector bond": ("", "멀티섹터", "채권"),
    "commodities broad basket": ("", "원자재 종합", ""), "commodities agriculture": ("", "농산물", ""), "commodities energy": ("", "에너지 원자재", ""),
    "commodities precious metals": ("", "귀금속", ""), "commodities industrial metals": ("", "산업금속", ""), "commodities focused": ("", "원자재", ""),
    "digital assets": ("", "가상자산", ""), "options trading": ("미국", "", "옵션 인컴"), "derivative income": ("미국", "", "옵션 인컴"),
    "allocation--30% to 50% equity": ("", "자산배분(주식 30~50%)", ""), "allocation--50% to 70% equity": ("", "자산배분(주식 50~70%)", ""),
    "allocation--70% to 85% equity": ("", "자산배분(주식 70~85%)", ""), "allocation--15% to 30% equity": ("", "자산배분(주식 15~30%)", ""),
    "global allocation": ("글로벌", "자산배분", ""), "tactical allocation": ("", "전술적 자산배분", ""), "multi-asset": ("", "멀티에셋", ""), "multistrategy": ("", "멀티전략", ""),
    "long-short equity": ("", "롱숏", "주식"), "market neutral": ("", "시장중립", ""), "managed futures": ("", "매니지드 퓨처스", ""), "systematic trend": ("", "매니지드 퓨처스", ""),
    "volatility": ("미국", "변동성", ""), "trading--miscellaneous": ("", "", ""), "currency": ("", "통화", ""), "multicurrency": ("", "통화", ""),
}


def _k_suffix(n, summ, strat):
    active = bool(re.search(r"\bactive(?:ly)?\b|actively[- ]managed", n)) or bool(re.search(r"\bactively[- ]managed\b|\bactive(?:ly)? (?:etf|management)\b", summ))
    return (" " + " ".join(strat) if strat else "") + (" 액티브" if active else "")


_K_BOND_DUR = [(r"extended duration|25\s+year|zero[- ]coupon|strips|30[- ]year", "초장기"),
               (r"t-bill|treasury bill|0-3 month|1-3 month|3-month|1-month|ultra[- ]?short|money market|0-1 year", "초단기"),
               (r"0-3 year|1-3 year|short[- ]term|short duration|\bshort\b|1-5|0-5", "단기"),
               (r"long[- ]term|long duration|20\+|20-year|20 year|twenty year|15\+?\s+year|10\+|25\+|\blong\b", "장기"),
               (r"intermediate|7-10|3-7|5-10|5-year|7-year|10-year|mid[- ]term", "중기")]
_K_BOND_BODY = [(r"cmbs|\babs\b|asset[- ]backed", "자산유동화채"), (r"money market|prime money|reserve|sofr|\bbox\b", "머니마켓"), (r"convertible", "전환사채"), (r"tax[- ]exempt", "지방채"), (r"bank loan|senior loan|leveraged loan", "선순위 대출"), (r"\bclo\b", "CLO"),
                (r"mortgage|\bmbs\b|securitized|gnma|ginnie|agency mbs", "모기지채"), (r"\btips\b|inflation", "물가연동채"), (r"muni", "지방채"),
                (r"high[- ]yield|junk", "하이일드채"), (r"floating|floater|variable rate", "변동금리채"),
                (r"corporate|investment[- ]grade|\bcredit\b", "회사채"), (r"treasur|government|\bgovt\b|t-bill", "국채"),
                (r"aggregate|\bcore\b|total bond|broad|universal|multisector|multi-sector", "종합채권")]


def us_under_ko(name, category=None, summary=None, holdings=None):
    """종목명·야후 분류·설명문으로 만드는 한글 기초자산 설명. 예: '글로벌 사이버보안 주식', '리플 현물', '미국 대형주 커버드콜 액티브'.
    모든 종목에 같은 규칙을 적용한다. 단서가 전혀 없으면 빈 문자열"""
    n = re.sub(r"\s+", " ", re.sub(r"[짰®™]|\?\?", " ", (name or ""))).lower()
    gx = bool(re.search(r"\bglobal x\b", n))          # 'Global X'는 운용사 이름이라 지역(글로벌)으로 읽으면 안 된다
    if gx:
        n = re.sub(r"\bglobal x\b", " ", n)
        n = re.sub(r"\s+", " ", n).strip()
    cat = re.sub(r"\s+", " ", (category or "")).strip().lower()
    summ = (summary or "").lower()
    strat = _k_all(_K_STRAT, n, 2)
    if not strat and re.search(r"covered call|writes? (?:call )?options|option[- ]income", summ):
        strat = ["커버드콜" if "covered call" in summ else "옵션 인컴"]
    sfx = _k_suffix(n, summ, strat)
    if "버퍼 전략" in strat:                      # 'Innovator ... Buffer ETF - July' 처럼 만기 월이 이름에 있는 버퍼형: 기준지수 + 만기월
        months = []
        for i, mname in enumerate(("jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"), 1):
            if re.search(r"\b" + mname + r"[a-z]*\b", n) and i not in months:
                months.append(i)
        if months and len(months) <= 2:
            idx = next((lab for pat, lab in ((r"bitcoin", "비트코인"), (r"s&p 500|u\.s\. equity|us equity", "S&P500"), (r"nasdaq", "나스닥100"), (r"russell 2000|small cap", "러셀2000(미국 소형주)"),
                                           (r"international developed|eafe|developed market", "선진국(미국 제외)"), (r"emerging", "신흥국"), (r"20\+ year|treasury", "미국 20년물 국채"), (r"\bgold\b", "금")) if re.search(pat, n)), "S&P500")
            return f"{idx} 버퍼 전략 ({'·'.join(str(m) for m in months)}월 만기)" + (" 액티브" if re.search(r"\bactive\b", n) else "")
    region = _k_first(_K_REGION, n)
    exchina = bool(re.search(r"\bex[- ]?china\b|china ex(?![- ]state)", n))
    if exchina and region == "중국":
        region = "신흥국" if "emerging" in n else ""
    rtxt = (region + " (중국 제외)" if region else "중국 제외") if exchina else region

    # 0) 스택드(자산 겹쳐 담기)·'주식 PLUS ○○' 전략: 담긴 구성요소를 나열
    if re.search(r"stacked|equity plus|stocks? plus", n):
        comp = []
        for pat, lab in ((r"u\.?s\.? (?:stocks|equit)|equity|stocks", (region or "미국") + " 주식"), (r"\bbonds?\b|treasur", "채권"), (r"\bgold\b", "금"), (r"bitcoin", "비트코인"),
                         (r"managed futures", "매니지드 퓨처스"), (r"commodit", "원자재"), (r"merger arb", "메르저 차익"), (r"\breits?\b|real estate", "리츠")):
            if re.search(pat, n) and lab not in comp:
                comp.append(lab)
        if comp:
            return (" + ".join(comp) + " 스택드 전략").strip()

    # 1) 가상자산
    coins = _k_all(_K_COIN, n, 3)
    if coins or re.search(r"crypto|digital asset", n) or cat == "digital assets":
        if re.search(r"miners?|mining|companies|industry|infrastructure|ecosystem|blockchain|related", n):
            return ("블록체인·가상자산 관련 기업 주식" + sfx).strip()
        if not strat and re.search(r"income|premium|yield|covered|option", n):
            strat = ["옵션 인컴"]; sfx = _k_suffix(n, summ, strat)
        base = "가상자산 바스켓" if (len(coins) >= 2 or not coins) else coins[0]
        if coins and re.search(r"s&p 500|equity|stocks?\b|treasur|bond|\bgold\b", n) and re.search(r"\d+/\d+|\band\b|\+|plus|stacked", n):
            return ("미국 주식 + " + coins[0] + " 혼합 전략" + sfx).strip()
        fut = re.search(r"future", n) or (re.search(r"futures contracts", summ) and not re.search(r"directly holds|physical|spot", summ))
        kind = " 선물" if (fut or (re.search(r"\bstrategy\b", n) and not strat)) else ("" if strat else " 현물")
        return (base + kind + sfx).strip()

    # 2) 변동성
    if re.search(r"debasement", n):
        return "통화가치 하락 헤지 멀티에셋" + sfx
    if re.search(r"rate volatility", n):
        return "미국 금리 변동성" + sfx
    if re.search(r"\bvix\b|volatility index", n) or cat == "volatility":
        term = "단기" if re.search(r"short[- ]term|\bvixy\b|\bvxx\b", n) else ("중기" if re.search(r"mid[- ]term|vixm", n) else "")
        return ("미국 주식 변동성" + (f" {term}" if term else "") + "(VIX 선물)" + sfx).strip()

    # 3) 채권
    bondy = bool(re.search(r"bond|treasur|t-bill|fixed income|municipal|\bmuni\b|aggregate|\bcredit\b|\btips\b|inflation[- ]protect|floating rate|mortgage|\bmbs\b|\bclo\b|loan|debt|securitized|high yield|junk|convertible|preferred|\bgovt\b|government|duration|inflation[- ]linked|ladder|tax[- ]exempt|strips|zero coupon|gnma|ginnie|preferred (?:stock|securities)|cmbs|\babs\b|asset[- ]backed|money market|sofr|investment[- ]grade|corporate|core plus|core bond|short maturity|multi-sector|(?:flexible|strategic|opportunistic|ultra[- ]short|short[- ]term|diversified|total return) (?:income|return)|ultra-?short", n))
    if not bondy and cat:
        bondy = us_asset_class(category) in ("Bond", "Preferred")
    if bondy and not re.search(r"equity|(?<!preferred )stock|dividend|reit|real estate|\bacwi\b|commodit|gold|crude|crypto|(?<!hard )(?<!local )currency", n):
        if re.search(r"preferred", n) or "preferred" in cat:   # (아래 일반 채권 처리보다 먼저)
            return ((rtxt or "미국") + " 우선주" + sfx).strip()
        body = _k_first(_K_BOND_BODY, n) or "채권"
        dur = _k_first(_K_BOND_DUR, n)
        reg = rtxt or ("미국" if re.search(r"treasur|muni|tips|\bu\.?s\b", n) or "bond" in cat or "muni" in cat or "government" in cat else "")
        mat = re.search(r"\b(20[2-4]\d)\b", n)
        extra = f" (만기 {mat.group(1)}년)" if mat and re.search(r"maturity|target|term|bulletshares|ibonds|\bibd", n) else ""
        if dur and body in ("종합채권", "채권"):
            body, dur = dur + body, ""
        return " ".join(x for x in (reg, dur, body) if x) + extra + sfx

    # 4) 원자재·귀금속
    if re.search(r"breakwave|freight futures|tanker shipping|dry bulk", n):
        return ("원유 운반선 운임(선물)" if "tanker" in n else "건화물선 운임(선물)" if "dry" in n else "해운 운임(선물)") + sfx
    if re.search(r"oil (?:&|and) gas|\boil\b.*\bgas\b", n) and re.search(r"exploration|production|e&p|drilling|refin|midstream|integrated", n) and not re.search(r"miners?|mining", n):
        return ((region or "미국") + " 원유·가스 " + ("탐사·생산" if re.search(r"exploration|production|e&p", n) else "정유·중류" if re.search(r"refin|midstream", n) else "") + " 주식").replace("  ", " ").strip() + sfx
    comm = _k_first(_K_COMM, n)
    if comm == "우라늄" and not re.search(r"physical|trust|futures", n):
        comm = ""
    broad = bool(re.search(r"commodit|roll yield", n)) or cat.startswith("commodit")
    if cat.startswith("equity") or re.search(r"equipment|services|exploration|explorers?|production|producers", n):
        comm, broad = ("", False) if not re.search(r"miners?|mining|explor", n) else (comm, broad)
    if comm or broad:
        if re.search(r"miners?|mining|explor|equity|equities|stocks|companies|royalt", n):
            lab = {"금": "금광", "은": "은광", "구리": "구리광산", "우라늄": "우라늄", "백금": "백금족 광산", "팔라듐": "백금족 광산", "귀금속": "귀금속 광산"}.get(comm, "광산")
            return ((region + " " if region else "글로벌 ") + lab + " 주식" + sfx).strip()
        if not comm:
            base = {"commodities agriculture": "농산물", "commodities energy": "에너지 원자재", "commodities precious metals": "귀금속", "commodities industrial metals": "산업금속"}.get(cat, "원자재 종합")
        else:
            base = comm
        metals = [m for m in _k_all(_K_COMM, n, 3) if m in ("금", "은", "백금", "팔라듐")]
        if len(metals) >= 2:
            base = "·".join(metals)
        physical = comm in ("금", "은", "백금", "팔라듐", "귀금속") and re.search(r"physical|bullion|trust|vault|minishares|\b(?:gold|silver|platinum|palladium) shares\b|metal shares", n) and not re.search(r"future|strategy|income|premium", n)
        if comm == "우라늄" and "physical" in n:
            physical = True
        return (base + ("(실물)" if physical else "(선물)") + sfx).strip()

    # 5) 멀티에셋·대안·통화
    if re.search(r"multi[- ]?asset|allocation|balanced|60/40|target (?:date|risk)|\bmoderate\b|\baggressive\b|\bconservative\b|stacked", n) or cat.startswith("allocation") or cat in ("global allocation", "tactical allocation", "multi-asset"):
        return (((region + " ") if region else "") + ("멀티에셋" if re.search(r"multi|stacked", n) else "자산배분") + _k_suffix(n, summ, [x for x in strat if x != "스택드 전략"])).strip()
    if re.search(r"merger|arbitrage|event[- ]driven|hedge (?:fund )?(?:replication|multi)|multi[- ]strategy|absolute return", n):
        return ("M&A 차익거래" if re.search(r"merger|arbitrage", n) else "이벤트 드리븐" if "event" in n else "절대수익" if "absolute" in n else "멀티전략 헤지펀드") + (" 액티브" if re.search(r"\bactive\b", n) else "")
    if re.search(r"managed futures|long[/ -]short|market neutral|trend|global macro|\bmacro\b", n) or cat in ("managed futures", "long-short equity", "market neutral", "multistrategy", "systematic trend"):
        lab = "글로벌 매크로" if re.search(r"macro", n) else ("매니지드 퓨처스" if re.search(r"managed futures|trend", n) or cat in ("managed futures", "systematic trend") else ("시장중립" if "neutral" in n else "롱숏"))
        return (lab + _k_suffix(n, summ, [x for x in strat if x not in ("매니지드 퓨처스", "롱숏", "전술적 운용")])).strip()
    if (re.search(r"currencyshares|dollar index|\bcurrency\b", n) and not re.search(r"currency[- ]hedged|hedged|equity|msci|stock", n)) or cat in ("currency", "multicurrency"):
        return "통화 (" + (_k_first([(r"yen|japan", "엔화"), (r"euro", "유로"), (r"dollar|usd", "달러"), (r"yuan|china", "위안"), (r"pound|sterling", "파운드")], n) or "외환") + ")"

    # 6) 주식
    sector = _k_all(_K_SECTOR, n, 1)
    cap = _k_first(_K_CAP, n)
    style = _k_first(_K_STYLE, n)
    if re.search(r"growth (?:&|and) income", n):
        style = ""
    if not region and not exchina:
        region = _k_first(_K_REGION, summ[:500])
        rtxt = region
    if not (sector or cap or style or region):
        hit = _K_CATEGORY.get(cat)
        if not hit and strat:
            tok = [w for w in re.findall(r"\b[A-Z]{2,5}\b", name or "") if w not in ("ETF", "USD", "ETN", "ESG", "REIT", "NYSE", "FUND", "LLC", "PLUS", "ARCA")]
            return ((tok[-1] + " " if tok else "") + (("미국 " if "버퍼 전략" in strat else "") + "주식 " if not tok else "") + " ".join(strat) + (" 액티브" if sfx.endswith("액티브") else "")).strip()
        if not hit:
            return ""
        reg, body, kind = hit
        txt = " ".join(x for x in (reg, body) if x)
        txt = (txt + " 옵션 인컴").strip() if kind == "옵션 인컴" else (txt if re.search(r"주$|채$|원자재|종합|가상|통화|배분|멀티|롱숏|중립|퓨처스|변동성|우선주|지방채|국채|대출", txt) else txt + " 주식")
        return txt.strip() + sfx
    reg = rtxt
    if gx and not reg and sector and not cap and not style:
        reg = "글로벌"                                     # Global X의 테마형은 보통 글로벌 대상
    if not reg and not exchina and _K_CATEGORY.get(cat) and _K_CATEGORY[cat][0]:
        reg = _K_CATEGORY[cat][0]
    sec = sector[0] if sector else ""
    if cap and style in ("배당", "가치", "성장", "우량", "모멘텀"):
        tail = f"{cap} {style}주"
    elif cap and style:
        tail = f"{cap}주 {style}"
    elif cap == "전체 시장":
        tail = "전체 시장 주식"
    elif cap:
        tail = f"{cap}주"
    elif style in ("배당", "가치", "성장", "우량", "모멘텀"):
        tail = f"{style}주"
    elif style:
        tail = f"{style} 주식"
    else:
        tail = "주식"
    return " ".join(x for x in (reg, sec, tail) if x) + sfx



# 모닝스타 분류(야후 categoryName)를 한글로: 이름에 단서가 없을 때 쓴다. 위에서부터 먼저 맞는 것
_K_MSTAR = [
    (r"^(?:large|mid-cap|small|mid|large-cap)\b.*\b(?:blend|value|growth)", None),   # 아래에서 따로 처리
    (r"derivative income|options? trading", "미국 주식 옵션 인컴"),
    (r"defined outcome|equity hedged|equity-hedged|hedged equity|volatility hedged", "미국 주식 버퍼·헤지 전략"),
    (r"long-short equity|long/short", "주식 롱숏"), (r"market neutral", "시장중립"), (r"event[- ]driven", "이벤트 드리븐"), (r"multistrategy|multi-strategy", "멀티전략"),
    (r"systematic trend|managed futures", "매니지드 퓨처스"), (r"macro trading|global macro", "글로벌 매크로"), (r"trading--inverse|trading--leveraged", "레버리지·인버스"),
    (r"trading--volatility|^volatility", "변동성"), (r"digital assets|crypto", "가상자산"),
    (r"target[- ]date|retirement income", "타깃데이트(생애주기) 자산배분"), (r"allocation--(\d+%)", "자산배분"), (r"global allocation|world allocation|tactical allocation|moderate allocation|conservative allocation|aggressive allocation|flexible allocation", "자산배분"),
    (r"^allocation|multi-?asset|multialternative|alternative", "멀티에셋·대안"),
    (r"commodities? broad|commodit.*basket", "원자재 종합"), (r"commodities? agriculture", "농산물"), (r"commodities? energy", "에너지 원자재"),
    (r"commodities? precious|gold|silver", "귀금속"), (r"commodities? industrial|base metals", "산업금속"), (r"commodit", "원자재"),
    (r"currency|foreign exchange|fx\b", "통화"),
    (r"money market|prime money|government money", "단기 머니마켓"), (r"ultrashort bond|ultra-short bond", "초단기채"),
    (r"inflation[- ]protect|tips", "미국 물가연동채"), (r"muni", "미국 지방채"), (r"preferred", "미국 우선주"), (r"convertible", "전환사채"),
    (r"bank loan|floating rate", "선순위 대출·변동금리채"), (r"high yield|high-yield", "하이일드채"), (r"emerging[- ]markets? bond|emerging markets local", "신흥국 채권"),
    (r"corporate bond|credit", "회사채"), (r"long government|long-term government", "미국 장기 국채"), (r"intermediate government", "미국 중기 국채"), (r"short government", "미국 단기 국채"),
    (r"long[- ]term bond|long bond", "장기채"), (r"intermediate core|core-plus|core plus|intermediate-term bond|total bond", "미국 종합채권"), (r"short-term bond|short bond", "단기채"),
    (r"multisector|nontraditional|world bond|global bond|international bond|target maturity|government", "멀티섹터·글로벌 채권"), (r"\bbond\b|fixed income", "채권"),
    (r"foreign large|foreign small|foreign/small|international|developed markets|europe|japan|pacific|asia|china|india|latin|diversified emerging|emerging markets|miscellaneous region|world (?:large|small)|global", "REGION"),
    (r"technology|communications", "기술·통신 주식"), (r"health", "헬스케어 주식"), (r"financial", "금융 주식"), (r"real estate", "부동산 주식"), (r"utilit", "유틸리티 주식"),
    (r"energy|natural resources|infrastructure", "에너지·자원 주식"), (r"precious metals|materials|basic materials", "소재·귀금속 주식"), (r"industrial", "산업재 주식"),
    (r"consumer cyclical|consumer defensive|consumer", "소비재 주식"), (r"miscellaneous sector|equity", "주식"),
]
_K_MSTAR_REGION = [(r"europe", "유럽"), (r"japan", "일본"), (r"china|greater china", "중국"), (r"india", "인도"), (r"latin", "중남미"), (r"pacific|asia", "아시아·태평양"),
                   (r"diversified emerging|emerging markets", "신흥국"), (r"foreign|international|developed markets|miscellaneous region", "선진국(미국 제외)"), (r"world|global", "글로벌")]
_K_SIZE = {"large": "대형", "mid": "중형", "small": "소형"}
_K_STY = {"blend": "블렌드", "value": "가치", "growth": "성장"}
_K_YSECTOR = {"technology": "기술", "healthcare": "헬스케어", "financial_services": "금융", "financials": "금융", "energy": "에너지", "utilities": "유틸리티", "industrials": "산업재",
              "realestate": "부동산", "real_estate": "부동산", "consumer_cyclical": "경기소비재", "consumer_defensive": "필수소비재", "basic_materials": "소재",
              "communication_services": "통신·미디어"}


def _k_from_mstar(category):
    c = re.sub(r"\s+", " ", (category or "")).strip().lower()
    if not c:
        return ""
    m = re.match(r"^(large|mid|small)(?:-cap)?\b.*?\b(blend|value|growth)", c)
    if m and "equity" not in c.split("--")[0]:
        return "미국 " + _K_SIZE[m.group(1)] + ("주" if m.group(2) == "blend" else " " + _K_STY[m.group(2)] + "주")
    for pat, lab in _K_MSTAR:
        if lab is None:
            continue
        if re.search(pat, c):
            if lab == "REGION":
                reg = _k_first(_K_MSTAR_REGION, c)
                kind = "주식" if "bond" not in c else "채권"
                small = "중소형 " if re.search(r"small|mid", c) else ""
                return ((reg + " " if reg else "") + small + kind).strip()
            return lab
    return ""


def _k_from_holdings(h):
    """야후 구성종목 정보로: 업종 비중이 한쪽으로 쏠렸으면 그 업종, 아니면 상위 보유 종목"""
    try:
        sw = {}
        for d in (h.get("sectorWeightings") or []):
            for k, v in d.items():
                sw[k] = float(v)
        if sw:
            k, v = max(sw.items(), key=lambda kv: kv[1])
            if v >= 0.35 and k in _K_YSECTOR:
                return _K_YSECTOR[k] + " 업종 중심 주식"
        tops = [x.get("symbol") for x in (h.get("holdings") or []) if x.get("symbol")][:3]
        stock = float(h.get("stockPosition") or 0)
        bond = float(h.get("bondPosition") or 0)
        if bond >= 0.6:
            return "채권" + (f" (상위 {'·'.join(tops)})" if tops else "")
        if stock >= 0.5 and tops:
            return f"분산 주식 (상위 {'·'.join(tops)})"
        if stock >= 0.5:
            return "분산 주식"
    except Exception:
        pass
    return ""



_UNDER_UNSURE = []      # 단서가 약해 마지막 대체 규칙으로 채운 종목 (실행 기록에 남겨 규칙 보강에 쓴다)
_UNDER_RETRY = set()    # 야후 조회에 실패해 종목명만으로 임시 표기한 종목 (다음 실행 때 다시 조회)


def us_under_any(t, name, category=None, summary=None, holdings=None):
    """빈칸이 나오지 않도록 단계별로 채운다: ①종목명·분류·설명문 규칙 ②모닝스타 분류 번역 ③구성종목(업종 쏠림·상위 보유) ④설명문 앞부분 ⑤자산 종류"""
    r = us_under_ko(name, category, summary, holdings)
    if r:
        return r
    sfx = " 액티브" if re.search(r"\bactive\b|actively", (name or "").lower()) else ""
    r = _k_from_mstar(category)
    if r:
        return r + sfx
    r = _k_from_holdings(holdings or {})
    if r:
        _UNDER_UNSURE.append(f"{t}({(name or '')[:30]}) -> {r}")
        return r + sfx
    if summary:
        head = " ".join(re.split(r"(?<=[.!?])\s+", summary.strip())[:2])[:400]
        r = us_under_ko(head, category, "", holdings)
        if r:
            _UNDER_UNSURE.append(f"{t}({(name or '')[:30]}) -> {r}")
            return r + sfx
    ac = us_asset_class(category, holdings) or ""
    if not ac:
        for pat, lab in _NAME_RULES:
            if re.search(pat, (name or "").lower()):
                ac = lab
                break
    lab = {"Equity": "주식", "Bond": "채권", "Commodity": "원자재", "Crypto": "가상자산", "Option Income": "옵션 인컴", "Volatility": "변동성", "Preferred": "우선주"}.get(ac)
    nm = (name or "").lower()
    if not lab and re.search(r"income|dividend|yield", nm):
        lab = "인컴형 혼합 운용"
    if not lab and re.search(r"alternative|absolute return|hedge|multi|dynamic|tactical|strategy|alpha|target range", nm):
        lab = "액티브 멀티전략"
    r = (lab or "주식") + sfx
    _UNDER_UNSURE.append(f"{t}({(name or '')[:30]}) -> {r}  [최후 표기]")
    return r


def us_under_text(summary, category=None, holdings=None, name=None):
    """'야후 분류 (자산 종류)' 형식의 일관된 표기. 예: Technology (Equity), Long Government (Bond). 분류가 없으면 빈 문자열.
    설명에 actively managed가 있으면 ', Active'를 덧붙인다"""
    cat = re.sub(r"\s+", " ", category or "").strip()
    if not cat:                                              # 야후가 분류를 안 준 종목: 종목명에서 자산 종류만 표기 (단서가 없으면 빈 값)
        return us_name_class(name) or us_summary_class(summary)
    active = bool(re.search(r"\bactively[- ]managed\b|\bactive(?:ly)? (?:ETF|management)\b", summary or "", re.I))
    cls = us_asset_class(cat, holdings)
    parts = [x for x in (cls, "Active" if active else "") if x]
    return f"{cat} ({', '.join(parts)})" if parts else cat


# ---------------------------------------------------------------------
# 기초자산 표기: ①사전(under_dict.csv: 사람이 쓴 설명) ②사전의 비슷한 종목 이름을 본떠 만들기 ③규칙으로 생성 + 사전 문체로 보정
# 그리고 이미 있는 종목의 변경(이름·야후 분류 변경)을 감지해 다시 만든다
# ---------------------------------------------------------------------
_HERE = os.path.dirname(os.path.abspath(__file__))
_UD = {}            # {티커: (종목명, 설명)}
_UD_NN = None       # 비슷한 이름 찾기용 색인
_UD_MODEL = {}      # 액티브 여부 판별 가중치
_UD_LOADED = False
_MONTHS = ("jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec")
_MRE = re.compile(r"\b(?:january|february|march|april|may|june|july|august|september|october|november|december|jan|feb|mar|apr|jun|jul|aug|sept|sep|oct|nov|dec)\b", re.I)


def us_under_load():
    global _UD, _UD_NN, _UD_MODEL, _UD_LOADED
    if _UD_LOADED:
        return
    _UD_LOADED = True
    try:
        with open(os.path.join(_HERE, "under_dict.csv"), encoding="utf-8-sig", newline="") as f:
            for r in csv.DictReader(f):
                t = (r.get("ticker") or "").strip().upper()
                d = re.sub(r"\s+", " ", r.get("desc") or "").strip()
                if t and d:
                    _UD[t] = ((r.get("name") or "").strip(), d)
    except Exception as ex:
        log(f"[미국] 기초자산 사전(under_dict.csv)을 읽지 못했습니다: {type(ex).__name__}: {ex}")
    try:
        with open(os.path.join(_HERE, "under_model.json"), encoding="utf-8") as f:
            _UD_MODEL = json.load(f)
    except Exception:
        _UD_MODEL = {}
    rows = [(t, n, d) for t, (n, d) in _UD.items() if n]
    _UD_NN = {"rows": rows, "norm": [_u_norm(n) for _, n, _ in rows], "inv": collections.defaultdict(list)}
    for i, (_, n, _) in enumerate(rows):
        for tk in _u_toks(n):
            _UD_NN["inv"][tk].append(i)
    log(f"[미국] 기초자산 사전 {len(_UD)}개 불러옴 (이름 있는 {len(rows)}개는 유사종목 찾기에 사용)")


def _u_norm(name):
    n = _MRE.sub("#", (name or "").lower())
    n = re.sub(r"\d+", "#", n)
    n = re.sub(r"[^a-z# &+]", " ", n)
    return re.sub(r"\s+", " ", n).strip()


def _u_toks(name):
    return set(_u_norm(name).split()) - {"#", "etf", "fund", "the", "trust", "and", "of", "&"}


def _u_months(name):
    out = []
    for i, m in enumerate(_MONTHS, 1):
        if re.search(r"\b" + m + r"[a-z]*\b", (name or "").lower()) and i not in out:
            out.append(i)
    return out


def us_same_family(a, b):
    """이름의 월·연도·숫자만 다르면 같은 종목군으로 본다 (버퍼 ETF의 월별 시리즈 등)"""
    if difflib.SequenceMatcher(None, _u_norm(a), _u_norm(b)).ratio() >= 0.75:
        return True
    ta, tb = _u_toks(a), _u_toks(b)             # 한쪽 이름이 다른 쪽에 통째로 들어 있으면(표기 길이만 다른 경우) 같은 종목
    small, big = (ta, tb) if len(ta) <= len(tb) else (tb, ta)
    return len(small) >= 2 and small <= big


def us_nn_desc(name, exclude=None, th=0.88):
    """사전에서 이름이 가장 비슷한 종목의 설명을 가져와 월·연도만 새 이름에 맞춘다. 비슷한 종목이 없으면 None"""
    us_under_load()
    if not _UD_NN or not name:
        return None
    tk = _u_toks(name)
    if not tk:
        return None
    cnt = collections.Counter()
    for x in tk:
        lst = _UD_NN["inv"].get(x, ())
        if len(lst) > 600:
            continue
        for i in lst:
            cnt[i] += 1
    nn = _u_norm(name)
    best_i, best_r = None, 0.0
    for i, _ in cnt.most_common(75):
        if exclude and _UD_NN["rows"][i][0] == exclude:
            continue
        r = difflib.SequenceMatcher(None, nn, _UD_NN["norm"][i]).ratio()
        if r > best_r:
            best_i, best_r = i, r
    if best_i is None or best_r < th:
        return None
    _, src_name, desc = _UD_NN["rows"][best_i]
    m_new = _u_months(name)
    if m_new and re.search(r"\d{1,2}(?:[·,/]\d{1,2})*월", desc):
        desc = re.sub(r"\d{1,2}(?:[·,/]\d{1,2})*월", "·".join(str(x) for x in m_new) + "월", desc, count=1)
    y_new, y_old = re.findall(r"\b(20[2-4]\d)\b", name), re.findall(r"\b(20[2-4]\d)\b", src_name)
    if y_new and y_old and y_new != y_old:
        for a, b in zip(y_old, y_new):
            desc = desc.replace(a, b)
    return desc


def us_is_active(name):
    m = _UD_MODEL or {}
    if not m.get("w"):
        return bool(re.search(r"\bactive\b", (name or "").lower()))
    t = re.findall(r"[a-z0-9&+]+", re.sub(r"\s+", " ", (name or "").lower()))
    f = set(t) | {a + " " + b for a, b in zip(t, t[1:])}
    z = m.get("bias", 0) + sum(m["w"].get(k, 0) for k in f)
    return 1 / (1 + math.exp(-max(-30, min(30, z)))) >= m.get("th", 0.5)


_U_SUB = [(r"\(만기 (\d{4})년\)", r"(\1만기)"), (r"만기 (\d{4})년", r"(\1만기)"), (r"버퍼 전략 \(([\d·]+)월 만기\)", r"버퍼(\1월)"),
          (r"선진국\(미국 제외\)", "해외"), (r"신흥국", "신흥시장"), (r"미국 부동산 주식", "미국 리츠"), (r"부동산 주식", "리츠"), (r"비트코인", "Bitcoin"), (r"이더리움", "Ether"),
          (r"나스닥100", "Nasdaq100"), (r"러셀2000\(미국 소형주\)", "Russell2000"), (r"(.+?) 주식 환헤지", r"환헷지 \1 주식"), (r"환헤지", "환헷지")]


def us_style(txt, name):
    """규칙으로 만든 문구를 사전의 문체(어휘·액티브 표기)에 가깝게 다듬는다"""
    for a, b in _U_SUB:
        txt = re.sub(a, b, txt or "")
    if txt and "액티브" not in txt and "레버리지" not in txt and "인버스" not in txt and us_is_active(name):
        txt += " 액티브"
    return txt.strip()


def us_under_make(t, name, cat=None, summ=None, hold=None):
    """사전에 없는 종목의 설명: 비슷한 종목 이름이 사전에 있으면 그것을 본뜨고, 아니면 규칙 생성 + 문체 보정"""
    nn = us_nn_desc(name, exclude=t)
    if nn:
        return nn, "유사"
    return us_style(us_under_any(t, name, cat, summ, hold or {}), name), "규칙"


def us_yahoo_profile(t, crumb):
    r = ys_get(f"https://query1.finance.yahoo.com/v10/finance/quoteSummary/{t}",
               params={"modules": "summaryProfile,fundProfile,assetProfile,topHoldings", "crumb": crumb})
    if r.status_code != 200:
        return None
    res = r.json()["quoteSummary"]["result"][0]
    summ = (res.get("summaryProfile") or {}).get("longBusinessSummary") or (res.get("assetProfile") or {}).get("longBusinessSummary")
    return {"cat": (res.get("fundProfile") or {}).get("categoryName") or "", "summ": summ, "hold": res.get("topHoldings") or {}}


RECHECK_DAYS = 30     # 이름이 같아도 이 기간마다 야후 분류를 다시 확인해 바뀌었는지 본다


def us_get_under(tickers, old_under, names=None, retry=(), chk=None, fetch=None, today=None):
    """{티커: 기초자산 설명}, {티커: 점검 기록}. 사전 > 유사종목 > 규칙 순. 변경(이름·야후 분류)이 감지된 종목은 다시 만든다.
    chk[티커] = {n: 마지막으로 본 이름, c: 마지막으로 본 야후 분류, d: 분류 확인일, x: 1이면 사전 대신 재생성 값 사용, dd: 그때의 사전 설명}"""
    us_under_load()
    names = names or {}
    today = today or dt.datetime.now(KST).date()
    chk = {t: dict(v) for t, v in (chk or {}).items() if t in set(tickers)}
    out = {t: v for t, v in (old_under or {}).items() if t in set(tickers)}
    retry = set(retry or ())
    _UNDER_UNSURE.clear(); _UNDER_RETRY.clear()
    src = collections.Counter()
    changed_log = []
    need_y = {}                                   # 야후 조회가 필요한 종목 -> 이유

    for t in tickers:
        nm = names.get(t) or ""
        c = chk.setdefault(t, {})
        d_name, d_desc = _UD.get(t, ("", ""))
        age = (today - dt.date.fromisoformat(c["d"])).days if c.get("d") else None
        due = (c.get("c") is None) or age is None or age >= RECHECK_DAYS
        if d_desc:
            if c.get("x") and c.get("dd") != d_desc:      # 사전 설명이 새로 고쳐졌으면 그쪽을 따른다
                c.pop("x", None); c.pop("dd", None); c["n"] = nm
            name_changed = bool(nm) and ((d_name and not us_same_family(d_name, nm) and c.get("n") != nm) or (c.get("n") and not us_same_family(c["n"], nm)))
            if name_changed or c.get("x"):
                need_y[t] = "변경(이름)" if name_changed else "변경유지"
            else:
                out[t] = d_desc; src["사전"] += 1
                if due:
                    need_y[t] = "분류확인"
        else:
            if t in out and out[t] and t not in retry and not (c.get("n") and nm and not us_same_family(c["n"], nm)):
                src["기존"] += 1
                if due:
                    need_y[t] = "분류확인"
            else:
                nn = us_nn_desc(nm, exclude=t)
                if nn:
                    out[t] = nn; src["유사"] += 1
                    if due:
                        need_y[t] = "분류확인"
                else:
                    need_y[t] = "신규"
        if nm and t not in need_y:
            c["n"] = nm

    if need_y:
        crumb = us_get_crumb() if fetch is None else "x"
        fetch = fetch or (lambda t: us_yahoo_profile(t, crumb))
        samples = []

        def one(t):
            try:
                return t, fetch(t)
            except Exception:
                return t, None

        with ThreadPoolExecutor(WORKERS) as ex:
            results = list(ex.map(one, list(need_y))) if crumb else [(t, None) for t in need_y]
        for t, prof in results:
            why = need_y[t]; nm = names.get(t) or ""; c = chk[t]
            d_desc = _UD.get(t, ("", ""))[1]
            if prof is None:                                       # 야후 조회 실패: 이름만으로라도 채우고 다음 실행 때 다시 조회
                _UNDER_RETRY.add(t)
                if why in ("신규",) or not out.get(t):
                    out[t], how = (d_desc, "사전") if d_desc and not why.startswith("변경") else us_under_make(t, nm)
                    src[how + "(임시)"] += 1
                continue
            cat = prof["cat"]
            cat_changed = bool(c.get("c")) and bool(cat) and cat != c["c"]
            if why in ("분류확인",) and not cat_changed:
                c["c"] = cat or c.get("c") or ""; c["d"] = str(today)
                if nm:
                    c["n"] = nm
                continue
            if why == "분류확인" and cat_changed:
                why = "변경(분류)"
            if why == "신규":
                out[t], how = us_under_make(t, nm, cat, prof["summ"], prof["hold"])
                src[how] += 1
            else:                                                  # 이름 또는 야후 분류가 바뀐 종목: 사전 설명이 낡았을 수 있어 새로 만든다
                new, how = us_under_make(t, nm, cat, prof["summ"], prof["hold"]) if why != "변경유지" else (out.get(t) or us_under_make(t, nm, cat, prof["summ"], prof["hold"])[0], "유지")
                if d_desc and new != d_desc and why != "변경유지":
                    changed_log.append(f"{t}({nm[:28]}): 사전 '{d_desc}' -> '{new}' [{why}]")
                    c["x"] = 1; c["dd"] = d_desc
                    out[t] = new; src["변경감지"] += 1
                elif d_desc and why == "변경유지":
                    out[t] = new
                elif not d_desc:
                    out[t] = new
                    changed_log.append(f"{t}({nm[:28]}): '{old_under.get(t) if old_under else ''}' -> '{new}' [{why}]")
                else:
                    out[t] = d_desc
            c["c"] = cat or c.get("c") or ""; c["d"] = str(today)
            if nm:
                c["n"] = nm
            if len(samples) < 10 and why == "신규":
                samples.append(f"  {t}: 분류={cat!r} -> {out[t]!r}")
        for line in samples:
            log(line)
    log("[미국] 기초자산 출처: " + ", ".join(f"{k} {v}" for k, v in src.most_common()))
    if changed_log:
        log(f"[미국] 기초자산: 이름·분류 변경이 감지되어 다시 만든 {len(changed_log)}개 (사전 확인 후보):")
        for line in changed_log[:40]:
            log("  " + line)
    if _UNDER_RETRY:
        log(f"[미국] 기초자산: 야후 조회 실패 {len(_UNDER_RETRY)}개 (다음 실행 때 재조회)")
    if _UNDER_UNSURE:
        log(f"[미국] 기초자산: 단서가 약해 대체 규칙으로 채운 {len(_UNDER_UNSURE)}개 (규칙·사전 보강 후보):")
        for line in _UNDER_UNSURE[:40]:
            log("  " + line)
    return out, chk


def us_collect_tickers(by_date, intraday):
    s = set()
    entries = list((by_date or {}).values()) + ([intraday] if intraday else [])
    for e in entries:
        for fl in (e.get("floors") or {}).values():
            for basis in ("pr", "tr"):
                b = fl.get(basis) if isinstance(fl, dict) else None
                if b:
                    for side in ("top", "worst"):
                        s.update(r["ticker"] for r in b.get(side, []))
    return s


def us_pick(df_sorted, n, floor):
    """순위 위에서부터 시총을 확인하며 floor(달러) 이상인 종목 n개를 고른다. floor=0이면 시총을 못 구한 종목도 포함"""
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
                if floor > 0:
                    continue
            if floor == 0 or cap >= floor:
                r = row.copy()
                r["시총"] = cap
                picked.append(r)
                if len(picked) >= n:
                    break
    return picked, unknown


def div_sum(series, bdate, D):
    """기준일 다음 날부터 비교일까지(배당락일 기준) 지급된 주당 분배금 합계. series: {배당락일(date): 금액}"""
    if series is None or len(series) == 0:
        return 0.0
    b, e = pd.Timestamp(bdate).date(), pd.Timestamp(D).date()
    return float(sum(v for d, v in series.items() if b < d <= e))


def us_rows(picked, divs=None, bdate=None, D=None):
    """divs를 주면 각 종목의 기간 중 분배금도 함께 저장"""
    out = []
    for i, r in enumerate(picked):
        row = {"rank": i + 1, "ticker": r["티커"], "name": r["종목명"],
               "ret": round(float(r["수익률"]), 2),
               "base": round(float(r["기준종가"]), 2), "last": round(float(r["종가"]), 2),
               "cap": (float(r["시총"]) if r["시총"] is not None else None)}
        if divs is not None:
            row["div"] = round(div_sum(divs.get(r["티커"]), bdate, D), 4)
        out.append(row)
    return out


def us_entry(closes, adjs, D, tdates, names, divs):
    floors = {k: {} for k in CAP_FLOORS}
    unk, n_new, n_final, bdate = {k: 0 for k in CAP_FLOORS}, 0, 0, None
    for key, px in (("tr", adjs), ("pr", closes)):
        res = returns_on(px, closes, D, tdates)
        if res is None:
            return None
        df, bdate, n_new = res
        df["종목명"] = df["티커"].map(names)
        n_final = max(n_final, len(df))
        up, dn = df.sort_values("수익률", ascending=False), df.sort_values("수익률", ascending=True)
        for fk, fv in CAP_FLOORS.items():                    # 한 번 조회한 시총은 재사용되므로 선택지가 늘어도 부담이 작다
            top, u1 = us_pick(up, TOP_N, fv)
            worst, u2 = us_pick(dn, TOP_N, fv)
            dv = divs                                              # TR·PR 두 표 모두 기간 중 분배금 표시
            floors[fk][key] = {"top": us_rows(top, dv, bdate, D), "worst": us_rows(worst, dv, bdate, D)}
            unk[fk] += u1 + u2
    for fk in floors:
        floors[fk]["n_cap_unknown"] = unk[fk]
    return {"base_date": str(bdate), "n_new": n_new, "n_final": n_final, "floors": floors}


def us_probe_last_bar():
    """SPY 일봉 1개만 받아서 야후에 반영된 가장 최근 일봉 날짜를 본다 (가벼운 확인용). 실패하면 None"""
    try:
        sym, sr, a, code, dv = us_fetch_chart("SPY")
        if sr is None:
            return None
        sr = sr.dropna()
        return sr.index[-1] if len(sr) else None
    except Exception:
        return None


def us_gate(old, mode):
    """무거운 미국 계산을 지금 돌려야 하는지 가볍게 확인한다.
    session: 오늘 미국 정규장이 열린 날일 때만 (휴장일이면 건너뜀)
    close  : 마감 후 새 종가가 반영됐거나, 최신 종가가 아직 '잠정'일 때만 (이미 완전하면 건너뜀)"""
    now_et = us_now()
    last = us_probe_last_bar()
    if mode == "session":
        if last is None or now_et is None:
            return True                                      # 확인 못 하면 안전하게 계산
        ok = last == now_et.date()
        if not ok:
            log(f"[미국] 오늘({now_et.date()})은 일봉이 없어 휴장일로 보고 건너뜁니다 (최근 일봉 {last})")
        return ok
    if not old or old.get("stale") or not old.get("dates"):
        return True
    latest = old["dates"][0]
    if (old.get("by_date", {}).get(latest) or {}).get("provisional"):
        if now_et is not None:                               # 잠정 재시도는 그 종가의 마감(뉴욕 16:00) 후 24시간까지만
            close_et = dt.datetime.combine(dt.date.fromisoformat(latest), dt.time(16, 0), tzinfo=now_et.tzinfo)
            if now_et - close_et > dt.timedelta(hours=US_PROVISIONAL_RETRY_HOURS):
                log(f"[미국] 최신 종가({latest})가 잠정이지만 마감 후 {US_PROVISIONAL_RETRY_HOURS}시간이 지나 재시도하지 않습니다. 다음 개장일 실행에서 다시 받습니다")
                return False
        log(f"[미국] 최신 종가({latest})가 아직 잠정이라 다시 계산합니다")
        return True
    if last is None:
        return True
    final_today = not (now_et is not None and last == now_et.date() and now_et.time() < US_READY)
    new_close = str(last) > latest and final_today
    if not new_close:
        log(f"[미국] 이미 최신이고 완전합니다 (저장 {latest}, 야후 최근 일봉 {last}). 건너뜁니다")
    return new_close


def build_us(old, args):
    mode = getattr(args, "us_gate", "none")
    if mode != "none" and not us_gate(old, mode):
        return None                                         # 갱신할 필요 없음: 기존 데이터를 그대로 둔다
    us_preflight()

    log("[미국] ETF 목록을 받는 중...")
    etfs = us_get_etf_list()
    n_all = len(etfs)
    is_multi = etfs["종목명"].str.contains(US_EXCLUDE_PATTERN, regex=True) | etfs["티커"].isin(US_EXCLUDE_TICKERS)
    etfs = etfs[~is_multi].reset_index(drop=True)
    n_ex = n_all - len(etfs)
    names = dict(zip(etfs["티커"], etfs["종목명"]))
    log(f"[미국] ETF {n_all}개 중 레버리지/인버스 {n_ex}개 제외 -> {len(etfs)}개")

    log("[미국] 가격을 받는 중... (5분 안팎 걸릴 수 있습니다)")
    _SPLIT_FIXED.clear(); _SPLIT_GUESS.clear()
    _DIAG.update({"dup": 0, "null_last": 0, "last": {}})
    closes, adjs, divs = us_download(list(etfs["티커"]))
    if closes.empty or closes.shape[1] < len(etfs) * US_MIN_DOWNLOAD_RATIO:
        got = 0 if closes.empty else closes.shape[1]
        raise RuntimeError(f"가격을 받은 종목이 부족합니다 ({got}/{len(etfs)}개). 야후 제한 가능성")

    # 장중에 실행했다면 아직 끝나지 않은 오늘 일봉은 따로 떼어 '장중' 항목으로만 쓴다
    partial_ts = None
    now_et = us_now()
    if now_et is not None and now_et.weekday() < 5 and now_et.time() < US_READY \
            and len(closes.index) and closes.index[-1].date() == now_et.date():
        partial_ts = closes.index[-1]
        full_c, full_a = closes, adjs
        closes, adjs = closes.iloc[:-1], adjs.iloc[:-1]
        log(f"[미국] 장중 실행: {partial_ts.date()} 일봉은 확정 종가가 아니라서 '장중' 항목으로만 사용합니다")

    tdates = trading_dates(closes, tail_ratio=US_TAIL_RATIO)
    if len(tdates) < 5:
        raise RuntimeError("거래일 데이터가 부족합니다")
    cov = coverage(closes)
    debug = {"now_et": now_et.isoformat(timespec="minutes") if now_et is not None else None,
             "cover": [[str(d.date()), cov[d][0], cov[d][1]] for d in closes.index[-4:]],
             "fetch": {"dup": _DIAG["dup"], "null_last": _DIAG["null_last"], "last": dict(sorted(_DIAG["last"].items())[-5:])}}
    log("[미국] 최근 일봉 확보 현황: " + ", ".join(f"{d.date()} {cov[d][0]}/{cov[d][1]}" for d in closes.index[-4:]))

    out = {}
    log("[미국] 비교 시점별 상위/하위 10 계산 중 (시가총액 하한 3가지 선택지)...")
    for D in tdates[-NUM_DATES:]:
        e = us_entry(closes, adjs, D, tdates, names, divs)
        if e is None:
            continue
        if D == tdates[-1] and e["n_final"] < US_MIN_RET:
            raise RuntimeError(f"수익률을 계산할 수 있는 종목이 부족합니다 ({e['n_final']}개)")
        n_bar, n_all_t = cov[D]
        e["coverage"] = {"n": n_bar, "of": n_all_t}
        if n_bar < n_all_t * US_FULL_RATIO:
            e["provisional"] = True                       # 야후 반영이 덜 끝난 날짜: 화면에 '잠정'으로 표시
        out[str(D.date())] = e
    # 이미 완전하게(확정) 저장된 날짜를, 이번 실행의 덜 채워진 '잠정' 결과로 덮어쓰지 않는다 (야후 응답이 일시적으로 부실했을 때 보호)
    old_by = (old or {}).get("by_date") or {}
    for k in list(out):
        oe = old_by.get(k)
        if out[k].get("provisional") and oe and not oe.get("provisional") and not (old or {}).get("stale"):
            log(f"[미국] {k}: 이번 결과가 잠정({out[k].get('coverage')})이라 이전에 저장된 확정 값을 유지합니다")
            out[k] = oe
    if not out:
        raise RuntimeError("계산 가능한 비교 시점이 없습니다")
    dates = sorted(out, reverse=True)
    if _SPLIT_FIXED:
        log(f"[미국] 분할/병합 가격 보정 {len(_SPLIT_FIXED)}개: " + ", ".join(sorted(_SPLIT_FIXED)[:20]))
        if _SPLIT_GUESS:
            log(f"[미국] 그중 패턴 추정 보정 {len(_SPLIT_GUESS)}개: " + ", ".join(sorted(_SPLIT_GUESS)[:20]))
    log(f"[미국] 비교 가능 일자 {len(dates)}개, 최신 {dates[0]} (기준일 {out[dates[0]]['base_date']})")

    intraday = None
    if partial_ts is not None:
        e = us_entry(full_c, full_a, partial_ts, tdates + [partial_ts], names, divs)
        if e is not None:
            e["date"] = str(partial_ts.date())
            e["asof"] = dt.datetime.now(KST).isoformat(timespec="minutes")
            intraday = e

    try:                                                    # 기초자산 설명 (실패해도 순위 데이터에는 영향 없음)
        prev = (old or {}).get("under") if (old or {}).get("under_v") == UNDER_VERSION else {}   # 추출 규칙이 바뀌었으면 이전 결과는 버림
        okv = (old or {}).get("under_v") == UNDER_VERSION
        under, under_chk = us_get_under(sorted(us_collect_tickers(out, intraday)), prev, names, (old or {}).get("under_retry") if okv else (), (old or {}).get("under_chk") if okv else {})
    except Exception as ex:
        log(f"[미국] 기초자산 설명을 가져오지 못했습니다: {type(ex).__name__}: {ex}")
        traceback.print_exc()
        under = (old or {}).get("under") or {}
        under_chk = (old or {}).get("under_chk") or {}

    return {"dates": dates, "default": dates[0], "cap_default": DEFAULT_FLOOR, "n_listed": int(n_all), "n_leveraged": int(n_ex),
            "by_date": out, "intraday": intraday, "under": under, "under_chk": under_chk, "under_retry": sorted(_UNDER_RETRY), "under_v": UNDER_VERSION, "split_fixed": sorted(_SPLIT_FIXED), "split_guess": sorted(_SPLIT_GUESS), "debug": debug}


# =====================================================================
# 실행
# =====================================================================
BUILDERS = {"kr": build_kr, "us": build_us}


def load_old(path):
    try:
        with open(path, encoding="utf-8") as f:
            d = json.load(f)
    except Exception:
        return {}
    for m in ("kr", "us"):                 # 예전 형식(by_date 없음)은 버리고 새로 만든다
        if d.get(m) and "by_date" not in d[m]:
            d[m] = None
    return d


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--market", choices=["kr", "us", "all"], default="all")
    ap.add_argument("--out", default=DEFAULT_OUT)
    ap.add_argument("--cache-dir", default=DEFAULT_CACHE)
    ap.add_argument("--us-gate", choices=["none", "session", "close"], default="none",
                    help="미국: 실행 전에 필요한지 가볍게 확인 (session=개장일에만, close=새 종가/잠정일 때만)")
    args = ap.parse_args()

    old = load_old(args.out)
    data = {"kr": old.get("kr"), "us": old.get("us")}
    failed = False
    changed = False

    for m, fn in BUILDERS.items():
        if args.market not in (m, "all"):
            continue
        try:
            res = fn(data[m], args)
            if res is None:                      # 갱신할 필요 없음 (휴장 등): 기존 데이터를 그대로 둔다
                continue
            changed = True
            res["updated_at"] = dt.datetime.now(KST).isoformat(timespec="seconds")
            res["stale"] = False
            res["error"] = None
            data[m] = res
        except Exception as e:
            failed = True
            changed = True
            traceback.print_exc()
            msg = f"{type(e).__name__}: {e}"[:300]
            if data[m]:
                data[m]["stale"] = True            # 직전 데이터는 유지하고 오래됐다는 표시만 남김
                data[m]["error"] = msg
            else:
                data[m] = {"stale": True, "error": msg, "dates": [], "by_date": {}, "intraday": None}

    if not changed:                              # 아무것도 바뀌지 않았으면 파일을 건드리지 않는다 (불필요한 커밋 방지)
        log("변경 사항이 없어 data.json을 그대로 둡니다")
        sys.exit(0)
    data["generated_at"] = dt.datetime.now(KST).isoformat(timespec="seconds")
    os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
    log(f"저장: {args.out}")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
