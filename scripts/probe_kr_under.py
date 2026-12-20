"""국내 ETF 기초지수 수집 가능성 시험 (한 번만 돌리는 점검용). 결과는 probe/kr_under.txt 로 저장됩니다."""
import json, re, sys, os
import requests

UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131 Safari/537.36"}
CODES = {"069500": "KODEX 200", "360750": "TIGER 미국S&P500", "305720": "KODEX 2차전지산업",
         "114260": "KODEX 국고채3년", "132030": "KODEX 골드선물(H)", "261240": "KODEX 미국달러선물",
         "371460": "TIGER 차이나전기차SOLACTIVE", "448290": "TIGER 미국배당다우존스"}
out = []
def P(*a):
    s = " ".join(str(x) for x in a); print(s); out.append(s)

def strip(html):
    t = re.sub(r"<script.*?</script>|<style.*?</style>", " ", html, flags=re.S)
    t = re.sub(r"<[^>]+>", " ", t)
    return re.sub(r"\s+", " ", t)

def ctx(text, pat, w=120, maxn=3):
    res = []
    for m in re.finditer(pat, text):
        res.append(text[max(0, m.start() - 20): m.end() + w])
        if len(res) >= maxn: break
    return res

def get(url, **kw):
    try:
        r = requests.get(url, headers=UA, timeout=20, **kw)
        return r
    except Exception as e:
        P("  요청 실패:", type(e).__name__, str(e)[:120]); return None

P("=== 1) 네이버 금융 종목 페이지 (finance.naver.com/item/main.naver) ===")
for code, nm in list(CODES.items())[:5]:
    r = get("https://finance.naver.com/item/main.naver", params={"code": code})
    if r is None: continue
    r.encoding = "euc-kr"
    t = strip(r.text)
    P(f"[{code} {nm}] status={r.status_code} len={len(r.text)}")
    for pat in ("기초지수", "추적오차", "기초자산", "추종지수"):
        for c in ctx(t, pat):
            P(f"   ({pat}) ...{c}")

P("\n=== 2) 네이버 모바일 API (m.stock.naver.com/api/stock/{code}/integration) ===")
for code, nm in list(CODES.items())[:5]:
    r = get(f"https://m.stock.naver.com/api/stock/{code}/integration")
    if r is None: continue
    P(f"[{code} {nm}] status={r.status_code} len={len(r.text)}")
    try:
        j = r.json()
    except Exception:
        P("   JSON 아님:", r.text[:150].replace("\n", " ")); continue
    P("   최상위 키:", list(j.keys())[:30])
    s = json.dumps(j, ensure_ascii=False)
    for pat in ("기초지수", "기초자산", "추종", "indexName", "etfKeyIndicator", "etfBaseIndex", "underlying"):
        for c in ctx(s, pat, 160, 2):
            P(f"   ({pat}) ...{c}")
    for k in ("etfKeyIndicator", "etfIndicator"):
        if k in j: P(f"   {k} =", json.dumps(j[k], ensure_ascii=False)[:600])
    for ti in (j.get("totalInfos") or [])[:30]:
        P("   totalInfos:", ti.get("key"), "=", ti.get("value"))

P("\n=== 3) 네이버 모바일 ETF 기본 API 후보 ===")
for url in ("https://m.stock.naver.com/api/stock/069500/basic",
            "https://api.stock.naver.com/stock/069500/basic",
            "https://api.stock.naver.com/etf/069500/basic",
            "https://m.stock.naver.com/front-api/etf/069500/overview"):
    r = get(url)
    if r is None: continue
    P(f"{url} status={r.status_code} len={len(r.text)}")
    P("   ", r.text[:400].replace("\n", " "))

P("\n=== 4) KRX 정보데이터시스템 ETF 기본정보 (로그인 없이 되는지) ===")
try:
    s = requests.Session(); s.headers.update(UA); s.headers["Referer"] = "https://data.krx.co.kr/contents/MDC/MDI/mdiLoader"
    s.get("https://data.krx.co.kr/contents/MDC/MDI/mdiLoader/index.cmd?menuId=MDC0201030101", timeout=20)
    r = s.post("https://data.krx.co.kr/comm/bldAttendant/getJsonData.cmd",
               data={"bld": "dbms/MDC/STAT/standard/MDCSTAT04601", "locale": "ko_KR", "share": "1", "csvxls_isNo": "false"}, timeout=30)
    P("status=", r.status_code, "len=", len(r.text))
    try:
        j = r.json(); keys = list(j.keys()); P("키:", keys)
        rows = j.get(keys[0]) or []
        P("행 수:", len(rows))
        if rows: P("첫 행:", json.dumps(rows[0], ensure_ascii=False)[:700])
    except Exception:
        P("   JSON 아님:", r.text[:300].replace("\n", " "))
except Exception as e:
    P("KRX 요청 실패:", type(e).__name__, str(e)[:150])

os.makedirs("probe", exist_ok=True)
open("probe/kr_under.txt", "w", encoding="utf-8").write("\n".join(out))
