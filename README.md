# ETF 1주 수익률 보드

국내·미국 상장 ETF의 1주 수익률 상위 10 / 하위 10을 한 페이지에서 보여주는 사이트입니다.
기존 `TW5_KR.py`, `TW5_US.py`의 계산 규칙을 그대로 옮겼습니다.

```
scripts/build_data.py        국내+미국 계산 -> docs/data.json 생성 (파이썬)
docs/index.html              data.json을 읽어 보여주는 페이지
docs/data.json               결과 데이터 (Actions가 자동으로 덮어씀)
docs/vendor/                 엑셀(.xlsx) 생성용 라이브러리(SheetJS) — 지우지 마세요
.github/workflows/update.yml 평일 정해진 시각에 build_data.py 실행 후 커밋
```

## 화면 버튼

- **새로고침**: 게시된 최신 `data.json`을 다시 불러옵니다. (새로 수집을 시키는 버튼은 아닙니다. 수집은 아래 자동 갱신 시각에 실행됩니다.)
- **표 복사**: 현재 탭의 상위/하위 10을 엑셀에 붙여넣기 좋은 형태로 복사합니다.
- **엑셀로 받기**: 현재 탭을 .xlsx 파일로 저장합니다. (수익률·시총은 숫자 셀)

## 올리는 방법

1. GitHub에서 새 저장소를 만들고 이 폴더의 모든 파일을 올립니다. (`.github` 폴더 포함)
2. 저장소 **Settings > Pages** 에서 Source를 `Deploy from a branch`, Branch를 `main` / `/docs` 로 지정합니다.
3. 저장소 **Settings > Actions > General > Workflow permissions** 를 `Read and write permissions` 로 바꿉니다.
4. **Actions** 탭 > `Update ETF data` > `Run workflow` 로 한 번 직접 실행합니다. (market: all)
5. 끝나면 `https://<계정>.github.io/<저장소>/` 에서 확인합니다.

## 자동 갱신 시각

| 시장 | 시각 | 비고 |
|---|---|---|
| 국내 | 평일 16:20 KST | 장 마감 후 종가 기준 |
| 미국 | 화~토 07:30 KST (UTC 월~금 22:30) | 미국장 마감 후, 서머타임 무관 |

GitHub 스케줄은 몇 분~수십 분 늦게 실행될 수 있습니다. 시각을 바꾸려면 `update.yml`의 cron과 `MARKET` 줄의 cron 문자열을 같이 고치세요.

## 내 PC에서 직접 돌리기

```
pip install requests pandas
python scripts/build_data.py --market all     # kr / us / all
```
생성된 `docs/data.json`을 커밋·푸시하면 사이트에 반영됩니다.

## 주의

- 야후 파이낸스는 GitHub 서버(해외 데이터센터)에서의 접속을 제한하는 경우가 있습니다. 미국 쪽이 Actions에서 계속 실패하면, 미국만 내 PC에서 `--market us`로 돌려 `data.json`을 푸시하는 방식으로 바꾸세요.
- 한쪽 시장이 실패해도 다른 시장 결과는 저장되고, 실패한 쪽은 직전 데이터에 "오래된 데이터" 경고가 붙습니다. 실패한 실행은 Actions 탭에 빨간색으로 표시됩니다.
- 저장소를 공개(public)로 두면 코드와 데이터가 모두 공개됩니다.
- 레버리지·인버스는 종목명 패턴으로 제외하므로 원본 스크립트와 같은 한계가 있습니다. 놓친 종목은 `build_data.py`의 `KR_EXCLUDE_TICKERS`, `US_EXCLUDE_TICKERS`에 티커를 추가하세요.
