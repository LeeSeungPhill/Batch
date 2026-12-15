import psycopg2 as db
from datetime import datetime, timedelta
import kis_api_resp as resp
import requests
import json
import telegram
from telegram import InlineKeyboardButton, InlineKeyboardMarkup
import pandas as pd
from decimal import Decimal
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from telegram.ext import Updater
from telegram_sender import send_once, get_trading_alert_target

URL_BASE = "https://openapi.koreainvestment.com:9443"       # 실전서비스

conn_string = "dbname='fund_risk_mng' host='192.168.50.81' port='5432' user='postgres' password='asdf1234'"

today = datetime.now().strftime("%Y%m%d")

# 시장비율 리밸런싱 매도 cap 기준 (kis_market_ratio_rebalance.py 복제 — import 시 배치 자동실행 부작용 방지)
TOP_CUT      = 70     # sell_priority(100-strength) 이 값 이상이면 종목당 전량 매도 허용, 아니면 일 최대 50%
PER_NAME_CAP = 0.5     # 종목당 1일 최대 매도 비중 (평가금액 대비)

def total_excess(cash, total_eval, market_ratio):
    """base = 현금 + 전체 평가금액, target = base*market_ratio/100, excess = 평가금액-target(>0 이면 매도).
    KOSPI/KOSDAQ 구분 없이 트레이딩풀 전체를 대상으로 한 단일 초과분(원)."""
    if market_ratio is None or total_eval <= 0:
        return 0
    base = total_eval + cash
    return int(max(0, total_eval - base * market_ratio / 100))

def allocate(bucket, excess, cur_price_key="current_price", avail_key="avail_qty"):
    """bucket: sell_priority 계산된 holding dict 리스트. excess 만큼 순위 충전식 배분.
    각 holding dict 는 'sell_priority','eval_sum',cur_price_key,avail_key 를 가진다.
    반환: [(holding, qty), ...]"""
    ranked = sorted(bucket, key=lambda h: -h["sell_priority"])
    orders, filled = [], 0
    for h in ranked:
        if filled >= excess:
            break
        cur = h[cur_price_key]
        avail = int(h.get(avail_key, 0) or 0)
        if cur <= 0 or avail <= 0:
            continue
        # 매도 할당 금액 : 수급 또는 차트 strength > 70 이면 전체 물량, 아니면 절반 물량
        cap_amt = h["eval_sum"] if h["sell_priority"] >= TOP_CUT else h["eval_sum"] * PER_NAME_CAP
        # 시장비율 초과하여 감축할 금액(cap_amt 와 초과한 물량에서 차감한 물량 중 최소 금액)
        amt = min(cap_amt, excess - filled)
        qty = int(amt // cur)
        qty = min(qty, avail)
        if qty > 0:
            orders.append((h, qty))
            filled += qty * cur
    return orders

# 차트점수 기반 sell_priority 산정 (kis_market_ratio_rebalance.py _make_strength_fn / _calc_chart_score / _adx 복제)
W_CHART = 0.5   # strength = W_CHART * 차트점수(0~100)

def _fetch_daily_ohlcv(access_token, app_key, app_secret, code):
    headers = {"Content-Type": "application/json",
               "authorization": f"Bearer {access_token}",
               "appKey": app_key,
               "appSecret": app_secret,
               "tr_id": "FHKST01010400",
               "custtype": "P"}
    params = {"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": code,
              "FID_PERIOD_DIV_CODE": "D", "FID_ORG_ADJ_PRC": "1"}
    try:
        r = requests.get(f"{URL_BASE}/uapi/domestic-stock/v1/quotations/inquire-daily-price",
                         headers=headers, params=params, verify=False, timeout=10)
        rows = r.json().get("output") or []
        return rows if isinstance(rows, list) else []
    except Exception:
        return []

def _adx(highs, lows, closes, period=14):
    n = len(closes)
    if n < period * 2:
        return None, None, None
    trs, plus_dm, minus_dm = [], [], []
    for i in range(1, n):
        up, dn = highs[i] - highs[i-1], lows[i-1] - lows[i]
        plus_dm.append(up if (up > dn and up > 0) else 0.0)
        minus_dm.append(dn if (dn > up and dn > 0) else 0.0)
        trs.append(max(highs[i]-lows[i], abs(highs[i]-closes[i-1]), abs(lows[i]-closes[i-1])))

    def _smooth(x):
        s = [sum(x[:period])]
        for v in x[period:]:
            s.append(s[-1] - s[-1]/period + v)
        return s
    tr_s, pdm_s, mdm_s = _smooth(trs), _smooth(plus_dm), _smooth(minus_dm)
    dxs = []
    for tr, pdm, mdm in zip(tr_s, pdm_s, mdm_s):
        if tr == 0:
            continue
        pdi, mdi = 100*pdm/tr, 100*mdm/tr
        if pdi + mdi == 0:
            continue
        dxs.append(100*abs(pdi-mdi)/(pdi+mdi))
    if len(dxs) < period:
        return None, None, None
    adx = sum(dxs[-period:]) / period
    pdi = 100*pdm_s[-1]/tr_s[-1] if tr_s[-1] else 0.0
    mdi = 100*mdm_s[-1]/tr_s[-1] if tr_s[-1] else 0.0
    return adx, pdi, mdi

def _calc_chart_score(rows):
    if not rows or len(rows) < 25:
        return None
    def _f(v):
        try: return float(v)
        except: return 0.0
    closes  = [_f(r.get("stck_clpr", 0)) for r in rows]
    highs   = [_f(r.get("stck_hgpr", 0)) for r in rows]
    lows    = [_f(r.get("stck_lwpr", 0)) for r in rows]
    volumes = [_f(r.get("acml_vol",  0)) for r in rows]
    cur = closes[0]
    ma5  = sum(closes[:5]) / 5
    ma20 = sum(closes[:20]) / 20
    ma60 = sum(closes[:60]) / 60 if len(closes) >= 60 else None

    if ma60:
        if   ma5 > ma20 > ma60:               trend_sc = 30
        elif ma5 > ma20 and ma20 < ma60:      trend_sc = 22
        elif ma5 > ma60 and ma5 <= ma20:      trend_sc = 16
        elif abs(ma5-ma20)/ma20 < 0.01:       trend_sc = 10
        elif ma5 < ma20 and ma20 > ma60:      trend_sc = 5
        else:                                 trend_sc = 0
    else:
        if   ma5 > ma20*1.02: trend_sc = 22
        elif ma5 > ma20:      trend_sc = 16
        elif ma5 > ma20*0.99: trend_sc = 10
        else:                 trend_sc = 0

    adx, pdi, mdi = _adx(list(reversed(highs)), list(reversed(lows)), list(reversed(closes)))
    if adx is None:                            adx_sc = 8
    elif adx >= 40 and pdi > mdi:              adx_sc = 25
    elif adx >= 25 and pdi > mdi:              adx_sc = 20
    elif adx >= 25 and pdi <= mdi:             adx_sc = 5
    elif adx >= 20:                            adx_sc = 12
    else:                                      adx_sc = 8

    d = (cur - ma20)/ma20*100 if ma20 else 0.0
    if   -3 <= d <= 5:    dev_sc = 20
    elif  5 <  d <= 10:   dev_sc = 15
    elif -8 <= d < -3:    dev_sc = 15
    elif -15 <= d < -8:   dev_sc = 12
    elif 10 <  d <= 15:   dev_sc = 10
    elif d < -15:         dev_sc = 8
    else:                 dev_sc = 5

    va5, va20 = sum(volumes[:5])/5, sum(volumes[:20])/20
    v = va5/va20*100 if va20 else 100
    vol_sc = 15 if v > 150 else 12 if v > 120 else 9 if v > 90 else 6 if v > 70 else 3

    vod = volumes[0]/volumes[1]*100 if len(volumes) >= 2 and volumes[1] > 0 else 100
    vod_sc = 10 if vod > 150 else 8 if vod > 120 else 6 if vod > 80 else 4 if vod > 50 else 2

    return trend_sc + adx_sc + dev_sc + vol_sc + vod_sc

def _make_strength_fn(access_token, app_key, app_secret, cache):
    """종목별 차트점수 기반 strength(0~100 근사) 계산 함수 생성. sell_priority = 100 - strength 로 사용."""
    def fn(code):
        if code in cache:
            return cache[code]
        time.sleep(0.25)
        ohlcv = _fetch_daily_ohlcv(access_token, app_key, app_secret, code)
        chart = _calc_chart_score(ohlcv)
        chart = 50 if chart is None else chart
        st = W_CHART * chart
        cache[code] = st
        return st
    return fn

# 인증처리
def auth(APP_KEY, APP_SECRET):

    headers = {"content-type":"application/json"}
    body = {"grant_type":"client_credentials",
            "appkey":APP_KEY,
            "appsecret":APP_SECRET}
    PATH = "oauth2/tokenP"
    URL = f"{URL_BASE}/{PATH}"
    res = requests.post(URL, headers=headers, data=json.dumps(body), verify=False, timeout=10)
    ACCESS_TOKEN = res.json()["access_token"]

    return ACCESS_TOKEN

def account(nickname, conn):
    cur01 = conn.cursor()
    cur01.execute("""
        SELECT acct_no, access_token, app_key, app_secret, token_publ_date, substr(token_publ_date, 0, 9) AS token_day, bot_token1, bot_token2, chat_id
        FROM "stockAccount_stock_account"
        WHERE nick_name = %s
    """, (nickname,))
    result_two = cur01.fetchone()
    cur01.close()

    acct_no, access_token, app_key, app_secret, token_publ_date, token_day, bot_token1, bot_token2, chat_id = result_two
    validTokenDate = datetime.strptime(token_publ_date, '%Y%m%d%H%M%S')
    if (datetime.now() - validTokenDate).days >= 1 or token_day != today:
        access_token = auth(app_key, app_secret)
        token_publ_date = datetime.now().strftime('%Y%m%d%H%M%S')
        cur02 = conn.cursor()
        cur02.execute("""
            UPDATE "stockAccount_stock_account"
            SET access_token = %s, token_publ_date = %s, last_chg_date = %s
            WHERE acct_no = %s
        """, (access_token, token_publ_date, datetime.now(), acct_no))
        conn.commit()
        cur02.close()

    return {
        'acct_no': acct_no,
        'access_token': access_token,
        'app_key': app_key,
        'app_secret': app_secret,
        'bot_token1': bot_token1,
        'bot_token2': bot_token2,
        'chat_id': chat_id
    }

# 주식현재가 시세
def inquire_price(access_token, app_key, app_secret, code):

    t = datetime.now().strftime('%H%M')

    headers = {"Content-Type": "application/json",
               "authorization": f"Bearer {access_token}",
               "appKey": app_key,
               "appSecret": app_secret,
               "tr_id": "FHKST01010100"}
    params = {
            'FID_COND_MRKT_DIV_CODE': "UN",  # J:KRX, NX:NXT, UN:통합
            'FID_INPUT_ISCD': code
    }
    PATH = "uapi/domestic-stock/v1/quotations/inquire-price"
    URL = f"{URL_BASE}/{PATH}"
    res = requests.get(URL, headers=headers, params=params, verify=False, timeout=10)
    ar = resp.APIResp(res)

    return ar.getBody().output

# 계좌잔고 조회
def stock_balance(access_token, app_key, app_secret, acct_no, rtFlag):

    t = datetime.now().strftime('%H%M')

    headers = {"Content-Type": "application/json",
               "authorization": f"Bearer {access_token}",
               "appKey": app_key,
               "appSecret": app_secret,
               "tr_id": "TTTC8434R"}
    params = {
                "CANO": acct_no,
                'ACNT_PRDT_CD': '01',
                'AFHR_FLPR_YN': 'Y' ,            # N : KRX정규장종가, X : NXT, Y : KRX+NXT 통합시세
                'FNCG_AMT_AUTO_RDPT_YN': 'N',
                'FUND_STTL_ICLD_YN': 'N',
                'INQR_DVSN': '01',
                'OFL_YN': 'N',
                'PRCS_DVSN': '01',
                'UNPR_DVSN': '01',
                'CTX_AREA_FK100': '',
                'CTX_AREA_NK100': ''
            }
    PATH = "uapi/domestic-stock/v1/trading/inquire-balance"
    URL = f"{URL_BASE}/{PATH}"

    # rate-limit / 일시오류 대응: isOK 체크 + 짧은 backoff 재시도 (최대 3회)
    # (rt_cd만 있고 output1/output2가 없는 응답에서 AttributeError 발생 방지)
    ar = None
    for attempt in range(3):
        res = requests.get(URL, headers=headers, params=params, verify=False, timeout=10)
        ar = resp.APIResp(res)
        if ar.isOK():
            body = ar.getBody()
            if rtFlag == "all":
                output = getattr(body, 'output2', [])
            else:
                output = getattr(body, 'output1', [])
            if isinstance(output, list):
                return pd.DataFrame(output)
            return pd.DataFrame([])
        time.sleep(0.3 * (attempt + 1))

    print(f"⚠️ stock_balance 응답 오류 (acct_no={acct_no}): {ar.getErrorCode()} {ar.getErrorMessage()}")
    return pd.DataFrame([])

# 일별주문체결조회
def get_my_complete(access_token, app_key, app_secret, acct_no, code, order_no):

    headers = {"Content-Type": "application/json",
               "authorization": f"Bearer {access_token}",
               "appKey": app_key,
               "appSecret": app_secret,
               "tr_id": "TTTC0081R",
               "custtype": "P"}
    params = {
            'CANO': acct_no,
            'ACNT_PRDT_CD':"01",
            'SORT_DVSN': "01",
            'INQR_STRT_DT': datetime.now().strftime('%Y%m%d'),
            'INQR_END_DT': datetime.now().strftime('%Y%m%d'),
            'SLL_BUY_DVSN_CD': "00",
            'PDNO': code,
            'ORD_GNO_BRNO': "",
            'ODNO': order_no,
            'CCLD_DVSN': "00",
            'INQR_DVSN': "01",
            'INQR_DVSN_1': "",
            'INQR_DVSN_3': "00",
            "EXCG_ID_DVSN_CD": "ALL",                           # 거래소ID구분코드 KRX : KRX, NXT : NXT, SOR (Smart Order Routing) : SOR, ALL : 전체
            'CTX_AREA_NK100': "",
            'CTX_AREA_FK100': ""
    }
    PATH = "uapi/domestic-stock/v1/trading/inquire-daily-ccld"
    URL = f"{URL_BASE}/{PATH}"

    try:
        res = requests.get(URL, headers=headers, params=params, verify=False, timeout=10)
        ar = resp.APIResp(res)
        body = ar.getBody()
        return body.output1 if hasattr(body, 'output1') else []
    except Exception as e:
        print("일별주문체결조회 중 오류 발생:", e)
        return []

# 기간별손익일별합산조회
def inquire_period_profit_loss(access_token, app_key, app_secret, code, strt_dt, end_dt, acct_no):

    headers = {"Content-Type": "application/json",
               "authorization": f"Bearer {access_token}",
               "appKey": app_key,
               "appSecret": app_secret,
               "tr_id": "TTTC8708R",
               "custtype": "P"}
    params = {
            'CANO': acct_no,
            'SORT_DVSN': "01",
            'INQR_DVSN': "00",
            'ACNT_PRDT_CD':"01",
            'CBLC_DVSN': "00",
            'PDNO': code,
            'INQR_STRT_DT': strt_dt,
            'INQR_END_DT': end_dt,
            'CTX_AREA_NK100': "",
            'CTX_AREA_FK100': ""
    }
    PATH = "uapi/domestic-stock/v1/trading/inquire-period-profit"
    URL = f"{URL_BASE}/{PATH}"

    try:
        res = requests.get(URL, headers=headers, params=params, verify=False, timeout=10)
        ar = resp.APIResp(res)
        body = ar.getBody()
        if hasattr(body, 'output1'):
            return body.output1
        else:
            print(f"기간별손익일별합산조회 응답이 없습니다. [{acct_no}][{code}] rt_cd={getattr(body, 'rt_cd', '')} msg_cd={getattr(body, 'msg_cd', '')} msg1={getattr(body, 'msg1', '')}")
            return []
    except Exception as e:
        print("기간별손익일별합산조회 중 오류 발생:", e)
        return []

# 주식주문(현금)
def order_cash(buy_flag, access_token, app_key, app_secret, acct_no, stock_code, ord_dvsn, order_qty, order_price, cndt_price=None, excg_id=None):

    if buy_flag:
        tr_id = "TTTC0012U"
    else:
        tr_id = "TTTC0011U"

    headers = {"Content-Type": "application/json",
               "authorization": f"Bearer {access_token}",
               "appKey": app_key,
               "appSecret": app_secret,
               "tr_id": tr_id,
               "custtype": "P"
    }
    params = {
               "CANO": acct_no,
               "ACNT_PRDT_CD": "01",
               "PDNO": stock_code,
               "ORD_DVSN": ord_dvsn,
               "ORD_QTY": order_qty,
               "ORD_UNPR": order_price,
               "EXCG_ID_DVSN_CD": "KRX"   # 한국거래소 : KRX, 대체거래소 (넥스트레이드) : NXT, SOR (Smart Order Routing) : SOR
    }
    if ord_dvsn == "22":
        params["CNDT_PRIC"] = str(cndt_price)

    PATH = "uapi/domestic-stock/v1/trading/order-cash"
    URL = f"{URL_BASE}/{PATH}"
    res = requests.post(URL, data=json.dumps(params), headers=headers, verify=False, timeout=10)
    ar = resp.APIResp(res)
    return ar.getBody().output

# 주식주문(전량취소)
def order_cancel(access_token, app_key, app_secret, acct_no, order_no, ord_gno_brno):

    headers = {"Content-Type": "application/json",
               "authorization": f"Bearer {access_token}",
               "appKey": app_key,
               "appSecret": app_secret,
               "tr_id": "TTTC0013U",
               "custtype": "P"
    }
    params = {
               "CANO": acct_no,
               "ACNT_PRDT_CD": "01",
               "KRX_FWDG_ORD_ORGNO": ord_gno_brno,
               "ORGN_ODNO": order_no,
               "ORD_DVSN": "00",
               "RVSE_CNCL_DVSN_CD": "02",       # 정정 : 01, 취소 : 02
               "ORD_QTY": "0",
               "ORD_UNPR": "0",
               "QTY_ALL_ORD_YN": "Y"            # 전량 : Y, 일부 : N
    }
    PATH = "uapi/domestic-stock/v1/trading/order-rvsecncl"
    URL = f"{URL_BASE}/{PATH}"
    res = requests.post(URL, data=json.dumps(params), headers=headers, verify=False, timeout=10)
    ar = resp.APIResp(res)
    return ar.getBody().output

# 주식현재가 호가/예상체결 (매수1호가 bidp1 확인용)
def inquire_asking_price(access_token, app_key, app_secret, code):

    headers = {"Content-Type": "application/json",
               "authorization": f"Bearer {access_token}",
               "appKey": app_key,
               "appSecret": app_secret,
               "tr_id": "FHKST01010200",
               "custtype": "P"}
    params = {
            'FID_COND_MRKT_DIV_CODE': "J",
            'FID_INPUT_ISCD': code
    }
    PATH = "uapi/domestic-stock/v1/quotations/inquire-asking-price-exp-ccn"
    URL = f"{URL_BASE}/{PATH}"
    res = requests.get(URL, headers=headers, params=params, verify=False, timeout=10)
    ar = resp.APIResp(res)
    return ar.getBody().output1

# 해당 종목 당일 미체결 매도주문 전량 취소 → (전체 취소 성공 여부, 취소 대상 건수)
def cancel_open_sell_orders(access_token, app_key, app_secret, acct_no, code, name):
    open_sell = [
        o for o in get_my_complete(access_token, app_key, app_secret, acct_no, code, "")
        if o.get('sll_buy_dvsn_cd') == '01' and int(float(o.get('rmn_qty') or 0)) > 0
    ]
    all_ok = True
    for o in open_sell:
        cc = order_cancel(access_token, app_key, app_secret, str(acct_no), o['odno'], o.get('ord_gno_brno', ''))
        if cc and cc.get('ODNO'):
            print(f"기존 매도주문 취소: {name}[{code}] 주문번호:{o['odno']} {int(float(o['rmn_qty']))}주 @ {int(float(o['ord_unpr']))}")
        else:
            all_ok = False
            print(f"기존 매도주문 취소 실패: {name}[{code}] 주문번호:{o['odno']} {cc}")
    return all_ok, len(open_sell)

# 장마감 동시호가 시세 (kis_trading_trail_vol_state._get_closing_auction_quote 동일)
#  - 예상체결가·예상체결량 : 호가 API output2 / 현재가·누적거래량 : 현재가 API (KRX). 실패 항목은 0
def get_closing_auction_quote(access_token, app_key, app_secret, code):
    q = {"antc_cnpr": 0, "antc_vol": 0, "stck_prpr": 0, "acml_vol": 0}
    try:
        res = requests.get(
            f"{URL_BASE}/uapi/domestic-stock/v1/quotations/inquire-asking-price-exp-ccn",
            headers={"Content-Type": "application/json", "authorization": f"Bearer {access_token}",
                     "appKey": app_key, "appSecret": app_secret, "tr_id": "FHKST01010200", "custtype": "P"},
            params={"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": code},
            verify=False, timeout=10
        )
        d = res.json()
        if d.get('rt_cd') == '0' and d.get('output2'):
            q["antc_cnpr"] = int(float(d['output2'].get('antc_cnpr') or 0))
            q["antc_vol"]  = int(float(d['output2'].get('antc_vol') or 0))
    except Exception:
        pass
    try:
        res = requests.get(
            f"{URL_BASE}/uapi/domestic-stock/v1/quotations/inquire-price",
            headers={"Content-Type": "application/json", "authorization": f"Bearer {access_token}",
                     "appKey": app_key, "appSecret": app_secret, "tr_id": "FHKST01010100", "custtype": "P"},
            params={"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": code},
            verify=False, timeout=10
        )
        d = res.json()
        if d.get('rt_cd') == '0' and d.get('output'):
            q["stck_prpr"] = int(d['output'].get('stck_prpr') or 0)
            q["acml_vol"]  = int(d['output'].get('acml_vol') or 0)
    except Exception:
        pass
    return q

# 전일(오늘 이전 최근 거래일) 일봉 저가·거래량 → {'low_price', 'volume'} / 없으면 None
def get_prev_day_low_vol(access_token, app_key, app_secret, code):
    for r in _fetch_daily_ohlcv(access_token, app_key, app_secret, code):
        if r.get('stck_bsop_date') and r['stck_bsop_date'] < today and int(r.get('acml_vol') or 0) > 0:
            return {'low_price': int(r['stck_lwpr']), 'volume': int(r['acml_vol'])}
    return None

# KRX 호가단위 기준 올림 (매입단가 이상 가격으로 매도하기 위함)
def ceil_to_tick(price):
    p = int(-(-price // 1))
    if p < 2000:
        tick = 1
    elif p < 5000:
        tick = 5
    elif p < 20000:
        tick = 10
    elif p < 50000:
        tick = 50
    elif p < 200000:
        tick = 100
    elif p < 500000:
        tick = 500
    else:
        tick = 1000
    return -(-p // tick) * tick

def fetch_candles_with_base(access_token, app_key, app_secret, code, base_dtm):
    headers = {
        "Content-Type": "application/json",
        "authorization": f"Bearer {access_token}",
        "appKey": app_key,
        "appSecret": app_secret,
        "tr_id": "FHKST03010200",
        "custtype": "P"
    }
    PATH = "uapi/domestic-stock/v1/quotations/inquire-time-itemchartprice"
    URL = f"{URL_BASE}/{PATH}"

    def request_candles(start_time):
        params = {
            'FID_COND_MRKT_DIV_CODE': "J",
            'FID_INPUT_ISCD': code,
            'FID_INPUT_HOUR_1': start_time,
            'FID_PW_DATA_INCU_YN': 'N',
            'FID_ETC_CLS_CODE': ""
        }
        res = requests.get(URL, headers=headers, params=params, verify=False, timeout=10)
        ar = resp.APIResp(res)
        return ar.getBody().output2

    _today_str = datetime.now().strftime("%Y%m%d")

    def convert_to_df(candle_list):
        minute_list = []
        for item in candle_list:
            minute_list.append({
                'timestamp': pd.to_datetime(_today_str + item['stck_cntg_hour'], format='%Y%m%d%H%M%S'),
                'open': float(item['stck_oprc']),
                'high': float(item['stck_hgpr']),
                'low': float(item['stck_lwpr']),
                'close': float(item['stck_prpr']),
                'volume': float(item['cntg_vol'])
            })
        return pd.DataFrame(minute_list).sort_values('timestamp').reset_index(drop=True)

    def resample_to_10min(df):
        df = df.set_index('timestamp')
        df_10 = df.resample('10min').agg({
            'open': 'first',
            'high': 'max',
            'low': 'min',
            'close': 'last',
            'volume': 'sum'
        }).dropna().reset_index()
        return df_10

    cur_time_str = datetime.now().strftime("%H%M%S")
    candle_list = request_candles(cur_time_str)
    df_1m = convert_to_df(candle_list)
    df_10m = resample_to_10min(df_1m)

    base_candle_start = base_dtm.replace(minute=(base_dtm.minute // 10) * 10, second=0)
    included = any(df_10m['timestamp'] == base_candle_start)

    while not included:
        oldest_time = df_1m['timestamp'].min() - timedelta(minutes=1)
        start_time_str = oldest_time.strftime("%H%M%S")

        extra_candles = request_candles(start_time_str)
        if not extra_candles:
            break

        extra_df = convert_to_df(extra_candles)
        df_1m = pd.concat([extra_df, df_1m]).drop_duplicates().sort_values('timestamp').reset_index(drop=True)
        df_10m = resample_to_10min(df_1m)
        candle_list = extra_candles + candle_list
        included = any(df_10m['timestamp'] == base_candle_start)

    return candle_list

# 잔고정보 처리 (balance_map 반환)
def balance_proc(access_token, app_key, app_secret, acct_no, conn):
    b = stock_balance(access_token, app_key, app_secret, acct_no, "all")

    u_tot_evlu_amt = 0
    u_dnca_tot_amt = 0
    u_nass_amt = 0
    u_prvs_rcdl_excc_amt = 0
    u_scts_evlu_amt = 0
    u_asst_icdc_amt = 0

    for i, name in enumerate(b.index):
        u_tot_evlu_amt = int(b['tot_evlu_amt'][i])
        u_dnca_tot_amt = int(b['dnca_tot_amt'][i])
        u_nass_amt = int(b['nass_amt'][i])
        u_prvs_rcdl_excc_amt = int(b['prvs_rcdl_excc_amt'][i])
        u_scts_evlu_amt = int(b['scts_evlu_amt'][i])
        u_asst_icdc_amt = int(b['asst_icdc_amt'][i])

    cur100 = conn.cursor()
    cur100.execute("""
        SELECT asset_num, cash_rate, tot_evlu_amt, prvs_rcdl_excc_amt, sell_plan_amt,
               (SELECT (risk_sum / item_number)::int FROM public."stockMarketMng_stock_market_mng"
                WHERE acct_no = A.acct_no AND aply_end_dt = '99991231') AS risk_amt
        FROM "stockFundMng_stock_fund_mng" A
        WHERE acct_no = %s
    """, (str(acct_no),))
    result_one00 = cur100.fetchall()
    cur100.close()

    asset_num = 0
    sell_plan_amt = 0
    risk_amt = 0

    for i in result_one00:
        asset_num = i[0]
        sell_plan_amt = i[4]
        risk_amt = i[5]

    cur200 = conn.cursor()
    update_query200 = "update \"stockFundMng_stock_fund_mng\" set tot_evlu_amt = %s, dnca_tot_amt = %s, prvs_rcdl_excc_amt = %s, nass_amt = %s, scts_evlu_amt = %s, asset_icdc_amt = %s, last_chg_date = %s where asset_num = %s and acct_no = %s"
    record_to_update200 = ([u_tot_evlu_amt, u_dnca_tot_amt, u_prvs_rcdl_excc_amt, u_nass_amt, u_scts_evlu_amt, u_asst_icdc_amt, datetime.now(), asset_num, acct_no])
    cur200.execute(update_query200, record_to_update200)
    conn.commit()
    cur200.close()

    c = stock_balance(access_token, app_key, app_secret, acct_no, "")

    cur300 = conn.cursor()
    update_query300 = "update \"stockBalance_stock_balance\" set proc_yn = 'N', last_chg_date = %s where acct_no = %s and proc_yn = 'Y'"
    record_to_update300 = ([datetime.now(), acct_no])
    cur300.execute(update_query300, record_to_update300)
    conn.commit()
    cur300.close()

    # ③ 배치 DB 조회: 전체 보유 종목의 limit_amt를 한 번에 조회
    codes = [c['pdno'][i] for i in range(len(c))]
    if codes:
        cur_limit = conn.cursor()
        cur_limit.execute("""
            SELECT code, limit_amt FROM "stockBalance_stock_balance"
            WHERE acct_no = %s AND code = ANY(%s)
        """, (acct_no, codes))
        limit_map = {row[0]: row[1] for row in cur_limit.fetchall()}
        cur_limit.close()
    else:
        limit_map = {}

    balance_list = []

    # ⑤ 배치 커밋: 루프 내 개별 커밋 제거 → 루프 후 1회 커밋
    cur301 = conn.cursor()

    for i, name in enumerate(c.index):
        e_code = c['pdno'][i]
        e_name = c['prdt_name'][i]
        e_purchase_price = c['pchs_avg_pric'][i]
        e_purchase_amount = int(c['hldg_qty'][i])
        e_purchase_sum = int(c['pchs_amt'][i])
        e_current_price = int(c['prpr'][i])
        e_eval_sum = int(c['evlu_amt'][i])
        e_earnings_rate = c['evlu_pfls_rt'][i]
        e_valuation_sum = int(c['evlu_pfls_amt'][i])
        e_ord_psbl_qty = int(c['ord_psbl_qty'][i])

        # ③ 배치 조회 결과 사용 (개별 SELECT 제거)
        limit_amt_val = limit_map.get(e_code)
        limit_price = 0

        if e_purchase_amount > 0:
            if limit_amt_val is not None:
                try:
                    limit_amt = int(str(limit_amt_val).strip())
                    limit_price = int((e_purchase_sum + limit_amt) / e_purchase_amount)
                except (ValueError, TypeError):
                    limit_price = int((e_purchase_sum - int(risk_amt)) / e_purchase_amount)
            else:
                limit_price = int((e_purchase_sum - int(risk_amt)) / e_purchase_amount)

        balance_list.append({
            '계좌번호': str(acct_no),
            '종목코드': e_code,
            '종목명': e_name,
            '보유단가': e_purchase_price,
            '보유수량': e_purchase_amount,
            '현재가': e_current_price,
        })

        if sell_plan_amt > 0 and u_tot_evlu_amt > 0 and e_current_price > 0:
            item_eval_gravity = e_eval_sum / u_tot_evlu_amt * 100
            e_sell_plan_sum = sell_plan_amt * item_eval_gravity * 0.01
            e_sell_plan_amount = e_sell_plan_sum / e_current_price

            update_query301 = "with upsert as (update \"stockBalance_stock_balance\" set purchase_price = %s, purchase_amount = %s, purchase_sum = %s, current_price = %s, eval_sum = %s, earnings_rate = %s, valuation_sum = %s, sell_plan_sum = %s, sell_plan_amount = %s, avail_amount = %s, limit_price = %s, proc_yn = 'Y', last_chg_date = %s where acct_no = %s and code = %s and asset_num = %s returning * ) insert into \"stockBalance_stock_balance\"(acct_no, code, name, purchase_price, purchase_amount, purchase_sum, current_price, eval_sum, earnings_rate, valuation_sum, asset_num, sell_plan_sum, sell_plan_amount, sign_resist_price, sign_support_price, end_loss_price, end_target_price, trading_plan, limit_price, limit_amt, safe_margin_sum, reserve_price, reserve_qty, reserve_date, proc_yn, last_chg_date) select %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, (select A.sign_resist_price from(select row_number() over(order by last_chg_date desc) as num, b.sign_resist_price from \"stockBalance_stock_balance\" b where acct_no = %s and code = %s) A where A.num=1), (select A.sign_support_price from(select row_number() over(order by last_chg_date desc) as num, b.sign_support_price from \"stockBalance_stock_balance\" b where acct_no = %s and code = %s) A where A.num=1), (select A.end_loss_price from(select row_number() over(order by last_chg_date desc) as num, b.end_loss_price from \"stockBalance_stock_balance\" b where acct_no = %s and code = %s) A where A.num=1), (select A.end_target_price from(select row_number() over(order by last_chg_date desc) as num, b.end_target_price from \"stockBalance_stock_balance\" b where acct_no = %s and code = %s) A where A.num=1), (select A.trading_plan from(select row_number() over(order by last_chg_date desc) as num, b.trading_plan from \"stockBalance_stock_balance\" b where acct_no = %s and code = %s) A where A.num=1), (select A.limit_price from (select row_number() over(order by last_chg_date desc) as num, b.limit_price from \"stockBalance_stock_balance\" b where acct_no = %s and code = %s) A where A.num = 1), (select b.limit_amt from \"stockBalance_stock_balance\" b where b.acct_no = %s and b.code = %s order by b.last_chg_date desc limit 1), (select b.safe_margin_sum from \"stockBalance_stock_balance\" b where b.acct_no = %s and b.code = %s order by b.last_chg_date desc limit 1), (select b.reserve_price from \"stockBalance_stock_balance\" b where b.acct_no = %s and b.code = %s order by b.last_chg_date desc limit 1), (select b.reserve_qty from \"stockBalance_stock_balance\" b where b.acct_no = %s and b.code = %s order by b.last_chg_date desc limit 1), (select b.reserve_date from \"stockBalance_stock_balance\" b where b.acct_no = %s and b.code = %s order by b.last_chg_date desc limit 1), %s, %s where not exists(select * from upsert)"
            record_to_update301 = ([e_purchase_price, e_purchase_amount, e_purchase_sum, e_current_price, e_eval_sum, e_earnings_rate, e_valuation_sum, e_sell_plan_sum, e_sell_plan_amount, e_ord_psbl_qty, limit_price, datetime.now(), acct_no, e_code, asset_num,
                                    acct_no, e_code, e_name, e_purchase_price, e_purchase_amount, e_purchase_sum, e_current_price, e_eval_sum, e_earnings_rate, e_valuation_sum, asset_num, e_sell_plan_sum, e_sell_plan_amount,
                                    acct_no, e_code, acct_no, e_code, acct_no, e_code, acct_no, e_code, acct_no, e_code, acct_no, e_code,
                                    acct_no, e_code, acct_no, e_code, acct_no, e_code, acct_no, e_code, acct_no, e_code,   # limit_amt, safe_margin_sum, reserve_price/qty/date 승계
                                    'Y', datetime.now()])
            cur301.execute(update_query301, record_to_update301)

        else:
            update_query301 = "with upsert as (update \"stockBalance_stock_balance\" set purchase_price = %s, purchase_amount = %s, purchase_sum = %s, current_price = %s, eval_sum = %s, earnings_rate = %s, valuation_sum = %s, avail_amount = %s, limit_price = %s, proc_yn = 'Y', last_chg_date = %s where acct_no = %s and code = %s and asset_num = %s returning * ) insert into \"stockBalance_stock_balance\"(acct_no, code, name, purchase_price, purchase_amount, purchase_sum, current_price, eval_sum, earnings_rate, valuation_sum, asset_num, sign_resist_price, sign_support_price, end_loss_price, end_target_price, trading_plan, limit_price, limit_amt, safe_margin_sum, reserve_price, reserve_qty, reserve_date, proc_yn, last_chg_date) select %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, (select A.sign_resist_price from(select row_number() over(order by last_chg_date desc) as num, b.sign_resist_price from \"stockBalance_stock_balance\" b where acct_no = %s and code = %s) A where A.num=1), (select A.sign_support_price from(select row_number() over(order by last_chg_date desc) as num, b.sign_support_price from \"stockBalance_stock_balance\" b where acct_no = %s and code = %s) A where A.num=1), (select A.end_loss_price from(select row_number() over(order by last_chg_date desc) as num, b.end_loss_price from \"stockBalance_stock_balance\" b where acct_no = %s and code = %s) A where A.num=1), (select A.end_target_price from(select row_number() over(order by last_chg_date desc) as num, b.end_target_price from \"stockBalance_stock_balance\" b where acct_no = %s and code = %s) A where A.num=1), (select A.trading_plan from(select row_number() over(order by last_chg_date desc) as num, b.trading_plan from \"stockBalance_stock_balance\" b where acct_no = %s and code = %s) A where A.num=1), (select A.limit_price from (select row_number() over(order by last_chg_date desc) as num, b.limit_price from \"stockBalance_stock_balance\" b where acct_no = %s and code = %s) A where	A.num = 1), (select b.limit_amt from \"stockBalance_stock_balance\" b where b.acct_no = %s and b.code = %s order by b.last_chg_date desc limit 1), (select b.safe_margin_sum from \"stockBalance_stock_balance\" b where b.acct_no = %s and b.code = %s order by b.last_chg_date desc limit 1), (select b.reserve_price from \"stockBalance_stock_balance\" b where b.acct_no = %s and b.code = %s order by b.last_chg_date desc limit 1), (select b.reserve_qty from \"stockBalance_stock_balance\" b where b.acct_no = %s and b.code = %s order by b.last_chg_date desc limit 1), (select b.reserve_date from \"stockBalance_stock_balance\" b where b.acct_no = %s and b.code = %s order by b.last_chg_date desc limit 1), %s, %s where not exists(select * from upsert)"
            record_to_update301 = ([e_purchase_price, e_purchase_amount, e_purchase_sum, e_current_price, e_eval_sum, e_earnings_rate, e_valuation_sum, e_ord_psbl_qty, limit_price, datetime.now(), acct_no, e_code, asset_num,
                                    acct_no, e_code, e_name, e_purchase_price, e_purchase_amount, e_purchase_sum, e_current_price, e_eval_sum, e_earnings_rate, e_valuation_sum, asset_num,
                                    acct_no, e_code, acct_no, e_code, acct_no, e_code, acct_no, e_code, acct_no, e_code, acct_no, e_code,
                                    acct_no, e_code, acct_no, e_code, acct_no, e_code, acct_no, e_code, acct_no, e_code,   # limit_amt, safe_margin_sum, reserve_price/qty/date 승계
                                    'Y', datetime.now()])
            cur301.execute(update_query301, record_to_update301)

    # ⑤ 루프 종료 후 1회 배치 커밋
    conn.commit()
    cur301.close()

    # 잔고정보 맵 설정
    balance_map = {
        (item['계좌번호'], item['종목명']): item
        for item in balance_list
    }

    # 주문체결 처리
    order_complete_proc(access_token, app_key, app_secret, acct_no, conn, balance_map)

# 주문체결정보 처리
def order_complete_proc(access_token, app_key, app_secret, acct_no, conn, balance_map=None):
    if balance_map is None:
        balance_map = {}

    today_str = datetime.now().strftime('%Y%m%d')

    order_complete_output = get_my_complete(access_token, app_key, app_secret, acct_no, "", "")

    order_complete_list = []

    # ④ 배치 DB 조회: 체결 존재 종목명 목록으로 fee/손익 정보 한 번에 조회
    names_with_qty = list({item['prdt_name'] for item in order_complete_output if float(item['tot_ccld_qty']) > 0})
    if names_with_qty:
        cur302 = conn.cursor()
        cur302.execute("""
            SELECT name, paid_fee, profit_loss_amt, paid_tax
            FROM "stockOrderComplete_stock_order_complete"
            WHERE acct_no = %s AND name = ANY(%s) AND order_dt = %s AND total_complete_qty::int > 0
        """, (str(acct_no), names_with_qty, today_str))
        fee_rows = cur302.fetchall()
        cur302.close()
        fee_history_map = {}
        for row in fee_rows:
            fee_history_map.setdefault(row[0], []).append((row[1], row[2], row[3]))
    else:
        fee_history_map = {}

    if order_complete_output:

        for item in order_complete_output:
            odno = item['odno']
            orgn_odno = item['orgn_odno']
            pfls_rate = 0
            pfls_amt = 0
            paid_tax = 0
            paid_fee = 0

            if float(item['tot_ccld_qty']) > 0:

                # ④ 개별 SELECT 대신 배치 조회 결과 사용
                result_one32 = fee_history_map.get(item['prdt_name'], [])

                if len(result_one32) > 0:
                    last_paid_fee = 0
                    last_pfls_amt = 0
                    last_paid_tax = 0

                    for comp_info in result_one32:
                        if comp_info[0] is not None:
                            last_paid_fee += int(comp_info[0])
                        if comp_info[1] is not None:
                            last_pfls_amt += int(comp_info[1])
                        if comp_info[2] is not None:
                            last_paid_tax += int(comp_info[2])

                    period_profit_loss_sum_output = inquire_period_profit_loss(access_token, app_key, app_secret, item['pdno'], today_str, today_str, acct_no)

                    for item2 in period_profit_loss_sum_output:
                        pfls_rate = float(item2['pfls_rt'])
                        pfls_amt = float(item2['rlzt_pfls']) - last_pfls_amt
                        paid_tax = float(item2['tl_tax']) - last_paid_tax
                        paid_fee = float(item2['fee']) - last_paid_fee

                else:
                    period_profit_loss_sum_output = inquire_period_profit_loss(access_token, app_key, app_secret, item['pdno'], today_str, today_str, acct_no)

                    for item2 in period_profit_loss_sum_output:
                        pfls_rate = float(item2['pfls_rt'])
                        pfls_amt = float(item2['rlzt_pfls'])
                        paid_tax = float(item2['tl_tax'])
                        paid_fee = float(item2['fee'])

            order_complete_list.append({
                '계좌번호': str(acct_no),
                '주문일자': item['ord_dt'],
                '주문시각': item['ord_tmd'],
                '종목명': item['prdt_name'],
                '주문번호': float(odno) if odno != "" else "",
                '원주문번호': float(orgn_odno) if orgn_odno != "" else "",
                '체결금액': float(item['tot_ccld_amt']),
                '주문유형': item['sll_buy_dvsn_cd_name'],
                '주문단가': float(item['ord_unpr']),
                '주문수량': float(item['ord_qty']),
                '체결단가': float(item['avg_prvs']),
                '체결수량': float(item['tot_ccld_qty']),
                '잔여수량': float(item['rmn_qty']),
                'pfls_rate': pfls_rate,
                'pfls_amt': pfls_amt,
                'paid_tax': paid_tax,
                'paid_fee': paid_fee,
                'excg_dvsn': item['excg_id_dvsn_cd'],
            })

    cur400 = conn.cursor()
    cur400.execute("""
        SELECT
            order_no, org_order_no, total_complete_qty, remain_qty,
            order_type, COALESCE(profit_loss_amt, 0), COALESCE(paid_tax, 0), COALESCE(paid_fee, 0)
        FROM "stockOrderComplete_stock_order_complete"
        WHERE acct_no = %s
        AND order_dt = %s
    """, (str(acct_no), today_str))
    result_400 = cur400.fetchall()
    cur400.close()

    # value : (체결수량, 잔여수량, 주문유형, 실현손익, 세금, 수수료)
    order_commplete_map = {
        (str(acct_no), today_str, str(int(row[0])), str(int(row[1])) if row[1] != "" else ""):
            (int(row[2]), int(row[3]), str(row[4] or ''), int(row[5]), int(row[6]), int(row[7]))
        for row in result_400
    }

    for item in order_complete_list:
        key1 = (item['계좌번호'], item['종목명'])

        if key1 in balance_map:
            item['보유단가'] = balance_map[key1]['보유단가']
            item['보유수량'] = balance_map[key1]['보유수량']
        else:
            item['보유단가'] = 0
            item['보유수량'] = 0

        key2 = (str(item['계좌번호']), item['주문일자'], str(int(item['주문번호'])), str(int(item['원주문번호'])) if item['원주문번호'] != "" else "")
        new_complete_qty = int(item['체결수량'])
        new_remain_qty = int(item['잔여수량'])

        cur600 = conn.cursor()

        if key2 not in order_commplete_map:
            if float(item['보유단가']) > 0 and int(item['보유수량']) > 0:
                cur600.execute("""
                    INSERT INTO "stockOrderComplete_stock_order_complete" (
                        acct_no, order_dt, order_tmd, name, order_no, org_order_no,
                        total_complete_amt, order_type, order_price, order_amount,
                        total_complete_qty, remain_qty, hold_price, hold_vol,
                        profit_loss_rate, profit_loss_amt, paid_tax, paid_fee, excg_dvsn, last_chg_date
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, now())
                """, (
                    acct_no, item['주문일자'], item['주문시각'], item['종목명'],
                    str(int(item['주문번호'])),
                    str(int(item['원주문번호'])) if item['원주문번호'] != "" else "",
                    int(item['체결금액']), item['주문유형'],
                    int(item['체결단가']) if int(item['체결단가']) > 0 else int(item['주문단가']),
                    int(item['주문수량']), new_complete_qty, new_remain_qty,
                    item['보유단가'], item['보유수량'],
                    Decimal(item['pfls_rate']), int(item['pfls_amt']),
                    int(item['paid_tax']), int(item['paid_fee']), item['excg_dvsn']
                ))

                conn.commit()

            else:
                if new_complete_qty > 0:
                    if item['원주문번호'] != "":
                        cur401 = conn.cursor()
                        cur401.execute("""
                            SELECT hold_price FROM "stockOrderComplete_stock_order_complete" A
                            WHERE acct_no = %s AND order_no = %s AND order_dt = %s
                        """, (str(acct_no), str(int(item['원주문번호'])), today_str))
                        result_one41 = cur401.fetchone()
                        cur401.close()

                        if result_one41:
                            hold_price = float(result_one41[0])
                        else:
                            hold_price = 0
                    else:
                        hold_price = round((int(item['체결금액']) - int(item['pfls_amt']) - int(item['paid_tax']) - int(item['paid_fee'])) / new_complete_qty)

                    cur600.execute("""
                        INSERT INTO "stockOrderComplete_stock_order_complete" (
                            acct_no, order_dt, order_tmd, name, order_no, org_order_no,
                            total_complete_amt, order_type, order_price, order_amount,
                            total_complete_qty, remain_qty, hold_price, hold_vol,
                            profit_loss_rate, profit_loss_amt, paid_tax, paid_fee, excg_dvsn, last_chg_date
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, now())
                    """, (
                        acct_no, item['주문일자'], item['주문시각'], item['종목명'],
                        str(int(item['주문번호'])),
                        str(int(item['원주문번호'])) if item['원주문번호'] != "" else "",
                        int(item['체결금액']), item['주문유형'],
                        int(item['체결단가']) if int(item['체결단가']) > 0 else int(item['주문단가']),
                        int(item['주문수량']), new_complete_qty, new_remain_qty,
                        hold_price, new_complete_qty,
                        Decimal(item['pfls_rate']), int(item['pfls_amt']),
                        int(item['paid_tax']), int(item['paid_fee']), item['excg_dvsn']
                    ))

                    conn.commit()

        else:
            old_complete_qty, old_remain_qty, old_order_type, old_pfls_amt, old_paid_tax, old_paid_fee = order_commplete_map[key2]

            # 최초 저장 시 기간별손익 조회 실패(타임아웃/무응답)로 매도 체결행의 손익·세금·수수료가 0으로 저장된 경우
            # 체결수량 변동이 없어도 손익 조회 성공 시 재보정 (전량매도 종목은 hold_price 도 재계산)
            _pnl_missing = (new_complete_qty > 0 and '매도' in old_order_type
                            and old_pfls_amt == 0 and old_paid_tax == 0 and old_paid_fee == 0)
            _pnl_fixable = _pnl_missing and (int(item['pfls_amt']) != 0 or int(item['paid_tax']) != 0 or int(item['paid_fee']) != 0)
            _qty_changed = new_complete_qty != int(old_complete_qty) or new_remain_qty != int(old_remain_qty)

            if _pnl_fixable and not _qty_changed and not (float(item['보유단가']) > 0 and int(item['보유수량']) > 0) and item['원주문번호'] == "":
                _fix_hold_price = round((int(item['체결금액']) - int(item['pfls_amt']) - int(item['paid_tax']) - int(item['paid_fee'])) / new_complete_qty)
                cur600.execute("""
                    UPDATE "stockOrderComplete_stock_order_complete"
                    SET hold_price = %s, profit_loss_rate = %s, profit_loss_amt = %s,
                        paid_tax = %s, paid_fee = %s, last_chg_date = now()
                    WHERE acct_no = %s AND order_dt = %s AND order_no = %s
                """, (
                    _fix_hold_price, Decimal(item['pfls_rate']), int(item['pfls_amt']),
                    int(item['paid_tax']), int(item['paid_fee']),
                    acct_no, item['주문일자'], str(int(item['주문번호']))
                ))
                conn.commit()
                print(f"[{acct_no}] {item['종목명']} 주문번호:{int(item['주문번호'])} 손익 재보정 (hold_price:{_fix_hold_price}, 손익:{int(item['pfls_amt'])})")

            elif _qty_changed or _pnl_fixable:

                if float(item['보유단가']) > 0 and int(item['보유수량']) > 0:
                    cur600.execute("""
                        UPDATE "stockOrderComplete_stock_order_complete"
                        SET order_price = %s, total_complete_qty = %s, remain_qty = %s,
                            total_complete_amt = %s, hold_price = %s, hold_vol = %s,
                            profit_loss_rate = %s, profit_loss_amt = %s,
                            paid_tax = %s, paid_fee = %s, last_chg_date = now()
                        WHERE acct_no = %s AND order_dt = %s AND order_no = %s
                    """, (
                        int(item['체결단가']) if int(item['체결단가']) > 0 else int(item['주문단가']),
                        new_complete_qty, new_remain_qty, int(item['체결금액']),
                        item['보유단가'], item['보유수량'],
                        Decimal(item['pfls_rate']), int(item['pfls_amt']),
                        int(item['paid_tax']), int(item['paid_fee']),
                        acct_no, item['주문일자'], str(int(item['주문번호']))
                    ))
                else:
                    cur600.execute("""
                        UPDATE "stockOrderComplete_stock_order_complete"
                        SET order_price = %s, total_complete_qty = %s, remain_qty = %s,
                            total_complete_amt = %s, profit_loss_rate = %s, profit_loss_amt = %s,
                            paid_tax = %s, paid_fee = %s, last_chg_date = now()
                        WHERE acct_no = %s AND order_dt = %s AND order_no = %s
                    """, (
                        int(item['체결단가']) if int(item['체결단가']) > 0 else int(item['주문단가']),
                        new_complete_qty, new_remain_qty, int(item['체결금액']),
                        Decimal(item['pfls_rate']), int(item['pfls_amt']),
                        int(item['paid_tax']), int(item['paid_fee']),
                        acct_no, item['주문일자'], str(int(item['주문번호']))
                    ))

                conn.commit()

        cur600.close()

def process_account(nick):
    """계좌별 독립 DB 연결로 병렬 처리"""
    conn = db.connect(conn_string)
    try:
        ac = account(nick, conn)
        acct_no = ac['acct_no']
        access_token = ac['access_token']
        app_key = ac['app_key']
        app_secret = ac['app_secret']
        # 텔레그램 전송 대상 : fnguidePerformbot(kwphills75) 봇/채팅으로 통일 (계좌별 봇 미사용)
        token, chat_id = get_trading_alert_target()

        # Bot 인스턴스를 계좌당 1회만 생성
        updater = Updater(token=token, use_context=True)
        bot = updater.bot

        cur_time = datetime.now().strftime("%H%M")

        # 시장비율 초과(excess) 매도수량 배분 시 sell_priority 산정용 차트점수 strength 함수 (계좌당 캐시 1회 생성)
        _strength_cache = {}
        _strength_fn = _make_strength_fn(access_token, app_key, app_secret, _strength_cache)

        balance_proc(access_token, app_key, app_secret, acct_no, conn)

        # 보유정보 조회
        cur03 = conn.cursor()
        cur03.execute("""
            SELECT 
                A.code, 
                A.name, 
                A.sign_resist_price, 
                A.sign_support_price, 
                A.end_target_price, 
                A.end_loss_price, 
                A.purchase_amount,
                (SELECT 1 FROM trail_signal_recent WHERE acct_no = %s AND trail_day = TO_CHAR(now(), 'YYYYMMDD') AND code = '0001' AND trail_signal_code = '02') AS market_dead,
                (SELECT 1 FROM trail_signal_recent WHERE acct_no = %s AND trail_day = TO_CHAR(now(), 'YYYYMMDD') AND code = '0001' AND trail_signal_code = '04') AS market_over,
                CASE WHEN cast(A.purchase_amount AS INTEGER) > 0
                        THEN (SELECT B.low_price FROM dly_stock_balance B WHERE A.code = B.code AND A.acct_no = cast(B.acct AS INTEGER) AND B.dt = TO_CHAR(get_previous_business_day(now()::date), 'YYYYMMDD'))
                        ELSE null END AS low_price,
                (SELECT 1 FROM trail_signal_recent WHERE acct_no = %s AND trail_day = TO_CHAR(now(), 'YYYYMMDD') AND code = A.code AND trail_signal_code = '07') AS regist_over,
                (SELECT 1 FROM trail_signal_recent WHERE acct_no = %s AND trail_day = TO_CHAR(now(), 'YYYYMMDD') AND code = A.code AND trail_signal_code = '09') AS target_over,
                COALESCE(NULLIF(A.trading_plan, ''), 'as'), 
                COALESCE(A.safe_margin_sum, 0),
                A.purchase_price,
                A.purchase_sum,
                F.prvs_rcdl_excc_amt,
                F.market_ratio,
                F.kospi_short,
                F.kosdak_short,
                (SELECT COALESCE(SUM(S.eval_sum), 0)
                 FROM "stockBalance_stock_balance" S
                 WHERE S.acct_no = A.acct_no AND S.proc_yn = 'Y'
                   AND (S.trading_plan IS NULL OR S.trading_plan NOT IN ('i'))
                ) AS filtered_scts_evlu,
                A.eval_sum
            FROM "stockBalance_stock_balance" A
            LEFT JOIN "stockFundMng_stock_fund_mng" F ON F.acct_no = A.acct_no
            WHERE A.acct_no = %s AND A.proc_yn = 'Y' AND (A.trading_plan IS NULL OR A.trading_plan NOT IN ('i')) AND A.purchase_amount > 0
        """, (str(acct_no), str(acct_no), str(acct_no), str(acct_no), str(acct_no)))
        result_three = cur03.fetchall()
        cur03.close()

        market_ratio_v = None
        kospi_short_v = None
        kosdak_short_v = None
        u_prvs_rcdl_excc_amt = 0
        filtered_scts_evlu = 0
        market_ratio_excess = 0
        if result_three:
            _r0 = result_three[0]
            u_prvs_rcdl_excc_amt = int(_r0[16])   if _r0[16] is not None else 0
            market_ratio_v       = float(_r0[17]) if _r0[17] is not None else None
            kospi_short_v        = _r0[18]
            kosdak_short_v       = _r0[19]
            filtered_scts_evlu   = int(_r0[20])   if _r0[20] is not None else 0
            # 시장비율(market_ratio) 허용 금액 대비 트레이딩 매입금액(평가금액) 초과분
            # base=현금+평가금액, target=base*market_ratio/100
            market_ratio_excess  = total_excess(u_prvs_rcdl_excc_amt, filtered_scts_evlu, market_ratio_v)

        for i in result_three:
            a = ""
            try:
                time.sleep(0.3)
                a = inquire_price(access_token, app_key, app_secret, i[0])
            except Exception as ex:
                print(f"현재가 시세 에러 : [{i[0]}] {ex}")
            if not a:
                continue
            if int(a['stck_hgpr']) == 0 or int(a['stck_lwpr']) == 0 or int(a['stck_prpr']) == 0:
                continue

            mkt_name = a.get('rprs_mrkt_kor_name') or ''
            mkt_upper = mkt_name.upper()
            # 영문: KOSPI, KOSPI200 → KOSPI / KSQ150, KOSDAQ → KOSDAQ
            # 한글: 코스피, 코스피200 → KOSPI / 코스닥, KSQ150 → KOSDAQ
            mkt = 'KOSPI' if ('ETF' in mkt_upper or 'KOSPI' in mkt_upper or '코스피' in mkt_name) else 'KOSDAQ'

            short_market_signal = 'U'
            if mkt == 'KOSPI' and kospi_short_v == '02':
                short_market_signal = 'D'
            elif mkt == 'KOSDAQ' and kosdak_short_v == '02':
                short_market_signal = 'D'

            # trading_plan = 'h'(홀딩) / 'e'(정리) 보유종목 매도 처리
            #  - 'h' 의 지지가(sign_support_price) 이탈은 매도하지 않고 아래 '08' {지지가 이탈} 신호알림만 전송
            #  - 당일 매매추적(trading_trail) trail_tp '1','2','L' (basic_qty > 0) 종목은 kis_trading_trail_vol_state.py 가 처리 → 건너뜀
            #  ② 기준가 이탈 : 09:10 ~ 15:20 (1월 4일 10:10 ~, 11월 19일 수능일 10:10 ~ 16:20)
            #     - 'h' : 매입단가(purchase_price) 이탈 / 'e' : 이탈가(sign_support_price) 이탈
            #     당일 최초 1회만 기존 매도주문 취소 후 이탈 시점 10분봉 고가(고가 <= 기준가이면 기준가)로 지정가 대기 매도
            #     → 이후 주문가 고정 (trail_signal '11' 기록으로 재주문 방지)
            #  ③ 동시호가 오종전저 ('h', 'e') : 15:21 ~ 15:29 (수능일 16:21 ~ 16:29), trail closing_auction_prevlow_sell 과 동일 기준
            #     예상체결가(없으면 현재가) < 전일 저가 AND 예상 거래량(누적 + 예상체결량) > 전일 거래량 50%
            #     → 기존 매도주문 취소 후 보유수량 전량 시장가(01) 매도 (trail_signal '12' 기록으로 재주문 방지)
            _cur_price = int(a['stck_prpr'])
            _pp_amount = int(i[6]) if i[6] is not None else 0
            _pp_price  = float(i[14]) if i[14] is not None else 0
            _support   = int(i[3]) if i[3] else 0
            # ② 기준가 : 'h' 매입단가 / 'e' 이탈가(지지가)
            if i[12] == 'e':
                _brk_price, _brk_name, _brk_label, _brk_key = _support, '이탈가', '정리대상 이탈가 이탈', 'support_break_e'
            else:
                _brk_price, _brk_name, _brk_label, _brk_key = _pp_price, '매입단가', '매입단가 이탈 손절', 'purchase_break'
            _now_hm    = datetime.now().strftime('%H%M')
            _is_csat   = today.endswith('1119')
            _start_hm  = '1010' if (today.endswith('0104') or _is_csat) else '0910'
            _end_hm    = '1620' if _is_csat else '1520'
            _auc_start, _auc_end = ('1621', '1630') if _is_csat else ('1521', '1530')
            _in_session = _pp_amount > 0 and _start_hm <= _now_hm < _end_hm
            _in_auction = _pp_amount > 0 and _auc_start <= _now_hm < _auc_end

            # 당일 매매추적 중인 종목 여부 (조회 실패 시 중복 주문 방지를 위해 추적 중으로 간주)
            _trail_owned = False
            if i[12] in ('h', 'e') and (_in_session or _in_auction):
                try:
                    with conn.cursor() as cur_tt:
                        cur_tt.execute("""
                            SELECT 1 FROM public.trading_trail
                            WHERE acct_no = %s AND code = %s AND trail_day = %s
                              AND trail_tp IN ('1', '2', 'L') AND COALESCE(basic_qty, 0) > 0
                            LIMIT 1
                        """, (str(acct_no), i[0], today))
                        _trail_owned = cur_tt.fetchone() is not None
                except Exception as _tte:
                    conn.rollback()
                    _trail_owned = True
                    print(f"매매추적 조회 에러 → 매도 미처리: {i[1]}[{i[0]}] {_tte}")
                if _trail_owned:
                    print(f"매매추적(trail_tp 1/2/L) 대상 → kis_trading_trail_vol_state 처리, 매도 건너뜀: {i[1]}[{i[0]}]")

            if i[12] in ('h', 'e') and _in_session and not _trail_owned and _brk_price > 0 and _cur_price < _brk_price:
                try:
                    with conn.cursor() as cur_ts:
                        cur_ts.execute("""
                            SELECT 1 FROM trail_signal
                            WHERE acct = %s AND code = %s AND trail_day = %s AND trail_signal_code = '11'
                        """, (str(acct_no), i[0], today))
                        _pp_ordered = cur_ts.fetchone() is not None

                    # 당일 기준가 이탈 주문을 이미 낸 경우 : 처음 주문가 고정 (취소/재주문 하지 않음)
                    if not _pp_ordered:
                        # 이탈 시점 10분봉(현재 10분 구간)의 고가 = 1분봉 stck_hgpr 최대값
                        _now_dt = datetime.now()
                        _c10_start = _now_dt.replace(minute=(_now_dt.minute // 10) * 10, second=0, microsecond=0).strftime('%H%M%S')
                        _c10_highs = [
                            int(float(cd['stck_hgpr']))
                            for cd in fetch_candles_with_base(access_token, app_key, app_secret, i[0], _now_dt)
                            if cd['stck_cntg_hour'] >= _c10_start
                        ]
                        if not _c10_highs:
                            raise ValueError("10분봉 고가 조회 실패")
                        _sell_price = max(_c10_highs)
                        # 10분봉 고가가 기준가(매입단가/이탈가) 이하이면 기준가(호가단위 올림)로 매도
                        if _sell_price <= _brk_price:
                            _sell_price = ceil_to_tick(_brk_price)

                        _cancel_ok, _cancel_cnt = cancel_open_sell_orders(access_token, app_key, app_secret, acct_no, i[0], i[1])
                        if not _cancel_ok:
                            try:
                                send_once(bot, chat_id,
                                          f"[{_brk_label}-{i[1]}[<code>{i[0]}</code>]] 기존 매도주문 취소 실패로 매도주문 미처리",
                                          'holding_item', dedup_key=f"{i[0]}:{_brk_key}:cancel_fail",
                                          parse_mode='HTML')
                            except Exception as te:
                                print(f"텔레그램 발송 실패: {te}")
                        else:
                            if _cancel_cnt:
                                time.sleep(0.5)
                            c = order_cash(False, access_token, app_key, app_secret, str(acct_no), i[0], "00", str(_pp_amount), str(_sell_price))
                            if c and c.get('ODNO'):
                                _pp_sig_name = format(int(_brk_price), ',d') + "원 {" + _brk_name + " 이탈}"
                                _pp_rec = [today, cur_time, '11', _pp_sig_name, i[0], i[1], _cur_price, int(a['stck_hgpr']), int(a['stck_lwpr']),
                                           int(a['acml_vol']), a['prdy_vrss_vol_rate'], datetime.now(), _pp_amount, _pp_amount * _sell_price]
                                with conn.cursor() as cur_ts:
                                    cur_ts.execute("""
                                        INSERT INTO trail_signal(acct, trail_day, trail_time, trail_signal_code, trail_signal_name, code, name, current_price, high_price, low_price, volumn, volumn_rate, cdate, sell_plan_qty, sell_plan_amt)
                                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                                    """, [str(acct_no)] + _pp_rec)
                                    cur_ts.execute("""
                                        INSERT INTO trail_signal_hist(acct, trail_day, trail_time, trail_signal_code, trail_signal_name, code, name, current_price, high_price, low_price, volumn, volumn_rate, cdate, sell_plan_qty, sell_plan_amt)
                                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                                    """, [acct_no] + _pp_rec)
                                conn.commit()
                                print(f"{_brk_label} 매도주문 완료: {i[1]}[{i[0]}] {_pp_amount}주 @ {_sell_price}")
                                try:
                                    send_once(
                                        bot, chat_id,
                                        (f"[{_brk_label} 매도주문-{i[1]}[<code>{i[0]}</code>]] 현재가 : {_cur_price:,}원, "
                                         f"{_brk_name} : {int(_brk_price):,}원, 매입단가 : {int(_pp_price):,}원, 매도가 : {_sell_price:,}원, 매도량 : {_pp_amount:,}주, "
                                         f"기존주문취소 : {_cancel_cnt}건, 주문번호 : <code>{int(c['ODNO'])}</code>"),
                                        'holding_item', dedup_key=f"{i[0]}:{_brk_key}:sell_order",
                                        parse_mode='HTML')
                                except Exception as te:
                                    print(f"텔레그램 발송 실패: {te}")
                            else:
                                print(f"{_brk_label} 매도주문 실패: {i[1]}[{i[0]}] {c}")
                except Exception as _ppe:
                    print(f"{_brk_label} 매도주문 에러: {i[1]}[{i[0]}] {_ppe}")

            elif i[12] in ('h', 'e') and _in_auction and not _trail_owned:
                _auc_label = '정리대상' if i[12] == 'e' else '홀딩대상'
                try:
                    with conn.cursor() as cur_ts:
                        cur_ts.execute("""
                            SELECT 1 FROM trail_signal
                            WHERE acct = %s AND code = %s AND trail_day = %s AND trail_signal_code = '12'
                        """, (str(acct_no), i[0], today))
                        _auc_ordered = cur_ts.fetchone() is not None

                    if not _auc_ordered:
                        _prev = get_prev_day_low_vol(access_token, app_key, app_secret, i[0])
                        if not _prev or not _prev['low_price']:
                            print(f"{_auc_label} 동시호가 오종전저 - 전일 일봉 없음 → 건너뜀: {i[1]}[{i[0]}]")
                        else:
                            _prev_low, _prev_vol = _prev['low_price'], _prev['volume']
                            _q = get_closing_auction_quote(access_token, app_key, app_secret, i[0])
                            _close_est = _q['antc_cnpr'] if _q['antc_cnpr'] > 0 else _q['stck_prpr']
                            _vol_est   = _q['acml_vol'] + _q['antc_vol']
                            _src       = '예상체결가' if _q['antc_cnpr'] > 0 else '현재가'
                            if _close_est <= 0:
                                print(f"{_auc_label} 동시호가 오종전저 - 예상체결가·현재가 조회 실패 → 다음 실행 시 재시도: {i[1]}[{i[0]}]")
                            elif _close_est < _prev_low and _vol_est > int(_prev_vol / 2):
                                _cancel_ok, _cancel_cnt = cancel_open_sell_orders(access_token, app_key, app_secret, acct_no, i[0], i[1])
                                if not _cancel_ok:
                                    try:
                                        send_once(bot, chat_id,
                                                  f"[{_auc_label} 동시호가 오종전저-{i[1]}[<code>{i[0]}</code>]] 기존 매도주문 취소 실패로 매도주문 미처리",
                                                  'holding_item', dedup_key=f"{i[0]}:closing_prevlow:cancel_fail",
                                                  parse_mode='HTML')
                                    except Exception as te:
                                        print(f"텔레그램 발송 실패: {te}")
                                else:
                                    if _cancel_cnt:
                                        time.sleep(0.5)
                                    c = order_cash(False, access_token, app_key, app_secret, str(acct_no), i[0], "01", str(_pp_amount), "0")
                                    if c and c.get('ODNO'):
                                        _auc_sig_name = format(_prev_low, ',d') + "원 {오종전저}"
                                        _auc_rec = [today, cur_time, '12', _auc_sig_name, i[0], i[1], _close_est, int(a['stck_hgpr']), int(a['stck_lwpr']),
                                                    _vol_est, a['prdy_vrss_vol_rate'], datetime.now(), _pp_amount, _pp_amount * _close_est]
                                        with conn.cursor() as cur_ts:
                                            cur_ts.execute("""
                                                INSERT INTO trail_signal(acct, trail_day, trail_time, trail_signal_code, trail_signal_name, code, name, current_price, high_price, low_price, volumn, volumn_rate, cdate, sell_plan_qty, sell_plan_amt)
                                                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                                            """, [str(acct_no)] + _auc_rec)
                                            cur_ts.execute("""
                                                INSERT INTO trail_signal_hist(acct, trail_day, trail_time, trail_signal_code, trail_signal_name, code, name, current_price, high_price, low_price, volumn, volumn_rate, cdate, sell_plan_qty, sell_plan_amt)
                                                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                                            """, [acct_no] + _auc_rec)
                                        conn.commit()
                                        print(f"{_auc_label} 동시호가 오종전저 시장가 매도주문 완료: {i[1]}[{i[0]}] {_pp_amount}주")
                                        try:
                                            _rate = round((_close_est / _pp_price - 1) * 100, 2) if _pp_price > 0 else 0
                                            send_once(
                                                bot, chat_id,
                                                (f"[{_auc_label} 동시호가 오종전저 시장가 매도주문-{i[1]}[<code>{i[0]}</code>]] "
                                                 f"{_src} : {_close_est:,}원 < 전일저가 : {_prev_low:,}원, "
                                                 f"예상거래량 : {_vol_est:,}주 > 전일거래량 50% : {int(_prev_vol / 2):,}주, "
                                                 f"매입단가 : {int(_pp_price):,}원, 매도량 : {_pp_amount:,}주, 수익률 : {_rate:+.2f}%, "
                                                 f"기존주문취소 : {_cancel_cnt}건, 주문번호 : <code>{int(c['ODNO'])}</code>"),
                                                'holding_item', dedup_key=f"{i[0]}:closing_prevlow:sell_order",
                                                parse_mode='HTML')
                                        except Exception as te:
                                            print(f"텔레그램 발송 실패: {te}")
                                    else:
                                        print(f"{_auc_label} 동시호가 오종전저 매도주문 실패: {i[1]}[{i[0]}] {c}")
                except Exception as _ace:
                    print(f"{_auc_label} 동시호가 오종전저 매도 에러: {i[1]}[{i[0]}] {_ace}")

            signals = []

            if i[2] is not None and i[2] > 0 and int(a['stck_prpr']) > i[2]:
                sa = i[6] if i[6] is not None else 0
                signals.append({'code': '07',
                                'name': format(int(i[2]), ',d') + "원 {저항가 돌파}",
                                'sell_amount': sa,
                                'sell_sum': int(a['stck_prpr']) * sa if sa else 0})

            if i[3] is not None and i[3] > 0 and int(a['stck_prpr']) < i[3]:
                sa = i[6] if i[6] is not None else 0
                signals.append({'code': '08',
                                'name': format(int(i[3]), ',d') + "원 {지지가 이탈}",
                                'sell_amount': sa,
                                'sell_sum': int(a['stck_prpr']) * sa if sa else 0})

            if i[4] is not None and i[4] > 0 and int(a['stck_hgpr']) > i[4]:
                sa = i[6] if i[6] is not None else 0
                signals.append({'code': '09',
                                'name': format(int(i[4]), ',d') + "원 {최종목표가 돌파}",
                                'sell_amount': sa,
                                'sell_sum': int(a['stck_prpr']) * sa if sa else 0})

            if i[5] is not None and i[5] > 0 and int(a['stck_lwpr']) < i[5]:
                sa = i[6] if i[6] is not None else 0
                signals.append({'code': '10',
                                'name': format(int(i[5]), ',d') + "원 {최종이탈가 이탈}",
                                'sell_amount': sa,
                                'sell_sum': int(a['stck_prpr']) * sa if sa else 0})

            breakout_signals  = [s for s in signals if s['code'] in ('07', '09')]
            breakdown_signals = [s for s in signals if s['code'] in ('08', '10')]
            if len(breakout_signals) >= 2:
                print(f"[다중돌파] {i[1]}: " + ", ".join(s['name'] for s in breakout_signals))
            if len(breakdown_signals) >= 2:
                print(f"[다중이탈] {i[1]}: " + ", ".join(s['name'] for s in breakdown_signals))

            for sig in signals:
                trail_signal_code = sig['code']
                trail_signal_name = sig['name']
                n_sell_amount     = sig['sell_amount']
                n_sell_sum        = sig['sell_sum']
                sell_plan_amount  = format(int(n_sell_amount), ',d') if n_sell_amount else ""

                # 오늘 동일 신호코드가 이미 기록된 경우 스킵
                cur04 = conn.cursor()
                cur04.execute("""
                    SELECT TS.trail_signal_code FROM trail_signal TS
                    WHERE TS.acct = %s AND TS.code = %s AND TS.trail_day = TO_CHAR(now(), 'YYYYMMDD')
                    AND TS.trail_signal_code = %s
                """, (str(acct_no), i[0], trail_signal_code))
                result_four = cur04.fetchall()
                cur04.close()

                if len(result_four) > 0:
                    continue

                try:
                    print("종목명 : " + i[1] + " 추적신호 : " + trail_signal_name)
                    sig_price = int(a['stck_prpr'])
                    if n_sell_amount > 0:
                        telegram_text = (f"{i[1]}[<code>{i[0]}</code>] : {trail_signal_name}, 고가 : {format(int(a['stck_hgpr']), ',d')}원, 저가 : {format(int(a['stck_lwpr']), ',d')}원, 현재가 : {format(sig_price, ',d')}원, 거래량 : {format(int(a['acml_vol']), ',d')}주, 거래대비 : {a['prdy_vrss_vol_rate']}, 매도량 : {sell_plan_amount}주, 매도금액 : {format(int(n_sell_sum), ',d')}원")
                        # 전량매도 버튼(signal_sell_) 미사용 : 통합 봇에서는 콜백 처리 불가
                        send_once(bot, chat_id, telegram_text, 'holding_item',
                                  dedup_key=f"{i[0]}:signal:{trail_signal_code}",
                                  parse_mode='HTML')
                    else:
                        telegram_text = i[1] + "[<code>" + i[0] + "</code>] : " + trail_signal_name + ", 고가 : " + format(int(a['stck_hgpr']), ',d') + "원, 저가 : " + format(int(a['stck_lwpr']), ',d') + "원, 현재가 : " + format(sig_price, ',d') + "원, 거래량 : " + format(int(a['acml_vol']), ',d') + "주, 거래대비 : " + a['prdy_vrss_vol_rate']
                        send_once(bot, chat_id, telegram_text, 'holding_item',
                                  dedup_key=f"{i[0]}:signal:{trail_signal_code}",
                                  parse_mode='HTML')
                except Exception as te:
                    print(f"텔레그램 발송 실패: {te}")

                cur20 = conn.cursor()
                insert_query0 = "with upsert as (update trail_signal set trail_time = %s, name = %s, current_price = %s, high_price = %s, low_price = %s, volumn = %s, volumn_rate = %s, cdate = %s, sell_plan_qty = %s, sell_plan_amt = %s where acct = %s and trail_day = %s and code = %s and trail_signal_code = %s returning * ) insert into trail_signal(acct, trail_day, trail_time, trail_signal_code, trail_signal_name, code, name, current_price, high_price, low_price, volumn, volumn_rate, cdate, sell_plan_qty, sell_plan_amt) select %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s where not exists(select * from upsert);"
                record_to_insert0 = ([cur_time, i[1], int(a['stck_prpr']), int(a['stck_hgpr']), int(a['stck_lwpr']), int(a['acml_vol']), a['prdy_vrss_vol_rate'], datetime.now(), int(n_sell_amount), int(n_sell_sum), str(acct_no), today, i[0], trail_signal_code, str(acct_no), today, cur_time, trail_signal_code, trail_signal_name, i[0], i[1], int(a['stck_prpr']), int(a['stck_hgpr']), int(a['stck_lwpr']), int(a['acml_vol']), a['prdy_vrss_vol_rate'], datetime.now(), int(n_sell_amount), int(n_sell_sum)])
                cur20.execute(insert_query0, record_to_insert0)

                cur2 = conn.cursor()
                insert_query = "insert into trail_signal_hist(acct, trail_day, trail_time, trail_signal_code, trail_signal_name, code, name, current_price, high_price, low_price, volumn, volumn_rate, cdate, sell_plan_qty, sell_plan_amt) values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
                record_to_insert = ([acct_no, today, cur_time, trail_signal_code, trail_signal_name, i[0], i[1], int(a['stck_prpr']), int(a['stck_hgpr']), int(a['stck_lwpr']), int(a['acml_vol']), a['prdy_vrss_vol_rate'], datetime.now(), int(n_sell_amount), int(n_sell_sum)])
                cur2.execute(insert_query, record_to_insert)
                conn.commit()
                cur20.close()
                cur2.close()

            # ② sleep(3) → sleep(0.5) 로 단축
            time.sleep(0.5)

    except Exception as e:
        print(f"[{nick}] Error holding item : {e}")
    finally:
        conn.close()


# 휴일정보 조회 (임시 연결 사용 — 스레드 진입 전 단일 실행)
_conn_check = db.connect(conn_string)
try:
    _cur0 = _conn_check.cursor()
    _cur0.execute("SELECT name FROM stock_holiday WHERE holiday = %s", (today,))
    _holiday = _cur0.fetchone()
    _cur0.close()
finally:
    _conn_check.close()

nickname_list = ['chichipa', 'phills2', 'phills75', 'yh480825', 'phills13', 'phills15', 'mamalong', 'honeylong', 'worry106']

# 휴일이 아닌 경우
if _holiday is None:

    # ① 9개 계좌 병렬 처리
    with ThreadPoolExecutor(max_workers=len(nickname_list)) as executor:
        futures = {executor.submit(process_account, nick): nick for nick in nickname_list}
        for future in as_completed(futures):
            nick = futures[future]
            try:
                future.result()
            except Exception as e:
                print(f"[{nick}] 계좌 최종 오류: {e}")

else:
    print("Today is Holiday")
