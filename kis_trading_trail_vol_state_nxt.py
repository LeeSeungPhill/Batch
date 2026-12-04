from datetime import datetime
from dateutil.relativedelta import relativedelta
from datetime import timedelta
import requests
import pandas as pd
import psycopg2 as db
import json
import time
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import time as dt_time
import kis_api_resp as resp
from telegram import Bot, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import Updater
from telegram_sender import send_once, get_trading_alert_target

BASE_URL = "https://openapi.koreainvestment.com:9443"

# PostgreSQL 연결 설정
# conn_string = "dbname='fund_risk_mng' host='localhost' port='5432' user='postgres' password='sktl2389!1'"
conn_string = "dbname='fund_risk_mng' host='192.168.50.81' port='5432' user='postgres' password='asdf1234'"

today = datetime.now().strftime("%Y%m%d")
# today = '20260227'

# 일봉 데이터 캐시(장중 불변 데이터 - 종목코드 기준)
_daily_cache_lock = threading.Lock()
_daily_chart_full_cache = {}    # {stock_code: [daily_data]}
_prev_day_info_cache = {}       # {(stock_code, trade_date): {low_price, hight_price, ...}}


# 인증처리
def auth(APP_KEY, APP_SECRET):

    # 인증처리
    headers = {"content-type":"application/json"}
    body = {"grant_type":"client_credentials",
            "appkey":APP_KEY,
            "appsecret":APP_SECRET}
    PATH = "oauth2/tokenP"
    URL = f"{BASE_URL}/{PATH}"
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

# 일별주문체결조회
def get_my_complete(access_token, app_key, app_secret, acct_no, code, order_no):

    headers = {"Content-Type": "application/json",
               "authorization": f"Bearer {access_token}",
               "appKey": app_key,
               "appSecret": app_secret,
               "tr_id": "TTTC0081R",                            # (3개월이내) TTTC0081R, (3개월이전) CTSC9215R
               "custtype": "P"}
    params = {
            'CANO': acct_no,                                    # 종합계좌번호 계좌번호 체계(8-2)의 앞 8자리
            'ACNT_PRDT_CD':"01",                                # 계좌상품코드 계좌번호 체계(8-2)의 뒤 2자리
            'SORT_DVSN': "01",                                  # 00: 최근 순, 01: 과거 순, 02: 최근 순
            'INQR_STRT_DT': datetime.now().strftime('%Y%m%d'),  # 조회시작일(8자리)
            'INQR_END_DT': datetime.now().strftime('%Y%m%d'),   # 조회종료일(8자리)
            # 'INQR_STRT_DT': "20250522",  # 조회시작일(8자리)
            # 'INQR_END_DT': "20250522",   # 조회종료일(8자리)
            'SLL_BUY_DVSN_CD': "00",                            # 매도매수구분코드 00 : 전체 / 01 : 매도 / 02 : 매수
            'PDNO': code,                                       # 종목번호(6자리) ""공란입력 시, 전체
            'ORD_GNO_BRNO': "",                                 # 주문채번지점번호 ""공란입력 시, 전체
            'ODNO': order_no,                                   # 주문번호 ""공란입력 시, 전체
            'CCLD_DVSN': "00",                                  # 체결구분 00 전체, 01 체결, 02 미체결
            'INQR_DVSN': "01",                                  # 조회구분 00 역순, 01 정순
            'INQR_DVSN_1': "",                                  # 조회구분1 없음: 전체, 1: ELW, 2: 프리보드
            'INQR_DVSN_3': "00",                                # 조회구분3 00 전체, 01 현금, 02 신용, 03 담보, 04 대주, 05 대여, 06 자기융자신규/상환, 07 유통융자신규/상환
            'EXCG_ID_DVSN_CD': "KRX",                           # 거래소ID구분코드 KRX : KRX, NXT : NXT, SOR (Smart Order Routing) : SOR, ALL : 전체
            'CTX_AREA_NK100': "",
            'CTX_AREA_FK100': ""
    }
    PATH = "uapi/domestic-stock/v1/trading/inquire-daily-ccld"
    URL = f"{BASE_URL}/{PATH}"

    try:
        res = requests.get(URL, headers=headers, params=params, verify=False, timeout=10)
        ar = resp.APIResp(res)

        # 응답에 output1이 있는지 확인
        body = ar.getBody()
        return body.output1 if hasattr(body, 'output1') else []

    except Exception as e:
        print("일별주문체결조회 중 오류 발생:", e)
        return []

# 주식주문(정정취소)
def order_cancel_revice(access_token, app_key, app_secret, acct_no, cncl_dv, order_no, order_qty, order_price):

    headers = {"Content-Type": "application/json",
               "authorization": f"Bearer {access_token}",
               "appKey": app_key,
               "appSecret": app_secret,
               "tr_id": "TTTC0013U",            # TTTC0013U[실전투자], VTTC0013U[모의투자]
               "custtype": "P"
    }
    params = {
               "CANO": acct_no,
               "ACNT_PRDT_CD": "01",
               "KRX_FWDG_ORD_ORGNO": "06010",
               "ORGN_ODNO": order_no,
               "ORD_DVSN": "41",                # 지정가 : 00, 시장가 : 01, 시간외단일가 : 41
               "RVSE_CNCL_DVSN_CD": cncl_dv,    # 정정 : 01, 취소 : 02
               "ORD_QTY": str(order_qty),
               "ORD_UNPR": str(order_price),
               "QTY_ALL_ORD_YN": "Y",           # 전량 : Y, 일부 : N
               "EXCG_ID_DVSN_CD": "KRX"         # 한국거래소 : KRX, 대체거래소 (넥스트레이드) : NXT, SOR (Smart Order Routing) : SOR
    }
    PATH = "uapi/domestic-stock/v1/trading/order-rvsecncl"
    URL = f"{BASE_URL}/{PATH}"
    res = requests.post(URL, data=json.dumps(params), headers=headers, verify=False, timeout=10)
    ar = resp.APIResp(res)
    if ar.isOK():
        return ar.getBody().output
    else:
        ar.printError()
        return None

# 매도 주문정보 존재시 취소 처리
def sell_order_cancel_proc(access_token, app_key, app_secret, acct_no, code):

    result_msgs = []

    try:
        # 일별주문체결 조회
        output1 = get_my_complete(access_token, app_key, app_secret, acct_no, code, '')

        if len(output1) > 0:

            tdf = pd.DataFrame(output1)
            d = tdf[['odno', 'prdt_name', 'ord_dt', 'ord_tmd', 'orgn_odno', 'sll_buy_dvsn_cd', 'sll_buy_dvsn_cd_name', 'pdno', 'ord_qty', 'ord_unpr', 'avg_prvs', 'cncl_yn', 'tot_ccld_amt', 'tot_ccld_qty', 'rmn_qty', 'cncl_cfrm_qty', 'excg_id_dvsn_cd']]
            order_no = 0

            for i, name in enumerate(d.index):

                # 매도주문 잔여수량 존재시
                if d['sll_buy_dvsn_cd'][i] == "01":

                    # 잔량 존재 AND cncl_yn != 'Y' (Y=취소, 그 외 공백/N 모두 취소 아님으로 처리)
                    if int(d['rmn_qty'][i]) > 0 and d['cncl_yn'][i] != 'Y':
                        order_no = int(d['odno'][i])
                        ord_excg_id = d['excg_id_dvsn_cd'][i] if 'excg_id_dvsn_cd' in d.columns else None

                        # 주문취소
                        c = order_cancel_revice(access_token, app_key, app_secret, acct_no, "02", str(order_no), "0", "0")
                        if c is not None and c['ODNO'] != "":
                            print("매도주문취소 완료")

                        else:
                            print("매도주문취소 실패")
                            msg = f"[{d['prdt_name'][i]}] 매도주문취소 실패"
                            result_msgs.append(msg)

    except Exception as e:
        print('매도주문취소 오류.', e)
        msg = f"[{code}] 매도주문취소 오류 - {str(e)}"
        result_msgs.append(msg)

    final_message = result_msgs if result_msgs else "success"

    return final_message

# 주식주문(현금)
def order_cash(buy_flag, access_token, app_key, app_secret, acct_no, stock_code, order_qty, order_price):

    if buy_flag:
        tr_id = "TTTC0012U"                     #buy : TTTC0012U[실전투자], VTTC0012U[모의투자]
    else:
        tr_id = "TTTC0011U"                     #sell : TTTC0011U[실전투자], VTTC0011U[모의투자]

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
               "ORD_DVSN": "41",                # 지정가 : 00, 시장가 : 01, 시간외단일가 : 41
               "ORD_QTY": order_qty,
               "ORD_UNPR": order_price,         # 시장가 등 주문시, "0"으로 입력
               "EXCG_ID_DVSN_CD": "KRX"         # 한국거래소 : KRX, 대체거래소 (넥스트레이드) : NXT, SOR (Smart Order Routing) : SOR
    }

    PATH = "uapi/domestic-stock/v1/trading/order-cash"
    URL = f"{BASE_URL}/{PATH}"
    res = requests.post(URL, data=json.dumps(params), headers=headers, verify=False, timeout=10)
    ar = resp.APIResp(res)
    if ar.isOK():
        return ar.getBody().output
    else:
        ar.printError()
        return None

# 계좌잔고 조회
def stock_balance(access_token, app_key, app_secret, acct_no, rtFlag):

    headers = {"Content-Type": "application/json",
               "authorization": f"Bearer {access_token}",
               "appKey": app_key,
               "appSecret": app_secret,
               "tr_id": "TTTC8434R"}            # tr_id : TTTC8434R[실전투자], VTTC8434R[모의투자]
    params = {
                "CANO": acct_no,
                'ACNT_PRDT_CD': '01',
                'AFHR_FLPR_YN': 'Y',            # N : KRX정규장종가, X : NXT, Y : KRX+NXT 통합시세
                'OFL_YN': '',                   # 오프라인여부 : 공란(Default)
                'INQR_DVSN': '02',              # 조회구분 : 01 대출일별, 02 종목별
                'UNPR_DVSN': '01',              # 단가구분 : 01 기본값
                'FUND_STTL_ICLD_YN': 'N',       # 펀드결제분포함여부 : Y 포함, N 포함하지 않음
                'FNCG_AMT_AUTO_RDPT_YN': 'N',   # 융자금액자동상환여부 : N 기본값
                'PRCS_DVSN': '01',              # 처리구분 : 00 전일매매포함, 01 전일매매미포함
                'CTX_AREA_FK100': '',
                'CTX_AREA_NK100': ''
    }
    PATH = "uapi/domestic-stock/v1/trading/inquire-balance"
    URL = f"{BASE_URL}/{PATH}"
    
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

def get_kis_daily_chart(
        stock_code: str,
        trade_date: str,
        access_token: str,
        app_key: str,
        app_secret: str,
        market_code: str = "J",           # J:KRX, NX:NXT, UN:통합
        period: str = "D",                # D:최근30거래일, W:최근30주, M:최근30개월
        adjust_price: str = "1",          # 0:수정주가미반영, 1:수정주가반영
        verbose: bool = True              # 출력 제어 옵션
    ):
    url = f"{BASE_URL}/uapi/domestic-stock/v1/quotations/inquire-daily-price"

    headers = {
        "Content-Type": "application/json",
        "authorization": f"Bearer {access_token}",
        "appkey": app_key,
        "appsecret": app_secret,
        "tr_id": "FHKST01010400",
        "custtype": "P"
    }

    params = {
        "FID_COND_MRKT_DIV_CODE": market_code,
        "FID_INPUT_ISCD": stock_code,
        "FID_PERIOD_DIV_CODE": period,
        "FID_ORG_ADJ_PRC": adjust_price,
    }

    for attempt in range(3):
        try:
            res = requests.get(url, headers=headers, params=params, timeout=10)
            data = res.json()
            if data.get('rt_cd') == '1' and attempt < 2:
                time.sleep(1)
                continue
            break
        except Exception as e:
            if attempt < 2:
                time.sleep(0.5 * (attempt + 1))
            else:
                if verbose:
                    print(f"\n⚠️ 일봉 조회 실패 ({stock_code}): {e}")
                return None

    if "output" not in data or not data["output"]:
        if verbose:
            print(f"⛔ 일봉 데이터 없음 ({stock_code}) rt_cd={data.get('rt_cd')}, msg={data.get('msg1', '')}")
        return None

    df = pd.DataFrame(data["output"])
    if df.empty:
        return None

    # 날짜 필터 (YYYYMMDD)
    day_df = df[df["stck_bsop_date"] == trade_date]

    if day_df.empty:
        if verbose:
            print(f"⛔ {trade_date} 일봉 없음")
        return None

    result = {
        "low_price": int(day_df.iloc[0]["stck_lwpr"]),
        "high_price": int(day_df.iloc[0]["stck_hgpr"]),
        "close_price": int(day_df.iloc[0]["stck_clpr"]),
        "volume": int(day_df.iloc[0]["acml_vol"]),
    }

    return result

def get_kis_1min_dailychart(
    stock_code: str,
    trade_date: str,
    trade_time: str,
    access_token: str,
    app_key: str,
    app_secret: str,
    market_code: str = "J",           # J:KRX, NX:NXT, UN:통합
    include_past: str = "Y",          # 과거 데이터 포함
    include_fake_tick: str = "N" ,    # 허봉 제외
    verbose: bool = True              # 출력 제어 옵션
):
    url = f"{BASE_URL}/uapi/domestic-stock/v1/quotations/inquire-time-dailychartprice"

    headers = {
        "Content-Type": "application/json",
        "authorization": f"Bearer {access_token}",
        "appkey": app_key,
        "appsecret": app_secret,
        "tr_id": "FHKST03010230",
        "custtype": "P"
    }

    params = {
        "FID_COND_MRKT_DIV_CODE": market_code,
        "FID_INPUT_ISCD": stock_code,
        "FID_INPUT_DATE_1": trade_date,
        "FID_INPUT_HOUR_1": trade_time,
        "FID_PW_DATA_INCU_YN": include_past,
        "FID_FAKE_TICK_INCU_YN": include_fake_tick
    }

    for attempt in range(3):
        try:
            res = requests.get(url, headers=headers, params=params, timeout=10)
            data = res.json()
            if data.get('rt_cd') == '1' and attempt < 2:
                time.sleep(1)
                continue
            break
        except Exception as e:
            if attempt < 2:
                time.sleep(0.5 * (attempt + 1))
            else:
                if verbose:
                    print(f"\n⚠️ 분봉 조회 실패 ({stock_code}, {trade_time}): {e}")
                return pd.DataFrame()

    if "output2" not in data or not data["output2"]:
        if verbose:
            print(f"⛔ 데이터 없음 ({trade_date} {trade_time})")
        return pd.DataFrame()

    df = pd.DataFrame(data["output2"])
    acml_vol = data.get("output1", {}).get("acml_vol", "0")
    if df.empty:
        return df

    df = df.rename(columns={
        "stck_bsop_date": "일자",
        "stck_cntg_hour": "시간",
        "stck_oprc": "시가",
        "stck_hgpr": "고가",
        "stck_lwpr": "저가",
        "stck_prpr": "종가",
        "cntg_vol": "거래량"
    })

    # 누적 거래량 컬럼 추가
    df["누적거래량"] = acml_vol

    df["시간"] = df["시간"].str[:2] + ":" + df["시간"].str[2:4]
    df = df.sort_values(["일자", "시간"])

    return df[["일자", "시간", "시가", "고가", "저가", "종가", "거래량", "누적거래량"]]

def get_next_completed_1min_dt(dt: datetime) -> datetime:
    """
    dt가 속한 1분봉이 끝난 직후 시각 반환
    """
    # 현재 분의 시작 시각으로 맞춤 (초, 마이크로초 제거)
    base = dt.replace(second=0, microsecond=0)

    # 1분 후가 현재 1분봉이 완료되는 시각
    return base + timedelta(minutes=1)

def get_10min_key(dt: datetime):
    return dt.replace(minute=(dt.minute // 10) * 10, second=0)

def get_completed_10min_key(dt: datetime):
    """
    현재 dt 시점에서 '이미 완성된' 가장 최근 10분봉 시작 시각
    """
    base_minute = (dt.minute // 10) * 10
    return dt.replace(minute=base_minute, second=0, microsecond=0)

def _restore_base_key(start_date, proc_min):
    """
    trail_tp='2' DB 복원 시 기준봉 키 복원 (proc_min이 속한 10분봉)
    - 돌파 직후(proc_min=돌파 분봉): 돌파 10분봉 완성 시점 매도/이탈 감지 스킵
    - 10분봉 완성 처리 후(proc_min=x9분): 해당 봉은 이미 처리되어 재처리 없음 → 영향 없음
    """
    try:
        if not proc_min:
            return None
        _pm = str(proc_min).zfill(6)[:6]
        return get_10min_key(datetime.strptime(str(start_date) + _pm, "%Y%m%d%H%M%S"))
    except Exception:
        return None

def get_previous_business_day(day, conn):
    cur100 = conn.cursor()
    cur100.execute("select prev_business_day_char(%s)", (day,))
    result_one00 = cur100.fetchall()
    cur100.close()

    return result_one00[0][0]

def is_business_day(check_date: datetime, conn) -> bool:
    """
    DB 기준 영업일 여부 확인
    """
    cur = conn.cursor()
    cur.execute(
        "SELECT is_business_day(%s)",
        (check_date,)
    )
    result = cur.fetchone()
    cur.close()

    return bool(result[0])

def get_prev_day_info(stock_code, trade_date, access_token, app_key, app_secret, conn):
    cache_key = (stock_code, trade_date)
    with _daily_cache_lock:
        if cache_key in _prev_day_info_cache:
            return _prev_day_info_cache[cache_key]

    prev_date = get_previous_business_day((datetime.strptime(trade_date, "%Y%m%d") - timedelta(days=1)).strftime("%Y%m%d"), conn)

    result = get_kis_daily_chart(
        stock_code=stock_code,
        trade_date=prev_date,
        access_token=access_token,
        app_key=app_key,
        app_secret=app_secret
    )

    if result is not None:
        with _daily_cache_lock:
            _prev_day_info_cache[cache_key] = result

    return result

def get_kis_daily_chart_full(stock_code, access_token, app_key, app_secret):
    """최근 30거래일 일봉 데이터 전체 조회 (ATR 계산용)"""
    with _daily_cache_lock:
        if stock_code in _daily_chart_full_cache:
            return _daily_chart_full_cache[stock_code]

    url = f"{BASE_URL}/uapi/domestic-stock/v1/quotations/inquire-daily-price"

    headers = {
        "Content-Type": "application/json",
        "authorization": f"Bearer {access_token}",
        "appkey": app_key,
        "appsecret": app_secret,
        "tr_id": "FHKST01010400",
        "custtype": "P"
    }
    params = {
        "FID_COND_MRKT_DIV_CODE": "J",      # J:KRX, NX:NXT, UN:통합
        "FID_INPUT_ISCD": stock_code,
        "FID_PERIOD_DIV_CODE": "D",
        "FID_ORG_ADJ_PRC": "1",
    }
    try:
        for attempt in range(3):
            try:
                res = requests.get(url, headers=headers, params=params, timeout=10)
                data = res.json()
                if data.get('rt_cd') == '1' and attempt < 2:
                    time.sleep(1)
                    continue
                break
            except Exception as e:
                if attempt < 2:
                    time.sleep(0.5 * (attempt + 1))
                else:
                    raise
        if "output" not in data or not data["output"]:
            print(f"⛔ 일봉 전체 데이터 없음 ({stock_code}) rt_cd={data.get('rt_cd')}, msg={data.get('msg1', '')}")
            return []
        result = []
        for item in data["output"]:
            if item.get("stck_bsop_date") and item.get("acml_vol") and int(item["acml_vol"]) > 0:
                result.append({
                    "date": item["stck_bsop_date"],
                    "high_price": int(item["stck_hgpr"]),
                    "low_price": int(item["stck_lwpr"]),
                    "close_price": int(item["stck_clpr"]),
                    "volume": int(item["acml_vol"]),
                })
        sorted_return = sorted(result, key=lambda x: x["date"])
        if sorted_return:
            with _daily_cache_lock:
                _daily_chart_full_cache[stock_code] = sorted_return

        return sorted_return
    except Exception as e:
        print(f"일봉 전체 조회 오류: {e}")
        return []

def calculate_atr(daily_data, period=14):
    """ATR(Average True Range) 계산 - 일봉 데이터 기반"""
    if len(daily_data) < period + 1:
        print(f"ATR 계산 불가: 일봉 데이터 {len(daily_data)}건 (최소 {period + 1}건 필요)")
        return None
    trs = []
    for i in range(1, len(daily_data)):
        h = daily_data[i]['high_price']
        l = daily_data[i]['low_price']
        prev_c = daily_data[i-1]['close_price']
        tr = max(h - l, abs(h - prev_c), abs(l - prev_c))
        trs.append(tr)
    return int(sum(trs[-period:]) / period)

def update_trading_close(nick, trail_price, trail_qty, trail_amt, trail_rate, trail_plan, basic_qty, basic_amt, acct_no, access_token, app_key, app_secret, code, name, trail_day, trail_dtm, trail_tp, proc_min, trade_result, conn, bot, chat_id):
    d_order_price = 0
    d_order_amount = 0

    try:
        # 매도 주문정보 존재시 취소 처리
        if sell_order_cancel_proc(access_token, app_key, app_secret, acct_no, code) == 'success':

            result_msgs = []
            try:
                # 매도 : 지정가 주문
                c = order_cash(False, access_token, app_key, app_secret, str(acct_no), code, str(int(trail_qty)), str(int(trail_price)))

                if c is not None and c['ODNO'] != "":
                    # 일별주문체결 조회
                    output1 = get_my_complete(access_token, app_key, app_secret, acct_no, code, c['ODNO'])
                    tdf = pd.DataFrame(output1)
                    d = tdf[['odno', 'prdt_name', 'ord_dt', 'ord_tmd', 'orgn_odno', 'sll_buy_dvsn_cd', 'sll_buy_dvsn_cd_name', 'pdno', 'ord_qty', 'ord_unpr', 'avg_prvs', 'cncl_yn', 'tot_ccld_amt', 'tot_ccld_qty', 'rmn_qty', 'cncl_cfrm_qty', 'excg_id_dvsn_cd']]

                    for k, name in enumerate(d.index):
                        d_order_no = int(d['odno'][k])
                        d_order_type = d['sll_buy_dvsn_cd_name'][k]
                        d_order_dt = d['ord_dt'][k]
                        d_order_tmd = d['ord_tmd'][k]
                        d_name = d['prdt_name'][k]
                        d_order_price = d['avg_prvs'][k] if int(d['avg_prvs'][k]) > 0 else d['ord_unpr'][k]
                        d_order_amount = d['ord_qty'][k]
                        d_total_complete_qty = d['tot_ccld_qty'][k]
                        d_remain_qty = d['rmn_qty'][k]
                        d_total_complete_amt = d['tot_ccld_amt'][k]

                        print("매도주문 완료")
                        msg = f"-{nick}-[이탈가 이탈 매도-{d_name}] 매도가 : {int(d_order_price):,}원, 매도체결량 : {int(d_total_complete_qty):,}주, 매도체결금액 : {int(d_total_complete_amt):,}원 주문 완료, 주문번호 : <code>{d_order_no}</code>"
                        result_msgs.append(msg)

                else:
                    print("매도주문 실패")
                    msg = f"-{nick}-[이탈가 이탈 매도-{name}] 매도가 : {int(trail_price):,}원, 매도량 : {int(trail_qty):,}주 매도주문 실패"
                    result_msgs.append(msg)

            except Exception as e:
                print('매도주문 오류.', e)
                msg = f"-{nick}-[이탈가 이탈 매도-{name}] 매도가 : {int(trail_price):,}원, 매도량 : {int(trail_qty):,}주 [매도주문 오류] - {str(e)}"
                result_msgs.append(msg)

            try:
                message = "\n".join(result_msgs) if result_msgs else "대상이 존재하지 않습니다."
                print(message)
                send_once(bot, chat_id, message, 'trail_vol_state_nxt', resend_minutes=10, dedup_key=f"{code}:close:{trade_result}",
                    parse_mode='HTML'
                )
            except Exception as te:
                print(f"텔레그램 발송 실패: {te}")

        # 주문가와 주문수량이 존재하는 경우
        if int(d_order_price) > 0 and int(d_order_amount) > 0:
            cur04 = conn.cursor()
            cur04.execute("""
                UPDATE public.trading_trail_nxt SET
                    order_no = %s
                    , order_type = %s
                    , order_dt = %s
                    , order_tmd = %s
                    , order_price = %s
                    , order_amount = %s
                    , complete_qty = %s
                    , remain_qty = %s
                    , trail_price = %s
                    , trail_qty = %s
                    , trail_amt = %s
                    , trail_rate = %s
                    , trail_plan = %s
                    , trail_tp = %s
                    , proc_min = %s
                    , basic_qty = %s
                    , basic_amt = %s
                    , trade_result = %s
                    , mod_dt = %s
                WHERE acct_no = %s
                AND code = %s
                AND trail_day = %s
                AND trail_dtm = %s
                AND trail_tp IN ('1', '2')
            """, (str(d_order_no), d_order_type, d_order_dt, d_order_tmd, int(d_order_price), int(d_order_amount), int(d_total_complete_qty), int(d_remain_qty), trail_price, trail_qty, trail_amt, trail_rate, trail_plan, trail_tp, proc_min, basic_qty, basic_amt, _auto_tag(trade_result), datetime.now(), acct_no, code, trail_day, trail_dtm))
            conn.commit()
            cur04.close()

    except Exception as total_e:
        # DB 접속이나 아주 기초적인 로직 에러 시 여기서 잡힘
        print(f"CRITICAL: update_trading_close 함수 전체 에러: {total_e}")
        # 에러가 나도 상위로 raise 하지 않고 리턴함
        return False

    return True

def update_trading_trail(stop_price, target_price, volumn, acct_no, code, trail_day, trail_dtm, trail_tp, proc_min, conn):
    cur04 = conn.cursor()
    cur04.execute("""
        UPDATE public.trading_trail_nxt SET
            stop_price = %s
            , target_price = %s
            , volumn = %s
            , trail_tp = %s
            , proc_min = %s
            , mod_dt = %s
        WHERE acct_no = %s
        AND code = %s
        AND trail_day = %s
        AND trail_dtm = %s
        AND trail_tp IN ('1', '2')
    """, (stop_price, target_price, volumn, trail_tp, proc_min, datetime.now(), acct_no, code, trail_day, trail_dtm))
    conn.commit()
    cur04.close()

def get_kis_1min_full_day(
    stock_code,
    trade_date,
    start_time,
    access_token,
    app_key,
    app_secret,
    verbose=False
):
    all_df = []
    current_time = start_time
    prev_oldest_dt = None

    while True:
        df = get_kis_1min_dailychart(
            stock_code=stock_code,
            trade_date=trade_date,
            trade_time=current_time,
            access_token=access_token,
            app_key=app_key,
            app_secret=app_secret,
            verbose=verbose
        )

        if df.empty:
            break

        # 시간 오름차순 보장
        df = df.sort_values("시간")

        oldest_time = df.iloc[0]["시간"].replace(":", "")
        oldest_dt = datetime.strptime(trade_date + oldest_time, "%Y%m%d%H%M")

        # 이전과 동일하면 탈출 (무한루프 방지)
        if prev_oldest_dt is not None and oldest_dt >= prev_oldest_dt:
            if verbose:
                print(f"⚠️ 더 이상 과거 분봉 없음 ({oldest_time})")
            break

        prev_oldest_dt = oldest_dt
        all_df.append(df)

        # 장 시작 도달 시 종료 : 1월 4일 / 11월 19일 17시 시작
        if trade_date.endswith("0104") or trade_date.endswith("1119"):
            if oldest_time <= "170000":
                break
        else:
            if oldest_time <= "160000":
                break

        # 다음 조회는 1분 이전
        dt = oldest_dt - timedelta(minutes=1)
        current_time = dt.strftime("%H%M%S")

        # 120건 미만이면 종료
        if len(df) < 120:
            break

    if not all_df:
        return pd.DataFrame()

    df_all = pd.concat(all_df, ignore_index=True)

    # 중복 제거 + 시간 정렬
    df_all["dt"] = pd.to_datetime(
        df_all["일자"] + df_all["시간"].str.replace(":", ""),
        format="%Y%m%d%H%M"
    )

    return (
        df_all
        .drop_duplicates("dt")
        .sort_values("dt")
        .reset_index(drop=True)
    )

def get_tick_size(price: int) -> int:
    """KRX 호가가격단위 (2023.01.25 개편, 유가·코스닥 공통)"""
    if price < 2000:
        return 1
    elif price < 5000:
        return 5
    elif price < 20000:
        return 10
    elif price < 50000:
        return 50
    elif price < 200000:
        return 100
    elif price < 500000:
        return 500
    return 1000

def get_valid_sell_price(price: int) -> int:
    """KRX 호가단위 기준으로 price를 유효한 매도 호가로 내림처리."""
    price = int(price)
    tick = get_tick_size(price)
    return (price // tick) * tick

def _get_current_price_quick(stock_code: str, access_token: str,
                              app_key: str, app_secret: str) -> int:
    """종목코드의 현재가 즉시 조회 (단일 quote API). 실패 시 0."""
    try:
        res = requests.get(
            f"{BASE_URL}/uapi/domestic-stock/v1/quotations/inquire-price",
            headers={
                "Content-Type": "application/json",
                "authorization": f"Bearer {access_token}",
                "appkey": app_key, "appsecret": app_secret,
                "tr_id": "FHKST01010100", "custtype": "P",
            },
            params={"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": stock_code},
            verify=False, timeout=10
        )
        d = res.json()
        if d.get('rt_cd') == '0' and d.get('output'):
            return int(d['output'].get('stck_prpr') or 0)
    except Exception:
        pass
    return 0

def _get_ovtm_price(stock_code: str, access_token: str, app_key: str, app_secret: str) -> int:
    """시간외단일가 현재가 = 당일 최근 1분봉 종가 (직전 단일가 체결가). 실패 시 0."""
    try:
        df = get_kis_1min_dailychart(stock_code, today, datetime.now().strftime('%H%M%S'),
                                     access_token, app_key, app_secret, verbose=False)
        if not df.empty:
            df = df[df["일자"] == today]
            if not df.empty:
                return int(df.iloc[-1]["종가"])
    except Exception:
        pass
    return 0

def plan_tenmin_sell(stock_code: str, floor_price: int, close_price: int,
                     access_token: str, app_key: str, app_secret: str):
    """trail_tp '1','2' 목표가 돌파 후 10분봉 조건(D/A/B/C) 시간외단일가 매도 주문가 — 현재가(직전 단일가) 지정가
    floor_price(조건별 매도가)는 주문가가 아닌 '받고 싶은 하한'으로 설명에만 사용
    단일가 매매는 체결가가 일괄 결정되므로 +1틱 지정가는 체결 확률만 낮춤 → 항상 현재가
    반환: (주문가, 설명)"""
    cur_price = _get_ovtm_price(stock_code, access_token, app_key, app_secret)
    src = "현재가"
    if cur_price <= 0:
        cur_price, src = int(close_price), "10분봉 종가(현재가 조회 실패)"
    cur_price = get_valid_sell_price(cur_price)
    floor_price = int(floor_price)
    gap = (cur_price / floor_price - 1) * 100 if floor_price > 0 else 0
    return cur_price, f"{src} 지정가:{cur_price:,}(하한 {floor_price:,} 대비 {gap:+.2f}%)"

AUTO_SELL_TAG = "[AUTO] "   # 이 스크립트 자동 매도 표식 (trade_result) → 미체결 재주문 대상 식별, 수동 매도(reservebot)와 구분

def _auto_tag(trade_result) -> str:
    s = str(trade_result) if trade_result is not None else ""
    return s if s.startswith(AUTO_SELL_TAG) else AUTO_SELL_TAG + s

def _ovtm_session(day: str):
    """시간외단일가 체결 구간 (첫 체결, 마지막 체결) — 16:10~18:00 10분 단위, 수능일 1시간 순연"""
    base = datetime.strptime(day, "%Y%m%d")
    if day.endswith("1119"):
        return base.replace(hour=17, minute=10), base.replace(hour=19, minute=0)
    return base.replace(hour=16, minute=10), base.replace(hour=18, minute=0)

def next_ovtm_auction(dt: datetime) -> datetime:
    """dt 이후 첫 시간외단일가 체결 시각 (10분 단위), 세션 종료 후면 None"""
    first, last = _ovtm_session(dt.strftime("%Y%m%d"))
    if dt < first:
        return first
    nxt = dt.replace(minute=(dt.minute // 10) * 10, second=0, microsecond=0) + timedelta(minutes=10)
    return nxt if nxt <= last else None

_stock_market_cache_lock = threading.Lock()
_stock_market_cache: dict = {}

def _get_stock_market_type(stock_code: str, access_token: str,
                           app_key: str, app_secret: str) -> str:
    """종목코드의 시장구분 반환 (KOSPI/KOSDAQ). 모듈 캐시 우선."""
    with _stock_market_cache_lock:
        if stock_code in _stock_market_cache:
            return _stock_market_cache[stock_code]
    try:
        res = requests.get(
            f"{BASE_URL}/uapi/domestic-stock/v1/quotations/inquire-price",
            headers={
                "Content-Type": "application/json",
                "authorization": f"Bearer {access_token}",
                "appkey": app_key, "appsecret": app_secret,
                "tr_id": "FHKST01010100", "custtype": "P",
            },
            params={"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": stock_code},
            verify=False, timeout=10
        )
        d = res.json()
        if d.get('rt_cd') == '0' and d.get('output'):
            mkt_name = d['output'].get('rprs_mrkt_kor_name', '')
            mkt_upper = mkt_name.upper()
            # 영문: KOSPI, KOSPI200 → KOSPI / KSQ150, KOSDAQ → KOSDAQ
            # 한글: 코스피, 코스피200 → KOSPI / 코스닥, KSQ150 → KOSDAQ
            mkt = 'KOSPI' if ('ETF' in mkt_upper or 'KOSPI' in mkt_upper or '코스피' in mkt_name) else 'KOSDAQ'
            with _stock_market_cache_lock:
                _stock_market_cache[stock_code] = mkt
            return mkt
    except Exception:
        pass
    return 'KOSPI'

def _get_mkt_trend_real(acct_no, conn) -> dict | None:
    """stockFundMng_stock_fund_mng 에서 시장 흐름 지표 및 총평가금액 조회."""
    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT market_ratio, kospi_short, kosdak_short, kospi_mid, kosdak_mid,
                   kospi_long, kosdak_long, tot_evlu_amt
            FROM public."stockFundMng_stock_fund_mng"
            WHERE acct_no = %s
        """, (str(acct_no),))
        row = cur.fetchone()
        cur.close()
        if row:
            return {
                'market_ratio': row[0],
                'kospi_short':  row[1], 'kosdak_short': row[2],
                'kospi_mid':    row[3], 'kosdak_mid':   row[4],
                'kospi_long':   row[5], 'kosdak_long':  row[6],
                'tot_evlu_amt': int(row[7]) if row[7] else 0,
            }
    except Exception as e:
        print(f"stockFundMng 시장흐름 조회 오류: {e}")
    return None

def _read_alert_keys_db(conn, acct_no, stock_code, trail_day, trail_dtm, table="public.trading_trail_nxt"):
    try:
        cur = conn.cursor()
        cur.execute(f"""
            SELECT COALESCE(last_alert_keys, '{{}}')
            FROM {table}
            WHERE acct_no = %s AND code = %s
              AND trail_day = %s AND trail_dtm = %s
            LIMIT 1
        """, (acct_no, stock_code, trail_day, trail_dtm))
        row = cur.fetchone()
        cur.close()
        return row[0] if row else {}
    except Exception as e:
        print(f"알림 상태 조회 실패: {e}")
        return {}

def _write_alert_key_db(conn, acct_no, stock_code, trail_day, trail_dtm, key_name, key_value, table="public.trading_trail_nxt"):
    try:
        cur = conn.cursor()
        cur.execute(f"""
            UPDATE {table}
            SET last_alert_keys = COALESCE(last_alert_keys, '{{}}') || %s::jsonb
            WHERE acct_no = %s AND code = %s
              AND trail_day = %s AND trail_dtm = %s
        """, (json.dumps({key_name: key_value}),
              acct_no, stock_code, trail_day, trail_dtm))
        conn.commit()
        cur.close()
    except Exception as e:
        print(f"알림 상태 저장 실패: {e}")

def get_kis_1min_from_datetime(
    nick: str,
    stock_code: str,
    stock_name: str,
    start_date: str,
    start_time: str,
    target_price: int,
    stop_price: int,
    basic_price: int,
    basic_qty:int,
    trail_tp: str,
    trail_plan: str,
    proc_min: str,
    volumn: int,
    trade_tp: str,
    exit_price: int,
    access_token: str,
    app_key: str,
    app_secret: str,
    acct_no: str,
    conn,
    bot,
    chat_id,
    breakout_type: str = "high",        # high / close
    breakdown_type: str = "low",        # low / close
    verbose: bool = True
):
    start_dt = datetime.strptime(start_date + start_time, "%Y%m%d%H%M%S")
    # start_time 기준 다음 완성 1분봉 시각
    loop_start_dt = get_next_completed_1min_dt(start_dt)
    trade_date = start_dt.strftime("%Y%m%d")
    
    signals = []

    if verbose:
        print(f"-{nick}-[{stock_name}-{stock_code}] {trade_date} {datetime.now().strftime('%H%M%S')} 1분봉 생성 중")

    prev_day_info = get_prev_day_info(
        stock_code,
        trade_date,
        access_token,
        app_key,
        app_secret,
        conn
    )

    if prev_day_info is None:
        print(f"[{stock_name}-{stock_code}] 전일 일봉 데이터 미존재")
        return signals

    prev_close = prev_day_info['close_price']
    upper_limit = get_valid_sell_price(int(prev_close * 1.30))  # 상한가 (전일 종가 × 1.30)

    # 시장 흐름 사전 조회 (_short_market_down: 해당 종목 시장의 단기 하락 여부)
    _stk_mkt_pre    = _get_stock_market_type(stock_code, access_token, app_key, app_secret)
    _mkt_trend_pre  = _get_mkt_trend_real(acct_no, conn)
    _short_market_down = False
    if _mkt_trend_pre:
        _short_key         = 'kospi_short' if _stk_mkt_pre == 'KOSPI' else 'kosdak_short'
        _short_val         = _mkt_trend_pre.get(_short_key, '')
        _short_market_down = (_short_val == '02')
        if verbose and _short_market_down:
            print(f"{stock_name}[{stock_code}] {_stk_mkt_pre} 단기하락({_short_val}) → 이탈감지 강화")

    if trail_tp == '2':
        tenmin_state = {
            "base_low": int(stop_price) if stop_price else 0,
            "base_high": int(target_price) if target_price else 0,
            "base_vol": int(volumn) if volumn else 0,
            "peak_high": int(target_price) if target_price else 0,  # 기준봉 갱신 이력 최고 고가
            "base_key": _restore_base_key(start_date, proc_min),  # DB 복원 시 proc_min이 속한 10분봉 (돌파봉 완성 시점 스킵)
        }
    else:
        tenmin_state = {
            "base_low": None,         # 기준봉 저가
            "base_high": None,        # 기준봉 고가
            "base_vol": None,         # 기준봉 거래량
            "peak_high": 0,           # 기준봉 갱신 이력 최고 고가
            "base_key": None,         # 돌파 발생 10분봉 키
        }

    _start_time = "200000"

    df = get_kis_1min_full_day(
        stock_code=stock_code,
        trade_date=trade_date,
        start_time=_start_time,
        access_token=access_token,
        app_key=app_key,
        app_secret=app_secret,
        verbose=False
    )

    if df.empty:
        print(f"\n⚠️ [{stock_name}-{stock_code}] 분봉 데이터 없음 (건너뜀)")
        return signals

    # 입력 시간 기준 1분 이후부터만 허용
    df = df[df["dt"] >= loop_start_dt]

    # 날짜별 시작 시간 설정 : 11월 19일 17시 시작
    if trade_date.endswith("1119"):
        start_t = dt_time(17, 00)
    else:
        start_t = dt_time(16, 00)

    # 시간 필터
    df = df[(df["dt"].dt.time >= start_t) & (df["dt"].dt.time <= dt_time(20, 0))]

    # 시간 오름차순 정렬 (필수)
    df = df.sort_values("dt").reset_index(drop=True)

    # 현재 형성 중인 10분봉 키 — 이 키와 같거나 이후 봉은 미완성이므로 스킵
    current_10min_key = get_completed_10min_key(datetime.now())

    for _row_idx, row in df.iterrows():

        if int(proc_min) < int(row['시간'].replace(':', '')+'00'):
            # ── 매 분봉 시작마다 sell_trigger 초기화 (이전 루프 잔존값 방지) ──
            sell_trigger     = False
            sell_reason      = ""
            sell_signal_type = ""

            high_price = int(row["고가"])
            low_price = int(row["저가"])
            close_price = int(row["종가"])
            acml_vol = int(row["누적거래량"])

            breakout_check = high_price if breakout_type == "high" else close_price
            breakdown_check = low_price if breakdown_type == "low" else close_price

            # ===============================
            # 돌파 10분봉 완성 → 기준봉 확정 (고저 동일 분봉 포함 항상 수행)
            # 돌파 시점 기준봉은 형성 중 10분봉의 그 시점까지 데이터(부분값)이므로,
            # 해당 10분봉 마지막 1분봉 + 봉 완성 후에 전체 봉 저가·고가·거래량으로 갱신
            # ===============================
            if tenmin_state["base_low"] is not None and tenmin_state["base_key"] is not None                     and get_10min_key(row["dt"]) == tenmin_state["base_key"]                     and tenmin_state["base_key"] < current_10min_key:
                _bk_rows = df[df["dt"].apply(get_10min_key) == tenmin_state["base_key"]]
                if not _bk_rows.empty and row["dt"] == _bk_rows["dt"].max():
                    _bk_low  = int(_bk_rows["저가"].astype(int).min())
                    _bk_high = int(_bk_rows["고가"].astype(int).max())
                    _bk_vol  = int(_bk_rows["거래량"].astype(int).sum())
                    _bk_prev = (int(tenmin_state["base_low"]), int(tenmin_state["base_high"]), int(tenmin_state["base_vol"]))
                    tenmin_state.update({"base_low": _bk_low, "base_high": _bk_high, "base_vol": _bk_vol})
                    tenmin_state["peak_high"] = max(int(tenmin_state["peak_high"]), _bk_high)
                    update_trading_trail(_bk_low, int(tenmin_state["peak_high"]), _bk_vol, acct_no, stock_code, start_date, start_time, "2", row['시간'].replace(':', '')+'00', conn)
                    if verbose and (_bk_low, _bk_high, _bk_vol) != _bk_prev:
                        print(f"-{nick}-[{tenmin_state['base_key'].strftime('%Y%m%d %H:%M')}]{stock_name}[{stock_code}] 돌파 10분봉 완성 기준봉 확정"
                              f" 고가 : {_bk_high:,}원, 저가 : {_bk_low:,}원, 거래량 : {_bk_vol:,}주"
                              f" (돌파 시점 고가 {_bk_prev[1]:,}원, 저가 {_bk_prev[0]:,}원, 거래량 {_bk_prev[2]:,}주)")
                    continue

            if high_price > low_price:

                # ===============================
                # 상한가 도달 시 절반 매도 (trail_tp='1','2' 공통, 장중만)
                # ===============================
                if high_price >= upper_limit:
                    i_trail_plan = "50"
                    trail_qty = max(1, int(basic_qty * 0.5))
                    order_price = upper_limit
                    trail_rate = round((100 - (order_price / basic_price) * 100) * -1, 2) if basic_price > 0 else 0
                    trail_amt = order_price * trail_qty
                    u_basic_qty = basic_qty - trail_qty
                    u_basic_amt = basic_price * u_basic_qty
                    try:
                        result = update_trading_close(nick, order_price, trail_qty, trail_amt, trail_rate, i_trail_plan, u_basic_qty, u_basic_amt, acct_no, access_token, app_key, app_secret, stock_code, stock_name, start_date, start_time, "3", row['시간'].replace(':', '')+'00', '상한가매도', conn, bot, chat_id)
                        if result and verbose:
                            try:
                                message = (
                                    f"-{nick}-[{row['일자']}-{row['시간']}]{stock_name}[<code>{stock_code}</code>]"
                                    f" 상한가({upper_limit:,})원 도달 → 절반 매도 ({trail_qty:,}주)"
                                )
                                print(message)
                                send_once(bot, chat_id, message, 'trail_vol_state_nxt', resend_minutes=10, dedup_key=f"{stock_code}:upper_limit_sell", parse_mode='HTML')
                            except Exception as te:
                                print(f"텔레그램 발송 실패: {te}")
                    except Exception as e:
                        print(f"상위 호출부: 상한가 매도 함수 호출 중 예외 발생(무시됨): {e}")
                    signals.append({
                        "signal_type": "UPPER_LIMIT",
                        "종목명": stock_name,
                        "종목코드": stock_code,
                        "발생일자": row["일자"],
                        "발생시간": row["시간"],
                        "상한가": upper_limit,
                    })
                    return signals

                # ===============================
                # 기준봉 미생성 상태 → 목표가 돌파 시 기준봉 생성
                # ===============================
                if tenmin_state["base_low"] is None:
                    chk_vol = volumn if volumn else 0
                    if trail_tp == '1':

                        # 목표가 돌파 → 직전 완성 10분봉을 기준봉으로 설정
                        if breakout_check >= target_price:
                            base_key = get_completed_10min_key(row["dt"])
                            base_10min = df[df["dt"].apply(get_10min_key) == base_key]

                            if base_10min.empty:
                                continue

                            tenmin_state.update({
                                "base_low": base_10min["저가"].astype(int).min(),
                                "base_high": base_10min["고가"].astype(int).max(),
                                "base_vol": base_10min["거래량"].astype(int).sum(),
                                "base_key": base_key,   # 돌파 발생 10분봉 → 이 봉 완성 시점은 스킵
                            })
                            tenmin_state["peak_high"] = max(tenmin_state["peak_high"], tenmin_state["base_high"])  # 조건 B 고점 초기화

                            if verbose:
                                try:
                                    message = (
                                        f"-{nick}-[{row['일자']}-{row['시간']}]{stock_name}[<code>{stock_code}</code>] 목표가 {target_price:,}원 돌파 기준봉 설정, 고가 : {tenmin_state['base_high']:,}원, 저가 : {tenmin_state['base_low']:,}원, 거래량 : {tenmin_state['base_vol']:,}주 "
                                    )
                                    print(message)
                                    send_once(bot, chat_id, message, 'trail_vol_state_nxt', resend_minutes=10, dedup_key=f"{stock_code}:breakout_base:{target_price}", parse_mode='HTML')
                                except Exception as te:
                                    print(f"텔레그램 발송 실패: {te}")
                            update_trading_trail(int(tenmin_state['base_low']), int(tenmin_state['base_high']), int(tenmin_state['base_vol']), acct_no, stock_code, start_date, start_time, "2", row['시간'].replace(':', '')+'00', conn)
                            signals.append({
                                "signal_type": "BREAKOUT",
                                "종목명": stock_name,
                                "종목코드": stock_code,
                                "기준가격": target_price,
                                "발생일자": row["일자"],
                                "발생시간": row["시간"],
                                "돌파가격": breakout_check
                            })
                            continue

                # ===============================
                # 기준봉 존재 → 10분봉 완성 시점에서 저가 이탈 체크 및 기준봉 갱신
                # ===============================
                else:

                    # ===============================
                    # 10분봉 완성 시 기준봉 갱신
                    # ===============================
                    completed_key = get_completed_10min_key(row["dt"])
                    tenmin_df = df[df["dt"].apply(get_completed_10min_key) == completed_key]

                    # 10분봉의 마지막 1분봉일 때만 처리 (10분봉 완성 시점)
                    # 돌파 발생 10분봉 자체는 스킵 → 다음 완성 10분봉부터 매도/갱신 체크
                    if not tenmin_df.empty and row["dt"] == tenmin_df["dt"].max():
                        if completed_key == tenmin_state["base_key"]:
                            continue
                        if completed_key >= current_10min_key:
                            continue
                        tenmin_low = tenmin_df["저가"].astype(int).min()          # 기준봉 갱신용
                        tenmin_high = tenmin_df["고가"].astype(int).max()
                        tenmin_vol = tenmin_df["거래량"].astype(int).sum()
                        tenmin_close = close_price                                 # 이탈 판단: 10분봉 종가(마지막 1분봉 종가)
                        sell_price = close_price

                        # ── 매도 조건 판단 (이탈 기준: 10분봉 종가) ─────────────────
                        sell_trigger = False
                        sell_reason = ""
                        safety_margin = int(basic_price + basic_price * 0.05)
                        PEAK_RETRACEMENT_RATE = 0.3  # 고점~안전마진 구간 중 허용 되돌림 비율 (30%, NXT 시간대 고정)
                        CONSEC_BREAK_THRESHOLD = 2   # 조건 C-2 연속 이탈 횟수 기준 (현재봉 + 직전봉)

                        # 직전 10분봉 종가 (조건 A·C 공통)
                        prev_key = completed_key - timedelta(minutes=10)
                        prev_tenmin_df = df[df["dt"].apply(get_completed_10min_key) == prev_key]
                        prev_exists = not prev_tenmin_df.empty
                        if prev_exists:
                            prev_close = int(prev_tenmin_df.loc[prev_tenmin_df["dt"].idxmax(), "종가"])
                        else:
                            prev_close = safety_margin + 1  # 직전봉 없으면 정상 간주

                        # 조건 D: 이탈가/최종이탈가를 10분봉 종가로 이탈 → 즉시 매도
                        # - 최종이탈가(exit_price): 종가 이탈 시 무조건 매도
                        # - 이탈가(stop_price): 기준봉 저가보다 높을 때만 하드스탑으로 적용
                        #   (stop_price == base_low 인 경우 기준봉 저가 이탈은 조건 A / C-2 에서 판단)
                        if not sell_trigger:
                            _d_is_exit = bool(exit_price) and tenmin_close <= int(exit_price)
                            _d_is_stop = int(stop_price) > tenmin_state["base_low"] and tenmin_close <= int(stop_price)
                            if _d_is_exit or _d_is_stop:
                                _d_label = "최종이탈가" if _d_is_exit else "이탈가"
                                _d_price = int(exit_price) if _d_is_exit else int(stop_price)
                                sell_trigger = True
                                sell_price = get_valid_sell_price(max(tenmin_close, safety_margin))
                                _d_rule = "최종이탈가 종가 이탈 무조건 매도" if _d_is_exit else f"이탈가 > 기준봉 저가({tenmin_state['base_low']:,}원) 하드스탑"
                                sell_reason = (
                                    f"[조건D] {_d_label}({_d_price:,})원 10분봉 종가({tenmin_close:,}원) 이탈 - {_d_rule}"
                                    f" (매도가:{sell_price:,}원 = max(종가, 안전마진 {safety_margin:,}원))"
                                )

                        # 조건 A: 기준봉 저가를 종가로 이탈 + 안전마진 이하 → 이탈 폭·연속 이탈 여부로 매도가 분기
                        if not sell_trigger and tenmin_close < tenmin_state["base_low"] and tenmin_close <= safety_margin:
                            sell_trigger = True
                            gap_rate = (safety_margin - tenmin_close) / safety_margin * 100
                            prev_below_safety = prev_close < safety_margin
                            if gap_rate <= 0.5 and not prev_below_safety:
                                # 케이스1: 소폭 이탈 + 직전봉 정상 → 안전마진가 (반등 체결 기대)
                                sell_price = get_valid_sell_price(safety_margin)
                                a_case = "[안전마진가: 이탈폭≤0.5% & 직전봉 정상]"
                            elif gap_rate <= 2.0 and not prev_below_safety:
                                # 케이스2: 중간 이탈 + 직전봉 정상 → 절충가
                                sell_price = get_valid_sell_price(int((safety_margin + tenmin_close) / 2))
                                a_case = "[절충가(안전마진·종가 중간): 이탈폭≤2.0% & 직전봉 정상]"
                            else:
                                # 케이스3: 큰 이탈 OR 연속 이탈 → 현재가 즉시 체결
                                sell_price = get_valid_sell_price(tenmin_close)
                                a_case = "[현재가: 이탈폭>2.0% 또는 직전봉 안전마진 하회]"
                            _prev_desc = (f"직전봉 종가:{prev_close:,}({'안전마진 하회' if prev_below_safety else '정상'})"
                                          if prev_exists else "직전봉 없음")
                            sell_reason = (
                                f"[조건A] 기준봉 저가({tenmin_state['base_low']:,}원) 10분봉 종가({tenmin_close:,}원) 이탈"
                                f" & 안전마진({safety_margin:,}, 매수가+5%) 이하 {a_case}"
                                f" - 이탈폭:{gap_rate:.2f}%, {_prev_desc} (매도가:{sell_price:,}원)"
                            )

                        # 조건 B: 고점 대비 되돌림 → 수익 구간 동적 청산 (peak retracement)
                        # 활성화 조건: safety_margin 초과(수익 확보) + 최소 5% 이상 상승폭
                        # 되돌림 허용 비율: PEAK_RETRACEMENT_RATE (30%)
                        # 매도가 하한: 되돌림 임계가, 호가단위 내림
                        peak_to_safety = tenmin_state["peak_high"] - safety_margin
                        if not sell_trigger and tenmin_state["peak_high"] > safety_margin and peak_to_safety >= int(safety_margin * 0.05):
                            peak_sell_threshold = tenmin_state["peak_high"] - int(peak_to_safety * PEAK_RETRACEMENT_RATE)
                            if tenmin_close < peak_sell_threshold:
                                sell_trigger = True
                                sell_price = get_valid_sell_price(max(tenmin_close, peak_sell_threshold))
                                _peak_gain = (tenmin_state['peak_high'] / basic_price - 1) * 100 if basic_price > 0 else 0
                                sell_reason = (
                                    f"[조건B] 고점({tenmin_state['peak_high']:,}원, 매수가 대비 +{_peak_gain:.1f}%) 대비 되돌림"
                                    f" - 고점~안전마진({safety_margin:,}) 구간 {peak_to_safety:,}원의 {PEAK_RETRACEMENT_RATE * 100:.0f}% 되돌림"
                                    f" 임계({peak_sell_threshold:,}) 10분봉 종가({tenmin_close:,}원) 이탈"
                                    f" (매도가:{sell_price:,}원 = max(종가, 임계))"
                                )

                        # 조건 C: 기준봉 저가를 종가로 이탈 + 안전마진 이상 → 연속 이탈 판단
                        # 거래량 초과 OR 연속 이탈(현재봉 + 직전봉) 시 매도 (저거래량 지속 하락 방어)
                        # 직전봉이 없으면 연속 이탈로 보지 않음
                        # 매도가 하한: safety_margin (안전마진 이상), 호가단위 내림
                        consecutive_breaks = (1 if tenmin_close < tenmin_state["base_low"] else 0) + \
                                            (1 if prev_exists and prev_close < tenmin_state["base_low"] else 0)
                        if not sell_trigger and tenmin_close < tenmin_state["base_low"] and tenmin_close > safety_margin and (tenmin_vol > tenmin_state["base_vol"] or consecutive_breaks >= CONSEC_BREAK_THRESHOLD):
                            sell_trigger = True
                            sell_price = get_valid_sell_price(max(tenmin_close, safety_margin))
                            _c2_hits = []
                            if tenmin_vol > tenmin_state["base_vol"]:
                                _c2_hits.append(f"거래량 초과({tenmin_vol:,}주 > 기준봉 {tenmin_state['base_vol']:,}주)")
                            if consecutive_breaks >= CONSEC_BREAK_THRESHOLD:
                                _c2_hits.append(f"연속 이탈 {consecutive_breaks}회(기준 {CONSEC_BREAK_THRESHOLD}회)")
                            sell_reason = (
                                f"[조건C] 기준봉 저가({tenmin_state['base_low']:,}원) 10분봉 종가({tenmin_close:,}원) 이탈"
                                f" & 안전마진({safety_margin:,}) 초과 - {' / '.join(_c2_hits)}"
                                f" (매도가:{sell_price:,}원 = max(종가, 안전마진))"
                            )

                        if sell_trigger:
                            # 매도주문가: 조건별 매도가(sell_price)는 하한으로만 사용, 현재가(직전 단일가) 지정가 (plan_tenmin_sell)
                            # 매도비율: 시장 단기 하락 70% / 그 외 50%
                            order_price, price_desc = plan_tenmin_sell(
                                stock_code, sell_price, tenmin_close, access_token, app_key, app_secret
                            )
                            sell_reason = f"{sell_reason} → 주문가 {price_desc}"
                            i_trail_plan = trail_plan if trail_plan else ("70" if _short_market_down else "50")
                            trail_rate = round((100 - (order_price / basic_price) * 100) * -1, 2) if basic_price > 0 else 0
                            trail_qty = int(basic_qty * int(i_trail_plan) * 0.01)
                            trail_amt = order_price * trail_qty
                            u_basic_qty = basic_qty - trail_qty
                            u_basic_amt = basic_price * u_basic_qty

                            if basic_qty == trail_qty:
                                try:
                                    result = update_trading_close(nick, order_price, trail_qty, trail_amt, trail_rate, i_trail_plan, u_basic_qty, u_basic_amt, acct_no, access_token, app_key, app_secret, stock_code, stock_name, start_date, start_time, "4", row['시간'].replace(':', '')+'00', '수익완료', conn, bot, chat_id)
                                    if result:
                                        if verbose:
                                            try:
                                                message = (
                                                    f"-{nick}-[{row['일자']}-{row['시간']}]{stock_name}[<code>{stock_code}</code>] {sell_reason} (10분봉 종가:{tenmin_close:,}원, 저가:{tenmin_low:,}원), 거래량:{tenmin_vol:,}주"
                                                )
                                                print(message)
                                                send_once(bot, chat_id, message, 'trail_vol_state_nxt', resend_minutes=10, dedup_key=f"{stock_code}:profit_complete",
                                                    parse_mode='HTML'
                                                )
                                            except Exception as te:
                                                print(f"텔레그램 발송 실패: {te}")
                                except Exception as e:
                                    print(f"상위 호출부: 매도 함수 호출 중 예외 발생(무시됨): {e}")

                            else:
                                try:
                                    result = update_trading_close(nick, order_price, trail_qty, trail_amt, trail_rate, i_trail_plan, u_basic_qty, u_basic_amt, acct_no, access_token, app_key, app_secret, stock_code, stock_name, start_date, start_time, "3", row['시간'].replace(':', '')+'00', '안전마진', conn, bot, chat_id)
                                    if result:
                                        if verbose:
                                            try:
                                                message = (
                                                    f"-{nick}-[{row['일자']}-{row['시간']}]{stock_name}[<code>{stock_code}</code>] {sell_reason} (10분봉 종가:{tenmin_close:,}원, 저가:{tenmin_low:,}원), 거래량:{tenmin_vol:,}주"
                                                )
                                                print(message)
                                                send_once(bot, chat_id, message, 'trail_vol_state_nxt', resend_minutes=10, dedup_key=f"{stock_code}:safety_margin",
                                                    parse_mode='HTML'
                                                )
                                            except Exception as te:
                                                print(f"텔레그램 발송 실패: {te}")

                                except Exception as e:
                                    print(f"상위 호출부: 매도 함수 호출 중 예외 발생(무시됨): {e}")

                            signals.append({
                                "signal_type": "BASE_10MIN_LOW_BREAK",
                                "종목명": stock_name,
                                "종목코드": stock_code,
                                "발생일자": row["일자"],
                                "발생시간": row["시간"],
                                "기준봉저가": tenmin_state["base_low"],
                                "10분봉 저가": row["저가"]
                            })
                            return signals

                        # 10분봉 완성 시 기준봉 갱신
                        base_updated = False
                        if tenmin_high > tenmin_low:
                            if tenmin_high > tenmin_state["base_high"] or tenmin_vol > tenmin_state["base_vol"]:
                                reason = "고가 돌파" if tenmin_high > tenmin_state["base_high"] else "거래량 돌파"
                                tenmin_state.update({
                                    "base_low": max(tenmin_low, tenmin_state["base_low"]),  # 트레일링 스탑은 위로만 이동
                                    "base_high": tenmin_high,
                                    "base_vol": tenmin_vol,
                                    "peak_high": max(tenmin_state["peak_high"], tenmin_high),  # 고점 갱신
                                })
                                base_updated = True

                                if verbose:
                                    message = (
                                        f"-{nick}-[{completed_key.strftime('%Y%m%d %H:%M')}]{stock_name}[<code>{stock_code}</code>] {reason} 기준봉 갱신 고가 : {tenmin_high:,}원,  저가 : {tenmin_low:,}원, 거래량 : {tenmin_vol:,}주"
                                    )
                                    print(message)

                                # stop_price ← 끌어올린 기준봉 저가, target_price ← 누적 최고가 (다음 실행 복원용)
                                update_trading_trail(int(tenmin_state["base_low"]), int(tenmin_state["peak_high"]), int(tenmin_vol), acct_no, stock_code, start_date, start_time, "2", row['시간'].replace(':', '')+'00', conn)

                        # → 다음 1분 실행 시 이미 처리한 봉 재처리 방지
                        if not base_updated:
                            update_trading_trail(int(tenmin_state["base_low"]), int(tenmin_state["peak_high"]), int(tenmin_state["base_vol"]), acct_no, stock_code, start_date, start_time, "2", row['시간'].replace(':', '')+'00', conn)

    return signals


TENMIN_SELL_REORDER_SEC = 180   # 주문 후 최소 경과 시간 (kis_trading_trail_vol_state.py 와 동일 3분)
REORDER_PENDING_SELLS = True    # 자동 매도 미체결 체결회차 경과 후 재주문
OVTM_RESULT_DELAY_SEC = 60      # 단일가 체결 후 체결내역 반영 대기

def reorder_pending_auto_sells(nick, ac, bot, chat_id, conn):
    """
    이 스크립트 자동 매도주문(trade_result '[AUTO] ...' — trail_tp '1','2' 조건 D/A/B/C·상한가 절반 매도) 시간외단일가 미체결 재주문
    (표식 도입 전 기록된 '수익완료'/'안전마진' 도 포함, reservebot 수동 매도는 표식이 없어 제외)
    단일가는 10분 단위 일괄 체결 → 주문 후 첫 단일가 체결(+1분 반영)이 지났고 2분 이상 경과 + 잔량 존재 시
    기존 주문 취소 후 현재가(직전 단일가) 지정가 재주문 (재주문 후 order_tmd 갱신 → 다음 체결 회차 이후 반복)
    체결 회차 사이 재주문은 동일 가격 반복·시간우선순위 손실만 있으므로 하지 않음
    """
    acct_no      = ac['acct_no']
    access_token = ac['access_token']
    app_key      = ac['app_key']
    app_secret   = ac['app_secret']

    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT code, name, trail_day, trail_dtm, order_no, order_tmd, COALESCE(basic_price, 0)
            FROM public.trading_trail_nxt
            WHERE acct_no = %s
              AND trail_day = %s
              AND trail_tp IN ('3', '4')
              AND (trade_result LIKE %s OR trade_result IN ('수익완료', '안전마진'))
              AND order_no IS NOT NULL
              AND COALESCE(order_tmd, '') <> ''
        """, (acct_no, today, AUTO_SELL_TAG.strip() + '%'))
        rows = cur.fetchall()
        cur.close()
    except Exception as e:
        print(f"[{nick}] 미체결 재주문 DB 조회 오류: {e}")
        return

    now = datetime.now()
    for stock_code, stock_name, trail_day, trail_dtm, order_no, order_tmd, basic_price in rows:
        try:
            ord_dt = datetime.strptime(today + str(order_tmd).zfill(6)[:6], "%Y%m%d%H%M%S")
            auction_dt = next_ovtm_auction(ord_dt)
            if auction_dt is None:
                continue                                    # 마지막 체결 회차 이후 주문 → 재주문 불가
            if (now - ord_dt).total_seconds() < TENMIN_SELL_REORDER_SEC:
                continue
            if (now - auction_dt).total_seconds() < OVTM_RESULT_DELAY_SEC:
                continue                                    # 주문 후 단일가 체결 회차가 아직 지나지 않음
            if next_ovtm_auction(now) is None:
                continue                                    # 남은 체결 회차 없음

            output1 = get_my_complete(access_token, app_key, app_secret, acct_no, stock_code, str(order_no))
            if not output1:
                continue
            df = pd.DataFrame(output1)

            for i in df.index:
                sll_buy_name = str(df.loc[i, 'sll_buy_dvsn_cd_name']) if 'sll_buy_dvsn_cd_name' in df.columns else ''
                rmn_qty      = int(df.loc[i, 'rmn_qty'])               if 'rmn_qty'              in df.columns else 0
                cncl_yn      = str(df.loc[i, 'cncl_yn'])               if 'cncl_yn'              in df.columns else ''
                odno         = str(df.loc[i, 'odno'])                  if 'odno'                 in df.columns else str(order_no)
                old_price    = int(float(df.loc[i, 'ord_unpr']))       if 'ord_unpr'             in df.columns else 0

                if sll_buy_name.startswith(('매도정정', '매도취소')):
                    continue
                if rmn_qty <= 0 or cncl_yn == 'Y':
                    continue

                current_price = get_valid_sell_price(_get_ovtm_price(stock_code, access_token, app_key, app_secret))
                if current_price <= 0:
                    print(f"[{nick}] {stock_name}({stock_code}) 재주문 현재가 조회 실패 → 다음 실행 시 재시도")
                    continue

                # ── 1. 기존 매도주문 취소 ──
                cancel_result = order_cancel_revice(access_token, app_key, app_secret, acct_no, "02", odno, "0", "0")
                if cancel_result is None or cancel_result.get('ODNO', '') == '':
                    print(f"[{nick}] {stock_name}({stock_code}) 미체결 재주문 - 취소 실패(주문번호:{odno}, 잔량:{rmn_qty}주)")
                    continue
                time.sleep(0.5)

                # ── 2. 현재가(직전 단일가) 지정가 재주문 ──
                sell_result = order_cash(False, access_token, app_key, app_secret, acct_no, stock_code, str(rmn_qty), str(current_price))
                new_order_no = sell_result.get('ODNO', '') if sell_result is not None else ''
                if not new_order_no:
                    msg = (f"-{nick}- {stock_name}[<code>{stock_code}</code>] 시간외 미체결 잔량({rmn_qty}주) 취소 후"
                           f" 현재가({current_price:,}원) 재매도 실패")
                    print(msg)
                    try:
                        send_once(bot, chat_id, msg, 'trail_vol_state_nxt', resend_minutes=10, dedup_key=f"{stock_code}:reorder_fail", parse_mode='HTML')
                    except Exception as te:
                        print(f"텔레그램 발송 실패: {te}")
                    continue

                _proc_min   = datetime.now().strftime('%H%M%S')
                _trail_rate = round((current_price / basic_price - 1) * 100, 2) if basic_price > 0 else 0
                msg = (f"-{nick}- {stock_name}[<code>{stock_code}</code>] 시간외 {auction_dt.strftime('%H:%M')} 단일가 미체결 잔량({rmn_qty}주)"
                       f" {old_price:,}원 → 현재가({current_price:,}원) 재매도 (신규주문:<code>{new_order_no}</code>)")
                print(msg)
                try:
                    send_once(bot, chat_id, msg, 'trail_vol_state_nxt', resend_minutes=10, dedup_key=f"{stock_code}:{new_order_no}:reorder", parse_mode='HTML')
                except Exception as te:
                    print(f"텔레그램 발송 실패: {te}")

                try:
                    cur_upd = conn.cursor()
                    cur_upd.execute("""
                        UPDATE public.trading_trail_nxt
                        SET order_no    = %s
                          , order_price = %s
                          , order_tmd   = %s
                          , trail_price = %s
                          , trail_rate  = %s
                          , trail_amt   = %s
                          , proc_min    = %s
                          , mod_dt      = %s
                        WHERE acct_no   = %s AND code      = %s
                          AND trail_day = %s AND trail_dtm = %s
                          AND trail_tp IN ('3', '4')
                    """, (new_order_no, current_price, _proc_min, current_price, _trail_rate,
                          current_price * rmn_qty, _proc_min, datetime.now(),
                          acct_no, stock_code, trail_day, trail_dtm))
                    conn.commit()
                    cur_upd.close()
                except Exception as de:
                    conn.rollback()
                    print(f"[{nick}] {stock_code} 재주문 order_no 갱신 오류: {de}")

            time.sleep(0.3)

        except Exception as e:
            print(f"[{nick}] {stock_name}({stock_code}) 미체결 재주문 오류: {e}")


def process_stock(stock_info, nick, ac, bot, chat_id):
    """종목별 독립 DB 연결로 병렬 처리"""
    conn_stock = db.connect(conn_string)
    try:
        signal = get_kis_1min_from_datetime(
            nick=nick,
            stock_code=stock_info[0],
            stock_name=stock_info[1],
            start_date=stock_info[2],
            start_time=stock_info[3],
            target_price=int(stock_info[4]),
            stop_price=int(stock_info[5]),
            basic_price=int(stock_info[6]),
            basic_qty=int(stock_info[7]),
            trail_tp=stock_info[8],
            trail_plan=stock_info[9],
            proc_min=stock_info[10],
            volumn=stock_info[11],
            trade_tp=stock_info[12],
            exit_price=int(stock_info[13]) if stock_info[13] is not None else 0,
            access_token=ac['access_token'],
            app_key=ac['app_key'],
            app_secret=ac['app_secret'],
            acct_no=ac['acct_no'],
            conn=conn_stock,
            bot=bot,
            chat_id=chat_id,
            breakout_type="high",
            verbose=True
        )

        if signal:
            print(f"\n📌 신호 결과-{nick}")
            print(signal)
        else:
            print(f"\n📌 아직 신호 없음-{nick}")

    except Exception as e:
        print(f"\n⚠️ [{stock_info[1]}-{stock_info[0]}] 처리 중 오류 (건너뜀): {e}")
    finally:
        conn_stock.close()


def process_account(nick):
    """계좌별 독립 DB 연결 및 Bot 인스턴스로 병렬 처리"""
    conn_acct = db.connect(conn_string)
    _bot = None
    _chat_id = None
    try:
        ac = account(nick, conn_acct)
        acct_no = ac['acct_no']
        # 텔레그램 전송 대상 : fnguidePerformbot(kwphills75) 봇/채팅으로 통일 (계좌별 봇 미사용)
        token, chat_id = get_trading_alert_target()
        _chat_id = chat_id

        # Bot 인스턴스를 계좌당 1회만 생성
        updater = Updater(token=token, use_context=True)
        bot = updater.bot
        _bot = bot

        # 계좌잔고 조회
        c = stock_balance(ac['access_token'], ac['app_key'], ac['app_secret'], acct_no, "")

        # 일별 매매 잔고 현행화 (배치 처리)
        if len(c) > 0:
            insert_query199 = """
                INSERT INTO dly_trading_balance (
                    acct_no, code, name, balance_day,
                    balance_price, balance_qty, balance_amt,
                    value_rate, value_amt, buy_qty, sell_qty, mod_dt
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (acct_no, code, balance_day)
                DO UPDATE SET
                    balance_price = EXCLUDED.balance_price,
                    balance_qty   = EXCLUDED.balance_qty,
                    balance_amt   = EXCLUDED.balance_amt,
                    value_rate    = EXCLUDED.value_rate,
                    value_amt     = EXCLUDED.value_amt,
                    buy_qty       = EXCLUDED.buy_qty,
                    sell_qty      = EXCLUDED.sell_qty,
                    mod_dt        = EXCLUDED.mod_dt;
            """
            records199 = [
                (
                    acct_no,
                    c['pdno'][i],
                    c['prdt_name'][i],
                    today,
                    float(c['pchs_avg_pric'][i]),
                    int(c['hldg_qty'][i]),
                    int(c['pchs_amt'][i]) if int(c['hldg_qty'][i]) > 0 else 0,
                    float(c['evlu_pfls_rt'][i]) if int(c['hldg_qty'][i]) > 0 else 0,
                    int(c['evlu_pfls_amt'][i]) if int(c['hldg_qty'][i]) > 0 else 0,
                    int(c['thdt_buyqty'][i]) if int(c['thdt_buyqty'][i]) > 0 else 0,
                    int(c['thdt_sll_qty'][i]) if int(c['thdt_sll_qty'][i]) > 0 else 0,
                    datetime.now()
                )
                for i in range(len(c))
            ]
            cur199 = conn_acct.cursor()
            cur199.executemany(insert_query199, records199)
            conn_acct.commit()
            cur199.close()

        # 매매추적 동일종목 중복건 정리 및 잔고 현행화
        # 1) 동일 종목 중복건 중 trail_dtm 최종건을 제외한 나머지 trail_tp = 'Y' 처리
        cur_dedup = conn_acct.cursor()
        cur_dedup.execute("""
            UPDATE public.trading_trail_nxt tt
            SET trail_tp = 'Y', mod_dt = %s
            FROM (
                SELECT acct_no, code, trail_day, trail_dtm,
                       row_number() OVER (PARTITION BY code ORDER BY trail_dtm DESC) AS rn
                FROM public.trading_trail_nxt
                WHERE acct_no = %s AND trail_day = %s AND trail_tp IN ('1', '2')
            ) sub
            WHERE tt.acct_no = sub.acct_no
            AND tt.code = sub.code
            AND tt.trail_day = sub.trail_day
            AND tt.trail_dtm = sub.trail_dtm
            AND tt.trail_tp IN ('1', '2')
            AND sub.rn > 1
        """, (datetime.now(), acct_no, today))
        conn_acct.commit()
        cur_dedup.close()

        # 2) 잔고 데이터로 매매추적 최종건 basic_price, basic_qty, basic_amt 현행화 (배치 처리)
        if len(c) > 0:
            update_balance_query = """
                UPDATE public.trading_trail_nxt
                SET basic_price = %s, basic_qty = %s, basic_amt = %s, mod_dt = %s
                WHERE acct_no = %s AND code = %s AND trail_day = %s AND trail_tp IN ('1', '2')
            """
            balance_records = [
                (
                    float(c['pchs_avg_pric'][i]),
                    int(c['hldg_qty'][i]),
                    int(c['pchs_amt'][i]) if int(c['hldg_qty'][i]) > 0 else 0,
                    datetime.now(),
                    acct_no,
                    c['pdno'][i],
                    today
                )
                for i in range(len(c))
            ]
            cur_balance = conn_acct.cursor()
            cur_balance.executemany(update_balance_query, balance_records)
            conn_acct.commit()
            cur_balance.close()

        # 매매추적 조회
        cur200 = conn_acct.cursor()
        cur200.execute("select code, name, trail_day, trail_dtm, target_price, stop_price, basic_price, COALESCE(basic_qty, 0), trail_tp, trail_plan, proc_min, volumn, trade_tp, exit_price from public.trading_trail_nxt where acct_no = '" + str(acct_no) + "' and trail_tp in ('1', '2') and trail_day = '" + today + "' and to_char(to_timestamp(proc_min, 'HH24MISS') + interval '5 minutes', 'HH24MISS') <= to_char(now(), 'HH24MISS') order by code, proc_min, mod_dt")
        result_two00 = cur200.fetchall()
        cur200.close()

        # 현재가 조회 실패(0원) 종목 제외
        if result_two00:
            _filtered_two00 = []
            for stock_info in result_two00:
                _chk_code = stock_info[0]
                _chk_name = stock_info[1]
                _chk_price = _get_current_price_quick(_chk_code, ac['access_token'], ac['app_key'], ac['app_secret'])
                time.sleep(0.1)
                if _chk_price == 0:
                    print(f"[{nick}] {_chk_name}({_chk_code}) 현재가 조회 실패(0원) → 건너뜀")
                    continue
                _filtered_two00.append(stock_info)
            result_two00 = _filtered_two00

        # 10분봉 조건(D/A/B/C) 시간외단일가 매도 미체결 → 체결 회차 경과 후 현재가 재주문 (종목별 처리와 별개로 수행)
        if REORDER_PENDING_SELLS:
            reorder_pending_auto_sells(nick, ac, bot, chat_id, conn_acct)

        if result_two00:
            # 일봉 데이터 사전 조회 (캐시 워밍업 - 순차 처리로 rate limit 방지)
            unique_codes = list(set(row[0] for row in result_two00))
            trade_date = today
            for code in unique_codes:
                get_prev_day_info(code, trade_date, ac['access_token'], ac['app_key'], ac['app_secret'], conn_acct)
                time.sleep(0.1)
                get_kis_daily_chart_full(code, ac['access_token'], ac['app_key'], ac['app_secret'])
                time.sleep(0.1)

            # 종목별 병렬 처리 (동일 app_key 공유 → max_workers=6로 API rate limit 제어)
            max_stock_workers = min(len(result_two00), 6)
            with ThreadPoolExecutor(max_workers=max_stock_workers) as stock_executor:
                futures = {
                    stock_executor.submit(process_stock, stock_info, nick, ac, bot, chat_id): stock_info
                    for stock_info in result_two00
                }
                for future in as_completed(futures):
                    stock_info = futures[future]
                    try:
                        future.result()
                    except Exception as e:
                        print(f"⚠️ [{stock_info[1]}-{stock_info[0]}] 종목 처리 오류: {e}")

    except Exception as e:
        print(f"[{nick}] 계좌 처리 오류: {e}")
        if _bot and _chat_id:
            try:
                send_once(_bot, _chat_id, f"⚠️ [{nick}] 계좌 처리 오류\n{e}", 'trail_vol_state_nxt')
            except Exception:
                pass
    finally:
        conn_acct.close()


if __name__ == "__main__":

    # 영업일 확인용 임시 연결 (스레드 진입 전 단일 사용)
    _conn_check = db.connect(conn_string)
    try:
        _is_business = is_business_day(today, _conn_check)
    finally:
        _conn_check.close()

    if _is_business:

        # nickname_list = ['phills2', 'phills75', 'yh480825', 'mamalong', 'phills13', 'phills15', 'worry106', 'chichipa', 'honeylong']
        # nickname_list = ['phills2', 'phills75', 'yh480825', 'mamalong', 'phills13', 'phills15', 'worry106']
        nickname_list = ['phills2', 'phills75', 'yh480825', 'mamalong']

        # 계좌 병렬 처리
        with ThreadPoolExecutor(max_workers=len(nickname_list)) as account_executor:
            account_futures = {
                account_executor.submit(process_account, nick): nick
                for nick in nickname_list
            }
            for future in as_completed(account_futures):
                nick = account_futures[future]
                try:
                    future.result()
                except Exception as e:
                    print(f"[{nick}] 계좌 최종 오류: {e}")
