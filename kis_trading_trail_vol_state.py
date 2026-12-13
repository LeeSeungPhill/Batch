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
            'EXCG_ID_DVSN_CD': "ALL",                           # 거래소ID구분코드 KRX : KRX, NXT : NXT, SOR (Smart Order Routing) : SOR, ALL : 전체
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
def order_cancel_revice(access_token, app_key, app_secret, acct_no, cncl_dv, order_no, order_qty, order_price, excg_id=None):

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
               "ORD_DVSN": "00" if int(order_price) > 0 else "01",  # 지정가 : 00, 시장가 : 01
               "RVSE_CNCL_DVSN_CD": cncl_dv,    # 정정 : 01, 취소 : 02
               "ORD_QTY": str(order_qty),
               "ORD_UNPR": str(order_price),
               "QTY_ALL_ORD_YN": "Y",           # 전량 : Y, 일부 : N
               "EXCG_ID_DVSN_CD": excg_id if excg_id is not None else "KRX"   # 한국거래소 : KRX, 대체거래소 (넥스트레이드) : NXT, SOR (Smart Order Routing) : SOR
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
                        c = order_cancel_revice(access_token, app_key, app_secret, acct_no, "02", str(order_no), "0", "0", ord_excg_id)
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
def order_cash(buy_flag, access_token, app_key, app_secret, acct_no, stock_code, ord_dvsn, order_qty, order_price, cndt_price=None, excg_id=None):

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
               "ORD_DVSN": ord_dvsn,            # 00 : 지정가, 01 : 시장가, 22 : 스톱지정가
               "ORD_QTY": order_qty,
               "ORD_UNPR": order_price,         # 시장가 등 주문시, "0"으로 입력
               "EXCG_ID_DVSN_CD": "KRX"         # 한국거래소 : KRX, 대체거래소 (넥스트레이드) : NXT, SOR (Smart Order Routing) : SOR
    }
    # 스톱지정가일 때만 조건가격 추가
    if ord_dvsn == "22":
        params["CNDT_PRIC"] = str(cndt_price)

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

    t = datetime.now().strftime('%H%M')
    
    headers = {"Content-Type": "application/json",
               "authorization": f"Bearer {access_token}",
               "appKey": app_key,
               "appSecret": app_secret,
               "tr_id": "TTTC8434R"}            # tr_id : TTTC8434R[실전투자], VTTC8434R[모의투자]
    params = {
                "CANO": acct_no,
                'ACNT_PRDT_CD': '01',
                'AFHR_FLPR_YN': 'N',            # N : 기본값, Y : 시간외단일가, X : NXT 정규장 (프리마켓, 메인, 애프터마켓) NXT 거래종목만 시세 등 정보가 NXT 기준으로 변동됩니다. KRX 종목들은 그대로 유지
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

def get_10min_key(dt: datetime):
    return dt.replace(minute=(dt.minute // 10) * 10, second=0)

def get_completed_10min_key(dt: datetime):
    """
    현재 dt 시점에서 '이미 완성된' 가장 최근 10분봉 시작 시각
    """
    base_minute = (dt.minute // 10) * 10
    return dt.replace(minute=base_minute, second=0, microsecond=0)

def get_next_completed_10min_dt(dt: datetime) -> datetime:
    """
    dt가 속한 10분봉이 끝난 직후 시각 반환
    """
    base_minute = (dt.minute // 10) * 10
    base = dt.replace(minute=base_minute, second=0, microsecond=0)
    return base + timedelta(minutes=10)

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
        "FID_COND_MRKT_DIV_CODE": "J",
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

# ─────────────────────────────────────────
# 시장 흐름 매도 헬퍼
# ─────────────────────────────────────────
_stock_market_cache_lock = threading.Lock()
_stock_market_cache: dict = {}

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

def _get_total_invested_real(acct_no, conn) -> int:
    """stockBalance_stock_balance 에서 trading_plan NOT IN ('i') 기준 총매입금액 조회."""
    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT COALESCE(SUM(purchase_sum), 0)
            FROM public."stockBalance_stock_balance"
            WHERE acct_no = %s AND proc_yn = 'Y'
              AND (trading_plan NOT IN ('i') OR trading_plan IS NULL)
        """, (str(acct_no),))
        row = cur.fetchone()
        cur.close()
        return int(row[0]) if row else 0
    except Exception as e:
        print(f"총투자금액 조회 오류: {e}")
        return 0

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

def get_best_bid(stock_code: str, access_token: str, app_key: str, app_secret: str) -> int:
    """매수 1호가(bidp1) 조회 — 매도 최유리지정가가 체결되는 가격. 실패·호가 없음은 0."""
    try:
        res = requests.get(
            f"{BASE_URL}/uapi/domestic-stock/v1/quotations/inquire-asking-price-exp-ccn",
            headers={
                "Content-Type": "application/json",
                "authorization": f"Bearer {access_token}",
                "appKey": app_key, "appSecret": app_secret,
                "tr_id": "FHKST01010200", "custtype": "P",
            },
            params={"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": stock_code},
            verify=False, timeout=10
        )
        d = res.json()
        if d.get('rt_cd') == '0' and d.get('output1'):
            return int(float(d['output1'].get('bidp1') or 0))
    except Exception:
        pass
    return 0

def plan_breakdown_sell(stock_code: str, close_price: int, breach_price: int, short_market_down: bool,
                        access_token: str, app_key: str, app_secret: str):
    """이탈가 이탈 매도 주문 방식 결정
    - 시장 약세: 현재가 지정가
    - 그 외: 최유리지정가(매수1호가)가 이탈가보다 높을 때만 최유리지정가(매도가 = 매수1호가), 아니면 이탈가 지정가(매도가 = 이탈가)
    반환: (주문구분 '00' 지정가 / '03' 최유리지정가, 주문(기준)가, 설명) — 최유리지정가는 주문단가 0으로 나가며 기준가는 금액 산정용"""
    if short_market_down:
        return "00", close_price, f"현재가 지정가:{close_price:,}"
    best_bid = get_best_bid(stock_code, access_token, app_key, app_secret)
    if best_bid > breach_price:
        return "03", best_bid, f"최유리지정가(매수1호가:{best_bid:,} > 이탈가:{breach_price:,})"
    return "00", breach_price, f"이탈가 지정가:{breach_price:,}(매수1호가:{best_bid:,})"

TENMIN_SELL_MAX_GAP_PCT = 1.0   # 현재가가 매도 하한보다 이 비율 이상 낮으면 현재가 즉시 청산 (이내면 현재가+1틱)

def plan_tenmin_sell(stock_code: str, floor_price: int, close_price: int, short_market_down: bool,
                     access_token: str, app_key: str, app_secret: str, max_gap_pct: float = TENMIN_SELL_MAX_GAP_PCT):
    """trail_tp '1','2' 목표가 돌파 후 10분봉 조건(D/A/B/C) 매도 주문가 결정 — 실시간 현재가 기준 지정가
    floor_price(조건별 매도가)는 주문가가 아닌 '받고 싶은 하한'으로만 사용
    - 현재가 ≥ 하한             : 현재가 지정가 (즉시 체결권)
    - 시장 약세 or 하한 대비 -max_gap_pct% 초과 하회 : 현재가 지정가 (즉시 청산)
    - 하한 대비 소폭 하회        : 현재가 +1틱 지정가 (소폭 반등 시 체결)
    현재가 조회 실패 시 10분봉 종가 사용
    반환: (주문구분 '00', 주문가, 설명)"""
    cur_price = _get_current_price_quick(stock_code, access_token, app_key, app_secret)
    src = "현재가"
    if cur_price <= 0:
        cur_price, src = int(close_price), "10분봉 종가(현재가 조회 실패)"
    cur_price = get_valid_sell_price(cur_price)
    floor_price = int(floor_price)
    if cur_price >= floor_price:
        return "00", cur_price, f"{src} 지정가:{cur_price:,}(≥ 하한 {floor_price:,})"
    gap = (floor_price - cur_price) / floor_price * 100 if floor_price > 0 else 0
    if short_market_down or gap > max_gap_pct:
        _why = "시장 약세" if short_market_down else f"하한 대비 -{gap:.2f}%"
        return "00", cur_price, f"{src} 지정가:{cur_price:,}({_why}, 하한 {floor_price:,})"
    up_price = cur_price + get_tick_size(cur_price)
    return "00", up_price, f"{src}+1틱 지정가:{up_price:,}(하한 {floor_price:,} 대비 -{gap:.2f}%)"

def plan_current_sell(stock_code: str, close_price: int, breach_price: int,
                      access_token: str, app_key: str, app_secret: str):
    """trail_tp 'L' 이탈 확정 매도 주문가 — 실시간 현재가 지정가 (이탈가는 이미 확정 이탈 → 하한으로 두지 않음)
    현재가 조회 실패 시 분봉 종가 사용. 반환: (주문구분 '00', 주문가, 설명)"""
    cur_price = _get_current_price_quick(stock_code, access_token, app_key, app_secret)
    src = "현재가"
    if cur_price <= 0:
        cur_price, src = int(close_price), "분봉 종가(현재가 조회 실패)"
    cur_price = get_valid_sell_price(cur_price)
    _ref = f", 이탈가 {int(breach_price):,}" if breach_price else ""
    return "00", cur_price, f"{src} 지정가:{cur_price:,}{_ref}"

L_DOWNTREND_SELL_1510 = False   # trail_tp 'L' 15:10 이후 하락추세 기준가 이탈 매도 (제외)

SELL_WAIT_DELAY_MIN = 3   # trail_tp '1' 돌파 전 이탈가·최종이탈가 이탈 대기 메시지 후 매도 주문까지 최소 경과 분 (1분봉 시각 기준)

def _sell_wait_elapsed(wait: dict, row_dt) -> bool:
    """매도 대기 등록 1분봉 시각 + SELL_WAIT_DELAY_MIN 분 이후 1분봉에서만 대기 기반 매도 허용 (등록 시각 없으면 허용)"""
    w = wait.get("wait_dt")
    return w is None or row_dt >= w + timedelta(minutes=SELL_WAIT_DELAY_MIN)

AUTO_SELL_TAG = "[AUTO] "   # 이 스크립트 자동 매도 표식 (trade_result) → 미체결 재주문 대상 식별, 수동 매도(reservebot)와 구분

def _auto_tag(trade_result) -> str:
    s = str(trade_result) if trade_result is not None else ""
    return s if s.startswith(AUTO_SELL_TAG) else AUTO_SELL_TAG + s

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

def _calc_peak_trough_trend(highs: list, closes: list, lows: list, dates: list) -> dict | None:
    """일봉 고가/저가 리스트(날짜 오름차순) 기준 지그재그 고점/저점으로 현재 추세와 그 시작일 계산.
    고점: 전일 대비 상승 + 익일 대비 하락. 저점: 전일 대비 하락 + 익일 대비 상승.
    추세: 마지막 고점 재돌파 → Uptrend, 마지막 저점 재이탈 → Downtrend, 그 외 → Sideways."""
    n = len(closes)
    if n < 3:
        return None

    high_pts = [None] * n
    low_pts  = [None] * n
    for i in range(1, n - 1):
        if highs[i] > highs[i - 1] and highs[i] > highs[i + 1]:
            high_pts[i] = highs[i]
        if lows[i] < lows[i - 1] and lows[i] < lows[i + 1]:
            low_pts[i] = lows[i]

    trends = []
    last_high, last_low = None, None
    for i in range(n):
        if high_pts[i] is not None:
            last_high = high_pts[i]
        if low_pts[i] is not None:
            last_low = low_pts[i]
        if last_high is not None and highs[i] > last_high:
            trends.append('Uptrend')
        elif last_low is not None and lows[i] < last_low:
            trends.append('Downtrend')
        else:
            trends.append('Sideways')

    cur_trend = trends[-1]
    start_idx = n - 1
    while start_idx > 0 and trends[start_idx - 1] == cur_trend:
        start_idx -= 1
    # 추세전환 기준가: Downtrend → 이탈 기준이 된 저점, Uptrend → 돌파 기준이 된 고점
    if cur_trend == 'Downtrend':
        ref_price = last_low
    elif cur_trend == 'Uptrend':
        ref_price = last_high
    else:
        ref_price = None
    # support_price: 직전 지그재그 저점 — 장중 종가가 이 아래면 상승추세가 깨진 것으로 판단
    return {'trend': cur_trend, 'start_date': dates[start_idx], 'ref_price': ref_price, 'support_price': last_low}

def get_stock_trend(stock_code: str, access_token: str, app_key: str, app_secret: str) -> dict | None:
    """종목의 현재 추세(Uptrend/Downtrend/Sideways) 조회"""
    daily = get_kis_daily_chart_full(stock_code, access_token, app_key, app_secret)
    if not daily:
        return None
    dates  = [d["date"]        for d in daily]
    highs  = [d["high_price"]  for d in daily]
    lows   = [d["low_price"]   for d in daily]
    closes = [d["close_price"] for d in daily]
    return _calc_peak_trough_trend(highs, closes, lows, dates)    

def update_trading_daily_close(nick, trail_price, trail_qty, trail_amt, trail_rate, trail_plan, basic_qty, basic_amt, acct_no, access_token, app_key, app_secret, code, name, trail_day, trail_dtm, trail_tp, proc_min, trade_result, conn, bot, chat_id, ord_dvsn="00"):
    # ord_dvsn : 00 지정가(trail_price), 03 최유리지정가(주문단가 0, trail_price는 금액 산정 기준가)

    d_order_price = 0
    d_order_amount = 0

    # 매도가가 상한가 초과시 상한가로 조정 (전일 종가 × 1.30 기준)
    prev_day_info = get_prev_day_info(code, trail_day, access_token, app_key, app_secret, conn)
    if prev_day_info is not None:
        upper_limit = get_valid_sell_price(int(prev_day_info['close_price'] * 1.30))
        if int(trail_price) > upper_limit:
            trail_price = upper_limit

    try:
        # 매도 주문정보 존재시 취소 처리
        if sell_order_cancel_proc(access_token, app_key, app_secret, acct_no, code) == 'success':

            result_msgs = []
            try:
                # 매도 : 지정가 / 최유리지정가 주문
                ord_unpr = "0" if ord_dvsn in ("01", "03") else str(int(trail_price))   # 시장가·최유리지정가는 주문단가 0
                c = order_cash(False, access_token, app_key, app_secret, str(acct_no), code, ord_dvsn, str(int(trail_qty)), ord_unpr)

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
                        # 최유리지정가는 체결 전 ord_unpr=0 → 기준가(trail_price)로 대체해 DB 갱신 누락(매분 재주문) 방지
                        d_order_price = d['avg_prvs'][k] if int(d['avg_prvs'][k]) > 0 else (d['ord_unpr'][k] if int(d['ord_unpr'][k]) > 0 else int(trail_price))
                        d_order_amount = d['ord_qty'][k]
                        d_total_complete_qty = d['tot_ccld_qty'][k]
                        d_remain_qty = d['rmn_qty'][k]
                        d_total_complete_amt = d['tot_ccld_amt'][k]

                        print("매도주문 완료")
                        _ord_desc = {"01": "시장가", "03": "최유리지정가"}.get(ord_dvsn, "지정가")
                        msg = f"-{nick}-[추세 이탈 매도-{d_name}] {_ord_desc} 매도가 : {int(d_order_price):,}원, 매도체결량 : {int(d_total_complete_qty):,}주, 매도체결금액 : {int(d_total_complete_amt):,}원 주문 완료, 주문번호 : <code>{d_order_no}</code>"
                        result_msgs.append(msg)

                else:
                    print("매도주문 실패")
                    msg = f"-{nick}-[추세 이탈 매도-{name}] 매도가 : {int(trail_price):,}원, 매도량 : {int(trail_qty):,}주 매도주문 실패"
                    result_msgs.append(msg)

            except Exception as e:
                print('매도주문 오류.', e)
                msg = f"-{nick}-[추세 이탈 매도-{name}] 매도가 : {int(trail_price):,}원, 매도량 : {int(trail_qty):,}주 [매도주문 오류] - {str(e)}"
                result_msgs.append(msg)

            try:
                message = "\n".join(result_msgs) if result_msgs else "대상이 존재하지 않습니다."
                print(message)
                send_once(bot, chat_id, message, 'trail_vol_state', resend_minutes=10, dedup_key=f"{code}:close:{trade_result}",
                    parse_mode='HTML'
                )
            except Exception as te:
                print(f"텔레그램 발송 실패: {te}")

        # 주문가와 주문수량이 존재하는 경우
        if int(d_order_price) > 0 and int(d_order_amount) > 0:
            cur04 = conn.cursor()
            cur04.execute("""
                UPDATE public.trading_trail SET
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
                AND trail_tp = 'L'
            """, (str(d_order_no), d_order_type, d_order_dt, d_order_tmd, int(d_order_price), int(d_order_amount), int(d_total_complete_qty), int(d_remain_qty), trail_price, trail_qty, trail_amt, trail_rate, trail_plan, trail_tp, proc_min, basic_qty, basic_amt, _auto_tag(trade_result), datetime.now(), acct_no, code, trail_day, trail_dtm))
            conn.commit()
            cur04.close()

    except Exception as total_e:
        # DB 접속이나 아주 기초적인 로직 에러 시 여기서 잡힘
        print(f"CRITICAL: update_trading_daily_close 함수 전체 에러: {total_e}")
        # 에러가 나도 상위로 raise 하지 않고 리턴함
        return False

    return True

def update_trading_close(nick, trail_price, trail_qty, trail_amt, trail_rate, trail_plan, basic_qty, basic_amt, acct_no, access_token, app_key, app_secret, code, name, trail_day, trail_dtm, trail_tp, proc_min, trade_result, conn, bot, chat_id, ord_dvsn="00"):
    # ord_dvsn : 00 지정가(trail_price), 03 최유리지정가(주문단가 0, trail_price는 금액 산정 기준가)
    d_order_price = 0
    d_order_amount = 0

    # 매도가가 상한가 초과시 상한가로 조정 (전일 종가 × 1.30 기준)
    prev_day_info = get_prev_day_info(code, trail_day, access_token, app_key, app_secret, conn)
    if prev_day_info is not None:
        upper_limit = get_valid_sell_price(int(prev_day_info['close_price'] * 1.30))
        if int(trail_price) > upper_limit:
            trail_price = upper_limit

    try:
        # 매도 주문정보 존재시 취소 처리
        if sell_order_cancel_proc(access_token, app_key, app_secret, acct_no, code) == 'success':

            result_msgs = []
            try:
                # 매도 : 지정가 / 최유리지정가 주문
                ord_unpr = "0" if ord_dvsn in ("01", "03") else str(int(trail_price))   # 시장가·최유리지정가는 주문단가 0
                c = order_cash(False, access_token, app_key, app_secret, str(acct_no), code, ord_dvsn, str(int(trail_qty)), ord_unpr)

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
                        # 최유리지정가는 체결 전 ord_unpr=0 → 기준가(trail_price)로 대체해 DB 갱신 누락(매분 재주문) 방지
                        d_order_price = d['avg_prvs'][k] if int(d['avg_prvs'][k]) > 0 else (d['ord_unpr'][k] if int(d['ord_unpr'][k]) > 0 else int(trail_price))
                        d_order_amount = d['ord_qty'][k]
                        d_total_complete_qty = d['tot_ccld_qty'][k]
                        d_remain_qty = d['rmn_qty'][k]
                        d_total_complete_amt = d['tot_ccld_amt'][k]

                        print("매도주문 완료")
                        _ord_desc = {"01": "시장가", "03": "최유리지정가"}.get(ord_dvsn, "지정가")
                        msg = f"-{nick}-[이탈가 이탈 매도-{d_name}] {_ord_desc} 매도가 : {int(d_order_price):,}원, 매도체결량 : {int(d_total_complete_qty):,}주, 매도체결금액 : {int(d_total_complete_amt):,}원 주문 완료, 주문번호 : <code>{d_order_no}</code>"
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
                send_once(bot, chat_id, message, 'trail_vol_state', resend_minutes=10, dedup_key=f"{code}:close:{trade_result}",
                    parse_mode='HTML'
                )
            except Exception as te:
                print(f"텔레그램 발송 실패: {te}")

        # 주문가와 주문수량이 존재하는 경우
        if int(d_order_price) > 0 and int(d_order_amount) > 0:
            cur04 = conn.cursor()
            cur04.execute("""
                UPDATE public.trading_trail SET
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
        UPDATE public.trading_trail SET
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

        # 장 시작 도달 시 종료 : 1월 4일 / 11월 19일 10시 시작
        if trade_date.endswith("0104") or trade_date.endswith("1119"):
            if oldest_time <= "100000":
                break
        else:
            if oldest_time <= "090000":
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

def volume_rate_chk(current_time, vol_ratio, trade_date=""):
    # ===============================
    # 시간대별 거래량 조건 설정
    # 1월 4일 / 11월 19일: 장 시작 10시
    # 11월 19일: 장 종료 16:30 / 1월 2일: 장 종료 15:30
    # ===============================
    is_volume_satisfied = False
    late_open  = trade_date.endswith("0104") or trade_date.endswith("1119")
    late_close = trade_date.endswith("1119")   # 16:30 장종료

    if late_open:
        # 10시 시작 특수일 시간대
        # 1. 10:00 ~ 10:20 사이: 20% 이상
        if 1000 <= int(current_time) <= 1020:
            if vol_ratio >= 20:
                is_volume_satisfied = True
        # 2. 10:21 ~ 10:30 사이: 30% 이상
        elif 1021 <= int(current_time) <= 1030:
            if vol_ratio >= 30:
                is_volume_satisfied = True
        # 3. 10:31 ~ 10:59 사이: 거래량이 전일 대비 50% 이상 (미만이면 불충족)
        elif int(current_time) < 1100:
            if vol_ratio >= 50:
                is_volume_satisfied = True
        # 4. 장마감 전 30분: 30% 이상 (1119→16:00~16:30 / 0104→15:00~15:30)
        elif late_close and 1600 <= int(current_time) <= 1630:
            if vol_ratio >= 30:
                is_volume_satisfied = True
        elif not late_close and 1500 <= int(current_time) <= 1530:
            if vol_ratio >= 30:
                is_volume_satisfied = True
        else:
            is_volume_satisfied = True
    else:
        # 일반 거래일 시간대
        # 1. 09:00 ~ 09:20 사이: 20% 이상
        if 900 <= int(current_time) <= 920:
            if vol_ratio >= 20:
                is_volume_satisfied = True
        # 2. 09:21 ~ 09:30 사이: 30% 이상
        elif 921 <= int(current_time) <= 930:
            if vol_ratio >= 30:
                is_volume_satisfied = True
        # 3. 09:31 ~ 09:59 사이: 거래량이 전일 대비 50% 이상 (미만이면 불충족)
        elif int(current_time) < 1000:
            if vol_ratio >= 50:
                is_volume_satisfied = True
        # 4. 15:00 ~ 15:30 사이: 30% 이상
        elif 1500 <= int(current_time) <= 1530:
            if vol_ratio >= 30:
                is_volume_satisfied = True
        else:
            is_volume_satisfied = True

    return is_volume_satisfied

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

def late_session_time(trade_date: str) -> dt_time:
    """장 후반 기준 시각: 수능일(1119, 16:30 장종료) 15:30, 그 외 14:30"""
    return dt_time(15, 30) if trade_date.endswith("1119") else dt_time(14, 30)


def get_valid_sell_price(price: int) -> int:
    """KRX 호가단위 기준으로 price를 유효한 매도 호가로 내림처리."""
    price = int(price)
    tick = get_tick_size(price)
    return (price // tick) * tick

def _read_alert_keys_db(conn, acct_no, stock_code, trail_day, trail_dtm, table="public.trading_trail"):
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

def _write_alert_key_db(conn, acct_no, stock_code, trail_day, trail_dtm, key_name, key_value, table="public.trading_trail"):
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
    # start_time 기준 다음 완성 10분봉 시각
    loop_start_dt = get_next_completed_10min_dt(start_dt)
    trade_date = start_dt.strftime("%Y%m%d")
    _alert_keys = _read_alert_keys_db(conn, acct_no, stock_code, start_date, start_time)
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

    prev_volume = prev_day_info['volume']
    prev_close = prev_day_info['close_price']
    upper_limit = get_valid_sell_price(int(prev_close * 1.30))  # 상한가 (전일 종가 × 1.30)
    # 시장 흐름 사전 조회 (_get_dly_mkt_trend → 루프 내 중복 호출 방지)
    _stk_mkt_pre    = _get_stock_market_type(stock_code, access_token, app_key, app_secret)
    _mkt_trend_pre  = _get_mkt_trend_real(acct_no, conn)
    _short_market_down = False
    if _mkt_trend_pre:
        _short_key         = 'kospi_short' if _stk_mkt_pre == 'KOSPI' else 'kosdak_short'
        _short_val         = _mkt_trend_pre.get(_short_key, '')
        _short_market_down = (_short_val == '02')
        if verbose and _short_market_down:
            print(f"{stock_name}[{stock_code}] {_stk_mkt_pre} 단기하락({_short_val}) → 이탈감지 강화")

    if trail_tp == 'L':
        _start_time = "163000" if trade_date.endswith("1119") else "153000"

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

        _stock_trend_pre  = get_stock_trend(stock_code, access_token, app_key, app_secret)
        _trend_up         = bool(_stock_trend_pre and _stock_trend_pre.get('trend') == 'Uptrend')
        _trend_down       = bool(_stock_trend_pre and _stock_trend_pre.get('trend') == 'Downtrend')
        _trend_ref_price  = (_stock_trend_pre.get('ref_price') or 0) if _stock_trend_pre else 0
        _up_support_price = (_stock_trend_pre.get('support_price') or 0) if _stock_trend_pre else 0
        _uptrend_broken   = False   # 상승추세라도 종가가 기준 저점 아래로 내려가면 이후 상승추세 제외 해제
        if verbose and _trend_up:
            print(f"{stock_name}[{stock_code}] 현재 상승추세({_stock_trend_pre.get('start_date')}~, 기준가:{_trend_ref_price:,}) → 추세기준 감지")
        elif verbose and _trend_down:
            print(f"{stock_name}[{stock_code}] 현재 하락추세({_stock_trend_pre.get('start_date')}~, 기준가:{_trend_ref_price:,}) → 추세기준 감지")

        # 10분봉 거래량 집계 (전체 당일 데이터 기준 — 이전 20봉 평균 계산용)
        _df_tv = df.copy()
        _df_tv["거래량"] = _df_tv["거래량"].astype(int)
        _df_tv["_tk"] = _df_tv["dt"].apply(get_10min_key)
        tenmin_vol_ser = (
            _df_tv.groupby("_tk")["거래량"].sum()
            .reset_index()
            .rename(columns={"_tk": "tenmin_key", "거래량": "tenmin_vol"})
            .sort_values("tenmin_key")
            .reset_index(drop=True)
        )

        def _is_tenmin_vol_surge(key, n=20, mult=2.0):
            """이탈 발생 10분봉 거래량이 직전 n개 10분봉 평균의 mult배 이상인지 확인
            반환: (충족여부: bool, 이탈봉거래량: int, 직전평균거래량: int)
            """
            rows = tenmin_vol_ser[tenmin_vol_ser["tenmin_key"] == key]
            if rows.empty:
                return False, 0, 0
            idx = rows.index[0]
            prev = tenmin_vol_ser.iloc[max(0, idx - n):idx]["tenmin_vol"]
            if prev.empty:
                return False, 0, 0
            cur_vol = int(rows.iloc[0]["tenmin_vol"])
            avg_vol = int(prev.mean())
            return cur_vol >= avg_vol * mult, cur_vol, avg_vol

        # 입력 시간 기준 10분 이후부터만 허용
        # 단, 장 시작 전(09:00 이하) 등록 건은 09:00 부터 → 09:10 이전 15% 달성·고점 추적 누락 방지
        _loop_start_L = start_dt if start_dt.time() <= dt_time(9, 0) else loop_start_dt
        df = df[df["dt"] >= _loop_start_L]

        # 날짜별 시작 시간 설정 : 1월 2일 10시 시작
        if trade_date.endswith("0104"):
            start_t = dt_time(10, 0)
        else:
            start_t = dt_time(9, 0)

        # 시간 필터
        # 장 종료: 11월 19일(수능일) 16:30, 그 외 15:30
        _end_t = dt_time(16, 30) if trade_date.endswith("1119") else dt_time(15, 30)
        df = df[(df["dt"].dt.time >= start_t) & (df["dt"].dt.time <= _end_t)]

        # 시간 오름차순 정렬 (필수)
        df = df.sort_values("dt").reset_index(drop=True)

        # 고점 대비 되돌림 상태 추적
        peak_high_tenmin = basic_price   # 10분봉 완성 기준 최고 고가
        tenmin_completed_key_last = None # 마지막 처리 10분봉 키 (중복 방지)
        _now_10min_key = get_completed_10min_key(datetime.now())  # 현재 형성 중인 10분봉 키 (이 키 이상은 미완성 → 완성 판단 제외)
        order_price = 0                  # 실제 매도 주문가
        has_reached_15pct = False        # 당일 고가가 전일종가 대비 15%+ 달성 여부 (1회 True 후 유지)

        # 이탈가 이탈 후 10분봉 저가 확인 대기 상태
        breakdown_wait = {
            "active": False,          # 이탈 감시 활성화 여부
            "tenmin_key": None,       # 이탈 발생 10분봉 키
            "tenmin_low": None,       # 이탈 발생 10분봉의 저가
            "tenmin_vol_ok": None,    # 이탈 발생 10분봉 거래량 조건 충족 여부 (완성 후 확정)
            "tenmin_vol": 0,          # 이탈 발생 10분봉 거래량
            "tenmin_avg_vol": 0,      # 직전 20개 10분봉 평균 거래량
            "reason": "",             # 매도 사유 (트리거 시점 저장)
            "signal_type": "",        # 매도 신호 타입
            "effective_stop": 0,      # 트리거 시점 스탑 가격
            "order_price": 0,         # 확정 매도가 (stop_price or close_price)
        }
        downtrend_warn_last_key = _alert_keys.get("downtrend_warn")
        breakdown_notify_last_key = _alert_keys.get("L")
        _market_sell_checked = False
        sell_ord_dvsn = "00"             # 매도 주문구분 (00 지정가 / 03 최유리지정가)

        def _confirm_early_vol_L(key, dt, min_elapsed=3, n=20, mult=3.0):
            """진행 중 10분봉 경과분 비례 거래량 조기 확인: 누적 ≥ 직전 n봉 평균 × mult × 경과분/10"""
            elapsed = int((dt - key).total_seconds() // 60) + 1
            if elapsed < min_elapsed:
                return None
            prev = tenmin_vol_ser[tenmin_vol_ser["tenmin_key"] < key].tail(n)["tenmin_vol"]
            if prev.empty:
                return None
            cur_vol = int(_df_tv.loc[(_df_tv["dt"] >= key) & (_df_tv["dt"] <= dt), "거래량"].sum())
            need = prev.mean() * mult * elapsed / 10
            if cur_vol >= need:
                return f"진행중 10분봉 {elapsed}분 거래량({cur_vol:,}주) ≥ 평균×{mult:g}×{elapsed}/10({int(need):,}주)"
            return None

        def _l_order_plan(close_price, breach_price):
            """이탈 매도 주문 방식 (plan_current_sell): 실시간 현재가 지정가 (미체결 시 reorder_pending_auto_sells 5분 재주문)
            반환: (주문구분, 주문가, 설명)"""
            return plan_current_sell(stock_code, close_price, breach_price, access_token, app_key, app_secret)

        for _, row in df.iterrows():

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

                # 당일 고가가 전일종가 대비 15%+ 달성 시 플래그 True (이후 유지, 09:10 이전 포함)
                if not has_reached_15pct and prev_close and int(prev_close) > 0:
                    if high_price >= int(prev_close * 1.15):
                        has_reached_15pct = True
                        print(f"  [{stock_name}-{stock_code}] 당일 15%+ 상승 달성({row['시간']})")

                # ===============================
                # 09:10 또는 10:10 이전: 매도 판단 미처리
                # - 15% 달성 상태면 10분봉 완성 시 고점(peak_high_tenmin)만 반영
                # ===============================
                _late_open = trade_date.endswith("0104") or trade_date.endswith("1119")
                _open_cut = datetime.strptime("10:10" if _late_open else "09:10", "%H:%M").time()
                if row["dt"].time() < _open_cut:
                    if has_reached_15pct:
                        _pk_key = get_10min_key(row["dt"])
                        _pk_df = df[df["dt"].apply(get_10min_key) == _pk_key]
                        if not _pk_df.empty and row["dt"] == _pk_df["dt"].max() and _pk_key < _now_10min_key:
                            peak_high_tenmin = int(max(peak_high_tenmin, int(_pk_df["고가"].astype(int).max())))
                            tenmin_completed_key_last = _pk_key
                    continue

                # 현재 분봉 시간
                sell_ord_dvsn = "00"
                current_time = row["시간"].replace(":", "")
                vol_ratio = (acml_vol / prev_volume) * 100 if prev_volume > 0 else 0

                gain_pct = ((close_price - basic_price) / basic_price) * 100 if basic_price > 0 else 0

                # 상승추세 기준 저점 종가 이탈 → 상승추세 제외 해제 (당일 유지)
                if _trend_up and not _uptrend_broken and _up_support_price > 0 and close_price < _up_support_price:
                    _uptrend_broken = True
                    print(f"  [{stock_name}-{stock_code}] 상승추세 기준 저점({_up_support_price:,}) 종가 이탈({row['시간']}) → 이탈 감시 적용")
                _up_gate = _trend_up and not _uptrend_broken   # True 면 이탈가 감지·저가 이탈 확정·고점 되돌림 미수행

                # ===============================
                # [최우선] 추세이탈가(exit_price) 이탈 → 즉시 매도 (추세 무관, breakdown_wait 무관)
                # ===============================
                if exit_price and int(exit_price) > 0 and close_price <= int(exit_price):
                    _ep = int(exit_price)
                    _ep_dvsn, _ep_price, _ep_desc = _l_order_plan(close_price, _ep)
                    i_trail_plan = trail_plan if trail_plan else "100"
                    trail_qty = int(basic_qty * int(i_trail_plan) * 0.01)
                    trail_amt = _ep_price * trail_qty
                    trail_rate = round((100 - (_ep_price / basic_price) * 100) * -1, 2) if basic_price > 0 else 0
                    u_basic_qty = basic_qty - trail_qty
                    u_basic_amt = basic_price * u_basic_qty
                    try:
                        result = update_trading_daily_close(nick, _ep_price, trail_qty, trail_amt, trail_rate, i_trail_plan, u_basic_qty, u_basic_amt, acct_no, access_token, app_key, app_secret, stock_code, stock_name, start_date, start_time, "4", row['시간'].replace(':', '')+'00', f"추세이탈가({_ep:,})원 이탈 즉시 매도", conn, bot, chat_id, ord_dvsn=_ep_dvsn)
                        if result and verbose:
                            try:
                                message = (
                                    f"-{nick}-[{row['일자']}-{row['시간']}]{stock_name}[<code>{stock_code}</code>]"
                                    f" 수익률:{gain_pct:.1f}%, 추세이탈가({_ep:,})원 이탈 즉시 매도 ({_ep_desc})"
                                )
                                print(message)
                                send_once(bot, chat_id, message, 'trail_vol_state', resend_minutes=10, dedup_key=f"{stock_code}:trend_exit_sell", parse_mode='HTML')
                            except Exception as te:
                                print(f"텔레그램 발송 실패: {te}")
                    except Exception as e:
                        print(f"상위 호출부: 매도 함수 호출 중 예외 발생(무시됨): {e}")
                    signals.append({
                        "signal_type": "EXIT_PRICE_IMMEDIATE",
                        "종목코드": stock_code,
                        "발생일자": row["일자"],
                        "발생시간": row["시간"],
                        "매도가": _ep_price,
                        "수익률": gain_pct,
                    })
                    return signals

                # ===============================
                # 10분봉 저가 이탈 확인 대기 중인 경우
                # ===============================
                current_10min_key = get_10min_key(row["dt"])
                if breakdown_wait["active"]:
                    if current_10min_key != breakdown_wait["tenmin_key"]:
                        # 이탈 발생 10분봉이 완성됨 → 저가·거래량 확정
                        if breakdown_wait["tenmin_low"] is None:
                            trigger_key = breakdown_wait["tenmin_key"]
                            trigger_bars = df[df["dt"].apply(get_10min_key) == trigger_key]
                            if not trigger_bars.empty:
                                breakdown_wait["tenmin_low"] = trigger_bars["저가"].astype(int).min()
                                # 이탈 발생 10분봉 거래량이 직전 20개 10분봉 평균의 2배 이상인지 확인
                                vol_ok, cur_vol, avg_vol = _is_tenmin_vol_surge(trigger_key)
                                breakdown_wait["tenmin_vol_ok"] = vol_ok
                                breakdown_wait["tenmin_vol"] = cur_vol
                                breakdown_wait["tenmin_avg_vol"] = avg_vol
                                if not vol_ok:
                                    # 거래량 미충족 → 잔존 상태 방지를 위해 전체 리셋
                                    breakdown_wait.update({
                                        "active": False,
                                        "tenmin_key": None,
                                        "tenmin_low": None,
                                        "tenmin_vol_ok": None,
                                        "tenmin_vol": 0,
                                        "tenmin_avg_vol": 0,
                                        "reason": "",
                                        "signal_type": "",
                                        "effective_stop": 0,
                                        "order_price": 0,
                                    })

                    if breakdown_wait["active"] and breakdown_wait["tenmin_low"] is not None:
                        # 상승추세 아닌 거래량 조건 충족 확정 + 현재 저가가 이탈 발생 10분봉 저가 이탈 시 매도
                        if not _up_gate and low_price < breakdown_wait["tenmin_low"]:
                            sell_trigger = True
                            sell_reason = breakdown_wait["reason"] + f" → 10분봉저가({breakdown_wait['tenmin_low']:,}) 이탈 확정 (이탈봉:{breakdown_wait['tenmin_vol']:,}주/직전20봉평균:{breakdown_wait['tenmin_avg_vol']:,}주)"
                            sell_signal_type = breakdown_wait["signal_type"]
                            effective_stop = breakdown_wait["effective_stop"]
                            
                            # 시장 약세: 현재가 지정가 / 매수1호가 > 이탈가: 최유리지정가 / 그 외: 이탈가 지정가
                            sell_ord_dvsn, order_price, _ = _l_order_plan(close_price, effective_stop)
                        else:
                            # 저가 이탈 없으면 → 대기 유지
                            pass
                    else:
                        sell_trigger = False

                # 진행 중 10분봉 경과분 비례 거래량 조기 확인 (10분봉 완성 대기 없이 확정)
                if breakdown_wait["active"] and not sell_trigger and not _up_gate and current_10min_key == breakdown_wait["tenmin_key"]:
                    _early_detail = _confirm_early_vol_L(current_10min_key, row["dt"])
                    if _early_detail:
                        sell_trigger = True
                        sell_reason = breakdown_wait["reason"] + f" → {_early_detail}"
                        sell_signal_type = breakdown_wait["signal_type"]
                        effective_stop = breakdown_wait["effective_stop"]
                        sell_ord_dvsn, order_price, _ = _l_order_plan(close_price, effective_stop)

                if not breakdown_wait["active"] and not sell_trigger:

                    if has_reached_15pct:
                        # ===============================
                        # 당일 15%+ 상승 달성: 고점 대비 되돌림 (10분봉 완성 시점 판단)
                        # ===============================
                        current_10min_key_b = get_10min_key(row["dt"])
                        tenmin_df_b = df[df["dt"].apply(get_10min_key) == current_10min_key_b]
                        is_last_of_tenmin = (not tenmin_df_b.empty and row["dt"] == tenmin_df_b["dt"].max())

                        # 형성 중인 10분봉(_now_10min_key 이상)은 미완성 → 완성 판단 제외
                        if is_last_of_tenmin and current_10min_key_b != tenmin_completed_key_last and current_10min_key_b < _now_10min_key:
                            tenmin_completed_key_last = current_10min_key_b
                            # numpy.int64 → 파이썬 int 변환 (psycopg2 SQL 파라미터 호환)
                            tenmin_high_b = int(tenmin_df_b["고가"].astype(int).max())
                            tenmin_close_b = close_price  # 마지막 1분봉 종가 = 10분봉 종가

                            # 10분봉 완성 기준 고점 갱신
                            peak_high_tenmin = int(max(peak_high_tenmin, tenmin_high_b))

                            safety_margin_L = int(basic_price * 1.10)
                            peak_to_safety_L = peak_high_tenmin - safety_margin_L
                            effective_retracement_rate_L = 0.3 if row["dt"].time() >= late_session_time(trade_date) else 0.5

                            if not _up_gate and peak_high_tenmin > safety_margin_L and peak_to_safety_L >= int(safety_margin_L * 0.05):
                                peak_sell_threshold_L = peak_high_tenmin - int(peak_to_safety_L * effective_retracement_rate_L)
                                if tenmin_close_b < peak_sell_threshold_L:
                                    sell_trigger = True
                                    sell_price_b = get_valid_sell_price(max(tenmin_close_b, peak_sell_threshold_L))
                                    # 임계가는 하한으로만 사용, 실시간 현재가 기준 지정가 (plan_tenmin_sell)
                                    sell_ord_dvsn, order_price, _b_desc = plan_tenmin_sell(
                                        stock_code, sell_price_b, tenmin_close_b, _short_market_down,
                                        access_token, app_key, app_secret
                                    )
                                    sell_reason = f"고점({peak_high_tenmin:,})원 되돌림 임계({peak_sell_threshold_L:,})원 종가 이탈 (주문가 {_b_desc})"
                                    sell_signal_type = "PEAK_RETRACEMENT_B"

                        # 발동 불가 상태(peak_to_safety 미충족) fallback: stop_price 이탈 → 10분봉 저가·거래량 대기
                        if not sell_trigger:
                            _safety_m = int(basic_price * 1.10)
                            _p2s = peak_high_tenmin - _safety_m
                            _cond_b_capable = peak_high_tenmin > _safety_m and _p2s >= int(_safety_m * 0.05)
                            # 상승추세 아닌 매수가 대비 15% 이상 상승에서 이탈가(stop_price) 이탈하고 현재시간 기준 거래량 비율 초과인 경우
                            if not _up_gate and not _cond_b_capable:
                                fixed_stop = int(stop_price) if stop_price else 0
                                if fixed_stop > 0 and close_price <= fixed_stop and volume_rate_chk(current_time, vol_ratio, trade_date):

                                    # 시장 단기 하락인 경우 매도 진행
                                    if _short_market_down:
                                        breakdown_wait.update({
                                            "active": True,
                                            "tenmin_key": current_10min_key,
                                            "tenmin_low": None,
                                            "tenmin_vol_ok": None,
                                            "reason": f"이탈가({fixed_stop:,})원 이탈 [15%달성·수익률:{gain_pct:.1f}%]",
                                            "signal_type": "FIXED_STOP",
                                            "effective_stop": fixed_stop,
                                            "order_price": close_price,
                                        })                                        
                                        sell_trigger = True
                                        sell_ord_dvsn, order_price, _w_desc = _l_order_plan(close_price, fixed_stop)
                                        sell_reason = f"이탈가({fixed_stop:,})원 이탈 [15%달성·수익률:{gain_pct:.1f}%] (주문가 {_w_desc})"
                                        sell_signal_type = "FIXED_STOP"

                                        # 중복 알림 방지: 알림 1회 발송 후 재발송 없음
                                        _cur_key_str = current_10min_key.strftime("%Y%m%d%H%M")
                                        if verbose and breakdown_notify_last_key is None:
                                            breakdown_notify_last_key = _cur_key_str
                                            _write_alert_key_db(conn, acct_no, stock_code, start_date, start_time, "L", breakdown_notify_last_key)
                                            try:
                                                msg_wait = (
                                                    f"-{nick}-[{row['일자']}-{row['시간']}]{stock_name}[<code>{stock_code}</code>]"
                                                    f" 15%달성·수익률:{gain_pct:.1f}%, 이탈가({fixed_stop:,}) 이탈 [시장 약세] 매도 진행"
                                                )
                                                print(msg_wait)
                                                send_once(bot, chat_id, msg_wait, 'trail_vol_state', resend_minutes=10, dedup_key=f"{stock_code}:L_mkt_weak_15pct", parse_mode='HTML')
                                            except Exception as te:
                                                print(f"텔레그램 발송 실패: {te}")

                                    else:
                                        breakdown_wait.update({
                                            "active": True,
                                            "tenmin_key": current_10min_key,
                                            "tenmin_low": None,
                                            "tenmin_vol_ok": None,
                                            "reason": f"이탈가({fixed_stop:,})원 이탈 [15%달성·수익률:{gain_pct:.1f}%]",
                                            "signal_type": "FIXED_STOP",
                                            "effective_stop": fixed_stop,
                                            "order_price": 0,
                                        })
                                        # 중복 알림 방지: 알림 1회 발송 후 재발송 없음
                                        _cur_key_str = current_10min_key.strftime("%Y%m%d%H%M")
                                        if verbose and breakdown_notify_last_key is None:
                                            breakdown_notify_last_key = _cur_key_str
                                            _write_alert_key_db(conn, acct_no, stock_code, start_date, start_time, "L", breakdown_notify_last_key)
                                            try:
                                                msg_wait = (
                                                    f"-{nick}-[{row['일자']}-{row['시간']}]{stock_name}[<code>{stock_code}</code>]"
                                                    f" 15%달성·수익률:{gain_pct:.1f}%, 이탈가({fixed_stop:,}) 이탈 감지 → 10분봉 저가 이탈 대기"
                                                )
                                                print(msg_wait)
                                                send_once(bot, chat_id, msg_wait, 'trail_vol_state', resend_minutes=10, dedup_key=f"{stock_code}:L_wait_15pct", parse_mode='HTML')
                                            except Exception as te:
                                                print(f"텔레그램 발송 실패: {te}")

                    else:
                        # ===============================
                        # 당일 15%+ 미달성: 이탈가(stop_price) 이탈 → 10분봉 저가·거래량 대기
                        # ===============================
                        fixed_stop = int(stop_price) if stop_price else 0

                        # 상승추세 아닌 이탈가(stop_price) 이탈하고, 현재시간 기준 거래량 비율 초과한 경우
                        if not _up_gate and fixed_stop > 0 and close_price <= fixed_stop and volume_rate_chk(current_time, vol_ratio, trade_date):

                            # 시장 단기 하락인 경우 매도 진행
                            if _short_market_down:
                                breakdown_wait.update({
                                    "active": True,
                                    "tenmin_key": current_10min_key,
                                    "tenmin_low": None,
                                    "tenmin_vol_ok": None,
                                    "reason": f"이탈가({fixed_stop:,})원 이탈 [수익률:{gain_pct:.1f}%]",
                                    "signal_type": "FIXED_STOP",
                                    "effective_stop": fixed_stop,
                                    "order_price": close_price,
                                })                                
                                sell_trigger = True
                                sell_ord_dvsn, order_price, _w_desc = _l_order_plan(close_price, fixed_stop)
                                sell_reason = f"이탈가({fixed_stop:,})원 이탈 [수익률:{gain_pct:.1f}%] (주문가 {_w_desc})"
                                sell_signal_type = "FIXED_STOP"

                                # 중복 알림 방지: 알림 1회 발송 후 재발송 없음
                                _cur_key_str = current_10min_key.strftime("%Y%m%d%H%M")
                                if verbose and breakdown_notify_last_key is None:
                                    breakdown_notify_last_key = _cur_key_str
                                    _write_alert_key_db(conn, acct_no, stock_code, start_date, start_time, "L", breakdown_notify_last_key)
                                    try:
                                        msg_wait = (
                                            f"-{nick}-[{row['일자']}-{row['시간']}]{stock_name}[<code>{stock_code}</code>]"
                                            f" 수익률:{gain_pct:.1f}%, 이탈가({fixed_stop:,}) 이탈 [시장 약세] 매도 진행"
                                        )
                                        print(msg_wait)
                                        send_once(bot, chat_id, msg_wait, 'trail_vol_state', resend_minutes=10, dedup_key=f"{stock_code}:L_mkt_weak", parse_mode='HTML')
                                    except Exception as te:
                                        print(f"텔레그램 발송 실패: {te}")

                            else:
                                breakdown_wait.update({
                                    "active": True,
                                    "tenmin_key": current_10min_key,
                                    "tenmin_low": None,
                                    "tenmin_vol_ok": None,
                                    "reason": f"이탈가({fixed_stop:,})원 이탈 [수익률:{gain_pct:.1f}%]",
                                    "signal_type": "FIXED_STOP",
                                    "effective_stop": fixed_stop,
                                    "order_price": 0,
                                })                                
                                # 중복 알림 방지: 알림 1회 발송 후 재발송 없음
                                _cur_key_str = current_10min_key.strftime("%Y%m%d%H%M")
                                if verbose and breakdown_notify_last_key is None:
                                    breakdown_notify_last_key = _cur_key_str
                                    _write_alert_key_db(conn, acct_no, stock_code, start_date, start_time, "L", breakdown_notify_last_key)
                                    try:
                                        msg_wait = (
                                            f"-{nick}-[{row['일자']}-{row['시간']}]{stock_name}[<code>{stock_code}</code>]"
                                            f" 수익률:{gain_pct:.1f}%, 이탈가({fixed_stop:,}) 이탈 감지 → 10분봉 저가 이탈 대기"
                                        )
                                        print(msg_wait)
                                        send_once(bot, chat_id, msg_wait, 'trail_vol_state', resend_minutes=10, dedup_key=f"{stock_code}:L_wait", parse_mode='HTML')
                                    except Exception as te:
                                        print(f"텔레그램 발송 실패: {te}")

                # =====================
                # 하락추세 이탈 사전 경고
                # =====================
                _downtrend_start  = "101000" if (trade_date.endswith("0104") or trade_date.endswith("1119")) else "091000"
                _downtrend_warn_end = "161000" if trade_date.endswith("1119") else "151000"
                if (current_time >= _downtrend_start and current_time < _downtrend_warn_end and _trend_down and close_price < _trend_ref_price and row["dt"] == df["dt"].max()):
                        # 매분 재순회 시 과거 10분봉 재방문으로 인한 중복 알림 방지
                        _cur_key_str = current_10min_key.strftime("%Y%m%d%H%M")
                        if downtrend_warn_last_key is None:
                            downtrend_warn_last_key = _cur_key_str
                            _write_alert_key_db(conn, acct_no, stock_code, start_date, start_time, "downtrend_warn", downtrend_warn_last_key)
                            try:
                                msg_warn = (
                                    f"-{nick}-[{row['일자']}-{row['시간']}]{stock_name}[<code>{stock_code}</code>]"
                                    f" [사전경고] 종가:{close_price:,}원 하락추세:{_trend_ref_price:,}원 이탈"
                                )
                                # 전량매도 버튼(downtrend_sell:) 미사용 : 통합 봇에서는 콜백 처리 불가
                                print(msg_warn)
                                send_once(bot, chat_id, msg_warn, 'trail_vol_state', resend_minutes=10, dedup_key=f"{stock_code}:downtrend_warn", parse_mode='HTML')
                            except Exception as te:
                                print(f"텔레그램 발송 실패: {te}")
                            # _w_mkt_data = _mkt_trend_pre
                            # # 해당 종목의 코스피 또는 코스닥의 단기 하락
                            # if _w_mkt_data:
                            #     _w_stk_mkt        = _stk_mkt_pre
                            #     _w_allow_ratio    = _w_mkt_data['market_ratio']
                            #     _w_total_invested = _get_total_invested_real(acct_no, conn)
                            #     _w_invest_base      = _w_mkt_data['tot_evlu_amt']
                            #     _w_allowed_invest = int(_w_invest_base * _w_allow_ratio / 100) if _w_invest_base > 0 else 0
                            #     _w_excess_invest  = _w_total_invested - _w_allowed_invest
                            #     _w_invest_pct     = round(_w_total_invested / _w_invest_base * 100, 1) if _w_invest_base > 0 else 0
                            #     _w_mid_key        = 'kospi_mid'  if _w_stk_mkt == 'KOSPI' else 'kosdak_mid'
                            #     _w_long_key       = 'kospi_long' if _w_stk_mkt == 'KOSPI' else 'kosdak_long'
                            #     _w_mid_str        = '상승' if _w_mkt_data.get(_w_mid_key)  == '03' else '하락'
                            #     _w_long_str       = '상승' if _w_mkt_data.get(_w_long_key) == '05' else '하락'

                            #     # 트레이딩 매입금액이 시징비율허용된 금액보다 큰 경우
                            #     if _w_excess_invest > 0 and close_price > 0:
                            #         _w_qty        = min(int(basic_qty), max(1, (_w_excess_invest + close_price - 1) // close_price))
                            #         _w_plan       = round(_w_qty / basic_qty * 100) if basic_qty > 0 else 100
                            
                            #         try:
                            #             msg_warn = (
                            #                 f"-{nick}-[{row['일자']}-{row['시간']}]{stock_name}[<code>{stock_code}</code>]"
                            #                 f" [사전경고] 종가:{close_price:,}원 하락추세:{_trend_ref_price:,}원 이탈"
                            #                 f" 시장흐름[{_w_stk_mkt}] 중기:{_w_mid_str}/장기:{_w_long_str}"
                            #                 f" 시장허용:{_w_allow_ratio}%({_w_allowed_invest:,}원)"
                            #                 f" 현재진행:{_w_invest_pct}%({_w_total_invested:,}원)"
                            #                 f" 초과:{_w_excess_invest:,}원→{_w_plan}% 매도 필요"
                            #             )
                            #             _cb_data = f"prevlow_sell:{stock_name}:{stock_code}:{basic_qty}"
                            #             sell_btn = InlineKeyboardButton(
                            #                 text=f"하락추세({_trend_ref_price:,}원) 이탈 전량매도",
                            #                 callback_data=_cb_data
                            #             )
                            #             markup = InlineKeyboardMarkup([[sell_btn]])
                            #             print(msg_warn)
                            #             bot.send_message(chat_id=chat_id, text=msg_warn, parse_mode='HTML', reply_markup=markup)
                            #             # 콜백 수신은 reservebot.py 의 callback_get 에서 처리 (get_updates 충돌 방지)
                            #         except Exception as te:
                            #             print(f"텔레그램 발송 실패: {te}")

                # ===============================
                # 15:10(또는 11월 19일 16:10) 이후 하락추세 매도 — 제외 (L_DOWNTREND_SELL_1510 = False)
                # ===============================
                _downtrend_cutoff = "161000" if trade_date.endswith("1119") else "151000"
                if (L_DOWNTREND_SELL_1510 and not breakdown_wait["active"] and not sell_trigger and current_time >= _downtrend_cutoff and _trend_down and close_price < _trend_ref_price and not _market_sell_checked and row["dt"] == df["dt"].max()):
                    _market_sell_checked = True

                    print(f"-{nick}-[{row['일자']}-{row['시간']}]{stock_name}[{stock_code}] [장종료전] 종가:{close_price:,}원 하락추세:{_trend_ref_price:,}원 이탈")
                    _dt_dvsn, _dt_price, _dt_desc = _l_order_plan(close_price, int(_trend_ref_price))
                    _mkt_reason = f"[장종료전] 종가:{close_price:,}원 하락추세:{_trend_ref_price:,}원 이탈 (주문가 {_dt_desc})"
                    try:
                        update_trading_daily_close(
                            nick, _dt_price, basic_qty, _dt_price * basic_qty, round((_dt_price / basic_price - 1) * 100, 2) if basic_price > 0 else 0,
                            "100", basic_qty, _dt_price * basic_qty, acct_no,
                            access_token, app_key, app_secret,
                            stock_code, stock_name, start_date, start_time, "4",
                            row['시간'].replace(':', '') + '00', _mkt_reason, conn, bot, chat_id
                        )
                        try:
                            _msg_mkt = (
                                f"-{nick}-[{row['일자']}-{row['시간']}]"
                                f"{stock_name}[<code>{stock_code}</code>]"
                                f" {_mkt_reason}"
                            )
                            send_once(bot, chat_id, _msg_mkt, 'trail_vol_state', resend_minutes=10, dedup_key=f"{stock_code}:mkt_sell", parse_mode='HTML')
                        except Exception as te:
                            print(f"텔레그램 발송 실패: {te}")
                    except Exception as e:
                        print(f"시장흐름 매도 함수 호출 오류(무시됨): {e}")
                    signals.append({
                        "signal_type": "DOWNTREND_SELL",
                        "종목코드": stock_code, 
                        "발생일자": row["일자"],
                        "발생시간": row["시간"], 
                        "매도수량": basic_qty,
                        "매도가격": _dt_price,
                    })
                    return signals
                    # _mkt_data = _mkt_trend_pre
                    # # 해당 종목의 코스피 또는 코스닥의 단기 하락
                    # if _mkt_data:
                    #     _stk_mkt        = _stk_mkt_pre
                    #     _allow_ratio    = _mkt_data['market_ratio']
                    #     _total_invested = _get_total_invested_real(acct_no, conn)
                    #     _invest_base    = _mkt_data['tot_evlu_amt']
                    #     _allowed_invest = int(_invest_base * _allow_ratio / 100) if _invest_base > 0 else 0
                    #     _excess_invest  = _total_invested - _allowed_invest
                    #     _invest_pct     = round(_total_invested / _invest_base * 100, 1) if _invest_base > 0 else 0
                    #     _mid_key  = 'kospi_mid'  if _stk_mkt == 'KOSPI' else 'kosdak_mid'
                    #     _long_key = 'kospi_long' if _stk_mkt == 'KOSPI' else 'kosdak_long'
                    #     _mid_str  = '상승' if _mkt_data.get(_mid_key)  == '03' else '하락'
                    #     _long_str = '상승' if _mkt_data.get(_long_key) == '05' else '하락'

                    #     # 트레이딩 매입금액이 시징비율허용된 금액보다 큰 경우
                    #     if _excess_invest > 0 and close_price > 0:
                    #         _mkt_qty    = min(int(basic_qty), max(1, (_excess_invest + close_price - 1) // close_price))
                    #         _trail_plan = round(_mkt_qty / basic_qty * 100) if basic_qty > 0 else 100
                    #         _mkt_amt    = close_price * _mkt_qty
                    #         _mkt_rate   = round((close_price / basic_price - 1) * 100, 2) if basic_price > 0 else 0
                    #         _u_qty      = basic_qty - _mkt_qty
                    #         _u_amt      = basic_price * _u_qty
                    #         _new_tp     = "4" if _mkt_qty >= basic_qty else "L"
                    #         _mkt_reason = (f"시장흐름[{_stk_mkt}] 중기:{_mid_str}/장기:{_long_str}"
                    #                       f" 시장허용:{_allow_ratio}%({_allowed_invest:,}원)"
                    #                       f" 현재진행:{_invest_pct}%({_total_invested:,}원)"
                    #                       f" 초과:{_excess_invest:,}원→{_trail_plan}% 매도 진행")
                    #         print(f"-{nick}-[{row['일자']}-{row['시간']}]{stock_name}[{stock_code}]"
                    #               f" [장종료전] 종가:{close_price:,}원 하락추세:{_trend_ref_price:,}원 이탈"
                    #               f" {_mkt_reason}")
                    #         try:
                    #             update_trading_daily_close(
                    #                 nick, close_price, _mkt_qty, _mkt_amt, _mkt_rate,
                    #                 str(_trail_plan), _u_qty, _u_amt, acct_no,
                    #                 access_token, app_key, app_secret,
                    #                 stock_code, stock_name, start_date, start_time, _new_tp,
                    #                 row['시간'].replace(':', '') + '00', _mkt_reason, conn, bot, chat_id
                    #             )
                    #             try:
                    #                 _msg_mkt = (
                    #                     f"-{nick}-[{row['일자']}-{row['시간']}]"
                    #                     f"{stock_name}[<code>{stock_code}</code>]"
                    #                     f" [장종료전 매도] 종가:{close_price:,}원 하락추세:{_trend_ref_price:,}원 이탈"
                    #                     f" {_mkt_reason}"
                    #                 )
                    #                 print(_msg_mkt)
                    #                 bot.send_message(chat_id=chat_id, text=_msg_mkt, parse_mode='HTML')
                    #             except Exception as te:
                    #                 print(f"텔레그램 발송 실패: {te}")
                    #         except Exception as e:
                    #             print(f"시장흐름 매도 함수 호출 오류(무시됨): {e}")
                    #         signals.append({
                    #             "signal_type":  "MARKET_TREND_SELL",
                    #             "종목코드":      stock_code, "발생일자": row["일자"],
                    #             "발생시간":      row["시간"], "시장": _stk_mkt,
                    #             "허용비율":      _allow_ratio,
                    #             "현재투자비율":  _invest_pct,
                    #             "매도수량":      int(_mkt_qty), "매도가격": close_price,
                    #         })
                    #         return signals

                # ===============================
                # 매도 실행 (공통)
                # ===============================
                if sell_trigger:
                    breakdown_wait["active"] = False

                    i_trail_plan = trail_plan if trail_plan else "100"
                    trail_qty = int(basic_qty * int(i_trail_plan) * 0.01)
                    trail_amt = order_price * trail_qty
                    trail_rate = round((100 - (order_price / basic_price) * 100) * -1, 2) if basic_price > 0 else 0
                    u_basic_qty = basic_qty - trail_qty
                    u_basic_amt = basic_price * u_basic_qty

                    try:
                        result = update_trading_daily_close(nick, order_price, trail_qty, trail_amt, trail_rate, i_trail_plan, u_basic_qty, u_basic_amt, acct_no, access_token, app_key, app_secret, stock_code, stock_name, start_date, start_time, "4", row['시간'].replace(':', '')+'00', sell_reason, conn, bot, chat_id, ord_dvsn=sell_ord_dvsn)
                        if result and verbose:
                            try:
                                _ord_desc_L = "최유리지정가" if sell_ord_dvsn == "03" else "지정가"
                                if sell_signal_type == "PEAK_RETRACEMENT_B":
                                    message = (
                                        f"-{nick}-[{row['일자']}-{row['시간']}]{stock_name}[<code>{stock_code}</code>]"
                                        f" {sell_reason}, 고점:{peak_high_tenmin:,}원, 현재가:{close_price:,}원"
                                    )
                                else:
                                    message = (
                                        f"-{nick}-[{row['일자']}-{row['시간']}]{stock_name}[<code>{stock_code}</code>]"
                                        f" {sell_reason}, {_ord_desc_L} 매도가:{order_price:,}원, 현재가:{close_price:,}원"
                                    )
                                print(message)
                                send_once(bot, chat_id, message, 'trail_vol_state', resend_minutes=10, dedup_key=f"{stock_code}:{sell_signal_type}", parse_mode='HTML')
                            except Exception as te:
                                print(f"텔레그램 발송 실패: {te}")
                    except Exception as e:
                        print(f"상위 호출부: 매도 함수 호출 중 예외 발생(무시됨): {e}")

                    if sell_signal_type == "PEAK_RETRACEMENT_B":
                        signals.append({
                            "signal_type": sell_signal_type,
                            "종목명": stock_name,
                            "종목코드": stock_code,
                            "발생일자": row["일자"],
                            "발생시간": row["시간"],
                            "매도가": order_price,
                            "고점": peak_high_tenmin,
                            "수익률": gain_pct,
                        })
                    else:
                        signals.append({
                            "signal_type": sell_signal_type,
                            "종목코드": stock_code,
                            "발생일자": row["일자"],
                            "발생시간": row["시간"],
                            "이탈가격": order_price,
                            "수익률": gain_pct,
                        })
                    return signals

    else:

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

        _start_time = "163000" if trade_date.endswith("1119") else "153000"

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

        # 입력 시간 기준 10분 이후부터만 허용
        # 단, 장 시작 전(09:00 이하) 등록 건은 09:00 부터 → 09:00~09:10 첫 10분봉 돌파·기준봉 누락 방지
        _loop_start_12 = start_dt if start_dt.time() <= dt_time(9, 0) else loop_start_dt
        df = df[df["dt"] >= _loop_start_12]

        # 날짜별 시작 시간 설정 : 1월 4일 10시 시작
        if trade_date.endswith("0104"):
            start_t = dt_time(10, 0)
        else:
            start_t = dt_time(9, 0)

        # 시간 필터
        # 장 종료: 11월 19일(수능일) 16:30, 그 외 15:30
        _end_t = dt_time(16, 30) if trade_date.endswith("1119") else dt_time(15, 30)
        df = df[(df["dt"].dt.time >= start_t) & (df["dt"].dt.time <= _end_t)]

        # 시간 오름차순 정렬 (필수)
        df = df.sort_values("dt").reset_index(drop=True)

        # trail_tp='1' 이탈가 이탈 후 10분봉 저가·거래량 대기 상태
        if trail_tp == '1':
            _df_tv_1 = df.copy()
            _df_tv_1["거래량"] = _df_tv_1["거래량"].astype(int)
            _df_tv_1["_tk"] = _df_tv_1["dt"].apply(get_10min_key)
            tenmin_vol_ser_1 = (
                _df_tv_1.groupby("_tk")["거래량"].sum()
                .reset_index()
                .rename(columns={"_tk": "tenmin_key", "거래량": "tenmin_vol"})
                .sort_values("tenmin_key")
                .reset_index(drop=True)
            )

            def _is_tenmin_vol_surge_1(key, n=20, mult=2.0):
                """이탈 발생 10분봉 거래량이 직전 n개 10분봉 평균의 mult배 이상인지 확인
                반환: (충족여부: bool, 이탈봉거래량: int, 직전평균거래량: int)
                """
                rows = tenmin_vol_ser_1[tenmin_vol_ser_1["tenmin_key"] == key]
                if rows.empty:
                    return False, 0, 0
                idx = rows.index[0]
                prev = tenmin_vol_ser_1.iloc[max(0, idx - n):idx]["tenmin_vol"]
                if prev.empty:
                    return False, 0, 0
                cur_vol = int(rows.iloc[0]["tenmin_vol"])
                avg_vol = int(prev.mean())
                return cur_vol >= avg_vol * mult, cur_vol, avg_vol

            _cached_alert_key_1 = _alert_keys.get("1")
            breakdown_wait_1 = {
                "active": False,             # 이탈 감시 활성화 여부
                "tenmin_key": None,          # 이탈 발생 10분봉 키
                "tenmin_low": None,          # 이탈 발생 10분봉 저가 (완성 후 확정)
                "tenmin_vol_ok": None,       # 거래량 조건 충족 여부 (완성 후 확정)
                "tenmin_vol": 0,             # 이탈 발생 10분봉 거래량
                "tenmin_avg_vol": 0,         # 직전 20개 10분봉 평균 거래량
                "sell_label": "",            # 매도 사유 ('손절매도' / '이탈매도')
                "sell_on_candle_close": False,  # True: 10분봉 완성 시점에 즉시 매도 (_short_market_down 케이스)
                "last_alert_tenmin_key": _cached_alert_key_1,  # 스케줄러 재호출 간 유지 (10분 중복 방지)
                "wait_dt": None,             # 매도 대기 등록(대기 메시지) 1분봉 시각 → SELL_WAIT_DELAY_MIN 경과 후 매도
            }

            _vol_1min_1 = df["거래량"].astype(int)

            def _confirm_early_vol_1(key, dt, min_elapsed=3, n=20, mult=2.0):
                """진행 중 10분봉 경과분 비례 거래량 조기 확인: 누적 ≥ 직전 n봉 평균 × mult × 경과분/10"""
                elapsed = int((dt - key).total_seconds() // 60) + 1
                if elapsed < min_elapsed:
                    return None
                prev = tenmin_vol_ser_1[tenmin_vol_ser_1["tenmin_key"] < key].tail(n)["tenmin_vol"]
                if prev.empty:
                    return None
                cur_vol = int(_vol_1min_1[(df["dt"] >= key) & (df["dt"] <= dt)].sum())
                need = prev.mean() * mult * elapsed / 10
                if cur_vol >= need:
                    return f"진행중 10분봉 {elapsed}분 거래량({cur_vol:,}주) ≥ 평균×{mult}×{elapsed}/10({int(need):,}주)"
                return None

            def _sell_breakdown_1(row, close_price, breakdown_check, detail):
                """시장 약세: 현재가 지정가(100%) / 그 외: 매수1호가(최유리지정가) > 이탈가면 최유리지정가, 아니면 이탈가 지정가(50%)
                이탈가는 최종이탈가 이탈이면 최종이탈가, 이탈가 이탈이면 이탈가(stop_price)"""
                sell_label = breakdown_wait_1["sell_label"]
                breach_price = int(exit_price) if sell_label == "최종이탈가 매도" else int(stop_price)
                ord_dvsn, order_price, price_desc = plan_breakdown_sell(
                    stock_code, close_price, breach_price, _short_market_down, access_token, app_key, app_secret
                )
                i_trail_plan = trail_plan if trail_plan else ("100" if _short_market_down else "50")
                trail_rate = round((100 - (order_price / basic_price) * 100) * -1, 2) if basic_price > 0 else 0
                trail_qty = int(basic_qty * int(i_trail_plan) * 0.01)
                trail_amt = order_price * trail_qty
                u_basic_qty = basic_qty - trail_qty
                u_basic_amt = basic_price * u_basic_qty
                try:
                    result = update_trading_close(nick, order_price, trail_qty, trail_amt, trail_rate, i_trail_plan, u_basic_qty, u_basic_amt, acct_no, access_token, app_key, app_secret, stock_code, stock_name, start_date, start_time, "4", row['시간'].replace(':', '')+'00', sell_label, conn, bot, chat_id, ord_dvsn=ord_dvsn)
                    if result and verbose:
                        try:
                            message = (
                                f"-{nick}-[{row['일자']}-{row['시간']}]{stock_name}[<code>{stock_code}</code>]"
                                f" 돌파 전 이탈 확정({detail}) → {sell_label} ({price_desc})"
                            )
                            print(message)
                            send_once(bot, chat_id, message, 'trail_vol_state', resend_minutes=10, dedup_key=f"{stock_code}:breakdown_before_breakout", parse_mode='HTML')
                        except Exception as te:
                            print(f"텔레그램 발송 실패: {te}")
                except Exception as e:
                    print(f"상위 호출부: 매도 함수 호출 중 예외 발생(무시됨): {e}")
                signals.append({
                    "signal_type": "BREAKDOWN_BEFORE_BREAKOUT",
                    "종목명": stock_name,
                    "종목코드": stock_code,
                    "발생일자": row["일자"],
                    "발생시간": row["시간"],
                    "이탈가격": breakdown_check,
                    "확정사유": detail,
                })
                return signals

        # 현재 형성 중인 10분봉 키 — 이 키와 같거나 이후 봉은 미완성이므로 스킵
        current_10min_key = get_completed_10min_key(datetime.now())
        for _, row in df.iterrows():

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

                current_time = row["dt"].time()

                # ===============================
                # 돌파 10분봉 완성 → 기준봉 확정 (09:10 이전·고저 동일 분봉 포함 항상 수행)
                # 돌파 시점 기준봉은 형성 중 10분봉의 그 시점까지 데이터(부분값)이므로,
                # 해당 10분봉 마지막 1분봉 + 봉 완성 후에 전체 봉 저가·고가·거래량으로 갱신
                # ===============================
                if tenmin_state["base_low"] is not None and tenmin_state["base_key"] is not None \
                        and get_10min_key(row["dt"]) == tenmin_state["base_key"] \
                        and tenmin_state["base_key"] < current_10min_key:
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
                            message = (
                                f"-{nick}-[{tenmin_state['base_key'].strftime('%Y%m%d %H:%M')}]{stock_name}[<code>{stock_code}</code>] 돌파 10분봉 완성 기준봉 확정"
                                f" 고가 : {_bk_high:,}원, 저가 : {_bk_low:,}원, 거래량 : {_bk_vol:,}주"
                                f" (돌파 시점 고가 {_bk_prev[1]:,}원, 저가 {_bk_prev[0]:,}원, 거래량 {_bk_prev[2]:,}주)"
                            )
                            print(message)
                        continue

                if high_price > low_price:
                    if trade_date.endswith("0104") or trade_date.endswith("1119"):
                        pre_market = current_time < datetime.strptime("10:10", "%H:%M").time()
                    else:
                        pre_market = current_time < datetime.strptime("09:10", "%H:%M").time()

                    # ===============================
                    # 상한가 도달 시 절반 매도 (trail_tp='1','2' 공통, 09:10 이전 포함)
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
                                    send_once(bot, chat_id, message, 'trail_vol_state', resend_minutes=10, dedup_key=f"{stock_code}:upper_limit_sell", parse_mode='HTML')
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
                    # 기준봉 미생성 상태 → 목표가 돌파 시 기준봉 생성 (09:10 또는 10:10 이전에도 수행)
                    # - 09:10(10:10) 이전: 기준봉 미생성 상태에서 목표가 돌파 판단만 수행 (이탈가 감지는 제외)
                    # ===============================
                    if not pre_market or tenmin_state["base_low"] is None:
                        if tenmin_state["base_low"] is None:
                            chk_vol = volumn if volumn else 0
                            if trail_tp == '1':
                                # ── breakdown_wait_1 대기 중: 10분봉 완성 후 저가·거래량 확인 ──
                                if breakdown_wait_1["active"]:
                                    current_10min_key_1 = get_10min_key(row["dt"])

                                    if current_10min_key_1 == breakdown_wait_1["tenmin_key"]:
                                        # 2단계: 진행 중 10분봉 경과분 비례 거래량 조기 확인
                                        _detail_1 = _confirm_early_vol_1(current_10min_key_1, row["dt"])
                                        if _detail_1 and _sell_wait_elapsed(breakdown_wait_1, row["dt"]):
                                            return _sell_breakdown_1(row, close_price, breakdown_check, _detail_1)
                                    else:
                                        # sell_on_candle_close: _short_market_down 이탈가 이탈 → 해당 10분봉 완성 시 즉시 매도
                                        # (tenmin_low 이탈 대기 없이 봉 완성 시점에 현재가로 매도)
                                        # 대기 메시지 후 SELL_WAIT_DELAY_MIN 경과 전이면 대기 유지 (저가·거래량 확정 단계 미수행 → 대기 해제 방지)
                                        if breakdown_wait_1.get("sell_on_candle_close"):
                                            if _sell_wait_elapsed(breakdown_wait_1, row["dt"]):
                                                return _sell_breakdown_1(row, close_price, breakdown_check, "[시장 약세] 이탈 10분봉 완성")

                                        # 3단계: 이탈 발생 10분봉 완성 → 저가·거래량 확정
                                        elif breakdown_wait_1["tenmin_low"] is None:
                                            trigger_key_1 = breakdown_wait_1["tenmin_key"]
                                            trigger_bars_1 = df[df["dt"].apply(get_10min_key) == trigger_key_1]
                                            if not trigger_bars_1.empty:
                                                breakdown_wait_1["tenmin_low"] = trigger_bars_1["저가"].astype(int).min()
                                                vol_ok_1, cur_vol_1, avg_vol_1 = _is_tenmin_vol_surge_1(trigger_key_1)
                                                breakdown_wait_1["tenmin_vol_ok"] = vol_ok_1
                                                breakdown_wait_1["tenmin_vol"] = cur_vol_1
                                                breakdown_wait_1["tenmin_avg_vol"] = avg_vol_1
                                                if not vol_ok_1:
                                                    # 거래량 미충족 → 잔존 상태 방지를 위해 전체 리셋
                                                    # last_alert_tenmin_key 는 유지 (동일 10분봉 내 재알림 방지)
                                                    breakdown_wait_1.update({
                                                        "active": False,
                                                        "tenmin_key": None,
                                                        "tenmin_low": None,
                                                        "tenmin_vol_ok": None,
                                                        "tenmin_vol": 0,
                                                        "tenmin_avg_vol": 0,
                                                        "sell_label": "",
                                                    })

                                    # 현재 분봉 저가가 이탈 10분봉 저가 이탈 시 매도
                                    if breakdown_wait_1["tenmin_low"] is not None and low_price < breakdown_wait_1["tenmin_low"] and _sell_wait_elapsed(breakdown_wait_1, row["dt"]):
                                        _detail_1 = (
                                            f"10분봉저가({breakdown_wait_1['tenmin_low']:,}) 이탈, "
                                            f"이탈봉:{breakdown_wait_1['tenmin_vol']:,}주/직전20봉평균:{breakdown_wait_1['tenmin_avg_vol']:,}주"
                                        )
                                        return _sell_breakdown_1(row, close_price, breakdown_check, _detail_1)

                                # ── 이탈 감지: 즉시 매도 대신 10분봉 저가·거래량 대기 등록 ──
                                else:
                                    # 최종이탈가(exit_price) 이탈
                                    if not pre_market and breakdown_check <= exit_price and acml_vol > chk_vol:
                                        current_10min_key_1 = get_10min_key(row["dt"])
                                        breakdown_wait_1.update({
                                            "active": True,
                                            "tenmin_key": current_10min_key_1,
                                            "wait_dt": row["dt"],            # 매도 대기 등록(대기 메시지) 1분봉 시각
                                            "tenmin_low": None,
                                            "tenmin_vol_ok": None,
                                            "sell_label": "최종이탈가 매도",
                                        })

                                        # 시장 단기 하락인 경우 10분봉 완성 후 매도 대기
                                        if _short_market_down:
                                            breakdown_wait_1["sell_on_candle_close"] = True

                                            # 15시 이전까지 중복 알림 방지: 알림 1회 발송 후 재발송 없음
                                            _cur_key_str = current_10min_key_1.strftime("%Y%m%d%H%M")
                                            if breakdown_wait_1["last_alert_tenmin_key"] is None:
                                                breakdown_wait_1["last_alert_tenmin_key"] = _cur_key_str
                                                _write_alert_key_db(conn, acct_no, stock_code, start_date, start_time, "1", breakdown_wait_1["last_alert_tenmin_key"])
                                                try:
                                                    message = (
                                                        f"-{nick}-[{row['일자']}-{row['시간']}]{stock_name}[<code>{stock_code}</code>] 최종이탈가({exit_price:,})원 이탈 [시장 약세] 10분봉 완성 후 매도 대기"
                                                    )
                                                    print(message)
                                                    send_once(bot, chat_id, message, 'trail_vol_state', resend_minutes=10, dedup_key=f"{stock_code}:exit_price_mkt_weak", parse_mode='HTML')
                                                except Exception as te:
                                                    print(f"텔레그램 발송 실패: {te}")

                                        else:
                                            # 15시 이전까지 중복 알림 방지: 알림 1회 발송 후 재발송 없음
                                            _cur_key_str = current_10min_key_1.strftime("%Y%m%d%H%M")
                                            if breakdown_wait_1["last_alert_tenmin_key"] is None:
                                                breakdown_wait_1["last_alert_tenmin_key"] = _cur_key_str
                                                _write_alert_key_db(conn, acct_no, stock_code, start_date, start_time, "1", breakdown_wait_1["last_alert_tenmin_key"])
                                                try:
                                                    message = (
                                                        f"-{nick}-[{row['일자']}-{row['시간']}]{stock_name}[<code>{stock_code}</code>] 최종이탈가({exit_price:,})원 이탈 대기"
                                                    )
                                                    print(message)
                                                    send_once(bot, chat_id, message, 'trail_vol_state', resend_minutes=10, dedup_key=f"{stock_code}:exit_price_wait", parse_mode='HTML')
                                                except Exception as te:
                                                    print(f"텔레그램 발송 실패: {te}")            

                                    # 이탈가(stop_price) 이탈
                                    elif not pre_market and breakdown_check <= stop_price and acml_vol > chk_vol:
                                        current_10min_key_1 = get_10min_key(row["dt"])
                                        breakdown_wait_1.update({
                                            "active": True,
                                            "tenmin_key": current_10min_key_1,
                                            "wait_dt": row["dt"],            # 매도 대기 등록(대기 메시지) 1분봉 시각
                                            "tenmin_low": None,
                                            "tenmin_vol_ok": None,
                                            "sell_label": "이탈가 매도",
                                        })

                                        # 시장 단기 하락인 경우 10분봉 완성 후 매도 대기
                                        if _short_market_down:
                                            breakdown_wait_1["sell_on_candle_close"] = True

                                            # 15시 이전까지 중복 알림 방지: 알림 1회 발송 후 재발송 없음
                                            _cur_key_str = current_10min_key_1.strftime("%Y%m%d%H%M")
                                            if breakdown_wait_1["last_alert_tenmin_key"] is None:
                                                breakdown_wait_1["last_alert_tenmin_key"] = _cur_key_str
                                                _write_alert_key_db(conn, acct_no, stock_code, start_date, start_time, "1", breakdown_wait_1["last_alert_tenmin_key"])
                                                try:
                                                    message = (
                                                        f"-{nick}-[{row['일자']}-{row['시간']}]{stock_name}[<code>{stock_code}</code>] 이탈가({stop_price:,})원 이탈 [시장 약세] 10분봉 완성 후 매도 대기"
                                                    )
                                                    print(message)
                                                    send_once(bot, chat_id, message, 'trail_vol_state', resend_minutes=10, dedup_key=f"{stock_code}:stop_price_mkt_weak", parse_mode='HTML')
                                                except Exception as te:
                                                    print(f"텔레그램 발송 실패: {te}")

                                        else:    
                                            # 15시 이전까지 중복 알림 방지: 알림 1회 발송 후 재발송 없음
                                            _cur_key_str = current_10min_key_1.strftime("%Y%m%d%H%M")
                                            if breakdown_wait_1["last_alert_tenmin_key"] is None:
                                                breakdown_wait_1["last_alert_tenmin_key"] = _cur_key_str
                                                _write_alert_key_db(conn, acct_no, stock_code, start_date, start_time, "1", breakdown_wait_1["last_alert_tenmin_key"])
                                                try:
                                                    message = (
                                                        f"-{nick}-[{row['일자']}-{row['시간']}]{stock_name}[<code>{stock_code}</code>] 이탈가({stop_price:,})원 이탈 대기"
                                                    )
                                                    print(message)
                                                    send_once(bot, chat_id, message, 'trail_vol_state', resend_minutes=10, dedup_key=f"{stock_code}:stop_price_wait", parse_mode='HTML')
                                                except Exception as te:
                                                    print(f"텔레그램 발송 실패: {te}")

                                # 목표가 돌파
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
                                            send_once(bot, chat_id, message, 'trail_vol_state', resend_minutes=10, dedup_key=f"{stock_code}:breakout_base:{target_price}",
                                                parse_mode='HTML'
                                            )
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
                                PEAK_RETRACEMENT_RATE = 0.5  # 고점~안전마진 구간 중 허용 되돌림 비율 (50%)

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
                                    _prev_desc = (f"직전봉 종가:{prev_close:,}원({'안전마진 하회' if prev_below_safety else '정상'})"
                                                  if prev_exists else "직전봉 없음")
                                    sell_reason = (
                                        f"[조건A] 기준봉 저가({tenmin_state['base_low']:,}원) 10분봉 종가({tenmin_close:,}원) 이탈"
                                        f" & 안전마진({safety_margin:,}원, 매수가+5%) 이하 {a_case}"
                                        f" - 이탈폭:{gap_rate:.2f}%, {_prev_desc} (매도가:{sell_price:,}원)"
                                    )

                                # 조건 B: 고점 대비 되돌림 → 수익 구간 동적 청산 (peak retracement)
                                # 활성화 조건: safety_margin 초과(수익 확보) + 최소 5% 이상 상승폭
                                # 14:30(수능일 15:30) 이후 수익 보호 강화: 되돌림 허용 비율 50% → 30%
                                # 매도가 하한: safety_margin × 1.05 (안전마진 + 5% 이상), 호가단위 내림
                                peak_to_safety = tenmin_state["peak_high"] - safety_margin
                                effective_retracement_rate = 0.3 if current_time >= late_session_time(trade_date) else PEAK_RETRACEMENT_RATE
                                if not sell_trigger and tenmin_state["peak_high"] > safety_margin and peak_to_safety >= int(safety_margin * 0.05):
                                    peak_sell_threshold = tenmin_state["peak_high"] - int(peak_to_safety * effective_retracement_rate)
                                    if tenmin_close < peak_sell_threshold:
                                        sell_trigger = True
                                        sell_price = get_valid_sell_price(max(tenmin_close, peak_sell_threshold))
                                        _peak_gain = (tenmin_state['peak_high'] / basic_price - 1) * 100 if basic_price > 0 else 0
                                        _rate_note = f"{late_session_time(trade_date):%H:%M} 이후" if current_time >= late_session_time(trade_date) else f"{late_session_time(trade_date):%H:%M} 이전"
                                        sell_reason = (
                                            f"[조건B] 고점({tenmin_state['peak_high']:,}원, 매수가 대비 +{_peak_gain:.1f}%) 대비 되돌림"
                                            f" - 고점~안전마진({safety_margin:,}) 구간 {peak_to_safety:,}원의 {effective_retracement_rate * 100:.0f}%({_rate_note}) 되돌림"
                                            f" 임계({peak_sell_threshold:,}) 10분봉 종가({tenmin_close:,}원) 이탈"
                                            f" (매도가:{sell_price:,}원 = max(종가, 임계))"
                                        )

                                # 조건 C: 기준봉 저가를 종가로 이탈 + 안전마진 이상 → 연속 이탈 판단
                                # 거래량 초과 OR 연속 이탈 시 매도 (저거래량 지속 하락 방어)
                                # 14:30(수능일 15:30) 이후는 연속 이탈 1회만으로 매도 (장후반 모멘텀 소진 방어)
                                # 직전봉이 없으면 연속 이탈로 보지 않음
                                # 매도가 하한: safety_margin (안전마진 이상), 호가단위 내림
                                consecutive_breaks = (1 if tenmin_close < tenmin_state["base_low"] else 0) + \
                                                    (1 if prev_exists and prev_close < tenmin_state["base_low"] else 0)
                                late_day_consec_threshold = 1 if current_time >= late_session_time(trade_date) else 2
                                if not sell_trigger and tenmin_close < tenmin_state["base_low"] and tenmin_close > safety_margin and (tenmin_vol > tenmin_state["base_vol"] or consecutive_breaks >= late_day_consec_threshold):
                                    sell_trigger = True
                                    sell_price = get_valid_sell_price(max(tenmin_close, safety_margin))
                                    _c2_hits = []
                                    if tenmin_vol > tenmin_state["base_vol"]:
                                        _c2_hits.append(f"거래량 초과({tenmin_vol:,}주 > 기준봉 {tenmin_state['base_vol']:,}주)")
                                    if consecutive_breaks >= late_day_consec_threshold:
                                        _c2_hits.append(f"연속 이탈 {consecutive_breaks}회(기준 {late_day_consec_threshold}회"
                                                        + (f",{late_session_time(trade_date):%H:%M} 이후" if current_time >= late_session_time(trade_date) else "") + ")")
                                    sell_reason = (
                                        f"[조건C] 기준봉 저가({tenmin_state['base_low']:,}원) 10분봉 종가({tenmin_close:,}원) 이탈"
                                        f" & 안전마진({safety_margin:,}원) 초과 - {' / '.join(_c2_hits)}"
                                        f" (매도가:{sell_price:,}원 = max(종가, 안전마진))"
                                    )

                                if sell_trigger:
                                    # 매도주문가: 조건별 매도가(sell_price)는 하한으로만 사용, 실시간 현재가 기준 지정가 (plan_tenmin_sell)
                                    # 매도비율: 시장 단기 하락 70% / 그 외 50%
                                    sell_ord_dvsn, order_price, price_desc = plan_tenmin_sell(
                                        stock_code, sell_price, tenmin_close, _short_market_down,
                                        access_token, app_key, app_secret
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
                                            result = update_trading_close(nick, order_price, trail_qty, trail_amt, trail_rate, i_trail_plan, u_basic_qty, u_basic_amt, acct_no, access_token, app_key, app_secret, stock_code, stock_name, start_date, start_time, "4", row['시간'].replace(':', '')+'00', '수익완료', conn, bot, chat_id, ord_dvsn=sell_ord_dvsn)
                                            if result:
                                                if verbose:
                                                    try:
                                                        message = (
                                                            f"-{nick}-[{row['일자']}-{row['시간']}]{stock_name}[<code>{stock_code}</code>] {sell_reason} (10분봉 종가:{tenmin_close:,}원, 저가:{tenmin_low:,}원), 거래량:{tenmin_vol:,}주"
                                                        )
                                                        print(message)
                                                        send_once(bot, chat_id, message, 'trail_vol_state', resend_minutes=10, dedup_key=f"{stock_code}:profit_complete",
                                                            parse_mode='HTML'
                                                        )
                                                    except Exception as te:
                                                        print(f"텔레그램 발송 실패: {te}")
                                        except Exception as e:
                                            print(f"상위 호출부: 매도 함수 호출 중 예외 발생(무시됨): {e}")

                                    else:
                                        try:
                                            result = update_trading_close(nick, order_price, trail_qty, trail_amt, trail_rate, i_trail_plan, u_basic_qty, u_basic_amt, acct_no, access_token, app_key, app_secret, stock_code, stock_name, start_date, start_time, "3", row['시간'].replace(':', '')+'00', '안전마진', conn, bot, chat_id, ord_dvsn=sell_ord_dvsn)
                                            if result:
                                                if verbose:
                                                    try:
                                                        message = (
                                                            f"-{nick}-[{row['일자']}-{row['시간']}]{stock_name}[<code>{stock_code}</code>] {sell_reason} (10분봉 종가:{tenmin_close:,}원, 저가:{tenmin_low:,}원), 거래량:{tenmin_vol:,}주"
                                                        )
                                                        print(message)
                                                        send_once(bot, chat_id, message, 'trail_vol_state', resend_minutes=10, dedup_key=f"{stock_code}:safety_margin",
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

                                        # stop_price ← 끌어올린 기준봉 저가, target_price ← 누적 최고가 (다음 실행 / NXT 이관 복원용)
                                        update_trading_trail(int(tenmin_state["base_low"]), int(tenmin_state["peak_high"]), int(tenmin_vol), acct_no, stock_code, start_date, start_time, "2", row['시간'].replace(':', '')+'00', conn)

                                # → 다음 1분 실행 시 이미 처리한 봉 재처리 방지
                                if not base_updated:
                                    update_trading_trail(int(tenmin_state["base_low"]), int(tenmin_state["peak_high"]), int(tenmin_state["base_vol"]), acct_no, stock_code, start_date, start_time, "2", row['시간'].replace(':', '')+'00', conn)

    return signals


def cancel_nxt_pending_orders(nick, ac, bot, chat_id):
    """
    09:00~09:03 수행
    계좌 전체의 NXT 매수/매도 미체결 주문을 전량 취소 (trading_trail 추적 여부 무관)
    """
    acct_no      = ac['acct_no']
    access_token = ac['access_token']
    app_key      = ac['app_key']
    app_secret   = ac['app_secret']

    try:
        output_all = get_my_complete(access_token, app_key, app_secret, acct_no, '', '')
        if not output_all:
            return

        df_nxt = pd.DataFrame(output_all)
        target_cols = ['odno', 'pdno', 'prdt_name', 'sll_buy_dvsn_cd_name', 'rmn_qty', 'cncl_yn', 'excg_id_dvsn_cd']
        df_nxt = df_nxt[[c for c in target_cols if c in df_nxt.columns]]

        for i in df_nxt.index:
            excg_id = str(df_nxt.loc[i, 'excg_id_dvsn_cd']) if 'excg_id_dvsn_cd' in df_nxt.columns else ''
            if excg_id != 'NXT':
                continue

            sll_buy_name = str(df_nxt.loc[i, 'sll_buy_dvsn_cd_name']) if 'sll_buy_dvsn_cd_name' in df_nxt.columns else ''
            rmn_qty      = int(df_nxt.loc[i, 'rmn_qty'])               if 'rmn_qty'              in df_nxt.columns else 0
            cncl_yn      = str(df_nxt.loc[i, 'cncl_yn'])               if 'cncl_yn'              in df_nxt.columns else ''
            odno         = str(df_nxt.loc[i, 'odno'])                  if 'odno'                 in df_nxt.columns else ''
            nxt_code     = str(df_nxt.loc[i, 'pdno'])                  if 'pdno'                 in df_nxt.columns else ''
            nxt_name     = str(df_nxt.loc[i, 'prdt_name'])             if 'prdt_name'            in df_nxt.columns else ''

            # 정정/취소 echo 행 제외, 이미 취소된 주문 제외, 잔량 없는 건 제외
            if sll_buy_name.startswith(('매도정정', '매도취소', '매수정정', '매수취소')):
                continue
            if rmn_qty <= 0 or cncl_yn == 'Y':
                continue

            nxt_cancel = order_cancel_revice(
                access_token, app_key, app_secret, acct_no,
                "02", odno, "0", "0", "NXT"
            )

            if nxt_cancel is not None and nxt_cancel.get('ODNO', '') != '':
                msg = f"-{nick}- {nxt_name}[<code>{nxt_code}</code>] NXT {sll_buy_name} 미체결({rmn_qty}주) 전량 취소 완료"
            else:
                msg = f"-{nick}- {nxt_name}[<code>{nxt_code}</code>] NXT {sll_buy_name} 미체결 취소 실패 (주문번호:{odno}, 잔량:{rmn_qty}주)"
            print(msg)
            try:
                send_once(bot, chat_id, msg, 'trail_vol_state', resend_minutes=10, dedup_key=f"{nxt_code}:{odno}:nxt_cancel", parse_mode='HTML')
            except Exception as te:
                print(f"텔레그램 발송 실패: {te}")

            time.sleep(0.3)
    except Exception as e:
        print(f"[{nick}] NXT 미체결 주문 전량 취소 처리 오류: {e}")

TENMIN_SELL_REORDER_SEC = 300   # 자동 매도 미체결 재주문 간격 5분 (backtest_sell_reorder.py 재실행: 5)
REORDER_PENDING_SELLS = True    # 자동 매도 미체결 5분 재주문

REORDER_PRICE_MODE = "PREV5_HIGH"   # 재주문가: "PREV5_HIGH" 직전 완성 5분봉 고가(해당 종목 시장 단기하락일은 현재가) / "CURRENT" 항상 현재가
REORDER_BAR_MIN = 5                # 재주문가 기준 봉 주기(분)
REORDER_NOTIFY_ONLY = True         # True: 미체결 재주문(시장 단기하락일 현재가 / 그 외 직전 5분봉 고가) 모두 주문하지 않고 알림 메시지만 전송
REORDER_NOTICE_RESEND_MIN = 10     # 알림만 전송 시 동일 주문 재알림 간격(분)

def get_prev_bar_high(stock_code: str, access_token: str, app_key: str, app_secret: str,
                      bar_min: int = REORDER_BAR_MIN) -> int:
    """현재 시각 기준 직전 완성 N분봉 고가 (1분봉 1회 조회). 조회 실패·해당 구간 봉 없음 시 0"""
    now = datetime.now()
    try:
        _day = now.strftime("%Y%m%d")
        df = get_kis_1min_dailychart(stock_code, _day, now.strftime("%H%M%S"),
                                     access_token, app_key, app_secret, verbose=False)
        if df is None or df.empty:
            return 0
        df = df[df["일자"] == _day]
        if df.empty:
            return 0
        bar_dt = pd.to_datetime(df["일자"] + df["시간"].str.replace(":", ""), format="%Y%m%d%H%M")
        cur_start = now.replace(minute=(now.minute // bar_min) * bar_min, second=0, microsecond=0)
        prev_start = cur_start - timedelta(minutes=bar_min)
        bars = df[(bar_dt >= prev_start) & (bar_dt < cur_start)]
        if bars.empty:
            return 0
        return int(bars["고가"].astype(int).max())
    except Exception as e:
        print(f"직전 {bar_min}분봉 고가 조회 오류({stock_code}): {e}")
        return 0

def reorder_pending_auto_sells(nick, ac, bot, chat_id, conn, reorder_sec=TENMIN_SELL_REORDER_SEC):
    """
    이 스크립트 자동 매도주문(trade_result '[AUTO] ...' — trail_tp '1','2' 조건 D/A/B/C·이탈 매도, trail_tp 'L' 전 경로) 미체결 재주문
    (표식 도입 전 기록된 '수익완료'/'안전마진' 도 포함, reservebot 수동 매도는 표식이 없어 제외)
    주문시각(order_tmd) 이후 reorder_sec 경과 + 잔량(rmn_qty) 존재 시 → 기존 주문 취소 후 재주문
    (재주문가 = REORDER_PRICE_MODE: 시장 단기하락일 현재가 / 그 외 직전 완성 5분봉 고가 — REORDER_NOTIFY_ONLY 이면 주문 없이 알림만)
    (재주문 후 order_no·order_tmd 갱신 → 다시 reorder_sec 경과 시 반복, 15:20 이후는 cleanup_pending_sell_orders 가 정리)
    """
    acct_no      = ac['acct_no']
    access_token = ac['access_token']
    app_key      = ac['app_key']
    app_secret   = ac['app_secret']

    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT code, name, trail_day, trail_dtm, order_no, order_tmd, COALESCE(basic_price, 0)
            FROM public.trading_trail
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
    _mkt_trend = _get_mkt_trend_real(acct_no, conn) if rows and REORDER_PRICE_MODE == "PREV5_HIGH" else None
    for stock_code, stock_name, trail_day, trail_dtm, order_no, order_tmd, basic_price in rows:
        try:
            ord_dt = datetime.strptime(today + str(order_tmd).zfill(6)[:6], "%Y%m%d%H%M%S")
            if (now - ord_dt).total_seconds() < reorder_sec:
                continue

            output1 = get_my_complete(access_token, app_key, app_secret, acct_no, stock_code, str(order_no))
            if not output1:
                continue
            df = pd.DataFrame(output1)

            for i in df.index:
                sll_buy_name = str(df.loc[i, 'sll_buy_dvsn_cd_name']) if 'sll_buy_dvsn_cd_name' in df.columns else ''
                rmn_qty      = int(df.loc[i, 'rmn_qty'])               if 'rmn_qty'              in df.columns else 0
                cncl_yn      = str(df.loc[i, 'cncl_yn'])               if 'cncl_yn'              in df.columns else ''
                odno         = str(df.loc[i, 'odno'])                  if 'odno'                 in df.columns else str(order_no)
                excg_id      = df.loc[i, 'excg_id_dvsn_cd']            if 'excg_id_dvsn_cd'      in df.columns else None
                old_price    = int(float(df.loc[i, 'ord_unpr']))       if 'ord_unpr'             in df.columns else 0

                if sll_buy_name.startswith(('매도정정', '매도취소')):
                    continue
                if rmn_qty <= 0 or cncl_yn == 'Y':
                    continue

                current_price = get_valid_sell_price(_get_current_price_quick(stock_code, access_token, app_key, app_secret))
                if current_price <= 0:
                    print(f"[{nick}] {stock_name}({stock_code}) 재주문 현재가 조회 실패 → 다음 실행 시 재시도")
                    continue

                # 재주문가: 해당 종목 시장이 단기하락일이면 현재가, 그 외 직전 완성 5분봉 고가 (조회 실패·봉 없음 시 현재가)
                order_price, price_label = current_price, "현재가"
                if REORDER_PRICE_MODE == "PREV5_HIGH":
                    _mkt_down = False
                    if _mkt_trend:
                        _mkt_nm = _get_stock_market_type(stock_code, access_token, app_key, app_secret)
                        _mkt_down = _mkt_trend.get('kospi_short' if _mkt_nm == 'KOSPI' else 'kosdak_short', '') == '02'
                    if _mkt_down:
                        price_label = "현재가(시장 단기하락)"
                    else:
                        _prev_high = get_prev_bar_high(stock_code, access_token, app_key, app_secret)
                        if _prev_high > 0:
                            order_price, price_label = get_valid_sell_price(_prev_high), f"직전 {REORDER_BAR_MIN}분봉 고가"
                        else:
                            price_label = f"현재가(직전 {REORDER_BAR_MIN}분봉 고가 조회 불가)"

                if REORDER_NOTIFY_ONLY:
                    # 알림만: 기존 주문 유지(취소·재주문·DB 갱신 없음), 동일 주문은 REORDER_NOTICE_RESEND_MIN 분마다 재알림
                    msg = (f"-{nick}- {stock_name}[<code>{stock_code}</code>] {reorder_sec // 60}분 경과 매도 미체결 잔량({rmn_qty}주)"
                           f" 주문가 {old_price:,}원 / 재주문가 {price_label} {order_price:,}원 / 현재가 {current_price:,}원"
                           f" → 재주문 대상 (알림만, 주문 미실행)")
                    print(msg)
                    try:
                        send_once(bot, chat_id, msg, 'trail_vol_state', resend_minutes=REORDER_NOTICE_RESEND_MIN,
                                  dedup_key=f"{stock_code}:{odno}:reorder_notice", parse_mode='HTML')
                    except Exception as te:
                        print(f"텔레그램 발송 실패: {te}")
                    continue

                # ── 1. 기존 매도주문 취소 ──
                cancel_result = order_cancel_revice(access_token, app_key, app_secret, acct_no, "02", odno, "0", "0", excg_id)
                if cancel_result is None or cancel_result.get('ODNO', '') == '':
                    # 취소 실패 = 그 사이 전량 체결 등 → 다음 실행 시 재확인
                    print(f"[{nick}] {stock_name}({stock_code}) 미체결 재주문 - 취소 실패(주문번호:{odno}, 잔량:{rmn_qty}주)")
                    continue
                time.sleep(0.5)

                # ── 2. 재주문가 지정가 재주문 ──
                sell_result = order_cash(False, access_token, app_key, app_secret, acct_no, stock_code, "00", str(rmn_qty), str(order_price))
                new_order_no = sell_result.get('ODNO', '') if sell_result is not None else ''
                if not new_order_no:
                    msg = (f"-{nick}- {stock_name}[<code>{stock_code}</code>] 미체결 잔량({rmn_qty}주) 취소 후"
                           f" {price_label}({order_price:,}원) 재매도 실패(현재가 {current_price:,}원)")
                    print(msg)
                    try:
                        send_once(bot, chat_id, msg, 'trail_vol_state', resend_minutes=10, dedup_key=f"{stock_code}:reorder_fail", parse_mode='HTML')
                    except Exception as te:
                        print(f"텔레그램 발송 실패: {te}")
                    continue

                _proc_min   = datetime.now().strftime('%H%M%S')
                _trail_rate = round((order_price / basic_price - 1) * 100, 2) if basic_price > 0 else 0
                msg = (f"-{nick}- {stock_name}[<code>{stock_code}</code>] {reorder_sec // 60}분 미체결 잔량({rmn_qty}주)"
                       f" {old_price:,}원 → {price_label}({order_price:,}원) 재매도 (현재가 {current_price:,}원, 신규주문:<code>{new_order_no}</code>)")
                print(msg)
                try:
                    send_once(bot, chat_id, msg, 'trail_vol_state', resend_minutes=10, dedup_key=f"{stock_code}:{new_order_no}:reorder", parse_mode='HTML')
                except Exception as te:
                    print(f"텔레그램 발송 실패: {te}")

                try:
                    cur_upd = conn.cursor()
                    cur_upd.execute("""
                        UPDATE public.trading_trail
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
                    """, (new_order_no, order_price, _proc_min, order_price, _trail_rate,
                          order_price * rmn_qty, _proc_min, datetime.now(),
                          acct_no, stock_code, trail_day, trail_dtm))
                    conn.commit()
                    cur_upd.close()
                except Exception as de:
                    conn.rollback()
                    print(f"[{nick}] {stock_code} 재주문 order_no 갱신 오류: {de}")

            time.sleep(0.3)

        except Exception as e:
            print(f"[{nick}] {stock_name}({stock_code}) 미체결 재주문 오류: {e}")


AVG_CHANGE_TARGET_RATE = 0.05   # 보유단가 변경 시 목표가 = 보유단가 × (1 + 5%)

def ceil_to_tick(price) -> int:
    """KRX 호가단위 기준 올림"""
    p = int(-(-float(price) // 1))
    tick = get_tick_size(p)
    return -(-p // tick) * tick

def update_target_on_avg_change(nick, c, acct_no, conn, bot, chat_id):
    """잔고 보유단가가 매매추적(trail_tp '1') basic_price 와 다르면 변경 보유단가 기준 +5% 목표가로 재설정
    - 기존 basic_price 가 없거나 0 이면(최초 체결) 변경으로 보지 않음
    - 보유수량 0 종목 제외"""
    try:
        bal = {}
        for i in range(len(c)):
            if int(c['hldg_qty'][i]) > 0 and float(c['pchs_avg_pric'][i]) > 0:
                bal[c['pdno'][i]] = (float(c['pchs_avg_pric'][i]), c['prdt_name'][i])
        if not bal:
            return
        cur = conn.cursor()
        cur.execute("""
            SELECT code, trail_dtm, COALESCE(basic_price, 0), COALESCE(target_price, 0)
            FROM public.trading_trail
            WHERE acct_no = %s AND trail_day = %s AND trail_tp = '1'
        """, (acct_no, today))
        rows = cur.fetchall()
        changed = []
        for code, trail_dtm, old_basic, old_target in rows:
            if code not in bal or int(old_basic) <= 0:
                continue
            new_avg, name = bal[code]
            if abs(new_avg - int(old_basic)) < 1:
                continue
            new_target = ceil_to_tick(new_avg * (1 + AVG_CHANGE_TARGET_RATE))
            if new_target == int(old_target):
                continue
            cur.execute("""
                UPDATE public.trading_trail SET target_price = %s, mod_dt = %s
                WHERE acct_no = %s AND code = %s AND trail_day = %s AND trail_dtm = %s AND trail_tp = '1'
            """, (new_target, datetime.now(), acct_no, code, today, trail_dtm))
            changed.append((code, name, int(old_basic), new_avg, int(old_target), new_target))
        conn.commit()
        cur.close()
        for code, name, old_basic, new_avg, old_target, new_target in changed:
            msg = (f"-{nick}- {name}[<code>{code}</code>] 보유단가 변경 {old_basic:,}원 → {int(round(new_avg)):,}원,"
                   f" 목표가 {old_target:,}원 → {new_target:,}원(보유단가 +{AVG_CHANGE_TARGET_RATE * 100:.0f}%)")
            print(msg)
            try:
                send_once(bot, chat_id, msg, 'trail_vol_state', resend_minutes=10, dedup_key=f"{code}:avg_target:{new_target}", parse_mode='HTML')
            except Exception as te:
                print(f"텔레그램 발송 실패: {te}")
    except Exception as e:
        try:
            conn.rollback()
        except Exception:
            pass
        print(f"[{nick}] 보유단가 변경 목표가 재설정 오류: {e}")


def _get_closing_auction_quote(stock_code: str, access_token: str, app_key: str, app_secret: str) -> dict:
    """장마감 동시호가 시세: 예상체결가·예상체결량(호가 API output2), 현재가·누적거래량(현재가 API). 실패 항목은 0."""
    q = {"antc_cnpr": 0, "antc_vol": 0, "stck_prpr": 0, "acml_vol": 0}
    try:
        res = requests.get(
            f"{BASE_URL}/uapi/domestic-stock/v1/quotations/inquire-asking-price-exp-ccn",
            headers={"Content-Type": "application/json", "authorization": f"Bearer {access_token}",
                     "appKey": app_key, "appSecret": app_secret, "tr_id": "FHKST01010200", "custtype": "P"},
            params={"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": stock_code},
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
            f"{BASE_URL}/uapi/domestic-stock/v1/quotations/inquire-price",
            headers={"Content-Type": "application/json", "authorization": f"Bearer {access_token}",
                     "appkey": app_key, "appsecret": app_secret, "tr_id": "FHKST01010100", "custtype": "P"},
            params={"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": stock_code},
            verify=False, timeout=10
        )
        d = res.json()
        if d.get('rt_cd') == '0' and d.get('output'):
            q["stck_prpr"] = int(d['output'].get('stck_prpr') or 0)
            q["acml_vol"]  = int(d['output'].get('acml_vol') or 0)
    except Exception:
        pass
    return q


def closing_auction_prevlow_sell(nick, ac, bot, chat_id, conn):
    """
    15:21(수능일 16:21) 장마감 동시호가 — trail_tp 'L' 보유 종목 일봉상 오종전저(오늘 종가 < 전일 저가) 시장가 전량 매도
    - 오늘 종가: 동시호가 예상체결가(antc_cnpr), 없으면 현재가
    - 거래량 조건: 일봉 예상 거래량(누적거래량 + 예상체결량) > 전일 거래량 50%
    - 주문: 기존 매도주문 취소 후 보유수량(basic_qty) 전량 시장가(01) → 종가 단일가로 체결
    - 주문 성공 시 trail_tp 'L' → '4' (update_trading_daily_close) 로 재주문되지 않음
    """
    acct_no      = ac['acct_no']
    access_token = ac['access_token']
    app_key      = ac['app_key']
    app_secret   = ac['app_secret']

    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT code, name, trail_day, trail_dtm, COALESCE(basic_price, 0), COALESCE(basic_qty, 0)
            FROM public.trading_trail
            WHERE acct_no = %s AND trail_day = %s AND trail_tp = 'L' AND COALESCE(basic_qty, 0) > 0
            ORDER BY code, trail_dtm DESC
        """, (acct_no, today))
        rows = cur.fetchall()
        cur.close()
    except Exception as e:
        print(f"[{nick}] 동시호가 오종전저 DB 조회 오류: {e}")
        return

    _done = set()
    for stock_code, stock_name, trail_day, trail_dtm, basic_price, basic_qty in rows:
        if stock_code in _done:
            continue
        _done.add(stock_code)
        try:
            prev = get_prev_day_info(stock_code, today, access_token, app_key, app_secret, conn)
            if not prev or not prev.get('low_price'):
                print(f"[{nick}] {stock_name}({stock_code}) 동시호가 오종전저 - 전일 일봉 없음 → 건너뜀")
                continue
            prev_low, prev_vol = int(prev['low_price']), int(prev.get('volume') or 0)

            q = _get_closing_auction_quote(stock_code, access_token, app_key, app_secret)
            close_est = q["antc_cnpr"] if q["antc_cnpr"] > 0 else q["stck_prpr"]
            vol_est = q["acml_vol"] + q["antc_vol"]
            if close_est <= 0:
                print(f"[{nick}] {stock_name}({stock_code}) 동시호가 오종전저 - 예상체결가·현재가 조회 실패 → 다음 실행 시 재시도")
                continue
            if not (close_est < prev_low and vol_est > int(prev_vol / 2)):
                continue

            basic_price, basic_qty = int(basic_price), int(basic_qty)
            _src = "예상체결가" if q["antc_cnpr"] > 0 else "현재가"
            trail_rate = round((close_est / basic_price - 1) * 100, 2) if basic_price > 0 else 0
            reason = (f"동시호가 오종전저 시장가 매도 - {_src}:{close_est:,}원 < 전일저가:{prev_low:,}원,"
                      f" 예상거래량:{vol_est:,}주 > 전일거래량 50%:{int(prev_vol / 2):,}주")
            print(f"-{nick}- {stock_name}[{stock_code}] {reason}")
            result = update_trading_daily_close(
                nick, close_est, basic_qty, close_est * basic_qty, trail_rate, "100", 0, 0, acct_no,
                access_token, app_key, app_secret, stock_code, stock_name, trail_day, trail_dtm, "4",
                datetime.now().strftime('%H%M%S'), reason, conn, bot, chat_id, ord_dvsn="01"
            )
            try:
                msg = (f"-{nick}- {stock_name}[<code>{stock_code}</code>] {reason}, 매도량:{basic_qty:,}주, 수익률:{trail_rate:+.2f}%"
                       f"{'' if result else ' [주문 처리 실패]'}")
                send_once(bot, chat_id, msg, 'trail_vol_state', resend_minutes=10, dedup_key=f"{stock_code}:closing_prevlow", parse_mode='HTML')
            except Exception as te:
                print(f"텔레그램 발송 실패: {te}")
            time.sleep(0.3)
        except Exception as e:
            print(f"[{nick}] {stock_name}({stock_code}) 동시호가 오종전저 매도 오류: {e}")


def cleanup_pending_sell_orders(nick, ac, bot, chat_id, conn):
    """
    15:20 이전 미체결 매도주문 정리
    trail_tp IN ('3','4'), order_no IS NOT NULL 인 주문 중
    sll_buy_dvsn_cd_name 이 매도정정/매도취소가 아닌 잔량(rmn_qty) 존재 시
    → 기존 주문 취소 후 시장가 재매도 주문
    """
    acct_no      = ac['acct_no']
    access_token = ac['access_token']
    app_key      = ac['app_key']
    app_secret   = ac['app_secret']

    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT code, name, trail_day, trail_dtm, order_no, COALESCE(basic_price, 0)
            FROM public.trading_trail
            WHERE acct_no = %s
              AND trail_day = %s
              AND proc_min < '152000'
              AND trail_tp IN ('3', '4')
              AND order_no IS NOT NULL
        """, (acct_no, today))
        rows = cur.fetchall()
        cur.close()
    except Exception as e:
        print(f"[{nick}] 15:20 이전 미체결 정리 DB 조회 오류: {e}")
        return

    if not rows:
        return

    for stock_code, stock_name, trail_day, trail_dtm, order_no, basic_price in rows:
        try:
            # 주문체결내역 조회
            output1 = get_my_complete(access_token, app_key, app_secret, acct_no, stock_code, str(order_no))
            if not output1:
                continue

            df = pd.DataFrame(output1)
            target_cols = ['odno', 'sll_buy_dvsn_cd_name', 'rmn_qty', 'cncl_yn', 'excg_id_dvsn_cd']
            df = df[[c for c in target_cols if c in df.columns]]

            for i in df.index:
                sll_buy_name = str(df.loc[i, 'sll_buy_dvsn_cd_name']) if 'sll_buy_dvsn_cd_name' in df.columns else ''
                rmn_qty      = int(df.loc[i, 'rmn_qty'])               if 'rmn_qty'              in df.columns else 0
                cncl_yn      = str(df.loc[i, 'cncl_yn'])               if 'cncl_yn'              in df.columns else ''
                odno         = str(df.loc[i, 'odno'])                  if 'odno'                 in df.columns else str(order_no)
                excg_id      = df.loc[i, 'excg_id_dvsn_cd']            if 'excg_id_dvsn_cd'      in df.columns else None

                # 매도정정/매도취소 행 제외, 이미 취소된 주문 제외, 잔량 없는 건 제외
                if sll_buy_name.startswith(('매도정정', '매도취소')):
                    continue
                if rmn_qty <= 0 or cncl_yn == 'Y':
                    continue

                # ── 현재가 조회 (지정가 매도 기준가) ──
                _now_time = datetime.now().strftime('%H%M%S')
                try:
                    price_df = get_kis_1min_dailychart(
                        stock_code, today, _now_time,
                        access_token, app_key, app_secret, verbose=False
                    )
                    current_price = get_valid_sell_price(int(price_df.iloc[-1]["종가"])) if not price_df.empty else 0
                except Exception:
                    current_price = 0

                if current_price <= 0:
                    print(f"[{nick}] {stock_name}({stock_code}) 현재가 조회 실패 → 처리 건너뜀")
                    continue

                # ── 1. 기존 매도주문 취소 ──
                cancel_result = order_cancel_revice(
                    access_token, app_key, app_secret, acct_no,
                    "02", odno, "0", "0", excg_id
                )

                if cancel_result is None or cancel_result.get('ODNO', '') == '':
                    msg = (
                        f"-{nick}- {stock_name}[<code>{stock_code}</code>]"
                        f" 15:20 매도주문 취소 실패 (주문번호:{odno}, 잔량:{rmn_qty}주)"
                    )
                    print(msg)
                    try:
                        send_once(bot, chat_id, msg, 'trail_vol_state', resend_minutes=10, dedup_key=f"{stock_code}:{odno}:1520_cancel_fail", parse_mode='HTML')
                    except Exception as te:
                        print(f"텔레그램 발송 실패: {te}")
                    continue

                time.sleep(0.5)

                # ── 2. 현재가 지정가 재매도 주문 ──
                sell_result = order_cash(
                    False, access_token, app_key, app_secret,
                    acct_no, stock_code, "00", str(rmn_qty), str(current_price)
                )

                if sell_result is not None:
                    new_order_no = sell_result.get('ODNO', '')
                    _trail_rate  = round((current_price / basic_price - 1) * 100, 2) if basic_price > 0 else 0
                    _trail_amt   = current_price * rmn_qty
                    _proc_min    = datetime.now().strftime('%H%M%S')
                    msg = (
                        f"-{nick}- {stock_name}[<code>{stock_code}</code>]"
                        f" 15:20 미체결 잔량({rmn_qty}주) 취소 후 현재가({current_price:,}원) 지정가 매도"
                        f" (신규주문:{new_order_no})"
                    )
                    print(msg)
                    try:
                        send_once(bot, chat_id, msg, 'trail_vol_state', resend_minutes=10, dedup_key=f"{stock_code}:1520_resell", parse_mode='HTML')
                    except Exception as te:
                        print(f"텔레그램 발송 실패: {te}")

                    # DB 갱신: order_no · 현재가 기준 주문 필드 업데이트
                    if new_order_no:
                        try:
                            cur_upd = conn.cursor()
                            cur_upd.execute("""
                                UPDATE public.trading_trail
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
                            """, (
                                new_order_no,
                                current_price,
                                _proc_min,
                                current_price,
                                _trail_rate,
                                _trail_amt,
                                _proc_min,
                                datetime.now(),
                                acct_no, stock_code, trail_day, trail_dtm
                            ))
                            conn.commit()
                            cur_upd.close()
                        except Exception as de:
                            print(f"[{nick}] {stock_code} order_no 갱신 오류: {de}")
                else:
                    msg = (
                        f"-{nick}- {stock_name}[<code>{stock_code}</code>]"
                        f" 15:20 현재가({current_price:,}원) 재매도 실패 (잔량:{rmn_qty}주)"
                    )
                    print(msg)
                    try:
                        send_once(bot, chat_id, msg, 'trail_vol_state', resend_minutes=10, dedup_key=f"{stock_code}:1520_resell_fail", parse_mode='HTML')
                    except Exception as te:
                        print(f"텔레그램 발송 실패: {te}")

            time.sleep(0.3)

        except Exception as e:
            print(f"[{nick}] {stock_name}({stock_code}) 15:20 미체결 정리 오류: {e}")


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

        # 잔고정보(stockBalance_stock_balance) 사용중(proc_yn='Y') 종목의 purchase_amount가 0인 경우
        # 매매추적(trail_tp 1, 2, L) 대상건 → trail_tp = '4' 처리
        cur_zero = conn_acct.cursor()
        cur_zero.execute("""
            UPDATE public.trading_trail tt
            SET trail_tp = '4', mod_dt = %s
            WHERE tt.acct_no = %s AND tt.trail_day = %s AND tt.trail_tp IN ('1', '2', 'L')
              AND EXISTS (
                  SELECT 1
                  FROM public."stockBalance_stock_balance" sb
                  WHERE sb.acct_no = tt.acct_no
                    AND sb.code = tt.code
                    AND sb.proc_yn = 'Y'
                    AND COALESCE(sb.purchase_amount, 0) = 0
              )
        """, (datetime.now(), acct_no, today))
        conn_acct.commit()
        cur_zero.close()

        # 매매추적 동일종목 중복건 정리 및 잔고 현행화
        # 1) 동일 종목 중복건 중 trail_dtm 최종건을 제외한 나머지 trail_tp = 'Y' 처리
        cur_dedup = conn_acct.cursor()
        cur_dedup.execute("""
            UPDATE public.trading_trail tt
            SET trail_tp = 'Y', mod_dt = %s
            FROM (
                SELECT acct_no, code, trail_day, trail_dtm,
                       row_number() OVER (PARTITION BY code ORDER BY trail_dtm DESC) AS rn
                FROM public.trading_trail
                WHERE acct_no = %s AND trail_day = %s AND trail_tp IN ('1', '2', 'L')
            ) sub
            WHERE tt.acct_no = sub.acct_no
            AND tt.code = sub.code
            AND tt.trail_day = sub.trail_day
            AND tt.trail_dtm = sub.trail_dtm
            AND tt.trail_tp IN ('1', '2', 'L')
            AND sub.rn > 1
        """, (datetime.now(), acct_no, today))
        conn_acct.commit()
        cur_dedup.close()

        # 2-0) 보유단가 변경 시 목표가 재설정 (basic_price 현행화 전에 기존 값과 비교)
        #  - 대상: trail_tp '1'(목표가 돌파 전) — '2' 는 target_price 가 돌파 후 고점(기준봉 상태), 'L' 은 목표가 미사용
        #  - 잔고 보유단가(pchs_avg_pric)가 매매추적 basic_price 와 1원 이상 다르면 목표가 = 변경 보유단가 × 1.05 (호가단위 올림)
        if len(c) > 0:
            update_target_on_avg_change(nick, c, acct_no, conn_acct, bot, chat_id)

        # 2) 잔고 데이터로 매매추적 최종건 basic_price, basic_qty, basic_amt 현행화 (배치 처리)
        if len(c) > 0:
            update_balance_query = """
                UPDATE public.trading_trail
                SET basic_price = %s, basic_qty = %s, basic_amt = %s, mod_dt = %s
                WHERE acct_no = %s AND code = %s AND trail_day = %s AND trail_tp IN ('1', '2', 'L')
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

        # 15:21~15:29(수능일 16:21~16:29) 장마감 동시호가: trail_tp 'L' 일봉상 오종전저 시장가 전량 매도
        # (매매추적 조회 전에 수행 → 매도된 종목은 trail_tp '4' 로 이번 실행 종목별 처리에서 제외)
        _ca_hhmm = datetime.now().strftime('%H%M')
        _ca_start, _ca_end = ('1621', '1630') if today.endswith("1119") else ('1521', '1530')
        if _ca_start <= _ca_hhmm < _ca_end:
            closing_auction_prevlow_sell(nick, ac, bot, chat_id, conn_acct)

        # 매매추적 조회
        cur200 = conn_acct.cursor()
        cur200.execute("select code, name, trail_day, trail_dtm, target_price, stop_price, basic_price, COALESCE(basic_qty, 0), CASE WHEN trail_tp = 'L' THEN 'L' ELSE trail_tp END, trail_plan, proc_min, volumn, trade_tp, exit_price from public.trading_trail where acct_no = '" + str(acct_no) + "' and trail_tp in ('1', '2', 'L') and trail_day = '" + today + "' and to_char(to_timestamp(proc_min, 'HH24MISS') + interval '5 minutes', 'HH24MISS') <= to_char(now(), 'HH24MISS') and basic_qty > 0 order by code, proc_min, mod_dt")
        # cur200.execute("select code, name, trail_day, trail_dtm, target_price, stop_price, basic_price, COALESCE(basic_qty, 0), CASE WHEN trail_tp = 'L' THEN 'L' ELSE trail_tp END, trail_plan, proc_min, volumn, trade_tp, exit_price from public.trading_trail where acct_no = '" + str(acct_no) + "' and trail_tp in ('1', '2', 'L') and trail_day = '" + today + "' and basic_qty > 0 order by code, proc_min, mod_dt")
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

        _now_hhmm = datetime.now().strftime('%H%M')

        if today.endswith("1119"):
            # 수능일인 경우, 10:00~10:02 NXT 매수/매도 미체결 주문 전량 취소 (종목별 처리와 별개로 수행)
            if '1000' <= _now_hhmm < '1003':
                cancel_nxt_pending_orders(nick, ac, bot, chat_id)
            # 수능일인 경우, 16:20~16:22 미체결 매도주문 정리 (종목별 처리와 별개로 수행)
            if '1620' <= _now_hhmm < '1623':
                cleanup_pending_sell_orders(nick, ac, bot, chat_id, conn_acct)
            # 10:10~16:20 10분봉 조건(D/A/B/C) 매도 미체결 5분 경과 시 이전 5분봉 고가 재주문
            if REORDER_PENDING_SELLS and '1010' <= _now_hhmm < '1620':
                reorder_pending_auto_sells(nick, ac, bot, chat_id, conn_acct)
        else:
            # 09:00~09:02 NXT 매수/매도 미체결 주문 전량 취소 (종목별 처리와 별개로 수행)
            if '0900' <= _now_hhmm < '0903':
                cancel_nxt_pending_orders(nick, ac, bot, chat_id)
            # 15:20~15:22 미체결 매도주문 정리 (종목별 처리와 별개로 수행)
            if '1520' <= _now_hhmm < '1523':
                cleanup_pending_sell_orders(nick, ac, bot, chat_id, conn_acct)
            # 09:10~15:20 10분봉 조건(D/A/B/C) 매도 미체결 5분 경과 시 이전 5분봉 고가 재주문
            if REORDER_PENDING_SELLS and '0910' <= _now_hhmm < '1520':
                reorder_pending_auto_sells(nick, ac, bot, chat_id, conn_acct)

        trade_date = today
        if result_two00:
            # 일봉 데이터 사전 조회 (캐시 워밍업 - 순차 처리로 rate limit 방지)
            unique_codes = list(set(row[0] for row in result_two00))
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
                send_once(_bot, _chat_id, f"⚠️ [{nick}] 계좌 처리 오류\n{e}", 'trail_vol_state')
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
