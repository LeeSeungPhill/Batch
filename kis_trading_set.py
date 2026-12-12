import psycopg2 as db
import requests
import json
from datetime import datetime, timedelta
import pandas as pd
import kis_api_resp as resp
from psycopg2.extras import execute_values
from telegram import InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import Updater
import traceback
import time
import math
import html
import sys

# 기본 DB 연결 정보
conn_string = "dbname='fund_risk_mng' host='192.168.50.81' port='5432' user='postgres' password='asdf1234'"

URL_BASE = "https://openapi.koreainvestment.com:9443"       # 실전서비스

# DB 연결
conn = db.connect(conn_string)

today = datetime.now().strftime("%Y%m%d")
# today = '20260508'

def auth(APP_KEY, APP_SECRET):
    headers = {"content-type": "application/json"}
    body = {"grant_type": "client_credentials", "appkey": APP_KEY, "appsecret": APP_SECRET}
    PATH = "oauth2/tokenP"
    URL = f"{URL_BASE}/{PATH}"
    res = requests.post(URL, headers=headers, data=json.dumps(body), verify=False, timeout=10)
    return res.json()["access_token"]

def account(nickname):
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
                'AFHR_FLPR_YN': 'N',            # N : KRX정규장종가, X : NXT, Y : KRX+NXT 통합시세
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
    
def post_business_day_char(business_day:str):
    cur100 = conn.cursor()
    cur100.execute("select post_business_day_char('"+business_day+"'::date)")
    result_one00 = cur100.fetchall()
    cur100.close()

    return result_one00[0][0]

def get_previous_business_day(day):
    cur100 = conn.cursor()
    cur100.execute("select prev_business_day_char(%s)", (day,))
    result_one00 = cur100.fetchall()
    cur100.close()

    return result_one00[0][0]

def get_prev_day_price_info(access_token, app_key, app_secret, code, prev_date):
    """전일 종가(현재가 근사)와 전일 저가를 반환. 실패 시 (0, 0)."""
    headers = {
        "Content-Type": "application/json",
        "authorization": f"Bearer {access_token}",
        "appKey": app_key,
        "appSecret": app_secret,
        "tr_id": "FHKST01010400"
    }
    params = {
        "FID_COND_MRKT_DIV_CODE": "J",
        "FID_INPUT_ISCD": code,
        "FID_PERIOD_DIV_CODE": "D",
        "FID_ORG_ADJ_PRC": "0"
    }
    PATH = "uapi/domestic-stock/v1/quotations/inquire-daily-price"
    URL = f"{URL_BASE}/{PATH}"
    try:
        res = requests.get(URL, headers=headers, params=params, verify=False, timeout=10)
        ar = resp.APIResp(res)
        if ar.isOK():
            output = ar.getBody().output
            if output:
                for row in output:
                    if row.get('stck_bsop_date', '') == prev_date:
                        return int(row.get('stck_clpr') or 0), int(row.get('stck_lwpr') or 0)
                first = output[0]
                return int(first.get('stck_clpr') or 0), int(first.get('stck_lwpr') or 0)
    except Exception as e:
        print(f"[get_prev_day_price_info] {code} 오류: {e}")
    return 0, 0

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

# 주식주문(현금) 지정가 매도 → 주문번호 반환, 주문 거부시 예외 발생
def order_sell_limit(access_token, app_key, app_secret, acct_no, code, qty, price):
    headers = {"Content-Type": "application/json",
               "authorization": f"Bearer {access_token}",
               "appKey": app_key,
               "appSecret": app_secret,
               "tr_id": "TTTC0011U",            # 매도[실전투자]
               "custtype": "P"}
    params = {
               "CANO": str(acct_no),
               "ACNT_PRDT_CD": "01",
               "PDNO": code,
               "ORD_DVSN": "00",                # 00 지정가
               "ORD_QTY": str(qty),
               "ORD_UNPR": str(price),
               "EXCG_ID_DVSN_CD": "KRX"
    }
    PATH = "uapi/domestic-stock/v1/trading/order-cash"
    URL = f"{URL_BASE}/{PATH}"
    res = requests.post(URL, data=json.dumps(params), headers=headers, verify=False, timeout=10)
    ar = resp.APIResp(res)
    if not ar.isOK():
        raise Exception(f"{ar.getErrorCode()} {ar.getErrorMessage()}")
    return ar.getBody().output['ODNO']

# KRX 호가단위 기준 올림
def ceil_to_tick(price):
    p = math.ceil(round(price, 4))      # 부동소수점 오차로 한 호가 올라가는 것 방지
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

def calc_plan_sell_price(trading_plan, purchase_price, prev_close, end_target_price, end_loss_price):
    """
    매매계획별 매도가 산정 → (매도가, 산정근거). 기준값이 없으면 ValueError
      'h'(홀딩) : max(매수가 * 1.05, 전일종가 * 1.05)
      'e'(정리) : max((최종목표가 + 최종이탈가) / 2, 전일종가 * 1.05)
    """
    if prev_close <= 0:
        raise ValueError("전일종가 조회 실패")
    if trading_plan == 'h':
        if purchase_price <= 0:
            raise ValueError("매수가 없음")
        plan_price, plan_label = purchase_price * 105 / 100, "매수가+5%"
    elif trading_plan == 'e':
        if end_target_price <= 0 or end_loss_price <= 0:
            raise ValueError("최종목표가/최종이탈가 미설정")
        plan_price, plan_label = (end_target_price + end_loss_price) / 2, "최종목표가·최종이탈가 중간값"
    else:
        raise ValueError(f"매도 대상 아닌 매매계획({trading_plan})")

    close_price = prev_close * 105 / 100
    if plan_price >= close_price:
        return ceil_to_tick(plan_price), plan_label
    return ceil_to_tick(close_price), "전일종가+5%"

def sell_plan_orders(nick, prev_date):
    """trading_plan 'e'(정리) 보유종목의 매도가능수량 전량 지정가 매도주문"""
    ac = account(nick)
    acct_no, access_token, app_key, app_secret = ac['acct_no'], ac['access_token'], ac['app_key'], ac['app_secret']

    with conn.cursor() as cur_plan:
        cur_plan.execute("""
            SELECT code, name, trading_plan, COALESCE(end_target_price, 0), COALESCE(end_loss_price, 0)
            FROM public."stockBalance_stock_balance"
            WHERE acct_no = %s AND proc_yn = 'Y' AND trading_plan IN ('e')
        """, (str(acct_no),))
        targets = cur_plan.fetchall()
    conn.commit()

    if not targets:
        print(f"[{nick}] 홀딩/정리 매도주문 대상 없음")
        return

    # 매수가/매도가능수량은 실시간 잔고 기준 (기존 미체결 매도주문 수량은 ord_psbl_qty 에서 제외되어 중복주문 방지)
    b = stock_balance(access_token, app_key, app_secret, acct_no, "")
    holdings = {row['pdno']: row for _, row in b.iterrows()}

    lines = []
    for code, name, trading_plan, end_target_price, end_loss_price in targets:
        title = f"{'홀딩' if trading_plan == 'h' else '정리'} {html.escape(name)}[<code>{code}</code>]"
        try:
            h = holdings.get(code)
            if h is None or int(h['hldg_qty']) <= 0:
                raise ValueError("잔고 조회 결과에 보유수량 없음")
            sell_qty = int(h['ord_psbl_qty'])
            if sell_qty <= 0:
                raise ValueError("매도가능수량 없음(기존 매도주문 존재)")

            prev_close, _ = get_prev_day_price_info(access_token, app_key, app_secret, code, prev_date)
            sell_price, basis = calc_plan_sell_price(
                trading_plan, float(h['pchs_avg_pric']), prev_close, int(end_target_price), int(end_loss_price))

            # 상한가 초과 가격은 주문이 거부되고, 상한가로 낮추면 지정한 기준보다 싸게 매도되므로 주문하지 않음
            if sell_price > prev_close * 130 / 100:
                raise ValueError(f"매도가 {sell_price:,}원({basis})이 당일 상한가 초과")

            order_no = order_sell_limit(access_token, app_key, app_secret, acct_no, code, sell_qty, sell_price)
            lines.append(f"- {title} {sell_price:,}원({basis}) {sell_qty:,}주, 전일종가 : {prev_close:,}원, 주문번호 : <code>{int(order_no)}</code>")
        except Exception as e_ord:
            lines.append(f"- {title} 미주문 : {html.escape(str(e_ord))}")
        print(f"[{nick}] {lines[-1]}")
        time.sleep(0.5)

    message = f"[{today}-{nick}] 홀딩/정리 매도주문\n" + "\n".join(lines)
    Updater(token=ac['bot_token2'], use_context=True).bot.send_message(
        chat_id=ac['chat_id'], text=message, parse_mode='HTML')

# 영업일 확인용 임시 연결 (스레드 진입 전 단일 사용)
_conn_check = db.connect(conn_string)
try:
    _is_business = is_business_day(today, _conn_check)
finally:
    _conn_check.close()

# 실행 구분 (스케줄 2건 등록)
#  - 07:30 python kis_trading_set.py        : 추적준비 등록
#  - 08:51 python kis_trading_set.py order  : 홀딩('h')/정리('e') 대상 매도주문
ORDER_MODE = len(sys.argv) > 1 and sys.argv[1] == 'order'

nickname_list = ['phills2', 'phills75', 'yh480825', 'mamalong', 'phills13', 'phills15', 'chichipa', 'honeylong', 'worry106']

if _is_business and not ORDER_MODE:

    for nick in nickname_list:
        try:
            ac = account(nick)
            acct_no = ac['acct_no']
            access_token = ac['access_token']
            app_key = ac['app_key']
            app_secret = ac['app_secret']
            token = ac['bot_token2']
            chat_id = ac['chat_id']

            updater = Updater(token=token, use_context=True)
            bot = updater.bot

            business_day = datetime.now().strftime("%Y-%m-%d")
            # business_day = '2026-05-08'
            trail_day = post_business_day_char(business_day)
            prev_date = get_previous_business_day((datetime.strptime(business_day, "%Y-%m-%d") - timedelta(days=1)).strftime("%Y-%m-%d"))

            # 관심종목 interest_day 갱신 (전 영업일 이후 proc_yn=Y 대상 → 오늘 날짜로 갱신)
            try:
                cur_iday = conn.cursor()
                cur_iday.execute("""
                    UPDATE public."interestItem_interest_item"
                    SET interest_day = %s, interest_dtm = %s
                    WHERE acct_no = %s AND proc_yn = 'Y' AND length(code) > 4
                    AND interest_day >= %s
                """, (today, datetime.now().strftime('%H%M%S'), str(acct_no), prev_date))
                conn.commit()
                print(f"[{nick}] 관심종목 interest_day 갱신: {cur_iday.rowcount}건")
                cur_iday.close()
            except Exception as e_iday:
                print(f"[{nick}] 관심종목 interest_day 갱신 오류: {e_iday}")

            # 코스피 코스닥 대상 interest_day 갱신(오늘 날짜로 갱신)
            try:
                cur_iday2 = conn.cursor()
                cur_iday2.execute("""
                    UPDATE public."interestItem_interest_item"
                    SET interest_day = %s, interest_dtm = %s
                    WHERE acct_no = %s AND proc_yn = 'Y' AND code IN ('0001', '1001')
                """, (today, datetime.now().strftime('%H%M%S'), str(acct_no)))
                conn.commit()
                print(f"[{nick}] 코스피 코스닥 interest_day 갱신: {cur_iday2.rowcount}건")
                cur_iday2.close()
            except Exception as e_iday2:
                print(f"[{nick}] 코스피 코스닥 interest_day 갱신 오류: {e_iday2}")

            # 계좌잔고 조회
            c = stock_balance(access_token, app_key, app_secret, acct_no, "")
            
            cur199 = conn.cursor()
            balance_rows = []
            
            #  일별 매매 잔고 현행화
            for i in range(len(c)):
                insert_query199 = """
                    INSERT INTO dly_trading_balance (
                        acct_no,
                        code,
                        name,
                        balance_day,
                        balance_price,
                        balance_qty,
                        balance_amt,
                        value_rate,
                        value_amt,
                        buy_qty,
                        sell_qty,
                        mod_dt
                    )
                    VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
                    )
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
                record_to_insert199 = (
                    acct_no,
                    c['pdno'][i],
                    c['prdt_name'][i],
                    business_day.replace('-', ''),
                    float(c['pchs_avg_pric'][i]),
                    int(c['hldg_qty'][i]),
                    int(c['pchs_amt'][i]) if int(c['hldg_qty'][i]) > 0 else 0,
                    float(c['evlu_pfls_rt'][i]) if int(c['hldg_qty'][i]) > 0 else 0,
                    int(c['evlu_pfls_amt'][i]) if int(c['hldg_qty'][i]) > 0 else 0,
                    int(c['thdt_buyqty'][i]) if int(c['thdt_buyqty'][i]) > 0 else 0,
                    int(c['thdt_sll_qty'][i]) if int(c['thdt_sll_qty'][i]) > 0 else 0,
                    datetime.now()
                )
                cur199.execute(insert_query199, record_to_insert199)
                conn.commit()

                if int(c['hldg_qty'][i]) >  0:
                    balance_rows.append((
                        acct_no,
                        c['pdno'][i],                   # code
                        c['prdt_name'][i],              # name
                        float(c['pchs_avg_pric'][i]),   # purchase_price
                        int(c['hldg_qty'][i])           # purchase_qty
                    ))

            cur199.close()

            if len(balance_rows) > 0:
                balance_sql = f"""
                WITH balance(acct_no, code, name, purchase_price, purchase_qty) AS (
                    VALUES %s
                ),
                sim AS (
                    SELECT *
                    FROM (
                        SELECT DISTINCT ON (code)
                            acct_no,
                            name,
                            code,
                            trail_day,
                            trail_dtm,
                            basic_price,
                            basic_qty,
                            stop_price,
                            target_price,
                            volumn,
                            trail_tp,
                            trade_tp,
                            exit_price
                        FROM trading_trail
                        WHERE acct_no = {acct_no}                            
                        AND trail_day = '{prev_date}'
                        AND trail_tp IN ('1','2','3','L','P','C','U')
                        ORDER BY code, trail_dtm DESC
                    ) t
                )
                SELECT
                    BAL.acct_no,
                    BAL.name,
                    BAL.code,
                    '{trail_day}' AS trail_day,
                    '090000' AS trail_dtm,
                    CASE WHEN COALESCE(S.trail_tp, '1') IN ('3', 'L') THEN 'L' ELSE  CASE WHEN COALESCE(S.trail_tp, '1') IN ('P','C','U') THEN 'P' ELSE '1' END END AS trail_tp,
                    CASE WHEN COALESCE(BAL.purchase_qty, 0) > 0 THEN BAL.purchase_price ELSE S.basic_price END AS basic_price,
                    CASE WHEN COALESCE(BAL.purchase_qty, 0) > 0 THEN BAL.purchase_qty ELSE S.basic_qty END AS basic_qty,
                    COALESCE(S.volumn, 0) AS volumn,
                    COALESCE(S.stop_price, (SELECT sign_support_price FROM public."stockBalance_stock_balance" WHERE acct_no = BAL.acct_no AND code = BAL.code AND proc_yn = 'Y')) AS stop_price,
                    COALESCE(S.target_price, (SELECT sign_resist_price FROM public."stockBalance_stock_balance" WHERE acct_no = BAL.acct_no AND code = BAL.code AND proc_yn = 'Y')) AS target_price,
                    '090000' AS proc_min,
                    COALESCE(S.trade_tp, 'M') AS trade_tp,
                    COALESCE(S.exit_price, (SELECT end_loss_price FROM public."stockBalance_stock_balance" WHERE acct_no = BAL.acct_no AND code = BAL.code AND proc_yn = 'Y')) AS exit_price,
                    now(),
                    now()
                FROM balance BAL
                LEFT JOIN sim S ON S.acct_no = BAL.acct_no AND S.code = BAL.code
                WHERE NOT EXISTS (
                    SELECT 1
                    FROM trading_trail T
                    WHERE T.acct_no = BAL.acct_no
                    AND T.code = BAL.code
                    AND T.trail_day = '{trail_day}'
                    AND T.trail_dtm = CASE WHEN S.trail_day = '{trail_day}' THEN S.trail_dtm ELSE '090000' END
                )
                AND NOT EXISTS (
                    SELECT 1
                    FROM public."stockBalance_stock_balance" SB
                    WHERE SB.acct_no = BAL.acct_no
                    AND SB.code = BAL.code
                    AND SB.proc_yn = 'Y'
                    AND SB.trading_plan IN ('i')
                );
                """
                cur200 = conn.cursor()

                execute_values(
                    cur200,
                    balance_sql,
                    balance_rows,
                    template="(%s, %s, %s, %s, %s)"
                )

                trading_trail_create_list = cur200.fetchall()
                cur200.close()

                inserted_count = 0
                replace_candidates = []
                if not trading_trail_create_list or len(trading_trail_create_list) < 1:
                    print(f"[{nick}] No trading simulation data found.")
                else:
                    insert_query1 = """
                        INSERT INTO trading_trail (
                            acct_no,
                            name,
                            code,
                            trail_day,
                            trail_dtm,
                            trail_tp,
                            basic_price,
                            basic_qty,
                            basic_amt,
                            volumn,
                            stop_price,
                            target_price,
                            proc_min,
                            trade_tp,
                            exit_price,
                            loss_amt,
                            crt_dt,
                            mod_dt
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (acct_no, code, trail_day, trail_dtm, trail_tp) DO NOTHING
                    """
                    
                    # stockBalance_stock_balance 신호가(목표가/이탈가/최종이탈가) 사전 조회
                    cur_sig = conn.cursor()
                    cur_sig.execute("""
                        SELECT code, sign_resist_price, sign_support_price, end_loss_price
                        FROM public."stockBalance_stock_balance"
                        WHERE acct_no = %s AND proc_yn = 'Y'
                    """, (str(acct_no),))
                    sb_sig_map = {row[0]: (row[1], row[2], row[3]) for row in cur_sig.fetchall()}
                    cur_sig.close()

                    cur201 = conn.cursor()
                    inserted_rows_info = []
                    for row in trading_trail_create_list:
                        acct_no, name, code, trail_day, trail_dtm, trail_tp, basic_price, basic_qty, volumn, stop_price, target_price, proc_min, trade_tp, exit_price, crt_dt, mod_dt = row
                        try:
                            current_price, prev_day_low = get_prev_day_price_info(access_token, app_key, app_secret, code, prev_date)
                            time.sleep(0.2)
                            if current_price > 0 and stop_price > current_price and prev_day_low > 0:
                                print(f"[{nick}] {code} stop_price({stop_price}) > 현재가({current_price}) → 전일저가({prev_day_low})로 설정")
                                stop_price = prev_day_low
                            if current_price > 0 and exit_price > current_price and prev_day_low > 0:
                                print(f"[{nick}] {code} exit_price({exit_price}) > 현재가({current_price}) → 전일저가({prev_day_low})로 설정")
                                exit_price = prev_day_low    

                            # stockBalance 신호가로 목표가/이탈가/최종이탈가 대체
                            sig = sb_sig_map.get(code, (None, None, None))
                            sig_resist = float(sig[0]) if sig[0] else 0
                            sig_support = float(sig[1]) if sig[1] else 0
                            sig_exit = float(sig[2]) if sig[2] else 0
                            if trail_tp in ('L', 'P') and sig_resist > 0 and sig_resist > float(target_price or 0):
                                print(f"[{nick}] {code} target_price({target_price}) → 신호 목표가({sig_resist})로 대체")
                                target_price = sig_resist
                            if trail_tp in ('1', 'L') and sig_support > 0:
                                # 일반('1')/장기('L') 추적은 이탈가(stop_price)를 항상 지지가(sign_support_price)로 설정 (전일저가 보정보다 우선)
                                if float(stop_price or 0) != sig_support:
                                    print(f"[{nick}] {code} stop_price({stop_price}) → 지지가({sig_support})로 설정")
                                stop_price = sig_support
                            elif trail_tp == 'P' and sig_support > 0 and (float(stop_price or 0) == 0 or sig_support < float(stop_price or 0)):
                                print(f"[{nick}] {code} stop_price({stop_price}) → 신호 이탈가({sig_support})로 대체")
                                stop_price = sig_support
                            if trail_tp in ('L', 'P') and sig_exit > 0 and (float(exit_price or 0) == 0 or sig_exit < float(exit_price or 0)):
                                print(f"[{nick}] {code} exit_price({exit_price}) → 신호 최종이탈가({sig_exit})로 대체")
                                exit_price = sig_exit    

                            # Decimal/float/int 혼합 방지 — 산술 연산 전 float로 통일
                            _bp = float(basic_price) if basic_price is not None else 0.0
                            _ep = float(exit_price) if exit_price is not None else 0.0
                            _bq = 0 if basic_qty is None else int(basic_qty)
                            cur201.execute(insert_query1, (
                                acct_no, name, code, trail_day, trail_dtm, trail_tp, basic_price, _bq, _bp*_bq, volumn, stop_price, target_price, proc_min, trade_tp, exit_price, (_bp-_ep)*_bq, crt_dt, mod_dt
                            ))
                            if cur201.rowcount > 0:
                                inserted_rows_info.append({
                                    'code': code, 'name': name, 'trail_tp': trail_tp,
                                    'trail_day': trail_day, 'trail_dtm': trail_dtm,
                                    'basic_price': float(basic_price or 0),
                                    'stop_price': float(stop_price or 0),
                                    'target_price': float(target_price or 0),
                                    'exit_price': float(exit_price or 0),
                                    'current_price': float(current_price),
                                })
                            inserted_count += cur201.rowcount
                        except Exception as e:
                            print(f"[{nick}] Error trading_trail inserting row {row}: {e}")

                    conn.commit()
                    cur201.close()

                    # 영업일 계산용 휴장일 목록 사전 조회
                    cur_hd = conn.cursor()
                    cur_hd.execute("SELECT holiday FROM stock_holiday")
                    holidays_set = {row[0] for row in cur_hd.fetchall()}
                    cur_hd.close()

                    # 종목 교체 고려 대상 분석
                    for info in inserted_rows_info:
                        i_code      = info['code']
                        i_name      = info['name']
                        i_trail_tp  = info['trail_tp']
                        i_basic     = info['basic_price']
                        i_stop      = info['stop_price']
                        i_target    = info['target_price']
                        i_exit      = info['exit_price']
                        i_cur       = info['current_price']

                        if i_trail_tp == '1':
                            try:
                                cur_oc = conn.cursor()
                                cur_oc.execute("""
                                    SELECT order_dt FROM public."stockOrderComplete_stock_order_complete"
                                    WHERE name = %s AND acct_no = %s
                                    AND order_type LIKE '%%매수%%'
                                    AND total_complete_qty::int > 0
                                    AND order_dt >= COALESCE(
                                        (SELECT MAX(order_dt)
                                        FROM public."stockOrderComplete_stock_order_complete"
                                        WHERE name = %s AND acct_no = %s
                                            AND order_type LIKE '%%매도%%'
                                            AND total_complete_qty::int > 0),
                                        '00000000'
                                    )
                                    ORDER BY order_dt DESC LIMIT 1
                                """, (i_name, str(acct_no), i_name, str(acct_no)))
                                oc_row = cur_oc.fetchone()
                                cur_oc.close()
                            except Exception as e_oc:
                                print(f"[{nick}] {i_name} 매수주문 조회 오류: {e_oc}")
                                oc_row = None

                            reason = None
                            if oc_row:
                                try:
                                    order_date = datetime.strptime(str(oc_row[0])[:8], '%Y%m%d')
                                    _today_d = datetime.now().date()
                                    days_since_buy = sum(
                                        1 for _k in range(1, (_today_d - order_date.date()).days + 1)
                                        if (order_date.date() + timedelta(days=_k)).weekday() < 5
                                        and (order_date.date() + timedelta(days=_k)).strftime('%Y%m%d') not in holidays_set
                                    )
                                    if i_stop > 0 and i_cur > i_stop and i_basic > 0 and i_cur < i_basic * 0.95:
                                        drop_pct = round((i_basic - i_cur) / i_basic * 100, 1)
                                        reason = f"매수가({int(i_basic):,}원) 대비 {drop_pct}% 하락 → {int(i_cur):,}원"
                                        plain = f"{drop_pct}% 하락"
                                    elif days_since_buy >= 3 and i_target > 0 and i_cur > 0 and i_cur < i_target:
                                        reason = f"{days_since_buy}일전 매수 목표가({int(i_target):,}원) 미달성 → {int(i_cur):,}원"
                                        plain = f"{days_since_buy}일 소요"
                                except Exception as e_dt:
                                    print(f"[{nick}] {i_code} 날짜 파싱 오류: {e_dt}")

                            if reason:
                                replace_candidates.append({
                                    'nick': nick,
                                    'acct_no': acct_no,
                                    'token': token,
                                    'chat_id': chat_id,
                                    'name': i_name,
                                    'code': i_code,
                                    'current_price': i_cur,
                                    'trail_day': info['trail_day'],
                                    'trail_dtm': info['trail_dtm'],
                                    'trail_tp': i_trail_tp,
                                    'display': f"  - {i_name}(<code>{i_code}</code>): {reason}",
                                    'display_plain': f"-{plain}",
                                })

                        elif i_trail_tp == 'L':
                            reason = None
                            if i_cur > 0:
                                if i_exit > 0 and i_cur < i_exit:
                                    reason = f"최종이탈가({int(i_exit):,}원) 하회 → {int(i_cur):,}원"
                                    plain = f"{int(i_exit):,}원 최종이탈가 하회"
                                elif i_basic > 0 and i_cur < i_basic:
                                    reason = f"매수가({int(i_basic):,}원) 하회 → {int(i_cur):,}원"
                                    plain = f"{int(i_basic):,}원 매수가 하회"
                            if reason:
                                replace_candidates.append({
                                    'nick': nick,
                                    'acct_no': acct_no,
                                    'token': token,
                                    'chat_id': chat_id,
                                    'name': i_name,
                                    'code': i_code,
                                    'current_price': i_cur,
                                    'trail_day': info['trail_day'],
                                    'trail_dtm': info['trail_dtm'],
                                    'trail_tp': i_trail_tp,
                                    'display': f"  - {i_name}(<code>{i_code}</code>)[장기]: {reason}",
                                    'display_plain': f"[장기]-{plain}",
                                })

                        elif i_trail_tp == 'P':
                            reason = None
                            if i_cur > 0:
                                if i_exit > 0 and i_cur < i_exit:
                                    reason = f"최종이탈가({int(i_exit):,}원) 하회 → {int(i_cur):,}원"
                                    plain = f"{int(i_exit):,}원 최종이탈가 하회"
                                elif i_basic > 0 and i_cur < i_basic:
                                    reason = f"매수가({int(i_basic):,}원) 하회 → {int(i_cur):,}원"
                                    plain = f"{int(i_basic):,}원 매수가 하회"
                            if reason:
                                replace_candidates.append({
                                    'nick': nick,
                                    'acct_no': acct_no,
                                    'token': token,
                                    'chat_id': chat_id,
                                    'name': i_name,
                                    'code': i_code,
                                    'current_price': i_cur,
                                    'trail_day': info['trail_day'],
                                    'trail_dtm': info['trail_dtm'],
                                    'trail_tp': i_trail_tp,
                                    'display': f"  - {i_name}(<code>{i_code}</code>)[멈춤]: {reason}",
                                    'display_plain': f"[멈춤]-{plain}",
                                })        

                skipped_count = len(trading_trail_create_list) - inserted_count

                message = (
                    f"[{today}-{nick}] 추적준비 등록 \n"
                    f"(전체 : {len(trading_trail_create_list)}건, "
                    f"생성 : {inserted_count}건, "
                    f"미생성 : {skipped_count}건)"
                )
                if replace_candidates:
                    message += "\n\n[종목교체 대상]\n" + "\n".join(c['display'] for c in replace_candidates)

                try:
                    # 트레이딩 요약 (balance_info/universe_balance_info.py 'KIS 계좌현황 > 트레이딩' 산정 기준과 동일)
                    #  - 대상 : stockBalance_stock_balance proc_yn = 'Y', 매매계획 투자('i') 제외
                    #  - 매입/평가/손익금액, 리스크금액(잔여) : 매매계획 '일반'(trading_plan NULL) 종목만 합산
                    #  - 리스크금액(잔여) = Σ (지지가 - 매입단가) * 매입수량
                    #  - 현금 = 트레이딩 총 금액(시장관리 매매금액, 없으면 2천만원) - 매입금액(일반)
                    #  - 현금 비중/현재비율/현금전환 : base = 현금 + 트레이딩 전체(일반/홀딩/정리) 평가금액
                    with conn.cursor() as cur_tr:
                        cur_tr.execute(
                            """SELECT NULLIF(trading_plan, ''), COALESCE(purchase_sum, 0), COALESCE(eval_sum, 0),
                                      COALESCE(((sign_support_price - purchase_price) * purchase_amount)::int, 0)
                            FROM public."stockBalance_stock_balance"
                            WHERE acct_no = %s AND proc_yn = 'Y'
                            AND (trading_plan <> 'i' OR trading_plan IS NULL)""",
                            (str(acct_no),)
                        )
                        tr_rows = cur_tr.fetchall()
                    normal_rows = [r for r in tr_rows if r[0] is None]
                    normal_purchase_amt = int(sum(r[1] for r in normal_rows))
                    normal_eval_amt = int(sum(r[2] for r in normal_rows))
                    normal_profit_amt = normal_eval_amt - normal_purchase_amt
                    normal_profit_rate = (normal_profit_amt / normal_purchase_amt * 100) if normal_purchase_amt != 0 else 0.0
                    remaining_risk = int(sum(r[3] for r in normal_rows))
                    trading_eval_amt = int(sum(r[2] for r in tr_rows))

                    market_ratio_v = None
                    with conn.cursor() as cur_mrv:
                        cur_mrv.execute(
                            'SELECT market_ratio FROM public."stockFundMng_stock_fund_mng" WHERE acct_no = %s',
                            (str(acct_no),)
                        )
                        row_mrv = cur_mrv.fetchone()
                        if row_mrv and row_mrv[0] is not None:
                            market_ratio_v = float(row_mrv[0])

                    with conn.cursor() as cur_mng:
                        cur_mng.execute(
                            """SELECT total_asset, risk_sum, risk_rate, item_number, market_level_num, aply_start_dt
                            FROM public."stockMarketMng_stock_market_mng"
                            WHERE acct_no = %s AND aply_end_dt = '99991231'""",
                            (str(acct_no),)
                        )
                        row_mng = cur_mng.fetchone()

                    trading_total_asset = int(row_mng[0]) if row_mng and row_mng[0] else 20000000
                    trading_cash = trading_total_asset - normal_purchase_amt
                    trading_base = trading_cash + trading_eval_amt
                    trading_cash_ratio = (trading_cash / trading_base * 100) if trading_base > 0 else 0.0
                    trading_eval_ratio = (trading_eval_amt / trading_base * 100) if trading_base > 0 else 0.0

                    # 시장관리 정보(시장흐름/허용종목/리스크금액)
                    market_mng_str = f"* 매매금액: {format(trading_total_asset, ',d')}원\n"
                    if row_mng:
                        _, mng_risk_sum, mng_risk_rate, mng_item_number, mng_market_level_num, mng_aply_start_dt = row_mng
                        mng_risk_sum = int(mng_risk_sum or 0)
                        mng_risk_rate = float(mng_risk_rate or 0)
                        mng_item_number = int(mng_item_number or 0)
                        mng_level_label = {"1": "시장상승", "2": "시장하락", "3": "시장패턴"}.get(str(mng_market_level_num), str(mng_market_level_num))

                        # 진행 종목수 = 진행중(trail_tp '1','2') 종목수, 추가종목 = 허용종목 - 진행 종목수
                        with conn.cursor() as cur_prog:
                            cur_prog.execute(
                                """SELECT COUNT(DISTINCT code) FROM trading_trail
                                WHERE acct_no = %s AND trail_day = %s AND trail_tp IN ('1','2')""",
                                (str(acct_no), trail_day)
                            )
                            progressing_cnt = int(cur_prog.fetchone()[0] or 0)
                        available_item_number = mng_item_number - progressing_cnt
                        available_item_number_str = f"({abs(available_item_number)})" if available_item_number < 0 else f"{available_item_number}"

                        mng_aply_start_dt_str = str(mng_aply_start_dt)
                        if len(mng_aply_start_dt_str) == 8:
                            mng_aply_start_dt_str = f"{mng_aply_start_dt_str[:4]}-{mng_aply_start_dt_str[4:6]}-{mng_aply_start_dt_str[6:8]}"

                        market_mng_str = (
                            f"* {mng_level_label}({mng_aply_start_dt_str}), 매매금액: {format(trading_total_asset, ',d')}원\n"
                            f"* 허용종목: {mng_item_number}개(진행 {progressing_cnt}개), 추가종목: {available_item_number_str}개\n"
                            f"* 리스크: {mng_risk_rate:.1f}%-{format(mng_risk_sum, ',d')}원(잔여 {format(remaining_risk, ',d')}원)\n"
                        )

                    message += (
                        "\n\n" + market_mng_str +
                        f"* 매입금액(일반): {format(normal_purchase_amt, ',d')}원, "
                        f"평가금액(일반): {format(normal_eval_amt, ',d')}원\n"
                        f"* 손익금액(일반): {format(normal_profit_amt, ',d')}원({normal_profit_rate:+.2f}%)\n"
                        f"* 현금: {format(trading_cash, ',d')}원(비중 {trading_cash_ratio:.2f}%)"
                    )

                    if market_ratio_v is not None:
                        convert_cash = int(max(0, trading_eval_amt - trading_base * market_ratio_v / 100))
                        message += (
                            f"\n* 시장비율: {market_ratio_v:.0f}%({format(int(trading_base * market_ratio_v / 100), ',d')}원), "
                            f"현재비율: {trading_eval_ratio:.1f}%({format(trading_eval_amt, ',d')}원)\n"
                            f" → 트레이딩 현금전환: {format(convert_cash, ',d')}원"
                        )

                    if replace_candidates:
                        c_qty_map = {c['pdno'][i]: int(c['hldg_qty'][i]) for i, _ in enumerate(c.index)}
                        replace_sell_amt = sum(
                            int(rc['current_price']) * c_qty_map.get(rc['code'], 0)
                            for rc in replace_candidates
                        )
                        cash_after_sell = trading_cash + replace_sell_amt
                        message += (
                            f"\n* 종목교체 매도금액: {format(replace_sell_amt, ',d')}원 → "
                            f"합산현금: {format(cash_after_sell, ',d')}원"
                        )
                except Exception as e_summary:
                    print(f"[{nick}] 요약 계산 오류: {e_summary}")

                print(message)
                bot.send_message(
                    chat_id=chat_id,
                    text=message,
                    parse_mode='HTML'
                )
                if replace_candidates:
                    tp_buttons = [
                        [InlineKeyboardButton(
                            f"{c['name']}{c['display_plain']}",
                            callback_data=f"tp:{c['acct_no']}:{c['code']}:{c['trail_day']}:{c['trail_dtm']}:{c['trail_tp']}"
                        )]
                        for c in replace_candidates
                    ]
                    bot.send_message(
                        chat_id=chat_id,
                        text="[종목교체 대상] 종목을 선택하세요:",
                        reply_markup=InlineKeyboardMarkup(tp_buttons)
                    )

            time.sleep(3)                                              

        except Exception as e:
            error_msg = (
                f"[{today}-{nick}] 추적준비 등록 에러\n\n"
                f"Error: {str(e)}\n\n"
                f"Traceback:\n{traceback.format_exc()}"
            )
            print(error_msg)
            try:
                if bot is not None:
                    bot.send_message(
                        chat_id=chat_id,
                        text=error_msg[:4000]  # Telegram 메시지 길이 제한 대비
                    )
            except Exception as te:
                print(f"[{nick}] Telegram error send failed: {te}")

elif _is_business and ORDER_MODE:

    # 정리('e') 대상 매도주문
    #  - 08:51 스케줄 실행시 대기 없이 바로 주문 (08:30 이전에 실행한 경우만 주문접수 가능시각까지 대기)
    #  - 장 시작이 1시간 늦은 날(1월 4일, 11월 19일 수능일)은 09:30 까지 대기 후 주문
    #  - 정규장 종료(15:20, 수능일 16:20) 이후 실행시 미주문
    order_start = datetime.strptime(today + ('0930' if today[4:] in ('0104', '1119') else '0830'), '%Y%m%d%H%M')
    order_end = datetime.strptime(today + ('1620' if today[4:] == '1119' else '1520'), '%Y%m%d%H%M')

    wait_sec = (order_start - datetime.now()).total_seconds()
    if wait_sec > 0:
        print(f"정리 매도주문 대기 : {order_start.strftime('%H:%M')} 까지")
        conn.close()                        # 대기 중 유휴 연결 방지
        time.sleep(wait_sec)
        conn = db.connect(conn_string)

    if datetime.now() >= order_end:
        print("정규장 종료 이후 실행 → 정리 매도주문 생략")
    else:
        plan_prev_date = get_previous_business_day(
            (datetime.strptime(today, "%Y%m%d") - timedelta(days=1)).strftime("%Y-%m-%d"))
        for nick in nickname_list:
            try:
                sell_plan_orders(nick, plan_prev_date)
            except Exception as e:
                conn.rollback()
                print(f"[{nick}] 정리 매도주문 오류: {e}\n{traceback.format_exc()}")
                try:
                    ac = account(nick)
                    Updater(token=ac['bot_token2'], use_context=True).bot.send_message(
                        chat_id=ac['chat_id'], text=f"[{today}-{nick}] 정리 매도주문 오류 : {e}"[:4000])
                except Exception as te:
                    print(f"[{nick}] Telegram error send failed: {te}")

# 연결 종료
conn.close()
