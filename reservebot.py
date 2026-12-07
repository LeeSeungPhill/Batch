import re
import pandas as pd
from telegram.ext import MessageHandler, Filters
import requests
from datetime import datetime, timedelta
import psycopg2 as db
import kis_api_resp as resp
import sys
import math
import json
from telegram.ext import Updater, CommandHandler, CallbackQueryHandler
from telegram import InlineKeyboardButton, InlineKeyboardMarkup
from dateutil.relativedelta import relativedelta
from psycopg2.extras import execute_values
import time
import threading
import html
from telegram.error import RetryAfter, TimedOut, NetworkError, BadRequest

URL_BASE = "https://openapi.koreainvestment.com:9443"       # 실전서비스

arguments = sys.argv

# PostgreSQL 연결 설정
conn_string = "dbname='fund_risk_mng' host='localhost' port='5432' user='postgres' password='asdf1234'"
# DB 연결
conn = db.connect(conn_string)

def get_conn():
    global conn
    try:
        conn.isolation_level
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
    except Exception:
        try:
            conn.close()
        except Exception:
            pass
        conn = db.connect(conn_string)
    return conn

# 텔레그램 전송 직렬화/보호 (멀티스레드 flood control 대응)
_tg_send_lock = threading.Lock()

def safe_send(bot, chat_id, text, parse_mode=None, max_retry=3):
    """예외를 밖으로 던지지 않는 텔레그램 전송.
    RetryAfter → 지정 시간 대기 후 재시도, TimedOut/NetworkError → 1회 재시도.
    4096자 초과 시 줄 단위로 분할 전송."""
    chunks, buf = [], ""
    for line in str(text).split("\n"):
        if len(buf) + len(line) + 1 > 4000:
            chunks.append(buf)
            buf = ""
        buf = f"{buf}\n{line}" if buf else line
    if buf:
        chunks.append(buf)

    ok = True
    for chunk in chunks:
        sent = False
        timed_out = 0
        for _ in range(max_retry):
            try:
                with _tg_send_lock:
                    bot.send_message(chat_id=chat_id, text=chunk, parse_mode=parse_mode)
                    time.sleep(0.05)
                sent = True
                break
            except RetryAfter as e:
                time.sleep(float(e.retry_after) + 0.5)
            except BadRequest as e:
                # HTML 파싱 오류 등 → 태그 제거 후 일반 텍스트로 1회 재전송
                if parse_mode:
                    parse_mode = None
                    chunk = html.unescape(re.sub(r"<[^>]+>", "", chunk))
                    continue
                print(f"[safe_send] 전송 실패: {e}")
                break
            except (TimedOut, NetworkError) as e:
                # TimedOut 은 실제 전송됐을 수 있으므로 1회만 재시도
                timed_out += 1
                if timed_out > 1:
                    print(f"[safe_send] 전송 실패(timeout): {e}")
                    break
                time.sleep(1)
            except Exception as e:
                print(f"[safe_send] 전송 실패: {e}")
                break
        ok = ok and sent
    return ok                

cur001 = conn.cursor()
cur001.execute("select bot_token2 from \"stockAccount_stock_account\" where nick_name = %s", (arguments[1],))
result_001 = cur001.fetchone()
cur001.close()
token = result_001[0]    

# 해당 링크는 한국거래소에서 상장법인목록을 엑셀로 다운로드하는 링크입니다.
# 다운로드와 동시에 Pandas에 excel 파일이 load가 되는 구조입니다.
krx_url = 'http://kind.krx.co.kr/corpgeneral/corpList.do?method=download'
# requests로 먼저 가져오기, 인코딩 지정
krx_res = requests.get(krx_url, timeout=10)
krx_res.encoding = 'EUC-KR'  # KRX는 EUC-KR로 인코딩됨
# pandas로 읽기
stock_code = pd.read_html(krx_res.text, header=0)[0]
# 필요한 것은 "회사명"과 "종목코드" 이므로 필요없는 column들은 제외
stock_code = stock_code[['회사명', '종목코드']]
# 한글 컬럼명을 영어로 변경
stock_code = stock_code.rename(columns={'회사명': 'company', '종목코드': 'code'})

# 맨 앞 문자만 제거 후 필터링 함수
def filter_code(code):
    code = str(code).strip()
    # 맨 앞이 문자이면 제거
    if code and code[0].isalpha():
        code = code[1:]
    # 제거 후 길이가 1 이상이면 통과
    return len(code) > 0

stock_code = stock_code[stock_code['code'].apply(filter_code)]

# 종목코드 6자리로 포맷
def normalize_code(code):
    code = str(code).strip()
    if code and code[0].isalpha():
        code = code[1:]
    # 길이 맞춤
    if len(code) < 6:
        code = code.zfill(6)
    elif len(code) > 6:
        code = code[-6:]
    return code

stock_code['code'] = stock_code['code'].apply(normalize_code)

# 텔레그램봇 updater(토큰, 입력값)
updater = Updater(token=token, use_context=True)
dispatcher = updater.dispatcher

menuNum = "0"
chartReq = "1"
g_market_buy_company = ""
g_market_sell_company = ""
g_market_buy_code = ""
g_market_sell_code = ""
g_market_buy_amount = 0
g_market_sell_amount = 0
g_buy_code = ""
g_sell_code = ""
g_code = ""
g_company = ""
g_order_no = ""
g_dvsn_cd = ""
g_buy_price = 0
g_buy_amount = 0
g_sell_price = 0
g_sell_amount = 0
g_revise_price = 0
g_remain_qty = 0
g_loss_price = 0
g_risk_sum = 0
g_low_price = 0
g_selected_accounts = []  # 계좌 다중 선택 목록
_pending_register = {}   # {chat_id: 관심종목 등록 대기 데이터}
g_tp_pending = {}        # {chat_id: trail_plan 설정 대기 데이터 (acct_no, code, trail_day, trail_dtm, trail_tp)}
g_nxt_pending = {}       # {chat_id: trail_nxt 처리용 계정 정보 (acct_no, access_token, app_key, app_secret, trail_day)}

# 매수주문 미리보기 → 진행 콜백 공유 상태
g_buy21_code = ""
g_buy21_company = ""
g_buy21_buy_price = 0
g_buy21_loss_price = 0
g_buy21_buy_qty = 0
g_buy21_buy_amt = 0
g_buy21_loss_buy_qty = 0     # 손절금액 기준 매수량
g_buy21_loss_buy_amt = 0     # 손절금액 기준 매수금액
g_buy21_amt_buy_qty = 0      # 매수금액 기준 매수량
g_buy21_amt_buy_amt = 0      # 매수금액 기준 매수금액
g_buy21_short_buy_qty = 0    # 단기시장 기준 매수량
g_buy21_market = False       # 동시호가 시간대 매수가 0 입력 → 시장가 주문 여부

# 보유종목 매도 수량
g_holding_sell_qty = 0

# 보유종목 수정 선택 상태
g_holding_edit_code = ""
g_holding_edit_name = ""
g_holding_edit_field = ""   # 수정할 필드명 (이탈가/최종이탈가/목표가/최종목표가)

# 추적정보 전일저가 이탈 전량매도 상태
g_trail_sell_code = ""
g_trail_sell_name = ""
g_trail_sell_qty  = 0

# 신호 전량매도 상태
g_signal_sell_code = ""
g_signal_sell_name = ""
g_signal_sell_qty  = 0

# 관심종목 수정/신규 상태
g_interest_edit_code  = ""
g_interest_edit_name  = ""
g_interest_edit_field = ""   # 수정할 필드명 (1차저항가/1차지지가/2차저항가/2차지지가/추세상한가/추세이탈가)

# 추적상태 재개/멈춤 버튼 선택 상태
g_trail_state_code = ""
g_trail_state_name = ""
g_trail_state_acct_no = ""
g_trail_state_accounts = []   # trail_resume_ 콜백에서 조회된 (acct_no, nick_name, name, stop, target, exit) 리스트
g_trail_state_table = "trading_trail"   # 버튼 클릭 시점에 확정된 처리 대상 테이블(trading_trail/trading_trail_nxt)

# 매매추적 AFTER(NXT) 등록 → 다중계좌 선택 공유 상태
g_trnxt_code = ""       # 등록 대상 종목코드
g_trnxt_trail_day = ""  # 등록 대상 trail_day

g_fibo_code = ""   # 피보나치매도 선택 종목코드
g_fibo_name = ""   # 피보나치매도 선택 종목명


g_corr_code = ""        # 주문정정 선택 종목코드
g_corr_company = ""     # 주문정정 선택 종목명
g_corr_dvsn = ""        # 주문정정 매매구분 ("01"=매도, "02"=매수)

g_cncl_code = ""        # 주문취소 선택 종목코드
g_cncl_company = ""     # 주문취소 선택 종목명
g_cncl_dvsn = ""        # 주문취소 매매구분 ("01"=매도, "02"=매수)

g_rsv_sell_code = ""    # 예약매도 선택 종목코드
g_rsv_sell_name = ""    # 예약매도 선택 종목명

g_rsv_corr_code = ""    # 예약정정 선택 종목코드
g_rsv_corr_name = ""    # 예약정정 선택 종목명
g_rsv_corr_dvsn = ""    # 예약정정 매매구분 ("01"=매도, "02"=매수)

g_rsv_cncl_code = ""    # 예약취소 선택 종목코드
g_rsv_cncl_name = ""    # 예약취소 선택 종목명
g_rsv_cncl_dvsn = ""    # 예약취소 매매구분 ("01"=매도, "02"=매수)

# 코스피/코스닥 변경 상태
g_kk_code  = ""   # '0001':코스피, '1001':코스닥
g_kk_name  = ""
g_kk_field = ""   # 수정할 필드명

# 추적등록(손절금액) 미리보기 → 진행 콜백 공유 상태
g_trail71_code = ""
g_trail71_company = ""
g_trail71_buy_price = 0
g_trail71_market = False     # 동시호가 시간대 매수가 0 입력 → 시장가 주문 여부
g_trail71_loss_price = 0
g_trail71_item_loss_sum = ""
g_trail71_buy_qty = 0
g_trail71_buy_amt = 0
g_trail71_year_day = ""
g_trail71_hour_minute = ""
g_trail71_loss_buy_qty = 0   # 손절금액 기준 매수량
g_trail71_loss_buy_amt = 0   # 손절금액 기준 매수금액
g_trail71_amt_buy_qty = 0    # 매수금액 기준 매수량
g_trail71_amt_buy_amt = 0    # 매수금액 기준 매수금액
g_trail71_short_buy_qty = 0  # 단기시장 기준 매수량
_trail71_from_signal = False  # 신호 버튼에서 진입 시 True → acc_71_confirm에서 입력 단계 생략

# 매수자동등록(73) 미리보기 → 진행 콜백 공유 상태
g_trail73_code = ""
g_trail73_company = ""
g_trail73_buy_price = 0
g_trail73_market = False     # 동시호가 시간대 매수가 0 입력 → 시장가 주문 여부
g_trail73_loss_price = 0
g_trail73_item_loss_sum = ""
g_trail73_buy_qty = 0
g_trail73_buy_amt = 0
g_trail73_year_day = ""
g_trail73_hour_minute = ""
g_trail73_loss_buy_qty = 0   # 손절금액 기준 매수량
g_trail73_loss_buy_amt = 0   # 손절금액 기준 매수금액
g_trail73_amt_buy_qty = 0    # 매수금액 기준 매수량
g_trail73_amt_buy_amt = 0    # 매수금액 기준 매수금액
g_trail73_short_buy_qty = 0  # 단기시장 기준 매수량

# 보유종목 교체(HCHG) → 보유종목 선택(다중계좌 선택 이전) 후 전량 매도·대체 매수 공유 상태
g_hchg_code = ""    # 매도 대상 보유종목코드
g_hchg_name = ""    # 매도 대상 보유종목명

# 시장흐름별 계좌리스크(%) — 1:시장상승, 2:시장하락, 3:시장패턴
MKTM_RISK_RATE = {"1": 5, "2": 2.5, "3": 3.5}
MKTM_DEFAULT_ASSET = 20_000_000   # 매매금액 0 입력시 기본값

# 시장관리(MKTM) → 선택 시장흐름 공유 상태
g_mktm_level = ""   # "1":시장상승, "2":시장하락, "3":시장패턴

# 분할매수(SPB)/분할매도(SPS) 공유 상태
g_split_code = ""        # 대상 종목코드
g_split_company = ""     # 대상 종목명
g_split_total = 0        # 분할매수: 전체 매수금액(원) / 분할매도: 전체 매도비율(%)
g_split_count = 0        # 분할 횟수
g_split_base_qty = {}    # 분할매도: {계좌닉네임: 전체 매도수량} (계좌 확인 시점 보유수량 기준)
g_split_blocked = set()  # 분할매수: 전체 매수금액이 매수가능금액을 초과해 제외된 계좌

# 현재가 정리(BCLN) 공유 상태
g_bcln_list = []         # 기준계좌 보유종목 [(code, name, qty)] — 체크박스 화면 재표시용
g_bcln_sel = {}          # 선택된 종목 {code: name}

# 분할매도(SPS) 보유종목 선택 상태
g_sps_list = []          # 기준계좌 보유종목 [(code, name, qty)] — 체크박스 화면 재표시용
g_sps_sel = {}           # 체크박스에서 선택 중인 종목 {code: name}
g_sps_items = {}         # 비율·횟수 입력 시점에 확정된 분할매도 대상 {code: name}

# 물타기 정리(RBCL) 공유 상태 — 물타기(직전 평균단가보다 낮은 가격 매수) 물량 반등 시 정리
g_rbcl_list = {}         # 기준계좌 물타기 잔량 보유종목 {code: name}
g_rbcl = {}              # 선택 종목 {'code': ..., 'name': ...}
RBCL_COST_RATE = 1.002   # 매도단가 0 입력 시 평균단가 × 1.002 (세금·수수료 반영 실질 본전)

SELECTABLE_ACCOUNTS = ['phills2', 'phills75', 'yh480825', 'mamalong', 'phills13', 'phills15', 'chichipa', 'honeylong', 'worry106']  # 선택 가능 계좌 목록
# SELECTABLE_ACCOUNTS = ['phills2', 'phills75', 'yh480825', 'mamalong', 'phills13', 'phills15', 'worry106']  # 선택 가능 계좌 목록
INVEST_ACCOUNTS = ['phills13', 'phills15', 'worry106', 'chichipa', 'honeylong']  # 선택 가능 계좌 목록
TRADING_ACCOUNTS = ['phills2', 'phills75', 'yh480825', 'mamalong']  # 선택 가능 계좌 목록

def format_number(value):
    try:
        return f"{float(value):,.2f}" if isinstance(value, float) else f"{int(value):,}"
    except Exception:
        return str(value)
    
def build_date_buttons1(days=7):
    today = datetime.now().date()
    conn = get_conn()
    cur00 = conn.cursor()
    cur00.execute("SELECT holiday FROM stock_holiday")
    holidays = {row[0] for row in cur00.fetchall()}
    cur00.close()

    buttons = []
    cnt = 0
    offset = 0

    while cnt < days:
        d = today - timedelta(days=offset)
        date_str = d.strftime("%Y%m%d")
        offset += 1

        # 주말 제외
        if d.weekday() >= 5:
            continue

        # 휴장일 제외
        if date_str in holidays:
            continue

        buttons.append(
            InlineKeyboardButton(
                text=d.strftime("%Y-%m-%d"),
                callback_data=f"sell_trace_date:{d.strftime('%Y-%m-%d')}"
            )
        )
        cnt += 1

    return InlineKeyboardMarkup(build_menu(buttons, 2, footer_buttons=[InlineKeyboardButton("◀ 뒤로가기", callback_data="menu,main_menu")]))

def build_date_buttons2(days=7):
    today = datetime.now().date()
    conn = get_conn()
    cur00 = conn.cursor()
    cur00.execute("SELECT holiday FROM stock_holiday")
    holidays = {row[0] for row in cur00.fetchall()}
    cur00.close()

    buttons = []
    cnt = 0
    offset = 0

    while cnt < days:
        d = today - timedelta(days=offset)
        date_str = d.strftime("%Y%m%d")
        offset += 1

        # 주말 제외
        if d.weekday() >= 5:
            continue

        # 휴장일 제외
        if date_str in holidays:
            continue

        buttons.append(
            InlineKeyboardButton(
                text=d.strftime("%Y-%m-%d"),
                callback_data=f"trace_delete_date:{d.strftime('%Y-%m-%d')}"
            )
        )
        cnt += 1

    return InlineKeyboardMarkup(build_menu(buttons, 2, footer_buttons=[InlineKeyboardButton("◀ 뒤로가기", callback_data="menu,main_menu")]))

def build_date_buttons3(days=7):
    today = datetime.now().date()
    conn = get_conn()
    cur00 = conn.cursor()
    cur00.execute("SELECT holiday FROM stock_holiday")
    holidays = {row[0] for row in cur00.fetchall()}
    cur00.close()

    buttons = []
    cnt = 0
    offset = 0

    while cnt < days:
        d = today - timedelta(days=offset)
        date_str = d.strftime("%Y%m%d")
        offset += 1

        # 주말 제외
        if d.weekday() >= 5:
            continue

        # 휴장일 제외
        if date_str in holidays:
            continue

        buttons.append(
            InlineKeyboardButton(
                text=d.strftime("%Y-%m-%d"),
                callback_data=f"trading_signal_date:{d.strftime('%Y-%m-%d')}"
            )
        )
        cnt += 1

    return InlineKeyboardMarkup(build_menu(buttons, 2))

def _show_holding_edit_keyboard(query, context_bot=None):
    """보유종목 수정 종목 선택 키보드 표시 (보유종목_수정 / 뒤로가기 공용)"""
    ac = account(arguments[1])
    try:
        query.edit_message_text(text="[보유종목 수정] 조회 중...")
        c = stock_balance(ac['access_token'], ac['app_key'], ac['app_secret'], ac['acct_no'], "")
        if len(c.index) == 0:
            query.edit_message_text(text="보유종목이 없습니다.")
            return
        edit_buttons = []
        for i, _ in enumerate(c.index):
            h_code = c['pdno'][i]
            h_name = c['prdt_name'][i]
            if int(c['hldg_qty'][i]) > 0:
                edit_buttons.append(InlineKeyboardButton(f"{h_name}({h_code})", callback_data=f"menu,holding_edit_{h_code}"))
        edit_buttons.append(InlineKeyboardButton("◀ 뒤로가기", callback_data="menu,종목관리"))
        rows = [edit_buttons[i:i+2] for i in range(0, len(edit_buttons), 2)]
        query.edit_message_text(text="수정할 종목을 선택하세요:", reply_markup=InlineKeyboardMarkup(rows))
    except Exception as e:
        query.edit_message_text(text=f"[보유종목 수정] 오류: {str(e)}")


def _show_interest_edit_keyboard(query):
    """관심종목 변경 종목 선택 키보드 표시 (관심종목_변경 / 뒤로가기 공용)"""
    ac = account(arguments[1])
    try:
        query.edit_message_text(text="[관심종목 변경] 조회 중...")
        with get_conn().cursor() as cur_ii:
            cur_ii.execute("""
                SELECT DISTINCT name, code
                FROM public."interestItem_interest_item"
                WHERE acct_no = %s AND proc_yn = 'Y' AND interest_day >= prev_business_day_char(CURRENT_DATE) AND length(code) > 4
                ORDER BY name
            """, (ac['acct_no'],))
            rows = cur_ii.fetchall()
        ii_buttons = [
            InlineKeyboardButton(f"{r[0]}({r[1]})", callback_data=f"menu,interest_edit_{r[1]}")
            for r in rows
        ]
        ii_buttons.append(InlineKeyboardButton("신규 등록", callback_data="menu,interest_new"))
        ii_buttons.append(InlineKeyboardButton("◀ 뒤로가기", callback_data="menu,종목관리"))
        rows_kb = [ii_buttons[i:i+2] for i in range(0, len(ii_buttons), 2)]
        query.edit_message_text(text="변경할 관심종목을 선택하거나 신규 등록하세요:", reply_markup=InlineKeyboardMarkup(rows_kb))
    except Exception as e:
        query.edit_message_text(text=f"[관심종목 변경] 오류: {str(e)}")


def build_date_buttons4(days=7):
    today = datetime.now().date()
    conn = get_conn()
    cur00 = conn.cursor()
    cur00.execute("SELECT holiday FROM stock_holiday")
    holidays = {row[0] for row in cur00.fetchall()}
    cur00.close()

    buttons = []
    cnt = 0
    offset = 0

    while cnt < days:
        d = today - timedelta(days=offset)
        date_str = d.strftime("%Y%m%d")
        offset += 1

        # 주말 제외
        if d.weekday() >= 5:
            continue

        # 휴장일 제외
        if date_str in holidays:
            continue

        buttons.append(
            InlineKeyboardButton(
                text=d.strftime("%Y-%m-%d"),
                callback_data=f"trading_trail_date:{d.strftime('%Y-%m-%d')}"
            )
        )
        cnt += 1

    return InlineKeyboardMarkup(build_menu(buttons, 2, footer_buttons=[InlineKeyboardButton("◀ 뒤로가기", callback_data="menu,main_menu")]))

def build_menu(buttons, n_cols, header_buttons=None, footer_buttons=None):
    menu = [buttons[i:i + n_cols] for i in range(0, len(buttons), n_cols)]
    if header_buttons:
        menu.insert(0, header_buttons)
    if footer_buttons:
        menu.append(footer_buttons)
    return menu

def build_button(text_list, callback_header = "") : # make button list
    button_list = []
    text_header = callback_header
    if callback_header != "" :
        text_header += ","

    for text in text_list :
        button_list.append(InlineKeyboardButton(text, callback_data=text_header + text))

    return button_list

# 매매계획 코드(trading_plan) 표시명: None=일반, h=홀딩, i=투자, e=정리
PLAN_LABELS = {None: "일반", 'h': "홀딩", 'i': "투자", 'e': "정리"}

def build_main_menu_markup():
    main_buttons = build_button(["매수주문", "분할매수", "주문정정", "주문취소",
                                 "잔고정리", "종목관리", "시장관리", "예약관리",
                                 "추적등록", "추적변경", "추적상태", "매매추적",
                                 "추적준비", "추적삭제"], callback_header="menu")
    cancel_button = build_button(["취소"], callback_header="menu")
    return InlineKeyboardMarkup(build_menu(main_buttons, n_cols=4, footer_buttons=cancel_button))

# 시장관리 하위 메뉴: 코스피 / 코스닥 / 시장흐름
def build_market_menu_markup():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("코스피", callback_data="menu,코스피"),
         InlineKeyboardButton("코스닥", callback_data="menu,코스닥")],
        [InlineKeyboardButton("시장흐름", callback_data="menu,시장흐름"),
         InlineKeyboardButton("◀ 뒤로가기", callback_data="menu,main_menu")],
    ])

# 잔고정리 하위 메뉴: 현재가 정리 / 피보나치 정리 / 물타기 정리
def build_balance_menu_markup():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("TR전체 정리", callback_data="menu,트레이딩_전체"),
         InlineKeyboardButton("TR시장 비율(시총)", callback_data="menu,트레이딩_시장"),],
        [InlineKeyboardButton("현재가 정리", callback_data="menu,현재가정리"),
         InlineKeyboardButton("현재가 분할", callback_data="menu,분할매도")],
        [InlineKeyboardButton("종목 교체(단가)", callback_data="menu,보유종목_교체"),
         InlineKeyboardButton("물타기 정리(단가)", callback_data="menu,반등정리")],
        [InlineKeyboardButton("피보나치 정리", callback_data="menu,반등매도"),
         InlineKeyboardButton("◀ 뒤로가기", callback_data="menu,main_menu")],
    ])

def get_command(update, context) :
    update.message.reply_text("메뉴를 선택하세요", reply_markup=build_main_menu_markup()) # reply text with markup

def start(update, context) :
    chat_id = update.effective_chat.id
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("""
        UPDATE \"stockAccount_stock_account\"
        SET chat_id = %s
        WHERE nick_name = %s
    """, (chat_id, arguments[1]))
    conn.commit()
    cur.close()

    context.bot.send_message(
        chat_id=chat_id,
        text="텔레그램 chat_id 등록이 완료되었습니다."
    )

# 인증처리
def auth(APP_KEY, APP_SECRET):

    # 인증처리
    headers = {"content-type":"application/json"}
    body = {"grant_type":"client_credentials",
            "appkey":APP_KEY,
            "appsecret":APP_SECRET}
    PATH = "oauth2/tokenP"
    URL = f"{URL_BASE}/{PATH}"
    res = requests.post(URL, headers=headers, data=json.dumps(body), verify=False, timeout=10)
    ACCESS_TOKEN = res.json()["access_token"]

    return ACCESS_TOKEN

# 계정정보 조회
def account(nickname=None):
    conn = get_conn()
    cur01 = conn.cursor()
    if nickname is None:
        cur01.execute("select acct_no, access_token, app_key, app_secret, token_publ_date, substr(token_publ_date, 0, 9) AS token_day, bot_token1, bot_token2, chat_id from \"stockAccount_stock_account\" where nick_name = %s", (arguments[1],))
    else:
        cur01.execute("select acct_no, access_token, app_key, app_secret, token_publ_date, substr(token_publ_date, 0, 9) AS token_day, bot_token1, bot_token2, chat_id from \"stockAccount_stock_account\" where nick_name = %s", (nickname,))        
    result_two = cur01.fetchone()
    cur01.close()

    acct_no = result_two[0]
    access_token = result_two[1]
    app_key = result_two[2]
    app_secret = result_two[3]
    bot_token1 = result_two[6]
    bot_token2 = result_two[7]
    chat_id = result_two[8] 
    today = datetime.now().strftime("%Y%m%d")

    YmdHMS = datetime.now()
    validTokenDate = datetime.strptime(result_two[4], '%Y%m%d%H%M%S')
    diff = YmdHMS - validTokenDate
    # print("diff : " + str(diff.days))
    if diff.days >= 1 or result_two[5] != today:  # 토큰 유효기간(1일) 만료 재발급
        access_token = auth(app_key, app_secret)
        token_publ_date = datetime.now().strftime("%Y%m%d%H%M%S")
        print("new access_token : " + access_token)
        # 계정정보 토큰값 변경
        cur02 = conn.cursor()
        update_query = "update \"stockAccount_stock_account\" set access_token = %s, token_publ_date = %s, last_chg_date = %s where acct_no = %s"
        # update 인자값 설정
        record_to_update = ([access_token, token_publ_date, datetime.now(), acct_no])
        # DB 연결된 커서의 쿼리 수행
        cur02.execute(update_query, record_to_update)
        conn.commit()
        cur02.close()

    account_rtn = {'acct_no':acct_no, 'access_token':access_token, 'app_key':app_key, 'app_secret':app_secret, 'bot_token1':bot_token1, 'bot_token2':bot_token2, 'chat_id':chat_id}

    return account_rtn

# 주식현재가 시세
def inquire_price(access_token, app_key, app_secret, code):

    t = datetime.now().strftime('%H%M')

    headers = {"Content-Type": "application/json",
               "authorization": f"Bearer {access_token}",
               "appKey": app_key,
               "appSecret": app_secret,
               "tr_id": "FHKST01010100"}
    params = {
                'FID_COND_MRKT_DIV_CODE': "J",  # J:KRX, NX:NXT, UN:통합
                'FID_INPUT_ISCD': code
    }
    PATH = "uapi/domestic-stock/v1/quotations/inquire-price"
    URL = f"{URL_BASE}/{PATH}"
    res = requests.get(URL, headers=headers, params=params, verify=False, timeout=10)
    ar = resp.APIResp(res)

    return ar.getBody().output

# 상품기본조회 (종목의 KRX 애프터마켓(시간외단일가) 거래가능 여부 확인용)
def is_after_market_able(access_token, app_key, app_secret, code):
    """해당 종목의 KRX 애프터마켓(시간외단일가) 거래가능 여부 반환 (거래정지 여부만 확인)"""
    try:
        headers = {"Content-Type": "application/json",
                   "authorization": f"Bearer {access_token}",
                   "appKey": app_key,
                   "appSecret": app_secret,
                   "tr_id": "CTPF1002R",
                   "custtype": "P"}
        params = {
                    'PRDT_TYPE_CD': "300",
                    'PDNO': code
        }
        PATH = "uapi/domestic-stock/v1/quotations/search-stock-info"
        URL = f"{URL_BASE}/{PATH}"
        res = requests.get(URL, headers=headers, params=params, verify=False, timeout=10)
        ar = resp.APIResp(res)
        if not ar.isOK():
            print(f"[애프터마켓 가능여부] {code} API 오류: {ar.getErrorCode()} {ar.getErrorMessage()}")
            return False
        output = ar.getBody().output
        tr_stop_yn = output.get('tr_stop_yn')
        able = tr_stop_yn == 'N'
        print(f"[애프터마켓 가능여부] {code} tr_stop_yn={tr_stop_yn} cptt_trad_tr_psbl_yn={output.get('cptt_trad_tr_psbl_yn')} → {able}")
        return able
    except Exception as e:
        print(f"[애프터마켓 가능여부] {code} 오류: {e}")
        return False

# 추적삭제/추적등록/추적변경/추적상태 처리 대상 테이블 (15:30 이후 trading_trail_nxt, 그 외 trading_trail)
def trail_table_name():
    return "trading_trail_nxt" if datetime.now().strftime('%H%M') > '1530' else "trading_trail"

# 주식현재가 일자별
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
    url = f"{URL_BASE}/uapi/domestic-stock/v1/quotations/inquire-daily-price"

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

    res = requests.get(url, headers=headers, params=params, timeout=10)
    data = res.json()

    if "output" not in data or not data["output"]:
        if verbose:
            print(f"⛔ 일봉 데이터 없음")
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

    # trade_date 종가
    return int(day_df.iloc[0]["stck_clpr"])

def get_period_high_low(access_token, app_key, app_secret, stock_code, period="D", count=30):
    """KIS 일/주/월봉 API로 period 내 최고가·최저가 반환. period: D/W/M"""
    headers = {
        "Content-Type": "application/json",
        "authorization": f"Bearer {access_token}",
        "appKey": app_key,
        "appSecret": app_secret,
        "tr_id": "FHKST01010400",
        "custtype": "P",
    }
    params = {
        "FID_COND_MRKT_DIV_CODE": "J",
        "FID_INPUT_ISCD": stock_code,
        "FID_PERIOD_DIV_CODE": period,
        "FID_ORG_ADJ_PRC": "1",
    }
    PATH = "uapi/domestic-stock/v1/quotations/inquire-daily-price"
    URL = f"{URL_BASE}/{PATH}"
    res = requests.get(URL, headers=headers, params=params, verify=False, timeout=10)
    data = res.json()
    if "output" not in data or not data["output"]:
        return None, None
    df = pd.DataFrame(data["output"]).head(count)
    high = int(df["stck_hgpr"].astype(int).max())
    low  = int(df["stck_lwpr"].astype(int).min())
    return high, low

# 매수 가능(현금) 조회
def inquire_psbl_order(access_token, app_key, app_secret, acct_no):
    headers = {"Content-Type": "application/json",
               "authorization": f"Bearer {access_token}",
               "appKey": app_key,
               "appSecret": app_secret,
               "tr_id": "TTTC8908R"             # tr_id : TTTC8908R[실전투자], VTTC8908R[모의투자]
    }            
    params = {
               "CANO": acct_no,
               "ACNT_PRDT_CD": "01",
               "PDNO": "",                      # 종목번호(6자리)
               "ORD_UNPR": "0",                 # 1주당 가격
               "ORD_DVSN": "02",                # 02 : 조건부지정가
               "CMA_EVLU_AMT_ICLD_YN": "Y",     # CMA평가금액포함여부
               "OVRS_ICLD_YN": "N"              # 해외포함여부
    }
    PATH = "uapi/domestic-stock/v1/trading/inquire-psbl-order"
    URL = f"{URL_BASE}/{PATH}"
    res = requests.get(URL, headers=headers, params=params, verify=False, timeout=10)
    ar = resp.APIResp(res)

    return ar.getBody().output['nrcvb_buy_amt']

# 주문정보 존재시 취소 처리
def order_cancel_proc(access_token, app_key, app_secret, acct_no, code, sell_buy_dvsn_cd):
    
    result_msgs = []

    try:
        # 일별주문체결 조회
        output1 = daily_order_complete(access_token, app_key, app_secret, acct_no, code, '', sell_buy_dvsn_cd)

        if len(output1) > 0:
        
            tdf = pd.DataFrame(output1)
            d = tdf[['odno', 'prdt_name', 'ord_dt', 'ord_tmd', 'orgn_odno', 'sll_buy_dvsn_cd', 'sll_buy_dvsn_cd_name', 'pdno', 'ord_qty', 'ord_unpr', 'avg_prvs', 'cncl_yn', 'tot_ccld_amt', 'tot_ccld_qty', 'rmn_qty', 'cncl_cfrm_qty', 'excg_id_dvsn_cd']]
            order_no = 0

            for i, name in enumerate(d.index):

                # 매도매수구분코드 일치시
                if d['sll_buy_dvsn_cd'][i] == sell_buy_dvsn_cd:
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

# 애프터마켓(시간외단일가, 16:00~20:00) 여부
def is_after_market_hours():
    t = datetime.now().strftime('%H%M')
    return '1600' <= t < '2000'

# 동시호가(장전 08:50~09:00, 장후 15:20~15:30) 여부 — 08:30~08:50 은 NXT 주문 시간대라 제외
def is_auction_hours():
    t = datetime.now().strftime('%H%M')
    return '0850' <= t < '0900' or '1520' <= t < '1530'

# 동시호가 시간대에 현재가:0 입력시 시장가 주문 여부
def is_market_input(raw_price):
    return is_auction_hours() and str(raw_price).strip() == '0'

# 주문구분/주문단가 결정 — 시장가: ("01", "0"), 지정가: ("00", 가격)
def resolve_ord_dvsn_price(market_flag, price):
    return ("01", "0") if market_flag else ("00", str(price))

# 프리마켓(NXT, 08:00~08:50) 여부
def is_pre_market_nxt_hours():
    t = datetime.now().strftime('%H%M')
    return '0800' <= t < '0850'

# 거래소구분코드(EXCG_ID_DVSN_CD) 결정 — 08:00~08:50 NXT, 그 외 KRX
def resolve_excg_id(excg_id=None):
    if excg_id is not None:
        return excg_id
    return "NXT" if is_pre_market_nxt_hours() else "KRX"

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
    after_market = is_after_market_hours()
    final_ord_dvsn = "41" if after_market else ord_dvsn   # 41 : 시간외단일가(16:00~20:00)
    params = {
               "CANO": acct_no,
               "ACNT_PRDT_CD": "01",
               "PDNO": stock_code,
               "ORD_DVSN": final_ord_dvsn,      # 00 : 지정가, 01 : 시장가, 22 : 스톱지정가, 41 : 시간외단일가
               "ORD_QTY": order_qty,
               "ORD_UNPR": order_price,         # 시장가 등 주문시, "0"으로 입력
               "EXCG_ID_DVSN_CD": resolve_excg_id(excg_id)   # 08:00~08:50 NXT, 그 외 KRX
    }
    # 스톱지정가일 때만 조건가격 추가 (애프터마켓 시간외단일가 적용 시 미해당)
    if ord_dvsn == "22" and not after_market:
        params["CNDT_PRIC"] = str(cndt_price)

    PATH = "uapi/domestic-stock/v1/trading/order-cash"
    URL = f"{URL_BASE}/{PATH}"
    res = requests.post(URL, data=json.dumps(params), headers=headers, verify=False, timeout=10)
    ar = resp.APIResp(res)
    if not ar.isOK():
        raise Exception(f"[{ar.getBody().msg_cd}] {ar.getBody().msg1}")
    return ar.getBody().output

# 일별주문체결 조회
def daily_order_complete(access_token, app_key, app_secret, acct_no, code, order_no, sell_buy_dvsn_cd):

    headers = {"Content-Type": "application/json",
               "authorization": f"Bearer {access_token}",
               "appKey": app_key,
               "appSecret": app_secret,
               "tr_id": "TTTC0081R",                                # (3개월이내) TTTC0081R, (3개월이전) CTSC9215R
               "custtype": "P"
    }  
    params = {
                "CANO": acct_no,
                "ACNT_PRDT_CD": '01',
                "INQR_STRT_DT": datetime.now().strftime('%Y%m%d'),  # 조회시작일자 YYYYMMDD
                "INQR_END_DT": datetime.now().strftime('%Y%m%d'),   # 조회종료일자 YYYYMMDD
                "SLL_BUY_DVSN_CD": sell_buy_dvsn_cd,                # 매도매수구분코드 : 00 전체, 01 매도, 02 매수
                "PDNO": code,
                "ORD_GNO_BRNO": "",
                "ODNO": order_no,
                "CCLD_DVSN": "00",                                  # 체결구분 : 00 전체, 01 체결, 02 미체결
                "INQR_DVSN": '00',                                  # 조회구분 : 00 역순, 01 정순
                "INQR_DVSN_1": "",        
                "INQR_DVSN_3": "00",                                # 조회구분3 : 00 전체, 01 현금, 02 신용
                "EXCG_ID_DVSN_CD": "ALL",                           # 거래소ID구분코드 KRX : KRX, NXT : NXT, SOR (Smart Order Routing) : SOR, ALL : 전체
                "CTX_AREA_FK100": "",
                "CTX_AREA_NK100": ""
    }
    PATH = "uapi/domestic-stock/v1/trading/inquire-daily-ccld"
    URL = f"{URL_BASE}/{PATH}"
    res = requests.get(URL, headers=headers, params=params, verify=False, timeout=10)
    ar = resp.APIResp(res)
    #ar.printAll()
    return ar.getBody().output1

# 매도주문 체결정보 조회 (일별주문체결 조회에서 order_* 필드만 추출)
def fetch_order_complete_info(access_token, app_key, app_secret, acct_no, code, order_no):
    """매도주문 접수 직후 daily_order_complete 1회 조회 결과에서 order_* 필드 dict 반환 (조회 실패/결과없음 시 None)"""
    try:
        output1 = daily_order_complete(access_token, app_key, app_secret, acct_no, code, order_no, '01')
        tdf = pd.DataFrame(output1)
        if tdf.empty:
            return None
        d = tdf[['odno', 'ord_dt', 'ord_tmd', 'sll_buy_dvsn_cd_name', 'ord_qty', 'ord_unpr', 'avg_prvs', 'tot_ccld_qty', 'rmn_qty']]
        row = d.iloc[0]
        order_price = row['avg_prvs'] if int(row['avg_prvs']) > 0 else row['ord_unpr']
        return {
            'order_no': str(int(row['odno'])),
            'order_type': row['sll_buy_dvsn_cd_name'],
            'order_dt': row['ord_dt'],
            'order_tmd': row['ord_tmd'],
            'order_price': int(order_price),
            'order_amount': int(row['ord_qty']),
            'complete_qty': int(row['tot_ccld_qty']),
            'remain_qty': int(row['rmn_qty']),
        }
    except Exception as e:
        print(f"[매매추적 갱신] 체결정보 조회 오류 {code} {order_no}: {e}")
        return None

# 매도 주문 후 매매추적정보(trading_trail/trading_trail_nxt) 갱신
# 매도물량이 매도 전 보유수량 전체이면 trail_tp='4'(전량매도), 일부면 '3'(부분매도)
def update_trading_trail_after_sell(acct_no, code, sell_qty, held_qty_before, order_info):
    """WHERE acct_no/code/trail_day(오늘)/trail_tp IN ('1','2','L') 매칭 로우 전부 일괄 갱신. (갱신건수, trail_tp) 반환"""
    tbl = trail_table_name()
    trail_day = datetime.now().strftime("%Y%m%d")
    new_trail_tp = '4' if sell_qty >= held_qty_before else '3'
    try:
        conn_u = get_conn()
        with conn_u.cursor() as cur_u:
            cur_u.execute(
                f"""UPDATE {tbl}
                    SET trail_tp = %s,
                        order_no = %s, order_type = %s, order_dt = %s, order_tmd = %s,
                        order_price = %s, order_amount = %s, complete_qty = %s, remain_qty = %s,
                        mod_dt = now()
                    WHERE acct_no = %s AND code = %s AND trail_day = %s AND trail_tp IN ('1','2','L')""",
                (
                    new_trail_tp,
                    order_info['order_no'], order_info['order_type'], order_info['order_dt'], order_info['order_tmd'],
                    order_info['order_price'], order_info['order_amount'], order_info['complete_qty'], order_info['remain_qty'],
                    int(acct_no), code, trail_day
                )
            )
            updated = cur_u.rowcount
        conn_u.commit()
        return updated, new_trail_tp
    except Exception as e:
        print(f"[매매추적 갱신] {code} 오류: {e}")
        return 0, new_trail_tp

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
               "ORD_DVSN": "41" if is_after_market_hours() else ("00" if int(order_price) > 0 else "01"),  # 지정가 : 00, 시장가 : 01, 시간외단일가 : 41
               "RVSE_CNCL_DVSN_CD": cncl_dv,    # 정정 : 01, 취소 : 02
               "ORD_QTY": str(order_qty),
               "ORD_UNPR": str(order_price),
               "QTY_ALL_ORD_YN": "Y",           # 전량 : Y, 일부 : N
               "EXCG_ID_DVSN_CD": resolve_excg_id(excg_id)   # 08:00~08:50 NXT, 그 외 KRX
    }
    PATH = "uapi/domestic-stock/v1/trading/order-rvsecncl"
    URL = f"{URL_BASE}/{PATH}"
    res = requests.post(URL, data=json.dumps(params), headers=headers, verify=False, timeout=10)
    ar = resp.APIResp(res)
    #ar.printAll()
    if ar.isOK():
        return ar.getBody().output
    else:
        print(f"주문정정취소 API 오류: {ar.getErrorCode()} {ar.getErrorMessage()}")
        return None

# 주식예약주문 : 15시 40분 ~ 다음 영업일 07시 30분까지 가능(23시 40분 ~ 0시 10분까지 서버초기화 작업시간 불가)
def order_reserve(access_token, app_key, app_secret, acct_no, code, ord_qty, ord_price, trade_cd, ord_dvsn_cd, reserve_end_dt):

    headers = {"Content-Type": "application/json",
               "authorization": f"Bearer {access_token}",
               "appKey": app_key,
               "appSecret": app_secret,
               "tr_id": "CTSC0008U",                                # tr_id : CTSC0008U(국내예약매수입력/주문예약매도입력)
    }  
    params = {
                "CANO": acct_no,
                "ACNT_PRDT_CD": '01',
                "PDNO": code,
                "ORD_QTY": ord_qty,                                 # 주문주식수
                "ORD_UNPR": ord_price,                              # 주문단가 : 시장가인 경우 0
                "SLL_BUY_DVSN_CD": trade_cd,                        # 매도매수구분코드 : 01 매도, 02 매수
                "ORD_DVSN_CD": ord_dvsn_cd,                         # 주문구분코드 : 00 지정가, 01 시장가, 02 조건부지정가, 05 장전 시간외
                "ORD_OBJT_CBLC_DVSN_CD":"10",                       # 주문대상잔고구분코드 : 10 현금
                "RSVN_ORD_END_DT": reserve_end_dt,                  # 예약주문종료일자 : 현재일자 이후 8자리(YYYYMMDD), 미입력시 다음날 주문 처리되고 예약주문 종료, 익영업일부터 최대 30일까지 입력 가능
    }
    PATH = "uapi/domestic-stock/v1/trading/order-resv"
    URL = f"{URL_BASE}/{PATH}"
    res = requests.post(URL, data=json.dumps(params), headers=headers, verify=False, timeout=10)
    ar = resp.APIResp(res)
    #ar.printAll()
    if not ar.isOK():
        raise Exception(f"{ar.getErrorCode()} {ar.getErrorMessage()}")
    return ar.getBody().output

# 주식예약주문정정취소 : 15시 40분 ~ 다음 영업일 07시 30분까지 가능(23시 40분 ~ 0시 10분까지 서버초기화 작업시간 불가)
def order_reserve_cancel_revice(access_token, app_key, app_secret, acct_no, reserve_cd, code, ord_qty, ord_price, trade_cd, ord_dvsn_cd, reserve_end_dt, rsvn_ord_seq):

    headers = {"Content-Type": "application/json",
               "authorization": f"Bearer {access_token}",
               "appKey": app_key,
               "appSecret": app_secret,
               "tr_id": "CTSC0013U" if reserve_cd == "01" else "CTSC0009U", # tr_id : CTSC0013U 예약정정, CTSC0009U 예약최소
    }  
    params = {
                "CANO": acct_no,
                "ACNT_PRDT_CD": '01',
                "PDNO": code,
                "ORD_QTY": ord_qty,                                 # 주문주식수
                "ORD_UNPR": ord_price,                              # 주문단가 : 시장가인 경우 0
                "SLL_BUY_DVSN_CD": trade_cd,                        # 매도매수구분코드 : 01 매도, 02 매수
                "ORD_DVSN_CD": ord_dvsn_cd,                         # 주문구분코드 : 00 지정가, 01 시장가, 02 조건부지정가, 05 장전 시간외
                "ORD_OBJT_CBLC_DVSN_CD":"10",                       # 주문대상잔고구분코드 : 10 현금
                "RSVN_ORD_END_DT": reserve_end_dt,                  # 예약주문종료일자 : 현재일자 이후 8자리(YYYYMMDD), 미입력시 다음날 주문 처리되고 예약주문 종료, 익영업일부터 최대 30일까지 입력 가능
                "RSVN_ORD_SEQ": rsvn_ord_seq                        # 예약주문순번
    }
    PATH = "uapi/domestic-stock/v1/trading/order-resv-rvsecncl"
    URL = f"{URL_BASE}/{PATH}"
    res = requests.post(URL, data=json.dumps(params), headers=headers, verify=False, timeout=10)
    ar = resp.APIResp(res)
    #ar.printAll()
    if not ar.isOK():
        raise Exception(f"{ar.getErrorCode()} {ar.getErrorMessage()}")
    return ar.getBody().output

# 주식예약주문조회 : 15시 40분 ~ 다음 영업일 07시 30분까지 가능(23시 40분 ~ 0시 10분까지 서버초기화 작업시간 불가)
def order_reserve_complete(access_token, app_key, app_secret, reserve_strt_dt, reserve_end_dt, acct_no, code):

    # 현재 시간이 15:40 이후인지 체크
    now = datetime.now()
    cutoff = now.replace(hour=15, minute=40, second=0, microsecond=0)

    # reserve_strt_dt 문자열 → datetime 변환
    try:
        start_dt = datetime.strptime(reserve_strt_dt, "%Y%m%d")
    except ValueError:
        raise ValueError("reserve_strt_dt 는 YYYYMMDD 형식이어야 합니다.")

    # 현재 날짜와 reserve_strt_dt 날짜가 같고, 현재 시간이 15:40 이후라면 다음날로 변경
    if now.date() == start_dt.date() and now > cutoff:
        start_dt = start_dt + timedelta(days=1)
        reserve_strt_dt = start_dt.strftime("%Y%m%d")

    headers = {"Content-Type": "application/json",
               "authorization": f"Bearer {access_token}",
               "appKey": app_key,
               "appSecret": app_secret,
               "tr_id": "CTSC0004R",                                # tr_id : CTSC0004R
    }  
    params = {
                "RSVN_ORD_ORD_DT": reserve_strt_dt,                 # 예약주문시작일자
                "RSVN_ORD_END_DT": reserve_end_dt,                  # 예약주문종료일자
                "RSVN_ORD_SEQ": "",                                 # 예약주문순번
                "TMNL_MDIA_KIND_CD": "00",
                "CANO": acct_no,
                "ACNT_PRDT_CD": '01',
                "PRCS_DVSN_CD": "0",                                # 처리구분코드 : 전체 0, 처리내역 1, 미처리내역 2
                "CNCL_YN": "Y",                                     # 취소여부 : 'Y'
                "PDNO": code if code != "" else "",                 # 종목코드 : 공백 입력 시 전체 조회
                "SLL_BUY_DVSN_CD": "",                              # 매도매수구분코드 : 01 매도, 02 매수        
                "CTX_AREA_FK200": "",                               
                "CTX_AREA_NK200": "",                               
    }
    PATH = "uapi/domestic-stock/v1/trading/order-resv-ccnl"
    URL = f"{URL_BASE}/{PATH}"
    res = requests.get(URL, headers=headers, params=params, verify=False, timeout=10)
    ar = resp.APIResp(res)
    #ar.printAll()
    return ar.getBody().output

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

def is_positive_int(val: str) -> bool:
    """양수 정수만 허용 (1~100 범위)"""
    if val.isdigit():
        num = int(val)
        return 0 < num <= 100
    return False    

def post_business_day_char(business_day:str):
    conn = get_conn()
    cur100 = conn.cursor()
    cur100.execute("select post_business_day_char(%s::date)", (business_day,))
    result_one00 = cur100.fetchall()
    cur100.close()

    return result_one00[0][0]

def get_previous_business_day(day):
    conn = get_conn()
    cur100 = conn.cursor()
    cur100.execute("select prev_business_day_char(%s)", (day,))
    result_one00 = cur100.fetchall()
    cur100.close()

    return result_one00[0][0]

def show_bcln_keyboard(query):
    """현재가 정리 보유종목 체크박스 키보드 표시 (✅/⬜ 토글)"""
    buttons = [
        [InlineKeyboardButton(f"{'✅' if code in g_bcln_sel else '⬜'} {name} ({format(qty, ',d')}주)", callback_data=f"bcln_t:{code}")]
        for code, name, qty in g_bcln_list
    ]
    all_checked = len(g_bcln_list) > 0 and len(g_bcln_sel) == len(g_bcln_list)
    buttons.append([InlineKeyboardButton(f"{'✅' if all_checked else '⬜'} 전체선택", callback_data="bcln_all")])
    buttons.append([
        InlineKeyboardButton("다음 ▶", callback_data="bcln_next"),
        InlineKeyboardButton("◀ 뒤로가기", callback_data="menu,잔고정리"),
    ])
    query.edit_message_text(
        text=f"[현재가 정리] 정리할 보유종목을 선택하세요 (선택 {len(g_bcln_sel)}건):",
        reply_markup=InlineKeyboardMarkup(buttons)
    )

def rbcl_build_lots(acct_no, name):
    """
    물타기 정리용 체결 이력 → LIFO lot 재구성 (계좌별)
    - 처음 매수 : 보유 0주에서 시작한 첫 매수 주문
    - 물타기    : 보유 중 체결가 < 직전 평균단가 인 매수 주문 (그 외 추가매수는 불타기)
    - 매도 차감 : LIFO (최근 매수 lot 부터), 보유 0주 → lot 초기화 / 평균단가는 매도 시 불변
    반환: {'qty': 재구성 보유수량, 'avg': 재구성 평균단가, 'avgdown_qty': 물타기 잔량,
           'avgdown_amt': 물타기 잔량 매수금액(처음 매수분 제외, 잔량 × 매수체결가), 'lots': [...], 'complete': 이력 정상 여부}
    stockOrderComplete 는 종목코드가 없어 종목명으로 조회 — 호출부에서 재구성 수량 == 잔고 수량 일 때만 사용할 것
    """
    buy_types = ("현금매수", "매수정정*")
    sell_types = ("현금매도", "매도정정*")
    c_lot = get_conn()
    with c_lot.cursor() as cur_lot:
        cur_lot.execute("""
            SELECT order_type, COALESCE(NULLIF(total_complete_qty, ''), '0')::int,
                   COALESCE(NULLIF(total_complete_amt, ''), '0')::bigint
            FROM public."stockOrderComplete_stock_order_complete"
            WHERE acct_no = %s AND name = %s
              AND order_type = ANY(%s)
              AND COALESCE(NULLIF(total_complete_qty, ''), '0')::int > 0
            ORDER BY order_dt, order_tmd, order_no::bigint
        """, (int(acct_no), name, list(buy_types + sell_types)))
        fills = cur_lot.fetchall()

    lots, qty, cost, complete = [], 0, 0.0, bool(fills)
    for otype, cq, camt in fills:
        if otype in buy_types:
            price = camt / cq
            if qty == 0:
                lots, cost, kind = [], 0.0, "INIT"
            else:
                kind = "AVGDOWN" if price < cost / qty else "PYRAMID"
            lots.append({"kind": kind, "qty": cq, "price": round(price)})
            qty += cq
            cost += camt
        else:
            if cq > qty:            # 이력 시작 전 보유분 매도 → 이력 불완전
                complete = False
                lots, qty, cost = [], 0, 0.0
                continue
            avg = cost / qty
            remain = cq
            while remain > 0 and lots:
                take = min(remain, lots[-1]["qty"])
                lots[-1]["qty"] -= take
                remain -= take
                if lots[-1]["qty"] == 0:
                    lots.pop()
            qty -= cq
            cost = avg * qty
            if qty == 0:
                lots, cost = [], 0.0
    return {
        "qty": qty,
        "avg": cost / qty if qty else 0,
        "avgdown_qty": sum(l["qty"] for l in lots if l["kind"] == "AVGDOWN"),
        "init_qty": sum(l["qty"] for l in lots if l["kind"] == "INIT"),
        "init_amt": int(sum(l["qty"] * l["price"] for l in lots if l["kind"] == "INIT")),   # 최초 매수체결 금액(잔량 × 체결가)
        "lots": lots,
        "complete": complete,
    }

def rbcl_avgdown_amt(pchs_amt, lot):
    """물타기금액 = 현재 매입총금액(잔고 pchs_amt) - 최초 매수체결 금액(처음 매수 lot)"""
    return max(0, int(pchs_amt) - int(lot["init_amt"]))

def rbcl_plan(acct_no, code, name, bal_df, in_price=0, in_amt=0):
    """
    계좌별 물타기 정리 주문 계획
    in_price 0 → 평균단가 × RBCL_COST_RATE 호가 올림
    in_amt   0 → 물타기금액(현재 매입총금액 - 최초 매수체결 금액) / in_amt > 0 → 입력 매도금액
    매도수량 = 매도금액 ÷ 매도단가 (주 단위 내림)
    최종 수량 = min(요청 수량, 주문가능수량)
    반환: dict(ok, reason, hldg, avg, psbl, avgdown, price, qty)
    """
    row = None
    if bal_df is not None and not bal_df.empty:
        hit = bal_df[(bal_df['pdno'] == code) & (bal_df['hldg_qty'].astype(int) > 0)]
        if not hit.empty:
            row = hit.iloc[0]
    if row is None:
        return {"ok": False, "reason": "보유수량 없음"}
    hldg = int(row['hldg_qty'])
    psbl = int(row['ord_psbl_qty'])
    avg = float(row['pchs_avg_pric'])
    pchs_amt = int(float(row['pchs_amt'])) if 'pchs_amt' in row.index and str(row['pchs_amt']).strip() else int(avg * hldg)
    lot = rbcl_build_lots(acct_no, name)
    plan = {"hldg": hldg, "avg": avg, "psbl": psbl, "pchs_amt": pchs_amt, "avgdown": lot["avgdown_qty"],
            "init_qty": lot["init_qty"], "init_amt": lot["init_amt"], "avgdown_amt": rbcl_avgdown_amt(pchs_amt, lot),
            "lot_qty": lot["qty"], "lot_match": lot["qty"] == hldg}

    if in_price > 0:
        price = round_to_valid_price(in_price, get_tick_size(in_price))
    else:
        base = avg * RBCL_COST_RATE
        price = int(round_to_valid_price(base, get_tick_size(base), 'up'))
    plan["price"] = int(price)

    if in_amt > 0:
        sell_amt = in_amt
    else:
        if not plan["lot_match"]:
            return {**plan, "ok": False,
                    "reason": f"체결이력 불일치(이력 {lot['qty']:,}주 ≠ 잔고 {hldg:,}주) → 물타기금액 산정 불가"}
        sell_amt = plan["avgdown_amt"]
        if sell_amt <= 0:
            return {**plan, "ok": False, "reason": "물타기금액 없음"}
    plan["sell_amt"] = sell_amt
    want = int(sell_amt // plan["price"])
    if want <= 0:
        return {**plan, "ok": False, "reason": f"매도금액({sell_amt:,}원) < 매도단가({plan['price']:,}원)"}
    qty = min(want, psbl)
    plan.update({"want": want, "qty": qty})
    if qty <= 0:
        return {**plan, "ok": False, "reason": f"주문가능수량 없음(요청 {want:,}주)"}
    return {**plan, "ok": True, "reason": ""}

def show_sps_keyboard(query):
    """분할매도 보유종목 체크박스 키보드 표시 (✅/⬜ 토글)"""
    buttons = [
        [InlineKeyboardButton(f"{'✅' if code in g_sps_sel else '⬜'} {name} ({format(qty, ',d')}주)", callback_data=f"sps_t:{code}")]
        for code, name, qty in g_sps_list
    ]
    all_checked = len(g_sps_list) > 0 and len(g_sps_sel) == len(g_sps_list)
    buttons.append([InlineKeyboardButton(f"{'✅' if all_checked else '⬜'} 전체선택", callback_data="sps_all")])
    buttons.append([
        InlineKeyboardButton("다음 ▶", callback_data="sps_next"),
        InlineKeyboardButton("◀ 뒤로가기", callback_data="menu,잔고정리"),
    ])
    query.edit_message_text(
        text=f"[분할매도] 분할매도할 보유종목을 선택하세요 (선택 {len(g_sps_sel)}건):",
        reply_markup=InlineKeyboardMarkup(buttons)
    )

def show_account_selection_keyboard(query, menu_num, send_new=False, chat_id=None, bot=None):
    """계좌 다중 선택 인라인 키보드를 표시한다. ✅/⬜ 토글 방식."""
    current_acc = arguments[1] if len(arguments) > 1 else ""
    extra = [current_acc] if current_acc and current_acc not in SELECTABLE_ACCOUNTS else []
    all_accounts = extra + SELECTABLE_ACCOUNTS
    all_checked = len(g_selected_accounts) == len(all_accounts) and all(a in g_selected_accounts for a in all_accounts)
    invest_checked = len(g_selected_accounts) == len(INVEST_ACCOUNTS) and all(a in g_selected_accounts for a in INVEST_ACCOUNTS)
    trading_checked = len(g_selected_accounts) == len(TRADING_ACCOUNTS) and all(a in g_selected_accounts for a in TRADING_ACCOUNTS)
    buttons = [
        [InlineKeyboardButton(
            f"{'✅' if all_checked else '⬜'} 전체선택",
            callback_data=f"acc_{menu_num}_all"
        )],
        [
            InlineKeyboardButton(f"{'✅' if invest_checked else '⬜'} 투자선택", callback_data=f"acc_{menu_num}_invest"),
            InlineKeyboardButton(f"{'✅' if trading_checked else '⬜'} 매매선택", callback_data=f"acc_{menu_num}_trading"),
        ],
    ]
    row = []
    for acc in all_accounts:
        check = "✅" if acc in g_selected_accounts else "⬜"
        row.append(InlineKeyboardButton(f"{check} {acc}", callback_data=f"acc_{menu_num}_t_{acc}"))
        if len(row) == 2:
            buttons.append(row)
            row = []
    if row:
        buttons.append(row)
    buttons.append([
        InlineKeyboardButton("✔ 확인", callback_data=f"acc_{menu_num}_confirm"),
        InlineKeyboardButton("◀ 뒤로가기", callback_data=f"acc_{menu_num}_back"),
    ])
    if send_new and bot and chat_id:
        bot.send_message(chat_id=chat_id, text="처리할 계좌를 선택하세요 (복수 선택 가능):", reply_markup=InlineKeyboardMarkup(buttons))
    else:
        query.edit_message_text(text="처리할 계좌를 선택하세요 (복수 선택 가능):", reply_markup=InlineKeyboardMarkup(buttons))

def get_market_meta(code):
    """현재가 조회로 시장구분(market)/규모(size)/업종(industry)/시가총액(mktcap) 산출
    (simul_server.py 의 _get_market_meta 와 동일 기준). 실패 시 예외 발생."""
    ac_mm = account(arguments[1])
    out = inquire_price(ac_mm['access_token'], ac_mm['app_key'], ac_mm['app_secret'], code)
    market = out.get('rprs_mrkt_kor_name', '') or ''
    industry = out.get('bstp_kor_isnm', '') or ''
    try:
        mktcap = int(str(out.get('hts_avls', '0')).replace(',', ''))
    except Exception:
        mktcap = 0
    if   mktcap >= 10000: size = '대형주'
    elif mktcap >= 3000:  size = '중형주'
    else:                 size = '소형주'
    return {'market': market, 'size': size, 'industry': industry, 'mktcap': str(mktcap)}

def _do_interest_register(chat_id, context, pending):
    try:
        c_reg = get_conn()
        now = datetime.now()
        interest_day = now.strftime('%Y%m%d')
        interest_dtm = now.strftime('%H%M%S')
        # 시장구분/규모/업종/시가총액 — 조회 실패 시 NULL 로 저장하고 등록은 계속 진행
        try:
            meta = get_market_meta(pending['code'])
        except Exception as e_meta:
            print(f"[관심종목] {pending['code']} 시장정보 조회 오류: {e_meta}")
            meta = {'market': None, 'size': None, 'industry': None, 'mktcap': None}
        with c_reg.cursor() as cur_reg:
            cur_reg.execute("""
                UPDATE public."interestItem_interest_item"
                SET name             = %s,
                    through_price    = %s,
                    leave_price      = %s,
                    resist_price     = %s,
                    support_price    = %s,
                    trend_high_price = %s,
                    trend_low_price  = %s,
                    market           = %s,
                    size             = %s,
                    industry         = %s,
                    mktcap           = %s,
                    last_chg_date    = %s
                WHERE acct_no = %s AND code = %s AND proc_yn = 'Y'
            """, (pending['name'],
                  pending['through_price'], pending['leave_price'],
                  pending['d20_high'], pending['d20_low'],
                  pending['y1_high'], pending['y1_low'],
                  meta['market'], meta['size'], meta['industry'], meta['mktcap'],
                  now,
                  pending['acct_reg'], pending['code']))
            if cur_reg.rowcount == 0:
                cur_reg.execute("""
                    INSERT INTO public."interestItem_interest_item"
                        (acct_no, code, name, through_price, leave_price, resist_price, support_price,
                         trend_high_price, trend_low_price, market, size, industry, mktcap,
                         interest_day, interest_dtm, proc_yn, last_chg_date)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'Y', %s)
                """, (pending['acct_reg'], pending['code'], pending['name'],
                      pending['through_price'], pending['leave_price'],
                      pending['d20_high'], pending['d20_low'],
                      pending['y1_high'], pending['y1_low'],
                      meta['market'], meta['size'], meta['industry'], meta['mktcap'],
                      interest_day, interest_dtm, now))
        c_reg.commit()
        context.bot.send_message(
            chat_id=chat_id,
            text=(f"✅ [{pending['name']}(<code>{pending['code']}</code>)] 관심종목 등록 완료\n"
                  f"  1차저항가: {format(pending['through_price'], ',d')}원\n"
                  f"  1차지지가: {format(pending['leave_price'], ',d')}원\n"
                  f"  2차저항가(20일고가): {format(pending['d20_high'], ',d')}원\n"
                  f"  2차지지가(20일저가): {format(pending['d20_low'], ',d')}원\n"
                  f"  추세상한가(1년고가): {format(pending['y1_high'], ',d')}원\n"
                  f"  추세이탈가(1년저가): {format(pending['y1_low'], ',d')}원"),
            parse_mode='HTML'
        )
    except Exception as e:
        context.bot.send_message(chat_id=chat_id, text=f"[관심종목 등록] 오류: {str(e)}")

def callback_get(update, context) :
    data_selected = update.callback_query.data
    query = update.callback_query

    command = data_selected.split(",")[-1] if "," in data_selected else data_selected

    global menuNum
    global g_order_no
    global g_remain_qty
    global g_selected_accounts
    global g_holding_edit_field
    global g_interest_edit_field
    global g_trail_state_code, g_trail_state_name, g_trail_state_acct_no, g_trail_state_accounts, g_trail_state_table
    global g_fibo_code, g_fibo_name
    global g_corr_code, g_corr_company, g_corr_dvsn
    global g_cncl_code, g_cncl_company, g_cncl_dvsn
    global g_rsv_sell_code, g_rsv_sell_name
    global g_rsv_corr_code, g_rsv_corr_name, g_rsv_corr_dvsn
    global g_rsv_cncl_code, g_rsv_cncl_name, g_rsv_cncl_dvsn
    global g_hchg_code, g_hchg_name
    global g_mktm_level
    global g_trnxt_code, g_trnxt_trail_day

    print("command : ", command)
    if command.startswith("interest_confirm_"):
        # 현재값으로 등록
        chat_id = query.message.chat_id
        pending = _pending_register.pop(chat_id, None)
        try:
            query.answer()
        except Exception:
            pass
        if pending is None:
            context.bot.send_message(chat_id=chat_id, text="등록 정보가 만료됐습니다. 다시 시도해주세요.")
            return
        try:
            query.edit_message_reply_markup(reply_markup=None)
        except Exception:
            pass
        _do_interest_register(chat_id, context, pending)

    elif command.startswith("interest_manual_"):
        # 직접입력 요청
        chat_id = query.message.chat_id
        pending = _pending_register.get(chat_id)
        try:
            query.answer()
        except Exception:
            pass
        if pending is None:
            context.bot.send_message(chat_id=chat_id, text="등록 정보가 만료됐습니다. 다시 시도해주세요.")
            return
        pending['waiting_input'] = True
        try:
            query.edit_message_reply_markup(reply_markup=None)
        except Exception:
            pass
        context.bot.send_message(chat_id=chat_id, text="1차저항가(금일고가:0),1차지지가(금일저가:0)을 입력하세요")

    elif command.startswith("interest_trail_buy_"):
        # 돌파 신호 텔레그램 버튼 → 추적매수 미리보기(계좌선택 후 손절금액/매수금액 선택)
        tail = command[len("interest_trail_buy_"):]
        parts_tb = tail.split("_")
        if len(parts_tb) != 5:
            try: query.answer("파라미터 오류", show_alert=True)
            except Exception: pass
            return
        tb_code    = parts_tb[0]
        tb_price   = int(parts_tb[1])
        tb_loss    = int(parts_tb[2])
        tb_buy_amt = int(parts_tb[3])
        tb_item_loss = int(parts_tb[4])
        match_tb = stock_code[stock_code.code == tb_code]
        tb_company = match_tb.company.values[0].strip() if len(match_tb) > 0 else tb_code
        try: query.answer()
        except Exception: pass
        if tb_price <= tb_loss:
            context.bot.send_message(
                chat_id=query.message.chat_id,
                text=f"[{tb_company}] 매수가({format(tb_price,',d')})가 이탈가({format(tb_loss,',d')}) 이하 — 추적매수 불가"
            )
            return
        loss_buy_qty_tb = int(round(tb_item_loss / (tb_price - tb_loss)))
        loss_buy_amt_tb = tb_price * loss_buy_qty_tb
        amt_buy_qty_tb  = int(round(tb_buy_amt / tb_price)) if tb_price > 0 else 0
        amt_buy_amt_tb  = tb_price * amt_buy_qty_tb
        global g_trail71_code, g_trail71_company, g_trail71_buy_price, g_trail71_loss_price
        global g_trail71_item_loss_sum, g_trail71_buy_qty, g_trail71_buy_amt
        global g_trail71_year_day, g_trail71_hour_minute
        global g_trail71_loss_buy_qty, g_trail71_loss_buy_amt
        global g_trail71_amt_buy_qty, g_trail71_amt_buy_amt, _trail71_from_signal
        g_trail71_code          = tb_code
        g_trail71_company       = tb_company
        g_trail71_buy_price     = tb_price
        g_trail71_loss_price    = tb_loss
        g_trail71_item_loss_sum = tb_item_loss
        g_trail71_buy_qty       = 0
        g_trail71_buy_amt       = 0
        g_trail71_loss_buy_qty  = loss_buy_qty_tb
        g_trail71_loss_buy_amt  = loss_buy_amt_tb
        g_trail71_amt_buy_qty   = amt_buy_qty_tb
        g_trail71_amt_buy_amt   = amt_buy_amt_tb
        g_trail71_year_day      = datetime.now().strftime("%Y%m%d")
        g_trail71_hour_minute   = datetime.now().strftime('%H%M%S')
        _trail71_from_signal    = True
        g_selected_accounts.clear()
        show_account_selection_keyboard(query, "71")

    elif command == "취소":
        context.bot.edit_message_text(text="취소하였습니다.",
                                      chat_id=query.message.chat_id,
                                      message_id=query.message.message_id)
        return

    elif command.startswith("holding_") and not command.startswith("holding_edit_") and command != "holding_plan_toggle" and command != "holding_back":
        # 보유종목 종목 선택 → 기준계좌 잔고로 종목명 확인 후 계좌 선택 키보드 표시
        h_code = command[len("holding_"):]
        ac_h = account(arguments[1])
        try:
            c_h = stock_balance(ac_h['access_token'], ac_h['app_key'], ac_h['app_secret'], ac_h['acct_no'], "")
            matched = [(c_h['prdt_name'][i], int(c_h['hldg_qty'][i]), int(c_h['prpr'][i]))
                       for i, _ in enumerate(c_h.index) if c_h['pdno'][i] == h_code]
            h_name = matched[0][0] if matched else h_code
            h_price = matched[0][2] if matched else 0
            global g_holding_sell_code, g_holding_sell_name, g_holding_sell_price
            g_holding_sell_code = h_code
            g_holding_sell_name = h_name
            g_holding_sell_price = h_price
            g_selected_accounts.clear()
            show_account_selection_keyboard(query, "01", send_new=True, chat_id=query.message.chat_id, bot=context.bot)
        except Exception as e:
            query.edit_message_text(text=f"[보유종목 매도] 조회 오류: {str(e)}")

    elif command == "종목관리":
        sub_buttons = [
            InlineKeyboardButton("보유종목 조회", callback_data="menu,보유종목_조회"),
            InlineKeyboardButton("보유종목 수정", callback_data="menu,보유종목_수정"),
            InlineKeyboardButton("관심종목 조회", callback_data="menu,관심종목_조회"),
            InlineKeyboardButton("관심종목 변경", callback_data="menu,관심종목_변경"),
            InlineKeyboardButton("◀ 뒤로가기",     callback_data="menu,main_menu"),
        ]
        query.edit_message_text(
            text="종목관리 메뉴를 선택하세요:",
            reply_markup=InlineKeyboardMarkup(build_menu(sub_buttons, 2))
        )

    elif command == "보유종목_조회":

        ac = account(arguments[1])
        acct_no = ac['acct_no']
        access_token = ac['access_token']
        app_key = ac['app_key']
        app_secret = ac['app_secret']

        try:
            context.bot.edit_message_text(text="[보유종목 조회]",
                                            chat_id=query.message.chat_id,
                                            message_id=query.message.message_id)

            result_msgs = []
            # 계좌잔고 조회 (전체 요약)
            b = stock_balance(access_token, app_key, app_secret, acct_no, "all")

            # market_ratio 조회
            market_ratio = None
            try:
                with get_conn().cursor() as cur_mr:
                    cur_mr.execute(
                        'SELECT market_ratio FROM public."stockFundMng_stock_fund_mng" WHERE acct_no = %s',
                        (str(acct_no),)
                    )
                    row_mr = cur_mr.fetchone()
                    if row_mr:
                        market_ratio = float(row_mr[0])
            except Exception as mr_e:
                print(f"market_ratio 조회 오류: {mr_e}")

            # b에서 계좌 수준 값 추출 (가수도 정산금액, 전일증감은 계좌 전체 기준 유지)
            u_prvs_rcdl_excc_amt = 0
            u_asst_icdc_amt = 0
            for i, _ in enumerate(b.index):
                u_prvs_rcdl_excc_amt = int(b['prvs_rcdl_excc_amt'][i])
                u_asst_icdc_amt = int(b['asst_icdc_amt'][i])

            # 개별 종목 조회
            c = stock_balance(access_token, app_key, app_secret, acct_no, "")

            # stockBalance_stock_balance 신호가 조회 (code → 목표가/이탈가/최종목표가/최종이탈가/trading_plan)
            sb_map = {}
            try:
                with get_conn().cursor() as cur_sb:
                    cur_sb.execute(
                        """SELECT code, sign_resist_price, sign_support_price, end_target_price, end_loss_price, trading_plan
                           FROM public."stockBalance_stock_balance"
                           WHERE acct_no = %s AND proc_yn = 'Y'""",
                        (str(acct_no),)
                    )
                    for row in cur_sb.fetchall():
                        sb_map[row[0]] = (row[1], row[2], row[3], row[4], row[5])
            except Exception as sb_e:
                print(f"신호가 조회 오류: {sb_e}")

            # i 제외한 종목 평가금액 합산 (총평가금액, 잔고금액 기준)
            filtered_scts_evlu = sum(
                int(c['evlu_amt'][i])
                for i, _ in enumerate(c.index)
                if int(c['hldg_qty'][i]) > 0 and sb_map.get(c['pdno'][i], (None,)*5)[4] != 'i'
            )
            filtered_tot_evlu = u_prvs_rcdl_excc_amt + filtered_scts_evlu

            # 시장비율 / 현재비율 계산
            current_ratio = 100 - (u_prvs_rcdl_excc_amt / filtered_tot_evlu * 100) if filtered_tot_evlu > 0 else 0.0
            need_sell = False
            sell_pct = 0.0
            if market_ratio is not None and current_ratio > market_ratio and filtered_scts_evlu > 0:
                sell_pct = (current_ratio / 100 - market_ratio / 100) * filtered_tot_evlu / filtered_scts_evlu * 100
                need_sell = True

            # 요약 메시지 (i 제외 기준)
            mr_str = ""
            if market_ratio is not None:
                mr_str = f", 시장비율:{market_ratio:.0f}%, 현재비율:{current_ratio:.1f}%"
            result_msgs.append(
                f"* 총 평가금액:{format(filtered_tot_evlu, ',d')}원, 잔고금액:{format(filtered_scts_evlu, ',d')}원, "
                f"가정산금:{format(u_prvs_rcdl_excc_amt, ',d')}원, 전일증감:{format(u_asst_icdc_amt, ',d')}원{mr_str}"
            )

            # 개별 종목 메시지
            for i, _ in enumerate(c.index):
                code = c['pdno'][i]
                name = c['prdt_name'][i]
                purchase_price = c['pchs_avg_pric'][i]
                purchase_amount = int(c['hldg_qty'][i])
                purchase_sum = int(c['pchs_amt'][i])
                current_price = int(c['prpr'][i])
                eval_sum = int(c['evlu_amt'][i])
                earnings_rate = c['evlu_pfls_rt'][i]
                valuation_sum = int(c['evlu_pfls_amt'][i])
                ord_psbl_qty = int(c['ord_psbl_qty'][i])

                sb = sb_map.get(code, (None, None, None, None, None))
                signal_str = ""
                if sb[0]: signal_str += f", 목표가:{format(int(sb[0]), ',d')}원"
                if sb[1]: signal_str += f", 이탈가:{format(int(sb[1]), ',d')}원"
                if sb[2]: signal_str += f", 최종목표가:{format(int(sb[2]), ',d')}원"
                if sb[3]: signal_str += f", 최종이탈가:{format(int(sb[3]), ',d')}원"
                if sb[4] == 'i':
                    name = f"(투자) {name}"
                elif sb[4] == 'h':
                    name = f"(홀딩) {name}"
                elif sb[4] == 'e':
                    name = f"(정리) {name}"

                sell_qty_str = ""
                if need_sell and sb_map.get(code, (None,)*5)[4] != 'i':
                    sell_qty = min(round(purchase_amount * sell_pct / 100), ord_psbl_qty)
                    if sell_qty > 0:
                        sell_qty_str = f"(매도:{format(sell_qty, ',d')}주)"
                msg = (f"* {name}[<code>{code}</code>] 단가:{format(float(purchase_price), ',.2f')}원, "
                       f"보유량:{format(purchase_amount, ',d')}주{sell_qty_str}, 보유금액:{format(purchase_sum, ',d')}원, "
                       f"현재가:{format(current_price, ',d')}원, 평가금액:{format(eval_sum, ',d')}원, "
                       f"수익률:{str(earnings_rate)}%, 손수익금액:{format(valuation_sum, ',d')}원{signal_str}")
                result_msgs.append(msg)

            if result_msgs:
                # 메시지를 10개씩 묶어서 보냅니다 (원하는 개수로 조정 가능)
                chunk_size = 10
                chunks = [result_msgs[i:i + chunk_size] for i in range(0, len(result_msgs), chunk_size)]

                for idx, chunk in enumerate(chunks):
                    final_message = "\n\n".join(chunk) # 가독성을 위해 두 줄 바꿈 사용

                    if idx == 0:
                        # 첫 번째 묶음은 기존 메뉴 메시지를 수정해서 출력
                        context.bot.edit_message_text(
                            text=final_message,
                            parse_mode='HTML',
                            chat_id=query.message.chat_id,
                            message_id=query.message.message_id
                        )
                    else:
                        # 두 번째 묶음부터는 새로운 메시지로 전송
                        context.bot.send_message(
                            text=final_message,
                            parse_mode='HTML',
                            chat_id=query.message.chat_id
                        )

                # 보유종목 매도 선택 버튼 (종목별 1개씩)
                if len(c.index) > 0:
                    hold_buttons = []
                    for i, name in enumerate(c.index):
                        h_code = c['pdno'][i]
                        h_name = c['prdt_name'][i]
                        h_qty = int(c['hldg_qty'][i])
                        if h_qty > 0:
                            sb = sb_map.get(h_code, (None, None, None, None, None))
                            is_invest = sb[4] == 'i'
                            btn_label = f"{h_name}"
                            if need_sell and not is_invest:
                                btn_label += f" [{sell_pct:.0f}%]"
                            hold_buttons.append(
                                InlineKeyboardButton(btn_label, callback_data=f"menu,holding_{h_code}")
                            )
                    if hold_buttons:
                        hold_buttons.append(InlineKeyboardButton("◀ 뒤로가기", callback_data="menu,종목관리"))
                        # 한 행에 2개씩
                        rows = [hold_buttons[i:i+2] for i in range(0, len(hold_buttons), 2)]
                        context.bot.send_message(
                            text="매도할 종목을 선택하세요:",
                            chat_id=query.message.chat_id,
                            reply_markup=InlineKeyboardMarkup(rows)
                        )
            else:
                context.bot.edit_message_text(
                    text="보유종목 조회 대상이 존재하지 않습니다.",
                    chat_id=query.message.chat_id,
                    message_id=query.message.message_id
                )

        except Exception as e:
            print('보유종목 조회 오류.', e)
            context.bot.edit_message_text(text="[보유종목 조회] 오류 : "+str(e),
                                            chat_id=query.message.chat_id,
                                            message_id=query.message.message_id)

    elif command in ("보유종목_수정", "holding_back"):
        initMenuNum()
        g_holding_edit_field = ""
        _show_holding_edit_keyboard(query)

    elif command == "관심종목_조회":
        try:
            query.edit_message_text(text="[관심종목 조회] 조회 중...")
            ac_interest = account(arguments[1])

            with get_conn().cursor() as cur_ii:
                cur_ii.execute("""
                    SELECT name, code, MAX(through_price), MAX(leave_price), MAX(resist_price), MAX(support_price), MAX(trend_high_price), MAX(trend_low_price)
                    FROM public."interestItem_interest_item"
                    WHERE acct_no = %s AND proc_yn = 'Y' AND interest_day >= prev_business_day_char(CURRENT_DATE) AND length(code) > 4
                    GROUP BY name, code
                    ORDER BY name
                """, (ac_interest['acct_no'],))
                rows = cur_ii.fetchall()
            if not rows:
                query.edit_message_text(text="[관심종목 조회] 조회된 종목이 없습니다.")
            else:
                result_msgs = []
                for row in rows:
                    ii_name, ii_code, through_price, leave_price, resist_price, support_price, trend_high_price, trend_low_price = row
                    parts = []
                    if through_price:   parts.append(f"1차저항가:{format(int(through_price), ',d')}원")
                    if leave_price:     parts.append(f"1차지지가:{format(int(leave_price), ',d')}원")
                    if resist_price:    parts.append(f"2차저항가:{format(int(resist_price), ',d')}원")
                    if support_price:   parts.append(f"2차지지가:{format(int(support_price), ',d')}원")
                    if trend_high_price: parts.append(f"추세상한가:{format(int(trend_high_price), ',d')}원")
                    if trend_low_price:  parts.append(f"추세이탈가:{format(int(trend_low_price), ',d')}원")
                    price_str = ", ".join(parts)
                    msg = f"* {ii_name}[<code>{ii_code}</code>]" + (f"\n  {price_str}" if price_str else "")
                    result_msgs.append(msg)
                chunk_size = 10
                chunks = [result_msgs[i:i + chunk_size] for i in range(0, len(result_msgs), chunk_size)]
                for idx, chunk in enumerate(chunks):
                    text = "\n\n".join(chunk)
                    if idx == 0:
                        context.bot.edit_message_text(
                            text=text, parse_mode='HTML',
                            chat_id=query.message.chat_id,
                            message_id=query.message.message_id
                        )
                    else:
                        context.bot.send_message(
                            text=text, parse_mode='HTML',
                            chat_id=query.message.chat_id
                        )

                # 관심종목 삭제 선택 버튼
                del_buttons = [
                    InlineKeyboardButton(f"{r[0]}({r[1]})", callback_data=f"interest_del_{r[1]}")
                    for r in rows
                ]
                del_buttons.append(InlineKeyboardButton("◀ 뒤로가기", callback_data="menu,종목관리"))
                del_rows = [del_buttons[i:i+2] for i in range(0, len(del_buttons), 2)]
                context.bot.send_message(
                    text="삭제할 관심 종목을 선택하세요:",
                    chat_id=query.message.chat_id,
                    reply_markup=InlineKeyboardMarkup(del_rows)
                )
        except Exception as e:
            query.edit_message_text(text=f"[관심종목 조회] 오류: {str(e)}")

    elif command.startswith("interest_del_"):
        del_code = command[len("interest_del_"):]
        try:
            # 클릭된 버튼만 제거, 나머지 유지
            current_markup = query.message.reply_markup
            remaining = [
                btn
                for row in current_markup.inline_keyboard
                for btn in row
                if btn.callback_data != command
            ]
            # 취소 버튼만 남은 경우도 메시지 삭제
            remaining_no_cancel = [b for b in remaining if b.callback_data != "취소"]
            if remaining_no_cancel:
                context.bot.edit_message_reply_markup(
                    chat_id=query.message.chat_id,
                    message_id=query.message.message_id,
                    reply_markup=InlineKeyboardMarkup(
                        [remaining[i:i+2] for i in range(0, len(remaining), 2)]
                    )
                )
            else:
                context.bot.delete_message(
                    chat_id=query.message.chat_id,
                    message_id=query.message.message_id
                )

            ac_interest = account(arguments[1])
            with get_conn().cursor() as cur_del:
                cur_del.execute(
                    """SELECT name FROM public."interestItem_interest_item"
                       WHERE acct_no = %s AND code = %s AND proc_yn = 'Y'""",
                    (ac_interest['acct_no'], del_code,)
                )
                row_del = cur_del.fetchone()
            del_name = row_del[0] if row_del else del_code

            with get_conn().cursor() as cur_upd:
                cur_upd.execute(
                    """UPDATE public."interestItem_interest_item"
                       SET proc_yn = 'N'
                       WHERE acct_no = %s AND code = %s AND proc_yn = 'Y'""",
                    (ac_interest['acct_no'], del_code,)
                )
            get_conn().commit()
            context.bot.send_message(
                chat_id=query.message.chat_id,
                text=f"[{del_name}({del_code})] 관심종목에서 삭제되었습니다."
            )
        except Exception as e:
            context.bot.send_message(
                chat_id=query.message.chat_id,
                text=f"[관심종목 삭제] 오류: {str(e)}"
            )

    elif command in ("관심종목_변경", "interest_edit_back"):
        initMenuNum()
        g_interest_edit_field = ""
        _show_interest_edit_keyboard(query)

    elif command.startswith("interest_edit_") and not command.startswith("interest_edit_field_"):
        ii_code = command[len("interest_edit_"):]
        try:
            with get_conn().cursor() as cur_ie:
                cur_ie.execute("""
                    SELECT MAX(name), MAX(through_price), MAX(leave_price), MAX(resist_price), MAX(support_price), MAX(trend_high_price), MAX(trend_low_price)
                    FROM public."interestItem_interest_item"
                    WHERE code = %s AND proc_yn = 'Y' AND length(code) > 4
                """, (ii_code,)
                )
                row_ie = cur_ie.fetchone()
            if row_ie:
                ii_name, ii_through, ii_leave, ii_resist, ii_support, ii_trend_high, ii_trend_low = row_ie
            else:
                ii_name = ii_code
                ii_through = ii_leave = ii_resist = ii_support = ii_trend_high = ii_trend_low = None
            global g_interest_edit_code, g_interest_edit_name
            g_interest_edit_code = ii_code
            g_interest_edit_name = ii_name
            def _ifmt(v):
                return format(int(v), ',d') if v is not None else '-'
            field_btns = [
                InlineKeyboardButton(f"1차저항가({_ifmt(ii_through)})",   callback_data="menu,interest_edit_field_1차저항가"),
                InlineKeyboardButton(f"1차지지가({_ifmt(ii_leave)})",     callback_data="menu,interest_edit_field_1차지지가"),
                InlineKeyboardButton(f"2차저항가({_ifmt(ii_resist)})",    callback_data="menu,interest_edit_field_2차저항가"),
                InlineKeyboardButton(f"2차지지가({_ifmt(ii_support)})",   callback_data="menu,interest_edit_field_2차지지가"),
                InlineKeyboardButton(f"추세상한가({_ifmt(ii_trend_high)})", callback_data="menu,interest_edit_field_추세상한가"),
                InlineKeyboardButton(f"추세이탈가({_ifmt(ii_trend_low)})", callback_data="menu,interest_edit_field_추세이탈가"),
                InlineKeyboardButton("관심제외",                           callback_data="menu,interest_edit_field_관심제외"),
                InlineKeyboardButton("뒤로가기",                           callback_data="menu,interest_edit_back"),
            ]
            rows_f = [field_btns[i:i+2] for i in range(0, len(field_btns), 2)]
            query.edit_message_text(
                text=f"[{ii_name}({ii_code})] 수정할 항목을 선택하세요:",
                reply_markup=InlineKeyboardMarkup(rows_f)
            )
        except Exception as e:
            query.edit_message_text(text=f"[관심종목 수정] 오류: {str(e)}")

    elif command.startswith("interest_edit_field_"):
        g_interest_edit_field = command[len("interest_edit_field_"):]
        if g_interest_edit_field == "관심제외":
            try:
                ac_interest = account(arguments[1])

                with get_conn().cursor() as cur_exc:
                    cur_exc.execute(
                        """UPDATE public."interestItem_interest_item"
                           SET proc_yn = 'N'
                           WHERE acct_no = %s AND code = %s AND proc_yn = 'Y'""",
                        (ac_interest['acct_no'], g_interest_edit_code,)
                    )
                get_conn().commit()
                query.edit_message_text(
                    text=f"[{g_interest_edit_name}({g_interest_edit_code})] 관심종목에서 제외되었습니다."
                )
            except Exception as e_exc:
                query.edit_message_text(
                    text=f"[관심제외] 오류: {str(e_exc)}"
                )
        else:
            menuNum = '04'
            try:
                current_markup = query.message.reply_markup
                remaining = [
                    btn
                    for row in current_markup.inline_keyboard
                    for btn in row
                    if btn.callback_data != data_selected
                ]
                if remaining:
                    context.bot.edit_message_reply_markup(
                        chat_id=query.message.chat_id,
                        message_id=query.message.message_id,
                        reply_markup=InlineKeyboardMarkup([remaining[i:i+2] for i in range(0, len(remaining), 2)])
                    )
                else:
                    context.bot.delete_message(
                        chat_id=query.message.chat_id,
                        message_id=query.message.message_id
                    )
            except Exception:
                pass
            context.bot.send_message(
                chat_id=query.message.chat_id,
                text=f"[{g_interest_edit_name}({g_interest_edit_code})] {g_interest_edit_field} 값을 입력하세요. (숫자만 입력)"
            )

    elif command == "interest_new":
        menuNum = '05'
        query.edit_message_text(
            text="신규 관심종목 종목코드(종목명)을 입력하세요."
        )

    elif command.startswith("holding_edit_") and not command.startswith("holding_edit_field_"):
        h_code = command[len("holding_edit_"):]
        ac_h = account(arguments[1])
        try:
            c = stock_balance(ac_h['access_token'], ac_h['app_key'], ac_h['app_secret'], ac_h['acct_no'], "")
            matched = [(c['prdt_name'][i],) for i, _ in enumerate(c.index) if c['pdno'][i] == h_code]
            h_name = matched[0][0] if matched else h_code
            global g_holding_edit_code, g_holding_edit_name
            g_holding_edit_code = h_code
            g_holding_edit_name = h_name
            h_tp = None
            h_target = h_loss = h_end_target = h_end_loss = None
            try:
                with get_conn().cursor() as cur_tp:
                    cur_tp.execute(
                        'SELECT trading_plan, sign_resist_price, sign_support_price, end_target_price, end_loss_price '
                        'FROM public."stockBalance_stock_balance" WHERE acct_no = %s AND code = %s AND proc_yn = \'Y\'',
                        (ac_h['acct_no'], h_code)
                    )
                    tp_row = cur_tp.fetchone()
                    if tp_row:
                        h_tp, h_target, h_loss, h_end_target, h_end_loss = tp_row
            except Exception:
                pass
            def _hfmt(v):
                return format(int(v), ',d') if v is not None else '-'
            plan_btn_text = f"매매계획({PLAN_LABELS.get(h_tp, '일반')}) ▼"
            field_buttons = [
                InlineKeyboardButton(f"목표가({_hfmt(h_target)})",      callback_data=f"menu,holding_edit_field_목표가"),
                InlineKeyboardButton(f"이탈가({_hfmt(h_loss)})",        callback_data=f"menu,holding_edit_field_이탈가"),
                InlineKeyboardButton(f"최종목표가({_hfmt(h_end_target)})", callback_data=f"menu,holding_edit_field_최종목표가"),
                InlineKeyboardButton(f"최종이탈가({_hfmt(h_end_loss)})", callback_data=f"menu,holding_edit_field_최종이탈가"),
                InlineKeyboardButton(plan_btn_text,                      callback_data="menu,holding_plan_toggle"),
                InlineKeyboardButton("뒤로가기",                         callback_data="menu,holding_back"),
            ]
            rows = [field_buttons[i:i+2] for i in range(0, len(field_buttons), 2)]
            query.edit_message_text(
                text=f"[{h_name}({h_code})] 수정할 항목을 선택하세요:",
                reply_markup=InlineKeyboardMarkup(rows)
            )
        except Exception as e:
            query.edit_message_text(text=f"[보유종목 수정] 오류: {str(e)}")

    elif command.startswith("holding_edit_field_"):
        field = command[len("holding_edit_field_"):]
        g_holding_edit_field = field
        menuNum = '02'
        try:
            current_markup = query.message.reply_markup
            remaining = [
                btn
                for row in current_markup.inline_keyboard
                for btn in row
                if btn.callback_data != data_selected
            ]
            if remaining:
                context.bot.edit_message_reply_markup(
                    chat_id=query.message.chat_id,
                    message_id=query.message.message_id,
                    reply_markup=InlineKeyboardMarkup([remaining[i:i+2] for i in range(0, len(remaining), 2)])
                )
            else:
                context.bot.delete_message(
                    chat_id=query.message.chat_id,
                    message_id=query.message.message_id
                )
        except Exception:
            pass
        context.bot.send_message(
            chat_id=query.message.chat_id,
            text=f"[{g_holding_edit_name}({g_holding_edit_code})] {field} 값을 입력하세요. (숫자만 입력)"
        )

    elif command == "holding_plan_toggle":
        # 매매계획 선택 목록(콤보박스 형태) 표시 — 현재값은 ✔ 표시
        try:
            with get_conn().cursor() as cur_tp:
                cur_tp.execute(
                    "SELECT trading_plan FROM public.\"stockBalance_stock_balance\" WHERE code = %s AND proc_yn = 'Y'",
                    (g_holding_edit_code,)
                )
                tp_row = cur_tp.fetchone()
                cur_tp_val = tp_row[0] if tp_row else None
            opt_codes = [("g", None), ("h", 'h'), ("i", 'i'), ("e", 'e')]
            opt_btns = [
                InlineKeyboardButton(
                    f"{'✔ ' if val == cur_tp_val else ''}{PLAN_LABELS[val]}",
                    callback_data=f"menu,plan_set_{key}"
                )
                for key, val in opt_codes
            ]
            rows_tp = [opt_btns[i:i+2] for i in range(0, len(opt_btns), 2)]
            rows_tp.append([InlineKeyboardButton("뒤로가기", callback_data=f"menu,holding_edit_{g_holding_edit_code}")])
            query.edit_message_text(
                text=f"[{g_holding_edit_name}({g_holding_edit_code})] 매매계획을 선택하세요 (현재: {PLAN_LABELS.get(cur_tp_val, '일반')}):",
                reply_markup=InlineKeyboardMarkup(rows_tp)
            )
        except Exception as e:
            query.edit_message_text(text=f"[매매계획 변경] 오류: {str(e)}")

    elif command.startswith("plan_set_"):
        new_tp = {"g": None, "h": 'h', "i": 'i', "e": 'e'}.get(command[len("plan_set_"):], 'x')
        if new_tp == 'x':
            return
        try:
            with get_conn().cursor() as cur_upd:
                cur_upd.execute(
                    "UPDATE public.\"stockBalance_stock_balance\" SET trading_plan = %s WHERE code = %s AND proc_yn = 'Y'",
                    (new_tp, g_holding_edit_code)
                )
                updated = cur_upd.rowcount
            get_conn().commit()
            query.edit_message_text(
                text=f"[{g_holding_edit_name}(<code>{g_holding_edit_code}</code>)] 매매계획 → {PLAN_LABELS[new_tp]} ({updated}건 업데이트)",
                parse_mode='HTML'
            )
        except Exception as e:
            query.edit_message_text(text=f"[매매계획 변경] 오류: {str(e)}")

    elif command == "트레이딩_전체":
        g_selected_accounts.clear()
        show_account_selection_keyboard(query, "TRALL")

    elif command == "트레이딩_시장":
        g_selected_accounts.clear()
        show_account_selection_keyboard(query, "TRMAR")

    elif command == "tm_back":
        # 트레이딩 시장 종목 선택 → 다중계좌 선택으로 복귀 (선택된 계좌 유지)
        show_account_selection_keyboard(query, "TRMAR")

    elif command.startswith("tm_sell:"):
        # 트레이딩 시장 — 종목 버튼 선택 시 현재가 기준 매도수량으로 즉시 매도
        parts = command.split(":")
        tm_nick = parts[1]
        tm_sell_code = parts[2]
        tm_sell_qty = int(parts[3])
        match_tms = stock_code[stock_code.code == tm_sell_code]
        tms_name = match_tms.company.values[0].strip() if len(match_tms) > 0 else tm_sell_code
        try:
            ac_tms = account(tm_nick)
        except Exception as e:
            context.bot.send_message(chat_id=query.message.chat_id, text=f"-{tm_nick}- 계좌조회 오류: {str(e)}")
            return
        query.edit_message_text(text=f"-{tm_nick}-[{tms_name}({tm_sell_code})] {format(tm_sell_qty, ',d')}주 매도 처리 중...")

        def process_tm_sell():
            try:
                # 매도 주문 전 기존 미체결 매도주문이 있으면 먼저 전량 취소
                if order_cancel_proc(ac_tms['access_token'], ac_tms['app_key'], ac_tms['app_secret'],
                                     str(ac_tms['acct_no']), tm_sell_code, '01') != 'success':
                    context.bot.send_message(chat_id=query.message.chat_id,
                        text=f"-{tm_nick}-[{tms_name}({tm_sell_code})] 기존 매도주문 취소 실패 → 중단")
                    return
                time.sleep(0.5)  # 취소분이 주문가능수량에 반영되도록 대기

                # 실제 매도 직전 보유/주문가능수량 재확인 (버튼 생성 시점 값은 최신이 아닐 수 있음)
                e_tms = stock_balance(ac_tms['access_token'], ac_tms['app_key'], ac_tms['app_secret'],
                                      str(ac_tms['acct_no']), "")
                tms_psbl_qty = 0
                for j, _ in enumerate(e_tms.index):
                    if e_tms['pdno'][j] == tm_sell_code:
                        tms_psbl_qty = int(e_tms['ord_psbl_qty'][j])
                        break
                if tms_psbl_qty <= 0:
                    context.bot.send_message(chat_id=query.message.chat_id,
                        text=f"-{tm_nick}-[{tms_name}({tm_sell_code})] 매도가능수량 없음")
                    return
                tms_sell_qty = min(tm_sell_qty, tms_psbl_qty)

                ap_tms = inquire_price(ac_tms['access_token'], ac_tms['app_key'], ac_tms['app_secret'], tm_sell_code)
                tms_price = int(ap_tms['stck_prpr'])
                tms_price = round_to_valid_price(tms_price, get_tick_size(tms_price))
                c_ord_tms = order_cash(False, ac_tms['access_token'], ac_tms['app_key'], ac_tms['app_secret'],
                                       str(ac_tms['acct_no']), tm_sell_code, "00", str(tms_sell_qty), str(tms_price))
                if c_ord_tms is not None and c_ord_tms['ODNO'] != "":
                    context.bot.send_message(
                        chat_id=query.message.chat_id,
                        text=(f"-{tm_nick}-[트레이딩 시장][{tms_name}(<code>{tm_sell_code}</code>)] "
                              f"현재가매도 주문 완료 | 가격: {format(tms_price, ',d')}원 | "
                              f"수량: {format(tms_sell_qty, ',d')}주 | 주문번호: <code>{str(int(c_ord_tms['ODNO']))}</code>"),
                        parse_mode='HTML'
                    )
                    time.sleep(0.5)
                    order_info = fetch_order_complete_info(ac_tms['access_token'], ac_tms['app_key'], ac_tms['app_secret'],
                                                            str(ac_tms['acct_no']), tm_sell_code, c_ord_tms['ODNO'])
                    if order_info is not None:
                        updated, new_tp = update_trading_trail_after_sell(
                            ac_tms['acct_no'], tm_sell_code, tms_sell_qty, tms_psbl_qty, order_info
                        )
                        if updated > 0:
                            tp_label = "전량매도" if new_tp == '4' else "부분매도"
                            context.bot.send_message(chat_id=query.message.chat_id,
                                text=f"-{tm_nick}-[{tms_name}] 매매추적정보 {tp_label} 갱신 {updated}건")
                else:
                    context.bot.send_message(chat_id=query.message.chat_id,
                        text=f"-{tm_nick}-[{tms_name}({tm_sell_code})] 매도 주문 실패")
            except Exception as e:
                context.bot.send_message(chat_id=query.message.chat_id,
                    text=f"-{tm_nick}-[{tms_name}({tm_sell_code})] 매도 오류: {str(e)}")

        threading.Thread(target=process_tm_sell).start()

    elif command == "보유종목_교체":
        # 보유종목 교체 — 기준계좌 잔고로 보유종목 선택 버튼 먼저 표시 (계좌선택은 이후 단계)
        ac_hc0 = account(arguments[1])
        try:
            c_hc0 = stock_balance(ac_hc0['access_token'], ac_hc0['app_key'], ac_hc0['app_secret'], ac_hc0['acct_no'], "")
        except Exception as e:
            query.edit_message_text(text=f"[보유종목 교체] 잔고 조회 오류: {str(e)}")
            return
        hc0_buttons = []
        for j, _ in enumerate(c_hc0.index):
            hc0_qty = int(c_hc0['hldg_qty'][j])
            if hc0_qty <= 0:
                continue
            hc0_code = c_hc0['pdno'][j]
            hc0_name = c_hc0['prdt_name'][j]
            hc0_avg  = float(c_hc0['pchs_avg_pric'][j])
            hc0_amt  = int(c_hc0['pchs_amt'][j])
            hc0_buttons.append(
                InlineKeyboardButton(
                    f"{hc0_name} (단가:{format(hc0_avg, ',.0f')} / 수량:{format(hc0_qty, ',d')} / 금액:{format(hc0_amt, ',d')})",
                    callback_data=f"hchg_pick:{hc0_code}"
                )
            )
        if not hc0_buttons:
            query.edit_message_text(text="[보유종목 교체] 보유종목이 없습니다.")
            return
        query.edit_message_text(
            text="[보유종목 교체] 변경할 보유종목을 선택하세요:",
            reply_markup=InlineKeyboardMarkup(build_menu(
                hc0_buttons, 1,
                footer_buttons=[InlineKeyboardButton("◀ 뒤로가기", callback_data="menu,잔고정리")]))
        )

    elif command.startswith("hchg_pick:"):
        # 보유종목 교체 — 보유종목 선택 → 다중계좌 선택 키보드 표시
        hc_code = command.split(":", 1)[1]
        match_hc = stock_code[stock_code.code == hc_code]
        hc_name = match_hc.company.values[0].strip() if len(match_hc) > 0 else hc_code
        g_hchg_code = hc_code
        g_hchg_name = hc_name
        g_selected_accounts.clear()
        show_account_selection_keyboard(query, "HCHG")

    elif command.startswith("downtrend_sell:"):
        # kis_trading_trail_vol_state.py 에서 전송한 하락추세 이탈 매도 대상 매도가 입력 처리
        parts = command.split(":")
        p_name  = parts[1]
        p_code  = parts[2]
        p_qty   = int(parts[3])
        global g_trail_sell_code, g_trail_sell_name, g_trail_sell_qty
        g_trail_sell_code = p_code
        g_trail_sell_name = p_name
        g_trail_sell_qty = p_qty
        menuNum = '07'
        query.edit_message_text(
            text=f"[{p_name}({p_code})] {format(p_qty, ',d')}주 전량매도\n매도가를 입력하세요. (현재가:0)"
        )

    elif command.startswith("signal_sell_"):
        # kis_holding_item_total.py 에서 전송한 전량매도 대상 매도가 입력 처리
        parts = command.split("_")
        sig_name = parts[2]
        sig_code = parts[3]
        sig_qty  = int(parts[4])
        # sig_name_match = stock_code[stock_code.code == sig_code]
        # sig_name = sig_name_match.company.values[0].strip() if len(sig_name_match) > 0 else sig_code
        global g_signal_sell_code, g_signal_sell_name, g_signal_sell_qty
        g_signal_sell_code = sig_code
        g_signal_sell_name = sig_name
        g_signal_sell_qty  = sig_qty
        menuNum = '03'
        query.edit_message_text(
            text=f"[{sig_name}({sig_code})] {format(sig_qty, ',d')}주 전량매도\n매도가를 입력하세요. (현재가:0)"
        )

    elif command == "전체주문":
        back_markup = InlineKeyboardMarkup([[InlineKeyboardButton("◀ 뒤로가기", callback_data="menu,주문취소" if "주문취소" in data_selected else "menu,주문정정")]])

        ac = account(arguments[1])
        acct_no = ac['acct_no']
        access_token = ac['access_token']
        app_key = ac['app_key']
        app_secret = ac['app_secret']

        try:
            context.bot.edit_message_text(text="[일별주문체결 조회]",
                                            chat_id=query.message.chat_id,
                                            message_id=query.message.message_id)

            # 일별주문체결 조회
            output1 = daily_order_complete(access_token, app_key, app_secret, acct_no, '', '', '00')

            if len(output1) > 0:
                tdf = pd.DataFrame(output1)
                d = tdf[['odno', 'prdt_name', 'ord_dt', 'ord_tmd', 'orgn_odno', 'sll_buy_dvsn_cd', 'sll_buy_dvsn_cd_name', 'pdno', 'ord_qty', 'ord_unpr', 'avg_prvs', 'cncl_yn', 'tot_ccld_amt', 'tot_ccld_qty', 'rmn_qty', 'cncl_cfrm_qty', 'excg_id_dvsn_cd']]
                result_msgs = []

                for i, name in enumerate(d.index):
                    d_order_no = int(d['odno'][i])
                    d_order_type = d['sll_buy_dvsn_cd_name'][i]
                    d_order_dt = d['ord_dt'][i]
                    d_order_tmd = d['ord_tmd'][i]
                    d_name = d['prdt_name'][i]
                    d_order_price = d['avg_prvs'][i] if int(d['avg_prvs'][i]) > 0 else d['ord_unpr'][i]
                    d_order_amount = d['ord_qty'][i]
                    d_total_complete_qty = d['tot_ccld_qty'][i]
                    d_remain_qty = d['rmn_qty'][i]
                    d_total_complete_amt = d['tot_ccld_amt'][i]
                    d_excg_dvsn = d['excg_id_dvsn_cd'][i]

                    msg = f"* [{d_excg_dvsn} {d_name} - {d_order_tmd[:2]}:{d_order_tmd[2:4]}:{d_order_tmd[4:]}] 주문번호:<code>{str(d_order_no)}</code>, {d_order_type}가:{format(int(d_order_price), ',d')}원, {d_order_type}량:{format(int(d_order_amount), ',d')}주, 체결량:{format(int(d_total_complete_qty), ',d')}주, 잔량:{format(int(d_remain_qty), ',d')}주, 체결금:{format(int(d_total_complete_amt), ',d')}원"
                    result_msgs.append(msg)

                if result_msgs:
                    # 메시지를 10개씩 묶어서 보냅니다 (원하는 개수로 조정 가능)
                    chunk_size = 10
                    chunks = [result_msgs[i:i + chunk_size] for i in range(0, len(result_msgs), chunk_size)]

                    for idx, chunk in enumerate(chunks):
                        final_message = "\n\n".join(chunk) # 가독성을 위해 두 줄 바꿈 사용
                        
                        if idx == 0:
                            # 첫 번째 묶음은 기존 메뉴 메시지를 수정해서 출력
                            context.bot.edit_message_text(
                                text=final_message,
                                parse_mode='HTML',
                                chat_id=query.message.chat_id,
                                message_id=query.message.message_id,
                                reply_markup=back_markup if idx == len(chunks) - 1 else None
                            )
                        else:
                            # 두 번째 묶음부터는 새로운 메시지로 전송
                            context.bot.send_message(
                                text=final_message,
                                parse_mode='HTML',
                                chat_id=query.message.chat_id,
                                reply_markup=back_markup if idx == len(chunks) - 1 else None
                            )
                else:
                    context.bot.edit_message_text(
                        text="일별주문체결 조회 대상이 존재하지 않습니다.",
                        chat_id=query.message.chat_id,
                        message_id=query.message.message_id,
                        reply_markup=back_markup
                    )                                

            else:
                context.bot.send_message(text="일별주문체결 조회 미존재 : " + g_company,
                                            chat_id=query.message.chat_id, reply_markup=back_markup)

        except Exception as e:
            print('일별주문체결 조회 오류.', e)
            context.bot.edit_message_text(text="[일별주문체결 조회] 오류 : "+str(e),
                                            chat_id=query.message.chat_id,
                                            message_id=query.message.message_id,
                                            reply_markup=back_markup)
    
    elif command == "매수주문":
        g_selected_accounts.clear()
        show_account_selection_keyboard(query, "21")

    elif command in ("손절금액", "매수금액", "단기시장") and "buy21" in data_selected:
        # 매수주문 미리보기 → 실제 주문 처리
        if command == "손절금액":
            g_buy21_buy_qty = g_buy21_loss_buy_qty
        elif command == "단기시장":
            g_buy21_buy_qty = g_buy21_short_buy_qty
        else:
            g_buy21_buy_qty = g_buy21_amt_buy_qty

        cb_user_id = query.message.chat_id
        cb_bot = context.bot
        cb_code = g_buy21_code
        cb_company = g_buy21_company
        cb_buy_price = g_buy21_buy_price
        cb_buy_qty = g_buy21_buy_qty
        cb_buy_market = g_buy21_market
        target_nicks = g_selected_accounts[:] if g_selected_accounts else [None]
        ac_default = account(arguments[1])

        def process_buy21(nick, t_acct_no, t_access_token, t_app_key, t_app_secret):
            try:
                t_buy_price = cb_buy_price
                t_buy_qty = cb_buy_qty

                buy_expect_sum = t_buy_price * t_buy_qty
                b = inquire_psbl_order(t_access_token, t_app_key, t_app_secret, t_acct_no)

                if int(b) > int(buy_expect_sum):
                    try:
                        ord_dvsn_b21, ord_unpr_b21 = resolve_ord_dvsn_price(cb_buy_market, t_buy_price)
                        c_ord = order_cash(True, t_access_token, t_app_key, t_app_secret, str(t_acct_no), cb_code, ord_dvsn_b21, str(t_buy_qty), ord_unpr_b21)
                        if c_ord is not None and c_ord['ODNO'] != "":
                            time.sleep(0.5)
                            output1 = daily_order_complete(t_access_token, t_app_key, t_app_secret, t_acct_no, cb_code, c_ord['ODNO'], '02')
                            tdf = pd.DataFrame(output1)
                            d_ord = tdf[['odno', 'prdt_name', 'ord_dt', 'ord_tmd', 'orgn_odno', 'sll_buy_dvsn_cd', 'sll_buy_dvsn_cd_name', 'pdno', 'ord_qty', 'ord_unpr', 'avg_prvs', 'cncl_yn', 'tot_ccld_amt', 'tot_ccld_qty', 'rmn_qty', 'cncl_cfrm_qty', 'excg_id_dvsn_cd']]
                            for i, _ in enumerate(d_ord.index):
                                d_order_price = d_ord['avg_prvs'][i] if int(d_ord['avg_prvs'][i]) > 0 else d_ord['ord_unpr'][i]
                                d_order_amount = d_ord['ord_qty'][i]
                                d_order_no = int(d_ord['odno'][i])
                                cb_bot.send_message(chat_id=cb_user_id, text="-" + nick + "-[" + cb_company + "{<code>" + cb_code + "</code>}] 매수가 : " + ("시장가" if cb_buy_market and int(d_order_price) == 0 else format(int(d_order_price), ',d') + "원") + ", 매수량 : " + format(int(d_order_amount), ',d') + "주 매수주문 완료, 주문번호 : <code>" + str(d_order_no) + "</code>", parse_mode='HTML')
                        else:
                            cb_bot.send_message(chat_id=cb_user_id, text="-" + nick + "-[" + cb_company + "{<code>" + cb_code + "</code>}] 매수가 : " + format(int(t_buy_price), ',d') + "원, 매수량 : " + format(int(t_buy_qty), ',d') + "주 매수주문 실패", parse_mode='HTML')
                    except Exception as e:
                        cb_bot.send_message(chat_id=cb_user_id, text="-" + nick + "-[" + cb_company + "{<code>" + cb_code + "</code>}] [매수주문 오류] - " + str(e), parse_mode='HTML')
                else:
                    cb_bot.send_message(chat_id=cb_user_id, text="-" + nick + "-[" + cb_company + "] 매수 가능(현금) : " + format(int(b) - int(buy_expect_sum), ',d') + "원 부족")

            except Exception as top_e:
                print(f"process_buy21 오류 [{nick}]: {top_e}")
                cb_bot.send_message(chat_id=cb_user_id, text="-" + nick + "-[" + cb_company + "] [매수주문 오류] " + str(top_e))

        query.edit_message_text(text="[" + cb_company + "] 주문 처리 중...")
        threads_b21 = []
        for nick in target_nicks:
            if nick is not None:
                ac_t = account(nick)
                t_acct_no = ac_t['acct_no']
                t_access_token = ac_t['access_token']
                t_app_key = ac_t['app_key']
                t_app_secret = ac_t['app_secret']
                t_nick = nick
            else:
                t_acct_no = ac_default['acct_no']
                t_access_token = ac_default['access_token']
                t_app_key = ac_default['app_key']
                t_app_secret = ac_default['app_secret']
                t_nick = arguments[1]
            t = threading.Thread(target=process_buy21, args=(t_nick, t_acct_no, t_access_token, t_app_key, t_app_secret))
            threads_b21.append(t)
            t.start()
        for t in threads_b21:
            t.join()

    elif command == "다시계산" and "buy21" in data_selected:
        menuNum = "21"
        selected_str = ", ".join(g_selected_accounts) if g_selected_accounts else "선택 없음(현재계좌)"
        query.edit_message_text(text="[선택계좌: " + selected_str + "]\n종목코드(종목명), 매수가(현재가:0), 이탈가(저가:0), 매수금액, 손절금액(제안:0)을 입력하세요.")

    elif command == "주문정정":
        btn_buy  = InlineKeyboardButton("매수주문정정", callback_data="corr_type_02")
        btn_sell = InlineKeyboardButton("매도주문정정", callback_data="corr_type_01")
        query.edit_message_text(
            text="정정할 주문 유형을 선택하세요:",
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("전체주문", callback_data="menu,주문정정,전체주문"),btn_buy, btn_sell],
                [InlineKeyboardButton("◀ 뒤로가기", callback_data="menu,main_menu")],
            ])
        )

    elif command.startswith("corr_type_"):
        # corr_type_01=매도, corr_type_02=매수
        ct_dvsn = command[len("corr_type_"):]   # "01" or "02"
        ct_label = "매도" if ct_dvsn == "01" else "매수"
        try:
            ac_ct = account(arguments[1])
            output_ct = daily_order_complete(
                ac_ct['access_token'], ac_ct['app_key'], ac_ct['app_secret'],
                ac_ct['acct_no'], "", "", ct_dvsn
            )
            if not output_ct:
                query.edit_message_text(text=f"[{ct_label}] 주문정정 가능한 미체결 주문이 없습니다.")
                return
            tdf_ct = pd.DataFrame(output_ct)
            tdf_ct = tdf_ct[tdf_ct['rmn_qty'].astype(int) > 0]
            if tdf_ct.empty:
                query.edit_message_text(text=f"[{ct_label}] 미체결 주문이 없습니다.")
                return
            # 종목별로 그룹화 (동일 종목 복수 주문 시 첫 번째 기준)
            seen_codes = {}
            ct_buttons = []
            for _, row in tdf_ct.iterrows():
                ct_code = row['pdno']
                if ct_code in seen_codes:
                    continue
                seen_codes[ct_code] = True
                ct_name    = row['prdt_name']
                ct_price   = int(row['ord_unpr'])
                ct_rmn_qty = int(row['rmn_qty'])
                btn_txt = f"{ct_name}({ct_code}) | {format(ct_price, ',')}원 | {format(ct_rmn_qty, ',')}주"
                ct_buttons.append(InlineKeyboardButton(btn_txt, callback_data=f"corr_ord_{ct_dvsn}_{ct_code}"))
            if ct_buttons:
                query.edit_message_text(
                    text=f"[{ct_label}] 정정할 종목을 선택하세요:",
                    reply_markup=InlineKeyboardMarkup(build_menu(ct_buttons, 1))
                )
            else:
                query.edit_message_text(text=f"[{ct_label}] 미체결 주문이 없습니다.")
        except Exception as e:
            query.edit_message_text(text=f"[주문정정] 오류: {str(e)}")

    elif command.startswith("corr_ord_"):
        # corr_ord_{dvsn}_{code}
        co_suffix = command[len("corr_ord_"):]   # "01_005930"
        co_dvsn   = co_suffix[:2]                # "01" or "02"
        co_code   = co_suffix[3:]                # "005930"
        try:
            ac_co = account(arguments[1])
            c_co = stock_balance(ac_co['access_token'], ac_co['app_key'], ac_co['app_secret'], ac_co['acct_no'], "")
            co_company = co_code
            for i in range(len(c_co.index)):
                if c_co['pdno'][i] == co_code:
                    co_company = c_co['prdt_name'][i]
                    break
            if co_company == co_code:
                output_co = daily_order_complete(
                    ac_co['access_token'], ac_co['app_key'], ac_co['app_secret'],
                    ac_co['acct_no'], co_code, "", co_dvsn
                )
                if output_co:
                    co_company = output_co[0].get('prdt_name', co_code)
        except Exception:
            co_company = co_code
        g_corr_code = co_code
        g_corr_company = co_company
        g_corr_dvsn = co_dvsn
        g_selected_accounts.clear()
        show_account_selection_keyboard(query, "51N")

    elif command == "주문취소":
        btn_buy  = InlineKeyboardButton("매수주문취소", callback_data="cncl_type_02")
        btn_sell = InlineKeyboardButton("매도주문취소", callback_data="cncl_type_01")
        query.edit_message_text(
            text="취소할 주문 유형을 선택하세요:",
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("전체주문", callback_data="menu,주문취소,전체주문"),btn_buy, btn_sell],
                [InlineKeyboardButton("◀ 뒤로가기", callback_data="menu,main_menu")],
            ])
        )

    elif command.startswith("cncl_type_"):
        cn_dvsn  = command[len("cncl_type_"):]   # "01" or "02"
        cn_label = "매도" if cn_dvsn == "01" else "매수"
        try:
            ac_cn = account(arguments[1])
            output_cn = daily_order_complete(
                ac_cn['access_token'], ac_cn['app_key'], ac_cn['app_secret'],
                ac_cn['acct_no'], "", "", cn_dvsn
            )
            if not output_cn:
                query.edit_message_text(text=f"[{cn_label}] 주문취소 가능한 미체결 주문이 없습니다.")
                return
            tdf_cn = pd.DataFrame(output_cn)
            tdf_cn = tdf_cn[(tdf_cn['rmn_qty'].astype(int) > 0) & (tdf_cn['cncl_yn'] != 'Y')]
            if tdf_cn.empty:
                query.edit_message_text(text=f"[{cn_label}] 미체결 주문이 없습니다.")
                return
            seen_cn = {}
            cn_buttons = []
            for _, row in tdf_cn.iterrows():
                cn_code = row['pdno']
                if cn_code in seen_cn:
                    continue
                seen_cn[cn_code] = True
                cn_name    = row['prdt_name']
                cn_price   = int(row['ord_unpr'])
                cn_rmn_qty = int(row['rmn_qty'])
                btn_txt = f"{cn_name}({cn_code}) | {format(cn_price, ',')}원 | {format(cn_rmn_qty, ',')}주"
                cn_buttons.append(InlineKeyboardButton(btn_txt, callback_data=f"cncl_ord_{cn_dvsn}_{cn_code}"))
            if cn_buttons:
                query.edit_message_text(
                    text=f"[{cn_label}] 취소할 종목을 선택하세요:",
                    reply_markup=InlineKeyboardMarkup(build_menu(cn_buttons, 1))
                )
            else:
                query.edit_message_text(text=f"[{cn_label}] 미체결 주문이 없습니다.")
        except Exception as e:
            query.edit_message_text(text=f"[주문취소] 오류: {str(e)}")

    elif command.startswith("cncl_ord_"):
        # cncl_ord_{dvsn}_{code}
        co2_suffix  = command[len("cncl_ord_"):]
        co2_dvsn    = co2_suffix[:2]
        co2_code    = co2_suffix[3:]
        try:
            ac_co2 = account(arguments[1])
            output_co2 = daily_order_complete(
                ac_co2['access_token'], ac_co2['app_key'], ac_co2['app_secret'],
                ac_co2['acct_no'], co2_code, "", co2_dvsn
            )
            co2_company = co2_code
            if output_co2:
                co2_company = output_co2[0].get('prdt_name', co2_code)
        except Exception:
            co2_company = co2_code
        g_cncl_code = co2_code
        g_cncl_company = co2_company
        g_cncl_dvsn = co2_dvsn
        g_selected_accounts.clear()
        show_account_selection_keyboard(query, "52N")
    
    elif command == "전체예약":
        back_markup = InlineKeyboardMarkup([[InlineKeyboardButton("◀ 뒤로가기", callback_data="menu,예약주문")]])
    
        ac = account(arguments[1])
        acct_no = ac['acct_no']
        access_token = ac['access_token']
        app_key = ac['app_key']
        app_secret = ac['app_secret']

        try:
            context.bot.edit_message_text(text="[전체예약 조회]",
                                            chat_id=query.message.chat_id,
                                            message_id=query.message.message_id)

            
            reserve_strt_dt = datetime.now().strftime("%Y%m%d")
            reserve_end_dt = (datetime.now() + relativedelta(months=1)).strftime("%Y%m%d")
            reserve_end_dt = get_previous_business_day(reserve_end_dt)
            # 전체예약 조회
            output = order_reserve_complete(access_token, app_key, app_secret, reserve_strt_dt, reserve_end_dt, str(acct_no), "")

            if len(output) > 0:
                tdf = pd.DataFrame(output)
                d = tdf[['rsvn_ord_seq', 'rsvn_ord_ord_dt', 'rsvn_ord_rcit_dt', 'pdno', 'ord_dvsn_cd', 'ord_rsvn_qty', 'tot_ccld_qty', 'cncl_ord_dt', 'ord_tmd', 'odno', 'rsvn_ord_rcit_tmd', 'kor_item_shtn_name', 'sll_buy_dvsn_cd', 'ord_rsvn_unpr', 'tot_ccld_amt', 'cncl_rcit_tmd', 'prcs_rslt', 'ord_dvsn_name', 'rsvn_end_dt']]
                result_msgs = []

                for i, name in enumerate(d.index):
                    d_rsvn_ord_seq = int(d['rsvn_ord_seq'][i])          # 예약주문 순번
                    d_rsvn_ord_ord_dt = d['rsvn_ord_ord_dt'][i]         # 예약주문주문일자
                    d_rsvn_ord_rcit_dt = d['rsvn_ord_rcit_dt'][i]       # 예약주문접수일자
                    d_code = d['pdno'][i]
                    d_ord_dvsn_cd = d['ord_dvsn_cd'][i]                 # 주문구분코드
                    d_ord_rsvn_qty = int(d['ord_rsvn_qty'][i])          # 주문예약수량
                    d_tot_ccld_qty = int(d['tot_ccld_qty'][i])          # 총체결수량
                    d_cncl_ord_dt = d['cncl_ord_dt'][i]                 # 취소주문일자
                    d_ord_tmd = d['ord_tmd'][i]                         # 주문시각
                    d_order_no = d['odno'][i]                           # 주문번호
                    d_rsvn_ord_rcit_tmd = d['rsvn_ord_rcit_tmd'][i]     # 예약주문접수시각
                    d_name = d['kor_item_shtn_name'][i]                 # 종목명
                    d_sll_buy_dvsn_cd = d['sll_buy_dvsn_cd'][i]         # 매도매수구분코드
                    d_ord_rsvn_unpr = int(d['ord_rsvn_unpr'][i])        # 주문예약단가
                    d_tot_ccld_amt = int(d['tot_ccld_amt'][i])          # 총체결금액
                    d_cncl_rcit_tmd = d['cncl_rcit_tmd'][i]             # 취소접수시각
                    d_prcs_rslt = d['prcs_rslt'][i]                     # 처리결과
                    d_ord_dvsn_name = d['ord_dvsn_name'][i]             # 주문구분명
                    d_rsvn_end_dt = d['rsvn_end_dt'][i]                 # 예약종료일자

                    msg1 = f"* {d_name}[<code>{d_code}</code>] {d_rsvn_ord_ord_dt[:4]}/{d_rsvn_ord_ord_dt[4:6]}/{d_rsvn_ord_ord_dt[6:]}~{d_rsvn_end_dt[:4]}/{d_rsvn_end_dt[4:6]}/{d_rsvn_end_dt[6:]} 예약번호:<code>{str(d_rsvn_ord_seq)}</code>, {d_ord_dvsn_name}:{format(d_ord_rsvn_unpr, ',d')}원, 예약수량:{format(d_ord_rsvn_qty, ',d')}주 {d_prcs_rslt}"
                    result_msgs.append(msg1)
                    
                    if d_cncl_ord_dt != "":
                        msg2 = f", 취소주문일자:{d_cncl_ord_dt[:4]}/{d_cncl_ord_dt[4:6]}/{d_cncl_ord_dt[6:]}"
                        result_msgs.append(msg2)
                    if str(d_order_no) != "":
                        msg3 = f", 주문번호:<code>{str(d_order_no)}</code>, 체결수량:{format(d_tot_ccld_qty, ',d')}주, 체결금액:{format(d_tot_ccld_amt, ',d')}원"
                        result_msgs.append(msg3)

                if result_msgs:
                    # 메시지를 10개씩 묶어서 보냅니다 (원하는 개수로 조정 가능)
                    chunk_size = 10
                    chunks = [result_msgs[i:i + chunk_size] for i in range(0, len(result_msgs), chunk_size)]

                    for idx, chunk in enumerate(chunks):
                        final_message = "\n\n".join(chunk) # 가독성을 위해 두 줄 바꿈 사용
                        
                        if idx == 0:
                            # 첫 번째 묶음은 기존 메뉴 메시지를 수정해서 출력
                            context.bot.edit_message_text(
                                text=final_message,
                                parse_mode='HTML',
                                chat_id=query.message.chat_id,
                                message_id=query.message.message_id,
                                reply_markup=back_markup if idx == len(chunks) - 1 else None
                            )
                        else:
                            # 두 번째 묶음부터는 새로운 메시지로 전송
                            context.bot.send_message(
                                text=final_message,
                                parse_mode='HTML',
                                chat_id=query.message.chat_id,
                                reply_markup=back_markup if idx == len(chunks) - 1 else None
                            )
                else:
                    context.bot.edit_message_text(
                        text="전체예약 조회 대상이 존재하지 않습니다.",
                        chat_id=query.message.chat_id,
                        message_id=query.message.message_id,
                        reply_markup=back_markup
                    )                

            else:
                context.bot.send_message(text="전체예약 조회 미존재 : " + g_company,
                                            chat_id=query.message.chat_id, reply_markup=back_markup)

        except Exception as e:
            print('전체예약 조회 오류.', e)
            context.bot.edit_message_text(text="[전체예약 조회] 오류 : "+str(e),
                                            chat_id=query.message.chat_id,
                                            message_id=query.message.message_id,
                                            reply_markup=back_markup)

    elif command == "예약관리":
        query.edit_message_text(
            text="[예약관리] 메뉴를 선택하세요",
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("예약주문", callback_data="menu,예약주문"),
                 InlineKeyboardButton("예약정정", callback_data="menu,예약정정"),
                 InlineKeyboardButton("예약취소", callback_data="menu,예약취소")],
                [InlineKeyboardButton("◀ 뒤로가기", callback_data="menu,main_menu")],
            ])
        )

    elif command == "예약주문":
        btn_buy  = InlineKeyboardButton("매수예약", callback_data="rsv_type_buy")
        btn_sell = InlineKeyboardButton("매도예약", callback_data="rsv_type_sell")
        query.edit_message_text(
            text="예약 주문 유형을 선택하세요:",
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("전체예약", callback_data="menu,전체예약"), btn_buy, btn_sell],
                [InlineKeyboardButton("◀ 뒤로가기", callback_data="menu,예약관리")],
            ])
        )

    elif command == "rsv_type_buy":
        g_selected_accounts.clear()
        show_account_selection_keyboard(query, "61B")

    elif command == "rsv_type_sell":
        try:
            ac_rsv_sl = account(arguments[1])
            c_rsv_sl = stock_balance(ac_rsv_sl['access_token'], ac_rsv_sl['app_key'], ac_rsv_sl['app_secret'], ac_rsv_sl['acct_no'], "")
            rsv_sl_buttons = []
            for i in range(len(c_rsv_sl.index)):
                if int(c_rsv_sl['hldg_qty'][i]) <= 0:
                    continue
                rsv_sl_name  = c_rsv_sl['prdt_name'][i]
                rsv_sl_code  = c_rsv_sl['pdno'][i]
                rsv_sl_qty   = int(c_rsv_sl['hldg_qty'][i])
                try:
                    rsv_sl_avg = int(float(c_rsv_sl['pchs_avg_pric'][i]))
                    btn_txt = f"{rsv_sl_name}({rsv_sl_code}) | 단가:{format(rsv_sl_avg, ',')}원 | {format(rsv_sl_qty, ',')}주"
                except Exception:
                    btn_txt = f"{rsv_sl_name}({rsv_sl_code}) | {format(rsv_sl_qty, ',')}주"
                rsv_sl_buttons.append(InlineKeyboardButton(btn_txt, callback_data=f"rsv_sell_ord_{rsv_sl_code}"))
            if rsv_sl_buttons:
                query.edit_message_text(
                    text="예약매도할 종목을 선택하세요:",
                    reply_markup=InlineKeyboardMarkup(build_menu(rsv_sl_buttons, 1))
                )
            else:
                query.edit_message_text(text="보유종목이 없습니다.")
        except Exception as e:
            query.edit_message_text(text=f"[예약매도] 오류: {str(e)}")

    elif command.startswith("rsv_sell_ord_"):
        rsv_sl_code2 = command[len("rsv_sell_ord_"):]
        try:
            ac_rsv_sl2 = account(arguments[1])
            c_rsv_sl2 = stock_balance(ac_rsv_sl2['access_token'], ac_rsv_sl2['app_key'], ac_rsv_sl2['app_secret'], ac_rsv_sl2['acct_no'], "")
            rsv_sl_company2 = rsv_sl_code2
            for i in range(len(c_rsv_sl2.index)):
                if c_rsv_sl2['pdno'][i] == rsv_sl_code2:
                    rsv_sl_company2 = c_rsv_sl2['prdt_name'][i]
                    break
        except Exception:
            rsv_sl_company2 = rsv_sl_code2
        g_rsv_sell_code = rsv_sl_code2
        g_rsv_sell_name = rsv_sl_company2
        g_selected_accounts.clear()
        show_account_selection_keyboard(query, "61S")
    
    elif command == "예약정정":
        btn_buy_rc  = InlineKeyboardButton("매수예약정정", callback_data="rsv_corr_type_02")
        btn_sell_rc = InlineKeyboardButton("매도예약정정", callback_data="rsv_corr_type_01")
        query.edit_message_text(
            text="정정할 예약 유형을 선택하세요:",
            reply_markup=InlineKeyboardMarkup([[btn_buy_rc, btn_sell_rc], [InlineKeyboardButton("◀ 뒤로가기", callback_data="menu,예약관리")]])
        )

    elif command.startswith("rsv_corr_type_"):
        rc_dvsn = command[len("rsv_corr_type_"):]   # "01"=매도, "02"=매수
        rc_label = "매도" if rc_dvsn == "01" else "매수"
        try:
            ac_rc = account(arguments[1])
            now_rc = datetime.now()
            rc_start = (now_rc + timedelta(days=1)).strftime("%Y%m%d") if now_rc > now_rc.replace(hour=15, minute=40, second=0, microsecond=0) else now_rc.strftime("%Y%m%d")
            rc_end   = (now_rc + relativedelta(months=1)).strftime("%Y%m%d")
            rc_end   = get_previous_business_day(rc_end)
            output_rc = order_reserve_complete(ac_rc['access_token'], ac_rc['app_key'], ac_rc['app_secret'], rc_start, rc_end, str(ac_rc['acct_no']), "")
            if not output_rc:
                query.edit_message_text(text=f"{rc_label} 예약정정 가능한 주문이 없습니다.")
                return
            tdf_rc = pd.DataFrame(output_rc)
            # 해당 매매구분 + 미취소 건 필터
            filtered_rc = tdf_rc[(tdf_rc['sll_buy_dvsn_cd'] == rc_dvsn) & (tdf_rc['cncl_ord_dt'] == "")]
            if filtered_rc.empty:
                query.edit_message_text(text=f"{rc_label} 예약정정 가능한 주문이 없습니다.")
                return
            # 종목코드별 그룹화 (중복 제거, 대표 1건 버튼)
            seen_rc = {}
            rc_buttons = []
            for _, row in filtered_rc.iterrows():
                rc_code_i = row['pdno']
                if rc_code_i in seen_rc:
                    continue
                seen_rc[rc_code_i] = True
                rc_name_i    = row['kor_item_shtn_name']
                rc_price_i   = int(row['ord_rsvn_unpr'])
                rc_qty_i     = int(row['ord_rsvn_qty'])
                rc_end_dt_i  = row['rsvn_end_dt']
                end_fmt = f"{rc_end_dt_i[:4]}/{rc_end_dt_i[4:6]}/{rc_end_dt_i[6:]}" if len(rc_end_dt_i) == 8 else rc_end_dt_i
                btn_txt = f"{rc_name_i}({rc_code_i}) | {format(rc_price_i, ',')}원 | {format(rc_qty_i, ',')}주 | ~{end_fmt}"
                rc_buttons.append(InlineKeyboardButton(btn_txt, callback_data=f"rsv_corr_ord_{rc_dvsn}_{rc_code_i}"))
            if rc_buttons:
                query.edit_message_text(
                    text=f"{rc_label} 예약정정할 종목을 선택하세요:",
                    reply_markup=InlineKeyboardMarkup(build_menu(rc_buttons, 1))
                )
            else:
                query.edit_message_text(text=f"{rc_label} 예약정정 가능한 종목이 없습니다.")
        except Exception as e:
            query.edit_message_text(text=f"[예약정정 조회] 오류: {str(e)}")

    elif command.startswith("rsv_corr_ord_"):
        parts_rco = command[len("rsv_corr_ord_"):].split("_", 1)
        rco_dvsn = parts_rco[0]  # "01" or "02"
        rco_code = parts_rco[1]
        try:
            ac_rco = account(arguments[1])
            now_rco = datetime.now()
            rco_start = (now_rco + timedelta(days=1)).strftime("%Y%m%d") if now_rco > now_rco.replace(hour=15, minute=40, second=0, microsecond=0) else now_rco.strftime("%Y%m%d")
            rco_end   = (now_rco + relativedelta(months=1)).strftime("%Y%m%d")
            rco_end   = get_previous_business_day(rco_end)
            out_rco = order_reserve_complete(ac_rco['access_token'], ac_rco['app_key'], ac_rco['app_secret'], rco_start, rco_end, str(ac_rco['acct_no']), "")
            rco_name = rco_code
            if out_rco:
                df_rco = pd.DataFrame(out_rco)
                matched_rco = df_rco[df_rco['pdno'] == rco_code]
                if not matched_rco.empty:
                    rco_name = matched_rco.iloc[0]['kor_item_shtn_name']
        except Exception:
            rco_name = rco_code
        g_rsv_corr_code = rco_code
        g_rsv_corr_name = rco_name
        g_rsv_corr_dvsn = rco_dvsn
        g_selected_accounts.clear()
        show_account_selection_keyboard(query, "62N")

    elif command == "예약취소":
        btn_buy_cn  = InlineKeyboardButton("매수예약취소", callback_data="rsv_cncl_type_02")
        btn_sell_cn = InlineKeyboardButton("매도예약취소", callback_data="rsv_cncl_type_01")
        query.edit_message_text(
            text="취소할 예약 유형을 선택하세요:",
            reply_markup=InlineKeyboardMarkup([[btn_buy_cn, btn_sell_cn], [InlineKeyboardButton("◀ 뒤로가기", callback_data="menu,예약관리")]])
        )

    elif command.startswith("rsv_cncl_type_"):
        cn_dvsn = command[len("rsv_cncl_type_"):]   # "01"=매도, "02"=매수
        cn_label = "매도" if cn_dvsn == "01" else "매수"
        try:
            ac_cn = account(arguments[1])
            now_cn = datetime.now()
            cn_start = (now_cn + timedelta(days=1)).strftime("%Y%m%d") if now_cn > now_cn.replace(hour=15, minute=40, second=0, microsecond=0) else now_cn.strftime("%Y%m%d")
            cn_end   = (now_cn + relativedelta(months=1)).strftime("%Y%m%d")
            cn_end   = get_previous_business_day(cn_end)
            output_cn = order_reserve_complete(ac_cn['access_token'], ac_cn['app_key'], ac_cn['app_secret'], cn_start, cn_end, str(ac_cn['acct_no']), "")
            if not output_cn:
                query.edit_message_text(text=f"{cn_label} 예약취소 가능한 주문이 없습니다.")
                return
            tdf_cn = pd.DataFrame(output_cn)
            filtered_cn = tdf_cn[(tdf_cn['sll_buy_dvsn_cd'] == cn_dvsn) & (tdf_cn['cncl_ord_dt'] == "")]
            if filtered_cn.empty:
                query.edit_message_text(text=f"{cn_label} 예약취소 가능한 주문이 없습니다.")
                return
            seen_cn = {}
            cn_buttons = []
            for _, row in filtered_cn.iterrows():
                cn_code_i = row['pdno']
                if cn_code_i in seen_cn:
                    continue
                seen_cn[cn_code_i] = True
                cn_name_i   = row['kor_item_shtn_name']
                cn_price_i  = int(row['ord_rsvn_unpr'])
                cn_qty_i    = int(row['ord_rsvn_qty'])
                cn_end_dt_i = row['rsvn_end_dt']
                end_fmt = f"{cn_end_dt_i[:4]}/{cn_end_dt_i[4:6]}/{cn_end_dt_i[6:]}" if len(cn_end_dt_i) == 8 else cn_end_dt_i
                btn_txt = f"{cn_name_i}({cn_code_i}) | {format(cn_price_i, ',')}원 | {format(cn_qty_i, ',')}주 | ~{end_fmt}"
                cn_buttons.append(InlineKeyboardButton(btn_txt, callback_data=f"rsv_cncl_ord_{cn_dvsn}_{cn_code_i}"))
            if cn_buttons:
                query.edit_message_text(
                    text=f"{cn_label} 예약취소할 종목을 선택하세요:",
                    reply_markup=InlineKeyboardMarkup(build_menu(cn_buttons, 1))
                )
            else:
                query.edit_message_text(text=f"{cn_label} 예약취소 가능한 종목이 없습니다.")
        except Exception as e:
            query.edit_message_text(text=f"[예약취소 조회] 오류: {str(e)}")

    elif command.startswith("rsv_cncl_ord_"):
        parts_rcn = command[len("rsv_cncl_ord_"):].split("_", 1)
        rcn_dvsn = parts_rcn[0]  # "01" or "02"
        rcn_code = parts_rcn[1]
        try:
            ac_rcn = account(arguments[1])
            now_rcn = datetime.now()
            rcn_start = (now_rcn + timedelta(days=1)).strftime("%Y%m%d") if now_rcn > now_rcn.replace(hour=15, minute=40, second=0, microsecond=0) else now_rcn.strftime("%Y%m%d")
            rcn_end   = (now_rcn + relativedelta(months=1)).strftime("%Y%m%d")
            rcn_end   = get_previous_business_day(rcn_end)
            out_rcn = order_reserve_complete(ac_rcn['access_token'], ac_rcn['app_key'], ac_rcn['app_secret'], rcn_start, rcn_end, str(ac_rcn['acct_no']), "")
            rcn_name = rcn_code
            if out_rcn:
                df_rcn = pd.DataFrame(out_rcn)
                matched_rcn = df_rcn[df_rcn['pdno'] == rcn_code]
                if not matched_rcn.empty:
                    rcn_name = matched_rcn.iloc[0]['kor_item_shtn_name']
        except Exception:
            rcn_name = rcn_code
        g_rsv_cncl_code = rcn_code
        g_rsv_cncl_name = rcn_name
        g_rsv_cncl_dvsn = rcn_dvsn
        g_selected_accounts.clear()
        show_account_selection_keyboard(query, "63N")

    elif command == "추적등록":
        button_list = build_button(["매수자동등록", "매수주문등록", "주문제외등록"], data_selected)
        show_markup = InlineKeyboardMarkup(build_menu(button_list, len(button_list), footer_buttons=[InlineKeyboardButton("◀ 뒤로가기", callback_data="menu,main_menu")]))

        context.bot.edit_message_text(text="추적등록 방식을 선택해 주세요.",
                                        chat_id=update.callback_query.message.chat_id,
                                        message_id=update.callback_query.message.message_id,
                                        reply_markup=show_markup)

    elif command == "매수주문등록" and "추적등록" in data_selected:
        g_selected_accounts.clear()
        show_account_selection_keyboard(query, "71")

    elif command == "주문제외등록" and "추적등록" in data_selected:
        g_selected_accounts.clear()
        show_account_selection_keyboard(query, "72")

    elif command == "매수자동등록" and "추적등록" in data_selected:
            g_selected_accounts.clear()
            show_account_selection_keyboard(query, "73")    

    elif command in ("손절금액", "매수금액", "단기시장") and "trail71" in data_selected:
        # 손절금액/매수금액 선택에 따라 매수량·매수금액 설정
        if command == "손절금액":
            g_trail71_buy_qty = g_trail71_loss_buy_qty
        elif command == "단기시장":
            g_trail71_buy_qty = g_trail71_short_buy_qty
        else:
            g_trail71_buy_qty = g_trail71_amt_buy_qty

        # 추적등록 미리보기 → 실제 주문 + 매매추적 처리
        cb_user_id = query.message.chat_id
        cb_bot = context.bot          # 스레드에서 안전하게 사용하기 위해 bot 참조 분리
        cb_code = g_trail71_code
        cb_company = g_trail71_company
        cb_buy_price = g_trail71_buy_price
        cb_buy_market = g_trail71_market
        cb_loss_price = g_trail71_loss_price
        cb_buy_qty = g_trail71_buy_qty
        cb_year_day = g_trail71_year_day
        cb_hour_minute = g_trail71_hour_minute
        target_nicks = g_selected_accounts[:] if g_selected_accounts else [None]
        ac_default = account(arguments[1])
        tbl71 = trail_table_name()

        def process_trail71(nick, t_acct_no, t_access_token, t_app_key, t_app_secret):
            try:
                t_buy_price = cb_buy_price
                t_buy_qty = cb_buy_qty

                c_bal = stock_balance(t_access_token, t_app_key, t_app_secret, t_acct_no, "")
                hold_price = 0
                hldg_qty = 0
                hold_amt = 0
                for i, _ in enumerate(c_bal.index):
                    if cb_code == c_bal['pdno'][i]:
                        hold_price = float(c_bal['pchs_avg_pric'][i])
                        hldg_qty = int(c_bal['hldg_qty'][i])
                        hold_amt = int(c_bal['pchs_amt'][i])

                buy_expect_sum = t_buy_price * t_buy_qty
                b = inquire_psbl_order(t_access_token, t_app_key, t_app_secret, t_acct_no)
                d_order_no = None
                d_order_type = None
                d_order_dt = None
                d_order_tmd = None
                d_order_price = 0
                d_order_amount = 0
                d_order_complete_qty = 0
                d_order_remain_qty = 0

                if int(b) > int(buy_expect_sum):
                    try:
                        ord_dvsn_t, ord_unpr_t = resolve_ord_dvsn_price(cb_buy_market, t_buy_price)
                        c_ord = order_cash(True, t_access_token, t_app_key, t_app_secret, str(t_acct_no), cb_code, ord_dvsn_t, str(t_buy_qty), ord_unpr_t)
                        if c_ord is not None and c_ord['ODNO'] != "":
                            time.sleep(0.5)
                            output1 = daily_order_complete(t_access_token, t_app_key, t_app_secret, t_acct_no, cb_code, c_ord['ODNO'], '02')
                            tdf = pd.DataFrame(output1)
                            d_ord = tdf[['odno', 'prdt_name', 'ord_dt', 'ord_tmd', 'orgn_odno', 'sll_buy_dvsn_cd', 'sll_buy_dvsn_cd_name', 'pdno', 'ord_qty', 'ord_unpr', 'avg_prvs', 'cncl_yn', 'tot_ccld_amt', 'tot_ccld_qty', 'rmn_qty', 'cncl_cfrm_qty', 'excg_id_dvsn_cd']]
                            for i, _ in enumerate(d_ord.index):
                                d_order_no = int(d_ord['odno'][i])
                                d_order_type = d_ord['sll_buy_dvsn_cd_name'][i]
                                d_order_dt = d_ord['ord_dt'][i]
                                d_order_tmd = d_ord['ord_tmd'][i]
                                d_order_price = d_ord['avg_prvs'][i] if int(d_ord['avg_prvs'][i]) > 0 else d_ord['ord_unpr'][i]
                                if cb_buy_market and int(d_order_price) == 0:
                                    d_order_price = t_buy_price   # 시장가: 산정 매수가(현재가)로 추적 등록
                                d_order_amount = d_ord['ord_qty'][i]
                                d_order_complete_qty = d_ord['tot_ccld_qty'][i]
                                d_order_remain_qty = d_ord['rmn_qty'][i]
                                cb_bot.send_message(chat_id=cb_user_id, text="-" + nick + "-[" + cb_company + "{<code>" + cb_code + "</code>}] 매수가 : " + format(int(d_order_price), ',d') + "원, 매수량 : " + format(int(d_order_amount), ',d') + "주 매수주문 완료, 주문번호 : <code>" + str(d_order_no) + "</code>", parse_mode='HTML')
                        else:
                            cb_bot.send_message(chat_id=cb_user_id, text="-" + nick + "-[" + cb_company + "{<code>" + cb_code + "</code>}] 매수가 : " + format(int(t_buy_price), ',d') + "원, 매수량 : " + format(int(t_buy_qty), ',d') + "주 매수주문 실패", parse_mode='HTML')
                    except Exception as e:
                        cb_bot.send_message(chat_id=cb_user_id, text="-" + nick + "-[" + cb_company + "{<code>" + cb_code + "</code>}] [매수주문 오류] - " + str(e), parse_mode='HTML')
                else:
                    cb_bot.send_message(chat_id=cb_user_id, text="-" + nick + "-[" + cb_company + "] 매수 가능(현금) : " + format(int(b) - int(buy_expect_sum), ',d') + "원 부족")

                if int(d_order_price) > 0 and int(d_order_amount) > 0:
                    t_buy_price = int(d_order_price)
                    t_buy_qty = int(d_order_amount)
                    t_buy_amt = t_buy_price * t_buy_qty
                    safe_margin_price = int(t_buy_price + t_buy_price * 0.05)
                    base_qty = hldg_qty
                    base_amt = hold_amt
                    sum_base_qty = base_qty + t_buy_qty
                    avg_base_price = int(round((base_amt + t_buy_amt) / sum_base_qty))
                    avg_safe_margin_price = int(avg_base_price + avg_base_price * 0.05)
                    loss_amt = int((avg_base_price - cb_loss_price) * sum_base_qty) if base_qty > 0 else int((t_buy_price - cb_loss_price) * t_buy_qty)

                    thread_conn = db.connect(conn_string)
                    try:
                        cur400 = thread_conn.cursor()
                        merge_query = f"""
                            WITH ins AS (
                                INSERT INTO {tbl71} (
                                    order_no, order_type, order_dt, order_tmd,
                                    order_price, order_amount, complete_qty, remain_qty,
                                    acct_no, code, name, trail_day, trail_dtm, trail_tp,
                                    stop_price, target_price, basic_price, basic_qty, basic_amt,
                                    proc_min, trade_tp, exit_price, loss_amt, crt_dt, mod_dt
                                )
                                SELECT %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
                                RETURNING 1 AS flag
                            )
                            SELECT flag FROM ins;
                        """
                        cur400.execute(merge_query, (
                            str(d_order_no), d_order_type, d_order_dt, d_order_tmd,
                            int(d_order_price), int(d_order_amount), int(d_order_complete_qty), int(d_order_remain_qty),
                            t_acct_no, cb_code, cb_company, cb_year_day, cb_hour_minute, "1",
                            cb_loss_price, avg_safe_margin_price if hold_price > 0 else safe_margin_price,
                            avg_base_price if hold_price > 0 else t_buy_price,
                            sum_base_qty if base_qty > 0 else t_buy_qty,
                            avg_base_price * sum_base_qty if base_qty > 0 else t_buy_amt,
                            cb_hour_minute, 'S' if command == "손절금액" else 'M', cb_loss_price, loss_amt, datetime.now(), datetime.now()
                        ))
                        was_updated = cur400.fetchone() is not None
                        thread_conn.commit()
                        cur400.close()
                        if was_updated:
                            cb_bot.send_message(chat_id=cb_user_id, text="-" + nick + "-[" + cb_company + "{<code>" + cb_code + "</code>}] 평균보유가 : " + format(avg_base_price if hold_price > 0 else t_buy_price, ',d') + "원, 총보유량 : " + format(sum_base_qty if base_qty > 0 else t_buy_qty, ',d') + "주, 이탈가 : " + format(cb_loss_price, ',d') + "원, 안전마진가 : " + format(avg_safe_margin_price if hold_price > 0 else safe_margin_price, ',d') + "원 매매추적 처리", parse_mode='HTML')
                        else:
                            cb_bot.send_message(chat_id=cb_user_id, text="-" + nick + "-[" + cb_company + "] 매매추적 미처리")
                    finally:
                        thread_conn.close()

            except Exception as top_e:
                print(f"process_trail71 오류 [{nick}]: {top_e}")
                cb_bot.send_message(chat_id=cb_user_id, text="-" + nick + "-[" + cb_company + "] [추적등록 오류] " + str(top_e))

        query.edit_message_text(text="[" + cb_company + "] 주문 처리 중...")
        threads_t71 = []
        for nick in target_nicks:
            if nick is not None:
                ac_t = account(nick)
                t_acct_no = ac_t['acct_no']
                t_access_token = ac_t['access_token']
                t_app_key = ac_t['app_key']
                t_app_secret = ac_t['app_secret']
                t_nick = nick
            else:
                t_acct_no = ac_default['acct_no']
                t_access_token = ac_default['access_token']
                t_app_key = ac_default['app_key']
                t_app_secret = ac_default['app_secret']
                t_nick = arguments[1]
            t = threading.Thread(target=process_trail71, args=(t_nick, t_acct_no, t_access_token, t_app_key, t_app_secret))
            threads_t71.append(t)
            t.start()
        for t in threads_t71:
            t.join()

    elif command == "다시계산" and "trail71" in data_selected:
        menuNum = "71"
        selected_str = ", ".join(g_selected_accounts) if g_selected_accounts else "선택 없음(현재계좌)"
        query.edit_message_text(text="[선택계좌: " + selected_str + "]\n종목코드(종목명), 매수가(현재가:0), 이탈가(저가:0), 매수금액, 손절금액(제안:0)을 입력하세요.")

    elif command in ("손절금액", "매수금액", "단기시장") and "trail73" in data_selected:
        # 손절금액/매수금액 선택에 따라 매수량·매수금액 설정
        if command == "손절금액":
            g_trail73_buy_qty = g_trail73_loss_buy_qty
        elif command == "단기시장":
            g_trail73_buy_qty = g_trail73_short_buy_qty
        else:
            g_trail73_buy_qty = g_trail73_amt_buy_qty

        # 매수자동등록 미리보기 → 실제 주문 + 매매추적 처리
        cb_user_id = query.message.chat_id
        cb_bot = context.bot          # 스레드에서 안전하게 사용하기 위해 bot 참조 분리
        cb_code = g_trail73_code
        cb_company = g_trail73_company
        cb_buy_price = g_trail73_buy_price
        cb_buy_market = g_trail73_market
        cb_loss_price = g_trail73_loss_price
        cb_buy_qty = g_trail73_buy_qty
        cb_year_day = g_trail73_year_day
        cb_hour_minute = g_trail73_hour_minute
        target_nicks = g_selected_accounts[:] if g_selected_accounts else [None]
        ac_default = account(arguments[1])
        tbl73 = trail_table_name()

        def process_trail73(nick, t_acct_no, t_access_token, t_app_key, t_app_secret):
            try:
                t_buy_price = cb_buy_price
                t_buy_qty = cb_buy_qty

                c_bal = stock_balance(t_access_token, t_app_key, t_app_secret, t_acct_no, "")
                hold_price = 0
                hldg_qty = 0
                hold_amt = 0
                for i, _ in enumerate(c_bal.index):
                    if cb_code == c_bal['pdno'][i]:
                        hold_price = float(c_bal['pchs_avg_pric'][i])
                        hldg_qty = int(c_bal['hldg_qty'][i])
                        hold_amt = int(c_bal['pchs_amt'][i])

                buy_expect_sum = t_buy_price * t_buy_qty
                b = inquire_psbl_order(t_access_token, t_app_key, t_app_secret, t_acct_no)
                d_order_no = None
                d_order_type = None
                d_order_dt = None
                d_order_tmd = None
                d_order_price = 0
                d_order_amount = 0
                d_order_complete_qty = 0
                d_order_remain_qty = 0

                if int(b) > int(buy_expect_sum):
                    try:
                        ord_dvsn_t, ord_unpr_t = resolve_ord_dvsn_price(cb_buy_market, t_buy_price)
                        c_ord = order_cash(True, t_access_token, t_app_key, t_app_secret, str(t_acct_no), cb_code, ord_dvsn_t, str(t_buy_qty), ord_unpr_t)
                        if c_ord is not None and c_ord['ODNO'] != "":
                            time.sleep(0.5)
                            output1 = daily_order_complete(t_access_token, t_app_key, t_app_secret, t_acct_no, cb_code, c_ord['ODNO'], '02')
                            tdf = pd.DataFrame(output1)
                            d_ord = tdf[['odno', 'prdt_name', 'ord_dt', 'ord_tmd', 'orgn_odno', 'sll_buy_dvsn_cd', 'sll_buy_dvsn_cd_name', 'pdno', 'ord_qty', 'ord_unpr', 'avg_prvs', 'cncl_yn', 'tot_ccld_amt', 'tot_ccld_qty', 'rmn_qty', 'cncl_cfrm_qty', 'excg_id_dvsn_cd']]
                            for i, _ in enumerate(d_ord.index):
                                d_order_no = int(d_ord['odno'][i])
                                d_order_type = d_ord['sll_buy_dvsn_cd_name'][i]
                                d_order_dt = d_ord['ord_dt'][i]
                                d_order_tmd = d_ord['ord_tmd'][i]
                                d_order_price = d_ord['avg_prvs'][i] if int(d_ord['avg_prvs'][i]) > 0 else d_ord['ord_unpr'][i]
                                if cb_buy_market and int(d_order_price) == 0:
                                    d_order_price = t_buy_price   # 시장가: 산정 매수가(현재가)로 추적 등록
                                d_order_amount = d_ord['ord_qty'][i]
                                d_order_complete_qty = d_ord['tot_ccld_qty'][i]
                                d_order_remain_qty = d_ord['rmn_qty'][i]
                                cb_bot.send_message(chat_id=cb_user_id, text="-" + nick + "-[" + cb_company + "{<code>" + cb_code + "</code>}] 매수가 : " + format(int(d_order_price), ',d') + "원, 매수량 : " + format(int(d_order_amount), ',d') + "주 매수주문 완료, 주문번호 : <code>" + str(d_order_no) + "</code>", parse_mode='HTML')
                        else:
                            cb_bot.send_message(chat_id=cb_user_id, text="-" + nick + "-[" + cb_company + "{<code>" + cb_code + "</code>}] 매수가 : " + format(int(t_buy_price), ',d') + "원, 매수량 : " + format(int(t_buy_qty), ',d') + "주 매수주문 실패", parse_mode='HTML')
                    except Exception as e:
                        cb_bot.send_message(chat_id=cb_user_id, text="-" + nick + "-[" + cb_company + "{<code>" + cb_code + "</code>}] [매수주문 오류] - " + str(e), parse_mode='HTML')
                else:
                    cb_bot.send_message(chat_id=cb_user_id, text="-" + nick + "-[" + cb_company + "] 매수 가능(현금) : " + format(int(b) - int(buy_expect_sum), ',d') + "원 부족")

                if int(d_order_price) > 0 and int(d_order_amount) > 0:
                    t_buy_price = int(d_order_price)
                    t_buy_qty = int(d_order_amount)
                    t_buy_amt = t_buy_price * t_buy_qty
                    safe_margin_price = int(t_buy_price + t_buy_price * 0.05)
                    base_qty = hldg_qty
                    base_amt = hold_amt
                    sum_base_qty = base_qty + t_buy_qty
                    avg_base_price = int(round((base_amt + t_buy_amt) / sum_base_qty))
                    avg_safe_margin_price = int(avg_base_price + avg_base_price * 0.05)
                    loss_amt = int((avg_base_price - cb_loss_price) * sum_base_qty) if base_qty > 0 else int((t_buy_price - cb_loss_price) * t_buy_qty)

                    thread_conn = db.connect(conn_string)
                    try:
                        cur400 = thread_conn.cursor()
                        merge_query = f"""
                            WITH ins AS (
                                INSERT INTO {tbl73} (
                                    order_no, order_type, order_dt, order_tmd,
                                    order_price, order_amount, complete_qty, remain_qty,
                                    acct_no, code, name, trail_day, trail_dtm, trail_tp,
                                    stop_price, target_price, basic_price, basic_qty, basic_amt,
                                    proc_min, trade_tp, exit_price, loss_amt, crt_dt, mod_dt
                                )
                                SELECT %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
                                RETURNING 1 AS flag
                            )
                            SELECT flag FROM ins;
                        """
                        cur400.execute(merge_query, (
                            str(d_order_no), d_order_type, d_order_dt, d_order_tmd,
                            int(d_order_price), int(d_order_amount), int(d_order_complete_qty), int(d_order_remain_qty),
                            t_acct_no, cb_code, cb_company, cb_year_day, cb_hour_minute, "1",
                            cb_loss_price, avg_safe_margin_price if hold_price > 0 else safe_margin_price,
                            avg_base_price if hold_price > 0 else t_buy_price,
                            sum_base_qty if base_qty > 0 else t_buy_qty,
                            avg_base_price * sum_base_qty if base_qty > 0 else t_buy_amt,
                            cb_hour_minute, 'S' if command == "손절금액" else 'M', cb_loss_price, loss_amt, datetime.now(), datetime.now()
                        ))
                        was_updated = cur400.fetchone() is not None
                        thread_conn.commit()
                        cur400.close()
                        if was_updated:
                            cb_bot.send_message(chat_id=cb_user_id, text="-" + nick + "-[" + cb_company + "{<code>" + cb_code + "</code>}] 평균보유가 : " + format(avg_base_price if hold_price > 0 else t_buy_price, ',d') + "원, 총보유량 : " + format(sum_base_qty if base_qty > 0 else t_buy_qty, ',d') + "주, 이탈가 : " + format(cb_loss_price, ',d') + "원, 안전마진가 : " + format(avg_safe_margin_price if hold_price > 0 else safe_margin_price, ',d') + "원 매매추적 처리", parse_mode='HTML')
                        else:
                            cb_bot.send_message(chat_id=cb_user_id, text="-" + nick + "-[" + cb_company + "] 매매추적 미처리")
                    finally:
                        thread_conn.close()

            except Exception as top_e:
                print(f"process_trail73 오류 [{nick}]: {top_e}")
                cb_bot.send_message(chat_id=cb_user_id, text="-" + nick + "-[" + cb_company + "] [매수자동등록 오류] " + str(top_e))

        query.edit_message_text(text="[" + cb_company + "] 주문 처리 중...")
        threads_t73 = []
        for nick in target_nicks:
            if nick is not None:
                ac_t = account(nick)
                t_acct_no = ac_t['acct_no']
                t_access_token = ac_t['access_token']
                t_app_key = ac_t['app_key']
                t_app_secret = ac_t['app_secret']
                t_nick = nick
            else:
                t_acct_no = ac_default['acct_no']
                t_access_token = ac_default['access_token']
                t_app_key = ac_default['app_key']
                t_app_secret = ac_default['app_secret']
                t_nick = arguments[1]
            t = threading.Thread(target=process_trail73, args=(t_nick, t_acct_no, t_access_token, t_app_key, t_app_secret))
            threads_t73.append(t)
            t.start()
        for t in threads_t73:
            t.join()

    elif command == "다시계산" and "trail73" in data_selected:
        menuNum = "73"
        selected_str = ", ".join(g_selected_accounts) if g_selected_accounts else "선택 없음(현재계좌)"
        query.edit_message_text(text="[선택계좌: " + selected_str + "]\n종목코드(종목명), 매수가(현재가:0), 이탈가(저가:0), 손절금액(제안:0)을 입력하세요.")

    elif command == "추적변경":
        try:
            with get_conn().cursor() as cur_tc:
                cur_tc.execute(f"""
                    SELECT DISTINCT code, name FROM {trail_table_name()}
                    WHERE trail_tp IN ('1', '2', 'L')
                    AND trail_day = prev_business_day_char(CURRENT_DATE)
                    AND basic_qty > 0
                    ORDER BY name
                """)
                tc_rows = cur_tc.fetchall()
            if tc_rows:
                tc_buttons = [
                    InlineKeyboardButton(name, callback_data=f"trail_change_{code}")
                    for code, name in tc_rows
                ]
                tc_back = [InlineKeyboardButton("◀ 뒤로가기", callback_data="menu,main_menu")]
                query.edit_message_text(
                    text="변경할 종목을 선택하세요:",
                    reply_markup=InlineKeyboardMarkup(build_menu(tc_buttons, 2, footer_buttons=tc_back))
                )
            else:
                query.edit_message_text(
                    text="추적 중인 종목이 없습니다.",
                    reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("◀ 뒤로가기", callback_data="menu,main_menu")]])
                )
        except Exception as e:
            query.edit_message_text(text=f"[추적변경] 오류: {str(e)}")

    elif command.startswith("acc_") and command.endswith("_back"):
        # 계좌 선택 뒤로가기: 직전 단계 화면으로 복귀 (직전 단계 콜백을 다시 실행)
        back_num = command.split("_")[1]
        menuNum = "0"
        back_parent = {
            "71": "menu,추적등록", "72": "menu,추적등록", "73": "menu,추적등록",
            "51N": f"corr_type_{g_corr_dvsn}",
            "52N": f"cncl_type_{g_cncl_dvsn}",
            "61B": "menu,예약주문", "61S": "rsv_type_sell",
            "62N": f"rsv_corr_type_{g_rsv_corr_dvsn}",
            "63N": f"rsv_cncl_type_{g_rsv_cncl_dvsn}",
            "01": "menu,보유종목_조회",
            "TRALL": "menu,잔고정리", "TRMAR": "menu,잔고정리",
            "HCHG": "menu,보유종목_교체",
            "SPB": "menu,분할매수", "SPS": "sps_back",
            "BCLN": "bcln_back",
            "MKTM": "menu,시장관리",
            "RBCL": "menu,반등정리",
        }.get(back_num)
        if back_parent:
            query.data = back_parent
            callback_get(update, context)
        elif back_num in ("TRNXT", "FB"):
            try:
                context.bot.delete_message(chat_id=query.message.chat_id, message_id=query.message.message_id)
            except Exception:
                query.edit_message_text(text="취소하였습니다.")
        else:
            query.edit_message_text(text="메뉴를 선택하세요", reply_markup=build_main_menu_markup())
        return

    elif command.startswith("acc_") and command.endswith("_all"):
        # 전체선택/해제: callback_data = "acc_{menu_num}_all"
        menu_num = command.split("_")[1]
        current_acc = arguments[1] if len(arguments) > 1 else ""
        extra = [current_acc] if current_acc and current_acc not in SELECTABLE_ACCOUNTS else []
        all_accounts = extra + SELECTABLE_ACCOUNTS
        all_checked = len(g_selected_accounts) == len(all_accounts) and all(a in g_selected_accounts for a in all_accounts)
        g_selected_accounts.clear()
        if not all_checked:
            g_selected_accounts.extend(all_accounts)
        show_account_selection_keyboard(query, menu_num)

    elif command.startswith("acc_") and command.endswith("_invest"):
        # 투자 계좌 일괄 선택/해제: callback_data = "acc_{menu_num}_invest"
        menu_num = command.split("_")[1]
        invest_checked = len(g_selected_accounts) == len(INVEST_ACCOUNTS) and all(a in g_selected_accounts for a in INVEST_ACCOUNTS)
        g_selected_accounts.clear()
        if not invest_checked:
            g_selected_accounts.extend(INVEST_ACCOUNTS)
        show_account_selection_keyboard(query, menu_num)

    elif command.startswith("acc_") and command.endswith("_trading"):
        # 매매 계좌 일괄 선택/해제: callback_data = "acc_{menu_num}_trading"
        menu_num = command.split("_")[1]
        trading_checked = len(g_selected_accounts) == len(TRADING_ACCOUNTS) and all(a in g_selected_accounts for a in TRADING_ACCOUNTS)
        g_selected_accounts.clear()
        if not trading_checked:
            g_selected_accounts.extend(TRADING_ACCOUNTS)
        show_account_selection_keyboard(query, menu_num)

    elif command.startswith("acc_") and "_t_" in command:
        # 계좌 토글: callback_data = "acc_{menu_num}_t_{account_name}"
        parts = command.split("_t_", 1)
        account_name = parts[1]
        menu_num = parts[0].split("_", 1)[1]
        if account_name in g_selected_accounts:
            g_selected_accounts.remove(account_name)
        else:
            g_selected_accounts.append(account_name)
        show_account_selection_keyboard(query, menu_num)

    elif command.startswith("acc_") and command.endswith("_confirm"):
        # 계좌 선택 확인: callback_data = "acc_{menu_num}_confirm"
        menu_num = command.split("_")[1]
        menuNum = menu_num
        # 신호 버튼 경유 시 종목 컨텍스트와 신호값 힌트를 포함한 텍스트 입력 프롬프트 표시
        if menu_num == "71" and _trail71_from_signal:
            _trail71_from_signal = False
            selected_str = ", ".join(g_selected_accounts) if g_selected_accounts else "선택 없음(현재계좌)"
            stock_prefix = f"{g_trail71_company}(<code>{g_trail71_code}</code>)" if g_trail71_company else ""
            hint = f"{g_trail71_code},{g_trail71_buy_price},{g_trail71_loss_price},{g_trail71_amt_buy_amt},{g_trail71_amt_buy_amt-g_trail71_item_loss_sum}"
            query.edit_message_text(
                text=f"[선택계좌: {selected_str}]\n{stock_prefix}, 매수가(현재가:0), 이탈가(저가:0), 매수금액, 손절금액(제안:0)을 입력하세요.\n참고: {hint}",
                parse_mode='HTML'
            )
            return
        prompt_texts = {
            "01": "매도가(현재가:0, 보유단가 기준:숫자%), 매도율(%)을 입력하세요.",
            "02": "수정할 가격 값을 입력하세요. (숫자만 입력)",
            "03": "매도가를 입력하세요. (현재가:0)",
            "21": "종목코드(종목명), 매수가(현재가:0), 이탈가(저가:0), 매수금액, 손절금액(제안:0)을 입력하세요.",
            "71": "종목코드(종목명), 매수가(현재가:0), 이탈가(저가:0), 매수금액, 손절금액(제안:0)을 입력하세요.",
            "72": "종목코드(종목명), 이탈가(현재가:0), 목표가(보유단가5% 또는 현재가5%:0), 최종이탈가(저가:0), 매도비율(취소:0)을 입력하세요.",
            "73": "종목코드(종목명), 매수가(현재가:0), 이탈가(저가:0), 손절금액(제안:0)을 입력하세요.",
        }
        selected_str = ", ".join(g_selected_accounts) if g_selected_accounts else "선택 없음(현재계좌)"
        prompt = prompt_texts.get(menu_num, "입력하세요.")
        if menu_num == "52N":
            # 주문취소 — 입력 불필요, 즉시 실행
            cn_code    = g_cncl_code
            cn_company = g_cncl_company
            cn_dvsn    = g_cncl_dvsn
            cn_label   = "매도" if cn_dvsn == "01" else "매수"
            selected_str = ", ".join(g_selected_accounts) if g_selected_accounts else "선택 없음(현재계좌)"
            query.edit_message_text(text=f"[{cn_label}] [{cn_company}({cn_code})] 주문취소 처리 중...")
            target_nicks_cn = g_selected_accounts[:] if g_selected_accounts else [None]

            def process_nick_52n(nick, t_acct_no, t_access_token, t_app_key, t_app_secret):
                t_nick_label = nick if nick else arguments[1]
                try:
                    output_52n = daily_order_complete(
                        t_access_token, t_app_key, t_app_secret, t_acct_no, cn_code, "", cn_dvsn
                    )
                    if not output_52n:
                        context.bot.send_message(chat_id=query.message.chat_id,
                            text=f"-{t_nick_label}-[{cn_company}] {cn_label} 미체결 주문 없음")
                        return
                    tdf_52n = pd.DataFrame(output_52n)
                    tdf_52n = tdf_52n[(tdf_52n['rmn_qty'].astype(int) > 0) & (tdf_52n['cncl_yn'] != 'Y')]
                    if tdf_52n.empty:
                        context.bot.send_message(chat_id=query.message.chat_id,
                            text=f"-{t_nick_label}-[{cn_company}] {cn_label} 미체결 주문 없음")
                        return
                    for _, row in tdf_52n.iterrows():
                        order_no     = row['odno']
                        ord_price    = int(row['ord_unpr'])
                        ord_qty      = int(row['ord_qty'])
                        try:
                            # excg_id 미지정 → order_cancel_revice 내부에서 시간대 기준(08:00~08:50 NXT) 자동 결정
                            c_52n = order_cancel_revice(
                                t_access_token, t_app_key, t_app_secret, t_acct_no,
                                "02", order_no, "0", "0"
                            )
                            if c_52n is not None and c_52n['ODNO'] != "":
                                context.bot.send_message(
                                    chat_id=query.message.chat_id,
                                    text=(f"-{t_nick_label}-[{cn_company}(<code>{cn_code}</code>)] "
                                          f"{cn_label} 주문취소 완료 "
                                          f"{format(ord_price, ',')}원 {format(ord_qty, ',')}주 "
                                          f"주문번호:<code>{str(int(c_52n['ODNO']))}</code>"),
                                    parse_mode='HTML'
                                )
                                try:
                                    tbl_52n = trail_table_name()
                                    with get_conn().cursor() as cur_52n:
                                        cur_52n.execute(f"""
                                            UPDATE {tbl_52n} SET trail_tp = %s, mod_dt = %s
                                            WHERE acct_no = %s AND code = %s
                                            AND trail_day = %s AND order_no = %s
                                        """, ("C", datetime.now(), t_acct_no, cn_code,
                                              datetime.now().strftime("%Y%m%d"), str(int(order_no))))
                                        get_conn().commit()
                                except Exception:
                                    pass
                            else:
                                context.bot.send_message(chat_id=query.message.chat_id,
                                    text=f"-{t_nick_label}-[{cn_company}] {cn_label} 주문취소 실패")
                        except Exception as e:
                            context.bot.send_message(chat_id=query.message.chat_id,
                                text=f"-{t_nick_label}-[{cn_company}] {cn_label} 주문취소 오류: {str(e)}")
                except Exception as e:
                    context.bot.send_message(chat_id=query.message.chat_id,
                        text=f"-{t_nick_label}-[{cn_company}] 주문체결 조회 오류: {str(e)}")

            threads_52n = []
            for nick in target_nicks_cn:
                if nick is not None:
                    try:
                        ac_52n = account(nick)
                    except Exception as e:
                        context.bot.send_message(chat_id=query.message.chat_id,
                            text=f"-{nick}- 계좌조회 오류: {str(e)}")
                        continue
                    t_acct_52n = ac_52n['acct_no']
                    t_tok_52n  = ac_52n['access_token']
                    t_key_52n  = ac_52n['app_key']
                    t_sec_52n  = ac_52n['app_secret']
                else:
                    try:
                        ac_52n_def = account(arguments[1])
                    except Exception as e:
                        context.bot.send_message(chat_id=query.message.chat_id,
                            text=f"계좌조회 오류: {str(e)}")
                        continue
                    t_acct_52n = ac_52n_def['acct_no']
                    t_tok_52n  = ac_52n_def['access_token']
                    t_key_52n  = ac_52n_def['app_key']
                    t_sec_52n  = ac_52n_def['app_secret']
                t = threading.Thread(target=process_nick_52n,
                                     args=(nick, t_acct_52n, t_tok_52n, t_key_52n, t_sec_52n))
                threads_52n.append(t)
                t.start()
                time.sleep(0.5)
            for t in threads_52n:
                t.join()
            menuNum = "0"
            return

        elif menu_num == "63N":
            # 예약취소 — 입력 불필요, 즉시 실행
            cn63_code  = g_rsv_cncl_code
            cn63_name  = g_rsv_cncl_name
            cn63_dvsn  = g_rsv_cncl_dvsn
            cn63_label = "매도" if cn63_dvsn == "01" else "매수"
            query.edit_message_text(text=f"[{cn63_label}예약] [{cn63_name}({cn63_code})] 예약취소 처리 중...")
            target_nicks_63n = g_selected_accounts[:] if g_selected_accounts else [None]

            def process_nick_63n(nick, t_acct_no, t_access_token, t_app_key, t_app_secret):
                t_nick_label = nick if nick else arguments[1]
                now_63n = datetime.now()
                t_start_63n = (now_63n + timedelta(days=1)).strftime("%Y%m%d") if now_63n > now_63n.replace(hour=15, minute=40, second=0, microsecond=0) else now_63n.strftime("%Y%m%d")
                t_end_63n   = (now_63n + relativedelta(months=1)).strftime("%Y%m%d")
                t_end_63n   = get_previous_business_day(t_end_63n)
                try:
                    output_63n = order_reserve_complete(t_access_token, t_app_key, t_app_secret, t_start_63n, t_end_63n, str(t_acct_no), "")
                    if not output_63n:
                        context.bot.send_message(chat_id=query.message.chat_id,
                            text=f"-{t_nick_label}-[{cn63_name}] {cn63_label} 예약정보 없음")
                        return
                    df_63n = pd.DataFrame(output_63n)
                    matched_63n = df_63n[(df_63n['pdno'] == cn63_code) & (df_63n['sll_buy_dvsn_cd'] == cn63_dvsn) & (df_63n['cncl_ord_dt'] == "")]
                    if matched_63n.empty:
                        context.bot.send_message(chat_id=query.message.chat_id,
                            text=f"-{t_nick_label}-[{cn63_name}] {cn63_label} 취소 가능한 예약주문 없음")
                        return
                    for _, row in matched_63n.iterrows():
                        rsvn_seq_63n = str(int(row['rsvn_ord_seq']))
                        rsvn_qty_63n = int(row['ord_rsvn_qty'])
                        rsvn_price_63n = int(row['ord_rsvn_unpr'])
                        sll_buy_cd_63n = row['sll_buy_dvsn_cd']
                        rsvn_end_dt_63n = row['rsvn_end_dt']
                        try:
                            rsv_cncl_result = order_reserve_cancel_revice(
                                t_access_token, t_app_key, t_app_secret,
                                str(t_acct_no), "02",
                                cn63_code, str(rsvn_qty_63n), str(rsvn_price_63n),
                                sll_buy_cd_63n, "01" if rsvn_price_63n == 0 else "00",
                                rsvn_end_dt_63n, rsvn_seq_63n
                            )
                            if rsv_cncl_result and rsv_cncl_result.get('NRML_PRCS_YN', '') == 'Y':
                                if sll_buy_cd_63n == '01':
                                    thread_conn_63n = db.connect(conn_string)
                                    try:
                                        with thread_conn_63n.cursor() as cur_rsv_63n:
                                            cur_rsv_63n.execute("""
                                                UPDATE "stockBalance_stock_balance"
                                                SET reserve_price = NULL, reserve_qty = NULL, reserve_date = NULL
                                                WHERE acct_no = %s AND code = %s
                                            """, (t_acct_no, cn63_code))
                                        thread_conn_63n.commit()
                                    except Exception as e:
                                        thread_conn_63n.rollback()
                                        context.bot.send_message(chat_id=query.message.chat_id,
                                            text=f"-{t_nick_label}- 예약정보 초기화 오류: {str(e)}")
                                    finally:
                                        thread_conn_63n.close()
                                context.bot.send_message(
                                    chat_id=query.message.chat_id,
                                    text=(f"-{t_nick_label}-[{cn63_name}(<code>{cn63_code}</code>)] "
                                          f"{cn63_label} 예약취소 완료 | 예약번호: {rsvn_seq_63n} | "
                                          f"{format(rsvn_price_63n, ',d')}원 | {format(rsvn_qty_63n, ',d')}주"),
                                    parse_mode='HTML'
                                )
                            else:
                                context.bot.send_message(chat_id=query.message.chat_id,
                                    text=f"-{t_nick_label}-[{cn63_name}] 예약번호:{rsvn_seq_63n} 예약취소 실패")
                        except Exception as e:
                            context.bot.send_message(chat_id=query.message.chat_id,
                                text=f"-{t_nick_label}-[{cn63_name}(<code>{cn63_code}</code>)] 예약취소 오류: {str(e)}",
                                parse_mode='HTML')
                except Exception as e:
                    context.bot.send_message(chat_id=query.message.chat_id,
                        text=f"-{t_nick_label}-[{cn63_name}] 예약조회 오류: {str(e)}")

            threads_63n = []
            for nick in target_nicks_63n:
                if nick is not None:
                    try:
                        ac_63n = account(nick)
                    except Exception as e:
                        context.bot.send_message(chat_id=query.message.chat_id,
                            text=f"-{nick}- 계좌조회 오류: {str(e)}")
                        continue
                    t_acct_63n = ac_63n['acct_no']
                    t_tok_63n  = ac_63n['access_token']
                    t_key_63n  = ac_63n['app_key']
                    t_sec_63n  = ac_63n['app_secret']
                else:
                    try:
                        ac_63n_def = account(arguments[1])
                    except Exception as e:
                        context.bot.send_message(chat_id=query.message.chat_id,
                            text=f"계좌조회 오류: {str(e)}")
                        continue
                    t_acct_63n = ac_63n_def['acct_no']
                    t_tok_63n  = ac_63n_def['access_token']
                    t_key_63n  = ac_63n_def['app_key']
                    t_sec_63n  = ac_63n_def['app_secret']
                t = threading.Thread(target=process_nick_63n,
                                     args=(nick, t_acct_63n, t_tok_63n, t_key_63n, t_sec_63n))
                threads_63n.append(t)
                t.start()
                time.sleep(0.5)
            for t in threads_63n:
                t.join()
            menuNum = "0"
            return

        elif menu_num == "TRALL":
            # 트레이딩 전체 — 입력 불필요, 즉시 실행
            query.edit_message_text(text="[트레이딩 전체] 매도 처리 중...")
            target_nicks_ta = g_selected_accounts[:] if g_selected_accounts else [None]

            def process_nick_ta(nick, t_acct_no, t_access_token, t_app_key, t_app_secret):
                t_nick_label = nick if nick else arguments[1]
                try:
                    with get_conn().cursor() as cur_ta:
                        cur_ta.execute(
                            """SELECT code FROM public."stockBalance_stock_balance"
                               WHERE proc_yn = 'Y' AND (trading_plan IS NULL OR trading_plan NOT IN ('i'))
                               AND acct_no = %s""",
                            (str(t_acct_no),)
                        )
                        ta_codes = [row[0] for row in cur_ta.fetchall()]
                except Exception as e:
                    context.bot.send_message(chat_id=query.message.chat_id,
                        text=f"-{t_nick_label}- [트레이딩 전체] 대상종목 조회 오류: {str(e)}")
                    return

                if not ta_codes:
                    context.bot.send_message(chat_id=query.message.chat_id,
                        text=f"-{t_nick_label}- [트레이딩 전체] 매도 대상 종목이 없습니다.")
                    return

                # 매도 주문 전 대상종목별 기존 미체결 매도주문 취소
                for ta_code in ta_codes:
                    try:
                        order_cancel_proc(t_access_token, t_app_key, t_app_secret, str(t_acct_no), ta_code, '01')
                        time.sleep(0.3)
                    except Exception as e:
                        context.bot.send_message(chat_id=query.message.chat_id,
                            text=f"-{t_nick_label}-[트레이딩 전체][{ta_code}] 기존 매도주문 취소 오류: {str(e)}")
                time.sleep(0.5)  # 취소분이 주문가능수량에 반영되도록 대기

                try:
                    e_ta = stock_balance(t_access_token, t_app_key, t_app_secret, str(t_acct_no), "")
                except Exception as e:
                    context.bot.send_message(chat_id=query.message.chat_id,
                        text=f"-{t_nick_label}- [트레이딩 전체] 잔고 조회 오류: {str(e)}")
                    return

                for ta_code in ta_codes:
                    ta_qty = 0
                    ta_name = ta_code
                    for j, _ in enumerate(e_ta.index):
                        if e_ta['pdno'][j] == ta_code:
                            ta_qty = int(e_ta['ord_psbl_qty'][j])
                            ta_name = e_ta['prdt_name'][j]
                            break
                    if ta_qty <= 0:
                        continue
                    try:
                        time.sleep(0.3)  # 초당 3건 이하로 제한
                        ap_ta = inquire_price(t_access_token, t_app_key, t_app_secret, ta_code)
                        ta_price = int(ap_ta['stck_prpr'])
                        ta_price = round_to_valid_price(ta_price, get_tick_size(ta_price))
                        c_ord_ta = order_cash(False, t_access_token, t_app_key, t_app_secret,
                                              str(t_acct_no), ta_code, "00", str(ta_qty), str(ta_price))
                        if c_ord_ta is not None and c_ord_ta['ODNO'] != "":
                            context.bot.send_message(
                                chat_id=query.message.chat_id,
                                text=(f"-{t_nick_label}-[트레이딩 전체][{ta_name}(<code>{ta_code}</code>)] "
                                      f"현재가매도 주문 완료 | 가격: {format(ta_price, ',d')}원 | "
                                      f"수량: {format(ta_qty, ',d')}주 | 주문번호: <code>{str(int(c_ord_ta['ODNO']))}</code>"),
                                parse_mode='HTML'
                            )
                            time.sleep(0.5)
                            order_info = fetch_order_complete_info(t_access_token, t_app_key, t_app_secret,
                                                                    str(t_acct_no), ta_code, c_ord_ta['ODNO'])
                            if order_info is not None:
                                # 트레이딩 전체는 항상 보유수량 전량 매도
                                updated, new_tp = update_trading_trail_after_sell(
                                    t_acct_no, ta_code, ta_qty, ta_qty, order_info
                                )
                                if updated > 0:
                                    context.bot.send_message(chat_id=query.message.chat_id,
                                        text=f"-{t_nick_label}-[{ta_name}] 매매추적정보 전량매도 갱신 {updated}건")
                        else:
                            context.bot.send_message(chat_id=query.message.chat_id,
                                text=f"-{t_nick_label}-[트레이딩 전체][{ta_name}({ta_code})] 매도 주문 실패")
                    except Exception as e:
                        context.bot.send_message(chat_id=query.message.chat_id,
                            text=f"-{t_nick_label}-[트레이딩 전체][{ta_name}({ta_code})] 매도 오류: {str(e)}")

            threads_ta = []
            for nick in target_nicks_ta:
                if nick is not None:
                    try:
                        ac_ta = account(nick)
                    except Exception as e:
                        context.bot.send_message(chat_id=query.message.chat_id,
                            text=f"-{nick}- 계좌조회 오류: {str(e)}")
                        continue
                    t_acct_ta = ac_ta['acct_no']
                    t_tok_ta  = ac_ta['access_token']
                    t_key_ta  = ac_ta['app_key']
                    t_sec_ta  = ac_ta['app_secret']
                else:
                    try:
                        ac_ta_def = account(arguments[1])
                    except Exception as e:
                        context.bot.send_message(chat_id=query.message.chat_id,
                            text=f"계좌조회 오류: {str(e)}")
                        continue
                    t_acct_ta = ac_ta_def['acct_no']
                    t_tok_ta  = ac_ta_def['access_token']
                    t_key_ta  = ac_ta_def['app_key']
                    t_sec_ta  = ac_ta_def['app_secret']
                t = threading.Thread(target=process_nick_ta,
                                     args=(nick, t_acct_ta, t_tok_ta, t_key_ta, t_sec_ta))
                threads_ta.append(t)
                t.start()
                time.sleep(0.5)
            for t in threads_ta:
                t.join()
            menuNum = "0"
            return

        elif menu_num == "TRMAR":
            # 트레이딩 시장 — 계좌별 현금전환 필요금액 산정 후 매도 종목 선택 버튼 표시
            query.edit_message_text(text="[트레이딩 시장] 현금전환 필요금액 산정 중...")
            target_nicks_tm = g_selected_accounts[:] if g_selected_accounts else [None]

            def process_nick_tm(nick, t_acct_no, t_access_token, t_app_key, t_app_secret):
                t_nick_label = nick if nick else arguments[1]
                try:
                    with get_conn().cursor() as cur_tm:
                        cur_tm.execute("""
                            SELECT SUM(A.eval_sum) AS total_eval,
                                   LEAST((20000000 - SUM(A.eval_sum)),
                                         (SELECT prvs_rcdl_excc_amt FROM public."stockFundMng_stock_fund_mng" WHERE acct_no = MAX(A.acct_no))) AS trading_cash,
                                   (SELECT market_ratio FROM public."stockFundMng_stock_fund_mng" WHERE acct_no = MAX(A.acct_no)) AS market_ratio
                            FROM "stockBalance_stock_balance" A
                            WHERE acct_no = %s
                              AND proc_yn = 'Y'
                              AND (trading_plan = 'h' OR trading_plan IS NULL)
                              AND COALESCE(eval_sum, 0) > 0
                        """, (str(t_acct_no),))
                        tm_row = cur_tm.fetchone()
                except Exception as e:
                    context.bot.send_message(chat_id=query.message.chat_id,
                        text=f"-{t_nick_label}- [트레이딩 시장] 필요금액 조회 오류: {str(e)}")
                    return

                total_eval_tm   = int(tm_row[0]) if tm_row and tm_row[0] is not None else 0
                trading_cash_tm = int(tm_row[1]) if tm_row and tm_row[1] is not None else None
                market_ratio_tm = float(tm_row[2]) if tm_row and tm_row[2] is not None else None
                if market_ratio_tm is None or trading_cash_tm is None:
                    context.bot.send_message(chat_id=query.message.chat_id,
                        text=f"-{t_nick_label}- [트레이딩 시장] 시장비율/현금 정보 없음")
                    return

                need_cash_tm = int(max(0, total_eval_tm - (total_eval_tm + trading_cash_tm) * market_ratio_tm / 100))
                if need_cash_tm <= 0:
                    context.bot.send_message(chat_id=query.message.chat_id,
                        text=f"-{t_nick_label}- [트레이딩 시장] 현금전환 필요금액 없음")
                    return

                try:
                    with get_conn().cursor() as cur_tmc:
                        cur_tmc.execute(
                            """SELECT code FROM public."stockBalance_stock_balance"
                               WHERE proc_yn = 'Y' AND (trading_plan IS NULL OR trading_plan NOT IN ('i'))
                               AND acct_no = %s""",
                            (str(t_acct_no),)
                        )
                        tm_codes = [row[0] for row in cur_tmc.fetchall()]
                except Exception as e:
                    context.bot.send_message(chat_id=query.message.chat_id,
                        text=f"-{t_nick_label}- [트레이딩 시장] 대상종목 조회 오류: {str(e)}")
                    return

                if not tm_codes:
                    context.bot.send_message(chat_id=query.message.chat_id,
                        text=f"-{t_nick_label}- [트레이딩 시장] 매도 대상 종목이 없습니다.")
                    return

                try:
                    e_tm = stock_balance(t_access_token, t_app_key, t_app_secret, str(t_acct_no), "")
                except Exception as e:
                    context.bot.send_message(chat_id=query.message.chat_id,
                        text=f"-{t_nick_label}- [트레이딩 시장] 잔고 조회 오류: {str(e)}")
                    return

                tm_candidates = []
                for tm_code in tm_codes:
                    tm_avail = 0
                    tm_name = tm_code
                    for j, _ in enumerate(e_tm.index):
                        if e_tm['pdno'][j] == tm_code:
                            tm_avail = int(e_tm['ord_psbl_qty'][j])
                            tm_name = e_tm['prdt_name'][j]
                            break
                    if tm_avail <= 0:
                        continue
                    try:
                        time.sleep(0.3)  # 초당 3건 이하로 제한
                        ap_tm = inquire_price(t_access_token, t_app_key, t_app_secret, tm_code)
                        tm_price = int(ap_tm['stck_prpr'])
                        tm_mktcap = int(str(ap_tm['hts_avls']).replace(',', ''))
                    except Exception:
                        continue
                    if tm_price <= 0:
                        continue
                    tm_candidates.append((tm_code, tm_name, tm_avail, tm_price, tm_mktcap))

                # 시가총액 낮은 종목부터 매도 대상 우선순위 부여
                tm_candidates.sort(key=lambda c: c[4])

                tm_buttons = []
                tm_remain = need_cash_tm
                for tm_code, tm_name, tm_avail, tm_price, tm_mktcap in tm_candidates:
                    if tm_remain <= 0:
                        break
                    tm_qty = min(tm_avail, math.ceil(tm_remain / tm_price))
                    if tm_qty <= 0:
                        continue
                    tm_buttons.append(
                        InlineKeyboardButton(
                            f"{tm_name}({tm_price:,}원 * {format(tm_qty, ',d')}주 = {tm_price*tm_qty:,}원)",
                            callback_data=f"tm_sell:{t_nick_label}:{tm_code}:{tm_qty}"
                        )
                    )
                    tm_remain -= tm_qty * tm_price

                if not tm_buttons:
                    context.bot.send_message(chat_id=query.message.chat_id,
                        text=f"-{t_nick_label}- [트레이딩 시장] 매도 가능 종목이 없습니다. (필요금액:{format(need_cash_tm, ',d')}원)")
                    return

                context.bot.send_message(
                    chat_id=query.message.chat_id,
                    text=f"-{t_nick_label}- [트레이딩 시장] 현금전환 필요금액: {format(need_cash_tm, ',d')}원\n매도할 종목을 선택하세요:",
                    reply_markup=InlineKeyboardMarkup(build_menu(
                        tm_buttons, 1,
                        footer_buttons=[InlineKeyboardButton("◀ 뒤로가기", callback_data="tm_back")]))
                )

            threads_tm = []
            for nick in target_nicks_tm:
                if nick is not None:
                    try:
                        ac_tm = account(nick)
                    except Exception as e:
                        context.bot.send_message(chat_id=query.message.chat_id,
                            text=f"-{nick}- 계좌조회 오류: {str(e)}")
                        continue
                    t_acct_tm = ac_tm['acct_no']
                    t_tok_tm  = ac_tm['access_token']
                    t_key_tm  = ac_tm['app_key']
                    t_sec_tm  = ac_tm['app_secret']
                else:
                    try:
                        ac_tm_def = account(arguments[1])
                    except Exception as e:
                        context.bot.send_message(chat_id=query.message.chat_id,
                            text=f"계좌조회 오류: {str(e)}")
                        continue
                    t_acct_tm = ac_tm_def['acct_no']
                    t_tok_tm  = ac_tm_def['access_token']
                    t_key_tm  = ac_tm_def['app_key']
                    t_sec_tm  = ac_tm_def['app_secret']
                t = threading.Thread(target=process_nick_tm,
                                     args=(nick, t_acct_tm, t_tok_tm, t_key_tm, t_sec_tm))
                threads_tm.append(t)
                t.start()
                time.sleep(0.5)
            for t in threads_tm:
                t.join()
            menuNum = "0"
            return

        elif menu_num == "51N":
            menuNum = "51N"
            selected_str = ", ".join(g_selected_accounts) if g_selected_accounts else "선택 없음(현재계좌)"
            dvsn_label = "매도" if g_corr_dvsn == "01" else "매수"
            query.edit_message_text(
                text=(f"[선택계좌: {selected_str}]\n"
                      f"[{g_corr_company}({g_corr_code})] {dvsn_label} 정정가(현재가:0)를 입력하세요.")
            )
        elif menu_num == "FB":
            menuNum = "FB"
            query.edit_message_text(
                text=(f"[선택계좌: {selected_str}]\n"
                      f"[{g_fibo_name}({g_fibo_code})] 고가(자동:0), 저가(자동:0), 매도비율(1~100)을 입력하세요.\n"
                      f"(0 입력 시 최근 1개월 일봉 고가/저가 자동 적용)")
            )
        elif menu_num == "61B":
            menuNum = "61B"
            query.edit_message_text(
                text=(f"[선택계좌: {selected_str}]\n"
                      f"종목코드, 매수가(현재가:0), 매수금액(원), 예약종료일(YYYYMMDD, 생략시 30일후)을 입력하세요.\n")
            )
        elif menu_num == "61S":
            menuNum = "61S"
            query.edit_message_text(
                text=(f"[선택계좌: {selected_str}]\n"
                      f"[{g_rsv_sell_name}({g_rsv_sell_code})] "
                      f"매도가(현재가:0), 매도비율(%), 예약종료일(YYYYMMDD, 생략시 30일후)을 입력하세요.\n")
            )
        elif menu_num == "62N":
            menuNum = "62N"
            rc_label = "매도" if g_rsv_corr_dvsn == "01" else "매수"
            query.edit_message_text(
                text=(f"[선택계좌: {selected_str}]\n"
                      f"[{g_rsv_corr_name}({g_rsv_corr_code})] {rc_label} 예약정정\n"
                      f"정정가(현재가:0), 예약종료일(YYYYMMDD, 생략시 30일후)을 입력하세요.\n")
            )
        elif menu_num == "01" and g_holding_sell_name:
            stock_prefix = f"[{g_holding_sell_name}(<code>{g_holding_sell_code}</code>)] "
            query.edit_message_text(
                text=f"[선택계좌: {selected_str}]\n{stock_prefix}{prompt}",
                parse_mode='HTML'
            )
        elif menu_num == "HCHG":
            # 보유종목 교체 — 보유종목은 이전 단계에서 이미 선택됨 → 매도/매수 조건 입력 프롬프트
            menuNum = "HCHG"
            query.edit_message_text(
                text=(f"[선택계좌: {selected_str}]\n"
                      f"[{g_hchg_name}(<code>{g_hchg_code}</code>)] 보유종목 매도 후 대체매수\n"
                      f"매도단가(현재가:0), 매도비율(전체:100), 매수종목명/코드(미매수:0), 매수단가(현재가:0)를 입력하세요."),
                parse_mode='HTML'
            )
        elif menu_num == "MKTM":
            # 시장관리 — 시장흐름(상승/하락/패턴) 선택 버튼 표시
            menuNum = "0"
            mktm_buttons = [
                InlineKeyboardButton("시장상승", callback_data="mktm_lv:1"),
                InlineKeyboardButton("시장하락", callback_data="mktm_lv:2"),
                InlineKeyboardButton("시장패턴", callback_data="mktm_lv:3"),
            ]
            query.edit_message_text(
                text=f"[선택계좌: {selected_str}]\n시장흐름을 선택하세요:",
                reply_markup=InlineKeyboardMarkup(build_menu(
                    mktm_buttons, 1,
                    footer_buttons=[InlineKeyboardButton("◀ 뒤로가기", callback_data="mktm_back")]))
            )
        elif menu_num == "BCLN":
            # 현재가 정리 — 선택 종목 확인 후 매도비율 입력 프롬프트
            menuNum = "BCLN"
            bc_names = ", ".join(g_bcln_sel.values())
            query.edit_message_text(
                text=(f"[선택계좌: {selected_str}]\n"
                      f"[현재가 정리] 대상종목({len(g_bcln_sel)}건): {bc_names}\n"
                      f"매도비율(1~100, 전량:100)을 입력하세요.\n"
                      f"(종목별 기존 미체결 매도주문 취소 후 현재가로 매도합니다)")
            )
        elif menu_num == "RBCL":
            # 물타기 정리 — 계좌별 평단가·물타기금액·주문가능수량 미리보기 후 매도단가, 매도금액 입력 프롬프트
            menuNum = "RBCL"
            rb_code, rb_name = g_rbcl.get("code"), g_rbcl.get("name")
            if not rb_code:
                menuNum = "0"
                query.edit_message_text(text="[물타기 정리] 세션 정보가 없습니다. 메뉴를 다시 시작해 주세요.")
                return
            query.edit_message_text(text=f"[물타기 정리] {rb_name}({rb_code}) 계좌별 물타기금액 조회 중...")
            rb_lines = []
            for nick in (g_selected_accounts[:] if g_selected_accounts else [None]):
                label = nick if nick else arguments[1]
                try:
                    ac_rp = account(nick) if nick else account(arguments[1])
                    bal_rp = stock_balance(ac_rp['access_token'], ac_rp['app_key'], ac_rp['app_secret'], ac_rp['acct_no'], "")
                    p = rbcl_plan(ac_rp['acct_no'], rb_code, rb_name, bal_rp)
                    if "hldg" not in p:
                        rb_lines.append(f"  -{label}- {p['reason']}")
                    else:
                        avgdown_txt = (f"매입 {format(p['pchs_amt'], ',d')}원 - 최초 {format(p['init_amt'], ',d')}원"
                                       f" = 물타기금액 {format(p['avgdown_amt'], ',d')}원" if p['lot_match']
                                       else f"이력불일치(이력 {format(p['lot_qty'], ',d')}주)")
                        rb_lines.append(
                            f"  -{label}- 매수단가 {format(round(p['avg']), ',d')}원(0:{format(p['price'], ',d')}원) → {avgdown_txt}")
                except Exception as e:
                    rb_lines.append(f"  -{label}- 조회 오류: {html.escape(str(e))}")
                time.sleep(0.2)
            context.bot.send_message(
                chat_id=query.message.chat_id,
                text=(f"[선택계좌: {selected_str}]\n"
                      f"[물타기 정리] {html.escape(rb_name)}(<code>{rb_code}</code>)\n" + "\n".join(rb_lines) + "\n"
                      f"매도단가(0:매수단가), 매도금액(0:물타기금액)을 입력하세요.\n"
                      f"(종목별 기존 미체결 매도주문 취소 후 계좌별 주문가능수량 이내로 매도)"),
                parse_mode='HTML'
            )
        elif menu_num == "SPS":
            # 분할매도 — 대상종목 확인 후 전체 매도비율·분할 횟수 입력 프롬프트
            menuNum = "SPS"
            query.edit_message_text(
                text=(f"[선택계좌: {selected_str}]\n"
                      f"[분할매도] 대상종목({len(g_sps_sel)}건): {', '.join(g_sps_sel.values())}\n"
                      f"전체 매도비율(1~100), 분할 매도 횟수(2~20)를 입력하세요. 예) 100,3\n"
                      f"(종목별 기존 미체결 매도주문은 취소 후 진행합니다)")
            )
        elif menu_num == "SPB":
            # 분할매수 — 차수 선택 버튼 표시
            menuNum = "0"
            sp_is_buy = menu_num == "SPB"
            sp_word = "매수" if sp_is_buy else "매도"
            head = f"[선택계좌: {selected_str}]\n[{g_split_company}(<code>{g_split_code}</code>)] "
            sp_all_blocked = False
            if sp_is_buy:
                # 전체 매수금액 기준 계좌별 매수가능금액 한도 체크 (한도 초과 계좌는 분할매수에서 제외)
                g_split_blocked.clear()
                lines = []
                sp_acct_nicks = g_selected_accounts[:] if g_selected_accounts else [None]
                for nick in sp_acct_nicks:
                    label = nick if nick else arguments[1]
                    try:
                        ac_x = account(nick) if nick else account(arguments[1])
                        psbl_x = int(inquire_psbl_order(ac_x['access_token'], ac_x['app_key'], ac_x['app_secret'], ac_x['acct_no']))
                        if psbl_x >= g_split_total:
                            lines.append(f"  {label}: 매수가능 {format(psbl_x, ',d')}원 ≥ 전체 {format(g_split_total, ',d')}원 (가능)")
                        else:
                            g_split_blocked.add(label)
                            lines.append(f"  {label}: 매수가능 {format(psbl_x, ',d')}원 < 전체 {format(g_split_total, ',d')}원 (한도 초과 → 제외)")
                    except Exception as e:
                        g_split_blocked.add(label)
                        lines.append(f"  {label}: 매수가능금액 조회 오류 → 제외 ({str(e)})")
                    time.sleep(0.3)
                sp_all_blocked = len(g_split_blocked) >= len(sp_acct_nicks)
                head += (f"전체 {format(g_split_total, ',d')}원 / {g_split_count}회 분할 "
                         f"(회당 {format(g_split_total // g_split_count, ',d')}원)\n" + "\n".join(lines))
            sp_btns = [] if sp_all_blocked else [
                InlineKeyboardButton(f"{i}차 {sp_word}", callback_data=f"split_{'buy' if sp_is_buy else 'sell'}:{g_split_code}:{i}")
                for i in range(1, g_split_count + 1)]
            sp_rows = build_menu(sp_btns, 2)
            sp_rows.append([InlineKeyboardButton("뒤로가기", callback_data=f"split_back:{menu_num}")])
            query.edit_message_text(text=head + ("\n매수 가능한 계좌가 없습니다." if sp_all_blocked else f"\n{sp_word}할 차수를 선택하세요:"),
                                    reply_markup=InlineKeyboardMarkup(sp_rows), parse_mode='HTML')
        elif menu_num == "TRNXT":
            # 매매추적 AFTER 등록 — 선택계좌 각각에 대해 잔고 조회 후 trading_trail_nxt 등록
            menuNum = "0"
            trnxt_code = g_trnxt_code
            trnxt_trail_day = g_trnxt_trail_day
            trnxt_user_id = query.message.chat_id
            query.edit_message_text(text="[매매추적 NXT] 등록 처리 중...")

            def process_nick_trnxt(nick, t_acct_no, t_access_token, t_app_key, t_app_secret):
                t_nick_label = nick if nick else arguments[1]
                try:
                    c = stock_balance(t_access_token, t_app_key, t_app_secret, str(t_acct_no), "")

                    balance_rows = []
                    if c is not None:
                        for i in range(len(c)):
                            if c['pdno'][i] == trnxt_code and int(c['hldg_qty'][i]) > 0:
                                balance_rows.append((
                                    int(t_acct_no),  # trading_trail.acct_no(integer)와 타입 일치 — text로 두면 JOIN 시 형변환 오류 발생
                                    c['pdno'][i],
                                    c['prdt_name'][i],
                                    float(c['pchs_avg_pric'][i]),
                                    int(c['hldg_qty'][i])
                                ))

                    if len(balance_rows) == 0:
                        context.bot.send_message(chat_id=trnxt_user_id, text=f"-{t_nick_label}-[매매추적 NXT] 잔고 조회 결과가 없습니다.")
                        return

                    balance_sql_tmpl = """
                        WITH balance(acct_no, code, name, purchase_price, purchase_qty) AS (
                            VALUES %%s
                        ),
                        sim AS (
                            SELECT *
                            FROM (
                                SELECT
                                    acct_no,
                                    name,
                                    code,
                                    trail_day,
                                    trail_dtm,
                                    trail_tp,
                                    basic_price,
                                    basic_qty,
                                    stop_price,
                                    target_price,
                                    volumn,
                                    trade_tp,
                                    trail_plan,
                                    exit_price
                                FROM trading_trail
                                WHERE acct_no = %s
                                AND trail_day = %s
                                AND trail_tp IN ('1','2')
                            ) t
                        )
                    """

                    insert_query_tmpl = """
                        INSERT INTO trading_trail_nxt (
                            acct_no,
                            name,
                            code,
                            trail_day,
                            trail_dtm,
                            trail_tp,
                            basic_price,
                            basic_qty,
                            basic_amt,
                            stop_price,
                            target_price,
                            volumn,
                            proc_min,
                            trade_tp,
                            trail_plan,
                            exit_price,
                            loss_amt,
                            crt_dt,
                            mod_dt
                        )
                        SELECT
                            BAL.acct_no,
                            BAL.name,
                            BAL.code,
                            S.trail_day AS trail_day,
                            %s AS trail_dtm,
                            S.trail_tp AS trail_tp,
                            COALESCE(BAL.purchase_price, 0) AS basic_price,
                            COALESCE(BAL.purchase_qty, 0) AS basic_qty,
                            COALESCE(BAL.purchase_price*BAL.purchase_qty, 0) AS basic_amt,
                            COALESCE(S.stop_price, 0) AS stop_price,
                            COALESCE(S.target_price, 0) AS target_price,
                            S.volumn AS volumn,
                            %s AS proc_min,
                            S.trade_tp AS trade_tp,
                            S.trail_plan AS trail_plan,
                            COALESCE(S.exit_price, 0) AS exit_price,
                            COALESCE((BAL.purchase_price-S.exit_price)*BAL.purchase_qty, 0) AS loss_amt,
                            now(),
                            now()
                        FROM balance BAL
                        JOIN sim S ON S.acct_no = BAL.acct_no AND S.code = BAL.code
                        WHERE NOT EXISTS (
                            SELECT 1
                            FROM trading_trail_nxt T
                            WHERE T.acct_no = BAL.acct_no
                            AND T.code = BAL.code
                            AND T.trail_day = S.trail_day
                            AND T.trail_dtm >= S.trail_dtm
                        )
                    """

                    conn_tx = get_conn()
                    cur_tx = conn_tx.cursor()

                    # 실제 삽입될 종목명 사전 조회 (trading_trail 매칭 + NOT EXISTS 조건)
                    balance_codes = [row[1] for row in balance_rows]
                    cur_tx.execute("""
                        SELECT t.name
                        FROM trading_trail t
                        WHERE t.acct_no = %s
                        AND t.trail_day = %s
                        AND t.trail_tp IN ('1','2')
                        AND t.code = ANY(%s)
                        AND NOT EXISTS (
                            SELECT 1 FROM trading_trail_nxt n
                            WHERE n.acct_no = t.acct_no
                            AND n.code = t.code
                            AND n.trail_day = t.trail_day
                            AND n.trail_dtm >= t.trail_dtm
                        )
                    """, (int(t_acct_no), trnxt_trail_day, balance_codes))
                    insert_names = [row[0] for row in cur_tx.fetchall()]

                    full_query = cur_tx.mogrify(
                        balance_sql_tmpl + insert_query_tmpl,
                        (int(t_acct_no), trnxt_trail_day, datetime.now().strftime('%H%M%S'), datetime.now().strftime('%H%M%S'))
                    ).decode()

                    execute_values(
                        cur_tx,
                        full_query,
                        balance_rows,
                        template="(%s, %s, %s, %s, %s)"
                    )
                    inserted = cur_tx.rowcount
                    conn_tx.commit()
                    cur_tx.close()

                    if inserted > 0:
                        name_list = ", ".join(insert_names) if insert_names else f"{inserted}건"
                        context.bot.send_message(chat_id=trnxt_user_id, text=f"-{t_nick_label}-[매매추적 NXT] {name_list} 등록 완료")
                    else:
                        context.bot.send_message(chat_id=trnxt_user_id, text=f"-{t_nick_label}-[매매추적 NXT] 등록 대상이 없습니다.")
                except Exception as e:
                    context.bot.send_message(chat_id=trnxt_user_id, text=f"-{t_nick_label}-[매매추적 NXT] 오류 : {str(e)}")

            target_nicks_trnxt = g_selected_accounts[:] if g_selected_accounts else [None]
            threads_trnxt = []
            for nick in target_nicks_trnxt:
                if nick is not None:
                    try:
                        ac_trnxt = account(nick)
                    except Exception as e:
                        context.bot.send_message(chat_id=trnxt_user_id, text=f"-{nick}- 계좌조회 오류: {str(e)}")
                        continue
                    t_acct_trnxt = ac_trnxt['acct_no']; t_tok_trnxt = ac_trnxt['access_token']
                    t_key_trnxt  = ac_trnxt['app_key']; t_sec_trnxt = ac_trnxt['app_secret']
                else:
                    try:
                        ac_trnxt_def = account(arguments[1])
                    except Exception as e:
                        context.bot.send_message(chat_id=trnxt_user_id, text=f"계좌조회 오류: {str(e)}")
                        continue
                    t_acct_trnxt = ac_trnxt_def['acct_no']; t_tok_trnxt = ac_trnxt_def['access_token']
                    t_key_trnxt  = ac_trnxt_def['app_key']; t_sec_trnxt = ac_trnxt_def['app_secret']
                t = threading.Thread(target=process_nick_trnxt,
                                     args=(nick, t_acct_trnxt, t_tok_trnxt, t_key_trnxt, t_sec_trnxt))
                threads_trnxt.append(t)
                t.start()
                time.sleep(0.5)
            for t in threads_trnxt:
                t.join()
            return
        else:
            query.edit_message_text(text=f"[선택계좌: {selected_str}]\n{prompt}")

    elif command == "추적준비":
        query.edit_message_text(
            text="📅 추적준비 시작일을 선택하세요",
            reply_markup=build_date_buttons1(38)  # 최근 38일
        )

    elif command.startswith("sell_trace_date:"):
        ac = account(arguments[1])
        acct_no = ac['acct_no']
        access_token = ac['access_token']
        app_key = ac['app_key']
        app_secret = ac['app_secret']

        try:
            context.bot.edit_message_text(text="[추적 준비]",
                                            chat_id=query.message.chat_id,
                                            message_id=query.message.message_id)
            
            business_day = command.split(":")[1]
            trail_day = post_business_day_char(business_day)
            prev_date = get_previous_business_day((datetime.strptime(business_day, "%Y-%m-%d") - timedelta(days=1)).strftime("%Y-%m-%d"))
            result_msgs = []

            # 계좌잔고 조회
            c = stock_balance(access_token, app_key, app_secret, acct_no, "")
            
            conn199 = get_conn()
            cur199 = conn199.cursor()
            balance_rows = []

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

            #  일별 매매 잔고 현행화
            for i in range(len(c)):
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

                if int(c['hldg_qty'][i]) > 0:
                    balance_rows.append((
                        acct_no,
                        c['pdno'][i],                   # code
                        c['prdt_name'][i],              # name
                        float(c['pchs_avg_pric'][i]),   # purchase_price
                        int(c['hldg_qty'][i])           # purchase_qty
                    ))

            conn199.commit()
            cur199.close()

            if len(balance_rows) > 0:
                balance_sql_tmpl = """
                WITH balance(acct_no, code, name, purchase_price, purchase_qty) AS (
                    VALUES %%s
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
                            exit_price,
                            loss_amt
                        FROM trading_trail
                        WHERE acct_no = %s
                        AND trail_day = %s
                        AND trail_tp IN ('1','2','3','L','P','C','U')
                        ORDER BY code, trail_dtm DESC                        
                    ) t
                )
                """

                insert_query_tmpl = """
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
                )
                SELECT
                    BAL.acct_no,
                    BAL.name,
                    BAL.code,
                    %s AS trail_day,
                    '090000' AS trail_dtm,
                    CASE WHEN COALESCE(S.trail_tp, '1') IN ('3', 'L') THEN 'L' ELSE  CASE WHEN COALESCE(S.trail_tp, '1') IN ('P','C','U') THEN 'P' ELSE '1' END END AS trail_tp,
                    CASE WHEN COALESCE(BAL.purchase_qty, 0) > 0 THEN BAL.purchase_price ELSE S.basic_price END AS basic_price,
                    CASE WHEN COALESCE(BAL.purchase_qty, 0) > 0 THEN BAL.purchase_qty ELSE S.basic_qty END AS basic_qty,
                    CASE WHEN COALESCE(BAL.purchase_qty, 0) > 0 THEN BAL.purchase_price*BAL.purchase_qty ELSE S.basic_price*S.basic_qty END AS basic_amt,
                    COALESCE(S.volumn, 0) AS volumn,
                    COALESCE(S.stop_price, (SELECT sign_support_price FROM public."stockBalance_stock_balance" WHERE acct_no = BAL.acct_no AND code = BAL.code AND proc_yn = 'Y')) AS stop_price,
                    COALESCE(S.target_price, (SELECT sign_resist_price FROM public."stockBalance_stock_balance" WHERE acct_no = BAL.acct_no AND code = BAL.code AND proc_yn = 'Y')) AS target_price,
                    '090000' AS proc_min,
                    COALESCE(S.trade_tp, 'M') AS trade_tp,
                    COALESCE(S.exit_price, (SELECT end_loss_price FROM public."stockBalance_stock_balance" WHERE acct_no = BAL.acct_no AND code = BAL.code AND proc_yn = 'Y')) AS exit_price,
                    COALESCE(S.loss_amt, 0) AS loss_amt,
                    now(),
                    now()
                FROM balance BAL
                LEFT JOIN sim S ON S.acct_no = BAL.acct_no AND S.code = BAL.code
                WHERE NOT EXISTS (
                    SELECT 1
                    FROM trading_trail T
                    WHERE T.acct_no = BAL.acct_no
                    AND T.code = BAL.code
                    AND T.trail_day = %s
                    AND T.trail_dtm >= CASE WHEN S.trail_day = %s THEN S.trail_dtm ELSE '090000' END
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

                conn200 = get_conn()
                cur200 = conn200.cursor()
                full_query = cur200.mogrify(
                    balance_sql_tmpl + insert_query_tmpl,
                    (int(acct_no), prev_date, trail_day, trail_day, trail_day)
                ).decode()

                execute_values(
                    cur200,
                    full_query,
                    balance_rows,
                    template="(%s, %s, %s, %s, %s)"
                )

                countProc = cur200.rowcount

                conn200.commit()
                cur200.close()

                if countProc >= 1:
                    msg = f"* [{trail_day}]-추적준비 등록 {countProc}건 처리"
                    result_msgs.append(msg)
                else:
                    msg = f"* [{trail_day}]-추적준비 등록 미처리"
                    result_msgs.append(msg)
            
            final_message = "\n".join(result_msgs) if result_msgs else "추적준비 등록 대상이 존재하지 않습니다."

            context.bot.edit_message_text(
                text=final_message,
                parse_mode='HTML',
                chat_id=query.message.chat_id,
                message_id=query.message.message_id
            )

        except Exception as e:
            print('추적준비 등록 오류.', e)
            context.bot.edit_message_text(text="[추적준비 등록] 오류 : "+str(e),
                                            chat_id=query.message.chat_id,
                                            message_id=query.message.message_id)   

    elif command == "추적삭제":
        query.edit_message_text(
            text="📅 추적 삭제 시작일을 선택하세요",
            reply_markup=build_date_buttons2(38)  # 최근 38일
        )
            
    elif command.startswith("trace_delete_date:"):            
        ac = account(arguments[1])
        acct_no = ac['acct_no']

        try:
            context.bot.edit_message_text(text="[추적삭제]",
                                chat_id=query.message.chat_id,
                                message_id=query.message.message_id)
            
            business_day = command.split(":")[1]
            trail_day = post_business_day_char(business_day)
            result_msgs = []
        
            # 추적 delete
            tbl_del = trail_table_name()
            conn200 = get_conn()
            cur200 = conn200.cursor()
            delete_query = f"""
                DELETE FROM {tbl_del} WHERE acct_no = %s AND trail_day = %s
                """
            # delete 인자값 설정
            cur200.execute(delete_query, (acct_no, trail_day))

            countProc = cur200.rowcount

            conn200.commit()
            cur200.close()

            if countProc >= 1:
                msg = f"* [{trail_day}]-추적 삭제 {countProc}건 처리"
                result_msgs.append(msg)
            else:
                msg = f"* [{trail_day}]-추적 삭제 미처리"
                result_msgs.append(msg)

            final_message = "\n".join(result_msgs) if result_msgs else "추적 삭제 대상이 존재하지 않습니다."

            context.bot.edit_message_text(
                text=final_message,
                parse_mode='HTML',
                chat_id=query.message.chat_id,
                message_id=query.message.message_id
            )                

        except Exception as e:
            print('추적 삭제 오류.', e)
            context.bot.edit_message_text(text="[추적 삭제] 오류 : "+str(e),
                                            chat_id=query.message.chat_id,
                                            message_id=query.message.message_id)          

    elif command == "추적상태":
        button_list = build_button(["재개", "멈춤"], data_selected)
        show_markup = InlineKeyboardMarkup(build_menu(button_list, len(button_list), footer_buttons=[InlineKeyboardButton("◀ 뒤로가기", callback_data="menu,main_menu")]))

        context.bot.edit_message_text(text="상태를 선택해 주세요.",
                                        chat_id=update.callback_query.message.chat_id,
                                        message_id=update.callback_query.message.message_id,
                                        reply_markup=show_markup)

    elif command == "재개" and "추적상태" in data_selected:
        try:
            with get_conn().cursor() as cur_rs:
                cur_rs.execute(f"""
                    SELECT DISTINCT code, name FROM {trail_table_name()}
                    WHERE trail_tp IN ('P', 'C', 'U')
                    AND trail_day = prev_business_day_char(CURRENT_DATE)
                    AND basic_qty > 0
                    ORDER BY name
                """)
                resume_rows = cur_rs.fetchall()
            if resume_rows:
                rs_buttons = [
                    InlineKeyboardButton(name, callback_data=f"trail_resume_{code}")
                    for code, name in resume_rows
                ]
                rs_back = [InlineKeyboardButton("◀ 뒤로가기", callback_data="menu,추적상태")]
                query.edit_message_text(
                    text="재개할 종목을 선택하세요:",
                    reply_markup=InlineKeyboardMarkup(build_menu(rs_buttons, 2, footer_buttons=rs_back))
                )
            else:
                query.edit_message_text(
                    text="재개할 종목이 없습니다.",
                    reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("◀ 뒤로가기", callback_data="menu,추적상태")]])
                )
        except Exception as e:
            query.edit_message_text(text=f"[추적재개] 오류: {str(e)}")

    elif command == "멈춤" and "추적상태" in data_selected:
        try:
            with get_conn().cursor() as cur_st:
                cur_st.execute(f"""
                    SELECT DISTINCT code, name FROM {trail_table_name()}
                    WHERE trail_tp IN ('1', '2', 'L')
                    AND trail_day = prev_business_day_char(CURRENT_DATE)
                    AND basic_qty > 0
                    ORDER BY name
                """)
                stop_rows = cur_st.fetchall()
            if stop_rows:
                st_buttons = [
                    InlineKeyboardButton(name, callback_data=f"trail_stop_{code}")
                    for code, name in stop_rows
                ]
                st_back = [InlineKeyboardButton("◀ 뒤로가기", callback_data="menu,추적상태")]
                query.edit_message_text(
                    text="멈출 종목을 선택하세요:",
                    reply_markup=InlineKeyboardMarkup(build_menu(st_buttons, 2, footer_buttons=st_back))
                )
            else:
                query.edit_message_text(
                    text="멈출 종목이 없습니다.",
                    reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("◀ 뒤로가기", callback_data="menu,추적상태")]])
                )
        except Exception as e:
            query.edit_message_text(text=f"[추적멈춤] 오류: {str(e)}")

    elif command == "매매추적":
        query.edit_message_text(
            text="📅 매매 추적 시작일을 선택하세요",
            reply_markup=build_date_buttons4(38)  # 최근 38일
        )
            
    elif command.startswith("trading_trail_date:"):            
        ac = account(arguments[1])
        acct_no = ac['acct_no']
        access_token = ac['access_token']
        app_key = ac['app_key']
        app_secret = ac['app_secret']

        try:
            context.bot.edit_message_text(text="[매매추적]",
                                chat_id=query.message.chat_id,
                                message_id=query.message.message_id)
            
            business_day = command.split(":")[1]
            trail_day = post_business_day_char(business_day)
            result_msgs = []
        
            # 매매추적 select
            cur200 = get_conn().cursor()
            select_query = """
                SELECT code, name, trail_day, trail_dtm, trail_tp, trail_price, trail_qty, trail_amt, trail_rate, basic_price, basic_qty, basic_amt, stop_price, target_price, proc_min, exit_price, trade_tp, trade_result FROM trading_trail WHERE acct_no = %s AND trail_day = %s ORDER BY trail_tp, proc_min DESC
                """
            # select 인자값 설정
            cur200.execute(select_query, (acct_no, trail_day))
            result_two00 = cur200.fetchall()
            cur200.close()

            after_1530 = datetime.now().strftime('%H%M') > '1530'
            nxt_targets = []  # (code, name) for NXT buttons

            if len(result_two00) > 0:

                for row in result_two00:
                    # 각 값이 None이면 0으로, 아니면 원래 값 유지
                    r = [val if val is not None else 0 for val in row]
                    # 각 컬럼을 변수에 할당 (언패킹)
                    (code, name, trail_day, trail_dtm, trail_tp,
                    trail_price, trail_qty, trail_amt, trail_rate, basic_price, basic_qty, basic_amt,
                    stop_price, target_price, proc_min, exit_price, trade_tp, trade_result) = r

                    # 일자별 종가
                    stck_prpr = get_kis_daily_chart(
                        stock_code=code,
                        trade_date=trail_day,
                        access_token=access_token,
                        app_key=app_key,
                        app_secret=app_secret
                    )
                    if stck_prpr is None:
                        stck_prpr = 0
                    stck_rate = round((100-(stck_prpr/basic_price)*100)*-1,2) if basic_price > 0 else 0  # 수익률
                    trail = ""
                    if trail_price > 0:
                        trail_qty = int(round(trail_amt/trail_price)) if trail_qty == 0 else trail_qty  # 추적수량
                        basic_qty = trail_qty if basic_qty == 0 else basic_qty
                        trail = (f", 추적가:{trail_price:,}원({trail_qty:,}주), 추적율:{trail_rate}%, 추적금액:{trail_amt:,}원, {'손절' if trade_tp == 'S' else '정액'} 매매결과:{trade_result}")

                    msg = (f"[{trail_day}-{proc_min[:2]}:{proc_min[2:4]}]{name}[<code>{code}</code>] -{trail_tp}- "
                        f"보유가:{basic_price:,}원({basic_qty:,}주), 보유금액:{basic_price*basic_qty:,}원, 현재가:{stck_prpr:,}원, "
                        f"수익율:{str(stck_rate)}%, 손절가:{stop_price:,}원, 목표가:{target_price:,}원, 최종이탈가:{exit_price:,}원{trail}")

                    result_msgs.append(msg)

                    # 15:30 이후 trail_tp '1','2' 대상 NXT 버튼 수집
                    if after_1530 and trail_tp in ('1', '2'):
                        nxt_targets.append((code, name))

            if result_msgs:
                # 메시지를 10개씩 묶어서 보냅니다 (원하는 개수로 조정 가능)
                chunk_size = 10
                chunks = [result_msgs[i:i + chunk_size] for i in range(0, len(result_msgs), chunk_size)]

                for idx, chunk in enumerate(chunks):
                    final_message = "\n\n".join(chunk) # 가독성을 위해 두 줄 바꿈 사용
                    
                    if idx == 0:
                        # 첫 번째 묶음은 기존 메뉴 메시지를 수정해서 출력
                        context.bot.edit_message_text(
                            text=final_message,
                            parse_mode='HTML',
                            chat_id=query.message.chat_id,
                            message_id=query.message.message_id
                        )
                    else:
                        # 두 번째 묶음부터는 새로운 메시지로 전송
                        context.bot.send_message(
                            text=final_message,
                            parse_mode='HTML',
                            chat_id=query.message.chat_id
                        )
            else:
                context.bot.edit_message_text(
                    text="매매 추적 대상이 존재하지 않습니다.",
                    chat_id=query.message.chat_id,
                    message_id=query.message.message_id
                )

            # 당일 이미 trading_trail_nxt 에 등록된 종목 조회
            cur_nxt_chk = get_conn().cursor()
            cur_nxt_chk.execute("""
                SELECT DISTINCT code FROM trading_trail_nxt
                WHERE acct_no = %s AND trail_day = %s
            """, (acct_no, trail_day))
            registered_nxt_codes = {r[0] for r in cur_nxt_chk.fetchall()}
            cur_nxt_chk.close()

            # AFTER 버튼: 15:30 이후 trail_tp '1','2' 대상 중 애프터마켓 거래가능 + 당일 미등록 종목만
            nxt_targets = [
                (c, n) for c, n in nxt_targets
                if c not in registered_nxt_codes and is_after_market_able(access_token, app_key, app_secret, c)
            ]
            if nxt_targets:
                global g_nxt_pending
                g_nxt_pending[query.message.chat_id] = {
                    'acct_no':      acct_no,
                    'access_token': access_token,
                    'app_key':      app_key,
                    'app_secret':   app_secret,
                    'trail_day':    trail_day,
                }
                nxt_buttons = [
                    InlineKeyboardButton(f"{name} AFTER", callback_data=f"trail_nxt:{code}")
                    for code, name in nxt_targets
                ]
                nxt_markup = InlineKeyboardMarkup(build_menu(nxt_buttons, 2))
                context.bot.send_message(
                    chat_id=query.message.chat_id,
                    text="AFTER 매매추적 등록",
                    reply_markup=nxt_markup
                )

        except Exception as e:
            print('매매 추적 오류.', e)
            context.bot.edit_message_text(text="[매매 추적] 오류 : "+str(e),
                                            chat_id=query.message.chat_id,
                                            message_id=query.message.message_id)

    elif command.startswith("trail_nxt:"):
        user_id = query.message.chat_id
        clicked_code = command.split(":")[1]

        # 클릭된 버튼만 제거, 나머지 버튼은 유지
        try:
            current_markup = query.message.reply_markup
            remaining = [
                btn
                for row in current_markup.inline_keyboard
                for btn in row
                if btn.callback_data != command
            ]
            if remaining:
                context.bot.edit_message_reply_markup(
                    chat_id=query.message.chat_id,
                    message_id=query.message.message_id,
                    reply_markup=InlineKeyboardMarkup(build_menu(remaining, 2))
                )
            else:
                context.bot.delete_message(
                    chat_id=query.message.chat_id,
                    message_id=query.message.message_id
                )
        except Exception:
            pass

        pending = g_nxt_pending.get(query.message.chat_id)
        if pending is None:
            context.bot.send_message(chat_id=user_id, text="[매매추적 NXT] 세션 정보가 없습니다. 매매추적을 다시 조회해주세요.")
            return

        # 등록 대상 종목/거래일 저장 → 다중계좌 선택 진행
        g_trnxt_code = clicked_code
        g_trnxt_trail_day = pending['trail_day']
        g_selected_accounts.clear()
        show_account_selection_keyboard(query, "TRNXT", send_new=True, chat_id=user_id, bot=context.bot)

    elif command.startswith("trail_resume_"):
        ts_code = command[len("trail_resume_"):]
        tbl_resume = trail_table_name()

        # ── 유효성 검증: 현재도 재개 대상(trail_tp IN ('P','C','U'))인지 확인 ──
        try:
            with get_conn().cursor() as cur_chk:
                cur_chk.execute(f"""
                    SELECT DISTINCT name FROM {tbl_resume}
                    WHERE code = %s
                      AND trail_day = prev_business_day_char(CURRENT_DATE)
                      AND trail_tp IN ('P', 'C', 'U')
                      AND basic_qty > 0
                    ORDER BY name
                """, (ts_code,))
                chk_row = cur_chk.fetchone()
            if not chk_row:
                try:
                    context.bot.delete_message(
                        chat_id=query.message.chat_id,
                        message_id=query.message.message_id
                    )
                except Exception:
                    pass
                context.bot.send_message(
                    chat_id=query.message.chat_id,
                    text=f"[{ts_code}] 더 이상 재개 대상이 아닙니다. (이미 재개되었거나 과거 버튼)"
                )
                return
        except Exception as e_chk:
            context.bot.send_message(
                chat_id=query.message.chat_id,
                text=f"[추적재개] 유효성 검증 오류: {str(e_chk)}"
            )
            return

        try:
            current_markup = query.message.reply_markup
            remaining = [
                btn
                for row in current_markup.inline_keyboard
                for btn in row
                if btn.callback_data != command
            ]
            if remaining:
                context.bot.edit_message_reply_markup(
                    chat_id=query.message.chat_id,
                    message_id=query.message.message_id,
                    reply_markup=InlineKeyboardMarkup(build_menu(remaining, 2))
                )
            else:
                context.bot.delete_message(
                    chat_id=query.message.chat_id,
                    message_id=query.message.message_id
                )
        except Exception:
            pass
        try:
            with get_conn().cursor() as cur_rn:
                cur_rn.execute(
                    "SELECT t.acct_no, s.nick_name, t.name, "
                    "min(t.stop_price), max(t.target_price), min(t.exit_price) "
                    f"FROM {tbl_resume} t "
                    "JOIN \"stockAccount_stock_account\" s ON s.acct_no = t.acct_no "
                    "WHERE t.code = %s AND t.trail_day = prev_business_day_char(CURRENT_DATE) "
                    "AND t.basic_qty > 0 AND t.trail_tp IN ('P', 'C', 'U') "
                    "GROUP BY t.acct_no, s.nick_name, t.name",
                    (ts_code,)
                )
                rn_rows = cur_rn.fetchall()
            # rn_rows: [(acct_no, nick_name, name, min_stop, max_target, min_exit), ...]
            ts_name = rn_rows[0][2] if rn_rows else ts_code
            ts_stop_price  = int(rn_rows[0][3]) if rn_rows and rn_rows[0][3] else 0
            ts_target_price = int(rn_rows[0][4]) if rn_rows and rn_rows[0][4] else 0
            ts_exit_price  = int(rn_rows[0][5]) if rn_rows and rn_rows[0][5] else 0
        except Exception:
            rn_rows = []
            ts_name = ts_code
            ts_stop_price = ts_target_price = ts_exit_price = 0
        g_trail_state_code = ts_code
        g_trail_state_name = ts_name
        g_trail_state_table = tbl_resume
        g_trail_state_accounts = rn_rows
        menuNum = '41B'
        context.bot.send_message(
            chat_id=query.message.chat_id,
            text=f"[{ts_name}({ts_code})] 이탈가 {ts_stop_price:,}원(저가:0), 목표가 {ts_target_price:,}원(고가:0), 최종이탈가 {ts_exit_price:,}원(저가:0), 추적상태(L,1,2)를 입력하세요."
        )

    elif command.startswith("trail_stop_"):
        ts_code = command[len("trail_stop_"):]
        tbl_stop = trail_table_name()

        # ── 유효성 검증: 현재도 추적 대상(trail_tp IN ('1','2','L'))인지 확인 ──
        try:
            with get_conn().cursor() as cur_chk:
                cur_chk.execute(f"""
                    SELECT DISTINCT name FROM {tbl_stop}
                    WHERE code = %s
                      AND trail_day = prev_business_day_char(CURRENT_DATE)
                      AND trail_tp IN ('1', '2', 'L')
                      AND basic_qty > 0
                    ORDER BY name
                """, (ts_code,))
                chk_row = cur_chk.fetchone()
            if not chk_row:
                try:
                    context.bot.delete_message(
                        chat_id=query.message.chat_id,
                        message_id=query.message.message_id
                    )
                except Exception:
                    pass
                context.bot.send_message(
                    chat_id=query.message.chat_id,
                    text=f"[{ts_code}] 더 이상 추적 대상이 아닙니다. (이미 멈춤/매도 처리되었거나 과거 버튼)"
                )
                return
        except Exception as e_chk:
            context.bot.send_message(
                chat_id=query.message.chat_id,
                text=f"[추적멈춤] 유효성 검증 오류: {str(e_chk)}"
            )
            return

        try:
            current_markup = query.message.reply_markup
            remaining = [
                btn
                for row in current_markup.inline_keyboard
                for btn in row
                if btn.callback_data != command
            ]
            if remaining:
                context.bot.edit_message_reply_markup(
                    chat_id=query.message.chat_id,
                    message_id=query.message.message_id,
                    reply_markup=InlineKeyboardMarkup(build_menu(remaining, 2))
                )
            else:
                context.bot.delete_message(
                    chat_id=query.message.chat_id,
                    message_id=query.message.message_id
                )
        except Exception:
            pass
        try:
            c_sp = get_conn()
            with c_sp.cursor() as cur_sn:
                cur_sn.execute(
                    f"SELECT name, stop_price, target_price, exit_price FROM {tbl_stop} WHERE code = %s AND trail_day = prev_business_day_char(CURRENT_DATE) AND basic_qty > 0 ORDER BY trail_dtm DESC LIMIT 1",
                    (ts_code,)
                )
                sn_row = cur_sn.fetchone()
            ts_name = sn_row[0] if sn_row else ts_code
            ts_stop_price = 0
            ts_target_price = 0
            ts_exit_price = 0
            if sn_row:
                ts_stop_price = int(sn_row[1])
                ts_target_price = int(sn_row[2])
                ts_exit_price = int(sn_row[3])
            with c_sp.cursor() as cur_sp:
                cur_sp.execute(f"""
                    UPDATE {tbl_stop} SET trail_tp = 'P', mod_dt = now()
                    WHERE code = %s
                    AND trail_day = prev_business_day_char(CURRENT_DATE)
                    AND trail_tp IN ('1', '2', 'L')
                    AND basic_qty > 0
                """, (ts_code,))
                updated_sp = cur_sp.rowcount
            c_sp.commit()
            context.bot.send_message(
                chat_id=query.message.chat_id,
                text=f"[{ts_name}({ts_code})] 이탈가 {ts_stop_price:,}원, 목표가 {ts_target_price:,}원, 최종이탈가 {ts_exit_price:,}원 추적멈춤 처리 ({updated_sp}건)"
            )
        except Exception as e:
            try: get_conn().rollback()
            except Exception: pass
            context.bot.send_message(
                chat_id=query.message.chat_id,
                text=f"[추적멈춤] 오류: {str(e)}"
            )

    elif command.startswith("trail_change_"):
        ts_code = command[len("trail_change_"):]
        tbl_change = trail_table_name()

        # ── 유효성 검증: 현재도 변경 대상(trail_tp IN ('1','2','L'))인지 확인 ──
        try:
            with get_conn().cursor() as cur_chk:
                cur_chk.execute(f"""
                    SELECT DISTINCT name FROM {tbl_change}
                    WHERE code = %s
                      AND trail_day = prev_business_day_char(CURRENT_DATE)
                      AND trail_tp IN ('1', '2', 'L')
                      AND basic_qty > 0
                    ORDER BY name
                """, (ts_code,))
                chk_row = cur_chk.fetchone()
            if not chk_row:
                try:
                    context.bot.delete_message(
                        chat_id=query.message.chat_id,
                        message_id=query.message.message_id
                    )
                except Exception:
                    pass
                context.bot.send_message(
                    chat_id=query.message.chat_id,
                    text=f"[{ts_code}] 더 이상 변경 대상이 아닙니다. (이미 멈춤/매도 처리되었거나 과거 버튼)"
                )
                return
        except Exception as e_chk:
            context.bot.send_message(
                chat_id=query.message.chat_id,
                text=f"[추적변경] 유효성 검증 오류: {str(e_chk)}"
            )
            return

        try:
            current_markup = query.message.reply_markup
            remaining = [
                btn
                for row in current_markup.inline_keyboard
                for btn in row
                if btn.callback_data != command
            ]
            if remaining:
                context.bot.edit_message_reply_markup(
                    chat_id=query.message.chat_id,
                    message_id=query.message.message_id,
                    reply_markup=InlineKeyboardMarkup(build_menu(remaining, 2))
                )
            else:
                context.bot.delete_message(
                    chat_id=query.message.chat_id,
                    message_id=query.message.message_id
                )
        except Exception:
            pass
        try:
            with get_conn().cursor() as cur_tc2:
                cur_tc2.execute(
                     "SELECT t.acct_no, s.nick_name, t.name, "
                    "min(t.stop_price), max(t.target_price), min(t.exit_price) "
                    f"FROM {tbl_change} t "
                    "JOIN \"stockAccount_stock_account\" s ON s.acct_no = t.acct_no "
                    "WHERE t.code = %s AND t.trail_day = prev_business_day_char(CURRENT_DATE) "
                    "AND t.basic_qty > 0 AND t.trail_tp IN ('1', '2', 'L') "
                    "GROUP BY t.acct_no, s.nick_name, t.name",
                    (ts_code,)
                )
                tc2_row = cur_tc2.fetchall()
            # tc2_row: [(acct_no, nick_name, name, min_stop, max_target, min_exit), ...]
            ts_name = tc2_row[0][2] if tc2_row else ts_code
            ts_stop_price  = int(tc2_row[0][3]) if tc2_row and tc2_row[0][3] else 0
            ts_target_price = int(tc2_row[0][4]) if tc2_row and tc2_row[0][4] else 0
            ts_exit_price  = int(tc2_row[0][5]) if tc2_row and tc2_row[0][5] else 0
        except Exception:
            tc2_row = []
            ts_name = ts_code
            ts_stop_price = ts_target_price = ts_exit_price = 0
        g_trail_state_code = ts_code
        g_trail_state_name = ts_name
        g_trail_state_accounts = tc2_row
        g_trail_state_table = tbl_change
        menuNum = '81B'
        context.bot.send_message(
            chat_id=query.message.chat_id,
            text=f"[{ts_name}({ts_code})] 이탈가 {ts_stop_price:,}원(저가:0), 목표가 {ts_target_price:,}원(고가:0), 최종이탈가 {ts_exit_price:,}원(저가:0), 매도비율(1~100)을 입력하세요."
        )                

    elif command in ("코스피", "코스닥"):
        global g_kk_code, g_kk_name, g_kk_field
        g_kk_code = '0001' if command == "코스피" else '1001'
        g_kk_name = '코스피' if command == "코스피" else '코스닥'
        try:
            with get_conn().cursor() as cur_kk:
                cur_kk.execute(
                    'SELECT through_price, leave_price, resist_price, support_price, trend_high_price, trend_low_price '
                    'FROM public."interestItem_interest_item" '
                    "WHERE code = %s AND proc_yn = 'Y'",
                    (g_kk_code,)
                )
                kk_row = cur_kk.fetchone()
            def _fmt(v):
                return format(int(v), ',d') if v is not None else '-'
            through_v, leave_v, resist_v, support_v, trend_high_v, trend_low_v = kk_row if kk_row else (None,)*6
            kk_field_btns = [
                InlineKeyboardButton(f"돌파가({_fmt(through_v)})",       callback_data="menu,kk_field_돌파가"),
                InlineKeyboardButton(f"이탈가({_fmt(leave_v)})",         callback_data="menu,kk_field_이탈가"),
                InlineKeyboardButton(f"저항가({_fmt(resist_v)})",        callback_data="menu,kk_field_저항가"),
                InlineKeyboardButton(f"지지가({_fmt(support_v)})",       callback_data="menu,kk_field_지지가"),
                InlineKeyboardButton(f"추세상한가({_fmt(trend_high_v)})", callback_data="menu,kk_field_추세상한가"),
                InlineKeyboardButton(f"추세이탈가({_fmt(trend_low_v)})", callback_data="menu,kk_field_추세이탈가"),
                InlineKeyboardButton("◀ 뒤로가기",                         callback_data="menu,kk_back"),
            ]
            rows_kk = [kk_field_btns[i:i+2] for i in range(0, len(kk_field_btns), 2)]
            query.edit_message_text(
                text=f"[{g_kk_name}({g_kk_code})] 변경할 항목을 선택하세요:",
                reply_markup=InlineKeyboardMarkup(rows_kk)
            )
        except Exception as e:
            query.edit_message_text(text=f"[{g_kk_name} 변경] 오류: {str(e)}")

    elif command == "kk_back":
        # 코스피/코스닥 항목 선택 → 시장관리 하위 메뉴로 복귀
        query.edit_message_text(text="[시장관리] 메뉴를 선택하세요", reply_markup=build_market_menu_markup())

    elif command.startswith("kk_field_"):
        global g_kk_field
        g_kk_field = command[len("kk_field_"):]
        menuNum = '06'
        context.bot.send_message(
            chat_id=query.message.chat_id,
            text=f"[{g_kk_name}({g_kk_code})] {g_kk_field} 값을 입력하세요. (숫자만 입력)"
        )

    elif command == "반등매도":
        try:
            ac_fb = account(arguments[1])
            c_fb = stock_balance(ac_fb['access_token'], ac_fb['app_key'], ac_fb['app_secret'], ac_fb['acct_no'], "")
            fb_buttons = [
                InlineKeyboardButton(
                    f"{c_fb['prdt_name'][i]}({c_fb['pdno'][i]})",
                    callback_data=f"fibo_sell_{c_fb['pdno'][i]}"
                )
                for i in range(len(c_fb.index))
                if int(c_fb['hldg_qty'][i]) > 0
            ]
            fb_back = [InlineKeyboardButton("◀ 뒤로가기", callback_data="menu,잔고정리")]
            if fb_buttons:
                query.edit_message_text(
                    text="피보나치 매도할 종목을 선택하세요:",
                    reply_markup=InlineKeyboardMarkup(build_menu(fb_buttons, 2, footer_buttons=fb_back))
                )
            else:
                query.edit_message_text(text="보유종목이 없습니다.", reply_markup=InlineKeyboardMarkup([fb_back]))
        except Exception as e:
            query.edit_message_text(text=f"[반등매도] 오류: {str(e)}")

    elif command.startswith("fibo_sell_"):
        fb_code = command[len("fibo_sell_"):]
        try:
            current_markup = query.message.reply_markup
            remaining = [
                btn
                for row in current_markup.inline_keyboard
                for btn in row
                if btn.callback_data != command
            ]
            if remaining:
                context.bot.edit_message_reply_markup(
                    chat_id=query.message.chat_id,
                    message_id=query.message.message_id,
                    reply_markup=InlineKeyboardMarkup(build_menu(remaining, 2))
                )
            else:
                context.bot.delete_message(
                    chat_id=query.message.chat_id,
                    message_id=query.message.message_id
                )
        except Exception:
            pass
        try:
            ac_fb2 = account(arguments[1])
            c_fb2 = stock_balance(ac_fb2['access_token'], ac_fb2['app_key'], ac_fb2['app_secret'], ac_fb2['acct_no'], "")
            fb_name = fb_code
            for i in range(len(c_fb2.index)):
                if c_fb2['pdno'][i] == fb_code:
                    fb_name = c_fb2['prdt_name'][i]
                    break
        except Exception:
            fb_name = fb_code
        g_fibo_code = fb_code
        g_fibo_name = fb_name
        g_selected_accounts.clear()
        show_account_selection_keyboard(query, "FB", send_new=True, chat_id=query.message.chat_id, bot=context.bot)

    elif command.startswith("fibo_price:"):
        parts_fp = command.split(":")
        # parts_fp: ['fibo_price', code, price, qty]
        if len(parts_fp) < 4:
            query.answer("잘못된 요청입니다.")
            return
        fp_code  = parts_fp[1]
        fp_price = parts_fp[2]
        fp_qty   = parts_fp[3]
        fp_name  = g_fibo_name if g_fibo_code == fp_code else fp_code
        sell_buttons = [
            InlineKeyboardButton("예약매도", callback_data=f"fibo_rsv:{fp_code}:{fp_price}:{fp_qty}"),
            InlineKeyboardButton("매도주문", callback_data=f"fibo_ord:{fp_code}:{fp_price}:{fp_qty}"),
        ]
        context.bot.send_message(
            chat_id=query.message.chat_id,
            text=f"[{fp_name}({fp_code})] {format(int(fp_price), ',d')}원 × {fp_qty}주\n주문 유형을 선택하세요:",
            reply_markup=InlineKeyboardMarkup(build_menu(sell_buttons, 2))
        )

    elif command.startswith("fibo_rsv:"):
        parts_fr = command.split(":")
        if len(parts_fr) < 4:
            query.answer("잘못된 요청입니다.")
            return
        fr_code  = parts_fr[1]
        fr_price = parts_fr[2]
        fr_qty   = int(parts_fr[3])
        fr_name  = g_fibo_name if g_fibo_code == fr_code else fr_code
        try:
            context.bot.delete_message(chat_id=query.message.chat_id, message_id=query.message.message_id)
        except Exception:
            pass
        reserve_end_dt = (datetime.today() + timedelta(days=30)).strftime('%Y%m%d')
        reserve_end_dt = get_previous_business_day(reserve_end_dt)
        target_nicks_fr = g_selected_accounts[:] if g_selected_accounts else [None]

        def process_nick_fibo_rsv(nick, t_acct_no, t_access_token, t_app_key, t_app_secret):
            nick_label = f"[{nick}]" if nick else ""
            try:
                e_fr2 = stock_balance(t_access_token, t_app_key, t_app_secret, t_acct_no, "")
                ord_psbl_qty_fr = 0
                for i in range(len(e_fr2.index)):
                    if e_fr2['pdno'][i] == fr_code:
                        ord_psbl_qty_fr = int(e_fr2['ord_psbl_qty'][i])
                        break
                if ord_psbl_qty_fr <= 0:
                    context.bot.send_message(
                        chat_id=query.message.chat_id,
                        text=f"{nick_label}[{fr_name}({fr_code})] 주문가능수량이 없어 예약매도 불가"
                    )
                else:
                    sell_qty_fr = min(fr_qty, ord_psbl_qty_fr)
                    rsv_result = order_reserve(
                        t_access_token, t_app_key, t_app_secret,
                        str(t_acct_no), fr_code, str(sell_qty_fr), str(fr_price),
                        "01", "00", reserve_end_dt
                    )
                    if rsv_result.get('RSVN_ORD_SEQ', '') != '':
                        context.bot.send_message(
                            chat_id=query.message.chat_id,
                            text=(f"{nick_label}[{fr_name}(<code>{fr_code}</code>)] "
                                  f"예약주문번호: <code>{rsv_result['RSVN_ORD_SEQ']}</code>\n"
                                  f"예약매도주문: {format(int(fr_price), ',d')}원 × {sell_qty_fr}주"),
                            parse_mode='HTML'
                        )
                    else:
                        context.bot.send_message(
                            chat_id=query.message.chat_id,
                            text=f"{nick_label}[{fr_name}({fr_code})] 예약매도주문 실패"
                        )
            except Exception as e:
                context.bot.send_message(
                    chat_id=query.message.chat_id,
                    text=f"{nick_label}[피보나치 예약매도] 오류: {str(e)}"
                )

        threads_fr = []
        for nick in target_nicks_fr:
            try:
                ac_fr = account(nick) if nick else account()
            except Exception as e:
                nick_label = f"[{nick}]" if nick else ""
                context.bot.send_message(chat_id=query.message.chat_id, text=f"{nick_label}[계좌조회 오류] {str(e)}")
                continue
            t = threading.Thread(
                target=process_nick_fibo_rsv,
                args=(nick, ac_fr['acct_no'], ac_fr['access_token'], ac_fr['app_key'], ac_fr['app_secret'])
            )
            threads_fr.append(t)
            t.start()
        for t in threads_fr:
            t.join()

    elif command.startswith("fibo_ord:"):
        parts_fo = command.split(":")
        if len(parts_fo) < 4:
            query.answer("잘못된 요청입니다.")
            return
        fo_code  = parts_fo[1]
        fo_price = parts_fo[2]
        fo_qty   = int(parts_fo[3])
        fo_name  = g_fibo_name if g_fibo_code == fo_code else fo_code
        try:
            context.bot.delete_message(chat_id=query.message.chat_id, message_id=query.message.message_id)
        except Exception:
            pass
        target_nicks_fo = g_selected_accounts[:] if g_selected_accounts else [None]

        def process_nick_fibo_ord(nick, t_acct_no, t_access_token, t_app_key, t_app_secret):
            nick_label = f"[{nick}]" if nick else ""
            try:
                # 주문정보 존재시 취소 처리
                if order_cancel_proc(t_access_token, t_app_key, t_app_secret, str(t_acct_no), fo_code, '01') != 'success':
                    return
                e_fo2 = stock_balance(t_access_token, t_app_key, t_app_secret, t_acct_no, "")
                ord_psbl_qty_fo = 0
                for i in range(len(e_fo2.index)):
                    if e_fo2['pdno'][i] == fo_code:
                        ord_psbl_qty_fo = int(e_fo2['ord_psbl_qty'][i])
                        break
                if ord_psbl_qty_fo <= 0:
                    context.bot.send_message(
                        chat_id=query.message.chat_id,
                        text=f"{nick_label}[{fo_name}({fo_code})] 주문가능수량이 없어 매도 불가"
                    )
                else:
                    sell_qty_fo = min(fo_qty, ord_psbl_qty_fo)
                    ord_result = order_cash(
                        False, t_access_token, t_app_key, t_app_secret,
                        str(t_acct_no), fo_code, "00", str(sell_qty_fo), str(int(fo_price))
                    )
                    ord_no = ord_result.get('KRX_FWDG_ORD_ORGNO', '') + '-' + ord_result.get('ODNO', '')
                    context.bot.send_message(
                        chat_id=query.message.chat_id,
                        text=(f"{nick_label}[{fo_name}(<code>{fo_code}</code>)] "
                              f"주문번호: <code>{ord_no}</code>\n"
                              f"매도주문: {format(int(fo_price), ',d')}원 × {sell_qty_fo}주"),
                        parse_mode='HTML'
                    )
            except Exception as e:
                context.bot.send_message(
                    chat_id=query.message.chat_id,
                    text=f"{nick_label}[피보나치 매도주문] 오류: {str(e)}"
                )

        threads_fo = []
        for nick in target_nicks_fo:
            try:
                ac_fo = account(nick) if nick else account()
            except Exception as e:
                nick_label = f"[{nick}]" if nick else ""
                context.bot.send_message(chat_id=query.message.chat_id, text=f"{nick_label}[계좌조회 오류] {str(e)}")
                continue
            t = threading.Thread(
                target=process_nick_fibo_ord,
                args=(nick, ac_fo['acct_no'], ac_fo['access_token'], ac_fo['app_key'], ac_fo['app_secret'])
            )
            threads_fo.append(t)
            t.start()
        for t in threads_fo:
            t.join()

    elif command == "잔고정리":
        query.edit_message_text(text="[잔고정리] 메뉴를 선택하세요", reply_markup=build_balance_menu_markup())

    elif command == "main_menu":
        query.edit_message_text(text="메뉴를 선택하세요", reply_markup=build_main_menu_markup())

    elif command == "현재가정리":
        # 기준계좌 보유종목을 체크박스 목록으로 표시
        try:
            ac_bc = account(arguments[1])
            c_bc = stock_balance(ac_bc['access_token'], ac_bc['app_key'], ac_bc['app_secret'], ac_bc['acct_no'], "")
        except Exception as e:
            query.edit_message_text(text=f"[현재가 정리] 잔고 조회 오류: {str(e)}")
            return
        g_bcln_list.clear()
        g_bcln_sel.clear()
        for j, _ in enumerate(c_bc.index):
            bc_qty = int(c_bc['hldg_qty'][j])
            if bc_qty > 0:
                g_bcln_list.append((c_bc['pdno'][j], c_bc['prdt_name'][j], bc_qty))
        if not g_bcln_list:
            query.edit_message_text(text="[현재가 정리] 보유종목이 없습니다.")
            return
        show_bcln_keyboard(query)

    elif command.startswith("bcln_t:"):
        bc_code = command.split(":", 1)[1]
        if bc_code in g_bcln_sel:
            del g_bcln_sel[bc_code]
        else:
            bc_name = next((n for c, n, _ in g_bcln_list if c == bc_code), bc_code)
            g_bcln_sel[bc_code] = bc_name
        show_bcln_keyboard(query)

    elif command == "bcln_all":
        if len(g_bcln_sel) == len(g_bcln_list):
            g_bcln_sel.clear()
        else:
            g_bcln_sel.clear()
            g_bcln_sel.update({c: n for c, n, _ in g_bcln_list})
        show_bcln_keyboard(query)

    elif command == "bcln_back":
        # 계좌 선택 → 종목 체크박스 화면으로 복귀 (선택 상태 유지)
        if not g_bcln_list:
            query.edit_message_text(text="[현재가 정리] 세션 정보가 없습니다. 메뉴를 다시 시작해 주세요.")
            return
        show_bcln_keyboard(query)

    elif command == "bcln_next":
        if not g_bcln_sel:
            try:
                query.answer("정리할 종목을 1개 이상 선택하세요.", show_alert=True)
            except Exception:
                pass
            return
        g_selected_accounts.clear()
        show_account_selection_keyboard(query, "BCLN")

    elif command == "반등정리":
        # 기준계좌 보유종목 중 물타기(직전 평균단가보다 낮은 가격 매수) 잔량이 있는 종목 목록
        try:
            ac_rb = account(arguments[1])
            c_rb = stock_balance(ac_rb['access_token'], ac_rb['app_key'], ac_rb['app_secret'], ac_rb['acct_no'], "")
        except Exception as e:
            query.edit_message_text(text=f"[물타기 정리] 잔고 조회 오류: {str(e)}")
            return
        g_rbcl_list.clear()
        g_rbcl.clear()
        rb_buttons = []
        for j, _ in enumerate(c_rb.index):
            rb_qty = int(c_rb['hldg_qty'][j])
            if rb_qty <= 0:
                continue
            rb_code, rb_name = c_rb['pdno'][j], c_rb['prdt_name'][j]
            try:
                rb_lot = rbcl_build_lots(ac_rb['acct_no'], rb_name)
            except Exception as e:
                print(f"[물타기 정리] {rb_name} 체결이력 조회 오류: {e}")
                continue
            # 체결이력 재구성 수량이 잔고와 일치하고 물타기 잔량이 있는 종목만
            rb_pchs = c_rb['pchs_amt'][j] if 'pchs_amt' in c_rb.columns else ''
            rb_pchs = int(float(rb_pchs)) if str(rb_pchs).strip() else int(float(c_rb['pchs_avg_pric'][j]) * rb_qty)
            rb_amt = rbcl_avgdown_amt(rb_pchs, rb_lot)
            if rb_lot['qty'] != rb_qty or rb_lot['avgdown_qty'] <= 0 or rb_amt <= 0:
                continue
            g_rbcl_list[rb_code] = rb_name
            rb_buttons.append(InlineKeyboardButton(
                f"{rb_name}({rb_code}) 물타기금액 {format(rb_amt, ',d')}원",
                callback_data=f"rbcl_s:{rb_code}"
            ))
        if not rb_buttons:
            query.edit_message_text(text="[물타기 정리] 직전 평균단가보다 낮은 가격에 매수체결된 보유종목이 없습니다.")
            return
        rb_rows = build_menu(rb_buttons, 1)
        rb_rows.append([InlineKeyboardButton("◀ 뒤로가기", callback_data="menu,잔고정리")])
        query.edit_message_text(text="[물타기 정리] 물타기 정리할 종목을 선택하세요:", reply_markup=InlineKeyboardMarkup(rb_rows))

    elif command.startswith("rbcl_s:"):
        rb_code = command.split(":", 1)[1]
        if rb_code not in g_rbcl_list:
            query.edit_message_text(text="[물타기 정리] 세션 정보가 없습니다. 메뉴를 다시 시작해 주세요.")
            return
        g_rbcl.clear()
        g_rbcl.update({"code": rb_code, "name": g_rbcl_list[rb_code]})
        g_selected_accounts.clear()
        show_account_selection_keyboard(query, "RBCL")

    elif command == "분할매수":
        menuNum = "SPB"
        query.edit_message_text(text="[분할매수] 종목명(종목코드), 전체 매수금액, 분할 매수 횟수(2~20)를 입력하세요.")

    elif command == "분할매도":
        # 기준계좌 보유종목을 체크박스 목록으로 표시 (선택 → 다중계좌 선택 → 비율·횟수 입력)
        menuNum = "0"
        try:
            ac_ps = account(arguments[1])
            c_ps = stock_balance(ac_ps['access_token'], ac_ps['app_key'], ac_ps['app_secret'], ac_ps['acct_no'], "")
        except Exception as e:
            query.edit_message_text(text=f"[분할매도] 잔고 조회 오류: {str(e)}")
            return
        g_sps_list.clear()
        g_sps_sel.clear()
        for j, _ in enumerate(c_ps.index):
            ps_qty = int(c_ps['hldg_qty'][j])
            if ps_qty > 0:
                g_sps_list.append((c_ps['pdno'][j], c_ps['prdt_name'][j], ps_qty))
        if not g_sps_list:
            query.edit_message_text(
                text="[분할매도] 보유종목이 없습니다.",
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("◀ 뒤로가기", callback_data="menu,잔고정리")]])
            )
            return
        show_sps_keyboard(query)

    elif command.startswith("sps_t:"):
        ps_code = command.split(":", 1)[1]
        if ps_code in g_sps_sel:
            del g_sps_sel[ps_code]
        else:
            g_sps_sel[ps_code] = next((n for c, n, _ in g_sps_list if c == ps_code), ps_code)
        show_sps_keyboard(query)

    elif command == "sps_all":
        if len(g_sps_sel) == len(g_sps_list):
            g_sps_sel.clear()
        else:
            g_sps_sel.clear()
            g_sps_sel.update({c: n for c, n, _ in g_sps_list})
        show_sps_keyboard(query)

    elif command == "sps_back":
        # 계좌 선택 → 종목 체크박스 화면으로 복귀 (선택 상태 유지)
        menuNum = "0"
        if not g_sps_list:
            query.edit_message_text(text="[분할매도] 세션 정보가 없습니다. 메뉴를 다시 시작해 주세요.")
            return
        show_sps_keyboard(query)

    elif command == "sps_next":
        if not g_sps_sel:
            try:
                query.answer("분할매도할 종목을 1개 이상 선택하세요.", show_alert=True)
            except Exception:
                pass
            return
        g_selected_accounts.clear()
        show_account_selection_keyboard(query, "SPS")

    elif command.startswith("split_back:"):
        # 분할 차수 선택 → 계좌 선택으로 되돌아가기 (선택된 계좌는 유지)
        menuNum = "0"
        show_account_selection_keyboard(query, command.split(":")[1])

    elif command.startswith("split_buy:") or command.startswith("split_sell:"):
        is_buy = command.startswith("split_buy:")
        sp_label = "매수" if is_buy else "매도"
        _, sp_code, sp_n = command.split(":")
        sp_n = int(sp_n)
        sp_chat = query.message.chat_id

        # 세션 확인: 분할매수는 종목코드, 분할매도는 확정된 대상종목 목록 기준
        if g_split_count <= 0 or (is_buy and sp_code != g_split_code) or (not is_buy and (sp_code != "SPS" or not g_sps_items)):
            context.bot.send_message(chat_id=sp_chat, text=f"[분할{sp_label}] 세션 정보가 없습니다. 메뉴를 다시 시작해 주세요.")
            return

        # 클릭된 차수 버튼만 제거 (나머지·뒤로가기 유지)
        try:
            remaining = [btn for row in query.message.reply_markup.inline_keyboard for btn in row if btn.callback_data != command]
            context.bot.edit_message_reply_markup(
                chat_id=sp_chat, message_id=query.message.message_id,
                reply_markup=InlineKeyboardMarkup(build_menu(remaining, 2))
            )
        except Exception:
            pass

        sp_items = {sp_code: g_split_company} if is_buy else dict(g_sps_items)
        sp_total = g_split_total
        sp_count = g_split_count
        sp_base = dict(g_split_base_qty)
        sp_blocked = set(g_split_blocked)
        sp_nicks = g_selected_accounts[:] if g_selected_accounts else [None]

        def process_split(nick, t_acct_no, t_access_token, t_app_key, t_app_secret):
            t_label = nick if nick else arguments[1]

            if is_buy:
                tag = f"-{t_label}-[{g_split_company}(<code>{sp_code}</code>)] {sp_n}차 매수"
                try:
                    if t_label in sp_blocked:
                        context.bot.send_message(chat_id=sp_chat, parse_mode='HTML',
                            text=f"{tag} 제외 — 전체 매수금액이 매수가능금액 한도를 초과")
                        return
                    sp_amt = split_tranche(sp_total, sp_count, sp_n)
                    b = int(inquire_psbl_order(t_access_token, t_app_key, t_app_secret, t_acct_no))
                    if b < sp_amt:
                        context.bot.send_message(chat_id=sp_chat, parse_mode='HTML',
                            text=f"{tag} 불가 — 매수금액 {format(sp_amt, ',d')}원이 매수가능금액 {format(b, ',d')}원을 초과")
                        return
                    ap = inquire_price(t_access_token, t_app_key, t_app_secret, sp_code)
                    sp_price = int(ap['stck_prpr'])
                    sp_price = round_to_valid_price(sp_price, get_tick_size(sp_price))
                    sp_qty = sp_amt // sp_price if sp_price > 0 else 0
                    if sp_qty <= 0:
                        context.bot.send_message(chat_id=sp_chat, parse_mode='HTML',
                            text=f"{tag} 불가 — 매수금액 {format(sp_amt, ',d')}원으로 매수 가능한 수량 없음 (현재가 {format(sp_price, ',d')}원)")
                        return
                    c_sp = order_cash(True, t_access_token, t_app_key, t_app_secret, str(t_acct_no),
                                      sp_code, "00", str(sp_qty), str(sp_price))
                    if c_sp is not None and c_sp['ODNO'] != "":
                        context.bot.send_message(chat_id=sp_chat, parse_mode='HTML',
                            text=(f"{tag} 주문 완료 | 가격: {format(sp_price, ',d')}원 | 수량: {format(sp_qty, ',d')}주 | "
                                  f"금액: {format(sp_price * sp_qty, ',d')}원 | 주문번호: <code>{str(int(c_sp['ODNO']))}</code>"))
                    else:
                        context.bot.send_message(chat_id=sp_chat, parse_mode='HTML', text=f"{tag} 주문 실패")
                except Exception as e:
                    context.bot.send_message(chat_id=sp_chat, parse_mode='HTML', text=f"{tag} 오류: {str(e)}")
                return

            # 분할매도: 선택한 종목별로 n차 몫을 현재가 매도
            try:
                e_sp = stock_balance(t_access_token, t_app_key, t_app_secret, str(t_acct_no), "")
                psbl_map = {e_sp['pdno'][j]: int(e_sp['ord_psbl_qty'][j]) for j, _ in enumerate(e_sp.index)}
            except Exception as e:
                context.bot.send_message(chat_id=sp_chat, text=f"-{t_label}- [분할매도] {sp_n}차 잔고 조회 오류: {str(e)}")
                return
            for it_code, it_name in sp_items.items():
                tag = f"-{t_label}-[{it_name}(<code>{it_code}</code>)] {sp_n}차 매도"
                try:
                    sp_plan_qty = split_tranche(sp_base.get(f"{t_label}|{it_code}", 0), sp_count, sp_n)
                    if sp_plan_qty <= 0:
                        context.bot.send_message(chat_id=sp_chat, parse_mode='HTML', text=f"{tag} 불가 — 분할 매도수량 0주")
                        continue
                    sp_psbl = psbl_map.get(it_code, 0)
                    if sp_psbl <= 0:
                        context.bot.send_message(chat_id=sp_chat, parse_mode='HTML', text=f"{tag} 불가 — 매도가능수량 없음")
                        continue
                    sp_qty = min(sp_plan_qty, sp_psbl)
                    ap = inquire_price(t_access_token, t_app_key, t_app_secret, it_code)
                    sp_price = int(ap['stck_prpr'])
                    sp_price = round_to_valid_price(sp_price, get_tick_size(sp_price))
                    c_sp = order_cash(False, t_access_token, t_app_key, t_app_secret, str(t_acct_no),
                                      it_code, "00", str(sp_qty), str(sp_price))
                    if c_sp is not None and c_sp['ODNO'] != "":
                        context.bot.send_message(chat_id=sp_chat, parse_mode='HTML',
                            text=(f"{tag} 주문 완료 | 가격: {format(sp_price, ',d')}원 | 수량: {format(sp_qty, ',d')}주 | "
                                  f"금액: {format(sp_price * sp_qty, ',d')}원 | 주문번호: <code>{str(int(c_sp['ODNO']))}</code>"))
                    else:
                        context.bot.send_message(chat_id=sp_chat, parse_mode='HTML', text=f"{tag} 주문 실패")
                except Exception as e:
                    context.bot.send_message(chat_id=sp_chat, parse_mode='HTML', text=f"{tag} 오류: {str(e)}")
                time.sleep(0.3)  # 초당 호출 제한

        sp_threads = []
        for nick in sp_nicks:
            try:
                ac_sp = account(nick) if nick else account(arguments[1])
            except Exception as e:
                context.bot.send_message(chat_id=sp_chat, text=f"-{nick or arguments[1]}- 계좌조회 오류: {str(e)}")
                continue
            t = threading.Thread(target=process_split,
                                 args=(nick, ac_sp['acct_no'], ac_sp['access_token'], ac_sp['app_key'], ac_sp['app_secret']))
            sp_threads.append(t)
            t.start()
            time.sleep(0.5)
        for t in sp_threads:
            t.join()

    elif command == "시장관리":
        query.edit_message_text(text="[시장관리] 메뉴를 선택하세요", reply_markup=build_market_menu_markup())

    elif command == "시장흐름":
        g_selected_accounts.clear()
        show_account_selection_keyboard(query, "MKTM")

    elif command == "mktm_back":
        # 시장흐름 선택 → 다중계좌 선택으로 복귀 (선택된 계좌 유지)
        menuNum = "0"
        show_account_selection_keyboard(query, "MKTM")

    elif command.startswith("mktm_lv:"):
        # 시장관리 — 시장흐름 버튼 선택 → 매매금액 입력 프롬프트
        mktm_level = command.split(":", 1)[1]
        level_label = {"1": "시장상승", "2": "시장하락", "3": "시장패턴"}.get(mktm_level, mktm_level)
        g_mktm_level = mktm_level
        menuNum = "MKTM"
        selected_str = ", ".join(g_selected_accounts) if g_selected_accounts else "선택 없음(현재계좌)"
        query.edit_message_text(
            text=(f"[선택계좌: {selected_str}]\n"
                  f"[{level_label}] 계좌리스크: {MKTM_RISK_RATE.get(mktm_level)}%\n"
                  f"매매금액(0:{format(MKTM_DEFAULT_ASSET, ',d')}원)을 입력하세요.")
        )

    elif data_selected.startswith('tp:'):
        # kis_trading_set.py 에서 전송한 종목 교체 고려 대상 이탈가(stop_price), 목표가(target_price), 최종이탈가(exit_price), 매도비율(trail_plan) 입력 처리
        parts = data_selected.split(':')
        if len(parts) == 6:
            global g_tp_pending
            # 종목명은 DB에서 조회 (callback_data 64바이트 제한 회피)
            _tp_code = parts[2]
            _tp_name = _tp_code
            try:
                with get_conn().cursor() as cur_tp:
                    cur_tp.execute(
                        "SELECT name FROM trading_trail WHERE code = %s ORDER BY trail_dtm DESC LIMIT 1",
                        (_tp_code,)
                    )
                    _row = cur_tp.fetchone()
                    if _row:
                        _tp_name = _row[0]
            except Exception:
                pass
            g_tp_pending[query.message.chat_id] = {
                'acct_no':   parts[1],
                'name':      _tp_name,
                'code':      _tp_code,
                'trail_day': parts[3],
                'trail_dtm': parts[4],
                'trail_tp':  parts[5],
            }
            menuNum = 'tp'
            # 버튼 메시지는 그대로 유지 — 새 메시지로 입력 요청
            context.bot.send_message(
                chat_id=query.message.chat_id,
                text=f"[{_tp_name}] 이탈가(현재가:0), 목표가(보유단가5% 또는 현재가5%:0), 최종이탈가(저가:0), 매도비율(취소:0)을 입력하세요."
            )

get_handler = CommandHandler('reserve', get_command)
updater.dispatcher.add_handler(get_handler)

updater.dispatcher.add_handler(CallbackQueryHandler(callback_get))

def is_signed_float_2dec(val: str) -> bool:
    """양수/음수 실수 허용, 소숫점 2자리까지"""
    pattern = r"^-?\d+(\.\d{1,2})?$"
    return re.match(pattern, val) is not None

def get_tick_size(price):
    """가격에 따른 국내 주식 호가단위 계산 (2025년 기준)"""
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
    else:
        return 1000

def round_to_valid_price(price, tick, direction='nearest'):
    """입력 가격을 호가단위에 맞게 조정"""
    if direction == 'up':
        return math.ceil(price / tick) * tick
    elif direction == 'down':
        return math.floor(price / tick) * tick
    else:
        return round(price / tick) * tick

# 날짜형식 변환(년월)
def get_date_str(s):
    r = re.search(r"\d{4}/\d{2}", s)
    return r.group().replace('/', '-') if r else ''

def initMenuNum():
    global menuNum
    global chartReq
    menuNum = "0"
    chartReq = "0"

# 단기시장 기준 미리보기 섹션 (매수금액·매수량·손실금액) 생성 → (표시문자열, 매수량)
def build_short_market_section(buy_price, loss_price, short_amt, short_label):
    if short_amt <= 0 or buy_price <= 0:
        return "", 0
    qty = int(round(short_amt / buy_price))
    amt = buy_price * qty
    loss = (buy_price - loss_price) * qty
    text = (
        "\n─────────────────\n"
        f"  단기시장 기준 (제안: {format(short_amt, ',d')}원 | {short_label})\n"
        f"  매수금액: {format(amt, ',d')}원 | 매수량: {format(qty, ',d')}주 | 손실금액: {format(loss, ',d')}원"
    )
    return text, qty

# 분할 n차 몫 계산 (마지막 차수에 나머지 포함)
def split_tranche(total, count, n):
    base = total // count
    return base + (total - base * count) if n == count else base

def echo(update, context):
    user_id = update.effective_chat.id
    user_text = update.message.text
    global g_buy_amount
    global g_buy_price
    global g_sell_amount
    global g_sell_price
    global g_buy_code
    global g_sell_code
    global g_code
    global g_company
    global g_market_buy_company
    global g_market_sell_company
    global g_market_buy_code
    global g_market_sell_code
    global g_market_buy_amount
    global g_market_sell_amount
    global chartReq
    global g_order_no
    global g_revise_price
    global g_dvsn_cd
    global g_remain_qty
    global g_loss_price
    global g_risk_sum
    global g_low_price
    global g_selected_accounts
    global menuNum
    global g_corr_code, g_corr_company, g_corr_dvsn
    global g_cncl_code, g_cncl_company, g_cncl_dvsn
    global g_fibo_code, g_fibo_name
    global g_rsv_sell_code, g_rsv_sell_name
    global g_rsv_corr_code, g_rsv_corr_name, g_rsv_corr_dvsn
    global g_rsv_cncl_code, g_rsv_cncl_name, g_rsv_cncl_dvsn
    global g_hchg_code, g_hchg_name
    global g_mktm_level
    global g_split_code, g_split_company, g_split_total, g_split_count

    # 관심종목 가격 직접입력 대기 처리
    pending = _pending_register.get(user_id)
    if pending and pending.get('waiting_input'):
        parts = user_text.strip().replace(' ', '').split(',')
        if len(parts) == 2 and all(p.isdigit() for p in parts):
            input_high = int(parts[0])
            input_low  = int(parts[1])
            # 0 입력시 금일고가/금일저가(자동조회값) 사용
            if input_high != 0:
                pending['through_price'] = input_high
            if input_low != 0:
                pending['leave_price'] = input_low
            del pending['waiting_input']
            _pending_register.pop(user_id, None)
            _do_interest_register(user_id, context, pending)
        else:
            context.bot.send_message(
                chat_id=user_id,
                text="입력 형식이 올바르지 않습니다. 쉼표로 구분된 숫자 두 개를 입력하세요.\n예) 75000,73000  (0 입력시 금일고가/저가 자동적용)"
            )
        return

    code = ""
    company = ""
    # 주식 현재가
    stck_prpr = ''
    # 전일 대비율
    prdy_ctrt = ''
    # 누적 거래량
    acml_vol = ''
    # 전일 대비 거래량 비율
    prdy_vrss_vol_rate = ''
    # HTS 시가총액
    hts_avls = ''
    # PBR
    pbr = ''
    # BPS
    bps = ''
    # 대표시장
    market_kor = ''
    # 업종
    industry_kor = ''

    chartReq = "1"

    # 보유종목 매도 — 종목코드는 버튼 선택 시 저장된 전역값 사용, 매도가+매도율만 입력
    if menuNum == '01':
        initMenuNum()
        global g_holding_sell_code, g_holding_sell_name, g_holding_sell_price
        parts01 = user_text.strip().split(',', 1)
        # 매도가 끝에 % 입력시 선택계좌별 보유단가 기준 %(양/음의 정수) 적용
        price_tok_01 = parts01[0].strip().replace(' ', '') if parts01 else ''
        pct_mode_01  = price_tok_01.endswith('%')
        pct_body_01  = price_tok_01[:-1] if pct_mode_01 else ''
        pct_valid_01 = (pct_mode_01 and pct_body_01.lstrip('+-').isdecimal()
                        and len(pct_body_01) - len(pct_body_01.lstrip('+-')) <= 1)
        if (len(parts01) < 2
                or not (price_tok_01.isdecimal() or pct_valid_01)
                or not parts01[1].strip().isdecimal()
                or not (1 <= int(parts01[1].strip()) <= 100)
                or (pct_valid_01 and int(pct_body_01) <= -100)):
            context.bot.send_message(
                chat_id=user_id,
                text=f"[{g_holding_sell_name}] 매도가(현재가:0, 보유단가 기준:5% 또는 -3%) 정수, 매도 비율은 1~100 사이 정수로 입력하세요."
            )
            return
        sell_pct_01 = int(pct_body_01) if pct_valid_01 else None
        if sell_pct_01 is None:
            sell_price_01 = g_holding_sell_price if price_tok_01 == '0' else int(price_tok_01)
            sell_price_01 = round_to_valid_price(sell_price_01, get_tick_size(sell_price_01))
        else:
            sell_price_01 = 0  # 계좌별 보유단가 기준으로 process_nick_01 에서 계산
        sell_ratio_01 = int(parts01[1].strip())
        sell_market_01 = sell_pct_01 is None and is_market_input(price_tok_01)   # 동시호가 시간대 0 입력시 시장가
        cb_code_01    = g_holding_sell_code
        cb_name_01    = g_holding_sell_name
        target_nicks_01 = g_selected_accounts[:] if g_selected_accounts else [None]

        def process_nick_01(nick, t_acct_no, t_access_token, t_app_key, t_app_secret):
            try:
                c_bal = stock_balance(t_access_token, t_app_key, t_app_secret, t_acct_no, "")
                t_hldg_qty = 0
                t_avg_price = 0.0
                for i, _ in enumerate(c_bal.index):
                    if c_bal['pdno'][i] == cb_code_01:
                        t_hldg_qty = int(c_bal['hldg_qty'][i])
                        t_avg_price = float(c_bal['pchs_avg_pric'][i])
                        break
                if t_hldg_qty == 0:
                    context.bot.send_message(chat_id=user_id,
                        text=f"-{nick}-[{cb_name_01}(<code>{cb_code_01}</code>)] 보유 수량 없음", parse_mode='HTML')
                    return
                pct_note_01 = ""
                if sell_pct_01 is not None:
                    if t_avg_price <= 0:
                        context.bot.send_message(chat_id=user_id,
                            text=f"-{nick}-[{cb_name_01}(<code>{cb_code_01}</code>)] 보유단가 조회 불가", parse_mode='HTML')
                        return
                    t_sell_price = int(t_avg_price * (1 + sell_pct_01 / 100))
                    t_sell_price = round_to_valid_price(t_sell_price, get_tick_size(t_sell_price))
                    pct_note_01 = f" [보유단가:{format(int(t_avg_price), ',d')}원 {sell_pct_01:+d}%]"
                else:
                    t_sell_price = sell_price_01
                t_sell_qty = max(1, int(t_hldg_qty * sell_ratio_01 / 100))
                ord_dvsn_01, ord_unpr_01 = resolve_ord_dvsn_price(sell_market_01, t_sell_price)
                c_ord = order_cash(False, t_access_token, t_app_key, t_app_secret, str(t_acct_no),
                                   cb_code_01, ord_dvsn_01, str(t_sell_qty), ord_unpr_01)
                if c_ord is not None and c_ord['ODNO'] != "":
                    time.sleep(0.5)
                    output1 = daily_order_complete(t_access_token, t_app_key, t_app_secret,
                                                   t_acct_no, cb_code_01, c_ord['ODNO'], '01')
                    tdf = pd.DataFrame(output1)
                    d = tdf[['odno', 'ord_qty', 'ord_unpr', 'avg_prvs', 'tot_ccld_qty', 'tot_ccld_amt', 'rmn_qty']]
                    for k, _ in enumerate(d.index):
                        d_price = d['avg_prvs'][k] if int(d['avg_prvs'][k]) > 0 else d['ord_unpr'][k]
                        d_qty   = d['ord_qty'][k]
                        d_no    = int(d['odno'][k])
                        d_price_txt = "시장가" if sell_market_01 and int(d_price) == 0 else format(int(d_price), ',d') + "원"
                        context.bot.send_message(
                            chat_id=user_id,
                            text=f"-{nick}-[{cb_name_01}(<code>{cb_code_01}</code>)] "
                                 f"매도가:{d_price_txt} | 매도량:{format(int(d_qty), ',d')}주 "
                                 f"({sell_ratio_01}%) 매도주문 완료, 주문번호:<code>{d_no}</code>{pct_note_01}",
                            parse_mode='HTML'
                        )
                else:
                    context.bot.send_message(
                        chat_id=user_id,
                        text=f"-{nick}-[{cb_name_01}(<code>{cb_code_01}</code>)] "
                             f"매도가:{format(t_sell_price, ',d')}원 | 매도량:{format(t_sell_qty, ',d')}주 매도주문 실패{pct_note_01}",
                        parse_mode='HTML'
                    )
            except Exception as e:
                context.bot.send_message(chat_id=user_id,
                    text=f"-{nick}-[{cb_name_01}(<code>{cb_code_01}</code>)] 매도주문 오류: {str(e)}", parse_mode='HTML')

        threads_01 = []
        for nick in target_nicks_01:
            if nick is not None:
                ac_01 = account(nick)
            else:
                ac_01 = account(arguments[1])
                nick  = arguments[1]
            t = threading.Thread(target=process_nick_01,
                                 args=(nick, ac_01['acct_no'], ac_01['access_token'],
                                       ac_01['app_key'], ac_01['app_secret']))
            threads_01.append(t)
            t.start()
        for t in threads_01:
            t.join()
        return

    # 보유종목 필드값 수정 — 입력값은 가격 숫자만, 종목코드 입력 없음
    if menuNum == '02':
        initMenuNum()
        global g_holding_edit_code, g_holding_edit_name, g_holding_edit_field
        field_col_map = {
            "이탈가":    "sign_support_price",
            "최종이탈가": "end_loss_price",
            "목표가":    "sign_resist_price",
            "최종목표가": "end_target_price",
        }
        col = field_col_map.get(g_holding_edit_field)
        if not col:
            context.bot.send_message(chat_id=user_id, text="수정할 항목이 선택되지 않았습니다.")
            return
        if not user_text.strip().lstrip('-').isdecimal():
            context.bot.send_message(chat_id=user_id,
                text=f"[{g_holding_edit_name}({g_holding_edit_code})] {g_holding_edit_field}: 숫자만 입력하세요.")
            return
        new_val = int(user_text.strip())
        new_val = round_to_valid_price(new_val, get_tick_size(new_val))
        try:
            c02 = get_conn()
            with c02.cursor() as cur02:
                cur02.execute(
                    f'UPDATE public."stockBalance_stock_balance" SET {col} = %s '
                    f"WHERE code = %s AND proc_yn = 'Y'",
                    (new_val, g_holding_edit_code)
                )
                updated = cur02.rowcount
            c02.commit()
            context.bot.send_message(
                chat_id=user_id,
                text=f"[{g_holding_edit_name}(<code>{g_holding_edit_code}</code>)] "
                     f"{g_holding_edit_field} → {format(new_val, ',d')}원 ({updated}건 업데이트)",
                parse_mode='HTML'
            )
        except Exception as e:
            try:
                get_conn().rollback()
            except Exception:
                pass
            context.bot.send_message(chat_id=user_id,
                text=f"[{g_holding_edit_name}] {g_holding_edit_field} 업데이트 오류: {str(e)}")
        return

    # kis_holding_item_total.py 에서 전송한 전량매도 대상 매도가 입력 처리
    if menuNum == '03':
        initMenuNum()
        global g_signal_sell_code, g_signal_sell_name, g_signal_sell_qty
        if not user_text.strip().isdecimal():
            context.bot.send_message(chat_id=user_id,
                text=f"[{g_signal_sell_name}] 매도가는 숫자(0=현재가)로 입력하세요.")
            return
        input_price = int(user_text.strip())
        input_price = round_to_valid_price(input_price, get_tick_size(input_price))
        ss_code = g_signal_sell_code
        ss_name = g_signal_sell_name
        ss_qty  = g_signal_sell_qty

        def process_signal_sell_94():
            try:
                ac_03 = account(arguments[1])
                sell_price_03 = input_price
                if sell_price_03 == 0:
                    ap = inquire_price(ac_03['access_token'], ac_03['app_key'], ac_03['app_secret'], ss_code)
                    sell_price_03 = int(ap['stck_prpr'])
                c_ord = order_cash(False, ac_03['access_token'], ac_03['app_key'], ac_03['app_secret'],
                                   str(ac_03['acct_no']), ss_code, "00", str(ss_qty), str(sell_price_03))
                if c_ord is not None and c_ord['ODNO'] != "":
                    time.sleep(0.5)
                    output1 = daily_order_complete(ac_03['access_token'], ac_03['app_key'], ac_03['app_secret'],
                                                   ac_03['acct_no'], ss_code, c_ord['ODNO'], '01')
                    tdf = pd.DataFrame(output1)
                    d = tdf[['odno', 'ord_qty', 'ord_unpr', 'avg_prvs', 'tot_ccld_qty', 'tot_ccld_amt', 'rmn_qty']]
                    for k, _ in enumerate(d.index):
                        d_price = d['avg_prvs'][k] if int(d['avg_prvs'][k]) > 0 else d['ord_unpr'][k]
                        d_qty  = d['ord_qty'][k]
                        d_ccld = d['tot_ccld_qty'][k]
                        d_amt  = d['tot_ccld_amt'][k]
                        d_rmn  = d['rmn_qty'][k]
                        d_no   = int(d['odno'][k])
                        context.bot.send_message(
                            chat_id=user_id,
                            text=f"[{ss_name}(<code>{ss_code}</code>)] "
                                 f"매도가:{format(int(d_price), ',d')}원 | 주문량:{format(int(d_qty), ',d')}주 | "
                                 f"체결량:{format(int(d_ccld), ',d')}주 | 체결금:{format(int(d_amt), ',d')}원 | "
                                 f"잔량:{format(int(d_rmn), ',d')}주 | 주문번호:<code>{d_no}</code>",
                            parse_mode='HTML'
                        )
                else:
                    context.bot.send_message(chat_id=user_id,
                        text=f"[{ss_name}({ss_code})] 전량매도 주문 실패")
            except Exception as e:
                context.bot.send_message(chat_id=user_id,
                    text=f"[{ss_name}({ss_code})] 전량매도 오류: {str(e)}")

        threading.Thread(target=process_signal_sell_94).start()
        return

    # 관심종목 필드값 수정 — 숫자만 입력
    if menuNum == '04':
        initMenuNum()
        global g_interest_edit_code, g_interest_edit_name, g_interest_edit_field
        ii_field_col_map = {
            "1차저항가":  "through_price",
            "1차지지가":  "leave_price",
            "2차저항가":  "resist_price",
            "2차지지가":  "support_price",
            "추세상한가": "trend_high_price",
            "추세이탈가": "trend_low_price",
        }
        col04 = ii_field_col_map.get(g_interest_edit_field)
        if not col04:
            context.bot.send_message(chat_id=user_id, text="수정할 항목이 선택되지 않았습니다.")
            return
        if not user_text.strip().lstrip('-').isdecimal():
            context.bot.send_message(chat_id=user_id,
                text=f"[{g_interest_edit_name}({g_interest_edit_code})] {g_interest_edit_field}: 숫자만 입력하세요.")
            return
        new_val04 = int(user_text.strip())
        new_val04 = round_to_valid_price(new_val04, get_tick_size(new_val04))
        try:
            c04 = get_conn()
            # 현재 DB 값 조회 (연쇄 비교용)
            with c04.cursor() as cur_r:
                cur_r.execute(
                    'SELECT through_price, leave_price, resist_price, support_price, trend_high_price, trend_low_price '
                    'FROM public."interestItem_interest_item" '
                    "WHERE code = %s AND proc_yn = 'Y' AND length(code) > 4",
                    (g_interest_edit_code,)
                )
                cur_row = cur_r.fetchone()
            if cur_row:
                _, _, db_resist, db_support, db_trend_high, db_trend_low = [
                    int(v) if v is not None else 0 for v in cur_row
                ]
            else:
                db_resist = db_support = db_trend_high = db_trend_low = 0

            # 변경할 컬럼/값 결정 (연쇄 규칙 적용)
            updates = {col04: new_val04}
            changed_labels = [g_interest_edit_field]

            if g_interest_edit_field == "1차저항가":
                if new_val04 > db_resist:
                    updates["resist_price"] = new_val04
                    changed_labels.append("2차저항가")
                if new_val04 > db_trend_high:
                    updates["trend_high_price"] = new_val04
                    changed_labels.append("추세상한가")
            elif g_interest_edit_field == "2차저항가":
                if new_val04 > db_trend_high:
                    updates["trend_high_price"] = new_val04
                    changed_labels.append("추세상한가")
            elif g_interest_edit_field == "1차지지가":
                if new_val04 < db_support:
                    updates["support_price"] = new_val04
                    changed_labels.append("2차지지가")
                if new_val04 < db_trend_low:
                    updates["trend_low_price"] = new_val04
                    changed_labels.append("추세이탈가")
            elif g_interest_edit_field == "2차지지가":
                if new_val04 < db_trend_low:
                    updates["trend_low_price"] = new_val04
                    changed_labels.append("추세이탈가")

            set_clause = ", ".join(f"{k} = %s" for k in updates)
            values = list(updates.values()) + [g_interest_edit_code]
            with c04.cursor() as cur04:
                cur04.execute(
                    f'UPDATE public."interestItem_interest_item" SET last_chg_date = now(), {set_clause} '
                    f"WHERE code = %s AND proc_yn = 'Y'",
                    values
                )
                updated04 = cur04.rowcount
            c04.commit()
            changed_str = ", ".join(changed_labels)
            context.bot.send_message(
                chat_id=user_id,
                text=f"[{g_interest_edit_name}(<code>{g_interest_edit_code}</code>)] "
                     f"{changed_str} → {format(new_val04, ',d')}원 ({updated04}건 업데이트)",
                parse_mode='HTML'
            )
        except Exception as e:
            try: get_conn().rollback()
            except Exception: pass
            context.bot.send_message(chat_id=user_id,
                text=f"[{g_interest_edit_name}] {g_interest_edit_field} 업데이트 오류: {str(e)}")
        return

    # 신규 관심종목 등록 — 종목코드(종목명) 입력 후 가격 조회 → 2단계 확인
    if menuNum == '05':
        initMenuNum()
        try:
            ac05 = account(arguments[1])
            input_stripped = user_text.strip()
            # 종목코드 또는 종목명으로 코드 확인
            if input_stripped[:6].isdecimal() and len(input_stripped) >= 6:
                ii_new_code = input_stripped[:6].zfill(6)
                match05 = stock_code[stock_code.code == ii_new_code]
                ii_new_name = match05.company.values[0].strip() if len(match05) > 0 else ii_new_code
            else:
                match05 = stock_code[stock_code.company.str.strip() == input_stripped]
                if len(match05) == 0:
                    context.bot.send_message(chat_id=user_id,
                        text=f"'{input_stripped}' 종목을 찾을 수 없습니다. 종목코드(6자리) 또는 정확한 종목명을 입력하세요.")
                    return
                ii_new_code = match05.code.values[0]
                ii_new_name = input_stripped
            # 금일 고가/저가
            ap05 = inquire_price(ac05['access_token'], ac05['app_key'], ac05['app_secret'], ii_new_code)
            today_high = int(ap05['stck_hgpr'])
            today_low  = int(ap05['stck_lwpr'])
            # 20일 최고가/최저가 (일봉 중 최근 20일)
            d20_high, d20_low = get_period_high_low(ac05['access_token'], ac05['app_key'], ac05['app_secret'],
                                                     ii_new_code, period="D", count=20)
            # 1년 최고가/최저가 (월봉 12개월)
            y1_high, y1_low = get_period_high_low(ac05['access_token'], ac05['app_key'], ac05['app_secret'],
                                                   ii_new_code, period="M", count=12)
            d20_high = d20_high if d20_high is not None else 0
            d20_low  = d20_low  if d20_low  is not None else 0
            y1_high  = y1_high  if y1_high  is not None else 0
            y1_low   = y1_low   if y1_low   is not None else 0
            _pending_register[user_id] = {
                'code': ii_new_code,
                'name': ii_new_name,
                'acct_reg': str(ac05['acct_no']),
                'through_price': today_high,
                'leave_price': today_low,
                'd20_high': d20_high,
                'd20_low': d20_low,
                'y1_high': y1_high,
                'y1_low': y1_low,
            }
            markup = InlineKeyboardMarkup([[
                InlineKeyboardButton("현재값으로 등록", callback_data=f"menu,interest_confirm_{ii_new_code}"),
                InlineKeyboardButton("직접입력", callback_data=f"menu,interest_manual_{ii_new_code}"),
            ]])
            context.bot.send_message(
                chat_id=user_id,
                text=(f"[{ii_new_name}(<code>{ii_new_code}</code>)] 관심종목 등록\n"
                      f"  1차저항가(금일고가): {format(today_high, ',d')}원\n"
                      f"  1차지지가(금일저가): {format(today_low, ',d')}원\n"
                      f"  2차저항가(20일고가): {format(d20_high, ',d')}원\n"
                      f"  2차지지가(20일저가): {format(d20_low, ',d')}원\n"
                      f"  추세상한가(1년고가): {format(y1_high, ',d')}원\n"
                      f"  추세이탈가(1년저가): {format(y1_low, ',d')}원\n\n"
                      f"등록하시겠습니까?"),
                parse_mode='HTML',
                reply_markup=markup
            )
        except Exception as e:
            context.bot.send_message(chat_id=user_id,
                text=f"[관심종목 신규 등록] 오류: {str(e)}")
        return

    # 코스피/코스닥 필드값 변경 — 숫자만 입력
    if menuNum == '06':
        initMenuNum()
        global g_kk_code, g_kk_name, g_kk_field
        kk_field_col_map = {
            "돌파가":    "through_price",
            "이탈가":    "leave_price",
            "지지가":    "support_price",
            "저항가":    "resist_price",
            "추세상한가": "trend_high_price",
            "추세이탈가": "trend_low_price",
        }
        col06 = kk_field_col_map.get(g_kk_field)
        if not col06:
            context.bot.send_message(chat_id=user_id, text="변경할 항목이 선택되지 않았습니다.")
            return
        if not user_text.strip().lstrip('-').isdecimal():
            context.bot.send_message(chat_id=user_id,
                text=f"[{g_kk_name}({g_kk_code})] {g_kk_field}: 숫자만 입력하세요.")
            return
        new_val06 = int(user_text.strip())
        try:
            c06 = get_conn()
            with c06.cursor() as cur06:
                cur06.execute(
                    f'UPDATE public."interestItem_interest_item" '
                    f'SET last_chg_date = now(), {col06} = %s '
                    f"WHERE code = %s AND proc_yn = 'Y'",
                    (new_val06, g_kk_code)
                )
                updated06 = cur06.rowcount
            c06.commit()
            context.bot.send_message(
                chat_id=user_id,
                text=f"[{g_kk_name}({g_kk_code})] {g_kk_field} → {format(new_val06, ',d')}원 ({updated06}건 업데이트)"
            )
        except Exception as e:
            try: get_conn().rollback()
            except Exception: pass
            context.bot.send_message(chat_id=user_id,
                text=f"[{g_kk_name}] {g_kk_field} 업데이트 오류: {str(e)}")
        return

    # kis_trading_trail_vol_state.py 에서 전송한 전일저가 이탈 전량매도 대상 매도가 입력 처리
    if menuNum == '07':
        initMenuNum()
        global g_trail_sell_code, g_trail_sell_name, g_trail_sell_qty
        if not user_text.strip().isdecimal():
            context.bot.send_message(chat_id=user_id,
                text=f"[{g_signal_sell_name}] 매도가는 숫자(0=현재가)로 입력하세요.")
            return
        input_price = int(user_text.strip())
        input_price = round_to_valid_price(input_price, get_tick_size(input_price))
        ss_code = g_trail_sell_code
        ss_name = g_trail_sell_name
        ss_qty  = g_trail_sell_qty

        def process_trail_sell_07():
            try:
                ac_03 = account(arguments[1])
                sell_price_03 = input_price
                if sell_price_03 == 0:
                    ap = inquire_price(ac_03['access_token'], ac_03['app_key'], ac_03['app_secret'], ss_code)
                    sell_price_03 = int(ap['stck_prpr'])
                c_ord = order_cash(False, ac_03['access_token'], ac_03['app_key'], ac_03['app_secret'],
                                   str(ac_03['acct_no']), ss_code, "00", str(ss_qty), str(sell_price_03))
                if c_ord is not None and c_ord['ODNO'] != "":
                    time.sleep(0.5)
                    output1 = daily_order_complete(ac_03['access_token'], ac_03['app_key'], ac_03['app_secret'],
                                                   ac_03['acct_no'], ss_code, c_ord['ODNO'], '01')
                    tdf = pd.DataFrame(output1)
                    d = tdf[['odno', 'ord_qty', 'ord_unpr', 'avg_prvs', 'tot_ccld_qty', 'tot_ccld_amt', 'rmn_qty']]
                    for k, _ in enumerate(d.index):
                        d_price = d['avg_prvs'][k] if int(d['avg_prvs'][k]) > 0 else d['ord_unpr'][k]
                        d_qty  = d['ord_qty'][k]
                        d_ccld = d['tot_ccld_qty'][k]
                        d_amt  = d['tot_ccld_amt'][k]
                        d_rmn  = d['rmn_qty'][k]
                        d_no   = int(d['odno'][k])
                        context.bot.send_message(
                            chat_id=user_id,
                            text=f"[{ss_name}(<code>{ss_code}</code>)] "
                                 f"매도가:{format(int(d_price), ',d')}원 | 주문량:{format(int(d_qty), ',d')}주 | "
                                 f"체결량:{format(int(d_ccld), ',d')}주 | 체결금:{format(int(d_amt), ',d')}원 | "
                                 f"잔량:{format(int(d_rmn), ',d')}주 | 주문번호:<code>{d_no}</code>",
                            parse_mode='HTML'
                        )
                else:
                    context.bot.send_message(chat_id=user_id,
                        text=f"[{ss_name}({ss_code})] 전량매도 주문 실패")
            except Exception as e:
                context.bot.send_message(chat_id=user_id,
                    text=f"[{ss_name}({ss_code})] 전량매도 오류: {str(e)}")

        threading.Thread(target=process_trail_sell_07).start()
        return

    # 추적재개 — 버튼에서 종목 선택 후 이탈가, 목표가, 최종이탈가, 추적상태만 입력
    if menuNum == '41B':
        initMenuNum()
        ts_code = g_trail_state_code
        ts_name = g_trail_state_name
        tbl_41b = g_trail_state_table
        parts41B = user_text.strip().split(',')
        if (len(parts41B) < 4
                or not parts41B[0].strip().isdecimal()
                or not parts41B[1].strip().isdecimal()
                or not parts41B[2].strip().isdecimal()
                or parts41B[3].strip() not in ('L', '1', '2')):
            context.bot.send_message(chat_id=user_id,
                text=f"[{ts_name}] 이탈가(저가:0), 목표가(고가:0), 최종이탈가(저가:0), 추적상태(L,1,2) 형식이 올바르지 않습니다.")
            menuNum = '41B'
            return

        def process_nick_41b(nick, t_acct_no, t_access_token, t_app_key, t_app_secret):
            try:
                ap_41b = inquire_price(t_access_token, t_app_key, t_app_secret, ts_code)
                stck_lwpr_41b = int(ap_41b['stck_lwpr'])
                stck_hgpr_41b = int(ap_41b['stck_hgpr'])
            except Exception as e:
                context.bot.send_message(chat_id=user_id, text=f"[추적재개] 가격 조회 오류: {str(e)}")
                return
            stop_price_41b   = stck_lwpr_41b if int(parts41B[0].strip()) == 0 else int(parts41B[0].strip())
            stop_price_41b = round_to_valid_price(stop_price_41b, get_tick_size(stop_price_41b))
            target_price_41b = stck_hgpr_41b if int(parts41B[1].strip()) == 0 else int(parts41B[1].strip())
            target_price_41b = round_to_valid_price(target_price_41b, get_tick_size(target_price_41b))
            exit_price_41b   = stck_lwpr_41b if int(parts41B[2].strip()) == 0 else int(parts41B[2].strip())
            exit_price_41b = round_to_valid_price(exit_price_41b, get_tick_size(exit_price_41b))
            trail_tp_41b = parts41B[3].strip()
            hour_minute_41b = datetime.now().strftime('%H%M%S')
            try:
                c_bal = stock_balance(t_access_token, t_app_key, t_app_secret, t_acct_no, "")
                hold_price = 0
                hldg_qty = 0
                hold_amt = 0
                for i in range(len(c_bal)):
                    if c_bal['pdno'][i] == ts_code:
                        hold_price = float(c_bal['pchs_avg_pric'][i])
                        hldg_qty = int(c_bal['hldg_qty'][i])
                        hold_amt = int(c_bal['pchs_amt'][i])
                        break
            except Exception as e:
                context.bot.send_message(chat_id=user_id, text=f"-{nick}- [추적재개] 잔고 조회 오류: {str(e)}")
                return
            thread_conn = db.connect(conn_string)
            try:
                with thread_conn.cursor() as cur:
                    cur.execute(f"""
                        WITH target AS (
                            SELECT acct_no, code, trail_day, trail_dtm, trail_tp
                            FROM {tbl_41b}
                            WHERE acct_no = %s AND code = %s
                            AND trail_day = prev_business_day_char(CURRENT_DATE)
                            AND trail_tp IN ('C', 'U', 'P')
                            AND basic_qty > 0
                            ORDER BY trail_dtm DESC
                            LIMIT 1
                        )
                        UPDATE {tbl_41b} SET
                            trail_dtm = %s, trail_tp = %s, stop_price = %s, target_price = %s, exit_price = %s,
                            proc_min = %s, mod_dt = %s, basic_price = %s, basic_qty = %s, basic_amt = %s,
                            trail_plan = NULL, trail_price = NULL, trail_rate = NULL,
                            trail_qty = NULL, trail_amt = NULL, volumn = NULL
                        FROM target
                        WHERE {tbl_41b}.acct_no = target.acct_no
                          AND {tbl_41b}.code = target.code
                          AND {tbl_41b}.trail_day = target.trail_day
                          AND {tbl_41b}.trail_dtm = target.trail_dtm
                          AND {tbl_41b}.trail_tp = target.trail_tp
                        RETURNING 1
                    """, (
                        t_acct_no, ts_code,
                        hour_minute_41b, trail_tp_41b,
                        stop_price_41b, target_price_41b, exit_price_41b,
                        hour_minute_41b, datetime.now(),
                        int(hold_price), hldg_qty, hold_amt,
                    ))
                    was_updated = cur.fetchone() is not None
                thread_conn.commit()
                if was_updated:
                    context.bot.send_message(
                        chat_id=user_id,
                        text=f"-{nick}-[{ts_name}(<code>{ts_code}</code>)] 이탈가:{format(stop_price_41b, ',d')}원, 목표가:{format(target_price_41b, ',d')}원, 최종이탈가:{format(exit_price_41b, ',d')}원, 추적상태:{trail_tp_41b} 추적재개 처리",
                        parse_mode='HTML'
                    )
                else:
                    context.bot.send_message(chat_id=user_id,
                        text=f"-{nick}-[{ts_name}({ts_code})] 이탈가:{format(stop_price_41b, ',d')}원, 목표가:{format(target_price_41b, ',d')}원, 최종이탈가:{format(exit_price_41b, ',d')}원, 추적상태:{trail_tp_41b} 추적재개 미처리")
            except Exception as e:
                thread_conn.rollback()
                context.bot.send_message(chat_id=user_id, text=f"-{nick}- [추적재개] 오류: {str(e)}")
            finally:
                thread_conn.close()

        threads_41b = []
        rows_41b = g_trail_state_accounts if g_trail_state_accounts else []
        if not rows_41b:
            context.bot.send_message(chat_id=user_id, text=f"[{ts_name}({ts_code})] 추적재개 대상 계좌가 없습니다.")
            return
        for row in rows_41b:
            t_acct_no = row[0]
            nick = row[1]
            try:
                ac_row = account(nick)
                t_access_token = ac_row['access_token']
                t_app_key = ac_row['app_key']
                t_app_secret = ac_row['app_secret']
            except Exception as e:
                context.bot.send_message(chat_id=user_id, text=f"-{nick}- [추적재개] 계정 조회 오류: {str(e)}")
                continue
            t = threading.Thread(
                target=process_nick_41b,
                args=(nick, t_acct_no, t_access_token, t_app_key, t_app_secret)
            )
            threads_41b.append(t)
            t.start()
        for t in threads_41b:
            t.join()
        return

    if menuNum == '81B':
        initMenuNum()
        ts_code = g_trail_state_code
        ts_name = g_trail_state_name
        tbl_81b = g_trail_state_table
        parts81B = user_text.strip().split(',')
        if (len(parts81B) < 4
                or not parts81B[0].strip().isdecimal()
                or not parts81B[1].strip().isdecimal()
                or not parts81B[2].strip().isdecimal()
                or not is_positive_int(parts81B[3].strip())):
            context.bot.send_message(chat_id=user_id,
                text=f"[{ts_name}] 이탈가(현재가:0), 목표가(고가:0), 최종이탈가(저가:0), 매도비율(1~100) 형식이 올바르지 않습니다.")
            menuNum = '81B'
            return

        def process_nick_81b(nick, t_acct_no, t_access_token, t_app_key, t_app_secret):
            try:
                ap_81b = inquire_price(t_access_token, t_app_key, t_app_secret, ts_code)
                stck_lwpr_81b = int(ap_81b['stck_lwpr'])
                stck_hgpr_81b = int(ap_81b['stck_hgpr'])
            except Exception as e:
                context.bot.send_message(chat_id=user_id, text=f"[추적변경] 가격 조회 오류: {str(e)}")
                return
            stop_price_81b   = stck_lwpr_81b if int(parts81B[0].strip()) == 0 else int(parts81B[0].strip())
            stop_price_81b = round_to_valid_price(stop_price_81b, get_tick_size(stop_price_81b))
            target_price_81b = stck_hgpr_81b if int(parts81B[1].strip()) == 0 else int(parts81B[1].strip())
            target_price_81b = round_to_valid_price(target_price_81b, get_tick_size(target_price_81b))
            exit_price_81b   = stck_lwpr_81b if int(parts81B[2].strip()) == 0 else int(parts81B[2].strip())
            exit_price_81b = round_to_valid_price(exit_price_81b, get_tick_size(exit_price_81b))
            sell_rate_81b = int(parts81B[3].strip())
            hour_minute_81b = datetime.now().strftime('%H%M%S')
            try:
                c_bal = stock_balance(t_access_token, t_app_key, t_app_secret, t_acct_no, "")
                hold_price = 0
                hldg_qty = 0
                hold_amt = 0
                for i in range(len(c_bal)):
                    if c_bal['pdno'][i] == ts_code:
                        hold_price = float(c_bal['pchs_avg_pric'][i])
                        hldg_qty = int(c_bal['hldg_qty'][i])
                        hold_amt = int(c_bal['pchs_amt'][i])
                        break
            except Exception as e:
                context.bot.send_message(chat_id=user_id, text=f"-{nick}- [추적변경] 잔고 조회 오류: {str(e)}")
                return
            
            sell_qty_81b = int(hldg_qty * sell_rate_81b * 0.01)
            if sell_qty_81b <= 0:
                context.bot.send_message(chat_id=user_id,
                    text=f"[{ts_name}({ts_code})] 보유수량 부족으로 미처리 (보유:{hldg_qty}주, 매도비율:{sell_rate_81b}%)")
                return
            
            thread_conn = db.connect(conn_string)
            try:
                with thread_conn.cursor() as cur:
                    cur.execute(f"""
                        WITH target AS (
                            SELECT acct_no, code, trail_day, trail_dtm, trail_tp
                            FROM {tbl_81b}
                            WHERE acct_no = %s AND code = %s
                            AND trail_day = prev_business_day_char(CURRENT_DATE)
                            AND trail_tp IN ('1', '2', 'L')
                            AND basic_qty > 0
                            ORDER BY trail_dtm DESC
                            LIMIT 1
                        )
                        UPDATE {tbl_81b} SET
                            trail_dtm = %s, trail_tp = '1', stop_price = %s, target_price = %s, exit_price = %s,
                            proc_min = %s, mod_dt = %s, basic_price = %s, basic_qty = %s, basic_amt = %s,
                            trail_plan = %s, trail_price = NULL, trail_rate = NULL,
                            trail_qty = NULL, trail_amt = NULL, volumn = NULL
                        FROM target
                        WHERE {tbl_81b}.acct_no = target.acct_no
                          AND {tbl_81b}.code = target.code
                          AND {tbl_81b}.trail_day = target.trail_day
                          AND {tbl_81b}.trail_dtm = target.trail_dtm
                          AND {tbl_81b}.trail_tp = target.trail_tp
                        RETURNING 1
                    """, (
                        t_acct_no, ts_code,
                        hour_minute_81b, stop_price_81b, target_price_81b, exit_price_81b,
                        hour_minute_81b, datetime.now(), int(hold_price), hldg_qty, hold_amt,
                        parts81B[3].strip()
                    ))
                    was_updated = cur.fetchone() is not None
                thread_conn.commit()
                if was_updated:
                    context.bot.send_message(chat_id=user_id,
                        text=f"[{ts_name}(<code>{ts_code}</code>)] 보유가:{format(int(hold_price), ',d')}원, 보유량:{format(hldg_qty, ',d')}주, "
                            f"목표가:{format(target_price_81b, ',d')}원, 이탈가:{format(stop_price_81b, ',d')}원, "
                            f"최종이탈가:{format(exit_price_81b, ',d')}원, 매도비율:{sell_rate_81b}% 추적변경 처리",
                        parse_mode='HTML')
                else:
                    context.bot.send_message(chat_id=user_id,
                        text=f"[{ts_name}({ts_code})] 목표가:{format(target_price_81b, ',d')}원, 이탈가:{format(stop_price_81b, ',d')}원, "
                            f"최종이탈가:{format(exit_price_81b, ',d')}원, 매도비율:{sell_rate_81b}% 추적변경 미처리")
            except Exception as e:
                thread_conn.rollback()
                context.bot.send_message(chat_id=user_id, text=f"-{nick}- [추적변경] 오류: {str(e)}")
            finally:
                thread_conn.close()

        threads_81b = []
        rows_81b = g_trail_state_accounts if g_trail_state_accounts else []
        if not rows_81b:
            context.bot.send_message(chat_id=user_id, text=f"[{ts_name}({ts_code})] 추적변경 대상 계좌가 없습니다.")
            return
        for row in rows_81b:
            t_acct_no = row[0]
            nick = row[1]
            try:
                ac_row = account(nick)
                t_access_token = ac_row['access_token']
                t_app_key = ac_row['app_key']
                t_app_secret = ac_row['app_secret']
            except Exception as e:
                context.bot.send_message(chat_id=user_id, text=f"-{nick}- [추적변경] 계정 조회 오류: {str(e)}")
                continue
            t = threading.Thread(
                target=process_nick_81b,
                args=(nick, t_acct_no, t_access_token, t_app_key, t_app_secret)
            )
            threads_81b.append(t)
            t.start()
        for t in threads_81b:
            t.join()
        return

    if menuNum == 'FB':
        initMenuNum()
        fb_code = g_fibo_code
        fb_name = g_fibo_name
        parts_fb = user_text.strip().split(',')
        if (len(parts_fb) < 3
                or not parts_fb[0].strip().isdecimal()
                or not parts_fb[1].strip().isdecimal()
                or not is_positive_int(parts_fb[2].strip())):
            context.bot.send_message(chat_id=user_id,
                text=f"[{fb_name}] 고가(자동:0), 저가(자동:0), 매도비율(1~100) 형식이 올바르지 않습니다.")
            menuNum = 'FB'
            return
        try:
            ac_fb = account(arguments[1])
            ap_fb = inquire_price(ac_fb['access_token'], ac_fb['app_key'], ac_fb['app_secret'], fb_code)
            cur_price = int(ap_fb['stck_prpr'])

            # 고가/저가 0이면 최근 1개월 일봉 고가/저가 자동 조회
            input_high = int(parts_fb[0].strip())
            input_low  = int(parts_fb[1].strip())
            sell_rate  = int(parts_fb[2].strip())

            if input_high == 0 or input_low == 0:
                auto_high, auto_low = get_period_high_low(
                    ac_fb['access_token'], ac_fb['app_key'], ac_fb['app_secret'], fb_code, period="D", count=30
                )
                if input_high == 0:
                    input_high = auto_high if auto_high else cur_price
                if input_low == 0:
                    input_low = auto_low if auto_low else cur_price

            if input_high <= input_low:
                context.bot.send_message(chat_id=user_id,
                    text=f"[{fb_name}] 고가({format(input_high, ',d')})가 저가({format(input_low, ',d')}) 이하입니다.")
                return

            input_high = round_to_valid_price(input_high, get_tick_size(input_high))
            input_low = round_to_valid_price(input_low, get_tick_size(input_low))
            diff = input_high - input_low

            # 피보나치 되돌림 수준 계산 (고가 → 저가 방향)
            fb_levels = [
                (0.0,   input_high),
                (23.6,  round_to_valid_price(int(round(input_high - diff * 0.236)), get_tick_size(int(round(input_high - diff * 0.236))))),
                (38.2,  round_to_valid_price(int(round(input_high - diff * 0.382)), get_tick_size(int(round(input_high - diff * 0.382))))),
                (50.0,  round_to_valid_price(int(round(input_high - diff * 0.500)), get_tick_size(int(round(input_high - diff * 0.500))))),
                (61.8,  round_to_valid_price(int(round(input_high - diff * 0.618)), get_tick_size(int(round(input_high - diff * 0.618))))),
                (76.4,  round_to_valid_price(int(round(input_high - diff * 0.764)), get_tick_size(int(round(input_high - diff * 0.764))))),
                (100.0, input_low),
            ]

            # 보유수량 조회 (매도수량 계산용)
            hldg_qty = 0
            try:
                c_bal = stock_balance(ac_fb['access_token'], ac_fb['app_key'], ac_fb['app_secret'], ac_fb['acct_no'], "")
                for i in range(len(c_bal)):
                    if c_bal['pdno'][i] == fb_code:
                        hldg_qty = int(c_bal['hldg_qty'][i])
                        break
            except Exception:
                pass

            sell_qty_per_level = int(hldg_qty * sell_rate / 100) if hldg_qty > 0 else 0

            closest_idx = min(range(len(fb_levels)), key=lambda i: abs(fb_levels[i][1] - cur_price))
            fb_buttons = []
            for idx, (ratio, price) in enumerate(fb_levels):
                marker = " ◀" if idx == closest_idx else ""
                btn_text = f"{ratio:.1f}%  {format(price, ',d')}원{marker}"
                cb_data = f"fibo_price:{fb_code}:{price}:{sell_qty_per_level}"
                fb_buttons.append(InlineKeyboardButton(btn_text, callback_data=cb_data))

            info_text = (
                f"[{fb_name}(<code>{fb_code}</code>)] 피보나치 매도가\n"
                f"현재가: {format(cur_price, ',d')}원 | 고가: {format(input_high, ',d')}원 | 저가: {format(input_low, ',d')}원\n"
                f"보유수량: {format(hldg_qty, ',d')}주 | 매도비율: {sell_rate}% → 매도수량: {format(sell_qty_per_level, ',d')}주"
            )
            context.bot.send_message(
                chat_id=user_id,
                text=info_text,
                parse_mode='HTML',
                reply_markup=InlineKeyboardMarkup(build_menu(fb_buttons, 1))
            )
        except Exception as e:
            context.bot.send_message(chat_id=user_id, text=f"[피보나치매도] 오류: {str(e)}")
        return

    # kis_trading_set.py 에서 전송한 종목 교체 고려 대상 이탈가(stop_price), 목표가(target_price), 최종이탈가(exit_price), 매도비율(trail_plan) 입력 처리
    if menuNum == 'tp':
        val_text = user_text.split(',', 3)
        if val_text[3] == '0':
            initMenuNum()
            g_tp_pending.pop(user_id, None)
            context.bot.send_message(chat_id=user_id, text="취소하였습니다.")
            return
        if len(val_text) < 4 or not val_text[0].isdecimal() or not val_text[1].isdecimal() or not val_text[2].isdecimal() or not val_text[3].isdigit() or not (1 <= int(val_text[3]) <= 100):
            context.bot.send_message(
                chat_id=user_id,
                text="이탈가(현재가:0), 목표가(보유단가5% 또는 현재가5%:0), 최종이탈가(저가:0), 매도비율(취소:0) 미존재 또는 부적합"
            )
            return
        initMenuNum()
        item = g_tp_pending.pop(user_id, None)
        if not item:
            context.bot.send_message(chat_id=user_id, text="선택된 종목이 없습니다. 버튼을 다시 선택하세요.")
            return
        trail_plan = str(int(val_text[3]))
        try:
            ac_tp = account(arguments[1])
            ap = inquire_price(ac_tp['access_token'], ac_tp['app_key'], ac_tp['app_secret'], item['code'])
            stop_price = int(ap['stck_prpr']) if val_text[0].strip() == '0' else int(val_text[0].strip())
            stop_price = round_to_valid_price(stop_price, get_tick_size(stop_price))
            target_price = int(int(ap['stck_prpr']) + int(ap['stck_prpr']) * 0.05) if val_text[1].strip() == '0' else int(val_text[1].strip())
            target_price = round_to_valid_price(target_price, get_tick_size(target_price))
            exit_price = int(ap['stck_lwpr']) if val_text[2].strip() == '0' else int(val_text[2].strip())
            exit_price = round_to_valid_price(exit_price, get_tick_size(exit_price))
            if target_price <= stop_price:
                context.bot.send_message(chat_id=user_id, text="목표가(" + format(target_price, ',d') + ")가 이탈가(" + format(stop_price, ',d') + ") 이하입니다.")
            elif target_price <= exit_price:
                context.bot.send_message(chat_id=user_id, text="목표가(" + format(target_price, ',d') + ")가 최종이탈가(" + format(exit_price, ',d') + ") 이하입니다.")
            elif stop_price < exit_price:
                context.bot.send_message(chat_id=user_id, text="이탈가(" + format(stop_price, ',d') + ")가 최종이탈가(" + format(exit_price, ',d') + ") 미만입니다.")
            else:    
                c_tp = get_conn()
                with c_tp.cursor() as cur_tp:
                    cur_tp.execute("""
                        UPDATE trading_trail
                        SET stop_price = %s, target_price = %s, exit_price = %s, trail_plan = %s, trail_tp = '1', mod_dt = now()
                        WHERE acct_no = %s AND code = %s
                        AND trail_day = %s AND trail_dtm = %s AND trail_tp = %s
                    """, (stop_price, target_price, exit_price, trail_plan, item['acct_no'], item['code'],
                        item['trail_day'], item['trail_dtm'], item['trail_tp']))
                    updated = cur_tp.rowcount
                c_tp.commit()
                context.bot.send_message(
                    chat_id=user_id,
                    text=f"[{item['name']}(<code>{item['code']}</code>)] 이탈가:{format(stop_price, ',d')}원, 목표가:{format(target_price, ',d')}원, 최종이탈가:{format(exit_price, ',d')}원, 매도비율:{trail_plan}% 저장({updated}건)",
                    parse_mode='HTML'
                )
        except Exception as e_tp:
            try:
                get_conn().rollback()
            except Exception:
                pass
            context.bot.send_message(chat_id=user_id, text=f"이탈가, 목표가, 최종이탈가, 매도비율 업데이트 오류: {str(e_tp)}")
        return

    if menuNum == '51N':
        initMenuNum()
        c51n_code    = g_corr_code
        c51n_company = g_corr_company
        c51n_dvsn    = g_corr_dvsn
        if not c51n_code:
            context.bot.send_message(chat_id=user_id, text="선택된 종목이 없습니다. 다시 시도하세요.")
            return
        if not user_text.strip().isdecimal():
            context.bot.send_message(
                chat_id=user_id,
                text=f"[{c51n_company}({c51n_code})] 정정가는 숫자(현재가:0)로 입력하세요."
            )
            menuNum = '51N'
            return
        try:
            ac_51n = account(arguments[1])
            ap_51n = inquire_price(ac_51n['access_token'], ac_51n['app_key'], ac_51n['app_secret'], c51n_code)
            c51n_cur_price = int(ap_51n['stck_prpr'])
        except Exception as e:
            context.bot.send_message(chat_id=user_id, text=f"[{c51n_company}] 현재가 조회 오류: {str(e)}")
            return
        c51n_market = is_market_input(user_text)   # 동시호가 시간대 0 입력시 시장가 정정(정정가 0 → ORD_DVSN 01)
        if c51n_market:
            c51n_revise_price = 0
        else:
            c51n_revise_price = c51n_cur_price if user_text.strip() == '0' else int(user_text.strip())
            c51n_revise_price = round_to_valid_price(c51n_revise_price, get_tick_size(c51n_revise_price))
        c51n_price_label = "시장가" if c51n_market else format(c51n_revise_price, ',') + "원"
        target_nicks_51n = g_selected_accounts[:] if g_selected_accounts else [None]

        def process_nick_51n(nick, t_acct_no, t_access_token, t_app_key, t_app_secret):
            t_nick_label = nick if nick else arguments[1]
            dvsn_label = "매도" if c51n_dvsn == "01" else "매수"
            try:
                output_51n = daily_order_complete(
                    t_access_token, t_app_key, t_app_secret, t_acct_no, c51n_code, "", c51n_dvsn
                )
                if not output_51n:
                    context.bot.send_message(chat_id=user_id,
                        text=f"-{t_nick_label}-[{c51n_company}] {dvsn_label} 미체결 주문 없음")
                    return
                tdf_51n = pd.DataFrame(output_51n)
                tdf_51n = tdf_51n[tdf_51n['rmn_qty'].astype(int) > 0]
                if tdf_51n.empty:
                    context.bot.send_message(chat_id=user_id,
                        text=f"-{t_nick_label}-[{c51n_company}] {dvsn_label} 미체결 주문 없음")
                    return
                for _, row in tdf_51n.iterrows():
                    order_no   = row['odno']
                    remain_qty = int(row['rmn_qty'])
                    ord_price  = int(row['ord_unpr'])
                    try:
                        c_51n = order_cancel_revice(
                            t_access_token, t_app_key, t_app_secret, t_acct_no,
                            "01", order_no, remain_qty, c51n_revise_price
                        )
                        if c_51n is not None and c_51n['ODNO'] != "":
                            context.bot.send_message(
                                chat_id=user_id,
                                text=(f"-{t_nick_label}-[{c51n_company}(<code>{c51n_code}</code>)] "
                                      f"{dvsn_label} 주문정정 완료 "
                                      f"{format(ord_price, ',')}→{c51n_price_label} "
                                      f"주문번호:<code>{str(int(c_51n['ODNO']))}</code>"),
                                parse_mode='HTML'
                            )
                            try:
                                tbl_51n = trail_table_name()
                                with get_conn().cursor() as cur_51n:
                                    cur_51n.execute(f"""
                                        UPDATE {tbl_51n} SET trail_tp = %s, mod_dt = %s
                                        WHERE acct_no = %s AND code = %s
                                        AND trail_day = %s AND order_no = %s
                                    """, ("U", datetime.now(), t_acct_no, c51n_code,
                                          datetime.now().strftime("%Y%m%d"), str(int(order_no))))
                                    get_conn().commit()
                            except Exception:
                                pass
                        else:
                            context.bot.send_message(chat_id=user_id,
                                text=f"-{t_nick_label}-[{c51n_company}] {dvsn_label} 주문정정 실패")
                    except Exception as e:
                        context.bot.send_message(chat_id=user_id,
                            text=f"-{t_nick_label}-[{c51n_company}] {dvsn_label} 주문정정 오류: {str(e)}")
            except Exception as e:
                context.bot.send_message(chat_id=user_id,
                    text=f"-{t_nick_label}-[{c51n_company}] 주문체결 조회 오류: {str(e)}")

        threads_51n = []
        for nick in target_nicks_51n:
            if nick is not None:
                try:
                    ac_51n2 = account(nick)
                except Exception as e:
                    context.bot.send_message(chat_id=user_id, text=f"-{nick}- 계좌조회 오류: {str(e)}")
                    continue
                t_acct_no_51n = ac_51n2['acct_no']
                t_token_51n   = ac_51n2['access_token']
                t_key_51n     = ac_51n2['app_key']
                t_sec_51n     = ac_51n2['app_secret']
            else:
                t_acct_no_51n = ac_51n['acct_no']
                t_token_51n   = ac_51n['access_token']
                t_key_51n     = ac_51n['app_key']
                t_sec_51n     = ac_51n['app_secret']
            t = threading.Thread(target=process_nick_51n,
                                 args=(nick, t_acct_no_51n, t_token_51n, t_key_51n, t_sec_51n))
            threads_51n.append(t)
            t.start()
            time.sleep(0.5)
        for t in threads_51n:
            t.join()
        return

    if menuNum == 'HCHG':
        # 입력: 매도단가(현재가:0), 매도비율(전체:100), 매수종목명/코드(미매수:0), 매수단가(현재가:0)
        # 보유종목은 계좌선택 이전 단계에서 이미 선택됨 → 선택계좌 각각에 동일 조건으로 적용
        hc_sell_code = g_hchg_code
        hc_sell_name = g_hchg_name
        if not hc_sell_code:
            initMenuNum()
            context.bot.send_message(chat_id=user_id, text="선택된 보유종목이 없습니다. 다시 시도하세요.")
            return

        parts_hc = [p.strip() for p in user_text.strip().split(',')]
        if (len(parts_hc) < 4
                or not parts_hc[0].isdecimal()
                or not parts_hc[1].isdecimal()
                or not (1 <= int(parts_hc[1]) <= 100)
                or not parts_hc[3].isdecimal()):
            context.bot.send_message(
                chat_id=user_id,
                text="[보유종목 교체] 매도단가(현재가:0), 매도비율(1~100), 매수종목명/코드(미매수:0), 매수단가(현재가:0) 형식이 올바르지 않습니다."
            )
            return  # menuNum 유지 → 재입력 가능

        sell_unpr_in   = int(parts_hc[0])
        sell_ratio     = int(parts_hc[1])
        buy_target_raw = parts_hc[2]
        buy_unpr_in    = int(parts_hc[3])
        # 동시호가 시간대 단가 0 입력시 시장가 주문
        hc_sell_market = is_market_input(parts_hc[0])
        hc_buy_market  = is_market_input(parts_hc[3])

        # 대체매수 종목 해석 ("0" 또는 공백 → 매수 생략, 매도만 수행)
        hc_buy_code = ""
        hc_buy_name = ""
        if buy_target_raw not in ("0", ""):
            if buy_target_raw.isdecimal() and len(buy_target_raw) >= 6 and len(stock_code[stock_code.code == buy_target_raw[:6]].values) > 0:
                hc_buy_code = stock_code[stock_code.code == buy_target_raw[:6]].code.values[0].strip()
                hc_buy_name = stock_code[stock_code.code == buy_target_raw[:6]].company.values[0].strip()
            elif len(stock_code[stock_code.company == buy_target_raw].values) > 0:
                hc_buy_code = stock_code[stock_code.company == buy_target_raw].code.values[0].strip()
                hc_buy_name = stock_code[stock_code.company == buy_target_raw].company.values[0].strip()
            else:
                context.bot.send_message(chat_id=user_id, text=f"[보유종목 교체] 매수종목 '{buy_target_raw}' : 미존재 종목")
                return  # menuNum 유지 → 재입력 가능

        initMenuNum()

        target_nicks_hc = g_selected_accounts[:] if g_selected_accounts else [None]

        def process_nick_hchg(nick, t_acct_no, t_access_token, t_app_key, t_app_secret):
            t_nick_label = nick if nick else arguments[1]
            t_acct_no = str(t_acct_no)
            s_nm = html.escape(str(hc_sell_name))
            b_nm = html.escape(str(hc_buy_name)) if hc_buy_code else ''
            # 결과는 계좌별로 모아서 마지막에 1회 전송 (텔레그램 flood control 방지)
            lines = []
            try:
                # 매도 주문 전 기존 미체결 매도주문이 있으면 먼저 전량 취소
                cancel_ret = order_cancel_proc(t_access_token, t_app_key, t_app_secret, t_acct_no, hc_sell_code, '01')
                if cancel_ret != 'success':
                    lines.append(f"[{s_nm}] 기존 매도주문 취소 실패 → 중단")
                    return
                time.sleep(0.5)  # 취소분이 주문가능수량에 반영되도록 대기

                # 매도가능수량 확인
                e_hc = stock_balance(t_access_token, t_app_key, t_app_secret, t_acct_no, "")
                sell_psbl_qty = 0
                for j, _ in enumerate(e_hc.index):
                    if e_hc['pdno'][j] == hc_sell_code:
                        sell_psbl_qty = int(e_hc['ord_psbl_qty'][j])
                        break
                if sell_psbl_qty <= 0:
                    lines.append(f"[{s_nm}] 매도가능수량 없음")
                    return

                # 매도단가(0 → 현재가), 매도비율 기준 매도수량 산정 후 매도 주문 (지정가)
                ap_s = inquire_price(t_access_token, t_app_key, t_app_secret, hc_sell_code)
                sell_cur_price = int(ap_s['stck_prpr'])
                sell_price = sell_cur_price if sell_unpr_in <= 0 else sell_unpr_in
                sell_price = round_to_valid_price(sell_price, get_tick_size(sell_price))

                sell_qty = sell_psbl_qty if sell_ratio >= 100 else max(1, int(sell_psbl_qty * sell_ratio / 100))
                sell_qty = min(sell_qty, sell_psbl_qty)

                sell_ord_dvsn, sell_ord_unpr = resolve_ord_dvsn_price(hc_sell_market, sell_price)
                c_s = order_cash(False, t_access_token, t_app_key, t_app_secret, t_acct_no,
                                 hc_sell_code, sell_ord_dvsn, str(sell_qty), sell_ord_unpr)
                if c_s is None or c_s['ODNO'] == "":
                    lines.append(f"[{s_nm}] 매도주문 실패")
                    return
                sell_ord_no = str(int(c_s['ODNO']))
                sell_amt = sell_price * sell_qty   # 시장가시 현재가 기준 예상금액
                lines.append((f"[{s_nm}(<code>{hc_sell_code}</code>)] 매도주문 완료 | "
                          f"매도가:{'시장가(현재가 ' + format(sell_price, ',d') + '원)' if hc_sell_market else format(sell_price, ',d') + '원'} | 비율:{sell_ratio}% | 수량:{format(sell_qty, ',d')}주 | "
                          f"매도금액:{format(sell_amt, ',d')}원 | 주문번호:<code>{sell_ord_no}</code>"))

                time.sleep(0.5)
                order_info = fetch_order_complete_info(t_access_token, t_app_key, t_app_secret,
                                                        t_acct_no, hc_sell_code, c_s['ODNO'])
                if order_info is not None:
                    updated, new_tp = update_trading_trail_after_sell(
                        t_acct_no, hc_sell_code, sell_qty, sell_psbl_qty, order_info
                    )
                    if updated > 0:
                        tp_label = "전량매도" if new_tp == '4' else "부분매도"
                        lines.append(f"[{s_nm}] 매매추적정보 {tp_label} 갱신 {updated}건")

                # 매수종목 미지정(0) → 매수 생략
                if not hc_buy_code:
                    lines.append(f" 매수종목 미지정(미매수:0) → 대체매수 생략")
                    return

                # 매수단가 (0 → 현재가), 매도금액 기준 매수량 산정
                time.sleep(0.5)
                ap_b = inquire_price(t_access_token, t_app_key, t_app_secret, hc_buy_code)
                buy_cur_price = int(ap_b['stck_prpr'])
                buy_price = buy_cur_price if buy_unpr_in <= 0 else buy_unpr_in
                buy_price = round_to_valid_price(buy_price, get_tick_size(buy_price))
                if buy_price <= 0:
                    lines.append(f"[{b_nm}] 매수단가 산정 불가")
                    return
                buy_qty = int(sell_amt // buy_price)
                if buy_qty <= 0:
                    lines.append(f"[{b_nm}] 매도금액({format(sell_amt, ',d')}원) 기준 매수량 0주 → 매수 미처리")
                    return
                buy_ord_dvsn, buy_ord_unpr = resolve_ord_dvsn_price(hc_buy_market, buy_price)
                c_b = order_cash(True, t_access_token, t_app_key, t_app_secret, t_acct_no,
                                 hc_buy_code, buy_ord_dvsn, str(buy_qty), buy_ord_unpr)
                if c_b is not None and c_b['ODNO'] != "":
                    lines.append((f"[{b_nm}(<code>{hc_buy_code}</code>)] 대체 매수주문 완료 | "
                              f"매수가:{'시장가(현재가 ' + format(buy_price, ',d') + '원)' if hc_buy_market else format(buy_price, ',d') + '원'} | 수량:{format(buy_qty, ',d')}주 | "
                              f"매수금액:{format(buy_price * buy_qty, ',d')}원 | 주문번호:<code>{str(int(c_b['ODNO']))}</code>"))
                else:
                    lines.append(f"[{b_nm}] 대체 매수주문 실패")
            except Exception as e:
                lines.append(f"오류: {html.escape(str(e))}")
            finally:
                header = f"-{t_nick_label}- [보유종목 교체] {s_nm}" + (f" → {b_nm}" if b_nm else "")
                safe_send(context.bot, user_id, "\n".join([header] + lines), parse_mode='HTML')

        safe_send(context.bot, user_id, f"[{hc_sell_name}] 보유종목 교체 처리 중...")
        threads_hc = []
        for nick in target_nicks_hc:
            if nick is not None:
                try:
                    ac_hc = account(nick)
                except Exception as e:
                    safe_send(context.bot, user_id, f"-{nick}- 계좌조회 오류: {str(e)}")
                    continue
                t_acct_hc = ac_hc['acct_no']; t_tok_hc = ac_hc['access_token']
                t_key_hc  = ac_hc['app_key'];  t_sec_hc = ac_hc['app_secret']
            else:
                try:
                    ac_hc_def = account(arguments[1])
                except Exception as e:
                    safe_send(context.bot, user_id, f"계좌조회 오류: {str(e)}")
                    continue
                t_acct_hc = ac_hc_def['acct_no']; t_tok_hc = ac_hc_def['access_token']
                t_key_hc  = ac_hc_def['app_key'];  t_sec_hc = ac_hc_def['app_secret']
            t = threading.Thread(target=process_nick_hchg, args=(nick, t_acct_hc, t_tok_hc, t_key_hc, t_sec_hc))
            threads_hc.append(t)
            t.start()
            time.sleep(0.5)
        for t in threads_hc:
            t.join()
        return

    if menuNum == 'RBCL':
        # 입력: 매도단가(0:평단가), 매도금액(0:물타기금액)
        rb_code, rb_name = g_rbcl.get("code"), g_rbcl.get("name")
        if not rb_code:
            initMenuNum()
            context.bot.send_message(chat_id=user_id, text="[물타기 정리] 선택된 종목이 없습니다. 다시 시도하세요.")
            return
        rb_parts = [p.strip().replace(",", "") for p in user_text.replace("，", ",").split(",")]
        if len(rb_parts) != 2 or not all(p.isdecimal() for p in rb_parts):
            context.bot.send_message(chat_id=user_id, text="[물타기 정리] 매도단가, 매도금액을 숫자 2개로 입력하세요.")
            return  # menuNum 유지 → 재입력 가능
        rb_in_price, rb_in_amt = int(rb_parts[0]), int(rb_parts[1])
        initMenuNum()

        def process_nick_rbcl(nick, t_acct_no, t_access_token, t_app_key, t_app_secret):
            t_label = nick if nick else arguments[1]
            tag = f"-{t_label}- [{html.escape(rb_name)}(<code>{rb_code}</code>)]"
            try:
                # 1) 해당 종목 기존 미체결 매도주문 취소 → 실패 시 중복 매도 방지를 위해 제외
                cncl_res = order_cancel_proc(t_access_token, t_app_key, t_app_secret, str(t_acct_no), rb_code, '01')
                if cncl_res != 'success':
                    cncl_msg = " / ".join(cncl_res) if isinstance(cncl_res, list) else str(cncl_res)
                    safe_send(context.bot, user_id,
                              f"{tag} 기존 매도주문 취소 실패 → 물타기 정리 제외 ({html.escape(cncl_msg)})", parse_mode='HTML')
                    return
                time.sleep(0.5)  # 취소분이 주문가능수량에 반영되도록 대기

                # 2) 취소 반영된 잔고로 주문 계획 산정
                bal = stock_balance(t_access_token, t_app_key, t_app_secret, str(t_acct_no), "")
                p = rbcl_plan(t_acct_no, rb_code, rb_name, bal, rb_in_price, rb_in_amt)
                if not p["ok"]:
                    safe_send(context.bot, user_id, f"{tag} 물타기 정리 제외: {html.escape(p['reason'])}", parse_mode='HTML')
                    return
                limit_note = (f" (요청 {format(p['want'], ',d')}주 → 주문가능수량 제한)" if p['qty'] < p['want'] else "")
                c_rb = order_cash(False, t_access_token, t_app_key, t_app_secret, str(t_acct_no),
                                  rb_code, "00", str(p['qty']), str(p['price']))
                if c_rb is not None and c_rb['ODNO'] != "":
                    safe_send(context.bot, user_id,
                              f"{tag} 물타기 정리 매도주문 완료 | {format(p['price'], ',d')}원"
                              f"(평단 {format(round(p['avg']), ',d')}원) | {format(p['qty'], ',d')}/{format(p['hldg'], ',d')}주"
                              f"{limit_note} | {format(p['price'] * p['qty'], ',d')}원 | <code>{str(int(c_rb['ODNO']))}</code>",
                              parse_mode='HTML')
                else:
                    safe_send(context.bot, user_id, f"{tag} 물타기 정리 매도주문 실패", parse_mode='HTML')
            except Exception as e:
                safe_send(context.bot, user_id, f"{tag} 물타기 정리 오류: {html.escape(str(e))}", parse_mode='HTML')

        safe_send(context.bot, user_id,
                  f"[물타기 정리] {rb_name} 매도단가 {'평단가' if rb_in_price == 0 else format(rb_in_price, ',d') + '원'}, "
                  f"매도금액 {'물타기금액' if rb_in_amt == 0 else format(rb_in_amt, ',d') + '원'} 처리 중...")
        rb_threads = []
        for nick in (g_selected_accounts[:] if g_selected_accounts else [None]):
            try:
                ac_rbx = account(nick) if nick else account(arguments[1])
            except Exception as e:
                safe_send(context.bot, user_id, f"-{nick or arguments[1]}- 계좌조회 오류: {str(e)}")
                continue
            t = threading.Thread(target=process_nick_rbcl,
                                 args=(nick, ac_rbx['acct_no'], ac_rbx['access_token'], ac_rbx['app_key'], ac_rbx['app_secret']))
            rb_threads.append(t)
            t.start()
            time.sleep(0.5)
        for t in rb_threads:
            t.join()
        return

    if menuNum == 'SPS':
        # 입력: 전체 매도비율(1~100), 분할 횟수(2~20)
        if not g_sps_sel:
            initMenuNum()
            context.bot.send_message(chat_id=user_id, text="[분할매도] 선택된 종목이 없습니다. 다시 시도하세요.")
            return
        parts_ss = [x.strip() for x in user_text.split(',')]
        if not (len(parts_ss) >= 2 and parts_ss[0].isdecimal() and parts_ss[1].isdecimal()
                and 1 <= int(parts_ss[0]) <= 100 and 2 <= int(parts_ss[1]) <= 20):
            context.bot.send_message(chat_id=user_id, text="[분할매도] 전체 매도비율(1~100), 분할 횟수(2~20) 형식으로 입력하세요. 예) 100,3")
            return  # menuNum 유지 → 재입력 가능
        ss_ratio, ss_cnt = int(parts_ss[0]), int(parts_ss[1])
        initMenuNum()
        g_split_code = "SPS"
        g_split_company = "분할매도"
        g_split_total = ss_ratio
        g_split_count = ss_cnt
        g_sps_items.clear()
        g_sps_items.update(g_sps_sel)
        g_split_base_qty.clear()
        ss_items = dict(g_sps_items)
        ss_nicks = g_selected_accounts[:] if g_selected_accounts else [None]
        ss_lines = {}

        def prepare_nick_sps(nick):
            label = nick if nick else arguments[1]
            lines = []
            try:
                ac_x = account(nick) if nick else account(arguments[1])
                tok, key, sec, acct = ac_x['access_token'], ac_x['app_key'], ac_x['app_secret'], str(ac_x['acct_no'])
                # 대상종목별 기존 미체결 매도주문 취소 후 매도가능수량 산정
                failed = set()
                for it_code in ss_items:
                    if order_cancel_proc(tok, key, sec, acct, it_code, '01') != 'success':
                        failed.add(it_code)
                    time.sleep(0.3)
                time.sleep(0.5)
                e_x = stock_balance(tok, key, sec, acct, "")
                psbl_map = {e_x['pdno'][j]: int(e_x['ord_psbl_qty'][j]) for j, _ in enumerate(e_x.index)}
                for it_code, it_name in ss_items.items():
                    if it_code in failed:
                        g_split_base_qty[f"{label}|{it_code}"] = 0
                        lines.append(f"  {label} {it_name}: 기존 미체결 매도주문 취소 실패 → 제외")
                        continue
                    held = psbl_map.get(it_code, 0)
                    total_sell = int(held * ss_ratio / 100)
                    g_split_base_qty[f"{label}|{it_code}"] = total_sell
                    lines.append(f"  {label} {it_name}: 보유 {format(held, ',d')}주 → 총 {format(total_sell, ',d')}주 (회당 {format(total_sell // ss_cnt, ',d')}주)")
            except Exception as e:
                lines.append(f"  {label}: 보유수량 조회 오류 {str(e)}")
            ss_lines[label] = lines

        context.bot.send_message(chat_id=user_id, text=f"[분할매도] 종목 {len(ss_items)}건 / 계좌 {len(ss_nicks)}개 미체결 취소·보유수량 확인 중...")
        ss_threads = []
        for nick in ss_nicks:
            t = threading.Thread(target=prepare_nick_sps, args=(nick,))
            ss_threads.append(t)
            t.start()
            time.sleep(0.3)
        for t in ss_threads:
            t.join()

        body = "\n".join(l for nick in ss_nicks for l in ss_lines.get(nick if nick else arguments[1], []))
        if len(body) > 3000:
            body = f"(계좌 {len(ss_nicks)}개 × 종목 {len(ss_items)}개 — 세부 수량은 차수별 주문 결과로 안내됩니다)"
        ss_btns = [InlineKeyboardButton(f"{i}차 매도", callback_data=f"split_sell:SPS:{i}") for i in range(1, ss_cnt + 1)]
        ss_rows = build_menu(ss_btns, 2)
        ss_rows.append([InlineKeyboardButton("뒤로가기", callback_data="split_back:SPS")])
        context.bot.send_message(
            chat_id=user_id,
            text=(f"[선택계좌: {', '.join(g_selected_accounts) if g_selected_accounts else '현재계좌'}]\n"
                  f"[분할매도] 종목 {len(ss_items)}건 / 전체 {ss_ratio}% / {ss_cnt}회 분할\n{body}\n매도할 차수를 선택하세요:"),
            reply_markup=InlineKeyboardMarkup(ss_rows)
        )
        return

    if menuNum == 'BCLN':
        # 입력: 매도비율(1~100)
        bc_items = dict(g_bcln_sel)
        if not bc_items:
            initMenuNum()
            context.bot.send_message(chat_id=user_id, text="[현재가 정리] 선택된 종목이 없습니다. 다시 시도하세요.")
            return
        bc_txt = user_text.strip()
        if not bc_txt.isdecimal() or not (1 <= int(bc_txt) <= 100):
            context.bot.send_message(chat_id=user_id, text="[현재가 정리] 매도비율은 1~100 숫자로 입력하세요.")
            return  # menuNum 유지 → 재입력 가능
        bc_ratio = int(bc_txt)
        bc_market = is_auction_hours()   # 동시호가 시간대에는 현재가 대신 시장가 주문
        initMenuNum()

        def process_nick_bcln(nick, t_acct_no, t_access_token, t_app_key, t_app_secret):
            t_label = nick if nick else arguments[1]
            t_acct = str(t_acct_no)
            # 결과는 계좌별로 모아서 마지막에 1회 전송 (텔레그램 flood control 방지)
            lines = []
            ok_cnt = fail_cnt = skip_cnt = 0
            try:
                # 1) 선택 종목별 기존 미체결 매도주문 취소
                cancel_failed = set()
                for bc_code, bc_name in bc_items.items():
                    try:
                        if order_cancel_proc(t_access_token, t_app_key, t_app_secret, t_acct, bc_code, '01') != 'success':
                            cancel_failed.add(bc_code)
                            lines.append(f"[{html.escape(bc_name)}] 기존 매도주문 취소 실패 → 제외")
                    except Exception as e:
                        cancel_failed.add(bc_code)
                        lines.append(f"[{html.escape(bc_name)}] 기존 매도주문 취소 오류: {html.escape(str(e))} → 제외")
                    time.sleep(0.3)
                time.sleep(0.5)  # 취소분이 주문가능수량에 반영되도록 대기
                skip_cnt += len(cancel_failed)

                # 2) 취소 반영된 잔고 조회
                try:
                    e_bc = stock_balance(t_access_token, t_app_key, t_app_secret, t_acct, "")
                except Exception as e:
                    lines.append(f"잔고 조회 오류: {html.escape(str(e))}")
                    return
                psbl_map = {e_bc['pdno'][j]: int(e_bc['ord_psbl_qty'][j]) for j, _ in enumerate(e_bc.index)}

                # 3) 종목별 매도비율 기준 수량으로 현재가 매도
                for bc_code, bc_name in bc_items.items():
                    if bc_code in cancel_failed:
                        continue
                    tag = f"[{html.escape(bc_name)}(<code>{bc_code}</code>)]"
                    try:
                        bc_psbl = psbl_map.get(bc_code, 0)
                        if bc_psbl <= 0:
                            lines.append(f"{tag} 매도가능수량 없음")
                            skip_cnt += 1
                            continue
                        bc_qty = bc_psbl if bc_ratio >= 100 else max(1, int(bc_psbl * bc_ratio / 100))
                        bc_qty = min(bc_qty, bc_psbl)
                        ap_bc = inquire_price(t_access_token, t_app_key, t_app_secret, bc_code)
                        bc_price = int(ap_bc['stck_prpr'])
                        bc_price = round_to_valid_price(bc_price, get_tick_size(bc_price))
                        bc_ord_dvsn, bc_ord_unpr = resolve_ord_dvsn_price(bc_market, bc_price)
                        c_bc = order_cash(False, t_access_token, t_app_key, t_app_secret, t_acct,
                                          bc_code, bc_ord_dvsn, str(bc_qty), bc_ord_unpr)
                        if c_bc is not None and c_bc['ODNO'] != "":
                            ok_cnt += 1
                            lines.append(f"{tag} 매도완료 | {'시장가(현재가 ' + format(bc_price, ',d') + '원)' if bc_market else format(bc_price, ',d') + '원'} | "
                                         f"{format(bc_qty, ',d')}/{format(bc_psbl, ',d')}주 | "
                                         f"{format(bc_price * bc_qty, ',d')}원 | <code>{str(int(c_bc['ODNO']))}</code>")
                        else:
                            fail_cnt += 1
                            lines.append(f"{tag} 매도주문 실패")
                    except Exception as e:
                        fail_cnt += 1
                        lines.append(f"{tag} 매도 오류: {html.escape(str(e))}")
                    time.sleep(0.3)  # 초당 호출 제한
            except Exception as e:
                lines.append(f"처리 중단 오류: {html.escape(str(e))}")
            finally:
                header = (f"-{t_label}- [현재가 정리 {bc_ratio}%] 완료 {ok_cnt} / 실패 {fail_cnt} / 제외 {skip_cnt}")
                safe_send(context.bot, user_id, "\n".join([header] + lines), parse_mode='HTML')

        safe_send(context.bot, user_id, f"[현재가 정리] {len(bc_items)}개 종목 {bc_ratio}% 매도 처리 중...")
        bc_threads = []
        for nick in (g_selected_accounts[:] if g_selected_accounts else [None]):
            try:
                ac_bcx = account(nick) if nick else account(arguments[1])
            except Exception as e:
                safe_send(context.bot, user_id, f"-{nick or arguments[1]}- 계좌조회 오류: {str(e)}")
                continue
            t = threading.Thread(target=process_nick_bcln,
                                 args=(nick, ac_bcx['acct_no'], ac_bcx['access_token'], ac_bcx['app_key'], ac_bcx['app_secret']))
            bc_threads.append(t)
            t.start()
            time.sleep(0.5)
        for t in bc_threads:
            t.join()
        return

    if menuNum == 'MKTM':
        # 입력: 매매금액(0:20,000,000원)
        mktm_level = g_mktm_level
        level_label = {"1": "시장상승", "2": "시장하락", "3": "시장패턴"}.get(mktm_level, mktm_level)
        if mktm_level not in ("1", "2", "3"):
            initMenuNum()
            context.bot.send_message(chat_id=user_id, text="선택된 시장흐름이 없습니다. 다시 시도하세요.")
            return

        mktm_text = user_text.strip().replace(',', '')
        if not mktm_text.isdecimal():
            context.bot.send_message(chat_id=user_id, text=f"[{level_label}] 매매금액(0:{format(MKTM_DEFAULT_ASSET, ',d')}원) 형식이 올바르지 않습니다. 숫자로 입력하세요.")
            return  # menuNum 유지 → 재입력 가능

        total_asset_mktm = MKTM_DEFAULT_ASSET if int(mktm_text) == 0 else int(mktm_text)
        risk_rate_mktm = MKTM_RISK_RATE[mktm_level]   # 시장상승 5%, 시장패턴 3.5%, 시장하락 2.5%
        today_mktm = datetime.now().strftime("%Y%m%d")

        initMenuNum()

        target_nicks_mktm = g_selected_accounts[:] if g_selected_accounts else [None]

        def process_nick_mktm(nick, t_acct_no):
            t_nick_label = nick if nick else arguments[1]
            try:
                # 시장비율 조회 → 손절금액 산정
                market_ratio_mktm = 0.0
                with get_conn().cursor() as cur_mr_mktm:
                    cur_mr_mktm.execute(
                        'SELECT market_ratio FROM public."stockFundMng_stock_fund_mng" WHERE acct_no = %s',
                        (str(t_acct_no),)
                    )
                    row_mr_mktm = cur_mr_mktm.fetchone()
                    if row_mr_mktm and row_mr_mktm[0] is not None:
                        market_ratio_mktm = float(row_mr_mktm[0])

                # 계좌손절금액
                loss_amt_mktm = max(50_000, min(250_000, 50_000 + (market_ratio_mktm / 100) * 200_000))
                # 계좌리스크
                risk_sum_mktm = total_asset_mktm * risk_rate_mktm * 0.01
                # 계좌종목갯수 
                item_number_mktm = max(1, int(round(risk_sum_mktm / loss_amt_mktm)))
                asset_risk_num_mktm = int(mktm_level + today_mktm)

                conn_mktm = get_conn()
                with conn_mktm.cursor() as cur_mktm:
                    # 최신값 생성 전, 기존 적용종료일(99991231) 대상을 현재일자로 먼저 마감
                    cur_mktm.execute(
                        """UPDATE public."stockMarketMng_stock_market_mng"
                           SET aply_end_dt = %s, mod_dt = %s
                           WHERE acct_no = %s AND aply_end_dt = '99991231'""",
                        (today_mktm, datetime.now(), str(t_acct_no))
                    )
                    # 최신값 생성
                    cur_mktm.execute(
                        """INSERT INTO public."stockMarketMng_stock_market_mng"
                           (asset_risk_num, acct_no, market_level_num, total_asset, risk_rate, risk_sum, item_number, aply_start_dt, aply_end_dt, crt_dt, mod_dt)
                           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
                        (asset_risk_num_mktm, str(t_acct_no), mktm_level, total_asset_mktm, risk_rate_mktm,
                         risk_sum_mktm, item_number_mktm, today_mktm, '99991231', datetime.now(), datetime.now())
                    )
                conn_mktm.commit()

                context.bot.send_message(
                    chat_id=user_id,
                    text=(f"-{t_nick_label}-[{level_label}] 매매금액:{format(total_asset_mktm, ',d')}원 | "
                          f"리스크:{risk_rate_mktm}% | 리스크금액:{format(int(risk_sum_mktm), ',d')}원 | "
                          f"시장비율:{market_ratio_mktm:.0f}% | 손절금액:{format(int(loss_amt_mktm), ',d')}원 | "
                          f"종목갯수:{format(item_number_mktm, ',d')}개 처리 완료")
                )
            except Exception as e:
                context.bot.send_message(chat_id=user_id, text=f"-{t_nick_label}-[{level_label}] 처리 오류: {str(e)}")

        threads_mktm = []
        for nick in target_nicks_mktm:
            if nick is not None:
                try:
                    ac_mktm = account(nick)
                except Exception as e:
                    context.bot.send_message(chat_id=user_id, text=f"-{nick}- 계좌조회 오류: {str(e)}")
                    continue
                t_acct_mktm = ac_mktm['acct_no']
            else:
                try:
                    ac_mktm_def = account(arguments[1])
                except Exception as e:
                    context.bot.send_message(chat_id=user_id, text=f"계좌조회 오류: {str(e)}")
                    continue
                t_acct_mktm = ac_mktm_def['acct_no']
            t = threading.Thread(target=process_nick_mktm, args=(nick, t_acct_mktm))
            threads_mktm.append(t)
            t.start()
        for t in threads_mktm:
            t.join()
        return

    if menuNum == '61S':
        initMenuNum()
        rs_code = g_rsv_sell_code
        rs_name = g_rsv_sell_name
        if not rs_code:
            context.bot.send_message(chat_id=user_id, text="선택된 종목이 없습니다. 다시 시도하세요.")
            return
        # 입력: 매도가(현재가:0), 매도비율(1~100), 예약종료일(YYYYMMDD)
        parts_61s = user_text.strip().split(',')
        if (len(parts_61s) < 2
                or not parts_61s[0].strip().isdecimal()
                or not parts_61s[1].strip().isdecimal()
                or not (1 <= int(parts_61s[1].strip()) <= 100)):
            context.bot.send_message(
                chat_id=user_id,
                text=f"[{rs_name}] 입력 형식 오류: 매도가(현재가:0), 매도비율(1~100), 예약종료일(YYYYMMDD)"
            )
            menuNum = '61S'
            return
        ord_price_61s  = int(parts_61s[0].strip())
        ord_price_61s  = round_to_valid_price(ord_price_61s, get_tick_size(ord_price_61s)) if ord_price_61s > 0 else 0
        ord_ratio_61s  = int(parts_61s[1].strip())   # 매도비율(%)
        if len(parts_61s) >= 3 and len(parts_61s[2].strip()) == 8 and parts_61s[2].strip().isdigit():
            ord_end_dt_61s = parts_61s[2].strip()
        else:
            ord_end_dt_61s = (datetime.today() + timedelta(days=30)).strftime('%Y%m%d')
        ord_end_dt_61s = get_previous_business_day(ord_end_dt_61s)

        try:
            ac_61s_ref = account(arguments[1])
        except Exception as e:
            context.bot.send_message(chat_id=user_id, text=f"계좌조회 오류: {str(e)}")
            return

        target_nicks_61s = g_selected_accounts[:] if g_selected_accounts else [None]

        def process_nick_61s(nick, t_acct_no, t_access_token, t_app_key, t_app_secret):
            t_nick_label = nick if nick else arguments[1]
            try:
                e_61s = stock_balance(t_access_token, t_app_key, t_app_secret, str(t_acct_no), "")
                ord_psbl_qty_61s = 0
                for j, _ in enumerate(e_61s.index):
                    if e_61s['pdno'][j] == rs_code:
                        ord_psbl_qty_61s = int(e_61s['ord_psbl_qty'][j])
                        break
                if ord_psbl_qty_61s <= 0:
                    context.bot.send_message(
                        chat_id=user_id,
                        text=f"-{t_nick_label}-[{rs_name}] 주문가능수량 없음"
                    )
                    return
                # 매도비율로 수량 계산
                ord_qty_61s = max(1, int(ord_psbl_qty_61s * ord_ratio_61s / 100))
                dvsn_cd_61s = "01" if ord_price_61s == 0 else "00"
                rsv_result_61s = order_reserve(
                    t_access_token, t_app_key, t_app_secret,
                    str(t_acct_no), rs_code, str(ord_qty_61s), str(ord_price_61s),
                    "01", dvsn_cd_61s, ord_end_dt_61s
                )
                if rsv_result_61s and rsv_result_61s.get('RSVN_ORD_SEQ', '') != '':
                    thread_conn_61s = db.connect(conn_string)
                    try:
                        with thread_conn_61s.cursor() as cur_rsv_61s:
                            cur_rsv_61s.execute("""
                                UPDATE "stockBalance_stock_balance"
                                SET reserve_price = %s, reserve_qty = %s, reserve_date = %s
                                WHERE acct_no = %s AND code = %s
                            """, (ord_price_61s, ord_qty_61s, ord_end_dt_61s, t_acct_no, rs_code))
                        thread_conn_61s.commit()
                    except Exception as e:
                        thread_conn_61s.rollback()
                        context.bot.send_message(chat_id=user_id, text=f"-{t_nick_label}- 예약정보 저장 오류: {str(e)}")
                    finally:
                        thread_conn_61s.close()
                    context.bot.send_message(
                        chat_id=user_id,
                        text=(f"-{t_nick_label}-[{rs_name}(<code>{rs_code}</code>)] "
                              f"예약매도주문 완료 | 예약번호: <code>{rsv_result_61s['RSVN_ORD_SEQ']}</code> | "
                              f"가격: {format(ord_price_61s, ',d') if ord_price_61s > 0 else '시장가'}원 | "
                              f"수량: {format(ord_qty_61s, ',d')}주 ({ord_ratio_61s}%) | 종료일: {ord_end_dt_61s}"),
                        parse_mode='HTML'
                    )
                else:
                    context.bot.send_message(
                        chat_id=user_id,
                        text=f"-{t_nick_label}-[{rs_name}] 예약매도주문 실패"
                    )
            except Exception as e:
                context.bot.send_message(
                    chat_id=user_id,
                    text=f"-{t_nick_label}-[{rs_name}(<code>{rs_code}</code>)] 예약매도주문 오류: {str(e)}",
                    parse_mode='HTML'
                )

        threads_61s = []
        for nick in target_nicks_61s:
            if nick is not None:
                try:
                    ac_61s = account(nick)
                except Exception as e:
                    context.bot.send_message(chat_id=user_id, text=f"-{nick}- 계좌조회 오류: {str(e)}")
                    continue
                t_acct_no_61s  = ac_61s['acct_no']
                t_token_61s    = ac_61s['access_token']
                t_key_61s      = ac_61s['app_key']
                t_secret_61s   = ac_61s['app_secret']
            else:
                t_acct_no_61s  = ac_61s_ref['acct_no']
                t_token_61s    = ac_61s_ref['access_token']
                t_key_61s      = ac_61s_ref['app_key']
                t_secret_61s   = ac_61s_ref['app_secret']
            t = threading.Thread(target=process_nick_61s,
                                 args=(nick, t_acct_no_61s, t_token_61s, t_key_61s, t_secret_61s))
            threads_61s.append(t)
            t.start()
            time.sleep(0.5)
        for t in threads_61s:
            t.join()
        return

    if menuNum == '62N':
        initMenuNum()
        rc_code = g_rsv_corr_code
        rc_name = g_rsv_corr_name
        rc_dvsn = g_rsv_corr_dvsn
        if not rc_code:
            context.bot.send_message(chat_id=user_id, text="선택된 종목이 없습니다. 다시 시도하세요.")
            return
        # 입력: 정정가(현재가:0), 예약종료일(YYYYMMDD)
        parts_62n = user_text.strip().split(',')
        if not parts_62n[0].strip().isdecimal():
            context.bot.send_message(
                chat_id=user_id,
                text=f"[{rc_name}] 입력 형식 오류: 정정가(현재가:0), 예약종료일(YYYYMMDD)"
            )
            menuNum = '62N'
            return
        ord_price_62n = int(parts_62n[0].strip())
        if ord_price_62n > 0:
            ord_price_62n = round_to_valid_price(ord_price_62n, get_tick_size(ord_price_62n))
        if len(parts_62n) >= 2 and len(parts_62n[1].strip()) == 8 and parts_62n[1].strip().isdigit():
            ord_end_dt_62n = parts_62n[1].strip()
        else:
            ord_end_dt_62n = (datetime.today() + timedelta(days=30)).strftime('%Y%m%d')
        ord_end_dt_62n = get_previous_business_day(ord_end_dt_62n)

        # 현재가 조회 (정정가 0 → 현재가)
        try:
            ac_62n_ref = account(arguments[1])
            if ord_price_62n == 0:
                ap_62n = inquire_price(ac_62n_ref['access_token'], ac_62n_ref['app_key'], ac_62n_ref['app_secret'], rc_code)
                ord_price_62n = int(ap_62n['stck_prpr'])
                ord_price_62n = round_to_valid_price(ord_price_62n, get_tick_size(ord_price_62n))
        except Exception as e:
            context.bot.send_message(chat_id=user_id, text=f"[{rc_name}] 현재가 조회 오류: {str(e)}")
            return

        target_nicks_62n = g_selected_accounts[:] if g_selected_accounts else [None]

        def process_nick_62n(nick, t_acct_no, t_access_token, t_app_key, t_app_secret):
            t_nick_label = nick if nick else arguments[1]
            now_t = datetime.now()
            t_start = (now_t + timedelta(days=1)).strftime("%Y%m%d") if now_t > now_t.replace(hour=15, minute=40, second=0, microsecond=0) else now_t.strftime("%Y%m%d")
            t_end   = (now_t + relativedelta(months=1)).strftime("%Y%m%d")
            t_end   = get_previous_business_day(t_end)
            try:
                output_62n = order_reserve_complete(t_access_token, t_app_key, t_app_secret, t_start, t_end, str(t_acct_no), "")
                if not output_62n:
                    context.bot.send_message(chat_id=user_id, text=f"-{t_nick_label}-[{rc_name}] 예약정보 없음")
                    return
                df_62n = pd.DataFrame(output_62n)
                matched_62n = df_62n[(df_62n['pdno'] == rc_code) & (df_62n['sll_buy_dvsn_cd'] == rc_dvsn) & (df_62n['cncl_ord_dt'] == "")]
                if matched_62n.empty:
                    context.bot.send_message(chat_id=user_id, text=f"-{t_nick_label}-[{rc_name}] 정정 가능한 예약주문 없음")
                    return
                for _, row in matched_62n.iterrows():
                    rsvn_seq   = str(int(row['rsvn_ord_seq']))
                    rsvn_qty   = int(row['ord_rsvn_qty'])
                    sll_buy_cd = row['sll_buy_dvsn_cd']
                    try:
                        rsv_corr_result = order_reserve_cancel_revice(
                            t_access_token, t_app_key, t_app_secret,
                            str(t_acct_no), "01",
                            rc_code, str(rsvn_qty), str(ord_price_62n),
                            sll_buy_cd, "00", ord_end_dt_62n, rsvn_seq
                        )
                        if rsv_corr_result and rsv_corr_result.get('NRML_PRCS_YN', '') == 'Y':
                            if sll_buy_cd == '01':
                                thread_conn_62n = db.connect(conn_string)
                                try:
                                    with thread_conn_62n.cursor() as cur_rsv_62n:
                                        cur_rsv_62n.execute("""
                                            UPDATE "stockBalance_stock_balance"
                                            SET reserve_price = %s, reserve_date = %s, reserve_qty = %s
                                            WHERE acct_no = %s AND code = %s
                                        """, (ord_price_62n, ord_end_dt_62n, rsvn_qty, t_acct_no, rc_code))
                                    thread_conn_62n.commit()
                                except Exception as e:
                                    thread_conn_62n.rollback()
                                    context.bot.send_message(chat_id=user_id, text=f"-{t_nick_label}- 예약정보 저장 오류: {str(e)}")
                                finally:
                                    thread_conn_62n.close()
                            context.bot.send_message(
                                chat_id=user_id,
                                text=(f"-{t_nick_label}-[{rc_name}(<code>{rc_code}</code>)] "
                                      f"예약정정 완료 | 예약번호: {rsvn_seq} | "
                                      f"정정가: {format(ord_price_62n, ',d')}원 | "
                                      f"수량: {format(rsvn_qty, ',d')}주 | 종료일: {ord_end_dt_62n}"),
                                parse_mode='HTML'
                            )
                        else:
                            context.bot.send_message(
                                chat_id=user_id,
                                text=f"-{t_nick_label}-[{rc_name}] 예약번호:{rsvn_seq} 예약정정 실패"
                            )
                    except Exception as e:
                        context.bot.send_message(
                            chat_id=user_id,
                            text=f"-{t_nick_label}-[{rc_name}(<code>{rc_code}</code>)] 예약정정 오류: {str(e)}",
                            parse_mode='HTML'
                        )
            except Exception as e:
                context.bot.send_message(
                    chat_id=user_id,
                    text=f"-{t_nick_label}-[{rc_name}] 예약조회 오류: {str(e)}"
                )

        threads_62n = []
        for nick in target_nicks_62n:
            if nick is not None:
                try:
                    ac_62n = account(nick)
                except Exception as e:
                    context.bot.send_message(chat_id=user_id, text=f"-{nick}- 계좌조회 오류: {str(e)}")
                    continue
                t_acct_no_62n  = ac_62n['acct_no']
                t_token_62n    = ac_62n['access_token']
                t_key_62n      = ac_62n['app_key']
                t_secret_62n   = ac_62n['app_secret']
            else:
                t_acct_no_62n  = ac_62n_ref['acct_no']
                t_token_62n    = ac_62n_ref['access_token']
                t_key_62n      = ac_62n_ref['app_key']
                t_secret_62n   = ac_62n_ref['app_secret']
            t = threading.Thread(target=process_nick_62n,
                                 args=(nick, t_acct_no_62n, t_token_62n, t_key_62n, t_secret_62n))
            threads_62n.append(t)
            t.start()
            time.sleep(0.5)
        for t in threads_62n:
            t.join()
        return

    # 입력메시지가 6자리 이상인 경우,
    if len(user_text) >= 6:
        # 입력메시지가 앞의 1자리가 숫자인 경우,
        # user_text[:6]에 쉼표가 포함되면 가격 파라미터 입력이므로 코드 조회 건너뜀
        if user_text[:1].isdecimal() and ',' not in user_text[:6]:
            # 입력메시지가 종목코드에 존재하는 경우
            if len(stock_code[stock_code.code == user_text[:6]].values) > 0:
                code = stock_code[stock_code.code == user_text[:6]].code.values[0].strip()  ## strip() : 공백제거
                company = stock_code[stock_code.code == user_text[:6]].company.values[0].strip()  ## strip() : 공백제거
            else:
                # KRX 목록 미존재 → search-stock-info API로 종목명·유효성 확인
                # (ETF/ETN/리츠 등 상장법인 목록 미포함 종목 대응)
                _candidate_code = user_text[:6]
                _code_found = False
                try:
                    _ac_chk = account(arguments[1])
                    _headers_si = {
                        "Content-Type": "application/json",
                        "authorization": f"Bearer {_ac_chk['access_token']}",
                        "appKey": _ac_chk['app_key'],
                        "appSecret": _ac_chk['app_secret'],
                        "tr_id": "CTPF1604R"
                    }
                    _si_url = f"{URL_BASE}/uapi/domestic-stock/v1/quotations/search-stock-info"
                    # 주식(300) → ETF(301) → ETN(302) → 리츠(306) 순으로 시도
                    for _prdt_type in ["300", "301", "302", "306"]:
                        _res_si = requests.get(_si_url, headers=_headers_si,
                                               params={"PRDT_TYPE_CD": _prdt_type, "PDNO": _candidate_code},
                                               verify=False, timeout=10)
                        _ar_si = resp.APIResp(_res_si)
                        _out_si = getattr(_ar_si.getBody(), 'output', None)
                        _prdt_name = (_out_si.get('prdt_abrv_name') or '').strip() if _out_si else ''
                        print(f"[종목조회] {_candidate_code} type={_prdt_type} rt_cd={_ar_si.getErrorCode()} prdt_name={_prdt_name}")
                        if _prdt_name:
                            code = _candidate_code
                            company = _prdt_name
                            _code_found = True
                            break
                except Exception as _e_chk:
                    print(f"[종목조회] {_candidate_code} 오류: {_e_chk}")
                if not _code_found:
                    code = ""
                    context.bot.send_message(chat_id=user_id, text=_candidate_code + " : 미존재 종목")
        else:
            if not ',' in user_text:
                # 입력메시지가 종목명에 존재하는 경우
                if len(stock_code[stock_code.company == user_text].values) > 0:
                    code = stock_code[stock_code.company == user_text].code.values[0].strip()  ## strip() : 공백제거
                    company = stock_code[stock_code.company == user_text].company.values[0].strip()  ## strip() : 공백제거
                else:
                    code = ""
                    ext = user_text + " : 미존재 종목"
                    context.bot.send_message(chat_id=user_id, text=ext)
            else:
                name_text = user_text.split(',')[0].strip()  # ',' 기준으로 첫 번째 값만 사용

                # 입력메시지가 종목명에 존재하는 경우
                if len(stock_code[stock_code.company == name_text].values) > 0:
                    code = stock_code[stock_code.company == name_text].code.values[0].strip()  ## strip() : 공백제거
                    company = stock_code[stock_code.company == name_text].company.values[0].strip()  ## strip() : 공백제거
                else:
                    code = ""
                    ext = name_text + " : 미존재 종목"
                    context.bot.send_message(chat_id=user_id, text=ext)
    else:
        # 입력메시지가 6자리 미만 → 종목명 입력으로 간주 (콤마 유무 모두 처리)
        name_text = user_text.split(',')[0].strip()
        if len(stock_code[stock_code.company == name_text].values) > 0:
            code = stock_code[stock_code.company == name_text].code.values[0].strip()  ## strip() : 공백제거
            company = stock_code[stock_code.company == name_text].company.values[0].strip()  ## strip() : 공백제거
        else:
            code = ""
            context.bot.send_message(chat_id=user_id, text=name_text + " : 미존재 종목")

    if code != "":

        ac = account(arguments[1])
        acct_no = ac['acct_no']
        access_token = ac['access_token']
        app_key = ac['app_key']
        app_secret = ac['app_secret']
        a = ""
        # 입력 종목코드 현재가 시세
        a = inquire_price(access_token, app_key, app_secret, code)
        stck_prpr = a['stck_prpr']                      # 현재가
        stck_hgpr = a['stck_hgpr']                      # 고가
        stck_lwpr = a['stck_lwpr']                      # 저가
        upper_limit = float(a["stck_mxpr"])             # 상한가
        lower_limit = float(a["stck_llam"])             # 하한가
        prdy_ctrt = a['prdy_ctrt']                      # 전일 대비율
        acml_vol = a['acml_vol']                        # 누적거래량
        prdy_vrss_vol_rate = a['prdy_vrss_vol_rate']    # 전일 대비 거래량 비율
        market_kor = a['rprs_mrkt_kor_name']            # 대표시장
        industry_kor = a['bstp_kor_isnm']               # 업종
        hts_avls = a['hts_avls']                        # 시가총액
        pbr = a['pbr']
        bps = a['bps']
        g_low_price = stck_lwpr

        # 종목 기본정보 (시장구분·업종·규모·매수금액 제안·손절금액 제안)
        stock_info_str = ""
        suggest_buy_amt = 0
        suggest_short_amt = 0     # 단기시장 기준 제안 매수금액 (단기 상승/하락 아닐 땐 0)
        short_label = ""          # 예) 단기 코스닥 상승
        _suggest_loss = 50_000
        _mr_si = 0
        _short_val = None
        _mkt_str = str(market_kor)
        _stk_mkt = 'KOSPI' if ('ETF' in _mkt_str.upper() or 'KOSPI' in _mkt_str.upper() or '코스피' in _mkt_str) else 'KOSDAQ'
        try:
            try:
                _mktcap = int(str(hts_avls).replace(',', ''))
            except Exception:
                _mktcap = 0
            if   _mktcap >= 10000: _size, _amt_min, _amt_max, _amt_desc = '대형주', 2_000_000, 10_000_000, '유동성 높음/안정적'
            elif _mktcap >= 3000:  _size, _amt_min, _amt_max, _amt_desc = '중형주', 1_000_000,  5_000_000, '유동성 보통/중간 변동성'
            else:                  _size, _amt_min, _amt_max, _amt_desc = '소형주',   500_000,  2_000_000, '변동성 높음/소액 분산 권장'
            try:
                with get_conn().cursor() as _cur_si:
                    _cur_si.execute(
                        'SELECT market_ratio, kospi_short, kosdak_short FROM public."stockFundMng_stock_fund_mng" WHERE acct_no = %s',
                        (str(acct_no),)
                    )
                    _si_row = _cur_si.fetchone()
                    if _si_row:
                        if _si_row[0]:
                            _mr_si = float(_si_row[0])
                            _suggest_loss = int(max(50_000, min(250_000, 50_000 + (_mr_si / 100) * 200_000)))
                        _short_val = _si_row[1] if _stk_mkt == 'KOSPI' else _si_row[2]
            except Exception:
                pass

            suggest_buy_amt = int(
                max(_amt_min, min(_amt_max,
                    _amt_min + (_mr_si / 100) * (_amt_max - _amt_min)
                ))
            ) if _mr_si > 0 else _amt_min

            # 단기시장 기준 제안금액: 단기 상승('01') 0.5, 단기 하락('02') 0.25 (그 외 값은 단기시장 기준 미적용)
            _short_factor = {'01': 0.5, '02': 0.25}.get(str(_short_val).strip()) if _short_val is not None else None
            if _short_factor is not None:
                suggest_short_amt = int(max(_amt_min, min(_amt_max, _amt_min + _short_factor * (_amt_max - _amt_min))))
                short_label = f"단기 {'코스피' if _stk_mkt == 'KOSPI' else '코스닥'} {'상승' if str(_short_val).strip() == '01' else '하락'}"

            stock_info_str = (
                "\n─────────────────\n"
                f"  [{market_kor}] {_size} | 업종: {industry_kor} | 시총: {format(_mktcap, ',d')}억원 | 시장비율: {_mr_si:.0f}%" + (f" | {short_label}" if short_label else "") + "\n"
                f"  매수금액 권장: {format(_amt_min, ',d')}~{format(_amt_max, ',d')}원 ({_amt_desc})"
            )
        except Exception as _e_si:
            print(f"[stock_info] 조회 오류: {_e_si}")

        print("menuNum : ", menuNum)

        if menuNum == '21':
            initMenuNum()
            parts21 = user_text.split(',', 4)
            if len(parts21) < 5 or not parts21[1].strip().isdecimal() or not parts21[2].strip().isdecimal() or not parts21[3].strip().isdecimal() or not parts21[4].strip().isdecimal():
                context.bot.send_message(chat_id=user_id, text="[" + company + "] 매수가(현재가:0), 이탈가(저가:0), 매수금액, 손절금액(제안:0) 미존재 또는 부적합")
            else:
                buy_price_21 = int(stck_prpr) if parts21[1].strip() == '0' else int(parts21[1].strip())
                buy_price_21 = round_to_valid_price(buy_price_21, get_tick_size(buy_price_21))
                global g_buy21_market
                g_buy21_market = is_market_input(parts21[1])   # 동시호가 시간대 0 입력시 시장가(수량 산정은 현재가 기준)
                loss_price_21 = int(stck_lwpr) if parts21[2].strip() == '0' else int(parts21[2].strip())
                loss_price_21 = round_to_valid_price(loss_price_21, get_tick_size(loss_price_21))
                input_buy_amt_21 = int(parts21[3].strip())    # 입력 매수금액
                item_loss_sum_21 = int(parts21[4].strip())    # 입력 손절금액 (0 → 제안 손절금액)
                if item_loss_sum_21 == 0:
                    item_loss_sum_21 = _suggest_loss

                if buy_price_21 <= loss_price_21:
                    context.bot.send_message(chat_id=user_id, text="[" + company + "] 매수가(" + format(buy_price_21, ',d') + ")가 이탈가(" + format(loss_price_21, ',d') + ") 이하입니다.")
                else:
                    # 공통 손절율
                    loss_rate_21 = round((100 - (loss_price_21 / buy_price_21) * 100) * -1, 2)

                    # ① 손절금액 기준
                    loss_buy_qty_21 = int(round(item_loss_sum_21 / (buy_price_21 - loss_price_21)))
                    loss_buy_amt_21 = buy_price_21 * loss_buy_qty_21

                    # ② 매수금액 기준
                    amt_buy_qty_21 = int(round(input_buy_amt_21 / buy_price_21))
                    amt_buy_amt_21 = buy_price_21 * amt_buy_qty_21
                    amt_item_loss_21 = (buy_price_21 - loss_price_21) * amt_buy_qty_21

                    # 콜백에서 사용할 전역 상태 저장
                    global g_buy21_code, g_buy21_company, g_buy21_buy_price, g_buy21_loss_price
                    global g_buy21_buy_qty, g_buy21_buy_amt
                    global g_buy21_loss_buy_qty, g_buy21_loss_buy_amt
                    global g_buy21_amt_buy_qty, g_buy21_amt_buy_amt, g_buy21_short_buy_qty
                    short_sec_21, short_qty_21 = build_short_market_section(buy_price_21, loss_price_21, suggest_short_amt, short_label)
                    g_buy21_short_buy_qty = short_qty_21
                    g_buy21_code = code
                    g_buy21_company = company
                    g_buy21_buy_price = buy_price_21
                    g_buy21_loss_price = loss_price_21
                    g_buy21_buy_qty = 0
                    g_buy21_buy_amt = 0
                    g_buy21_loss_buy_qty = loss_buy_qty_21
                    g_buy21_loss_buy_amt = loss_buy_amt_21
                    g_buy21_amt_buy_qty = amt_buy_qty_21
                    g_buy21_amt_buy_amt = amt_buy_amt_21

                    selected_str = ", ".join(g_selected_accounts) if g_selected_accounts else "현재계좌"
                    preview_text = (
                        "[선택계좌: " + selected_str + "]\n"
                        "[" + company + "(<code>" + code + "</code>)]\n"
                        "매수가: " + format(buy_price_21, ',d') + "원 | 이탈가: " + format(loss_price_21, ',d') + "원 | 손절율: " + str(loss_rate_21) + "%\n"
                        "─────────────────\n"
                        "  손절금액 기준\n"
                        "  매수금액: " + format(loss_buy_amt_21, ',d') + "원 | 매수량: " + format(loss_buy_qty_21, ',d') + "주 | 손실금액: " + format(item_loss_sum_21, ',d') + "원\n"
                        "─────────────────\n"
                        "  매수금액 기준\n"
                        "  매수금액: " + format(amt_buy_amt_21, ',d') + "원 | 매수량: " + format(amt_buy_qty_21, ',d') + "주 | 손실금액: " + format(amt_item_loss_21, ',d') + "원"
                        + short_sec_21
                        + stock_info_str
                    )
                    button_list = build_button(["손절금액", "매수금액"] + (["단기시장"] if short_qty_21 > 0 else []) + ["다시계산", "취소"], "buy21")
                    show_markup = InlineKeyboardMarkup(build_menu(button_list, 2))
                    context.bot.send_message(chat_id=user_id, text=preview_text, reply_markup=show_markup, parse_mode='HTML')         

        elif menuNum == '61B':
            initMenuNum()
            # 입력: 종목코드, 매수가(현재가:0), 매수금액(원), 예약종료일(YYYYMMDD)
            parts_61b = user_text.split(',')
            if len(parts_61b) < 3 or not parts_61b[1].strip().isdecimal() or not parts_61b[2].strip().isdecimal():
                context.bot.send_message(
                    chat_id=user_id,
                    text=f"[{company}] 입력 형식 오류: 종목코드, 매수가(현재가:0), 매수금액(원), 예약종료일(YYYYMMDD)"
                )
            else:
                ord_price_61b  = int(parts_61b[1].strip())
                ord_budget_61b = int(parts_61b[2].strip())   # 매수금액
                if len(parts_61b) >= 4 and len(parts_61b[3].strip()) == 8 and parts_61b[3].strip().isdigit():
                    ord_end_dt_61b = parts_61b[3].strip()
                else:
                    ord_end_dt_61b = (datetime.today() + timedelta(days=30)).strftime('%Y%m%d')
                ord_end_dt_61b = get_previous_business_day(ord_end_dt_61b)

                # 현재가 조회 (매수가 0 → 현재가로 수량 계산)
                try:
                    ac_61b_ref = account(arguments[1])
                    if ord_price_61b == 0:
                        ap_61b = inquire_price(ac_61b_ref['access_token'], ac_61b_ref['app_key'], ac_61b_ref['app_secret'], code)
                        calc_price_61b = int(ap_61b['stck_prpr'])
                    else:
                        calc_price_61b = ord_price_61b
                    calc_price_61b = round_to_valid_price(calc_price_61b, get_tick_size(calc_price_61b))
                    ord_price_61b  = round_to_valid_price(ord_price_61b, get_tick_size(ord_price_61b)) if ord_price_61b > 0 else 0
                except Exception as e:
                    context.bot.send_message(chat_id=user_id, text=f"[{company}] 현재가 조회 오류: {str(e)}")
                    return

                if calc_price_61b <= 0:
                    context.bot.send_message(chat_id=user_id, text=f"[{company}] 매수가 산출 오류")
                    return
                ord_qty_61b = max(1, ord_budget_61b // calc_price_61b)

                target_nicks_61b = g_selected_accounts[:] if g_selected_accounts else [None]

                def process_nick_61b(nick, t_acct_no, t_access_token, t_app_key, t_app_secret):
                    t_nick_label = nick if nick else arguments[1]
                    buy_expect = calc_price_61b * ord_qty_61b
                    try:
                        b_61b = inquire_psbl_order(t_access_token, t_app_key, t_app_secret, t_acct_no)
                        if int(b_61b) < buy_expect:
                            context.bot.send_message(
                                chat_id=user_id,
                                text=f"-{t_nick_label}-[{company}] 매수가능금액 부족: {format(int(b_61b), ',d')}원 (필요: {format(buy_expect, ',d')}원)"
                            )
                            return
                        dvsn_cd_61b = "01" if ord_price_61b == 0 else "00"
                        rsv_result_61b = order_reserve(
                            t_access_token, t_app_key, t_app_secret,
                            str(t_acct_no), code, str(ord_qty_61b), str(ord_price_61b),
                            "02", dvsn_cd_61b, ord_end_dt_61b
                        )
                        if rsv_result_61b and rsv_result_61b.get('RSVN_ORD_SEQ', '') != '':
                            context.bot.send_message(
                                chat_id=user_id,
                                text=(f"-{t_nick_label}-[{company}(<code>{code}</code>)] "
                                      f"예약매수주문 완료 | 예약번호: <code>{rsv_result_61b['RSVN_ORD_SEQ']}</code> | "
                                      f"가격: {format(ord_price_61b, ',d') if ord_price_61b > 0 else '시장가'}원 | "
                                      f"수량: {format(ord_qty_61b, ',d')}주 (매수금액: {format(ord_budget_61b, ',d')}원) | "
                                      f"종료일: {ord_end_dt_61b}"),
                                parse_mode='HTML'
                            )
                        else:
                            context.bot.send_message(
                                chat_id=user_id,
                                text=f"-{t_nick_label}-[{company}] 예약매수주문 실패"
                            )
                    except Exception as e:
                        context.bot.send_message(
                            chat_id=user_id,
                            text=f"-{t_nick_label}-[{company}(<code>{code}</code>)] 예약매수주문 오류: {str(e)}",
                            parse_mode='HTML'
                        )

                threads_61b = []
                for nick in target_nicks_61b:
                    if nick is not None:
                        try:
                            ac_61b = account(nick)
                        except Exception as e:
                            context.bot.send_message(chat_id=user_id, text=f"-{nick}- 계좌조회 오류: {str(e)}")
                            continue
                        t_acct_no_61b  = ac_61b['acct_no']
                        t_token_61b    = ac_61b['access_token']
                        t_key_61b      = ac_61b['app_key']
                        t_secret_61b   = ac_61b['app_secret']
                    else:
                        t_acct_no_61b  = acct_no
                        t_token_61b    = access_token
                        t_key_61b      = app_key
                        t_secret_61b   = app_secret
                    t = threading.Thread(target=process_nick_61b,
                                         args=(nick, t_acct_no_61b, t_token_61b, t_key_61b, t_secret_61b))
                    threads_61b.append(t)
                    t.start()
                    time.sleep(0.5)
                for t in threads_61b:
                    t.join()

        elif menuNum == '71':
            initMenuNum()
            parts71 = user_text.split(',', 4)
            if len(parts71) < 5 or not parts71[1].strip().isdecimal() or not parts71[2].strip().isdecimal() or not parts71[3].strip().isdecimal() or not parts71[4].strip().isdecimal():
                context.bot.send_message(chat_id=user_id, text="[" + company + "] 매수가(현재가:0), 이탈가(저가:0), 매수금액, 손절금액(제안:0) 미존재 또는 부적합")
            else:
                buy_price_71 = int(stck_prpr) if parts71[1].strip() == '0' else int(parts71[1].strip())
                buy_price_71 = round_to_valid_price(buy_price_71, get_tick_size(buy_price_71))
                global g_trail71_market
                g_trail71_market = is_market_input(parts71[1])   # 동시호가 시간대 0 입력시 시장가(수량 산정은 현재가 기준)
                loss_price_71 = int(stck_lwpr) if parts71[2].strip() == '0' else int(parts71[2].strip())
                loss_price_71 = round_to_valid_price(loss_price_71, get_tick_size(loss_price_71))
                input_buy_amt_71 = int(parts71[3].strip())    # 입력 매수금액
                item_loss_sum_71 = int(parts71[4].strip())    # 입력 손절금액 (0 → 제안 손절금액)
                if item_loss_sum_71 == 0:
                    item_loss_sum_71 = _suggest_loss

                if buy_price_71 <= loss_price_71:
                    context.bot.send_message(chat_id=user_id, text="[" + company + "] 매수가(" + format(buy_price_71, ',d') + ")가 이탈가(" + format(loss_price_71, ',d') + ") 이하입니다.")
                else:
                    # 공통 손절율
                    loss_rate_71 = round((100 - (loss_price_71 / buy_price_71) * 100) * -1, 2)

                    # ① 손절금액 기준
                    loss_buy_qty_71 = int(round(item_loss_sum_71 / (buy_price_71 - loss_price_71)))
                    loss_buy_amt_71 = buy_price_71 * loss_buy_qty_71

                    # ② 매수금액 기준
                    amt_buy_qty_71 = int(round(input_buy_amt_71 / buy_price_71))
                    amt_buy_amt_71 = buy_price_71 * amt_buy_qty_71
                    amt_item_loss_71 = (buy_price_71 - loss_price_71) * amt_buy_qty_71

                    # 진행 콜백에서 사용할 전역 상태 저장
                    global g_trail71_code, g_trail71_company, g_trail71_buy_price, g_trail71_loss_price
                    global g_trail71_item_loss_sum, g_trail71_buy_qty, g_trail71_buy_amt
                    global g_trail71_year_day, g_trail71_hour_minute
                    global g_trail71_loss_buy_qty, g_trail71_loss_buy_amt
                    global g_trail71_amt_buy_qty, g_trail71_amt_buy_amt, g_trail71_short_buy_qty
                    short_sec_71, short_qty_71 = build_short_market_section(buy_price_71, loss_price_71, suggest_short_amt, short_label)
                    g_trail71_short_buy_qty = short_qty_71
                    g_trail71_code = code
                    g_trail71_company = company
                    g_trail71_buy_price = buy_price_71
                    g_trail71_loss_price = loss_price_71
                    g_trail71_item_loss_sum = item_loss_sum_71
                    g_trail71_buy_qty = 0
                    g_trail71_buy_amt = 0
                    g_trail71_loss_buy_qty = loss_buy_qty_71
                    g_trail71_loss_buy_amt = loss_buy_amt_71
                    g_trail71_amt_buy_qty = amt_buy_qty_71
                    g_trail71_amt_buy_amt = amt_buy_amt_71
                    g_trail71_year_day = datetime.now().strftime("%Y%m%d")
                    g_trail71_hour_minute = datetime.now().strftime('%H%M%S')

                    # 시장비율 초과 체크
                    mr_warn71 = ""
                    try:
                        with get_conn().cursor() as cur_mr71:
                            cur_mr71.execute("""
                                SELECT sfm.market_ratio, sfm.prvs_rcdl_excc_amt,
                                       COALESCE((SELECT SUM(sb.eval_sum)
                                                 FROM public."stockBalance_stock_balance" sb
                                                 WHERE sb.acct_no = sfm.acct_no
                                                   AND (sb.trading_plan NOT IN ('i') OR sb.trading_plan IS NULL)
                                                   AND sb.proc_yn = 'Y'
                                                   AND COALESCE(eval_sum, 0) > 0), 0)
                                FROM public."stockFundMng_stock_fund_mng" sfm
                                WHERE sfm.acct_no = %s
                            """, (str(acct_no),))
                            row_mr71 = cur_mr71.fetchone()
                        if row_mr71:
                            mr71_ratio = float(row_mr71[0])
                            mr71_cash = int(row_mr71[1])
                            mr71_scts = int(row_mr71[2])
                            mr71_tot = mr71_cash + mr71_scts
                            if mr71_tot > 0:
                                ratio_loss71 = (mr71_scts + loss_buy_amt_71) / mr71_tot * 100
                                ratio_amt71  = (mr71_scts + amt_buy_amt_71)  / mr71_tot * 100
                                warns71 = []
                                if mr71_ratio < ratio_loss71:
                                    warns71.append(f"손절기준({format(loss_buy_amt_71, ',d')}원)→{ratio_loss71:.1f}%")
                                if mr71_ratio < ratio_amt71:
                                    warns71.append(f"매수금액기준({format(amt_buy_amt_71, ',d')}원)→{ratio_amt71:.1f}%")
                                if warns71:
                                    mr_warn71 = f"\n⚠ 시장비율({mr71_ratio:.0f}%) 초과: {', '.join(warns71)}"
                    except Exception as e_mr71:
                        print(f"[menuNum=71] market_ratio 체크 오류: {e_mr71}")

                    selected_str = ", ".join(g_selected_accounts) if g_selected_accounts else "현재계좌"
                    preview_text = (
                        "[선택계좌: " + selected_str + "]\n"
                        "[" + company + "(<code>" + code + "</code>)]\n"
                        "매수가: " + format(buy_price_71, ',d') + "원 | 이탈가: " + format(loss_price_71, ',d') + "원 | 손절율: " + str(loss_rate_71) + "%\n"
                        "─────────────────\n"
                        "  손절금액 기준\n"
                        "  매수금액: " + format(loss_buy_amt_71, ',d') + "원 | 매수량: " + format(loss_buy_qty_71, ',d') + "주 | 손실금액: " + format(item_loss_sum_71, ',d') + "원\n"
                        "─────────────────\n"
                        "  매수금액 기준\n"
                        "  매수금액: " + format(amt_buy_amt_71, ',d') + "원 | 매수량: " + format(amt_buy_qty_71, ',d') + "주 | 손실금액: " + format(amt_item_loss_71, ',d') + "원"
                        + short_sec_71
                        + stock_info_str
                        + mr_warn71
                    )
                    button_list = build_button(["손절금액", "매수금액"] + (["단기시장"] if short_qty_71 > 0 else []) + ["다시계산", "취소"], "trail71")
                    show_markup = InlineKeyboardMarkup(build_menu(button_list, 2))
                    context.bot.send_message(chat_id=user_id, text=preview_text, reply_markup=show_markup, parse_mode='HTML')
                    
                    try:
                        c71 = get_conn()
                        with c71.cursor() as cur71:
                            cur71.execute(
                                """UPDATE public."interestItem_interest_item"
                                   SET proc_yn = 'N', last_chg_date = now()
                                   WHERE code = %s AND proc_yn = 'Y'
                                   AND acct_no IN (SELECT acct_no FROM public."stockAccount_stock_account" WHERE nick_name = 'phills2')""",
                                (code,)
                            )
                        c71.commit()
                    except Exception as e71:
                        print(f"[menuNum=71] interestItem proc_yn 업데이트 오류: {e71}")

        elif menuNum == '72':
            val_text = user_text.split(',', 4)
            if val_text[4] == '0':
                initMenuNum()
                context.bot.send_message(chat_id=user_id, text="취소하였습니다.")
                return
            initMenuNum()
            
            if len(val_text) < 4 or not val_text[1].isdecimal() or not val_text[2].isdecimal() or not val_text[3].isdecimal() or not val_text[4].isdigit() or not (1 <= int(val_text[4]) <= 100):
                context.bot.send_message(chat_id=user_id, text="[" + company + "] 이탈가(현재가:0), 목표가(보유단가5% 또는 현재가5%:0), 최종이탈가(저가:0), 매도비율(취소:0) 미존재 또는 부적합")
                return

            trail_plan = str(int(val_text[4]))
            stop_price = int(stck_prpr) if val_text[1].strip() == '0' else int(val_text[1].strip())
            stop_price = round_to_valid_price(stop_price, get_tick_size(stop_price))
            # 목표가: 0 입력 시 계좌별로 보유단가 5% 상승(보유단가 미존재 시 현재가 5% 상승), 이후 계좌별 처리부에서 산정/검증
            target_auto = val_text[2].strip() == '0'
            target_in = int(val_text[2].strip())
            exit_price = int(stck_lwpr) if val_text[3].strip() == '0' else int(val_text[3].strip())
            exit_price = round_to_valid_price(exit_price, get_tick_size(exit_price))
            if stop_price < exit_price:
                context.bot.send_message(chat_id=user_id, text="이탈가(" + format(stop_price, ',d') + ")가 최종이탈가(" + format(exit_price, ',d') + ") 미만입니다.")
            else:  

                year_day = datetime.now().strftime("%Y%m%d")                                                # 날짜-8자리(YYYYMMDD, 현재일자:0)
                hour_minute = datetime.now().strftime('%H%M%S')                                             # 시간-6자리(HHMMSS, 현재일시:0)
                sell_rate = int(val_text[4])
                tbl72 = trail_table_name()

                target_nicks = g_selected_accounts if g_selected_accounts else [None]

                def process_nick_72(nick, t_acct_no, t_access_token, t_app_key, t_app_secret):
                    # 계좌잔고 조회
                    c = stock_balance(t_access_token, t_app_key, t_app_secret, t_acct_no, "")

                    hold_price = 0
                    hldg_qty = 0
                    hold_amt = 0

                    for i, _ in enumerate(c.index):
                        if code == c['pdno'][i]:
                            hold_price = float(c['pchs_avg_pric'][i])
                            hldg_qty = int(c['hldg_qty'][i])
                            hold_amt = int(c['pchs_amt'][i])

                    # 매매추적 보유가, 보유수량, 추적유형 조회 (스레드별 별도 DB 연결)
                    thread_conn = db.connect(conn_string)
                    try:
                        sell_qty = int(hldg_qty * sell_rate * 0.01)

                        if sell_qty > 0:
                            try:
                                # 목표가 산정 (0 입력: 보유단가 존재 시 보유단가 5% 상승, 미존재 시 현재가 5% 상승)
                                if target_auto:
                                    target_base = hold_price if hold_price > 0 else int(stck_prpr)
                                    target_price = int(target_base + target_base * 0.05)
                                else:
                                    target_price = target_in
                                target_price = round_to_valid_price(target_price, get_tick_size(target_price))

                                if target_price <= stop_price:
                                    context.bot.send_message(chat_id=user_id, text="-"+ nick +"-[" + company + "] 목표가(" + format(target_price, ',d') + ")가 이탈가(" + format(stop_price, ',d') + ") 이하입니다.")
                                    return
                                if target_price <= exit_price:
                                    context.bot.send_message(chat_id=user_id, text="-"+ nick +"-[" + company + "] 목표가(" + format(target_price, ',d') + ")가 최종이탈가(" + format(exit_price, ',d') + ") 이하입니다.")
                                    return

                                with thread_conn.cursor() as cur:

                                    # 보유가
                                    base_price = int(hold_price)
                                    # 보유량 (신규 매수 시 hldg_qty=0이므로 fallback 없이 그대로 사용)
                                    base_qty = hldg_qty
                                    # 보유금액 (신규 매수 시 hold_amt=0이므로 fallback 없이 그대로 사용)
                                    base_amt = hold_amt
                                    
                                    sell_amt = int(target_price * sell_qty)
                                    loss_amt = int((base_price - exit_price) * hldg_qty)

                                    merge_query = f"""
                                        WITH ins AS (
                                            INSERT INTO {tbl72} (
                                                acct_no,
                                                code,
                                                name,
                                                trail_day,
                                                trail_dtm,
                                                trail_tp,
                                                stop_price,
                                                target_price,
                                                trail_plan,
                                                basic_price,
                                                basic_qty,
                                                basic_amt,
                                                proc_min,
                                                trade_tp,
                                                exit_price,
                                                loss_amt,
                                                crt_dt,
                                                mod_dt
                                            )
                                            SELECT
                                                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
                                            RETURNING 1 AS flag
                                        )
                                        SELECT flag FROM ins;
                                        """
                                    cur.execute(merge_query, (
                                        t_acct_no, code, company, year_day, hour_minute, "1", stop_price, target_price, trail_plan, base_price, base_qty, base_amt, hour_minute, 'M', exit_price, loss_amt, datetime.now(), datetime.now()
                                    ))
                                    was_updated = cur.fetchone() is not None
                                    thread_conn.commit()

                                    if was_updated:
                                        context.bot.send_message(chat_id=user_id, text="-"+ nick +"-[" + company + "{<code>"+code+"</code>}] 보유가 : " + format(base_price, ',d') + "원, 보유량 : " + format(base_qty, ',d') + "주, 보유금액 : " + format(base_amt, ',d') + "원, 목표가 : " + format(target_price, ',d') + "원, 매도량 : " + format(sell_qty, ',d') + "주, 매도금액 : " + format(sell_amt, ',d') + "원, 이탈가 : " + format(stop_price, ',d') + "원, 최종이탈가 : " + format(exit_price, ',d') + "원, 손실금액 : " + format(loss_amt, ',d') + "원 매매추적 처리", parse_mode='HTML')
                                    else:
                                        context.bot.send_message(chat_id=user_id, text="-"+ nick +"-[" + company + "] 목표가 : " + format(target_price, ',d') + "원, 매도량 : " + format(sell_qty, ',d') + "주, 매도금액 : " + format(sell_amt, ',d') + "원, 이탈가 : " + format(stop_price, ',d') + "원, 최종이탈가 : " + format(exit_price, ',d') + "원, 손실금액 : " + format(loss_amt, ',d') + "원 매매추적 미처리")
                            
                            except Exception as e:
                                thread_conn.rollback()
                                print(f"Error 발생: {e}")
                                context.bot.send_message(chat_id=user_id, text=f"-{nick}- 처리 중 오류가 발생했습니다: {e}")   

                        else:
                            context.bot.send_message(chat_id=user_id, text="-"+ nick +"-[" + company + "] 보유수량 부족 미처리")                                                                     

                    finally:
                        thread_conn.close()

                threads_72 = []
                for nick in target_nicks:
                    if nick is not None:
                        ac = account(nick)
                        t_acct_no = ac['acct_no']
                        t_access_token = ac['access_token']
                        t_app_key = ac['app_key']
                        t_app_secret = ac['app_secret']
                    else:
                        t_acct_no = acct_no
                        t_access_token = access_token
                        t_app_key = app_key
                        t_app_secret = app_secret
                    t = threading.Thread(target=process_nick_72, args=(nick if nick is not None else arguments[1], t_acct_no, t_access_token, t_app_key, t_app_secret))
                    threads_72.append(t)
                    t.start()
                for t in threads_72:
                    t.join()

        elif menuNum == 'SPB':
            # 입력: 종목명(종목코드), 전체 매수금액, 분할 횟수
            sp_is_buy_in = True
            parts_sp = [x.strip() for x in user_text.split(',')]
            sp_val_ok = len(parts_sp) >= 3 and parts_sp[1].isdecimal() and parts_sp[2].isdecimal()
            sp_val = int(parts_sp[1]) if sp_val_ok else 0
            sp_cnt = int(parts_sp[2]) if sp_val_ok else 0
            if (not sp_val_ok or not (2 <= sp_cnt <= 20)
                    or (sp_is_buy_in and sp_val <= 0) or (not sp_is_buy_in and not (1 <= sp_val <= 100))):
                context.bot.send_message(chat_id=user_id, text=(
                    "[" + company + "] 입력 형식 오류 — 종목명(종목코드), "
                    + ("전체 매수금액(원), " if sp_is_buy_in else "전체 매도비율(1~100), ")
                    + "분할 횟수(2~20)"))
            else:
                sp_menu = "SPB" if sp_is_buy_in else "SPS"
                initMenuNum()
                g_split_code = code
                g_split_company = company
                g_split_total = sp_val
                g_split_count = sp_cnt
                g_selected_accounts.clear()
                show_account_selection_keyboard(None, sp_menu, send_new=True, chat_id=user_id, bot=context.bot)

        elif menuNum == '73':
            # 입력: 종목코드(종목명), 매수가(현재가:0), 이탈가(저가:0), 손절금액(제안:0)
            # initMenuNum() 은 미리보기 전송이 확정된 시점에만 호출 → 검증 실패 시 재입력 가능
            parts73 = user_text.split(',', 3)
            if (len(parts73) < 2 or not parts73[1].strip().isdecimal()
                    or (len(parts73) >= 4 and parts73[3].strip() != '' and not parts73[3].strip().isdecimal())):
                context.bot.send_message(chat_id=user_id, text="[" + company + "] 매수가(현재가:0) 또는 손절금액(제안:0) 미존재 또는 부적합")
            else:
                buy_price_73 = int(stck_prpr) if parts73[1].strip() == '0' else int(parts73[1].strip())
                buy_price_73 = round_to_valid_price(buy_price_73, get_tick_size(buy_price_73))
                global g_trail73_market
                g_trail73_market = is_market_input(parts73[1])   # 동시호가 시간대 0 입력시 시장가(수량 산정은 현재가 기준)

                # 이탈가 : 미입력 또는 0 → 금일 저가, 매수금액 : 시장비율 기반 제안값 자동 적용
                if len(parts73) >= 3 and parts73[2].strip().isdecimal() and parts73[2].strip() != '0':
                    loss_price_73 = int(parts73[2].strip())
                else:
                    loss_price_73 = int(stck_lwpr)
                loss_price_73 = round_to_valid_price(loss_price_73, get_tick_size(loss_price_73))
                input_buy_amt_73 = suggest_buy_amt    # 제안 매수금액
                # 손절금액 : 미입력 또는 0 → 제안 손절금액
                if len(parts73) >= 4 and parts73[3].strip().isdecimal() and int(parts73[3].strip()) > 0:
                    item_loss_sum_73 = int(parts73[3].strip())
                    loss_src_73 = "입력"
                else:
                    item_loss_sum_73 = _suggest_loss
                    loss_src_73 = "제안"

                # 매수가-이탈가 최소 간격 (틱, 또는 매수가의 0.5% 중 큰 값) → 매수량 폭증 방지
                min_gap_73 = max(get_tick_size(buy_price_73), int(buy_price_73 * 0.005))

                if buy_price_73 <= loss_price_73:
                    context.bot.send_message(chat_id=user_id, text="[" + company + "] 매수가(" + format(buy_price_73, ',d') + ")가 이탈가(" + format(loss_price_73, ',d') + ") 이하입니다.")
                elif (buy_price_73 - loss_price_73) < min_gap_73:
                    context.bot.send_message(chat_id=user_id, text="[" + company + "] 매수가(" + format(buy_price_73, ',d') + ")와 이탈가(" + format(loss_price_73, ',d') + ") 차이가 너무 작습니다. 이탈가를 다시 지정하세요.")
                else:
                    initMenuNum()
                    # 공통 손절율
                    loss_rate_73 = round((100 - (loss_price_73 / buy_price_73) * 100) * -1, 2)

                    # ① 손절금액 기준
                    loss_buy_qty_73 = int(round(item_loss_sum_73 / (buy_price_73 - loss_price_73)))
                    loss_buy_amt_73 = buy_price_73 * loss_buy_qty_73

                    # ② 매수금액 기준
                    amt_buy_qty_73 = int(round(input_buy_amt_73 / buy_price_73))
                    amt_buy_amt_73 = buy_price_73 * amt_buy_qty_73
                    amt_item_loss_73 = (buy_price_73 - loss_price_73) * amt_buy_qty_73

                    # 진행 콜백에서 사용할 전역 상태 저장
                    global g_trail73_code, g_trail73_company, g_trail73_buy_price, g_trail73_loss_price
                    global g_trail73_item_loss_sum, g_trail73_buy_qty, g_trail73_buy_amt
                    global g_trail73_year_day, g_trail73_hour_minute
                    global g_trail73_loss_buy_qty, g_trail73_loss_buy_amt
                    global g_trail73_amt_buy_qty, g_trail73_amt_buy_amt, g_trail73_short_buy_qty
                    short_sec_73, short_qty_73 = build_short_market_section(buy_price_73, loss_price_73, suggest_short_amt, short_label)
                    g_trail73_short_buy_qty = short_qty_73
                    g_trail73_code = code
                    g_trail73_company = company
                    g_trail73_buy_price = buy_price_73
                    g_trail73_loss_price = loss_price_73
                    g_trail73_item_loss_sum = item_loss_sum_73
                    g_trail73_buy_qty = 0
                    g_trail73_buy_amt = 0
                    g_trail73_loss_buy_qty = loss_buy_qty_73
                    g_trail73_loss_buy_amt = loss_buy_amt_73
                    g_trail73_amt_buy_qty = amt_buy_qty_73
                    g_trail73_amt_buy_amt = amt_buy_amt_73
                    g_trail73_year_day = datetime.now().strftime("%Y%m%d")
                    g_trail73_hour_minute = datetime.now().strftime('%H%M%S')

                    selected_str = ", ".join(g_selected_accounts) if g_selected_accounts else "현재계좌"
                    preview_text = (
                        "[선택계좌: " + selected_str + "]\n"
                        "[" + company + "(<code>" + code + "</code>)]\n"
                        "매수가: " + format(buy_price_73, ',d') + "원 | 이탈가: " + format(loss_price_73, ',d') + "원 | 손절율: " + str(loss_rate_73) + "%\n"
                        "─────────────────\n"
                        "  손절금액 기준 (" + loss_src_73 + ": " + format(item_loss_sum_73, ',d') + "원)\n"
                        "  매수금액: " + format(loss_buy_amt_73, ',d') + "원 | 매수량: " + format(loss_buy_qty_73, ',d') + "주 | 손실금액: " + format(item_loss_sum_73, ',d') + "원\n"
                        "─────────────────\n"
                        "  매수금액 기준 (제안: " + format(input_buy_amt_73, ',d') + "원)\n"
                        "  매수금액: " + format(amt_buy_amt_73, ',d') + "원 | 매수량: " + format(amt_buy_qty_73, ',d') + "주 | 손실금액: " + format(amt_item_loss_73, ',d') + "원"
                        + short_sec_73
                        + stock_info_str
                    )
                    button_list = build_button(["손절금액", "매수금액"] + (["단기시장"] if short_qty_73 > 0 else []) + ["다시계산", "취소"], "trail73")
                    show_markup = InlineKeyboardMarkup(build_menu(button_list, 2))
                    context.bot.send_message(chat_id=user_id, text=preview_text, reply_markup=show_markup, parse_mode='HTML')

# 텔레그램봇 응답 처리
dispatcher.add_handler(MessageHandler(Filters.text & ~Filters.command, echo))
dispatcher.add_handler(CommandHandler("start", start))

# 텔레그램봇 polling
updater.start_polling()
