"""Tushare collection topics and their request parameters."""

from datetime import date, timedelta
from typing import Callable, NamedTuple


class Topic(NamedTuple):
    table: str
    fields: str
    keys: str
    requests: Callable
    page_size: int = 1000
    dated: bool = True


def _stock_basic_requests(start, end, codes):
    # List each status explicitly to include suspended and delisted stocks.
    for status in ("L", "D", "P"):
        if codes:
            for code in codes:
                yield {"ts_code": code, "list_status": status}
        else:
            for exchange in ("SSE", "SZSE", "BSE"):
                yield {"exchange": exchange, "list_status": status}


def _index_member_all_requests(start, end, codes):
    # Tushare defaults to current memberships. Request historical records as well.
    for is_new in ("N", "Y"):
        if codes:
            for code in codes:
                yield {"ts_code": code, "is_new": is_new}
        else:
            yield {"is_new": is_new}


def _trade_cal_requests(start, end, codes):
    if codes:
        raise ValueError("trade_cal 按交易所采集，不接受 --codes")
    while start <= end:
        stop = min(end, date(start.year, 12, 31))
        for exchange in ("SSE", "SZSE"):
            yield {
                "exchange": exchange,
                "start_date": start.strftime("%Y%m%d"),
                "end_date": stop.strftime("%Y%m%d"),
            }
        if stop == end:
            return
        start = stop + timedelta(days=1)


def _daily_requests(start, end, codes):
    while start <= end:
        day = start.strftime("%Y%m%d")
        if codes:
            for code in codes:
                yield {"trade_date": day, "ts_code": code}
        else:
            yield {"trade_date": day}
        if start == end:
            return
        start += timedelta(days=1)


TOPICS = {
    "stock_basic": Topic(
        "ts_basic_stock_list",
        "ts_code,symbol,name,area,industry,fullname,enname,cnspell,market,"
        "exchange,curr_type,list_status,list_date,delist_date,is_hs",
        "ts_code",
        _stock_basic_requests,
        page_size=0,
        dated=False,
    ),
    "trade_cal": Topic(
        "ts_basic_trade_cal",
        "exchange,cal_date,is_open,pretrade_date",
        "exchange,cal_date",
        _trade_cal_requests,
        page_size=0,
    ),
    "stock_st": Topic(
        "ts_basic_stock_st",
        "ts_code,name,trade_date,type,type_name",
        "ts_code,trade_date",
        _daily_requests,
    ),
    "daily": Topic(
        "ts_quotation_daily",
        "ts_code,trade_date,open,close,high,low,pre_close,change,pct_chg,vol,amount",
        "ts_code,trade_date",
        _daily_requests,
        page_size=6000,
    ),
    "daily_basic": Topic(
        "ts_quotation_daily_basic",
        "ts_code,trade_date,close,turnover_rate,turnover_rate_f,volume_ratio,"
        "pe,pe_ttm,pb,ps,ps_ttm,dv_ratio,dv_ttm,total_share,float_share,"
        "free_share,total_mv,circ_mv",
        "ts_code,trade_date",
        _daily_requests,
        page_size=6000,
    ),
    "adj_factor": Topic(
        "ts_quotation_adj_factor",
        "ts_code,trade_date,adj_factor",
        "ts_code,trade_date",
        _daily_requests,
    ),
    "stk_limit": Topic(
        "ts_quotation_stk_limit",
        "ts_code,trade_date,pre_close,up_limit,down_limit",
        "ts_code,trade_date",
        _daily_requests,
    ),
    "moneyflow": Topic(
        "ts_quotation_moneyflow",
        "ts_code,trade_date,buy_sm_vol,buy_sm_amount,sell_sm_vol,sell_sm_amount,"
        "buy_md_vol,buy_md_amount,sell_md_vol,sell_md_amount,buy_lg_vol,"
        "buy_lg_amount,sell_lg_vol,sell_lg_amount,buy_elg_vol,buy_elg_amount,"
        "sell_elg_vol,sell_elg_amount,net_mf_vol,net_mf_amount",
        "ts_code,trade_date",
        _daily_requests,
        page_size=6000,
    ),
    "suspend_d": Topic(
        "ts_quotation_suspend_d",
        "ts_code,trade_date,suspend_timing,suspend_type",
        "ts_code,trade_date,suspend_type,suspend_timing",
        _daily_requests,
    ),
    "index_member_all": Topic(
        "ts_idx_index_member_all",
        "l1_code,l1_name,l2_code,l2_name,l3_code,l3_name,ts_code,name,in_date,out_date,is_new",
        "ts_code,l3_code,in_date",
        _index_member_all_requests,
        page_size=2000,
        dated=False,
    ),
}
