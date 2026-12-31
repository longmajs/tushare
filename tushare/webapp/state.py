# -*- coding:utf-8 -*-
"""
Streamlit Web App - Shared State and Cached Data Loaders
"""
import streamlit as st
import pandas as pd
import tushare as ts
import logging
from pypinyin import lazy_pinyin

logger = logging.getLogger(__name__)

# Session state keys
SELECTED_CODE = 'selected_code'
SELECTED_NAME = 'selected_name'
KLINE_DATA = 'kline_data'
STOCK_BASICS = 'stock_basics'
REALTIME_QUOTES = 'realtime_quotes'
SIGNAL_RESULT = 'signal_result'
BACKTEST_RESULT = 'backtest_result'
SIGNAL_TYPE = 'signal_type'
SIGNAL_PARAMS = 'signal_params'
MONITOR_ACTIVE = 'monitor_active'
MONITOR_CODES = 'monitor_codes'
REFRESH_INTERVAL = 'refresh_interval'
STOCK_SEARCH_CACHE = 'stock_search_cache'
DATA_SOURCE = 'data_source'


def init_session_state():
    """Initialize default values for session state."""
    defaults = {
        SELECTED_CODE: '600519',
        SELECTED_NAME: '贵州茅台',
        KLINE_DATA: None,
        STOCK_BASICS: None,
        REALTIME_QUOTES: None,
        SIGNAL_RESULT: None,
        BACKTEST_RESULT: None,
        SIGNAL_TYPE: None,
        SIGNAL_PARAMS: None,
        MONITOR_ACTIVE: False,
        MONITOR_CODES: [],
        REFRESH_INTERVAL: 10,
        STOCK_SEARCH_CACHE: None,
        DATA_SOURCE: 'auto',
    }
    for key, value in defaults.items():
        if key not in st.session_state:
            st.session_state[key] = value


def update_selected_stock(code, name=None):
    """Update selected stock code and clear stale data."""
    st.session_state[SELECTED_CODE] = code
    if name:
        st.session_state[SELECTED_NAME] = name
    # Clear stale data that depends on the stock
    st.session_state[KLINE_DATA] = None
    st.session_state[SIGNAL_RESULT] = None
    st.session_state[BACKTEST_RESULT] = None


@st.cache_data(ttl=300, show_spinner="正在加载 K 线数据...")
def fetch_kline(code, start='', end='', ktype='D', autype='qfq', source='auto'):
    """Fetch K-line data with caching.

    Parameters
    ----------
    code : str
        Stock code (e.g., '600519')
    start : str
        Start date (YYYY-MM-DD)
    end : str
        End date (YYYY-MM-DD)
    ktype : str
        K-line type: 'D', 'W', 'M', '5', '15', '30', '60'
    autype : str
        Adjustment type: 'qfq', 'hfq', None
    source : str
        Data source: 'auto', 'tencent', 'tdx'

    Returns
    -------
    DataFrame
        K-line data or empty DataFrame on failure
    """
    try:
        df = ts.get_k_data(code, start=start, end=end, ktype=ktype, autype=autype, source=source)
        if df is None or df.empty:
            return pd.DataFrame()
        return df
    except Exception as e:
        logger.warning(f"fetch_kline failed for {code} (source={source}): {e}")
        return pd.DataFrame()


@st.cache_data(ttl=3600, show_spinner="正在获取股票基本信息...")
def fetch_stock_basics():
    """Fetch stock basics with caching.

    Returns
    -------
    DataFrame
        Stock basics or empty DataFrame on failure
    """
    try:
        df = ts.get_stock_basics()
        if df is None or df.empty:
            return pd.DataFrame()
        if 'code' not in df.columns and df.index.name == 'code':
            df = df.reset_index()
        return df
    except Exception as e:
        logger.warning(f"fetch_stock_basics failed: {e}")
        return pd.DataFrame()


@st.cache_data(ttl=3600, show_spinner="正在获取盈利数据...")
def fetch_profit_data(year, quarter):
    """Fetch profit data with caching.

    Parameters
    ----------
    year : int
        Year (e.g., 2023)
    quarter : int
        Quarter (1, 2, 3, 4)

    Returns
    -------
    DataFrame
        Profit data or empty DataFrame on failure
    """
    try:
        df = ts.get_profit_data(year, quarter)
        if df is None or df.empty:
            return pd.DataFrame()
        return df
    except Exception as e:
        logger.warning(f"fetch_profit_data failed: {e}")
        return pd.DataFrame()


@st.cache_data(ttl=3600, show_spinner="正在获取成长数据...")
def fetch_growth_data(year, quarter):
    """Fetch growth data with caching.

    Parameters
    ----------
    year : int
        Year (e.g., 2023)
    quarter : int
        Quarter (1, 2, 3, 4)

    Returns
    -------
    DataFrame
        Growth data or empty DataFrame on failure
    """
    try:
        df = ts.get_growth_data(year, quarter)
        if df is None or df.empty:
            return pd.DataFrame()
        return df
    except Exception as e:
        logger.warning(f"fetch_growth_data failed: {e}")
        return pd.DataFrame()


@st.cache_data(ttl=3600, show_spinner="正在获取行业分类...")
def fetch_industry_classified(standard='sina'):
    """Fetch industry classification with caching.

    Parameters
    ----------
    standard : str
        Standard: 'sina' or 'sw'

    Returns
    -------
    DataFrame
        Industry classification or empty DataFrame on failure
    """
    try:
        df = ts.get_industry_classified(standard=standard)
        if df is None or df.empty:
            return pd.DataFrame()
        return df
    except Exception as e:
        logger.warning(f"fetch_industry_classified failed: {e}")
        return pd.DataFrame()


@st.cache_data(ttl=10, show_spinner="正在获取实时行情...")
def fetch_realtime_quotes(symbols, source='auto'):
    """Fetch real-time quotes with short TTL.

    Parameters
    ----------
    symbols : str or list
        Single code or list of codes
    source : str
        Data source: 'auto', 'sina', 'tdx'

    Returns
    -------
    DataFrame
        Real-time quotes or empty DataFrame on failure
    """
    try:
        if isinstance(symbols, list):
            symbols = ','.join(symbols)
        df = ts.get_realtime_quotes(symbols, source=source)
        if df is None or df.empty:
            return pd.DataFrame()
        return df
    except Exception as e:
        logger.warning(f"fetch_realtime_quotes failed (source={source}): {e}")
        return pd.DataFrame()


def get_or_fetch_kline(code, start='', end='', ktype='D', source=None):
    """Get or fetch K-line data, storing in session state.

    Parameters
    ----------
    code : str
        Stock code
    start : str
        Start date
    end : str
        End date
    ktype : str
        K-line type
    source : str or None
        Data source; defaults to session state DATA_SOURCE

    Returns
    -------
    DataFrame or None
        K-line data or None on failure
    """
    if source is None:
        source = st.session_state.get(DATA_SOURCE, 'auto')
    df = fetch_kline(code, start=start, end=end, ktype=ktype, source=source)
    if df.empty:
        return None
    st.session_state[KLINE_DATA] = df
    return df


def get_stock_name(code):
    """Get stock name from code using search cache or realtime quotes.

    Parameters
    ----------
    code : str
        Stock code

    Returns
    -------
    str
        Stock name or code if not found
    """
    # Try search cache first
    cache = st.session_state.get(STOCK_SEARCH_CACHE)
    if cache is not None and not cache.empty:
        match = cache[cache['code'] == code]
        if not match.empty:
            return match.iloc[0]['name']

    # Try stock basics
    basics = st.session_state.get(STOCK_BASICS)
    if basics is None:
        basics = fetch_stock_basics()
        if not basics.empty:
            st.session_state[STOCK_BASICS] = basics

    if basics is not None and not basics.empty:
        match = basics[basics['code'] == code]
        if not match.empty:
            return match.iloc[0]['name']

    # Fallback: single realtime quote
    try:
        df = ts.get_realtime_quotes(code)
        if df is not None and not df.empty and 'name' in df.columns:
            name = df.iloc[0]['name']
            if name and name.strip():
                return name.strip()
    except Exception:
        pass

    return code


def _get_pinyin_initials(name):
    """Get pinyin initials from Chinese name using pypinyin.

    Parameters
    ----------
    name : str
        Chinese stock name

    Returns
    -------
    str
        Pinyin initials (lowercase), e.g., '贵州茅台' -> 'gzmt'
    """
    try:
        pinyins = lazy_pinyin(name)
        return ''.join(p[0] for p in pinyins if p)
    except Exception:
        return ''


@st.cache_data(ttl=86400, show_spinner="正在构建股票搜索索引...")
def build_stock_search_cache():
    """Build search cache with code, name, and pinyin initials.

    Tries multiple data sources in order:
    1. get_stock_basics()
    2. get_today_all() (market snapshot)
    3. Batch get_realtime_quotes() for all A-share code ranges

    Returns
    -------
    DataFrame
        DataFrame with columns: code, name, initials
    """
    code_name_df = pd.DataFrame()

    # Strategy 1: stock basics
    try:
        basics = ts.get_stock_basics()
        if basics is not None and not basics.empty:
            if 'code' not in basics.columns and basics.index.name == 'code':
                basics = basics.reset_index()
            code_name_df = basics[['code', 'name']].copy()
    except Exception:
        pass

    # Strategy 2: today_all (market snapshot)
    if code_name_df.empty:
        try:
            today = ts.get_today_all()
            if today is not None and not today.empty:
                code_name_df = today[['code', 'name']].drop_duplicates().copy()
        except Exception:
            pass

    # Strategy 3: batch realtime quotes for all SH/SZ code ranges
    if code_name_df.empty:
        logger.info("Falling back to batch realtime quotes for search cache")
        all_rows = []
        # SH: 600000-605999, SZ: 000001-003999, 300001-301999, 002001-003000
        sh_codes = [f'{i:06d}' for i in range(600000, 606000)]
        sz_codes = [f'{i:06d}' for i in range(1, 5000)]
        sz_codes += [f'{i:06d}' for i in range(20001, 31000)]  # 002xxx, 003xxx
        sz_codes += [f'{i:06d}' for i in range(300001, 302000)]  # 300xxx, 301xxx
        all_codes = sh_codes + sz_codes

        # Fetch in batches of 50
        for i in range(0, len(all_codes), 50):
            batch = all_codes[i:i+50]
            try:
                df = ts.get_realtime_quotes(batch)
                if df is not None and not df.empty:
                    valid = df[df['name'] != ''].copy()
                    if not valid.empty:
                        all_rows.append(valid[['code', 'name']])
            except Exception:
                continue
            # Log progress every 500 stocks
            if (i // 50) % 10 == 0:
                logger.info(f"  Fetched {min(i+50, len(all_codes))}/{len(all_codes)} stocks...")

        if all_rows:
            code_name_df = pd.concat(all_rows, ignore_index=True).drop_duplicates()
            logger.info(f"Loaded {len(code_name_df)} stocks from realtime quotes")

    if code_name_df.empty:
        return None

    # Build pinyin initials
    cache = code_name_df[['code', 'name']].copy()
    cache = cache.dropna(subset=['name'])
    cache = cache[cache['name'].str.strip() != ''].reset_index(drop=True)
    cache['initials'] = cache['name'].apply(_get_pinyin_initials)

    return cache


def search_stocks(query):
    """Search stocks by code, name, or pinyin initials.

    Parameters
    ----------
    query : str
        Search query (code, name characters, or pinyin initials)

    Returns
    -------
    DataFrame
        Matching stocks with code, name columns
    """
    if not query:
        return pd.DataFrame()

    cache = st.session_state.get(STOCK_SEARCH_CACHE)
    if cache is None:
        cache = build_stock_search_cache()
        st.session_state[STOCK_SEARCH_CACHE] = cache

    if cache is None or cache.empty:
        return pd.DataFrame()

    query = query.strip().lower()

    # Search by code (exact or partial match)
    code_match = cache[cache['code'].str.contains(query, na=False)]

    # Search by pinyin initials
    initial_match = cache[cache['initials'].str.contains(query, na=False)]

    # Search by name characters
    name_match = cache[cache['name'].str.contains(query, na=False)]

    # Combine results, remove duplicates
    result = pd.concat([code_match, initial_match, name_match]).drop_duplicates()

    return result[['code', 'name']].sort_values('code')
