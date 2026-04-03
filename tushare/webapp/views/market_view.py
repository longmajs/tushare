# -*- coding:utf-8 -*-
"""
Page 1: 行情查看 - Market View
K-line charts and multi-stock comparison.
"""
import streamlit as st
import pandas as pd
from datetime import datetime, timedelta
from tushare.webapp.state import fetch_kline, get_or_fetch_kline, DATA_SOURCE
from tushare.webapp.charts import build_candlestick, build_compare_chart

KTYPE_OPTIONS = {
    '日 K': 'D',
    '周 K': 'W',
    '月 K': 'M',
    '5 分钟': '5',
    '15 分钟': '15',
    '30 分钟': '30',
    '60 分钟': '60',
}


def render():
    """Render the market view page."""
    code = st.session_state.get('selected_code', '600519')
    name = st.session_state.get('selected_name', '')

    st.header(f"行情查看 - {code} {name}")

    tab1, tab2 = st.tabs(["K 线图", "多股对比"])

    with tab1:
        _render_kline_tab(code)

    with tab2:
        _render_compare_tab()


def _render_kline_tab(code):
    """Render the K-line chart tab."""
    col1, col2, col3, col4 = st.columns([2, 2, 2, 3])

    with col1:
        default_start = datetime.now() - timedelta(days=365)
        start_date = st.date_input(
            "开始日期",
            value=default_start,
            key="kline_start"
        )

    with col2:
        end_date = st.date_input(
            "结束日期",
            value=datetime.now(),
            key="kline_end"
        )

    with col3:
        ktype_label = st.selectbox(
            "K 线类型",
            list(KTYPE_OPTIONS.keys()),
            index=0,
            key="kline_type"
        )
        ktype = KTYPE_OPTIONS[ktype_label]

    with col4:
        ma_choices = st.multiselect(
            "均线",
            [5, 10, 20, 30, 60],
            default=[5, 20],
            key="kline_ma"
        )

    if st.button("查询", key="kline_fetch", type="primary"):
        start_str = start_date.strftime('%Y-%m-%d')
        end_str = end_date.strftime('%Y-%m-%d')

        df = get_or_fetch_kline(code, start=start_str, end=end_str, ktype=ktype)

        if df is None or df.empty:
            st.warning("未获取到数据，请检查股票代码和日期范围")
            return

        # Ensure numeric columns
        for col in ['open', 'high', 'low', 'close', 'volume']:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors='coerce')

        st.session_state['kline_data'] = df

    # Display chart from session state
    df = st.session_state.get('kline_data')
    if df is not None and not df.empty:
        title = f"{code} {ktype_label}"
        fig = build_candlestick(df, title=title, ma_periods=ma_choices, volume=True)
        st.plotly_chart(fig, use_container_width=True)

        with st.expander("原始数据"):
            st.dataframe(df, use_container_width=True)
    else:
        st.info("请点击「查询」获取 K 线数据")


def _render_compare_tab():
    """Render the multi-stock comparison tab."""
    col1, col2 = st.columns([3, 1])

    with col1:
        codes_input = st.text_input(
            "对比股票代码",
            value="600519,000858,601318",
            help="用逗号分隔多个股票代码",
            key="compare_codes"
        )

    with col2:
        normalize = st.checkbox("归一化对比", value=True, key="compare_normalize")

    col3, col4 = st.columns(2)
    with col3:
        default_start = datetime.now() - timedelta(days=365)
        compare_start = st.date_input(
            "开始日期",
            value=default_start,
            key="compare_start"
        )
    with col4:
        compare_end = st.date_input(
            "结束日期",
            value=datetime.now(),
            key="compare_end"
        )

    if st.button("加载对比", key="compare_fetch", type="primary"):
        codes = [c.strip() for c in codes_input.split(',') if c.strip()]
        if len(codes) < 2:
            st.warning("请输入至少 2 个股票代码")
            return

        data_dict = {}
        start_str = compare_start.strftime('%Y-%m-%d')
        end_str = compare_end.strftime('%Y-%m-%d')

        progress = st.progress(0)
        for i, c in enumerate(codes):
            df = fetch_kline(c, start=start_str, end=end_str, source=st.session_state.get(DATA_SOURCE, 'auto'))
            if not df.empty:
                for col in ['close']:
                    df[col] = pd.to_numeric(df[col], errors='coerce')
                data_dict[c] = df
            progress.progress((i + 1) / len(codes))
        progress.empty()

        if len(data_dict) < 2:
            st.warning("获取到的有效数据不足 2 只，请检查股票代码")
            return

        st.session_state['compare_data'] = data_dict

    # Display comparison chart
    data_dict = st.session_state.get('compare_data')
    if data_dict:
        fig = build_compare_chart(data_dict, normalize=normalize)
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("请输入股票代码并点击「加载对比」")
