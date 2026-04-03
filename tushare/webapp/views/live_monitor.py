# -*- coding:utf-8 -*-
"""
Page 5: 实时监控 - Live Monitor
Auto-refreshing real-time quotes dashboard.
"""
import streamlit as st
import pandas as pd
import time
import plotly.graph_objects as go
from tushare.webapp.state import fetch_realtime_quotes, DATA_SOURCE


def render():
    """Render the live monitor page."""
    st.header("实时监控")

    # Controls
    col1, col2, col3 = st.columns([3, 1, 2])

    with col1:
        codes_input = st.text_area(
            "监控股票列表",
            value=st.session_state.get('monitor_codes_text', '600519,000858,601318,000001,600036'),
            help="用逗号分隔股票代码",
            height=70,
            key="monitor_input"
        )

    with col2:
        interval = st.selectbox(
            "刷新间隔",
            [5, 10, 30, 60],
            index=1,
            format_func=lambda x: f"{x} 秒",
            key="monitor_interval"
        )

    with col3:
        st.markdown("")
        st.markdown("")
        col_a, col_b = st.columns(2)
        with col_a:
            start_btn = st.button("开始监控", type="primary", key="start_monitor")
        with col_b:
            stop_btn = st.button("停止监控", key="stop_monitor")

    if start_btn:
        st.session_state['monitor_active'] = True
        st.session_state['monitor_codes_text'] = codes_input
    if stop_btn:
        st.session_state['monitor_active'] = False

    is_active = st.session_state.get('monitor_active', False)

    if is_active:
        st.success("监控中...")
    else:
        st.info("监控未启动")

    # Parse codes
    codes = [c.strip() for c in codes_input.split(',') if c.strip()]

    if not codes:
        st.warning("请输入至少一个股票代码")
        return

    # Fetch and display data
    if is_active or st.button("手动刷新", key="manual_refresh"):
        _fetch_and_display(codes)

    # Auto-refresh mechanism
    if is_active:
        time.sleep(interval)
        st.rerun()


def _fetch_and_display(codes):
    """Fetch real-time quotes and display dashboard."""
    df = fetch_realtime_quotes(codes, source=st.session_state.get(DATA_SOURCE, 'auto'))

    if df.empty:
        st.warning("未获取到实时行情数据")
        return

    # Ensure numeric columns
    numeric_cols = ['price', 'open', 'high', 'low', 'pre_close', 'volume', 'amount']
    for col in numeric_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors='coerce')

    # Compute change percentage
    if 'price' in df.columns and 'pre_close' in df.columns:
        df['change_pct'] = ((df['price'] - df['pre_close']) / df['pre_close'] * 100).round(2)
        df['change'] = (df['price'] - df['pre_close']).round(2)
    else:
        df['change_pct'] = 0.0
        df['change'] = 0.0

    # Display table
    display_cols = []
    col_map = {
        'code': '代码', 'name': '名称', 'price': '现价',
        'change': '涨跌额', 'change_pct': '涨跌幅(%)',
        'open': '开盘', 'high': '最高', 'low': '最低',
        'volume': '成交量', 'amount': '成交额',
    }

    for col in col_map:
        if col in df.columns:
            display_cols.append(col)

    display_df = df[display_cols].rename(columns=col_map)

    st.dataframe(
        display_df,
        use_container_width=True,
        hide_index=True,
    )

    # Charts
    col1, col2 = st.columns(2)

    with col1:
        _build_change_chart(df)

    with col2:
        _build_volume_chart(df)


def _build_change_chart(df):
    """Build price change bar chart."""
    if 'change_pct' not in df.columns or 'code' not in df.columns:
        return

    chart_df = df.dropna(subset=['change_pct']).sort_values('change_pct', ascending=True)

    if chart_df.empty:
        return

    labels = chart_df['code']
    if 'name' in chart_df.columns:
        labels = chart_df['name'] + ' (' + chart_df['code'] + ')'

    colors = ['#e74c3c' if x >= 0 else '#2ecc71' for x in chart_df['change_pct']]

    fig = go.Figure()
    fig.add_trace(
        go.Bar(
            y=labels,
            x=chart_df['change_pct'],
            orientation='h',
            marker_color=colors,
            text=[f"{x:+.2f}%" for x in chart_df['change_pct']],
            textposition='outside',
        )
    )

    fig.update_layout(
        title='涨跌幅排行',
        template='plotly_white',
        margin=dict(l=120, r=40, t=40, b=30),
        xaxis_title='涨跌幅 (%)',
        height=max(300, len(chart_df) * 35),
    )

    st.plotly_chart(fig, use_container_width=True)


def _build_volume_chart(df):
    """Build volume comparison bar chart."""
    if 'volume' not in df.columns or 'code' not in df.columns:
        return

    chart_df = df.dropna(subset=['volume']).sort_values('volume', ascending=True)

    if chart_df.empty:
        return

    labels = chart_df['code']
    if 'name' in chart_df.columns:
        labels = chart_df['name'] + ' (' + chart_df['code'] + ')'

    # Format volume for display
    display_vol = chart_df['volume'].apply(lambda x: f"{x/10000:.0f} 万" if x >= 10000 else str(int(x)))

    fig = go.Figure()
    fig.add_trace(
        go.Bar(
            y=labels,
            x=chart_df['volume'],
            orientation='h',
            marker_color='#4682b4',
            text=display_vol,
            textposition='outside',
        )
    )

    fig.update_layout(
        title='成交量对比',
        template='plotly_white',
        margin=dict(l=120, r=40, t=40, b=30),
        xaxis_title='成交量 (手)',
        height=max(300, len(chart_df) * 35),
    )

    st.plotly_chart(fig, use_container_width=True)
