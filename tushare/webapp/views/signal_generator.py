# -*- coding:utf-8 -*-
"""
Page 3: 信号生成 - Signal Generator
Generate and visualize trading signals with interactive parameters.
"""
import streamlit as st
import pandas as pd
from datetime import datetime, timedelta
from tushare.webapp.state import fetch_kline, DATA_SOURCE
from tushare.webapp.charts import build_signal_chart
from tushare.quant.signals import (
    ma_crossover, macd_signal, rsi_signal, bollinger_signal,
    grid_trading, ma_macd_combo,
)


SIGNAL_TYPES = {
    'MA 均线交叉': 'ma',
    'MACD': 'macd',
    'RSI': 'rsi',
    '布林带': 'bollinger',
    '网格交易': 'grid',
    'MA+MACD 组合': 'ma_macd',
}


def render():
    """Render the signal generator page."""
    code = st.session_state.get('selected_code', '600519')
    name = st.session_state.get('selected_name', '')

    st.header(f"信号生成 - {code} {name}")

    # Signal type selection
    col1, col2, col3 = st.columns([2, 2, 2])

    with col1:
        signal_label = st.selectbox(
            "策略类型",
            list(SIGNAL_TYPES.keys()),
            key="signal_type_select",
        )
        signal_type = SIGNAL_TYPES[signal_label]

    with col2:
        default_start = datetime.now() - timedelta(days=365)
        start_date = st.date_input("开始日期", value=default_start, key="sig_start")

    with col3:
        end_date = st.date_input("结束日期", value=datetime.now(), key="sig_end")

    # Dynamic parameters based on signal type
    params = _render_signal_params(signal_type)

    if st.button("生成信号", type="primary", key="gen_signal"):
        start_str = start_date.strftime('%Y-%m-%d')
        end_str = end_date.strftime('%Y-%m-%d')

        df = fetch_kline(code, start=start_str, end=end_str, source=st.session_state.get(DATA_SOURCE, 'auto'))
        if df.empty:
            st.error("未获取到 K 线数据，请检查股票代码和日期范围")
            return

        # Ensure numeric columns
        for col in ['open', 'high', 'low', 'close', 'volume']:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors='coerce')

        # Generate signals
        signals = _generate_signals(df, signal_type, params)
        if signals is None or signals.empty:
            st.error("信号生成失败")
            return

        # Store results in session state
        st.session_state['signal_result'] = signals
        st.session_state['signal_type'] = signal_type
        st.session_state['signal_params'] = params
        st.session_state['signal_price_df'] = df

    # Display results
    signals = st.session_state.get('signal_result')
    price_df = st.session_state.get('signal_price_df')
    stored_signal_type = st.session_state.get('signal_type', signal_type)

    if signals is not None and price_df is not None:
        _display_signal_results(price_df, signals, stored_signal_type)


def _render_signal_params(signal_type):
    """Render dynamic parameter controls based on signal type."""
    params = {}

    st.markdown("#### 策略参数")

    if signal_type == 'ma':
        col1, col2 = st.columns(2)
        with col1:
            params['fast'] = st.slider("快线周期", 2, 60, 5, key="ma_fast")
        with col2:
            params['slow'] = st.slider("慢线周期", 10, 200, 20, key="ma_slow")

    elif signal_type == 'macd':
        col1, col2, col3 = st.columns(3)
        with col1:
            params['fast_period'] = st.slider("快线 EMA", 2, 50, 12, key="macd_fast")
        with col2:
            params['slow_period'] = st.slider("慢线 EMA", 10, 100, 26, key="macd_slow")
        with col3:
            params['signal_period'] = st.slider("信号线", 2, 30, 9, key="macd_sig")

    elif signal_type == 'rsi':
        col1, col2, col3 = st.columns(3)
        with col1:
            params['period'] = st.slider("RSI 周期", 5, 30, 14, key="rsi_period")
        with col2:
            params['overbought'] = st.slider("超买阈值", 60, 90, 70, key="rsi_ob")
        with col3:
            params['oversold'] = st.slider("超卖阈值", 10, 40, 30, key="rsi_os")

    elif signal_type == 'bollinger':
        col1, col2 = st.columns(2)
        with col1:
            params['period'] = st.slider("布林周期", 5, 60, 20, key="bb_period")
        with col2:
            params['std'] = st.slider("标准差倍数", 1.0, 3.0, 2.0, 0.1, key="bb_std")

    elif signal_type == 'grid':
        col1, col2 = st.columns(2)
        with col1:
            params['mode'] = st.radio("网格模式", ['pct', 'abs'],
                                       format_func=lambda x: '百分比' if x == 'pct' else '绝对值',
                                       key="grid_mode")
        with col2:
            if params['mode'] == 'pct':
                params['grid_spacing'] = st.slider("网格间距 (%)", 1, 20, 5, key="grid_sp") / 100
            else:
                params['grid_spacing'] = st.number_input("网格间距 (元)", 1.0, 500.0, 50.0, key="grid_sp_abs")

        col3, col4 = st.columns(2)
        with col3:
            params['grid_count'] = st.slider("网格层数", 2, 10, 5, key="grid_count")
        with col4:
            params['lookback'] = st.slider("回看窗口", 10, 120, 60, key="grid_lb")

        center = st.number_input("中心价格 (0 = 自动)", 0.0, 100000.0, 0.0, key="grid_center")
        if center > 0:
            params['center_price'] = center

    elif signal_type == 'ma_macd':
        col1, col2 = st.columns(2)
        with col1:
            params['fast'] = st.slider("MA 快线", 2, 60, 5, key="combo_fast")
            params['macd_fast'] = st.slider("MACD 快线", 2, 50, 12, key="combo_mf")
        with col2:
            params['slow'] = st.slider("MA 慢线", 10, 200, 20, key="combo_slow")
            params['macd_slow'] = st.slider("MACD 慢线", 10, 100, 26, key="combo_ms")
        params['macd_signal'] = st.slider("MACD 信号线", 2, 30, 9, key="combo_sig")

    return params


def _generate_signals(df, signal_type, params):
    """Generate signals using the appropriate signal function."""
    try:
        if signal_type == 'ma':
            return ma_crossover(df, **params)
        elif signal_type == 'macd':
            return macd_signal(df, **params)
        elif signal_type == 'rsi':
            return rsi_signal(df, **params)
        elif signal_type == 'bollinger':
            return bollinger_signal(df, **params)
        elif signal_type == 'grid':
            return grid_trading(df, **params)
        elif signal_type == 'ma_macd':
            return ma_macd_combo(df, **params)
    except Exception as e:
        st.error(f"信号生成出错: {str(e)}")
        return None


def _display_signal_results(price_df, signals, signal_type):
    """Display signal analysis results."""
    # Statistics
    buy_count = (signals['signal'] == 'buy').sum()
    sell_count = (signals['signal'] == 'sell').sum()
    hold_count = (signals['signal'] == 'hold').sum()

    col1, col2, col3, col4 = st.columns(4)
    col1.metric("买入信号", f"{buy_count} 次")
    col2.metric("卖出信号", f"{sell_count} 次")
    col3.metric("持有日数", f"{hold_count} 天")

    # Latest signal
    latest = signals.dropna(subset=['signal']).iloc[-1] if not signals.empty else None
    if latest is not None:
        signal_text = {'buy': '买入', 'sell': '卖出', 'hold': '持有'}.get(latest['signal'], '未知')
        col4.metric("最新信号", signal_text, f"强度: {latest['strength']:.2f}")

    # Build and display signal chart
    # Merge signal columns into price_df for chart building
    merged = price_df.merge(signals, on='date', how='inner', suffixes=('', '_sig'))

    fig = build_signal_chart(price_df, signals, signal_type)
    st.plotly_chart(fig, use_container_width=True)

    # Signal data table
    with st.expander("信号数据"):
        display_cols = ['date', 'signal', 'strength']
        extra = [c for c in signals.columns if c not in display_cols]
        st.dataframe(signals[display_cols + extra], use_container_width=True)
