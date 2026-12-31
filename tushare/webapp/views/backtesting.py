# -*- coding:utf-8 -*-
"""
Page 4: 策略回测 - Backtesting
Run backtests and view results including equity curves, trades, and metrics.
"""
import streamlit as st
import pandas as pd
from datetime import datetime, timedelta
from tushare.webapp.state import fetch_kline, DATA_SOURCE
from tushare.webapp.charts import build_equity_curve
from tushare.quant.backtest import SimpleBacktest
from tushare.quant.signals import (
    ma_crossover, macd_signal, rsi_signal, bollinger_signal,
    grid_trading, ma_macd_combo,
)


SIGNAL_FUNCS = {
    'MA 均线交叉': ('ma', ma_crossover),
    'MACD': ('macd', macd_signal),
    'RSI': ('rsi', rsi_signal),
    '布林带': ('bollinger', bollinger_signal),
    '网格交易': ('grid', grid_trading),
    'MA+MACD 组合': ('ma_macd', ma_macd_combo),
}


def render():
    """Render the backtesting page."""
    st.header("策略回测")

    # Configuration
    st.subheader("回测配置")

    col1, col2, col3 = st.columns(3)

    with col1:
        code = st.text_input(
            "股票代码",
            value=st.session_state.get('selected_code', '600519'),
            key="bt_code"
        )
        default_start = datetime.now() - timedelta(days=730)
        start_date = st.date_input("回测起始", value=default_start, key="bt_start")
        end_date = st.date_input("回测结束", value=datetime.now(), key="bt_end")

    with col2:
        strategy = st.selectbox("策略类型", list(SIGNAL_FUNCS.keys()), key="bt_strategy")
        initial_capital = st.number_input("初始资金", 10000, 10000000, 100000, step=10000, key="bt_capital")

    with col3:
        commission = st.number_input("手续费率", 0.0, 0.01, 0.001, step=0.0001, format="%.4f", key="bt_comm")
        slippage = st.number_input("滑点率", 0.0, 0.01, 0.001, step=0.0001, format="%.4f", key="bt_slip")

    # Run backtest
    if st.button("运行回测", type="primary", key="run_bt"):
        start_str = start_date.strftime('%Y-%m-%d')
        end_str = end_date.strftime('%Y-%m-%d')

        df = fetch_kline(code, start=start_str, end=end_str, source=st.session_state.get(DATA_SOURCE, 'auto'))
        if df.empty:
            st.error("未获取到 K 线数据")
            return

        # Ensure numeric columns
        for col in ['open', 'high', 'low', 'close', 'volume']:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors='coerce')

        signal_type, signal_func = SIGNAL_FUNCS[strategy]

        try:
            signals = signal_func(df)
        except Exception as e:
            st.error(f"信号生成失败: {e}")
            return

        bt = SimpleBacktest(
            initial_capital=initial_capital,
            commission=commission,
            slippage=slippage,
        )

        try:
            result = bt.run(df, signals)
        except Exception as e:
            st.error(f"回测运行失败: {e}")
            return

        st.session_state['backtest_result'] = result
        st.session_state['backtest_code'] = code
        st.session_state['backtest_strategy'] = strategy

    # Display results
    result = st.session_state.get('backtest_result')
    if result is not None:
        _display_backtest_results(result)

    # Multi-strategy comparison
    st.divider()
    _render_strategy_comparison()


def _display_backtest_results(result):
    """Display backtest metrics and charts."""
    metrics = result.metrics

    st.subheader("回测结果")

    # Metrics cards
    col1, col2, col3, col4 = st.columns(4)
    col1.metric("总收益率", f"{metrics.get('total_return', 0)*100:.2f}%")
    col2.metric("年化收益", f"{metrics.get('annualized_return', 0)*100:.2f}%")
    col3.metric("最大回撤", f"{metrics.get('max_drawdown', 0)*100:.2f}%")
    col4.metric("夏普比率", f"{metrics.get('sharpe_ratio', 0):.2f}")

    col5, col6, col7, col8 = st.columns(4)
    col5.metric("胜率", f"{metrics.get('win_rate', 0)*100:.1f}%")
    col6.metric("盈亏比", f"{metrics.get('profit_factor', 0):.2f}")

    trade_count = len(result.trades) if result.trades is not None else 0
    col7.metric("交易次数", f"{trade_count}")

    total_days = len(result.equity_curve) if result.equity_curve is not None else 0
    col8.metric("回测天数", f"{total_days}")

    # Tabs for detailed results
    tab1, tab2 = st.tabs(["资金曲线", "交易记录"])

    with tab1:
        fig = build_equity_curve(result)
        st.plotly_chart(fig, use_container_width=True)

    with tab2:
        if result.trades is not None and not result.trades.empty:
            st.dataframe(result.trades, use_container_width=True)
        else:
            st.info("无交易记录")


def _render_strategy_comparison():
    """Render multi-strategy comparison section."""
    st.subheader("策略对比")

    strategies = st.multiselect(
        "选择对比策略",
        list(SIGNAL_FUNCS.keys()),
        default=list(SIGNAL_FUNCS.keys())[:3],
        key="compare_strategies"
    )

    if st.button("运行对比", key="run_compare"):
        if len(strategies) < 2:
            st.warning("请选择至少 2 个策略")
            return

        code = st.session_state.get('selected_code', '600519')
        start_str = st.session_state.get('bt_start', datetime.now() - timedelta(days=730))
        end_str = st.session_state.get('bt_end', datetime.now())

        if isinstance(start_str, datetime):
            start_str = start_str.strftime('%Y-%m-%d')
        if isinstance(end_str, datetime):
            end_str = end_str.strftime('%Y-%m-%d')

        df = fetch_kline(code, start=str(start_str), end=str(end_str), source=st.session_state.get(DATA_SOURCE, 'auto'))
        if df.empty:
            st.error("未获取到数据")
            return

        for col in ['open', 'high', 'low', 'close', 'volume']:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors='coerce')

        capital = st.session_state.get('bt_capital', 100000)
        comm = st.session_state.get('bt_comm', 0.001)
        slip = st.session_state.get('bt_slip', 0.001)

        compare_results = {}
        progress = st.progress(0)

        for i, strat_name in enumerate(strategies):
            signal_type, signal_func = SIGNAL_FUNCS[strat_name]
            try:
                signals = signal_func(df)
                bt = SimpleBacktest(initial_capital=capital, commission=comm, slippage=slip)
                result = bt.run(df, signals)
                compare_results[strat_name] = result
            except Exception as e:
                st.warning(f"{strat_name} 回测失败: {e}")
            progress.progress((i + 1) / len(strategies))
        progress.empty()

        if len(compare_results) < 2:
            st.warning("成功回测的策略不足 2 个")
            return

        st.session_state['compare_results'] = compare_results

    # Display comparison
    compare_results = st.session_state.get('compare_results')
    if compare_results:
        # Metrics comparison table
        rows = []
        for name, result in compare_results.items():
            m = result.metrics
            rows.append({
                '策略': name,
                '总收益率': f"{m.get('total_return', 0)*100:.2f}%",
                '年化收益': f"{m.get('annualized_return', 0)*100:.2f}%",
                '最大回撤': f"{m.get('max_drawdown', 0)*100:.2f}%",
                '夏普比率': f"{m.get('sharpe_ratio', 0):.2f}",
                '胜率': f"{m.get('win_rate', 0)*100:.1f}%",
                '盈亏比': f"{m.get('profit_factor', 0):.2f}",
            })
        st.dataframe(pd.DataFrame(rows), use_container_width=True)

        # Overlay equity curves
        import plotly.graph_objects as go
        fig = go.Figure()
        colors = ['#1f77b4', '#ff7f0e', '#2ca02c', '#d62728', '#9467bd', '#8c564b']
        for i, (name, result) in enumerate(compare_results.items()):
            ec = result.equity_curve
            if ec is not None and not ec.empty:
                fig.add_trace(
                    go.Scatter(
                        x=pd.to_datetime(ec['date']),
                        y=ec['equity'],
                        mode='lines',
                        name=name,
                        line=dict(color=colors[i % len(colors)], width=2),
                    )
                )
        fig.update_layout(
            title='策略资金曲线对比',
            template='plotly_white',
            hovermode='x unified',
            xaxis_title='日期',
            yaxis_title='权益',
            legend=dict(orientation='h', yanchor='bottom', y=1.02, xanchor='right', x=1),
        )
        st.plotly_chart(fig, use_container_width=True)
