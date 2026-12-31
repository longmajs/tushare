# -*- coding:utf-8 -*-
"""
Page 2: 股票筛选 - Stock Screener
Multi-criteria screening with scoring and visualization.
"""
import streamlit as st
import pandas as pd
from tushare.webapp.state import fetch_stock_basics, fetch_profit_data, fetch_growth_data
from tushare.webapp.charts import build_screener_scatter
from tushare.quant.screener import (
    value_screen, growth_screen, quality_screen,
    dividend_screen, combine_screens,
)


SCREENER_LABELS = {
    '价值筛选': 'value',
    '成长筛选': 'growth',
    '质量筛选': 'quality',
    '股息筛选': 'dividend',
}


def render():
    """Render the stock screener page."""
    st.header("股票筛选")

    # Screener selection
    selected_screeners = st.multiselect(
        "选择筛选器",
        list(SCREENER_LABELS.keys()),
        default=['价值筛选'],
        key="screener_select"
    )

    if not selected_screeners:
        st.info("请选择至少一个筛选器")
        return

    # Dynamic parameters for each screener
    st.subheader("筛选参数")
    screener_params = {}

    for label in selected_screeners:
        screener_type = SCREENER_LABELS[label]
        with st.expander(f"{label} 参数", expanded=True):
            screener_params[screener_type] = _render_screener_params(screener_type)

    # Combine mode (only if multiple screeners)
    combine_mode = 'and'
    weights = None
    if len(selected_screeners) > 1:
        st.subheader("合并设置")
        col1, col2 = st.columns(2)
        with col1:
            combine_mode = st.radio(
                "合并模式",
                ['and', 'or'],
                format_func=lambda x: '交集 (AND)' if x == 'and' else '并集 (OR)',
                key="combine_mode"
            )
        with col2:
            use_weights = st.checkbox("自定义权重", key="use_weights")
            if use_weights:
                weights = []
                for label in selected_screeners:
                    w = st.slider(f"{label} 权重", 0.1, 5.0, 1.0, 0.1, key=f"w_{label}")
                    weights.append(w)

    # Run screening
    if st.button("执行筛选", type="primary", key="run_screen"):
        _run_screening(selected_screeners, screener_params, combine_mode, weights)

    # Display results
    result = st.session_state.get('screener_results')
    if result is not None and not result.empty:
        _display_screener_results(result)


def _render_screener_params(screener_type):
    """Render parameter controls for a screener type."""
    params = {}

    if screener_type == 'value':
        col1, col2, col3, col4 = st.columns(4)
        with col1:
            params['pe_min'] = st.number_input("PE 下限", 0.0, 100.0, 0.0, key="val_pe_min")
        with col2:
            params['pe_max'] = st.number_input("PE 上限", 1.0, 200.0, 20.0, key="val_pe_max")
        with col3:
            params['pb_min'] = st.number_input("PB 下限", 0.0, 20.0, 0.0, key="val_pb_min")
        with col4:
            params['pb_max'] = st.number_input("PB 上限", 0.1, 50.0, 2.0, key="val_pb_max")

    elif screener_type == 'growth':
        col1, col2, col3, col4 = st.columns(4)
        with col1:
            params['year'] = st.number_input("报告年度", 2015, 2026, 2024, key="growth_year")
        with col2:
            params['quarter'] = st.selectbox("季度", [1, 2, 3, 4], index=3, key="growth_q")
        with col3:
            params['mbrg_min'] = st.number_input("营收增长率下限 (%)", 0.0, 200.0, 10.0, key="growth_mbrg")
        with col4:
            params['nprg_min'] = st.number_input("净利润增长率下限 (%)", 0.0, 200.0, 10.0, key="growth_nprg")

    elif screener_type == 'quality':
        col1, col2, col3, col4 = st.columns(4)
        with col1:
            params['year'] = st.number_input("报告年度", 2015, 2026, 2024, key="quality_year")
        with col2:
            params['quarter'] = st.selectbox("季度", [1, 2, 3, 4], index=3, key="quality_q")
        with col3:
            params['roe_min'] = st.number_input("ROE 下限 (%)", 0.0, 100.0, 15.0, key="quality_roe")
        with col4:
            params['net_profit_ratio_min'] = st.number_input("净利率下限 (%)", 0.0, 100.0, 10.0, key="quality_npr")

    elif screener_type == 'dividend':
        params['yield_min'] = st.number_input("最低股息率 (%)", 0.0, 20.0, 3.0, key="div_yield")

    return params


def _run_screening(selected_screeners, screener_params, combine_mode, weights):
    """Run the selected screeners and combine results."""
    results = []

    with st.spinner("正在筛选..."):
        for label in selected_screeners:
            screener_type = SCREENER_LABELS[label]
            params = screener_params.get(screener_type, {})

            try:
                result = _run_single_screener(screener_type, params)
                if result is not None and not result.empty:
                    results.append(result)
                else:
                    st.warning(f"{label}: 无符合条件的股票")
            except Exception as e:
                st.error(f"{label} 筛选出错: {str(e)}")

    if not results:
        st.warning("所有筛选器都未返回结果")
        return

    if len(results) == 1:
        final = results[0]
    else:
        try:
            final = combine_screens(results, mode=combine_mode, weights=weights)
        except Exception as e:
            st.error(f"合并筛选结果出错: {str(e)}")
            return

    st.session_state['screener_results'] = final


def _run_single_screener(screener_type, params):
    """Run a single screener with its parameters."""
    if screener_type == 'value':
        basics = fetch_stock_basics()
        if basics.empty:
            return None
        screen_params = {k: v for k, v in params.items() if k in ['pe_max', 'pb_max', 'pe_min', 'pb_min']}
        return value_screen(basics, **screen_params)

    elif screener_type == 'growth':
        year = params.pop('year', 2024)
        quarter = params.pop('quarter', 4)
        growth_df = fetch_growth_data(year, quarter)
        if growth_df.empty:
            return None
        screen_params = {k: v for k, v in params.items() if k in ['mbrg_min', 'nprg_min']}
        return growth_screen(growth_df, **screen_params)

    elif screener_type == 'quality':
        year = params.pop('year', 2024)
        quarter = params.pop('quarter', 4)
        profit_df = fetch_profit_data(year, quarter)
        if profit_df.empty:
            return None
        screen_params = {k: v for k, v in params.items() if k in ['roe_min', 'net_profit_ratio_min']}
        return quality_screen(profit_df, **screen_params)

    elif screener_type == 'dividend':
        basics = fetch_stock_basics()
        if basics.empty:
            return None
        return dividend_screen(basics, yield_min=params.get('yield_min', 3.0))

    return None


def _display_screener_results(result):
    """Display screening results."""
    st.subheader("筛选结果")

    # Statistics
    col1, col2, col3 = st.columns(3)
    col1.metric("符合条件", f"{len(result)} 只")

    score_col = 'combined_score' if 'combined_score' in result.columns else 'score'
    if score_col in result.columns:
        col2.metric("平均分数", f"{result[score_col].mean():.1f}")
        col3.metric("最高分数", f"{result[score_col].max():.1f}")

    # Data table
    st.dataframe(result, use_container_width=True)

    # Scatter plot (if PE and PB are available)
    if 'pe' in result.columns and 'pb' in result.columns and score_col in result.columns:
        fig = build_screener_scatter(result, 'pe', 'pb', size_col=score_col, color_col=score_col)
        st.plotly_chart(fig, use_container_width=True)

    # CSV download
    csv = result.to_csv(index=False).encode('utf-8-sig')
    st.download_button("导出 CSV", csv, "screener_result.csv", "text/csv")
