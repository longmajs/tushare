# -*- coding:utf-8 -*-
"""
Streamlit Web App - Main Entry Point
"""
import streamlit as st
from tushare.webapp.state import (
    init_session_state, update_selected_stock, get_stock_name,
    search_stocks
)
from tushare.webapp.views import market_view, stock_screener, signal_generator, backtesting, live_monitor


def main():
    """Main application entry point."""
    st.set_page_config(
        page_title="TuShare 量化分析平台",
        page_icon="📊",
        layout="wide",
        initial_sidebar_state="expanded",
    )

    # Initialize session state
    init_session_state()

    # Sidebar navigation
    with st.sidebar:
        st.title("TuShare 量化平台")

        # Page selection
        PAGE_MAP = {
            "📈 行情查看": "market",
            "🔍 股票筛选": "screener",
            "📊 信号生成": "signal",
            "🧪 策略回测": "backtest",
            "📡 实时监控": "live",
        }

        selected_page = st.radio(
            "导航",
            list(PAGE_MAP.keys()),
            label_visibility="collapsed",
            index=0
        )

        st.divider()

        # Global stock code input
        st.subheader("股票选择")

        # Search box with autocomplete
        search_query = st.text_input(
            "搜索股票",
            value="",
            help="输入股票代码、名称或拼音首字母，如 600519、贵州茅台、gzmt",
            key="stock_search"
        )

        if search_query:
            results = search_stocks(search_query)
            if not results.empty:
                # Build selection options
                options = results.apply(lambda r: f"{r['code']} - {r['name']}", axis=1).tolist()
                selected = st.selectbox(
                    "选择股票",
                    options,
                    index=0 if len(options) == 1 else None,
                    key="stock_select"
                )
                if selected:
                    code = selected.split(' - ')[0]
                    name = selected.split(' - ')[1]
                    if code != st.session_state.get('selected_code'):
                        update_selected_stock(code, name)
                        st.success(f"已切换：{code} {name}")
            else:
                st.warning("未找到匹配的股票")
        else:
            # Direct code input when no search
            code = st.text_input(
                "股票代码",
                value=st.session_state.get('selected_code', '600519'),
                help="输入 A 股股票代码，如 600519"
            )

            if code and code != st.session_state.get('selected_code'):
                name = get_stock_name(code)
                update_selected_stock(code, name)
                st.success(f"已切换：{code} {name}")

        st.caption(f"当前选中：{st.session_state.get('selected_code')} {st.session_state.get('selected_name', '')}")

        st.divider()

        # Data source selector
        st.subheader("数据源")
        SOURCE_OPTIONS = {
            "自动切换": "auto",
            "腾讯 (K线稳定)": "tencent",
            "新浪 (实时行情)": "sina",
            "通达信 pytdx (低延迟)": "tdx",
        }
        selected_source = st.radio(
            "选择数据源",
            list(SOURCE_OPTIONS.keys()),
            index=0,
            label_visibility="collapsed",
            key="source_radio",
        )
        st.session_state['data_source'] = SOURCE_OPTIONS[selected_source]

        try:
            from pytdx.hq import TdxHq_API
            st.caption("pytdx: 已安装")
        except ImportError:
            st.caption("pytdx: 未安装 (pip install pytdx)")

        st.divider()

        # Quick links
        st.markdown("### 相关链接")
        st.markdown("[Tushare 文档](http://tushare.org)")
        st.markdown("[GitHub 仓库](https://github.com/waditu/tushare)")

    # Page dispatch
    page_key = PAGE_MAP.get(selected_page, "market")

    if page_key == "market":
        market_view.render()
    elif page_key == "screener":
        stock_screener.render()
    elif page_key == "signal":
        signal_generator.render()
    elif page_key == "backtest":
        backtesting.render()
    elif page_key == "live":
        live_monitor.render()


if __name__ == "__main__":
    main()
