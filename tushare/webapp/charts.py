# -*- coding:utf-8 -*-
"""
Streamlit Web App - Plotly Chart Builder Functions
"""
import pandas as pd
import numpy as np
import plotly.graph_objects as go
from plotly.subplots import make_subplots
from typing import List, Dict, Optional, Any


# Chinese market convention: red = up, green = down
COLOR_UP = '#e74c3c'      # Red
COLOR_DOWN = '#2ecc71'    # Green
COLOR_NEUTRAL = '#95a5a6'  # Gray
COLOR_EQUITY = '#4682b4'   # Steel blue
COLOR_DRAWDOWN = 'rgba(255,127,80,0.3)'  # Coral with opacity


def build_candlestick(
    df: pd.DataFrame,
    title: str = '',
    ma_periods: Optional[List[int]] = None,
    volume: bool = True
) -> go.Figure:
    """Build candlestick chart with optional moving averages and volume.

    Parameters
    ----------
    df : DataFrame
        Must contain: date, open, high, low, close, volume
    title : str
        Chart title
    ma_periods : list of int, optional
        List of MA periods to overlay (e.g., [5, 10, 20])
    volume : bool
        Show volume bars

    Returns
    -------
    go.Figure
        Plotly figure object
    """
    # Ensure date is datetime
    if not pd.api.types.is_datetime64_any_dtype(df['date']):
        df = df.copy()
        df['date'] = pd.to_datetime(df['date'])

    df = df.sort_values('date').reset_index(drop=True)

    # Determine number of rows
    rows = 2 if volume else 1
    row_heights = [0.7, 0.3] if volume else [1.0]

    fig = make_subplots(
        rows=rows,
        shared_xaxes=True,
        row_heights=row_heights,
        vertical_spacing=0.03 if volume else 0,
        specs=[[{"type": "candlestick"}], [{"type": "bar"}]] if volume else [[{"type": "candlestick"}]]
    )

    # Candlestick trace
    fig.add_trace(
        go.Candlestick(
            x=df['date'],
            open=df['open'],
            high=df['high'],
            low=df['low'],
            close=df['close'],
            name='K 线',
            increasing_line_color=COLOR_UP,
            decreasing_line_color=COLOR_DOWN,
        ),
        row=1, col=1
    )

    # MA overlays
    ma_colors = ['#ff9800', '#9c27b0', '#00bcd4', '#e91e63', '#795548']
    if ma_periods:
        for i, period in enumerate(ma_periods):
            col_name = f'ma{period}'
            if col_name in df.columns:
                ma_series = df[col_name]
            else:
                ma_series = df['close'].rolling(window=period).mean()

            color = ma_colors[i % len(ma_colors)]
            fig.add_trace(
                go.Scatter(
                    x=df['date'],
                    y=ma_series,
                    mode='lines',
                    name=f'MA{period}',
                    line=dict(color=color, width=1),
                ),
                row=1, col=1
            )

    # Volume bars
    if volume:
        # Color volume by price direction
        colors = [
            COLOR_UP if df['close'].iloc[i] >= df['open'].iloc[i] else COLOR_DOWN
            for i in range(len(df))
        ]
        fig.add_trace(
            go.Bar(
                x=df['date'],
                y=df['volume'],
                name='成交量',
                marker_color=colors,
                opacity=0.7,
            ),
            row=2, col=1
        )

    # Layout
    fig.update_layout(
        title=title,
        template='plotly_white',
        hovermode='x unified',
        legend=dict(
            orientation='h',
            yanchor='bottom',
            y=1.02,
            xanchor='right',
            x=1,
        ),
        margin=dict(l=50, r=20, t=50, b=30),
        xaxis_rangeslider_visible=False,
    )

    fig.update_xaxes(title_text='日期', row=rows, col=1)
    fig.update_yaxes(title_text='价格', row=1, col=1)
    if volume:
        fig.update_yaxes(title_text='成交量', row=2, col=1)

    return fig


def build_compare_chart(
    data_dict: Dict[str, pd.DataFrame],
    normalize: bool = True,
    title: str = '多股对比'
) -> go.Figure:
    """Build multi-stock comparison chart.

    Parameters
    ----------
    data_dict : dict
        Mapping of code -> DataFrame with date, close columns
    normalize : bool
        Normalize to percentage change from first value
    title : str
        Chart title

    Returns
    -------
    go.Figure
        Plotly figure object
    """
    fig = go.Figure()

    colors = ['#1f77b4', '#ff7f0e', '#2ca02c', '#d62728', '#9467bd', '#8c564b']

    for i, (code, df) in enumerate(data_dict.items()):
        if df.empty or 'close' not in df.columns:
            continue

        df = df.sort_values('date').reset_index(drop=True)

        if normalize:
            # Normalize to percentage change from first value
            first_price = df['close'].iloc[0]
            if first_price > 0:
                y = (df['close'] / first_price - 1) * 100
            else:
                y = df['close']
            name = f'{code} (归一化)'
        else:
            y = df['close']
            name = code

        color = colors[i % len(colors)]
        fig.add_trace(
            go.Scatter(
                x=df['date'],
                y=y,
                mode='lines',
                name=name,
                line=dict(color=color, width=2),
            )
        )

    fig.update_layout(
        title=title,
        template='plotly_white',
        hovermode='x unified',
        legend=dict(
            orientation='h',
            yanchor='bottom',
            y=1.02,
            xanchor='right',
            x=1,
        ),
        margin=dict(l=50, r=20, t=50, b=30),
        xaxis_rangeslider_visible=False,
    )

    ytitle = '涨跌幅 (%)' if normalize else '价格'
    fig.update_xaxes(title_text='日期')
    fig.update_yaxes(title_text=ytitle)

    return fig


def build_signal_chart(
    price_df: pd.DataFrame,
    signals_df: pd.DataFrame,
    signal_type: str = 'ma',
    indicator_cols: Optional[List[str]] = None
) -> go.Figure:
    """Build 3-panel signal chart (price + indicators + signal strength).

    Parameters
    ----------
    price_df : DataFrame
        Price data with date, close columns
    signals_df : DataFrame
        Signal data with date, signal, strength, and indicator columns
    signal_type : str
        Type of signal: 'ma', 'macd', 'rsi', 'bollinger', 'grid', 'ma_macd'
    indicator_cols : list, optional
        Additional indicator columns to plot

    Returns
    -------
    go.Figure
        Plotly figure with 3 subplots
    """
    # Ensure datetime
    if not pd.api.types.is_datetime64_any_dtype(signals_df['date']):
        signals_df = signals_df.copy()
        signals_df['date'] = pd.to_datetime(signals_df['date'])

    if not pd.api.types.is_datetime64_any_dtype(price_df['date']):
        price_df = price_df.copy()
        price_df['date'] = pd.to_datetime(price_df['date'])

    # Merge price and signals on date
    merge_cols = [c for c in signals_df.columns if c != 'date' and c not in price_df.columns]
    merge_cols = ['date'] + merge_cols
    df = price_df.merge(signals_df[merge_cols], on='date', how='inner')

    if df.empty:
        fig = go.Figure()
        fig.add_annotation(text="无信号数据", xref="paper", yref="paper",
                          x=0.5, y=0.5, showarrow=False, font_size=20)
        return fig

    df = df.sort_values('date').reset_index(drop=True)

    # Extract buy/sell signals
    buy_mask = df['signal'] == 'buy'
    sell_mask = df['signal'] == 'sell'

    buy_dates = df.loc[buy_mask, 'date']
    buy_prices = df.loc[buy_mask, 'close']
    sell_dates = df.loc[sell_mask, 'date']
    sell_prices = df.loc[sell_mask, 'close']

    # Create subplots based on signal type
    if signal_type in ['macd', 'ma_macd']:
        # MACD: price + MACD panel + signal strength
        rows = 3
        row_heights = [0.5, 0.3, 0.2]
    elif signal_type == 'rsi':
        # RSI: price + RSI panel + signal strength
        rows = 3
        row_heights = [0.5, 0.3, 0.2]
    elif signal_type == 'bollinger':
        # Bollinger: price with bands + signal strength
        rows = 2
        row_heights = [0.7, 0.3]
    elif signal_type == 'grid':
        # Grid: price with grid lines + grid level + signal strength
        rows = 3
        row_heights = [0.5, 0.3, 0.2]
    else:
        # Default: price + signal strength
        rows = 2
        row_heights = [0.7, 0.3]

    fig = make_subplots(
        rows=rows,
        shared_xaxes=True,
        row_heights=row_heights,
        vertical_spacing=0.03,
    )

    # Row 1: Price with buy/sell markers
    fig.add_trace(
        go.Scatter(
            x=df['date'],
            y=df['close'],
            mode='lines',
            name='收盘价',
            line=dict(color=COLOR_EQUITY, width=2),
        ),
        row=1, col=1
    )

    # Buy markers (triangle up, red)
    if len(buy_dates) > 0:
        fig.add_trace(
            go.Scatter(
                x=buy_dates,
                y=buy_prices,
                mode='markers',
                name='买入信号',
                marker=dict(symbol='triangle-up', color=COLOR_UP, size=12),
            ),
            row=1, col=1
        )

    # Sell markers (triangle down, green)
    if len(sell_dates) > 0:
        fig.add_trace(
            go.Scatter(
                x=sell_dates,
                y=sell_prices,
                mode='markers',
                name='卖出信号',
                marker=dict(symbol='triangle-down', color=COLOR_DOWN, size=12),
            ),
            row=1, col=1
        )

    # Add MA lines if present
    if 'ma_fast' in df.columns:
        fig.add_trace(
            go.Scatter(
                x=df['date'],
                y=df['ma_fast'],
                mode='lines',
                name='快均线',
                line=dict(color='#ff9800', width=1),
            ),
            row=1, col=1
        )
    if 'ma_slow' in df.columns:
        fig.add_trace(
            go.Scatter(
                x=df['date'],
                y=df['ma_slow'],
                mode='lines',
                name='慢均线',
                line=dict(color='#9c27b0', width=1),
            ),
            row=1, col=1
        )

    # Add Bollinger bands if present
    if 'bb_upper' in df.columns and signal_type == 'bollinger':
        # Upper band
        fig.add_trace(
            go.Scatter(
                x=df['date'],
                y=df['bb_upper'],
                mode='lines',
                name='上轨',
                line=dict(color=COLOR_DOWN, width=1, dash='dash'),
            ),
            row=1, col=1
        )
        # Lower band
        fig.add_trace(
            go.Scatter(
                x=df['date'],
                y=df['bb_lower'],
                mode='lines',
                name='下轨',
                line=dict(color=COLOR_UP, width=1, dash='dash'),
            ),
            row=1, col=1
        )
        # Fill between
        fig.add_trace(
            go.Scatter(
                x=df['date'].tolist() + df['date'].tolist()[::-1],
                y=df['bb_upper'].tolist() + df['bb_lower'].tolist()[::-1],
                fill='toself',
                fillcolor='rgba(128,128,128,0.1)',
                line=dict(color='rgba(255,255,255,0)'),
                name='布林带',
                showlegend=False,
            ),
            row=1, col=1
        )

    # Row 2: Indicator-specific panel
    if signal_type == 'macd' and 'macd_hist' in df.columns:
        # MACD histogram
        colors = [COLOR_UP if h >= 0 else COLOR_DOWN for h in df['macd_hist']]
        fig.add_trace(
            go.Bar(
                x=df['date'],
                y=df['macd_hist'],
                name='MACD 柱',
                marker_color=colors,
                opacity=0.7,
            ),
            row=2, col=1
        )
        # MACD and signal lines
        if 'macd' in df.columns:
            fig.add_trace(
                go.Scatter(
                    x=df['date'],
                    y=df['macd'],
                    mode='lines',
                    name='MACD',
                    line=dict(color='#1f77b4', width=1),
                ),
                row=2, col=1
            )
        if 'macd_signal' in df.columns:
            fig.add_trace(
                go.Scatter(
                    x=df['date'],
                    y=df['macd_signal'],
                    mode='lines',
                    name='Signal',
                    line=dict(color='#ff9800', width=1),
                ),
                row=2, col=1
            )

    elif signal_type == 'rsi' and 'rsi' in df.columns:
        # RSI line
        fig.add_trace(
            go.Scatter(
                x=df['date'],
                y=df['rsi'],
                mode='lines',
                name='RSI',
                line=dict(color='#1f77b4', width=2),
            ),
            row=2, col=1
        )
        # Overbought/oversold lines
        fig.add_hline(y=70, line_dash='dash', line_color=COLOR_DOWN, row=2, col=1)
        fig.add_hline(y=30, line_dash='dash', line_color=COLOR_UP, row=2, col=1)
        fig.add_shape(
            type='rect',
            x0=df['date'].min(), x1=df['date'].max(),
            y0=70, y1=100,
            fillcolor=COLOR_DOWN, opacity=0.1,
            line_width=0,
            row=2, col=1
        )
        fig.add_shape(
            type='rect',
            x0=df['date'].min(), x1=df['date'].max(),
            y0=0, y1=30,
            fillcolor=COLOR_UP, opacity=0.1,
            line_width=0,
            row=2, col=1
        )

    elif signal_type == 'grid' and 'grid_level' in df.columns:
        # Grid level as step chart
        fig.add_trace(
            go.Scatter(
                x=df['date'],
                y=df['grid_level'],
                mode='lines',
                name='网格等级',
                line=dict(color='#1f77b4', width=2),
            ),
            row=2, col=1
        )

    # Row for signal strength (last row or second-to-last for 3-row layouts)
    strength_row = rows
    if rows == 3:
        strength_row = 3

    # Color strength by signal type
    strength_colors = [
        COLOR_UP if s == 'buy' else (COLOR_DOWN if s == 'sell' else COLOR_NEUTRAL)
        for s in df['signal']
    ]

    fig.add_trace(
        go.Bar(
            x=df['date'],
            y=df['strength'],
            name='信号强度',
            marker_color=strength_colors,
            opacity=0.7,
        ),
        row=strength_row, col=1
    )

    # Layout
    fig.update_layout(
        title='信号分析',
        template='plotly_white',
        hovermode='x unified',
        legend=dict(
            orientation='h',
            yanchor='bottom',
            y=1.02,
            xanchor='right',
            x=1,
        ),
        margin=dict(l=50, r=20, t=50, b=30),
        xaxis_rangeslider_visible=False,
    )

    fig.update_xaxes(title_text='日期', row=rows, col=1)
    fig.update_yaxes(title_text='价格', row=1, col=1)

    return fig


def build_equity_curve(backtest_result: Any) -> go.Figure:
    """Build equity curve and drawdown chart from BacktestResult.

    Parameters
    ----------
    backtest_result : BacktestResult
        Result from SimpleBacktest.run()

    Returns
    -------
    go.Figure
        Plotly figure with 2 subplots
    """
    equity_df = backtest_result.equity_curve

    if equity_df.empty:
        fig = go.Figure()
        fig.add_annotation(text="无回测数据", xref="paper", yref="paper",
                          x=0.5, y=0.5, showarrow=False, font_size=20)
        return fig

    if not pd.api.types.is_datetime64_any_dtype(equity_df['date']):
        equity_df = equity_df.copy()
        equity_df['date'] = pd.to_datetime(equity_df['date'])

    equity_df = equity_df.sort_values('date').reset_index(drop=True)

    fig = make_subplots(
        rows=2,
        shared_xaxes=True,
        row_heights=[0.7, 0.3],
        vertical_spacing=0.03,
    )

    # Row 1: Equity curve
    fig.add_trace(
        go.Scatter(
            x=equity_df['date'],
            y=equity_df['equity'],
            mode='lines',
            name='权益',
            fill='tozeroy',
            line=dict(color=COLOR_EQUITY, width=2),
        ),
        row=1, col=1
    )

    # Add trade markers if available
    if hasattr(backtest_result, 'trades') and backtest_result.trades is not None:
        trades = backtest_result.trades
        if not trades.empty and 'date' in trades.columns:
            buy_trades = trades[trades['action'] == 'buy']
            sell_trades = trades[trades['action'] == 'sell']

            if not buy_trades.empty:
                fig.add_trace(
                    go.Scatter(
                        x=pd.to_datetime(buy_trades['date']),
                        y=buy_trades['price'],
                        mode='markers',
                        name='买入',
                        marker=dict(symbol='triangle-up', color=COLOR_UP, size=10),
                    ),
                    row=1, col=1
                )

            if not sell_trades.empty:
                fig.add_trace(
                    go.Scatter(
                        x=pd.to_datetime(sell_trades['date']),
                        y=sell_trades['price'],
                        mode='markers',
                        name='卖出',
                        marker=dict(symbol='triangle-down', color=COLOR_DOWN, size=10),
                    ),
                    row=1, col=1
                )

    # Row 2: Drawdown
    fig.add_trace(
        go.Scatter(
            x=equity_df['date'],
            y=equity_df['drawdown'],
            mode='lines',
            name='回撤',
            fill='tozeroy',
            line=dict(color=COLOR_DRAWDOWN.split(',')[0] + ')', width=1),
            fillcolor=COLOR_DRAWDOWN,
        ),
        row=2, col=1
    )

    # Layout
    fig.update_layout(
        title='回测结果 - 资金曲线',
        template='plotly_white',
        hovermode='x unified',
        legend=dict(
            orientation='h',
            yanchor='bottom',
            y=1.02,
            xanchor='right',
            x=1,
        ),
        margin=dict(l=50, r=20, t=50, b=30),
        xaxis_rangeslider_visible=False,
    )

    fig.update_xaxes(title_text='日期', row=2, col=1)
    fig.update_yaxes(title_text='权益', row=1, col=1)
    fig.update_yaxes(title_text='回撤', row=2, col=1)

    return fig


def build_screener_scatter(
    df: pd.DataFrame,
    x_col: str,
    y_col: str,
    size_col: str = 'score',
    color_col: str = 'score',
    title: str = '筛选结果分析'
) -> go.Figure:
    """Build scatter plot for screener results.

    Parameters
    ----------
    df : DataFrame
        Screener results with score and metric columns
    x_col : str
        Column for x-axis (e.g., 'pe')
    y_col : str
        Column for y-axis (e.g., 'pb')
    size_col : str
        Column for marker size (default 'score')
    color_col : str
        Column for marker color (default 'score')
    title : str
        Chart title

    Returns
    -------
    go.Figure
        Plotly figure object
    """
    if df.empty:
        fig = go.Figure()
        fig.add_annotation(text="无数据", xref="paper", yref="paper",
                          x=0.5, y=0.5, showarrow=False, font_size=20)
        return fig

    # Remove rows with NaN in key columns
    df = df.dropna(subset=[x_col, y_col, size_col]).reset_index(drop=True)

    if df.empty:
        fig = go.Figure()
        fig.add_annotation(text="数据不足", xref="paper", yref="paper",
                          x=0.5, y=0.5, showarrow=False, font_size=20)
        return fig

    fig = go.Figure()

    # Normalize size for better visibility
    sizes = df[size_col].fillna(0)
    normalized_sizes = ((sizes - sizes.min()) / (sizes.max() - sizes.min() + 0.001) * 20 + 10).astype(int)

    fig.add_trace(
        go.Scatter(
            x=df[x_col],
            y=df[y_col],
            mode='markers',
            name='股票',
            marker=dict(
                size=normalized_sizes,
                color=df[color_col],
                colorscale='RdYlGn',
                colorbar=dict(title='分数'),
            ),
            text=df['code'] + '<br>' + df['name'] if 'name' in df.columns else df['code'],
            hovertemplate='%{text}<br>' + x_col + ': %{x:.2f}<br>' + y_col + ': %{y:.2f}<extra></extra>',
        )
    )

    fig.update_layout(
        title=title,
        template='plotly_white',
        hovermode='closest',
        margin=dict(l=50, r=20, t=50, b=50),
    )

    fig.update_xaxes(title_text=x_col.upper())
    fig.update_yaxes(title_text=y_col.upper())

    return fig
