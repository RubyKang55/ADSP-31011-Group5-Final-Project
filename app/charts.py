"""Chart builders (Plotly). One job per chart; thin marks; hairline grid; no dual axes; legend only for 2+ series."""
import numpy as np
import pandas as pd
import plotly.graph_objects as go

import theme as T


def _hex_rgba(hex_color, alpha):
    h = hex_color.lstrip('#')
    return 'rgba(%d,%d,%d,%s)' % (int(h[0:2], 16), int(h[2:4], 16), int(h[4:6], 16), alpha)


def ranked_bars(df, value, label, title, fmt='%{x:.1f}', color=T.ACCENT, x_max=100):
    """Horizontal ranked bars, one hue, value at the tip. Bars stay thin (<= ~20px) at any count."""
    d = df.copy()
    fig = go.Figure(go.Bar(
        x=d[value], y=d[label], orientation='h', marker=dict(color=color), width=0.58,
        text=d[value].map(lambda v: '' if pd.isna(v) else '%.0f' % v), textposition='outside', cliponaxis=False,
        textfont=dict(color=T.INK_2, size=12),
        hovertemplate='<b>%{y}</b><br>Health score ' + fmt + '<extra></extra>'))
    fig.update_yaxes(autorange='reversed', showgrid=False, ticks='', tickfont=dict(color=T.INK_2))
    fig.update_xaxes(range=[0, x_max * 1.08], showgrid=True, gridcolor=T.GRID, showline=False, ticks='')
    fig.update_layout(title=title, barcornerradius=4, bargap=0.42)
    return T.finish(fig, height=max(220, 34 * len(d) + 70), legend=False)


def segmented_band_bar(counts):
    """Tall segmented bar: one whole (scored companies) split into Strong / Moderate / Weak."""
    order = [('Strong', T.STATUS['good'], '#ffffff'), ('Moderate', T.STATUS['warning'], '#0b0b0b'),
             ('Weak', T.STATUS['critical'], '#ffffff')]
    total = sum(counts.get(k, 0) for k, _, _ in order) or 1
    fig = go.Figure()
    for name, color, ink in order:
        n = counts.get(name, 0)
        share = n / total
        fig.add_trace(go.Bar(
            x=[n], y=[''], orientation='h', name=name, marker=dict(color=color, line=dict(color=T.SURFACE, width=2)),
            text=['%d%%' % round(100 * share)] if share >= 0.08 else [''], textposition='inside',
            insidetextanchor='start', textfont=dict(color=ink, size=13), width=0.9,
            hovertemplate='%s: %d companies (%.0f%%)<extra></extra>' % (name, n, 100 * share)))
    fig.update_layout(barmode='stack', barcornerradius=4, height=96, margin=dict(l=4, r=4, t=30, b=4),
                      legend=dict(y=1.3, traceorder='normal'), bargap=0)
    fig.update_xaxes(visible=False, range=[0, total])
    fig.update_yaxes(visible=False)
    return fig


def quadrant_scatter(df, x, y, label, x_title, y_title, highlight=None):
    """Profitability vs growth. Axis trimmed to the 5th-95th percentile so a few outliers don't flatten everyone."""
    d = df[[x, y, label, 'cik']].dropna()
    fig = go.Figure()
    if d.empty:
        return T.finish(fig, height=380), 0
    lo_x, hi_x = d[x].quantile([0.05, 0.95])
    lo_y, hi_y = d[y].quantile([0.05, 0.95])
    pad_x, pad_y = (hi_x - lo_x) * 0.12 or 0.05, (hi_y - lo_y) * 0.12 or 0.05
    rx, ry = [lo_x - pad_x, hi_x + pad_x], [lo_y - pad_y, hi_y + pad_y]
    mx, my = d[x].median(), d[y].median()
    for v, axis in ((mx, 'x'), (my, 'y')):
        fig.add_shape(type='line', xref='x' if axis == 'x' else 'paper', yref='paper' if axis == 'x' else 'y',
                      x0=v if axis == 'x' else 0, x1=v if axis == 'x' else 1, y0=0 if axis == 'x' else v,
                      y1=1 if axis == 'x' else v, line=dict(color=T.AXIS, width=1))
    base = d if highlight is None else d[d.cik != highlight]
    fig.add_trace(go.Scatter(
        x=base[x], y=base[y], mode='markers', name='Companies', text=base[label],
        marker=dict(size=9, color=T.ACCENT if highlight is None else T.DEEMPH, opacity=0.85,
                    line=dict(color=T.SURFACE, width=2)),
        hovertemplate='<b>%{text}</b><br>' + x_title + ' %{x:.1%}<br>' + y_title + ' %{y:.1%}<extra></extra>'))
    if highlight is not None and (d.cik == highlight).any():
        h = d[d.cik == highlight]
        fig.add_trace(go.Scatter(x=h[x], y=h[y], mode='markers+text', name=h[label].iloc[0], text=h[label],
                                 textposition='top center', textfont=dict(color=T.INK),
                                 marker=dict(size=12, color=T.ACCENT, line=dict(color=T.SURFACE, width=2)),
                                 hovertemplate='<b>%{text}</b><br>%{x:.1%} · %{y:.1%}<extra></extra>'))
    for tx, ty, txt, xa, ya in ((rx[1], ry[1], 'Growing & profitable', 'right', 'top'),
                                (rx[0], ry[1], 'Profitable, shrinking', 'left', 'top'),
                                (rx[1], ry[0], 'Growing, unprofitable', 'right', 'bottom'),
                                (rx[0], ry[0], 'Shrinking & unprofitable', 'left', 'bottom')):
        fig.add_annotation(x=tx, y=ty, text=txt, showarrow=False, xanchor=xa, yanchor=ya,
                           font=dict(color=T.MUTED, size=11))
    fig.update_xaxes(range=rx, tickformat='.0%', showgrid=True, gridcolor=T.GRID)
    fig.update_yaxes(range=ry, tickformat='.0%')
    outside = int(((d[x] < rx[0]) | (d[x] > rx[1]) | (d[y] < ry[0]) | (d[y] > ry[1])).sum())
    fig.update_layout(title='Profitability vs growth  ·  lines = industry medians')
    return T.finish(fig, height=420, x_title=x_title, y_title=y_title, legend=highlight is not None), outside


def band_line(df, x, mid, lo, hi, title, y_fmt='.0%', y_title=None):
    """Median line with an interquartile wash (single series: no legend; the title names it)."""
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=df[x], y=df[hi], mode='lines', line=dict(width=0), hoverinfo='skip', showlegend=False))
    fig.add_trace(go.Scatter(x=df[x], y=df[lo], mode='lines', line=dict(width=0), fill='tonexty',
                             fillcolor=_hex_rgba(T.ACCENT, 0.12), hoverinfo='skip', showlegend=False))
    fig.add_trace(go.Scatter(
        x=df[x], y=df[mid], mode='lines', line=dict(color=T.ACCENT, width=2), name='Median',
        customdata=np.stack([df[lo], df[hi], df['n']], axis=-1),
        hovertemplate='%{x}<br><b>Median %{y:' + y_fmt + '}</b><br>Middle half %{customdata[0]:' + y_fmt +
                      '} to %{customdata[1]:' + y_fmt + '}<br>%{customdata[2]} companies<extra></extra>'))
    fig.update_yaxes(tickformat=y_fmt)
    fig.update_xaxes(tickangle=0, nticks=7)
    fig.update_layout(title=title, hovermode='x')
    return T.finish(fig, height=320, y_title=y_title, legend=False)


def score_line(df, x, y, title):
    """Health score over time with the band thresholds as quiet reference lines."""
    fig = go.Figure()
    for v, txt in ((65, 'Strong ≥ 65'), (50, 'Peer middle'), (35, 'Weak < 35')):
        fig.add_hline(y=v, line=dict(color=T.AXIS if v != 50 else T.GRID, width=1),
                      annotation=dict(text=txt, font=dict(color=T.MUTED, size=11), xanchor='left'),
                      annotation_position='top left')
    fig.add_trace(go.Scatter(x=df[x], y=df[y], mode='lines+markers', line=dict(color=T.ACCENT, width=2),
                             marker=dict(size=7, color=T.ACCENT, line=dict(color=T.SURFACE, width=2)),
                             name='Health score', hovertemplate='%{x}<br><b>%{y:.0f}</b> / 100<extra></extra>'))
    fig.update_yaxes(range=[0, 102], dtick=25)
    fig.update_xaxes(tickangle=0, nticks=8)
    fig.update_layout(title=title, hovermode='x')
    return T.finish(fig, height=320, legend=False)


def pillar_meters(now, year_ago, labels):
    """Meter list: each pillar's score now (bar) and a year earlier (dot), 0-100."""
    # The value rides in the category label ("Growth · 72"), so it never collides with the year-ago tick.
    names = ['%s · %s' % (l, '—' if pd.isna(v) else '%.0f' % v) for l, v in zip(labels, now)]
    fig = go.Figure()
    fig.add_trace(go.Bar(x=now, y=names, orientation='h', name='This quarter', marker=dict(color=T.ACCENT),
                         width=0.5, hovertemplate='%{y}<extra>This quarter</extra>'))
    fig.add_trace(go.Scatter(x=year_ago, y=names, mode='markers', name='A year earlier',
                             marker=dict(size=14, color=T.INK, symbol='line-ns-open', line=dict(width=2)),
                             hovertemplate='A year earlier: %{x:.0f}<extra></extra>'))
    fig.update_xaxes(range=[0, 101], dtick=25, showgrid=True, gridcolor=T.GRID, ticks='')
    fig.update_yaxes(autorange='reversed', ticks='', tickfont=dict(color=T.INK_2))
    fig.update_layout(title='Pillar scores vs peers (0–100)', barcornerradius=4,
                      legend=dict(orientation='h', y=-0.12, yanchor='top', x=0))
    return T.finish(fig, height=320)


def multi_line(df, x, series, title, y_fmt='$,.2s', colors=None, y_title=None, zero_line=False):
    """Up to a few series of the SAME unit on one axis. Fixed color order; legend for 2+ series."""
    fig = go.Figure()
    scale, suffix = 1.0, ''
    if y_fmt.startswith('$'):   # money: show $40B / $250M (d3's "G" for billions reads wrong to finance readers)
        top = max([df[c].abs().max() for c, _ in series if df[c].notna().any()] or [0])
        scale, suffix = next(((d, s) for d, s in ((1e12, 'T'), (1e9, 'B'), (1e6, 'M'), (1e3, 'K')) if top >= d),
                             (1.0, ''))
    for i, (col, name) in enumerate(series):
        y = df[col] / scale
        hover = ('$%{y:,.2f}' + suffix) if y_fmt.startswith('$') else '%{y:' + y_fmt + '}'
        fig.add_trace(go.Scatter(x=df[x], y=y, mode='lines', name=name,
                                 line=dict(color=(colors or T.SERIES)[i], width=2),
                                 hovertemplate=hover + '<extra>' + name + '</extra>'))
    if zero_line:
        fig.add_hline(y=0, line=dict(color=T.AXIS, width=1))
    if y_fmt.startswith('$'):
        fig.update_yaxes(tickprefix='$', ticksuffix=suffix, tickformat=',.0f' if scale > 1 else ',.0f')
    else:
        fig.update_yaxes(tickformat=y_fmt)
    fig.update_xaxes(tickangle=0, nticks=8)
    fig.update_layout(title=title, hovermode='x unified')
    return T.finish(fig, height=290, y_title=y_title, legend=len(series) > 1)


def coverage_bars(df, x, y, title):
    fig = go.Figure(go.Bar(x=df[x], y=df[y], marker=dict(color=T.ACCENT), width=0.6,
                           hovertemplate='%{x}: <b>%{y:,}</b><extra></extra>'))
    fig.update_layout(title=title, barcornerradius=4)
    fig.update_yaxes(tickformat=',')
    return T.finish(fig, height=280, legend=False)
