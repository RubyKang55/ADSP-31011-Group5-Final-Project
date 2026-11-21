"""Design tokens, Plotly template and small HTML helpers for the dashboard.

Colors are the validated reference palette from the dataviz method (categorical order is fixed and CVD-checked;
status colors are reserved for the health band and always carry an icon + label, never color alone).
"""
import math

import plotly.graph_objects as go
import plotly.io as pio

SURFACE = '#fcfcfb'
PAGE = '#f9f9f7'
INK = '#0b0b0b'
INK_2 = '#52514e'
MUTED = '#898781'
GRID = '#e1e0d9'
AXIS = '#c3c2b7'
BORDER = 'rgba(11,11,11,0.10)'
SERIES = ['#2a78d6', '#eb6834', '#1baf7a', '#eda100', '#e87ba4', '#008300', '#6250d6', '#e34948']
ACCENT = SERIES[0]
DEEMPH = '#c3c2b7'
BLUE_RAMP = {100: '#cde2fb', 200: '#9ec5f4', 300: '#6da7ec', 400: '#3987e5', 450: '#2a78d6', 550: '#1c5cab',
             650: '#104281'}
STATUS = {'good': '#0ca30c', 'warning': '#fab219', 'serious': '#ec835a', 'critical': '#d03b3b'}
UP_GOOD_TEXT = '#006300'
FONT = 'system-ui, -apple-system, "Segoe UI", Roboto, sans-serif'

BAND_STYLE = {  # band -> (status color, icon)
    'Strong': (STATUS['good'], '●'), 'Moderate': (STATUS['warning'], '●'), 'Weak': (STATUS['critical'], '●')}
TREND_STYLE = {'Improving': (STATUS['good'], '▲'), 'Declining': (STATUS['critical'], '▼'),
               'Steady': (MUTED, '▶'), 'Not enough history': (MUTED, '–')}

pio.templates['sec_health'] = go.layout.Template(layout=dict(
    font=dict(family=FONT, size=13, color=INK_2),
    paper_bgcolor=SURFACE, plot_bgcolor=SURFACE,
    colorway=SERIES,
    margin=dict(l=8, r=16, t=36, b=8),
    title=dict(font=dict(size=15, color=INK), x=0, xanchor='left', y=0.98),
    xaxis=dict(showgrid=False, linecolor=AXIS, linewidth=1, ticks='outside', tickcolor=AXIS, ticklen=4,
               tickfont=dict(color=MUTED), title=dict(font=dict(color=INK_2)), zeroline=False),
    yaxis=dict(showgrid=True, gridcolor=GRID, gridwidth=1, zeroline=False, linecolor=AXIS, tickfont=dict(color=MUTED),
               title=dict(font=dict(color=INK_2))),
    legend=dict(orientation='h', yanchor='bottom', y=1.02, xanchor='left', x=0, font=dict(color=INK_2),
                bgcolor='rgba(0,0,0,0)', title=dict(text='')),
    hoverlabel=dict(bgcolor='white', bordercolor=GRID, font=dict(family=FONT, color=INK, size=12)),
    hovermode='closest',
))
pio.templates.default = 'sec_health'

CSS = """
<style>
  html, body, [class*="css"] { font-family: %(font)s; }
  .block-container { padding-top: 1.6rem; padding-bottom: 3rem; max-width: 1320px; }
  h1, h2, h3 { letter-spacing: -0.01em; color: %(ink)s; }
  .kicker { color: %(muted)s; font-size: 0.78rem; text-transform: uppercase; letter-spacing: 0.06em; margin-bottom: 0.1rem; }
  .subtle { color: %(ink2)s; font-size: 0.92rem; }
  .muted { color: %(muted)s; font-size: 0.85rem; }
  .pill { display: inline-flex; align-items: center; gap: 6px; padding: 2px 10px; border-radius: 999px;
          border: 1px solid %(border)s; background: %(surface)s; font-size: 0.85rem; color: %(ink)s; white-space: nowrap; }
  .pill .dot { font-size: 0.75rem; line-height: 1; }
  .hero { font-size: 3.4rem; font-weight: 650; line-height: 1; color: %(ink)s; }
  .hero-sub { color: %(ink2)s; font-size: 0.95rem; margin-top: 0.35rem; }
  .filing { padding: 10px 0; border-bottom: 1px solid %(grid)s; }
  .filing:last-child { border-bottom: none; }
  .filing .meta { color: %(muted)s; font-size: 0.8rem; }
  .filing a { color: %(accent)s; text-decoration: none; font-weight: 550; }
  .banner { border: 1px solid %(border)s; background: #fff8e6; color: %(ink)s; padding: 8px 14px; border-radius: 10px;
            font-size: 0.88rem; margin-bottom: 0.8rem; }
  div[data-testid="stMetric"] { background: %(surface)s; }
  div[data-testid="stMetricValue"] { font-weight: 650; }
</style>
""" % dict(font=FONT, ink=INK, ink2=INK_2, muted=MUTED, border=BORDER, surface=SURFACE, grid=GRID, accent=ACCENT)


# ------------------------------------------------------------------------------------------------ formatting
def is_missing(v):
    return v is None or (isinstance(v, float) and math.isnan(v))


def money(v, digits=1):
    """$1.2B / $340.5M / $12.0K (auto-compact, sign kept)."""
    if is_missing(v):
        return '—'
    a = abs(v)
    for div, suf in ((1e12, 'T'), (1e9, 'B'), (1e6, 'M'), (1e3, 'K')):
        if a >= div:
            return '%s$%.*f%s' % ('-' if v < 0 else '', digits, a / div, suf)
    return '%s$%.0f' % ('-' if v < 0 else '', a)


def pct(v, digits=1, signed=False):
    if is_missing(v):
        return '—'
    return ('%+.*f%%' if signed else '%.*f%%') % (digits, 100 * v)


def num(v, digits=1):
    return '—' if is_missing(v) else '%.*f' % (digits, v)


def pill(text, color, icon='●'):
    from html import escape
    return '<span class="pill"><span class="dot" style="color:%s">%s</span>%s</span>' % (color, icon, escape(str(text)))


def band_pill(band):
    if is_missing(band) or band not in BAND_STYLE:
        return pill('Not scored', MUTED, '○')
    c, i = BAND_STYLE[band]
    return pill(band, c, i)


def trend_pill(trend):
    if is_missing(trend):
        return pill('Not scored', MUTED, '○')
    c, i = TREND_STYLE.get(trend, (MUTED, '•'))
    return pill(trend, c, i)


def finish(fig, height=320, y_title=None, x_title=None, legend=True):
    """Shared figure finishing: fixed height that includes the axis band, titles, legend only when needed."""
    fig.update_layout(height=height, showlegend=legend)
    if legend and fig.layout.legend.y in (None, 1.02):
        # Title on the first line, legend on its own line under it (never on top of each other).
        fig.update_layout(margin=dict(t=72), title=dict(y=0.985, yanchor='top', yref='container'),
                          legend=dict(y=1.0, yanchor='bottom', yref='paper'))
    if y_title is not None:
        fig.update_yaxes(title_text=y_title)
    if x_title is not None:
        fig.update_xaxes(title_text=x_title)
    return fig
