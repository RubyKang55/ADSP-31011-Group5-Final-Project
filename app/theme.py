"""Design tokens, Plotly template and HTML helpers.

Look and feel: inspired by the SEC.gov palette (navy header #003864, federal blue #005ea2, red #c31632, teal #37827d,
light grays, Public Sans), mostly blue. This dashboard is a student project built on public SEC data; it is not
affiliated with or endorsed by the U.S. Securities and Exchange Commission, and it uses no SEC logo or seal.

Chart colors were checked with the dataviz palette validator (light mode, white surface): the categorical order below
passes lightness band, chroma floor, colorblind separation (worst adjacent dE 10.3), normal-vision floor and 3:1
contrast. Status colors (health bands) are reserved for good/warning/critical and always come with an icon + label.
"""
import math
from html import escape

import plotly.graph_objects as go
import plotly.io as pio

# ---- SEC-inspired neutrals and brand
NAVY = '#003864'
NAVY_2 = '#0b2e57'
BLUE = '#005ea2'
BLUE_LIGHT = '#e7f2fb'
MINT = '#eaf3f2'
RED = '#c31632'
SURFACE = '#ffffff'
PAGE = '#f3f5f8'
INK = '#1b1b1b'
INK_2 = '#3d4551'
MUTED = '#71767a'
GRID = '#e6e8ea'
AXIS = '#c6cace'
BORDER = '#dfe1e2'
FONT = '"Public Sans", "Public Sans Web", -apple-system, "Segoe UI", Roboto, Helvetica, Arial, sans-serif'

# ---- data colors
SERIES = ['#005ea2', '#c27400', '#00897b', '#c31632', '#7a5fc0']        # validated order (see module docstring)
ACCENT = SERIES[0]
DEEMPH = '#b8c4d1'
BLUES = ['#e7f2fb', '#cfe3f6', '#a9cdee', '#73b0e3', '#3d8fd6', '#1a73c2', '#005ea2', '#004a80', '#003864']
DIVERGING = ('#c31632', '#eef0f2', '#005ea2')                             # decline / neutral / improve
STATUS = {'good': '#0ca30c', 'warning': '#fab219', 'critical': '#d03b3b'}

BAND_STYLE = {'Strong': (STATUS['good'], '●'), 'Moderate': (STATUS['warning'], '●'), 'Weak': (STATUS['critical'], '●')}
TREND_STYLE = {'Improving': (STATUS['good'], '▲'), 'Declining': (STATUS['critical'], '▼'),
               'Steady': (MUTED, '▶'), 'Not enough history': (MUTED, '–')}

pio.templates['sec_health'] = go.layout.Template(layout=dict(
    font=dict(family=FONT, size=13, color=INK_2),
    paper_bgcolor=SURFACE, plot_bgcolor=SURFACE, colorway=SERIES,
    margin=dict(l=8, r=16, t=40, b=8),
    title=dict(font=dict(size=15, color=NAVY, family=FONT), x=0, xanchor='left', y=0.98),
    xaxis=dict(showgrid=False, linecolor=AXIS, linewidth=1, ticks='outside', tickcolor=AXIS, ticklen=4,
               tickfont=dict(color=MUTED), title=dict(font=dict(color=INK_2)), zeroline=False),
    yaxis=dict(showgrid=True, gridcolor=GRID, gridwidth=1, zeroline=False, linecolor=AXIS, tickfont=dict(color=MUTED),
               title=dict(font=dict(color=INK_2))),
    legend=dict(orientation='h', yanchor='bottom', y=1.02, xanchor='left', x=0, font=dict(color=INK_2),
                bgcolor='rgba(0,0,0,0)', title=dict(text='')),
    hoverlabel=dict(bgcolor='white', bordercolor=BORDER, font=dict(family=FONT, color=INK, size=12)),
    hovermode='closest'))
pio.templates.default = 'sec_health'

CSS = """
<style>
@import url('https://fonts.googleapis.com/css2?family=Public+Sans:wght@400;500;600;700;800&display=swap');
html, body, [class*="css"], .stMarkdown, .stText, button, input, select, textarea { font-family: %(font)s !important; }
.stApp { background: %(page)s; }
.block-container { padding-top: 1.2rem; padding-bottom: 3rem; max-width: 1380px; }
h1, h2, h3, h4 { color: %(navy)s; letter-spacing: -0.01em; font-weight: 700; }
h4 { margin-top: 0.6rem; }
a { color: %(blue)s; }

/* sidebar: SEC navy */
section[data-testid="stSidebar"] { background: %(navy)s; }
section[data-testid="stSidebar"] * { color: #ffffff !important; }
section[data-testid="stSidebar"] a[data-testid="stSidebarNavLink"]:hover { background: rgba(255,255,255,0.10); }
section[data-testid="stSidebar"] a[aria-current="page"] { background: rgba(255,255,255,0.16) !important; border-left: 4px solid #73b0e3; }
section[data-testid="stSidebar"] .side-note { color: #cfe3f6 !important; font-size: 0.8rem; line-height: 1.35; }

/* bordered containers = white cards with a thin blue top rule */
div[data-testid="stVerticalBlockBorderWrapper"]:has(> div > div[data-testid="stVerticalBlock"]) {
  background: %(surface)s; border: 1px solid %(border)s !important; border-top: 3px solid %(blue)s !important;
  border-radius: 6px; box-shadow: 0 1px 2px rgba(0, 56, 100, 0.06); }

/* page header band */
.hero-band { background: linear-gradient(100deg, %(navy)s 0%%, %(navy2)s 55%%, %(blue)s 100%%); color: #fff;
  border-radius: 8px; padding: 22px 26px 20px 26px; margin: 0 0 16px 0; position: relative; overflow: hidden; }
.hero-band:after { content: ""; position: absolute; right: -60px; top: -60px; width: 260px; height: 260px;
  border-radius: 50%%; background: rgba(255,255,255,0.06); }
.hero-band .eyebrow { text-transform: uppercase; letter-spacing: 0.12em; font-size: 0.72rem; color: #a9cdee; font-weight: 700; }
.hero-band h1 { color: #ffffff; margin: 2px 0 6px 0; font-size: 2.0rem; line-height: 1.15; }
.hero-band .lede { color: #dbe9f6; font-size: 0.98rem; max-width: 920px; }
.hero-band .chips { margin-top: 12px; display: flex; flex-wrap: wrap; gap: 8px; }
.chip { display: inline-flex; align-items: center; gap: 6px; background: rgba(255,255,255,0.12);
  border: 1px solid rgba(255,255,255,0.25); color: #fff; border-radius: 999px; padding: 3px 12px; font-size: 0.82rem; }

/* KPI tiles */
.kpis { display: grid; grid-template-columns: repeat(auto-fit, minmax(118px, 1fr)); gap: 10px; margin: 4px 0 14px 0; }
.kpi { background: %(surface)s; border: 1px solid %(border)s; border-left: 4px solid %(blue)s; border-radius: 6px;
  padding: 12px 14px 10px 14px; }
.kpi .label { color: %(muted)s; font-size: 0.76rem; text-transform: uppercase; letter-spacing: 0.06em; font-weight: 600; }
.kpi .value { color: %(navy)s; font-size: 1.7rem; font-weight: 700; line-height: 1.2; margin-top: 2px; }
.kpi .sub { color: %(ink2)s; font-size: 0.8rem; margin-top: 2px; }
.kpi .up { color: #006300; font-weight: 600; } .kpi .down { color: %(red)s; font-weight: 600; }

/* misc */
.kicker { color: %(blue)s; font-size: 0.74rem; text-transform: uppercase; letter-spacing: 0.1em; font-weight: 700; }
.section-title { color: %(navy)s; font-weight: 700; font-size: 1.15rem; margin: 18px 0 6px 0;
  padding-bottom: 6px; border-bottom: 2px solid %(blue_light)s; }
.subtle { color: %(ink2)s; font-size: 0.92rem; }
.muted { color: %(muted)s; font-size: 0.85rem; }
.pill { display: inline-flex; align-items: center; gap: 6px; padding: 2px 10px; border-radius: 999px;
  border: 1px solid %(border)s; background: %(surface)s; font-size: 0.84rem; color: %(ink)s; white-space: nowrap; }
.pill .dot { font-size: 0.75rem; line-height: 1; }
.hero-score { font-size: 4rem; font-weight: 800; line-height: 1; color: %(navy)s; }
.hero-sub { color: %(ink2)s; font-size: 0.95rem; margin-top: 0.3rem; }
.filing { padding: 10px 2px; border-bottom: 1px solid %(grid)s; }
.filing:last-child { border-bottom: none; }
.filing .meta { color: %(muted)s; font-size: 0.8rem; }
.filing a { color: %(blue)s; text-decoration: none; font-weight: 600; }
.filing .who { color: %(navy)s; font-weight: 600; }
.ai-sum { margin-top: 4px; padding: 6px 10px; background: %(blue_light)s; border-left: 3px solid %(blue)s;
  border-radius: 4px; font-size: 0.88rem; color: %(ink)s; }
.ai-sum.none { background: transparent; border-left-color: %(border)s; color: %(muted)s; }
.ai-sum .ai-tag { display: inline-block; font-size: 0.7rem; font-weight: 700; text-transform: uppercase;
  letter-spacing: 0.05em; color: %(blue)s; border: 1px solid %(blue)s; border-radius: 999px; padding: 0 6px;
  margin-right: 4px; background: %(surface)s; }
.ai-sum a { font-weight: 600; }
.live-tag { display: inline-block; font-size: 0.7rem; font-weight: 700; text-transform: uppercase;
  letter-spacing: 0.05em; color: #ffffff; background: #00897b; border-radius: 999px; padding: 0 7px;
  margin-left: 2px; vertical-align: 1px; }
.banner { border: 1px solid #f1c21b; background: #fff7e0; color: %(ink)s; padding: 8px 14px; border-radius: 6px;
  font-size: 0.86rem; margin-bottom: 12px; }
.footnote { color: %(muted)s; font-size: 0.78rem; border-top: 1px solid %(border)s; padding-top: 10px; margin-top: 28px; }
div[data-testid="stExpander"] details { background: %(surface)s; border-color: %(border)s; }
</style>
""" % dict(font=FONT, page=PAGE, navy=NAVY, navy2=NAVY_2, blue=BLUE, blue_light=BLUE_LIGHT, surface=SURFACE,
           border=BORDER, muted=MUTED, ink=INK, ink2=INK_2, red=RED, grid=GRID)


# ------------------------------------------------------------------------------------------------- formatting
def is_missing(v):
    return v is None or (isinstance(v, float) and math.isnan(v))


def money(v, digits=1):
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


def num(v, digits=0):
    return '—' if is_missing(v) else '{:,.{d}f}'.format(v, d=digits)


def pill(text, color, icon='●'):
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


def hero(eyebrow, title, lede, chips=()):
    chip_html = ''.join('<span class="chip">%s</span>' % escape(str(c)) for c in chips if c)
    return ('<div class="hero-band"><div class="eyebrow">%s</div><h1>%s</h1><div class="lede">%s</div>'
            '<div class="chips">%s</div></div>' % (escape(eyebrow), escape(title), lede, chip_html))


def kpis(items):
    """items: (label, value, sub_html or None). Sub may contain <span class="up|down">."""
    cells = ''.join('<div class="kpi"><div class="label">%s</div><div class="value">%s</div>%s</div>'
                    % (escape(l), escape(str(v)), '<div class="sub">%s</div>' % s if s else '')
                    for l, v, s in items)
    return '<div class="kpis">%s</div>' % cells


def delta_html(v, fmt='pct', good_when_up=True, suffix=' vs a year ago'):
    if is_missing(v):
        return None
    good = (v >= 0) == good_when_up
    txt = (pct(v, signed=True) if fmt == 'pct' else ('%+.1f pts' % (100 * v) if fmt == 'pts' else '%+.0f' % v))
    return '<span class="%s">%s %s</span>%s' % ('up' if good else 'down', '▲' if v >= 0 else '▼', txt, suffix)


def _val(r, name):
    v = getattr(r, name, None)
    try:
        if v is None or v != v:   # None / NaN / pandas NA
            return None
    except (TypeError, ValueError):
        return None
    return v


def short_label(text, n=80):
    """Long 8-K item labels cut at about n characters (Ruby, 2026-12-01: Item 5.02 labels wrapped to 8+ lines); the
    full text stays in the hover tooltip."""
    s = '' if text is None or (isinstance(text, float) and math.isnan(text)) else str(text)
    if len(s) <= n:
        return escape(s)
    cut = s[:n].rsplit(' ', 1)[0].rstrip(' ,;:') or s[:n]
    return '<span title="%s">%s…</span>' % (escape(s), escape(cut))


def live_badge(r):
    """'Live' badge for filings that came from the live SEC poller (Ruby's source column), so the demo shows them."""
    return (' <span class="live-tag" title="Picked up by the live SEC poller (checks the SEC feed every 10 minutes)">'
            'Live</span>' if _val(r, 'source') == 'live' else '')


def summary_html(r):
    """Ruby's 8-K summary for one filing row (itertuples). 'summarized' -> the AI summary, labeled AI-generated, with
    the SEC link; any other status -> her fixed "No summary available..." text, muted; no summary row -> nothing."""
    text, status, link = _val(r, 'summary_text'), _val(r, 'summary_status'), _val(r, 'filing_link')
    if not text:
        return ''
    if status != 'summarized':
        return '<div class="ai-sum none">%s</div>' % escape(str(text))
    src = (' <a href="%s" target="_blank" rel="noopener">Read the filing on sec.gov</a>' % escape(str(link))
           if link else '')
    return ('<div class="ai-sum"><span class="ai-tag">AI-generated</span> %s%s</div>' % (escape(str(text)), src))


def section(title):
    return '<div class="section-title">%s</div>' % escape(title)


def finish(fig, height=320, y_title=None, x_title=None, legend=True):
    fig.update_layout(height=height, showlegend=legend)
    if y_title is not None:
        fig.update_yaxes(title_text=y_title)
    if x_title is not None:
        fig.update_xaxes(title_text=x_title)
    if legend and fig.layout.legend.y in (None, 1.02):
        fig.update_layout(margin=dict(t=74), title=dict(y=0.985, yanchor='top', yref='container'),
                          legend=dict(y=1.0, yanchor='bottom', yref='paper'))
    return fig
