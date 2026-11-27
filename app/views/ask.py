"""Ask a question in plain English (Ruby's idea): Snowflake Cortex Analyst answers from the semantic view
SEC_HEALTH_SV, the same definitions Claude uses through the MCP server SEC_HEALTH_MCP."""
from html import escape

import streamlit as st

import cortex
import theme as T

EXAMPLES = ['Which industry groups had the most companies improving in CY2025 Q4?',
            'What was the average health score by industry group in CY2025 Q4?',
            'Which companies in Business Services had the highest health score in CY2025 Q4?',
            'How many companies were Strong, Moderate and Weak in CY2025 Q4?']


def render():
    st.markdown(T.hero('Ask a question', 'Ask the data in plain English',
                       'Type a question about company or industry health. Snowflake Cortex Analyst turns it into SQL '
                       'on our semantic view (one definition per metric), runs it with a read-only role, and shows '
                       'the answer with the SQL it used. Claude over MCP uses the same semantic view.',
                       chips=['Snowflake Cortex Analyst', 'semantic view SEC_HEALTH_SV', 'read-only role']),
                unsafe_allow_html=True)
    try:
        cfg = cortex.config()
    except ValueError as e:
        st.error(str(e))
        return
    if cfg is None:
        with st.container(border=True):
            st.markdown('**Not connected on this computer yet.** The box needs a Snowflake personal access token, '
                        'which each person creates for themselves (it works like a password, so it is never in '
                        'GitHub).')
            st.markdown('1. In Snowsight: profile → Settings → Authentication → Programmatic access tokens → '
                        'Generate, restricted to role `SEC_HEALTH_ANALYST`.\n'
                        '2. Put it in `.streamlit/secrets.toml` (git-ignored):\n')
            st.code('[snowflake]\naccount_url = "https://JAVQZEO-GF06439.snowflakecomputing.com"\n'
                    'token = "<your token>"', language='toml')
            st.markdown('3. Restart the dashboard. Until then, try these questions in Snowsight (AI & ML → Cortex '
                        'Analyst → SEC_HEALTH_SV) or through Claude over MCP:')
            for e in EXAMPLES:
                st.markdown('- ' + e)
        return

    cols = st.columns(len(EXAMPLES))
    for i, e in enumerate(EXAMPLES):
        if cols[i].button(e, key='ex%d' % i, use_container_width=True):
            st.session_state['ask_q'] = e
    question = st.text_input('Your question', key='ask_q', placeholder=EXAMPLES[0])
    if not question:
        return
    with st.spinner('Asking Cortex Analyst…'):
        try:
            res = cortex.ask(question, cfg)
        except Exception as e:   # show the reason (bad token, network policy, quota) instead of a stack trace
            st.error('Could not get an answer: %s' % e)
            return
    with st.container(border=True):
        if res['text']:
            st.markdown('<div class="kicker">Cortex Analyst understood</div><div class="subtle">%s</div>'
                        % escape(res['text']), unsafe_allow_html=True)
        if res['table'] is not None:
            st.dataframe(res['table'], hide_index=True, use_container_width=True)
        elif not res['sql']:
            st.info('No SQL for this question. Try one of the suggestions below or rephrase it.')
        if res['sql']:
            with st.expander('SQL it ran'):
                st.code(res['sql'], language='sql')
        for s in res['suggestions'][:4]:
            st.markdown('- ' + escape(s))
    st.caption('Answers come from the same Gold and Platinum tables as the rest of the dashboard (Snowflake reads them '
               'in place, no copy). Check important numbers on the company pages. Not investment advice.')
