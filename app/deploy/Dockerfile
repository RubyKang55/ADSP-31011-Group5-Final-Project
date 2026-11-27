# Cloud Run image for the Streamlit dashboard. Built by code/deploy_dashboard.ps1 / .sh from a staging folder that
# holds app/ (with a copy of the extract in app/data/app_v1), docs/pilot_handcheck_*.csv and .streamlit/config.toml.
FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PORT=8080
WORKDIR /srv

COPY app/requirements.txt app/deploy/requirements-cloudrun.txt /tmp/
RUN pip install --no-cache-dir -r /tmp/requirements.txt -r /tmp/requirements-cloudrun.txt

COPY .streamlit /srv/.streamlit
COPY docs /srv/docs
COPY app /srv/app

# Run as an unprivileged user; it only needs to write the refreshed extract under app/data.
RUN useradd --create-home --uid 10001 dash && chown -R dash /srv/app/data
USER dash

# 1) try to download the newest extract (keeps the baked-in copy on any error), 2) start Streamlit on Cloud Run's port.
CMD ["sh", "-c", "python app/fetch_data.py; exec streamlit run app/streamlit_app.py --server.port=${PORT} --server.address=0.0.0.0 --server.headless=true --server.runOnSave=false --server.fileWatcherType=none --browser.gatherUsageStats=false"]
