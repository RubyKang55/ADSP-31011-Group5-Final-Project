# Cloud Run job image for the live poller. Build from a folder that holds this Dockerfile, requirements.txt and live_poller.py.
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY live_poller.py .
ENV STORE=lib PYTHONUNBUFFERED=1
# The job's arguments (--bucket, --apply, --max-new) are set on the Cloud Run job, not here.
ENTRYPOINT ["python", "live_poller.py"]
