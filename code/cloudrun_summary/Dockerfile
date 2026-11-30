# Cloud Run job image for the 8-K summary job. Build from a folder that holds this Dockerfile, requirements.txt,
# summarize_8k.py and live_poller.py (the summary job reuses the poller's SEC request helper).
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY summarize_8k.py live_poller.py ./
ENV PYTHONUNBUFFERED=1
# The job's arguments (--bucket, --apply, --max-new) are set on the Cloud Run job, not here. The Claude key
# (ANTHROPIC_API_KEY) and the SEC contact (SEC_CONTACT_EMAIL) come from Secret Manager on the job, never from this file.
ENTRYPOINT ["python", "summarize_8k.py"]
