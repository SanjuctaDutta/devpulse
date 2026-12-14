# Container for the Stage 2 publisher, run as a Cloud Run job.
# Build from the repository root:
#   docker build -f ingestion/Dockerfile -t poller .
FROM python:3.11-slim

WORKDIR /app
COPY ingestion/requirements.txt ingestion/requirements.txt
RUN pip install --no-cache-dir -r ingestion/requirements.txt
COPY ingestion/ ingestion/

# PROJECT_ID and GITHUB_TOKEN are injected by Cloud Run (token from Secret Manager).
ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["sh", "-c", "python -m ingestion.pubsub_publisher --project \"$PROJECT_ID\" --topic raw-events --minutes 9"]
