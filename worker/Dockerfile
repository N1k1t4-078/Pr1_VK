# syntax=docker/dockerfile:1
FROM python:3.11-slim-bookworm
WORKDIR /app
RUN --mount=type=bind,target=/src \
    pip install --no-cache-dir -r /src/requirements.txt && \
    cp /src/materialize.py /src/query.py /app/
CMD ["python", "-u", "/app/materialize.py"]
