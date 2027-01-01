FROM python:3.11.12-slim-bookworm@sha256:dbf1de478a55d6763afaa39c2f3d7b54b25230614980276de5cacdde79529d0c
WORKDIR /app
COPY requirements/dashboard-lock.txt /tmp/dashboard-lock.txt
RUN pip install --no-cache-dir -r /tmp/dashboard-lock.txt && useradd --uid 10001 --create-home energy
USER energy
ENV PYTHONPATH=/app/src
