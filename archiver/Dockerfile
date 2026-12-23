# Образ archiver. Сборка из корня репозитория: docker compose build archiver
FROM python:3.13.18-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

RUN useradd --create-home --uid 10001 app

COPY archiver/requirements.txt archiver-requirements.txt
RUN pip install -r archiver-requirements.txt

COPY archiver/ archiver/

USER app

CMD ["python", "-m", "archiver.archiver"]
