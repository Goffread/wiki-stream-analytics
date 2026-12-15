# Образ producer. Сборка из корня репозитория: docker compose build producer
# (build context = корень, потому что requirements.txt лежит там).
FROM python:3.13.18-slim

# Вывод print/logging сразу в docker logs, без буфера; без .pyc в образе.
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# Не root: процессу не нужны права администратора внутри контейнера.
# Наверху: от кода не зависит, и правка кода не заставит выполнять его заново.
RUN useradd --create-home --uid 10001 app

# Сначала только зависимости: этот слой пересобирается, лишь когда меняется requirements.txt.
COPY requirements.txt .
RUN pip install -r requirements.txt

# Код меняется чаще всего — поэтому последним (проверено: при правке кода pip install — CACHED).
COPY producer/ producer/

USER app

CMD ["python", "-m", "producer.wiki_producer"]
