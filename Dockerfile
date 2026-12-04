FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /code

# Poetry той же версии, что у тебя локально (poetry --version -> 2.5.1)
RUN pip install --no-cache-dir poetry==2.5.1

# Сначала только файлы с зависимостями: если код поменялся, а пакеты нет,
# Docker возьмёт этот слой из кэша и не будет ставить пакеты заново.
COPY pyproject.toml poetry.lock ./

# virtualenvs.create false: в контейнере окружение не нужно, ставим прямо в системный Python.
# --only main: без dev-группы (pytest, matplotlib, ruff в образ не попадут).
RUN poetry config virtualenvs.create false \
 && poetry install --only main --no-interaction --no-ansi

COPY alembic.ini .
COPY proto ./proto
COPY migrations ./migrations
COPY app ./app

# The command is set per service in docker-compose.yml.