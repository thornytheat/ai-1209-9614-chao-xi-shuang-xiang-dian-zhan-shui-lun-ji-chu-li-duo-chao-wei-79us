FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src

WORKDIR /app

COPY pyproject.toml requirements.txt ./
COPY config ./config
COPY src ./src
COPY tests ./tests

EXPOSE 8000

CMD ["python", "-m", "tidal_turbine_revert.cli", "serve", "--host", "0.0.0.0", "--port", "8000"]
