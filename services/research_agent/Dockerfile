# Build context: ./services
FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /srv
COPY research_agent/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY day28common ./day28common
COPY research_agent/app.py ./app.py
RUN useradd --system --uid 10001 app
USER app
EXPOSE 8000
CMD ["python", "app.py"]
