# Build context: ./services (để chép thư viện dùng chung day28common)
FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /srv
COPY mcp/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY day28common ./day28common
COPY mcp/app ./app
RUN useradd --system --uid 10001 app
USER app
EXPOSE 8000
CMD ["python", "-m", "app.run"]
