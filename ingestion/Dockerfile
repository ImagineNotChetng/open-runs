FROM python:3.12-slim
WORKDIR /app/ingestion
ENV PYTHONDONTWRITEBYTECODE=1
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY src/ src/
ENTRYPOINT ["python", "-u", "src/main.py"]
CMD ["--live"]
