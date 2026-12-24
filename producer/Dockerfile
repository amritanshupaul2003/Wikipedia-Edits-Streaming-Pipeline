FROM python:3.12-slim
WORKDIR /app
COPY producer/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY producer producer
USER nobody
CMD ["python", "-u", "-m", "producer.main"]
