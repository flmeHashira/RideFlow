FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir confluent-kafka

COPY v2/producer.py /app/v2/producer.py

CMD ["python", "-u", "v2/producer.py"]