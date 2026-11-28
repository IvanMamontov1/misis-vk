FROM python:3.11-slim
RUN pip install --no-cache-dir --default-timeout=120 --retries 10 "confluent-kafka>=2.6,<3" "trino>=0.330"
COPY scd2_consumer.py /app/scd2_consumer.py
RUN python /app/scd2_consumer.py --selftest
CMD ["python", "-u", "/app/scd2_consumer.py"]
