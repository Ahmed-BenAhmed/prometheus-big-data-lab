FROM python:3.11-slim
WORKDIR /app
RUN pip install --no-cache-dir prometheus_client
COPY fake_streaming_exporter.py /app/
EXPOSE 9200
CMD ["python", "/app/fake_streaming_exporter.py"]
