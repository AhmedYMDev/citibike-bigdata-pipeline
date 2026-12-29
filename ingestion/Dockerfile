FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY gbfs_producer.py .
USER nobody
CMD ["python", "-u", "gbfs_producer.py"]
