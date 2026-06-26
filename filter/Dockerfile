FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY filter_service.py .
COPY config.yaml .

EXPOSE 8100

CMD ["python", "filter_service.py"]
