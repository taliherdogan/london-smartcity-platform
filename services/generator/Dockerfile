FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY api_poller.py energy_model.py producer.py ./

ENV PYTHONUNBUFFERED=1
CMD ["python", "producer.py"]
