FROM python:3.11-slim
WORKDIR /app
COPY . .
RUN pip install kubernetes==29.0.0
ENTRYPOINT ["python", "-u", "scheduler.py"]
