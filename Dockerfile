FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN python -m pip install --no-cache-dir -r requirements.txt
COPY src ./src
COPY dashboard ./dashboard
COPY .streamlit ./.streamlit
ENV PYTHONPATH=/app/src PYTHONUNBUFFERED=1
