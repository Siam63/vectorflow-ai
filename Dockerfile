FROM python:3.13-slim
WORKDIR /srv
ENV PYTHONUNBUFFERED=1
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app app
COPY worker worker
RUN useradd --create-home vectorflow && mkdir -p storage/uploads && chown -R vectorflow storage
USER vectorflow
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
