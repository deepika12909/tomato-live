FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app ./app
COPY scripts ./scripts
ENV DB_PATH=/data/tomato.db EVAL_ENABLED=1 WEBHOOK_SECRET=whsec_aiopen_r2_test PORT=8000
VOLUME /data
EXPOSE 8000
# ONE worker on purpose: geo index + SSE hub are in-process (see ARCHITECTURE.md)
CMD ["sh", "-c", "uvicorn app.main:app --host 0.0.0.0 --port ${PORT} --workers 1"]
