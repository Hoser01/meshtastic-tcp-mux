FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY meshtastic_tcp_mux.py audit_stream.py ./

CMD ["python", "-u", "meshtastic_tcp_mux.py"]

