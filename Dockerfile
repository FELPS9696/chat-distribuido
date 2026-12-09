FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /srv

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY wsgi.py .

RUN useradd --system --uid 10001 chat
USER 10001
EXPOSE 5000

# gthread: cada conexão SSE ocupa uma thread; 200 threads => ~200 streams por réplica.
CMD ["gunicorn", "-k", "gthread", "--workers", "1", "--threads", "200", \
     "--timeout", "60", "--graceful-timeout", "20", "--bind", "0.0.0.0:5000", "wsgi:app"]
