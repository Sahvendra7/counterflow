# Condense custom app image. CF_ROLE selects ingest | detector | threat (each deployment counts as its own connector).
FROM python:3.11-slim
WORKDIR /app
# Condense's builder cannot reach pypi.org: install the vendored pure-Python wheel, no network needed
COPY wheels ./wheels
RUN pip install --no-cache-dir --no-index --find-links=./wheels kafka-python
COPY cf ./cf
COPY road ./road
ENV PYTHONUNBUFFERED=1 PORT=8080
EXPOSE 8080
CMD ["python", "-m", "cf.main"]
