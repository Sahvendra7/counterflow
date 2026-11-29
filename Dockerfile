# Condense custom transform image for cf-detector / cf-threat (CF_ROLE selects which; each deployment is its own connector).
FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
# pypi.org is blocked from Condense builds; use the Tsinghua mirror
RUN pip install --no-cache-dir -i https://pypi.tuna.tsinghua.edu.cn/simple -r requirements.txt
COPY cf ./cf
COPY road ./road
ENV PYTHONUNBUFFERED=1
EXPOSE 8080
CMD ["python", "-m", "cf.main"]
