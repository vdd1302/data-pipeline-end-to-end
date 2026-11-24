# Image dùng chung cho các service Airflow (api, scheduler, dag-processor, init).
# Build context = thư mục gốc dự án (xem docker-compose.yml -> x-common.build).
FROM apache/airflow:3.1.8

# Cài Chromium + chromedriver + Xvfb (màn hình ảo) để crawler chạy được trong container.
USER root
RUN apt-get update && apt-get install -y --no-install-recommends chromium chromium-driver xvfb \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

# Cài thư viện Python của dự án. Ghim apache-airflow==3.1.8 để pip không nâng/hạ bản Airflow.
USER airflow
COPY requirements.txt /tmp/market-requirements.txt
RUN pip install --no-cache-dir 'apache-airflow==3.1.8' -r /tmp/market-requirements.txt
