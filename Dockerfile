FROM python:3.11-slim

WORKDIR /srv
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app ./app
COPY static ./static

# 五个进程（mock / backend-a / backend-b / backend-c / gateway）共用同一镜像，
# 靠启动命令区分
ENV PYTHONUNBUFFERED=1
EXPOSE 8000
