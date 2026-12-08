FROM python:3.12-slim-bookworm
WORKDIR /opt/tidemark
COPY relay relay
COPY web web
COPY profiles profiles
ENV PYTHONDONTWRITEBYTECODE=1
EXPOSE 8167
CMD ["python", "-m", "relay", "--seed", "--archive", "/tmp/tidemark-archive", "--host", "0.0.0.0"]
