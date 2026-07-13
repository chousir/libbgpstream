# Archiver image. Also carries the mock producer/server and the Python
# structural validator so the test stack needs only this one image + the Rust
# verifier image.
FROM python:3.12-slim

WORKDIR /app

# gosu lets the entrypoint drop root -> PUID:PGID after fixing bind-mount perms.
RUN apt-get update \
    && apt-get install -y --no-install-recommends gosu \
    && rm -rf /var/lib/apt/lists/*

# confluent-kafka ships manylinux wheels with librdkafka bundled, so no apt libs
# are needed for a normal build.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY bmp_archiver ./bmp_archiver
COPY mock ./mock
COPY verify/structural.py ./verify/structural.py
COPY config ./config
COPY docker-entrypoint.sh /usr/local/bin/docker-entrypoint.sh
RUN chmod +x /usr/local/bin/docker-entrypoint.sh

ENV BMP_OUTPUT_DIR=/data \
    PYTHONUNBUFFERED=1 \
    PUID=1000 \
    PGID=1000
VOLUME ["/data"]

# Starts as root so the entrypoint can chown a bind-mounted /data, then drops to
# PUID:PGID via gosu. Override with `--user` to skip that and run as-is.
ENTRYPOINT ["/usr/local/bin/docker-entrypoint.sh"]
CMD ["python", "-m", "bmp_archiver.main", "-c", "config/config.yaml"]
