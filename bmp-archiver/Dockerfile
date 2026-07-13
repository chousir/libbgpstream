# Archiver image. Also carries the mock producer/server and the Python
# structural validator so the test stack needs only this one image + the Rust
# verifier image.
FROM python:3.12-slim

WORKDIR /app

# confluent-kafka ships manylinux wheels with librdkafka bundled, so no apt libs
# are needed for a normal build.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY bmp_archiver ./bmp_archiver
COPY mock ./mock
COPY verify/structural.py ./verify/structural.py
COPY config ./config

ENV BMP_OUTPUT_DIR=/data \
    PYTHONUNBUFFERED=1
VOLUME ["/data"]

# Run as non-root; /data is created/owned at runtime via the compose volume.
RUN useradd -m -u 10001 archiver
USER archiver

ENTRYPOINT ["python", "-m", "bmp_archiver.main"]
CMD ["-c", "config/config.yaml"]
