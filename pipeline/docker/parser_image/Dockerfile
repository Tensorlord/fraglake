FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PARSER_BINARY=/opt/parser/parser.exe

WORKDIR /opt/parser

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && pip install --no-cache-dir boto3

# Rely on build context root (repo root). Adjust when invoking docker build with context '.'
COPY parsers/parser.exe ./parser.exe
COPY docker/parser_image/run_parser.py ./run_parser.py

RUN chmod +x ./parser.exe

ENTRYPOINT ["python", "/opt/parser/run_parser.py"]
