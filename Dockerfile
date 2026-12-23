# syntax=docker/dockerfile:1
FROM python:3.12-slim

ARG VERSION=1.7.0

LABEL org.opencontainers.image.title="Any2HeliosDB" \
      org.opencontainers.image.description="Zero-JVM database migration toolkit and MCP server for Oracle, MySQL, PostgreSQL, SQL Server, and SQLite -> HeliosDB-Nano, HeliosProxy, or PostgreSQL." \
      org.opencontainers.image.source="https://github.com/HeliosDatabase/Any2HeliosDB" \
      org.opencontainers.image.vendor="HeliosDatabase" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.version="${VERSION}"

RUN apt-get update && apt-get install -y --no-install-recommends \
        gcc \
        g++ \
        unixodbc \
        unixodbc-dev \
        tdsodbc \
        ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY pyproject.toml README.md CHANGELOG.md LICENSE llms.txt ./
COPY src ./src

RUN pip install --no-cache-dir ".[all]" \
    && apt-get purge -y --auto-remove gcc g++ unixodbc-dev \
    && rm -rf /var/lib/apt/lists/*

RUN groupadd -r -g 999 a2h \
    && useradd -r -u 999 -g a2h -d /work -s /usr/sbin/nologin a2h \
    && mkdir -p /work \
    && chown -R a2h:a2h /work

USER a2h
WORKDIR /work

ENTRYPOINT ["a2h"]
CMD ["--help"]
