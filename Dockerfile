FROM python:3.11-slim-bookworm
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
# Debian names the JVM dir by dpkg arch (amd64 / arm64); expose an arch-neutral path.
# (TARGETARCH is empty under the legacy builder, so ask dpkg instead.)
RUN ln -s /usr/lib/jvm/java-17-openjdk-$(dpkg --print-architecture) /usr/lib/jvm/java-17
ENV JAVA_HOME=/usr/lib/jvm/java-17 \
    PROJECT_ROOT=/app \
    PYTHONUNBUFFERED=1
WORKDIR /app
COPY pyproject.toml ./
COPY pipeline/__init__.py pipeline/__init__.py
COPY agents/__init__.py agents/__init__.py
COPY evals/__init__.py evals/__init__.py
RUN pip install --no-cache-dir -e ".[dev]"
