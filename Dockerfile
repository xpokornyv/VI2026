# PyLucene environment for VI2026 (Consultation 4).
#
# Stage 1 compiles JCC and PyLucene from the official Apache source release
# (Lucene is built with its own Gradle wrapper). Stage 2 is a slim runtime
# that only contains the JRE and the two built wheels. Project data and the
# Lucene index are NOT copied into the image; they are bind-mounted at /app
# (see docker-compose.yml).
#
# Versions (mutually compatible, see docs/consultation_4.md):
#   Python 3.11 (same as the project venv), OpenJDK 17 (Debian bookworm),
#   PyLucene 9.12.0 = Apache Lucene 9.12.0, JCC 3.x bundled in the release.

ARG PYTHON_IMAGE=python:3.11-slim-bookworm

FROM ${PYTHON_IMAGE} AS build

ARG PYLUCENE_VERSION=9.12.0
ARG PYLUCENE_SHA256=5d7223e87883e64ec0cd3e62a983a4bf50dce68c997081c8989e233b90cee115

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
        default-jdk-headless build-essential curl ca-certificates \
 && rm -rf /var/lib/apt/lists/*

# default-java is a stable symlink on every Debian architecture. JCC's setup.py only knows
# the Temurin/legacy JRE layouts on Linux, so the linker flags for the Debian JDK layout
# (lib/ and lib/server/) are given explicitly; ';' separates the arguments.
ENV JCC_JDK=/usr/lib/jvm/default-java \
    JCC_ARGSEP=";" \
    JCC_LFLAGS="-L/usr/lib/jvm/default-java/lib;-ljava;-L/usr/lib/jvm/default-java/lib/server;-ljvm;-Wl,-rpath=/usr/lib/jvm/default-java/lib:/usr/lib/jvm/default-java/lib/server"

# JCC 3.14 detects setuptools via pkg_resources.extern.packaging (removed in setuptools 71);
# with a newer setuptools it silently builds without --shared support, which PyLucene needs.
RUN pip install --no-cache-dir "setuptools==69.5.1" wheel build

WORKDIR /build
RUN curl -fsSL -o pylucene.tar.gz \
        "https://archive.apache.org/dist/lucene/pylucene/pylucene-${PYLUCENE_VERSION}-src.tar.gz" \
 && echo "${PYLUCENE_SHA256}  pylucene.tar.gz" | sha256sum -c - \
 && tar -xzf pylucene.tar.gz --strip-components=1 \
 && rm pylucene.tar.gz

# 1) JCC (C++ code generator / Python<->Java bridge), shared mode.
RUN cd jcc \
 && python -m build --no-isolation --wheel \
 && pip install --no-cache-dir dist/*.whl

# 2) Lucene jars (Gradle wrapper) + JCC-generated wrappers -> lucene wheel.
# Docker Desktop has no IPv6 route; without preferIPv4Stack the Gradle JVM picks the IPv6
# address of plugins.gradle.org and fails with "Network is unreachable".
# Gradle downloads its plugins/dependencies; transient DNS/network errors are retried.
ENV JAVA_TOOL_OPTIONS="-Djava.net.preferIPv4Stack=true"
RUN for attempt in 1 2 3 4 5; do \
        make lucene && break; \
        echo "Gradle attempt $attempt failed, retrying"; sleep 20; \
    done \
 && test -f lucene-java-${PYLUCENE_VERSION}/lucene/core/build/runtimeJars/lucene-core-${PYLUCENE_VERSION}-SNAPSHOT.jar
RUN make compile \
        MODERN_PACKAGING=true \
        PYTHON=python \
        JCC="python -m jcc --shared" \
        NUM_FILES=16 \
 && mkdir -p /wheels \
 && cp jcc/dist/*.whl dist/lucene-*.whl /wheels/ \
 && cd / && rm -rf /build /root/.gradle /root/.cache


FROM ${PYTHON_IMAGE} AS runtime

# JCC links against libjvm.so under /usr/lib/jvm/default-java (same path as at build time).
RUN apt-get update \
 && apt-get install -y --no-install-recommends default-jre-headless \
 && rm -rf /var/lib/apt/lists/*
ENV JCC_JDK=/usr/lib/jvm/default-java \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

COPY --from=build /wheels /wheels
COPY requirements-lucene.txt /tmp/requirements-lucene.txt
RUN pip install --no-cache-dir /wheels/*.whl -r /tmp/requirements-lucene.txt \
 && python -c "import lucene; vm = lucene.initVM(vmargs=['-Djava.awt.headless=true']); print('PyLucene', lucene.VERSION, 'OK')"

WORKDIR /app
CMD ["python", "main.py", "lucene", "--help"]
