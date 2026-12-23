FROM python:3.12-slim-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PIP_NO_CACHE_DIR=1 TZ=UTC \
    PYTHONPATH=/app/src:/app

WORKDIR /app
COPY pyproject.toml ./
RUN python -c "import tomllib;p=tomllib.load(open('pyproject.toml','rb'))['project'];print('\n'.join(p['dependencies']+sum(p['optional-dependencies'].values(),[])))" > /tmp/req.txt \
    && pip install -r /tmp/req.txt
COPY docker/bake_jars.py /tmp/bake_jars.py
# A package server that does not answer once should not fail the whole build.
RUN for try in 1 2 3; do \
        python /tmp/bake_jars.py && break; \
        if [ "$try" = 3 ]; then exit 1; fi; \
        sleep 10; \
    done && rm -rf /tmp/ivy

COPY . .
RUN pip install --no-deps -e .
CMD ["outage-ledger", "--help"]
