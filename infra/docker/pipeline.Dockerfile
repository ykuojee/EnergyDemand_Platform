FROM python:3.11.12-slim-bookworm@sha256:dbf1de478a55d6763afaa39c2f3d7b54b25230614980276de5cacdde79529d0c

RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && apt-get clean && rm -rf /var/lib/apt/lists/* \
    && ln -s /usr/lib/jvm/java-17-openjdk-$(dpkg --print-architecture) /opt/java
COPY requirements/compliance-lock.txt /tmp/compliance-lock.txt
RUN pip install --no-cache-dir -r /tmp/compliance-lock.txt \
    && useradd --uid 10001 --create-home energy \
    && mkdir -p /opt/energy/data && chown -R energy:energy /opt/energy
WORKDIR /opt/energy
USER energy
ENV JAVA_HOME=/opt/java
ENV PYTHONPATH=/opt/energy/src
ENV SPARK_LOCAL_IP=127.0.0.1
ENV ENERGY_IVY_DIR=/opt/energy/data/ivy-delta
ENTRYPOINT ["python"]
CMD ["--help"]
