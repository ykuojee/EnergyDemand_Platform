"""Opt-in local Docker integration: interrupt Kafka during an active Spark query.

Run only against this project's local compose broker, never against shared Kafka.
The two probe records are historical Elexon rows explicitly marked as replay.
"""
import json
import os
import signal
import subprocess
import sys
import time
import uuid
from pathlib import Path

import pytest
from confluent_kafka import KafkaException, Producer
from minio import Minio
from minio.error import S3Error

from energy.ingestion.stream import RAW_TOPIC, ensure_topics, event

pytestmark = pytest.mark.skipif(os.getenv("RUN_KAFKA_OUTAGE_TEST") != "1", reason="requires explicit local Docker outage test")
ROOT = Path(__file__).resolve().parents[2]


def wait_for(predicate, timeout, process=None):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process is not None and process.poll() is not None:
            raise RuntimeError(f"Spark terminated unexpectedly: {process.returncode}")
        if predicate():
            return
        time.sleep(0.5)
    raise TimeoutError("timed out waiting for Spark output")


def test_active_stream_recovers_after_broker_pause(tmp_path):
    samples = sorted((ROOT / "data" / "staging" / "raw").rglob("*.json"))
    if not samples:
        pytest.skip("a locally collected Elexon response is required")
    payloads = json.loads(samples[0].read_text())["data"]
    if len(payloads) < 2:
        pytest.skip("the selected Elexon response needs two observations")
    broker = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092")
    if broker != "127.0.0.1:19092":
        pytest.fail("outage test is restricted to the local compose broker")
    container = subprocess.check_output(["docker", "compose", "--profile", "core", "ps", "-q", "kafka"], cwd=ROOT, text=True).strip()
    if not container:
        pytest.fail("local compose Kafka is not running")
    ensure_topics(broker)
    client = Minio("localhost:19000", access_key=os.getenv("MINIO_ROOT_USER", "energy_local"), secret_key=os.getenv("MINIO_ROOT_PASSWORD", "local_only_change_me"), secure=False)
    producer = Producer({"bootstrap.servers": broker, "acks": "all", "enable.idempotence": True})
    epoch = "outage-" + uuid.uuid4().hex
    checkpoint = tmp_path / "checkpoint"
    env = dict(os.environ, PYTHONPATH=str(ROOT / "src"), SPARK_LOCAL_IP="127.0.0.1", PYSPARK_PYTHON=sys.executable)
    cmd = [str(ROOT / ".venv/bin/spark-submit"), "--conf", "spark.ui.enabled=false", "--conf", f"spark.jars.ivy={ROOT / 'data/ivy'}", "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7", str(ROOT / "src/energy/processing/structured_stream.py"), "--checkpoint", str(checkpoint), "--hot-root", str(tmp_path / "hot"), "--epoch", epoch, "--trigger-seconds", "3"]
    log_path = tmp_path / "spark.log"
    process = None
    paused = False

    def start():
        log = log_path.open("ab")
        try:
            return subprocess.Popen(cmd, cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        finally:
            log.close()

    def stop(proc):
        if proc is not None and proc.poll() is None:
            os.killpg(proc.pid, signal.SIGTERM)
            try:
                proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait(timeout=10)

    def produce(row):
        delivered = []
        def callback(err, msg):
            delivered.append((err, msg.partition(), msg.offset()))
        payload = event(row, "replay")
        producer.produce(RAW_TOPIC, key=f"ATL|{row['startTime']}".encode(), value=json.dumps(payload).encode(), on_delivery=callback)
        if producer.flush(20) or not delivered or delivered[0][0]:
            raise RuntimeError("probe Kafka delivery failed")
        return delivered[0][1:]

    def exists(partition, offset):
        key = f"structured/staging/replay/valid/{epoch}/{RAW_TOPIC}/{partition}/{offset}.json"
        try:
            return client.stat_object("silver", key).size > 0
        except S3Error as exc:
            if exc.code in ("NoSuchKey", "NoSuchObject", "NoSuchBucket"):
                return False
            raise

    def broker_ready():
        try:
            return bool(producer.list_topics(timeout=3).brokers)
        except KafkaException:
            return False

    def staged_keys():
        prefix = f"structured/staging/replay/valid/{epoch}/"
        return {item.object_name for item in client.list_objects("silver", prefix=prefix, recursive=True)}

    try:
        process = start()
        first = produce(payloads[0])
        wait_for(lambda: exists(*first), 90, process)
        assert process.poll() is None, "query must be active when Kafka is paused"
        subprocess.run(["docker", "pause", container], check=True, timeout=15, stdout=subprocess.DEVNULL)
        paused = True
        try:
            time.sleep(12)
        finally:
            subprocess.run(["docker", "unpause", container], check=True, timeout=15, stdout=subprocess.DEVNULL)
            paused = False
        wait_for(broker_ready, 30)
        second = produce(payloads[1])
        if process.poll() is not None:
            process = start()  # Resume the same checkpoint after a failed query.
        wait_for(lambda: exists(*second), 90, process)
        keys_before_restart = staged_keys()
        stop(process)
        process = start()
        time.sleep(8)
        assert process.poll() is None
        assert exists(*first) and exists(*second)
        assert staged_keys() == keys_before_restart
    finally:
        if paused:
            subprocess.run(["docker", "unpause", container], check=False, timeout=15, stdout=subprocess.DEVNULL)
        stop(process)
