"""Run a finite fixture or keep consuming incoming Kafka batches."""

import json
import logging
import os
import sys
import time

from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from ledger import apply, connect, events, init, summary

HOST = os.getenv("BROKER", "broker:9092")
RAW = "bag.scans"
DLQ = "bag.exceptions"


def producer():
    return KafkaProducer(
        bootstrap_servers=HOST,
        acks="all",
        retries=4,
        max_in_flight_requests_per_connection=1,
    )


def produce():
    admin = KafkaAdminClient(bootstrap_servers=HOST)
    for name in (RAW, DLQ):
        try:
            admin.create_topics([NewTopic(name, 3, 1)])
        except TopicAlreadyExistsError:
            pass
    admin.close()
    out = producer()
    for part, raw in events():
        out.send(RAW, partition=part, value=raw.encode())
        if os.getenv("PACE"):
            time.sleep(float(os.environ["PACE"]))
    out.flush()
    out.close()


def spark_window(spark):
    from pyspark.sql import functions as F

    def calculate(items):
        data = spark.createDataFrame(
            [(r.uid, r.belt, r.at, r.dwell) for r in items],
            "uid string,belt string,at long,dwell int",
        )
        df = data.withColumn("event_time", F.col("at").cast("timestamp"))
        return (
            df.withColumn("slot", F.window("event_time", "5 minutes"))
            .select("uid", "belt", "at", "dwell", F.col("slot.start").cast("long"))
            .collect()
        )

    return calculate


def consume(continuous=False):
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.master("local[2]")
        .appName("belt-flow")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    db = connect()
    init(db)
    consumer = KafkaConsumer(
        RAW,
        bootstrap_servers=HOST,
        group_id=os.getenv("GROUP", "belt-flow"),
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        max_poll_records=180,
    )
    out = producer()

    def send(part, pos, state, raw):
        out.send(
            DLQ,
            key=f"{part}:{pos}".encode(),
            value=json.dumps(dict(reason=state, payload=raw)).encode(),
            partition=part,
        ).get(timeout=20)

    deadline = time.monotonic() + 150
    count = 0
    try:
        while continuous or time.monotonic() < deadline:
            rows = [
                (r.partition, r.offset, r.value.decode(errors="replace"))
                for batch in consumer.poll(timeout_ms=1500).values()
                for r in batch
            ]
            if not rows:
                continue
            start = time.monotonic()
            apply(db, rows, spark_window(spark), send)
            consumer.commit()
            count += len(rows)
            logging.info(
                "records=%s commit_ms=%.2f",
                len(rows),
                1000 * (time.monotonic() - start),
            )
            if not continuous and count >= 927:
                break
        if not continuous:
            report = summary(db)
            assert count == 927 and report["counts"] == dict(
                accepted=900, duplicate=9, late=9, invalid=9
            ), report
            assert (
                len(report["windows"]) == 18
                and sum(x["bags"] for x in report["windows"]) == 900
            )
            audit = KafkaConsumer(
                DLQ,
                bootstrap_servers=HOST,
                group_id=None,
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                consumer_timeout_ms=6000,
            )
            assert len({r.key for r in audit}) == 18
            audit.close()
            logging.info("Integration passed %s", report["counts"])
    finally:
        consumer.close()
        out.close()
        db.close()
        spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    logging.getLogger("kafka").setLevel(logging.WARNING)
    if sys.argv[1] == "produce":
        produce()
    else:
        consume(sys.argv[1] == "watch")
