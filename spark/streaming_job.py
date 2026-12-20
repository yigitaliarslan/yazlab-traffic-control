"""Spark Structured Streaming işi: traffic_raw -> pencereli trafik göstergeleri -> traffic_metrics

Akış:
  1. Kafka'daki traffic_raw topic'i okunur (contracts/schemas.md formatı).
  2. Olay zamanı = timestamp_ms (mesajın üretildiği duvar saati). Simülasyon saniyesi kullanılmaz, çünkü
     watermark bütün koşular için ortaktır; her koşuda sim_step sıfırdan başladığı için yeni koşunun verisi
     "geç veri" sayılıp atılırdı.
  3. run_id + junction_id bazında kayan pencerelerde ortalamalar hesaplanır
     (pencere/kayma/watermark config/config.yaml -> streaming bölümünden).
  4. Sonuç traffic_metrics topic'ine JSON olarak yazılır. ClickHouse bu topic'i kendisi okur.
  5. Her mikro-partinin işlenen kayıt/saniye bilgisi ClickHouse'taki spark_progress tablosuna yazılır.

Çıkış modu "append": her pencere, watermark pencere sonunu geçince TEK KEZ ve kesin haliyle gönderilir.
Böylece karar servisi "ardışık N pencere" sayarken aynı pencereyi iki kez görmez.

Çalıştırma: docker-compose içindeki spark-job servisi otomatik başlatır (infra/docker-compose.yml).
"""

from __future__ import annotations

import base64
import json
import os
import time
import urllib.parse
import urllib.request
from pathlib import Path

import yaml
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, LongType, StringType, StructField, StructType)

CONFIG_YOLU = Path(os.environ.get("CONFIG_PATH", "/opt/yazlab/config/config.yaml"))
CHECKPOINT = os.environ.get("CHECKPOINT_DIR", "/opt/yazlab/checkpoint/traffic_metrics")
KAFKA = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
BASLANGIC_OFFSET = os.environ.get("STARTING_OFFSETS", "earliest")
CLICKHOUSE_URL = os.environ.get("CLICKHOUSE_URL", "http://clickhouse:8123")
CLICKHOUSE_USER = os.environ.get("CLICKHOUSE_USER", "yazlab")
CLICKHOUSE_PASSWORD = os.environ.get("CLICKHOUSE_PASSWORD", "yazlab")
CLICKHOUSE_DB = os.environ.get("CLICKHOUSE_DB", "traffic")

# contracts/schemas.md -> traffic_raw
HAM_SEMA = StructType([
    StructField("run_id", StringType()),
    StructField("timestamp_ms", LongType()),
    StructField("sim_step", DoubleType()),
    StructField("scenario", StringType()),
    StructField("mode", StringType()),
    StructField("seed", IntegerType()),
    StructField("junction_id", StringType()),
    StructField("queue_length", DoubleType()),
    StructField("waiting_time", DoubleType()),
    StructField("avg_speed", DoubleType()),
    StructField("occupancy", DoubleType()),
    StructField("vehicle_count", DoubleType()),
    StructField("active_plan", StringType()),
])

ISO_BICIMI = "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"


def config_oku() -> dict:
    with open(CONFIG_YOLU, encoding="utf-8") as dosya:
        return yaml.safe_load(dosya)


def gostergeleri_hesapla(spark: SparkSession, cfg: dict):
    akis = cfg["streaming"]
    pencere = f"{int(akis['window_duration_sec'])} seconds"
    kayma = f"{int(akis['slide_duration_sec'])} seconds"
    watermark = f"{int(akis['watermark_sec'])} seconds"

    ham = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", cfg["kafka"]["topics"]["raw"])
        .option("startingOffsets", BASLANGIC_OFFSET)
        .option("failOnDataLoss", "false")
        .load()
    )

    mesajlar = (
        ham.select(F.from_json(F.col("value").cast("string"), HAM_SEMA).alias("m"))
        .select("m.*")
        # Bozuk ya da eksik mesajları at (iş çökmesin)
        .where(F.col("run_id").isNotNull() & F.col("junction_id").isNotNull() & F.col("timestamp_ms").isNotNull())
        .withColumn("olay_zamani", (F.col("timestamp_ms") / 1000.0).cast("timestamp"))
    )

    return (
        mesajlar.withWatermark("olay_zamani", watermark)
        .groupBy(
            F.window("olay_zamani", pencere, kayma).alias("pencere"),
            "run_id", "junction_id", "scenario", "mode", "seed",
        )
        .agg(
            F.avg("queue_length").alias("avg_queue"),
            F.avg("waiting_time").alias("avg_waiting_time"),
            F.avg("avg_speed").alias("avg_speed"),
            F.avg("occupancy").alias("avg_occupancy"),
            F.max("timestamp_ms").alias("latest_event_ts_ms"),
        )
        .select(
            "run_id",
            F.date_format("pencere.start", ISO_BICIMI).alias("window_start"),
            F.date_format("pencere.end", ISO_BICIMI).alias("window_end"),
            "scenario", "mode", "seed", "junction_id",
            F.round("avg_queue", 3).alias("avg_queue"),
            F.round("avg_waiting_time", 3).alias("avg_waiting_time"),
            F.round("avg_speed", 3).alias("avg_speed"),
            F.round("avg_occupancy", 4).alias("avg_occupancy"),
            "latest_event_ts_ms",
        )
    )


def clickhouse_yaz(tablo: str, satirlar: list[dict]) -> None:
    """ClickHouse HTTP arayüzüne JSONEachRow ile yazar; hata olursa iş durmasın diye yalnızca uyarır."""
    if not satirlar:
        return
    sorgu = f"INSERT INTO {CLICKHOUSE_DB}.{tablo} FORMAT JSONEachRow"
    istek = urllib.request.Request(
        # date_time_input_format=best_effort: Spark'ın ISO zaman damgalarını ("...Z") okuyabilmek için
        f"{CLICKHOUSE_URL}/?date_time_input_format=best_effort&query={urllib.parse.quote(sorgu)}",
        data="\n".join(json.dumps(s) for s in satirlar).encode("utf-8"),
        method="POST",
    )
    kimlik = base64.b64encode(f"{CLICKHOUSE_USER}:{CLICKHOUSE_PASSWORD}".encode()).decode()
    istek.add_header("Authorization", f"Basic {kimlik}")
    try:
        urllib.request.urlopen(istek, timeout=5).read()
    except Exception as hata:  # noqa: BLE001 — ağ/ClickHouse hatası işi durdurmamalı
        print(f"UYARI: spark_progress ClickHouse'a yazılamadı: {hata}", flush=True)


def ilerleme_satiri(ilerleme: dict) -> dict:
    sureler = ilerleme.get("durationMs") or {}
    return {
        "batch_id": int(ilerleme["batchId"]),
        "batch_ts": ilerleme["timestamp"],
        "num_input_rows": int(ilerleme.get("numInputRows") or 0),
        "input_rows_per_sec": float(ilerleme.get("inputRowsPerSecond") or 0.0),
        "processed_rows_per_sec": float(ilerleme.get("processedRowsPerSecond") or 0.0),
        "trigger_ms": int(sureler.get("triggerExecution") or 0),
    }


def main() -> None:
    cfg = config_oku()
    spark = (
        SparkSession.builder.appName("yazlab-traffic-metrics")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.environ.get("SHUFFLE_PARTITIONS", "3"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    gostergeler = gostergeleri_hesapla(spark, cfg)
    sorgu = (
        gostergeler.select(
            F.concat_ws(":", "run_id", "junction_id").alias("key"),
            F.to_json(F.struct(*gostergeler.columns)).alias("value"),
        )
        .writeStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("topic", cfg["kafka"]["topics"]["metrics"])
        .option("checkpointLocation", CHECKPOINT)
        .outputMode("append")
        .trigger(processingTime=os.environ.get("TRIGGER_INTERVAL", "1 second"))
        .queryName("traffic_metrics")
        .start()
    )
    print(f"Spark işi başladı: Kafka={KAFKA}, checkpoint={CHECKPOINT}", flush=True)

    # İşlenen kayıt/saniye ölçümü: yeni mikro-partilerin ilerleme bilgisini ClickHouse'a aktar
    son_parti = -1
    while sorgu.isActive:
        yeni = [p for p in sorgu.recentProgress if p["batchId"] > son_parti]
        if yeni:
            clickhouse_yaz("spark_progress", [ilerleme_satiri(p) for p in yeni])
            son_parti = yeni[-1]["batchId"]
        time.sleep(5)

    hata = sorgu.exception()
    if hata:
        raise SystemExit(f"Spark sorgusu hatayla durdu: {hata}")


if __name__ == "__main__":
    main()
