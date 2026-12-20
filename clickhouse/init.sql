-- ClickHouse şeması — ClickHouse konteyneri ilk kez açılırken otomatik çalışır.
-- Alanlar contracts/schemas.md ile birebir aynıdır. Topic adları config/config.yaml'dakilerle aynı olmalıdır
-- (SQL dosyası YAML okuyamadığı için burada da yazılıdır; topic adı değişirse burası da güncellenir).
--
-- Akış: Kafka topic --(Kafka motoru tablosu)--> Materialized View --> kalıcı MergeTree tablosu
-- Yani ClickHouse Kafka'yı kendisi okur; ayrı bir yazıcı servise gerek yoktur.
-- Bozuk JSON mesajları atlanır (kafka_skip_broken_messages), akış durmaz.

CREATE DATABASE IF NOT EXISTS traffic;

-- =====================================================================
-- 1) Ham veri: traffic_raw  (SUMO producer -> Kafka)
-- =====================================================================
CREATE TABLE IF NOT EXISTS traffic.traffic_raw
(
    run_id         LowCardinality(String),
    timestamp_ms   Int64,                     -- mesajın üretildiği duvar saati (epoch ms)
    sim_step       Float64,
    scenario       LowCardinality(String),
    mode           LowCardinality(String),
    seed           Int32,
    junction_id    LowCardinality(String),
    queue_length   Float64,
    waiting_time   Float64,
    avg_speed      Float64,
    occupancy      Float64,
    vehicle_count  Float64,
    active_plan    LowCardinality(String)
)
ENGINE = MergeTree
ORDER BY (run_id, junction_id, sim_step);

CREATE TABLE IF NOT EXISTS traffic.kafka_traffic_raw
(
    run_id String, timestamp_ms Int64, sim_step Float64, scenario String, mode String, seed Int32,
    junction_id String, queue_length Float64, waiting_time Float64, avg_speed Float64,
    occupancy Float64, vehicle_count Float64, active_plan String
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:9092',
         kafka_topic_list = 'traffic_raw',
         kafka_group_name = 'clickhouse_traffic_raw',
         kafka_format = 'JSONEachRow',
         kafka_skip_broken_messages = 100,
         input_format_skip_unknown_fields = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS traffic.mv_traffic_raw TO traffic.traffic_raw AS
SELECT run_id, timestamp_ms, sim_step, scenario, mode, seed, junction_id,
       queue_length, waiting_time, avg_speed, occupancy, vehicle_count, active_plan
FROM traffic.kafka_traffic_raw;

-- =====================================================================
-- 2) Pencereli göstergeler: traffic_metrics  (Spark -> Kafka)
-- =====================================================================
CREATE TABLE IF NOT EXISTS traffic.traffic_metrics
(
    run_id              LowCardinality(String),
    window_start        DateTime64(3, 'UTC'),
    window_end          DateTime64(3, 'UTC'),
    scenario            LowCardinality(String),
    mode                LowCardinality(String),
    seed                Int32,
    junction_id         LowCardinality(String),
    avg_queue           Float64,
    avg_waiting_time    Float64,
    avg_speed           Float64,
    avg_occupancy       Float64,
    latest_event_ts_ms  Int64
)
ENGINE = ReplacingMergeTree(latest_event_ts_ms)   -- Spark aynı pencereyi güncelleyip tekrar gönderirse en güncel hali kalır
ORDER BY (run_id, junction_id, window_start);

CREATE TABLE IF NOT EXISTS traffic.kafka_traffic_metrics
(
    run_id String, window_start String, window_end String, scenario String, mode String, seed Int32,
    junction_id String, avg_queue Float64, avg_waiting_time Float64, avg_speed Float64,
    avg_occupancy Float64, latest_event_ts_ms Int64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:9092',
         kafka_topic_list = 'traffic_metrics',
         kafka_group_name = 'clickhouse_traffic_metrics',
         kafka_format = 'JSONEachRow',
         kafka_skip_broken_messages = 100,
         input_format_skip_unknown_fields = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS traffic.mv_traffic_metrics TO traffic.traffic_metrics AS
SELECT run_id,
       parseDateTime64BestEffort(window_start, 3, 'UTC') AS window_start,   -- "2026-12-20T14:00:00Z"
       parseDateTime64BestEffort(window_end, 3, 'UTC')   AS window_end,
       scenario, mode, seed, junction_id,
       avg_queue, avg_waiting_time, avg_speed, avg_occupancy, latest_event_ts_ms
FROM traffic.kafka_traffic_metrics;

-- =====================================================================
-- 3) Kararlar: control_decisions  (karar servisi -> Kafka)
-- =====================================================================
CREATE TABLE IF NOT EXISTS traffic.control_decisions
(
    run_id              LowCardinality(String),
    timestamp_ms        Int64,               -- kararın üretildiği duvar saati
    source_event_ts_ms  Int64,               -- kararı tetikleyen penceredeki en yeni ham mesaj
    sim_step            Float64,
    scenario            LowCardinality(String),
    mode                LowCardinality(String),
    seed                Int32,
    junction_id         LowCardinality(String),
    density_level       LowCardinality(String),
    previous_plan       LowCardinality(String),
    selected_plan       LowCardinality(String),
    reason              String
)
ENGINE = MergeTree
ORDER BY (run_id, junction_id, sim_step);

CREATE TABLE IF NOT EXISTS traffic.kafka_control_decisions
(
    run_id String, timestamp_ms Int64, source_event_ts_ms Int64, sim_step Float64,
    scenario String, mode String, seed Int32, junction_id String,
    density_level String, previous_plan String, selected_plan String, reason String
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:9092',
         kafka_topic_list = 'control_decisions',
         kafka_group_name = 'clickhouse_control_decisions',
         kafka_format = 'JSONEachRow',
         kafka_skip_broken_messages = 100,
         input_format_skip_unknown_fields = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS traffic.mv_control_decisions TO traffic.control_decisions AS
SELECT run_id, timestamp_ms, source_event_ts_ms, sim_step, scenario, mode, seed, junction_id,
       density_level, previous_plan, selected_plan, reason
FROM traffic.kafka_control_decisions;

-- =====================================================================
-- 4) Uygulanan kararlar: control_applied  (TraCI consumer -> Kafka)
--    Uçtan uca gecikme: e2e_latency_ms = applied_ts_ms - source_event_ts_ms
-- =====================================================================
CREATE TABLE IF NOT EXISTS traffic.control_applied
(
    run_id              LowCardinality(String),
    junction_id         LowCardinality(String),
    sim_step            Float64,
    scenario            LowCardinality(String),
    mode                LowCardinality(String),
    seed                Int32,
    density_level       LowCardinality(String),
    selected_plan       LowCardinality(String),
    source_event_ts_ms  Int64,
    decision_ts_ms      Int64,
    applied_ts_ms       Int64,
    e2e_latency_ms      Int64
)
ENGINE = MergeTree
ORDER BY (run_id, junction_id, sim_step);

CREATE TABLE IF NOT EXISTS traffic.kafka_control_applied
(
    run_id String, junction_id String, sim_step Float64, scenario String, mode String, seed Int32,
    density_level String, selected_plan String,
    source_event_ts_ms Int64, decision_ts_ms Int64, applied_ts_ms Int64, e2e_latency_ms Int64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:9092',
         kafka_topic_list = 'control_applied',
         kafka_group_name = 'clickhouse_control_applied',
         kafka_format = 'JSONEachRow',
         kafka_skip_broken_messages = 100,
         input_format_skip_unknown_fields = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS traffic.mv_control_applied TO traffic.control_applied AS
SELECT run_id, junction_id, sim_step, scenario, mode, seed, density_level, selected_plan,
       source_event_ts_ms, decision_ts_ms, applied_ts_ms, e2e_latency_ms
FROM traffic.kafka_control_applied;

-- =====================================================================
-- 5) Spark işlem hızı: her mikro-parti için işlenen kayıt/saniye (spark/streaming_job.py yazar)
-- =====================================================================
CREATE TABLE IF NOT EXISTS traffic.spark_progress
(
    batch_id                Int64,
    batch_ts                DateTime64(3, 'UTC'),   -- mikro-partinin başladığı an
    num_input_rows          Int64,                  -- partide işlenen traffic_raw mesajı
    input_rows_per_sec      Float64,                -- Kafka'dan gelme hızı
    processed_rows_per_sec  Float64,                -- Spark'ın işleme hızı
    trigger_ms              Int64                   -- partinin toplam işlem süresi
)
ENGINE = ReplacingMergeTree
ORDER BY (batch_ts, batch_id);

-- =====================================================================
-- 6) Karar gecikmesi: veri üretiminden kararın üretilmesine kadar geçen süre
--    (Kafka -> Spark -> karar servisi kısmı; uygulama dahil toplam süre control_applied.e2e_latency_ms'tedir)
-- =====================================================================
CREATE TABLE IF NOT EXISTS traffic.decision_latency
(
    run_id              LowCardinality(String),
    scenario            LowCardinality(String),
    mode                LowCardinality(String),
    seed                Int32,
    junction_id         LowCardinality(String),
    sim_step            Float64,
    source_event_ts_ms  Int64,
    decision_ts_ms      Int64,
    latency_ms          Int64     -- decision_ts_ms - source_event_ts_ms
)
ENGINE = MergeTree
ORDER BY (run_id, junction_id, sim_step);

CREATE MATERIALIZED VIEW IF NOT EXISTS traffic.mv_decision_latency TO traffic.decision_latency AS
SELECT run_id, scenario, mode, seed, junction_id, sim_step,
       source_event_ts_ms,
       timestamp_ms                      AS decision_ts_ms,
       timestamp_ms - source_event_ts_ms AS latency_ms
FROM traffic.control_decisions;

-- =====================================================================
-- 7) Deney koşuları: experiments/run_experiments.py her koşunun başlangıç/bitiş/durumunu yazar
-- =====================================================================
CREATE TABLE IF NOT EXISTS traffic.experiment_runs
(
    run_id         LowCardinality(String),
    scenario       LowCardinality(String),
    mode           LowCardinality(String),
    seed           Int32,
    started_ms     Int64,                  -- koşunun başladığı duvar saati
    finished_ms    Int64,                  -- koşunun bittiği duvar saati
    status         LowCardinality(String), -- ok / failed / timeout
    exit_code      Int32,
    tripinfo_path  String,                 -- SUMO tripinfo çıktısı (analiz bunu okur)
    emission_path  String,
    note           String
)
ENGINE = ReplacingMergeTree(finished_ms)   -- aynı koşu tekrarlanırsa son kayıt kalır
ORDER BY run_id;