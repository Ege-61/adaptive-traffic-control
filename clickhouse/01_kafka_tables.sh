#!/bin/bash
# ClickHouse ilk acilista bu dosyayi calistirir (docker-entrypoint-initdb.d).
# Her Kafka topic'i icin:
#   1) kafka_*      : Kafka'dan okuyan tablo (veri saklamaz)
#   2) <tablo>      : verinin kalici olarak saklandigi MergeTree tablo
#   3) mv_*         : kafka_* tablosundan gelen her mesaji kalici tabloya yazan materialized view
# Zaman alanlari Kafka'da epoch milisaniye; burada DateTime64(3)'e cevrilir.
# Veritabani ve topic adlari .env dosyasindan gelir.

# Degerlerdeki olasi Windows satir sonu (\r) karakterleri temizlenir.
clean() { printf '%s' "$1" | tr -d '\r'; }
DB="$(clean "${CLICKHOUSE_DB:-traffic}")"
CH_USER="$(clean "${CLICKHOUSE_USER:-default}")"
CH_PASSWORD="$(clean "${CLICKHOUSE_PASSWORD:-}")"
BROKER="$(clean "${KAFKA_BOOTSTRAP:-kafka:9092}")"
T_RAW="$(clean "${TOPIC_RAW:-traffic.raw}")"
T_METRICS="$(clean "${TOPIC_METRICS:-traffic.metrics}")"
T_CONTROL="$(clean "${TOPIC_CONTROL:-traffic.control}")"
T_APPLIED="$(clean "${TOPIC_APPLIED:-traffic.applied}")"

KAFKA_SETTINGS="kafka_broker_list = '${BROKER}',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    kafka_skip_broken_messages = 100,
    kafka_flush_interval_ms = 1000"

echo "ClickHouse tablolari olusturuluyor (veritabani: ${DB})"

# Betik "source" ile de, dogrudan calistirilarak da (Windows'ta dosya
# calistirilabilir gorunur) calisabilsin diye istemci burada kuruluyor.
clickhouse client --user "${CH_USER}" --password "${CH_PASSWORD}" --multiquery <<SQL || { echo "HATA: ClickHouse tablolari olusturulamadi (yukaridaki hataya bak)" >&2; exit 1; }
CREATE DATABASE IF NOT EXISTS ${DB};

-- ===================== traffic.raw =====================
CREATE TABLE IF NOT EXISTS ${DB}.raw
(
    run_id        LowCardinality(String),
    junction_id   LowCardinality(String),
    sim_time      Float64,
    produced_at   DateTime64(3),
    queue_length  UInt32,
    waiting_time  Float64,
    mean_speed    Float64,
    occupancy     Float64,
    vehicle_count UInt32,
    current_plan  LowCardinality(String),
    main_queue    UInt32,
    side_queue    UInt32
)
ENGINE = MergeTree
ORDER BY (run_id, junction_id, produced_at);

CREATE TABLE IF NOT EXISTS ${DB}.kafka_raw
(
    run_id String, junction_id String, sim_time Float64, produced_at Int64,
    queue_length UInt32, waiting_time Float64, mean_speed Float64,
    occupancy Float64, vehicle_count UInt32, current_plan String,
    main_queue UInt32, side_queue UInt32
)
ENGINE = Kafka SETTINGS ${KAFKA_SETTINGS},
    kafka_topic_list = '${T_RAW}',
    kafka_group_name = 'clickhouse_raw';

CREATE MATERIALIZED VIEW IF NOT EXISTS ${DB}.mv_raw TO ${DB}.raw AS
SELECT run_id, junction_id, sim_time,
       fromUnixTimestamp64Milli(produced_at) AS produced_at,
       queue_length, waiting_time, mean_speed, occupancy, vehicle_count, current_plan,
       main_queue, side_queue
FROM ${DB}.kafka_raw;

-- ===================== traffic.metrics =====================
CREATE TABLE IF NOT EXISTS ${DB}.metrics
(
    run_id           LowCardinality(String),
    junction_id      LowCardinality(String),
    window_start     Float64,
    window_end       Float64,
    avg_queue        Float64,
    avg_waiting      Float64,
    avg_speed        Float64,
    avg_occupancy    Float64,
    avg_main_queue   Float64,
    avg_side_queue   Float64,
    level            LowCardinality(String),
    last_produced_at DateTime64(3)
)
ENGINE = MergeTree
ORDER BY (run_id, junction_id, last_produced_at);

CREATE TABLE IF NOT EXISTS ${DB}.kafka_metrics
(
    run_id String, junction_id String, window_start Float64, window_end Float64,
    avg_queue Float64, avg_waiting Float64, avg_speed Float64, avg_occupancy Float64,
    avg_main_queue Float64, avg_side_queue Float64,
    level String, last_produced_at Int64
)
ENGINE = Kafka SETTINGS ${KAFKA_SETTINGS},
    kafka_topic_list = '${T_METRICS}',
    kafka_group_name = 'clickhouse_metrics';

CREATE MATERIALIZED VIEW IF NOT EXISTS ${DB}.mv_metrics TO ${DB}.metrics AS
SELECT run_id, junction_id, window_start, window_end,
       avg_queue, avg_waiting, avg_speed, avg_occupancy,
       avg_main_queue, avg_side_queue, level,
       fromUnixTimestamp64Milli(last_produced_at) AS last_produced_at
FROM ${DB}.kafka_metrics;

-- ===================== traffic.control =====================
CREATE TABLE IF NOT EXISTS ${DB}.control
(
    run_id             LowCardinality(String),
    junction_id        LowCardinality(String),
    plan_id            LowCardinality(String),
    reason             String,
    decided_at         DateTime64(3),
    source_produced_at DateTime64(3)
)
ENGINE = MergeTree
ORDER BY (run_id, junction_id, decided_at);

CREATE TABLE IF NOT EXISTS ${DB}.kafka_control
(
    run_id String, junction_id String, plan_id String, reason String,
    decided_at Int64, source_produced_at Int64
)
ENGINE = Kafka SETTINGS ${KAFKA_SETTINGS},
    kafka_topic_list = '${T_CONTROL}',
    kafka_group_name = 'clickhouse_control';

CREATE MATERIALIZED VIEW IF NOT EXISTS ${DB}.mv_control TO ${DB}.control AS
SELECT run_id, junction_id, plan_id, reason,
       fromUnixTimestamp64Milli(decided_at) AS decided_at,
       fromUnixTimestamp64Milli(source_produced_at) AS source_produced_at
FROM ${DB}.kafka_control;

-- ===================== traffic.applied =====================
CREATE TABLE IF NOT EXISTS ${DB}.applied
(
    run_id             LowCardinality(String),
    junction_id        LowCardinality(String),
    plan_id            LowCardinality(String),
    applied_at         DateTime64(3),
    source_produced_at DateTime64(3),
    latency_ms         Int64
)
ENGINE = MergeTree
ORDER BY (run_id, junction_id, applied_at);

CREATE TABLE IF NOT EXISTS ${DB}.kafka_applied
(
    run_id String, junction_id String, plan_id String,
    applied_at Int64, source_produced_at Int64, latency_ms Int64
)
ENGINE = Kafka SETTINGS ${KAFKA_SETTINGS},
    kafka_topic_list = '${T_APPLIED}',
    kafka_group_name = 'clickhouse_applied';

CREATE MATERIALIZED VIEW IF NOT EXISTS ${DB}.mv_applied TO ${DB}.applied AS
SELECT run_id, junction_id, plan_id,
       fromUnixTimestamp64Milli(applied_at) AS applied_at,
       fromUnixTimestamp64Milli(source_produced_at) AS source_produced_at,
       latency_ms
FROM ${DB}.kafka_applied;
SQL

TABLES="$(clickhouse client --user "${CH_USER}" --password "${CH_PASSWORD}" -q "SELECT count() FROM system.tables WHERE database = '${DB}'")"
if [ "${TABLES}" -lt 12 ]; then
    echo "HATA: ${DB} veritabaninda 12 tablo bekleniyordu, ${TABLES} bulundu" >&2
    exit 1
fi
echo "ClickHouse tablolari hazir (${TABLES} tablo)"
