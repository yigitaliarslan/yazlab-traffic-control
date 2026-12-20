# Kafka Mesaj Şemaları

Sistemdeki servisler birbirine yalnızca aşağıdaki Kafka topic'leri ve JSON formatları üzerinden bağlıdır. Alan adları ve tipleri `config/config.yaml` ile uyumlu tutulmalıdır.

## 1. `traffic_raw` (TraCI Producer → Kafka)

Her simülasyon adımında her kavşak (`K1`, `K2`, `K3`) için üretilir.

```json
{
  "timestamp_ms": 1766230000123,
  "sim_step": 125.0,
  "scenario": "S2_main_surge",
  "mode": "adaptive",
  "seed": 42,
  "junction_id": "K1",
  "queue_length": 7,
  "waiting_time": 18.4,
  "avg_speed": 4.2,
  "occupancy": 0.63,
  "vehicle_count": 14,
  "active_plan": "normal"
}
```

## 2. `traffic_metrics` (Spark Structured Streaming → Kafka & ClickHouse)

Kısa zaman pencereleri üzerinden kavşak bazlı hesaplanan özet göstergelerdir.

```json
{
  "window_start": "2026-12-20T14:00:00Z",
  "window_end": "2026-12-20T14:00:10Z",
  "scenario": "S2_main_surge",
  "mode": "adaptive",
  "seed": 42,
  "junction_id": "K1",
  "avg_queue": 8.5,
  "avg_waiting_time": 24.1,
  "avg_speed": 3.8,
  "avg_occupancy": 0.68,
  "latest_event_ts_ms": 1766230009900
}
```

## 3. `control_decisions` (Karar Servisi → Kafka & SUMO Consumer & ClickHouse)

Eşik, ardışık pencere, histerezis ve minimum kontrol aralığı kuralları sağlandığında üretilir.

```json
{
  "timestamp_ms": 1766230010150,
  "source_event_ts_ms": 1766230009900,
  "sim_step": 130.0,
  "scenario": "S2_main_surge",
  "mode": "adaptive",
  "seed": 42,
  "junction_id": "K1",
  "density_level": "high",
  "previous_plan": "normal",
  "selected_plan": "ana_yol_uzun",
  "reason": "avg_queue>=12 for 2 consecutive windows"
}
```

> **Uçtan uca gecikme ölçümü:** `control_decisions` mesajının SUMO'ya uygulandığı zaman damgası ile `source_event_ts_ms` arasındaki fark üzerinden hesaplanır.
