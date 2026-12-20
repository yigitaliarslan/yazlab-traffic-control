# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

Bu proje; **SUMO**, **OpenStreetMap**, **Python (TraCI)**, **Apache Kafka**, **Spark Structured Streaming**, **ClickHouse**, **Grafana** ve **Docker Compose** kullanarak bağlantılı sinyalize kavşaklarda gerçek zamanlı veri akışı üzerinden eşik tabanlı adaptif trafik sinyal kontrolü gerçekleştiren modüler bir sistemdir.

## Mimari Akış

```text
SUMO (TraCI) -> Python Producer -> Kafka (traffic_raw)
  -> Spark Structured Streaming -> ClickHouse & Kafka (traffic_metrics)
  -> Karar Servisi (Eşik + Histerezis) -> Kafka (control_decisions)
  -> TraCI Consumer -> SUMO (Sinyal Planı Güncelleme)
  -> Grafana (Gerçek Zamanlı İzleme)
```

## Klasör Yapısı

| Klasör | İçerik |
| --- | --- |
| `config/` | Ortak yapılandırma (`config.yaml`) |
| `contracts/` | Kafka topic JSON şemaları (`schemas.md`) |
| `simulation/` | OSM → SUMO ağ/senaryo betikleri, TLS planları, TraCI producer & consumer |
| `decision/` | Eşik tabanlı adaptif karar servisi |
| `infra/` | `docker-compose.yml` ve `.env.example` |
| `spark/` | Spark Structured Streaming pencere analiz işi |
| `clickhouse/` | ClickHouse tablo şemaları ve yazıcı |
| `grafana/` | Grafana dashboard ve provisioning dosyaları |
| `experiments/` | Sabit zamanlı vs. adaptif deney koşu ve analiz betikleri |
| `scripts/` | Yardımcı betikler |

## Kurulum ve Çalıştırma

*(Servisler tamamlandıkça çalıştırma adımları bu bölüme eklenecektir.)*

1. Depoyu klonlayın:
   ```bash
   git clone https://github.com/yigitaliarslan/yazlab-traffic-control.git
   cd yazlab-traffic-control
   ```
2. Ortak yapılandırma parametreleri `config/config.yaml` ve mesaj formatları `contracts/schemas.md` dosyalarında tanımlıdır.
3. Tüm servisleri başlatmak için (altyapı tamamlandığında):
   ```bash
   docker compose -f infra/docker-compose.yml up -d
   ```
