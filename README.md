# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

Bu proje; **SUMO**, **OpenStreetMap**, **Python (TraCI)**, **Apache Kafka**, **Spark Structured Streaming**, **ClickHouse**, **Grafana** ve **Docker Compose** kullanarak bağlantılı 3 sinyalize kavşakta (`K1`, `K2`, `K3` — Kadıköy Bağdat Caddesi koridoru) gerçek zamanlı veri akışı üzerinden eşik ve histerezis tabanlı adaptif trafik sinyal kontrolü gerçekleştiren modüler bir sistemdir.

## Mimari Akış

```text
SUMO (TraCI) -> Python Producer (simulation/run_simulation.py) -> Kafka (traffic_raw)
  -> Spark Structured Streaming (spark/streaming_job.py) -> Kafka (traffic_metrics) & ClickHouse
  -> Karar Servisi (decision/decision_service.py, Eşik + Histerezis) -> Kafka (control_decisions)
  -> TraCI Consumer (simulation/run_simulation.py) -> SUMO (Sinyal Planı Güncelleme) -> Kafka (control_applied)
  -> ClickHouse (Kafka Engine + Materialized Views) -> Grafana (Gerçek Zamanlı İzleme)
```

## Klasör Yapısı

| Klasör | İçerik |
| --- | --- |
| `config/` | Ortak yapılandırma (`config.yaml` — Kafka topic'leri, kavşak/plan/senaryo ve karar eşikleri) |
| `contracts/` | Kafka topic JSON mesaj şemaları (`schemas.md`) |
| `simulation/` | OSM → SUMO ağ/TLS/senaryo üreticileri, TraCI producer & consumer (`run_simulation.py`), XML çıktı doğrulayıcısı (`validate_outputs.py`) |
| `decision/` | Eşik, ardışık pencere, histerezis ve minimum kontrol aralığı tabanlı karar servisi (`decision_service.py`) |
| `infra/` | `docker-compose.yml` (Kafka KRaft, ClickHouse, Spark, Grafana), `.env.example` ve `mock_producer.py` |
| `spark/` | Spark Structured Streaming pencereli gösterge işi (`streaming_job.py`) ve `Dockerfile` |
| `clickhouse/` | ClickHouse tablo şemaları ve Kafka Materialized View tanımları (`init.sql`) |
| `grafana/` | ClickHouse veri kaynağı ve otomatik yüklenen trafik izleme dashboard'u |
| `experiments/` | Sabit zamanlı vs. adaptif 18 koşuluk deney çalıştırıcısı (`run_experiments.py`) ve analiz/grafik betiği (`analyze.py`) |
| `scripts/` | Teslim öncesi denetim (`check_submission.py`) ve kaynak kod birleştirme (`export_source_code.py`) betikleri |
| `tests/` | Karar motoru ve simülasyon çalıştırıcısı birim testleri |

## Ön Koşullar

* **Docker Desktop** (Docker Compose v2)
* **SUMO** (`sumo`, `netconvert` komutları `PATH` içinde)
* **Python 3.10+**

Python bağımlılıklarını kurmak için (depo kökünden):

```bash
pip install -r simulation/requirements.txt -r decision/requirements.txt -r experiments/requirements.txt
```

## Kurulum ve Çalıştırma

### 1. Altyapı Servislerini Başlatma (Kafka + ClickHouse + Spark + Grafana)

```bash
docker compose -f infra/docker-compose.yml up -d --wait
```

* **Grafana:** `http://localhost:3000` *(kullanıcı/şifre: `admin` / `admin`)*
* **ClickHouse HTTP:** `http://localhost:8123`
* **Kafka (host erişimi):** `localhost:9094`

### 2. SUMO Ağı, Sinyal Planları ve Senaryoları Üretme

Üretilmiş harita ve senaryo dosyaları `simulation/generated/` altında hazırdır. Baştan üretmek için:

```bash
python simulation/setup_all.py
```

Bu komut; 3 bağlantılı kavşak (`K1`, `K2`, `K3`), 3 sinyal planı (`normal`, `ana_yol_uzun`, `yan_yol_uzun`) ve 3 senaryo × 3 seed (`S1_normal`, `S2_main_surge`, `S3_side_congestion` × `42, 101, 202`) dosyalarını üretir.

### 3. Deneyleri Çalıştırma (Sabit Zamanlı vs. Adaptif)

Tek bir senaryo + seed için hızlı canlı test:

```bash
python experiments/run_experiments.py --senaryolar S2_main_surge --seedler 42
```

Tüm 18 koşuluk tam deney matrisi (`3 senaryo × 2 yöntem × 3 seed`):

```bash
python experiments/run_experiments.py
```

SUMO olmadan veri hattını sahte veriyle doğrulamak için:

```bash
python experiments/run_experiments.py --mock --mock-adim 120 --senaryolar S2_main_surge --seedler 42
```

### 4. Sonuç Analizi ve Grafikler

Koşular tamamlandıktan sonra karşılaştırma tablolarını (`ozet.csv`, `iyilesme.csv`, `sonuc_ozeti.md`) ve grafikleri üretmek için:

```bash
python experiments/analyze.py
```

Yalnızca SUMO `tripinfo` ve `emission` XML dosyalarını çevrimdışı doğrulamak için:

```bash
python simulation/validate_outputs.py
```

## Testler ve Teslim Kontrolleri

```bash
python -m unittest discover -s tests -v
python scripts/check_submission.py
```

Teslim kaynak kod paketini üretmek için:

```bash
python scripts/export_source_code.py --grup-no grupXX
```
