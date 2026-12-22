# Kocaeli Üniversitesi Teknoloji Fakültesi Bilişim Sistemleri Mühendisliği
## Yazılım Geliştirme Laboratuvarı-I Dersi — Proje 2
### Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

---

## 📌 Proje Künyesi

* **Teslim Tarihi:** 25 Aralık 2026
* **Gerçek Yol Ağı:** Kadıköy Bağdat Caddesi Koridoru (`K1`, `K2`, `K3` — OpenStreetMap)
* **Simülasyon & Kontrol:** Eclipse SUMO + Python (`TraCI` / `sumolib`)
* **Büyük Veri & İzleme Yığını:** Apache Kafka (KRaft) · Apache Spark Structured Streaming · ClickHouse · Grafana · Docker Compose
* **Deney Matrisi:** `3 Senaryo × 2 Yöntem (Sabit / Adaptif) × 3 Rastgele Tohum = 18 Koşu`

---

## 📑 İçindekiler
1. [Giriş, Problem Tanımı ve Amaç](#1-giriş-problem-tanımı-ve-amaç)
2. [Seçilen Gerçek Yol Ağı, Sinyal Planları ve Senaryolar](#2-seçilen-gerçek-yol-ağı-sinyal-planları-ve-senaryolar)
3. [Sistem Mimarisi, Veri Akışı ve Kafka Sözleşmeleri](#3-sistem-mimarisi-veri-akışı-ve-kafka-sözleşmeleri)
4. [Eşik ve Histerezis Tabanlı Adaptif Karar Mantığı](#4-eşik-ve-histerezis-tabanlı-adaptif-karar-mantığı)
5. [Hata Yönetimi, Dayanıklılık ve Yeniden Üretilebilirlik](#5-hata-yönetimi-dayanıklılık-ve-yeniden-üretilebilirlik)
6. [Deneysel Sonuçlar, Grafikler ve Canlı İzleme](#6-deneysel-sonuçlar-grafikler-ve-canlı-izleme)
7. [Kurulum, Çalıştırma ve Doğrulama Rehberi](#7-kurulum-çalıştırma-ve-doğrulama-rehberi)

---

## 1. Giriş, Problem Tanımı ve Amaç

### 1.1. Problem Tanımı
Kentsel trafik ağlarında sabit zamanlı (fixed-time) sinyal planları, gün içindeki ani talep dalgalanmalarına (ana arterde yoğunlaşma veya yan yollardan yoğun katılım) uyum sağlayamadığı için kavşaklarda uzun kuyruklar, yüksek bekleme süreleri, sık dur-kalklar ve artan CO₂ emisyonları oluşturmaktadır.

### 1.2. Projenin Amacı
Bu projenin temel amacı; **makine öğrenmesi veya pekiştirmeli öğrenme kullanmadan**, tamamen ölçülebilir gerçek zamanlı trafik akış göstergelerine dayanan, modüler ve yeniden üretilebilir bir **kapalı çevrim adaptif trafik sinyal kontrol sistemi** kurmak ve bunu sabit zamanlı kontrolle adil deneysel koşullarda karşılaştırmaktır:

1. **Gerçek Kentsel Harita ve Mikroskobik Simülasyon:** OpenStreetMap'ten alınan birbirini etkileyen üç bağlantılı sinyalize kavşağın (`K1`, `K2`, `K3`) SUMO üzerinde çalıştırılması.
2. **Gerçek Zamanlı Büyük Veri Akışı:** TraCI ile üretilen ham kavşak verilerinin Apache Kafka üzerinden Spark Structured Streaming ile pencereli analizden geçirilip ClickHouse ve Grafana'ya aktarılması.
3. **Ayrık ve Kararlı Karar Katmanı:** Spark analiz katmanından tamamen ayrı çalışan bir karar servisi ile düşük/orta/yüksek yoğunluk eşikleri, ardışık pencere şartı, histerezis koruması ve minimum kontrol aralığı kullanılarak SUMO'daki aktif sinyal planlarının canlı güncellenmesi.

---

## 2. Seçilen Gerçek Yol Ağı, Sinyal Planları ve Senaryolar

### 2.1. OpenStreetMap Koridoru ve Bağlantılı Kavşaklar
İstanbul Kadıköy Bağdat Caddesi koridoru (`bbox: 40.9640, 29.0620, 40.9735, 29.0820`) Overpass API ile çekilip `netconvert` ile `bagdat_corridor.net.xml` ağına dönüştürülmüştür. Her kavşağın ana koridor ve yan yol fazları `getControlledLinks` ile doğrulanarak `config/config.yaml` içine tanımlanmıştır:

| Kavşak | Ana Faz (Index) | Ana Yol Yaklaşımı | Yan Yol Yaklaşımı |
| :---: | :---: | :--- | :--- |
| **K1** | `0` (`GGrr`) | Koridor ana girişi *(1 şerit)* | Kuzey/yan bağlantı girişi |
| **K2** | `2` (`rrGGGrr`) | K1'den gelen koridor bağlantısı | İki yönlü yan cadde girişleri |
| **K3** | `2` (`rrGGGGG`) | Bağdat Cd. ana arter *(3 şerit)* | Yan sokak katılım girişi |

*(Kavşakların kesin OSM/SUMO TLS ve kenar kimlikleri `config/config.yaml` dosyasında tanımlıdır.)*

### 2.2. Önceden Tanımlı Sinyal Planları (`tls_plans.add.xml`)

| Plan Adı | Ana Yol Yeşil (sn) | Yan Yol Yeşil (sn) | Sarı (sn) | Kullanım Amacı |
| :--- | :---: | :---: | :---: | :--- |
| `normal` | 35 | 35 | 4 | Dengeli/düşük trafik ve sabit zamanlı baseline |
| `ana_yol_uzun` | 55 | 20 | 4 | Ana koridor talep artışı (`S2_main_surge`) |
| `yan_yol_uzun` | 20 | 55 | 4 | Yan yol tıkanıklığı ve yoğun yan katılım (`S3_side_congestion`) |

### 2.3. Tekrarlanabilir Trafik Senaryoları (1800 sn × 3 Seed: `42, 101, 202`)

| Senaryo | Zaman Profili (sn) | Ana Yol (araç/sa) | Yan Yol (araç/sa) | Ort. Araç |
| :--- | :---: | :---: | :---: | :---: |
| `S1_normal` | `0 – 1800` | `700` | `450` | ~562 |
| `S2_main_surge` | `0–300 / 300–1200 / 1200–1800` | `650 / 2100 / 750` | `400 / 450 / 400` | ~943 |
| `S3_side_congestion` | `0–250 / 250–1300 / 1300–1800` | `650 / 900 / 650` | `450 / 1850 / 450` | ~1037 |

---

## 3. Sistem Mimarisi, Veri Akışı ve Kafka Sözleşmeleri

### 3.1. Genel Mimari
Sistem, birbirine yalnızca `contracts/schemas.md` ile tanımlanan 4 Kafka topic'i üzerinden bağlanan gevşek bağlı servislerden oluşur. Tüm parametreler `config/config.yaml` dosyasından okunur.

```text
SUMO (TraCI) -> Python Producer (simulation/run_simulation.py) -> Kafka (traffic_raw)
  -> Spark Structured Streaming (spark/streaming_job.py) -> Kafka (traffic_metrics) & ClickHouse
  -> Karar Servisi (decision/decision_service.py, Eşik + Histerezis) -> Kafka (control_decisions)
  -> TraCI Consumer (simulation/run_simulation.py) -> SUMO (setProgram) -> Kafka (control_applied)
  -> ClickHouse (Kafka Engine + Materialized Views) -> Grafana (14 Panel Canlı Dashboard)
```

![Sistem Mimarisi](docs/diagrams/mimari_diyagrami.png)

### 3.2. Klasör Yapısı

| Klasör | İçerik |
| :--- | :--- |
| `config/` | Ortak yapılandırma (`config.yaml` — Kafka topic'leri, kavşak/faz/plan/senaryo ve eşik ayarları) |
| `contracts/` | 4 Kafka topic'inin JSON şema sözleşmeleri (`schemas.md`) |
| `simulation/` | OSM → SUMO ağ/TLS/senaryo üreticileri, TraCI producer & consumer (`run_simulation.py`), XML doğrulayıcı (`validate_outputs.py`) |
| `decision/` | Spark'tan ayrık eşik + histerezis tabanlı karar servisi (`decision_service.py`) |
| `infra/` | `docker-compose.yml` (Kafka KRaft, ClickHouse, Spark, Grafana), `.env.example` ve `mock_producer.py` |
| `spark/` | Spark Structured Streaming pencereli gösterge işi (`streaming_job.py`) ve `Dockerfile` |
| `clickhouse/` | ClickHouse tablo şemaları ve Kafka Materialized View tanımları (`init.sql`) |
| `grafana/` | ClickHouse veri kaynağı ve otomatik yüklenen 14 panelli `trafik_izleme.json` dashboard'u |
| `experiments/` | 18 koşuluk deney çalıştırıcısı (`run_experiments.py`), tek-plan testi (`plan_testi.py`), analiz ve grafik betiği (`analyze.py`) |
| `scripts/` | Teslim öncesi denetim (`check_submission.py`) ve kaynak kod birleştirme (`export_source_code.py`) betikleri |
| `tests/` | Karar motoru ve simülasyon çalıştırıcısı birim testleri (`10/10` test) |

### 3.3. Veri Akışı ve Kapalı Çevrim Döngüsü

![Veri Akışı ve Karar Döngüsü](docs/diagrams/veri_akisi_karar_diyagrami.png)

---

## 4. Eşik ve Histerezis Tabanlı Adaptif Karar Mantığı

Spark Structured Streaming, `traffic_raw` akışını `(run_id, junction_id)` bazında **10 sn pencere / 5 sn kayma / 10 sn watermark (`append` modu)** ile işleyerek `traffic_metrics` topic'ine yazar. `decision/decision_service.py` her kavşak için bağımsız durum tutarak şu 4 kuralı uygular:

* **Yukarı Çıkış Eşikleri:**
  * `high`: `avg_queue >= 12` **veya** `avg_waiting_time >= 45.0 sn`
  * `medium`: `avg_queue >= 6` **veya** `avg_waiting_time >= 20.0 sn`
  * `low`: diğer durumlar
* **Histerezis Koruması (`hysteresis_ratio = 0.8`):** Üst seviyeden alt seviyeye düşmek için her iki metriğin de eşik değerinin **%80'inin altına** inmesi gerekir (salınım önleme).
* **Ardışık Pencere Şartı (`consecutive_windows = 2`):** Yeni yoğunluk düzeyinin üst üste en az **2 pencerede** teyit edilmesi beklenir.
* **Minimum Kontrol Aralığı (`min_control_interval_sec = 30`):** Bir plan değişiminden sonra en az **30 sn** geçmeden yeni geçiş yapılmaz.
* **Uçtan Uca Gecikme Ölçümü:** TraCI consumer `traci.trafficlight.setProgram()` çağrısını yaptığı anda `e2e_latency_ms = applied_ts_ms - source_event_ts_ms` değerini `control_applied` topic'ine yazar.

---

## 5. Hata Yönetimi, Dayanıklılık ve Yeniden Üretilebilirlik

* **`run_id` Bazlı Koşu İzolasyonu:** Tüm 18 koşu `{scenario}_{mode}_seed{seed}` biçiminde benzersiz `run_id` ile etiketlenir; ClickHouse'ta yeniden çalıştırılan koşuların eski kayıtları otomatik temizlenir.
* **Koşuya Özel SUMO Çıktıları:** `simulation/run_simulation.py`, `--tripinfo-output` ve `--emission-output` (veya ortam değişkeni) parametreleriyle `.sumocfg` içindeki sabit yolları ezer; `fixed` ve `adaptive` çıktıları çakışmaz.
* **Spark Olay Zamanı Güvenliği:** Her koşuda `sim_step` sıfırdan başladığı için Spark olay zamanı olarak duvar saati (`timestamp_ms`) kullanılır; yeni koşu verilerinin geç veri sayılıp atılması önlenir (`18/18` koşuda **97.200/97.200** mesaj, %0 kayıp).
* **Sağlık Kontrolleri ve Otomatik Kapanma:** `infra/docker-compose.yml` içindeki servisler `healthcheck` ile sırayla ayağa kalkar; `run_simulation.py` simülasyon bitince Kafka'yı flush edip kendiliğinden kapanır.

---

## 6. Deneysel Sonuçlar, Grafikler ve Canlı İzleme

Aynı yol ağı, aynı rota dosyaları (`.rou.xml`) ve aynı başlangıç koşulları altında yürütülen **18 koşunun** (`3 senaryo × 2 yöntem × 3 seed`) ortalama sonuçları:

| Ölçüt | `S1_normal` *(Sabit → Adaptif)* | `S2_main_surge` *(Sabit → Adaptif)* | `S3_side_congestion` *(Sabit → Adaptif)* |
| :--- | :---: | :---: | :---: |
| **Ortalama bekleme süresi (sn)** | `15.40 → 15.40` (%0.0) | `39.56 → 31.29` (**%-20.9**) | `53.75 → 42.65` (**%-20.6**) |
| **Ortalama kuyruk uzunluğu (araç)** | `1.37 → 1.37` (%0.0) | `4.64 → 3.92` (**%-15.4**) | `5.78 → 5.23` (**%-9.5**) |
| **Ortalama zaman kaybı (sn)** | `28.41 → 28.41` (%0.0) | `66.06 → 56.42` (**%-14.6**) | `92.42 → 80.76` (**%-12.6**) |
| **Ortalama duruş sayısı** | `0.86 → 0.86` (%0.0) | `1.64 → 1.48` (**%-9.6**) | `2.48 → 2.13` (**%-14.3**) |
| **Ortalama seyahat süresi (sn)** | `77.19 → 77.19` (%0.0) | `115.16 → 106.06` (**%-7.9**) | `139.46 → 128.06` (**%-8.2**) |
| **Throughput (tamamlanan araç)** | `539.7 → 539.7` (%0.0) | `859.0 → 906.7` (**+%5.5**) | `879.7 → 945.7` (**+%7.5**) |
| **Ortalama hız (m/s)** | `7.22 → 7.22` (%0.0) | `5.10 → 5.41` (**+%6.0**) | `5.16 → 5.41` (**+%4.8**) |
| **Araç başına CO₂ (g/araç)** | `217.3 → 217.3` (%0.0) | `319.8 → 298.0` (**%-6.8**) | `367.2 → 337.3` (**%-8.1**) |
| **Toplam CO₂ emisyonu (kg)** | `117.3 → 117.3` (%0.0) | `274.8 → 270.2` (**%-1.7**) | `322.6 → 319.1` (**%-1.1**) |

* **Sistem Ölçümleri:** Ortalama uçtan uca gecikme **`~12.23 sn`** (`p95 ≈ 12.28 sn`, Spark 10 sn watermark + işleme), Spark işleme hızı **`~54.5 kayıt/sn`** (batch içi kapasite `275.7 kayıt/sn`), `S1_normal`'da **`0.00`** gereksiz plan değişikliği.

![Tüm Ölçütlerde Sabit Zamanlı vs Adaptif Karşılaştırma](docs/diagrams/karsilastirma_tumu.png)

### Canlı Grafana İzleme Paneli (`S2_main_surge_adaptive_seed42`)

![Grafana Canlı Dashboard](docs/diagrams/grafana_S2_adaptive.png)

---

## 7. Kurulum, Çalıştırma ve Doğrulama Rehberi

### 7.1. Ön Koşullar
* **Docker Desktop** (Docker Compose v2)
* **Eclipse SUMO** (`sumo`, `netconvert` komutları `PATH` içinde)
* **Python 3.10+**

Bağımlılık kurulumu (depo kökünden):
```bash
pip install -r simulation/requirements.txt -r decision/requirements.txt -r experiments/requirements.txt
```

### 7.2. Adım Adım Çalıştırma

1. **Büyük Veri Altyapısını Başlatın (Kafka + ClickHouse + Spark + Grafana):**
   ```bash
   docker compose -f infra/docker-compose.yml up -d --wait
   ```
   * **Grafana:** `http://localhost:3000` *(kullanıcı/şifre: `admin` / `admin`)*
   * **ClickHouse HTTP:** `http://localhost:8123` · **Kafka (host):** `localhost:9094`

2. **SUMO Ağı, Sinyal Planları ve Senaryoları Üretin:**
   ```bash
   python simulation/setup_all.py
   ```

3. **Deneyleri Çalıştırın (Sabit Zamanlı vs. Adaptif):**
   ```bash
   # Tek senaryo + seed ile hızlı canlı test
   python experiments/run_experiments.py --senaryolar S2_main_surge --seedler 42

   # Tüm 18 koşuluk tam deney matrisi
   python experiments/run_experiments.py
   ```
   *(SUMO olmadan veri hattını sahte veriyle test etmek için: `python experiments/run_experiments.py --mock --mock-adim 120`)*

4. **Analiz, Grafikler ve Çıktı Doğrulaması:**
   ```bash
   python experiments/analyze.py
   python simulation/validate_outputs.py
   ```

### 7.3. Birim Testleri ve Teslim Kontrolleri
```bash
python -m unittest discover -s tests -v
python scripts/check_submission.py
python scripts/export_source_code.py --grup-no grupXX
```
