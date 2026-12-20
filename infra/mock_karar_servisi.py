"""Sahte (mock) karar servisi: 1. kişinin decision/ servisi hazır olmadan kapalı çevrimi test etmek için.

Gerçek Spark çıktısını (traffic_metrics) okur, config.yaml'daki `decision:` eşiklerine göre yoğunluk seviyesi
belirler ve plan değişince control_decisions'a karar basar. Kararı SUMO'ya uygulama (control_applied) işi
mock_producer.py --geri-besleme tarafındadır; böylece zincir gerçek sistemdeki gibi parçalara ayrılır:

  mock_producer (SUMO yerine) -> traffic_raw -> Spark -> traffic_metrics -> BU SERVİS -> control_decisions
      ^                                                                                       |
      +---------------- mock_producer --geri-besleme planı uygular, control_applied basar <----+

Karar kuralı (gerçek servis için yalnızca örnek; asıl kural 1. kişinindir):
  * high   : avg_queue >= high_queue   ya da avg_waiting_time >= high_waiting_sec   -> ana_yol_uzun
  * medium : avg_queue >= medium_queue ya da avg_waiting_time >= medium_waiting_sec -> normal
  * low    : aksi halde                                                             -> yan_yol_uzun
  * Seviye düşerken eşiğin hysteresis_ratio katının altına inmek gerekir (salınım olmasın).
  * Yeni seviye `consecutive_windows` ardışık pencerede görülmeden plan değişmez.
  * Bir plan değişikliğinden sonra `min_control_interval_sec` geçmeden yenisi yapılmaz (pencere zamanına göre).

Yalnızca mode=adaptive mesajlarına karar verir. RUN_ID ortam değişkeni verilirse yalnızca o koşuyu dinler.

Örnek (depo kökünden, altyapı ve Spark ayaktayken):
  python infra/mock_karar_servisi.py
"""

from __future__ import annotations

import json
import os
import signal
import sys
import time
import warnings
from datetime import datetime
from pathlib import Path

import yaml
from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.errors import KafkaError

warnings.filterwarnings("ignore", message=".*serializer does not implement.*", category=DeprecationWarning)
warnings.filterwarnings("ignore", message=".*deserializer does not implement.*", category=DeprecationWarning)

KOK = Path(__file__).resolve().parents[1]
SEVIYE_SIRASI = {"low": 0, "medium": 1, "high": 2}
SEVIYE_PLANI = {"high": "ana_yol_uzun", "medium": "normal", "low": "yan_yol_uzun"}


def iso_ms(metin: str) -> int:
    return int(datetime.fromisoformat(metin.replace("Z", "+00:00")).timestamp() * 1000)


class KavsakDurumu:
    def __init__(self) -> None:
        self.seviye = "medium"        # başlangıç planı normal (= medium)
        self.plan = "normal"
        self.aday: str | None = None  # art arda görülen yeni seviye
        self.aday_sayisi = 0
        self.son_degisim_ms = 0
        self.son_pencere_ms = 0


def seviye_bul(gosterge: dict, onceki: str, esik: dict) -> str:
    kuyruk, bekleme = gosterge["avg_queue"], gosterge["avg_waiting_time"]
    h = esik["hysteresis_ratio"]

    def ustunde(seviye: str, carpan: float = 1.0) -> bool:
        return kuyruk >= esik[f"{seviye}_queue"] * carpan or bekleme >= esik[f"{seviye}_waiting_sec"] * carpan

    # Bulunulan seviyede kalmak için daha düşük (histerezisli) eşik yeter
    if ustunde("high", h if onceki == "high" else 1.0):
        return "high"
    if ustunde("medium", h if SEVIYE_SIRASI[onceki] >= 1 else 1.0):
        return "medium"
    return "low"


def baglan(adres: str, topics: dict, deneme: int = 10) -> tuple[KafkaConsumer, KafkaProducer]:
    for i in range(1, deneme + 1):
        try:
            consumer = KafkaConsumer(
                bootstrap_servers=adres,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                enable_auto_commit=False,
                consumer_timeout_ms=1000,
            )
            bolumler = consumer.partitions_for_topic(topics["metrics"])
            if not bolumler:
                raise KafkaError(f"'{topics['metrics']}' topic'i yok")
            # Gruba girmeden tüm bölümleri al ve sona atla: yalnızca bundan sonraki pencerelere karar verilir
            tp = [TopicPartition(topics["metrics"], b) for b in bolumler]
            consumer.assign(tp)
            consumer.seek_to_end(*tp)
            for t in tp:
                consumer.position(t)
            producer = KafkaProducer(
                bootstrap_servers=adres,
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8"),
                acks=1, linger_ms=0, max_block_ms=5000,
            )
            return consumer, producer
        except KafkaError as hata:
            print(f"[{i}/{deneme}] Kafka'ya bağlanılamadı ({adres}): {hata}", flush=True)
            time.sleep(3)
    sys.exit(f"HATA: Kafka'ya ulaşılamadı ({adres}).")


def main() -> None:
    for akis in (sys.stdout, sys.stderr):
        if hasattr(akis, "reconfigure"):
            akis.reconfigure(encoding="utf-8", errors="replace")
    with open(KOK / "config" / "config.yaml", encoding="utf-8") as dosya:
        cfg = yaml.safe_load(dosya)
    topics, karar_cfg = cfg["kafka"]["topics"], cfg["decision"]
    esik = karar_cfg["thresholds"]
    ardisik = int(karar_cfg["consecutive_windows"])
    min_aralik_ms = int(karar_cfg["min_control_interval_sec"]) * 1000
    adres = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
    hedef_run = os.environ.get("RUN_ID")

    consumer, producer = baglan(adres, topics)
    durumlar: dict[tuple[str, str], KavsakDurumu] = {}
    calis = True

    def dur(*_):
        nonlocal calis
        calis = False
    signal.signal(signal.SIGINT, dur)
    signal.signal(signal.SIGTERM, dur)

    print(f"Sahte karar servisi başladı (Kafka={adres}, koşu={hedef_run or 'hepsi'})", flush=True)
    sayac = 0
    while calis:
        try:
            for kayit in consumer:
                g = kayit.value
                if g.get("mode") != "adaptive" or (hedef_run and g.get("run_id") != hedef_run):
                    continue
                anahtar = (g["run_id"], g["junction_id"])
                d = durumlar.setdefault(anahtar, KavsakDurumu())
                pencere_ms = iso_ms(g["window_end"])
                if pencere_ms <= d.son_pencere_ms:  # geç/yinelenen pencere
                    continue
                d.son_pencere_ms = pencere_ms

                seviye = seviye_bul(g, d.seviye, esik)
                if seviye == d.seviye:
                    d.aday, d.aday_sayisi = None, 0
                    continue
                d.aday_sayisi = d.aday_sayisi + 1 if seviye == d.aday else 1
                d.aday = seviye
                if d.aday_sayisi < ardisik or pencere_ms - d.son_degisim_ms < min_aralik_ms:
                    continue

                yeni_plan = SEVIYE_PLANI[seviye]
                karar = {
                    "run_id": g["run_id"], "timestamp_ms": int(time.time() * 1000),
                    "source_event_ts_ms": int(g["latest_event_ts_ms"]),
                    "sim_step": 0.0,  # traffic_metrics'te sim_step yok (bkz. 1. kişiye iletilen not)
                    "scenario": g["scenario"], "mode": g["mode"], "seed": g["seed"],
                    "junction_id": g["junction_id"], "density_level": seviye,
                    "previous_plan": d.plan, "selected_plan": yeni_plan,
                    "reason": f"MOCK avg_queue={g['avg_queue']} avg_waiting={g['avg_waiting_time']} "
                              f"({ardisik} ardışık pencere)",
                }
                d.seviye, d.plan, d.aday, d.aday_sayisi, d.son_degisim_ms = seviye, yeni_plan, None, 0, pencere_ms
                if yeni_plan == karar["previous_plan"]:
                    continue  # seviye değişti ama plan aynı
                producer.send(topics["decisions"], key=f"{g['run_id']}:{g['junction_id']}", value=karar)
                producer.flush(timeout=5)
                sayac += 1
                print(f"{g['run_id']} {g['junction_id']}: {karar['previous_plan']} -> {yeni_plan} "
                      f"({seviye}, kuyruk {g['avg_queue']})", flush=True)
                if not calis:
                    break
        except KafkaError as hata:
            print(f"Kafka hatası, 3 sn sonra devam: {hata}", flush=True)
            time.sleep(3)

    producer.flush(timeout=5)
    producer.close()
    consumer.close()
    print(f"Sahte karar servisi durdu. Gönderilen karar: {sayac}", flush=True)


if __name__ == "__main__":
    main()
