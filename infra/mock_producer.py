"""Sahte (mock) veri üreticisi — SUMO ve Spark hazır olmadan veri hattını test etmek için.

contracts/schemas.md'deki formatta Kafka'ya mesaj basar:
  * traffic_raw         : her simülasyon adımında her kavşak için bir mesaj (her zaman)
  * traffic_metrics     : --metrics (ya da --hepsi) verilirse, pencere sonunda sahte Spark çıktısı
                          (Spark işi çalışıyorsa VERMEYİN; gerçek pencerelerle karışır)
  * control_decisions   : --kararlar (ya da --hepsi) verilirse, kuyruk eşiği aşılınca sahte karar
  * control_applied     : --kararlar (ya da --hepsi) verilirse, kararın SUMO'ya uygulandığı an (uçtan uca gecikme)

--geri-besleme: sahte kararlar yerine control_decisions dinlenir (gerçek ya da infra/mock_karar_servisi.py
kararları); bu koşuya ait karar gelince plan "uygulanır", control_applied basılır ve sonraki ham ölçümler
yeni planla üretilir. Böylece Spark -> karar -> uygulama kapalı çevrimi SUMO olmadan denenir.

Kuyruk yoğunluğu zamanla dalgalanır (kavşaklar farklı fazda), böylece plan değişiklikleri de üretilir.

Örnek (depo kökünden, servisler ayaktayken):
  python infra/mock_producer.py --adim 120 --hiz 20
  python infra/mock_producer.py --senaryo S2_main_surge --mod adaptive --seed 42 --hepsi
  python infra/mock_producer.py --adim 600 --kararlar      # Spark çalışırken (Grafana testi)
  python infra/mock_producer.py --mod adaptive --adim 600 --hiz 4 --geri-besleme   # + mock_karar_servisi.py

Kafka adresi KAFKA_BOOTSTRAP_SERVERS ortam değişkeninden okunur (bilgisayardan: localhost:9094).
"""

import argparse
import json
import math
import os
import random
import sys
import threading
import time
import warnings
from datetime import datetime, timezone
from pathlib import Path

import yaml
from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.errors import KafkaError

# kafka-python 3.x, fonksiyon olarak verilen serializer'lar için uyarı basıyor; davranış aynı, uyarıyı gizle
warnings.filterwarnings("ignore", message=".*serializer does not implement.*", category=DeprecationWarning)
warnings.filterwarnings("ignore", message=".*deserializer does not implement.*", category=DeprecationWarning)

KOK_DIZIN = Path(__file__).resolve().parents[1]
CONFIG_YOLU = KOK_DIZIN / "config" / "config.yaml"


def config_oku() -> dict:
    with open(CONFIG_YOLU, encoding="utf-8") as dosya:
        return yaml.safe_load(dosya)


def kafka_adresi() -> str:
    # Ortam değişkeni varsa o geçerli; yoksa bilgisayardan erişim için localhost:9094
    return os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")


def producer_olustur(adres: str, test_topic: str, deneme: int = 10) -> KafkaProducer:
    """Kafka'ya bağlanana kadar birkaç kez dener; olmazsa anlaşılır hata verip çıkar.

    kafka-python 2.x ve 3.x'te bağlantı hataları farklı sınıflarla geldiği için genel KafkaError yakalanır
    ve bağlantı, topic'in bölüm bilgisi gerçekten okunarak doğrulanır.
    """
    for i in range(1, deneme + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=adres,
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8"),
                acks=1,
                linger_ms=5,
                max_block_ms=5000,
            )
            if producer.partitions_for(test_topic):
                return producer
            producer.close()
            print(f"[{i}/{deneme}] '{test_topic}' topic'i bulunamadı (kafka-init çalıştı mı?)")
        except KafkaError as hata:
            print(f"[{i}/{deneme}] Kafka'ya bağlanılamadı ({adres}): {hata.__class__.__name__}")
        time.sleep(3)
    sys.exit(f"HATA: Kafka'ya ulaşılamadı ({adres}). 'docker compose -f infra/docker-compose.yml ps' ile kontrol edin.")


def simdi_ms() -> int:
    return int(time.time() * 1000)


def iso(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


# Yoğunluğa uygun plan kuyruğu azaltır, uygunsuz plan artırır (adaptif kontrolün etkisini taklit eder)
def plan_etkisi(plan: str, yogunluk: float) -> float:
    uygun = "ana_yol_uzun" if yogunluk >= 2.0 else "normal" if yogunluk >= 1.0 else "yan_yol_uzun"
    if plan == uygun:
        return 0.85
    return 1.0 if plan == "normal" else 1.15


class GeriBesleme(threading.Thread):
    """control_decisions'ı dinler; bu koşunun kararlarını uygular ve control_applied basar (TraCI consumer yerine)."""

    def __init__(self, adres: str, topics: dict, producer: KafkaProducer, ortak: dict,
                 aktif_plan: dict, adim_ref: list, sayac: dict) -> None:
        super().__init__(daemon=True)
        self.topics, self.producer, self.ortak = topics, producer, ortak
        self.aktif_plan, self.adim_ref, self.sayac = aktif_plan, adim_ref, sayac
        self.dur = threading.Event()
        self.consumer = KafkaConsumer(
            bootstrap_servers=adres, enable_auto_commit=False, consumer_timeout_ms=500,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")))
        bolumler = self.consumer.partitions_for_topic(topics["decisions"]) or {0}
        tp = [TopicPartition(topics["decisions"], b) for b in bolumler]
        self.consumer.assign(tp)
        self.consumer.seek_to_end(*tp)
        for t in tp:  # konumu şimdi sabitle: üretim başlamadan önceki kararlar okunmasın
            self.consumer.position(t)

    def run(self) -> None:
        while not self.dur.is_set():
            try:
                for kayit in self.consumer:
                    karar = kayit.value
                    if karar.get("run_id") != self.ortak["run_id"]:
                        continue
                    time.sleep(random.uniform(0.01, 0.05))  # TraCI'nin planı uygulama süresi
                    uygulama_ms = simdi_ms()
                    kavsak = karar["junction_id"]
                    self.aktif_plan[kavsak] = karar["selected_plan"]
                    self.producer.send(self.topics["applied"], key=f"{self.ortak['run_id']}:{kavsak}", value={
                        **self.ortak,
                        "junction_id": kavsak,
                        "sim_step": float(self.adim_ref[0]),
                        "density_level": karar["density_level"],
                        "selected_plan": karar["selected_plan"],
                        "source_event_ts_ms": karar["source_event_ts_ms"],
                        "decision_ts_ms": karar["timestamp_ms"],
                        "applied_ts_ms": uygulama_ms,
                        "e2e_latency_ms": uygulama_ms - int(karar["source_event_ts_ms"]),
                    })
                    self.sayac["applied"] += 1
                    if self.dur.is_set():
                        break
            except KafkaError as hata:
                print(f"Geri besleme: Kafka hatası, devam ediliyor ({hata.__class__.__name__})", flush=True)
                time.sleep(2)
        self.consumer.close()


def ham_mesaj(ortak: dict, adim: int, kavsak: str, plan: str, yogunluk: float) -> dict:
    """Bir kavşak için gerçekçi sayılabilecek rastgele ölçüm üretir."""
    yogunluk *= plan_etkisi(plan, yogunluk)
    kuyruk = max(0, round(random.gauss(6 * yogunluk, 2)))
    return {
        **ortak,
        "timestamp_ms": simdi_ms(),
        "sim_step": float(adim),
        "junction_id": kavsak,
        "queue_length": kuyruk,
        "waiting_time": round(max(0.0, kuyruk * random.uniform(2.0, 3.5)), 2),
        "avg_speed": round(max(0.0, 13.9 - kuyruk * random.uniform(0.6, 0.9)), 2),
        "occupancy": round(min(1.0, 0.08 * kuyruk + random.uniform(0, 0.1)), 3),
        "vehicle_count": kuyruk + random.randint(0, 6),
        "active_plan": plan,
    }


def main() -> None:
    for akis in (sys.stdout, sys.stderr):  # Windows konsolu (cp1252) Türkçe karakterlerde çökmesin
        if hasattr(akis, "reconfigure"):
            akis.reconfigure(encoding="utf-8", errors="replace")
    cfg = config_oku()
    sim = cfg["simulation"]
    topics = cfg["kafka"]["topics"]
    planlar = list(sim["plan_durations_sec"].keys() - {"yellow"})  # normal, ana_yol_uzun, yan_yol_uzun

    ap = argparse.ArgumentParser(description="Sahte trafik verisi üreticisi")
    ap.add_argument("--senaryo", default=sim["scenarios"][0], choices=sim["scenarios"])
    ap.add_argument("--mod", default=cfg["experiment"]["modes"][0], choices=cfg["experiment"]["modes"])
    ap.add_argument("--seed", type=int, default=sim["seeds"][0])
    ap.add_argument("--adim", type=int, default=60, help="kaç simülasyon adımı üretilsin")
    ap.add_argument("--hiz", type=float, default=10.0, help="saniyede kaç simülasyon adımı (0 = beklemeden)")
    ap.add_argument("--metrics", action="store_true", help="sahte traffic_metrics bas (Spark yerine)")
    ap.add_argument("--kararlar", action="store_true", help="sahte control_decisions + control_applied bas")
    ap.add_argument("--hepsi", action="store_true", help="--metrics ve --kararlar birlikte")
    ap.add_argument("--geri-besleme", action="store_true",
                    help="control_decisions'ı dinle, kararları uygula ve control_applied bas (kapalı çevrim)")
    ap.add_argument("--son-bekleme", type=float, default=30.0,
                    help="--geri-besleme'de üretim bitince geç gelen kararlar için bekleme (sn)")
    args = ap.parse_args()
    if args.hepsi:
        args.metrics = args.kararlar = True
    if args.geri_besleme and args.kararlar:
        ap.error("--geri-besleme ile --kararlar birlikte kullanılamaz (kararlar karar servisinden gelir)")

    run_id = cfg["experiment"]["run_id_format"].format(scenario=args.senaryo, mode=args.mod, seed=args.seed)
    ortak = {"run_id": run_id, "scenario": args.senaryo, "mode": args.mod, "seed": args.seed}
    random.seed(args.seed)

    adres = kafka_adresi()
    producer = producer_olustur(adres, topics["raw"])
    pencere = int(cfg["streaming"]["window_duration_sec"])
    yogunluk = {"S1_normal": 1.0, "S2_main_surge": 2.0, "S3_side_congestion": 1.6}.get(args.senaryo, 1.0)
    aktif_plan = {k: "normal" for k in sim["junctions"]}
    pencere_tamponu = {k: [] for k in sim["junctions"]}
    sayac = {"raw": 0, "metrics": 0, "decisions": 0, "applied": 0}

    faz = {k: i * 2.1 for i, k in enumerate(sim["junctions"])}  # kavşaklar farklı zamanda yoğunlaşsın
    adim_ref = [0]
    geri = None
    if args.geri_besleme:
        geri = GeriBesleme(adres, topics, producer, ortak, aktif_plan, adim_ref, sayac)
        geri.start()
    print(f"run_id={run_id}  Kafka={adres}  adım={args.adim}  metrics={args.metrics}  kararlar={args.kararlar}"
          f"  geri_besleme={args.geri_besleme}", flush=True)
    for adim in range(1, args.adim + 1):
        adim_ref[0] = adim
        for kavsak in sim["junctions"]:
            dalga = 0.6 + 0.8 * (0.5 + 0.5 * math.sin(2 * math.pi * adim / 180 + faz[kavsak]))
            mesaj = ham_mesaj(ortak, adim, kavsak, aktif_plan[kavsak], yogunluk * dalga)
            producer.send(topics["raw"], key=f"{run_id}:{kavsak}", value=mesaj)
            sayac["raw"] += 1
            pencere_tamponu[kavsak].append(mesaj)

        # Pencere bitti: sahte Spark çıktısı + gerekirse sahte karar
        if (args.metrics or args.kararlar) and adim % pencere == 0:
            for kavsak, kayitlar in pencere_tamponu.items():
                n = len(kayitlar)
                bitis_ms = kayitlar[-1]["timestamp_ms"]
                gosterge = {
                    **ortak,
                    "window_start": iso(kayitlar[0]["timestamp_ms"]),
                    "window_end": iso(bitis_ms),
                    "junction_id": kavsak,
                    "avg_queue": round(sum(k["queue_length"] for k in kayitlar) / n, 2),
                    "avg_waiting_time": round(sum(k["waiting_time"] for k in kayitlar) / n, 2),
                    "avg_speed": round(sum(k["avg_speed"] for k in kayitlar) / n, 2),
                    "avg_occupancy": round(sum(k["occupancy"] for k in kayitlar) / n, 3),
                    "latest_event_ts_ms": bitis_ms,
                }
                if args.metrics:
                    producer.send(topics["metrics"], key=f"{run_id}:{kavsak}", value=gosterge)
                    sayac["metrics"] += 1

                kuyruk = gosterge["avg_queue"]
                seviye = "high" if kuyruk >= 10 else "medium" if kuyruk >= 6 else "low"
                yeni_plan = {"high": "ana_yol_uzun", "medium": "normal", "low": "yan_yol_uzun"}[seviye]
                if args.kararlar and yeni_plan != aktif_plan[kavsak]:
                    time.sleep(random.uniform(0.02, 0.08))  # karar servisinin işlem süresini taklit et
                    karar = {
                        **ortak,
                        "timestamp_ms": simdi_ms(),
                        "source_event_ts_ms": bitis_ms,
                        "sim_step": float(adim),
                        "junction_id": kavsak,
                        "density_level": seviye,
                        "previous_plan": aktif_plan[kavsak],
                        "selected_plan": yeni_plan,
                        "reason": f"MOCK avg_queue={gosterge['avg_queue']}",
                    }
                    producer.send(topics["decisions"], key=f"{run_id}:{kavsak}", value=karar)
                    sayac["decisions"] += 1

                    time.sleep(random.uniform(0.01, 0.05))  # TraCI consumer'ın planı uygulama süresi
                    uygulama_ms = simdi_ms()
                    uygulanan = {
                        **ortak,
                        "junction_id": kavsak,
                        "sim_step": float(adim),
                        "density_level": karar["density_level"],
                        "selected_plan": yeni_plan,
                        "source_event_ts_ms": bitis_ms,
                        "decision_ts_ms": karar["timestamp_ms"],
                        "applied_ts_ms": uygulama_ms,
                        "e2e_latency_ms": uygulama_ms - bitis_ms,
                    }
                    producer.send(topics["applied"], key=f"{run_id}:{kavsak}", value=uygulanan)
                    sayac["applied"] += 1
                    aktif_plan[kavsak] = yeni_plan
                pencere_tamponu[kavsak] = []

        if args.hiz > 0:
            time.sleep(1.0 / args.hiz)

    if geri:
        # Spark son pencereleri watermark geçince yayınlar; geç gelen kararlar da uygulanabilsin
        producer.flush(timeout=15)
        time.sleep(args.son_bekleme)
        geri.dur.set()
        geri.join(timeout=5)
    try:
        producer.flush(timeout=15)
    except KafkaError as hata:
        sys.exit(f"HATA: mesajlar Kafka'ya gönderilemedi: {hata}")
    producer.close()
    print(f"Bitti. Gönderilen mesajlar: {sayac}")


if __name__ == "__main__":
    main()
