"""Deney çalıştırma betiği: senaryo × yöntem × seed koşularını sırayla ve otomatik çalıştırır.

Varsayılan: config/config.yaml'daki 3 senaryo × 2 yöntem (fixed, adaptive) × 3 seed = 18 koşu.
Her koşu için:
  1. run_id = {scenario}_{mode}_seed{seed} üretilir (config.yaml -> experiment.run_id_format).
  2. Koşu daha önce başarıyla bittiyse atlanır (--tekrar ile yeniden koşulur; eski verisi silinir).
  3. adaptive koşularda karar servisi arka planda başlatılır.
  4. Simülasyon komutu çalıştırılır ve bitmesi beklenir (zaman aşımı korumalı).
  5. ClickHouse'un Kafka'daki son mesajları da yazması için kısa süre beklenir, karar servisi durdurulur.
  6. Sonuç ClickHouse'taki experiment_runs tablosuna yazılır.

Çalıştırılacak komutlar experiments/komutlar.yaml'dadır (gerçek sistem ve mock için ayrı).
Ön koşul: altyapı ayakta olmalı ->  docker compose -f infra/docker-compose.yml up -d --wait

Örnekler (depo kökünden):
  python experiments/run_experiments.py                       # 18 koşunun hepsi (gerçek sistem)
  python experiments/run_experiments.py --senaryolar S2_main_surge --seedler 42
  python experiments/run_experiments.py --mock --mock-adim 120  # SUMO olmadan deney betiğini test et
  python experiments/run_experiments.py --kuru                  # yalnızca ne yapılacağını göster
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

import yaml

KOK = Path(__file__).resolve().parents[1]
CONFIG_YOLU = KOK / "config" / "config.yaml"
KOMUT_YOLU = KOK / "experiments" / "komutlar.yaml"
SONUC_DIZINI = KOK / "experiments" / "results"
SENARYO_DIZINI = KOK / "simulation" / "generated" / "scenarios"

KAFKA = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
CH_URL = os.environ.get("CLICKHOUSE_URL", "http://localhost:8123")
CH_KULLANICI = os.environ.get("CLICKHOUSE_USER", "yazlab")
CH_SIFRE = os.environ.get("CLICKHOUSE_PASSWORD", "yazlab")
CH_DB = os.environ.get("CLICKHOUSE_DB", "traffic")

# Bir koşu yeniden yapılırken eski verisi silinecek tablolar
KOSU_TABLOLARI = ["traffic_raw", "traffic_metrics", "control_decisions", "control_applied", "decision_latency"]


def yaml_oku(yol: Path) -> dict:
    with open(yol, encoding="utf-8") as dosya:
        return yaml.safe_load(dosya)


# ----------------------------------------------------------------------------- ClickHouse (HTTP)
def clickhouse(sorgu: str, veri: str | None = None, deneme: int = 3) -> str:
    """ClickHouse HTTP arayüzüne sorgu gönderir; geçici hatalarda birkaç kez dener."""
    url = f"{CH_URL}/?database={CH_DB}&query={urllib.parse.quote(sorgu)}"
    kimlik = base64.b64encode(f"{CH_KULLANICI}:{CH_SIFRE}".encode()).decode()
    for i in range(1, deneme + 1):
        istek = urllib.request.Request(url, data=veri.encode("utf-8") if veri is not None else None,
                                       method="POST" if veri is not None else "GET")
        istek.add_header("Authorization", f"Basic {kimlik}")
        try:
            with urllib.request.urlopen(istek, timeout=30) as yanit:
                return yanit.read().decode("utf-8")
        except urllib.error.HTTPError as hata:  # sorgu hatası: tekrar denemek anlamsız
            raise RuntimeError(f"ClickHouse sorgu hatası: {hata.read().decode('utf-8', 'replace')[:300]}") from hata
        except (urllib.error.URLError, OSError) as hata:
            if i == deneme:
                raise RuntimeError(f"ClickHouse'a ulaşılamadı ({CH_URL}): {hata}") from hata
            time.sleep(2)
    return ""


def clickhouse_komut(sorgu: str) -> None:
    clickhouse(sorgu, veri="")


def kosu_kaydet(kayit: dict) -> None:
    clickhouse("INSERT INTO experiment_runs FORMAT JSONEachRow", veri=json.dumps(kayit))


def biten_kosular() -> set[str]:
    cikti = clickhouse("SELECT run_id FROM experiment_runs FINAL WHERE status = 'ok' FORMAT TSV")
    return {satir for satir in cikti.splitlines() if satir}


def kosu_verisini_sil(run_id: str) -> None:
    for tablo in KOSU_TABLOLARI:
        clickhouse_komut(f"ALTER TABLE {tablo} DELETE WHERE run_id = '{run_id}' SETTINGS mutations_sync = 2")


def satir_sayisi(run_id: str) -> int:
    cikti = clickhouse(f"SELECT count() FROM traffic_raw WHERE run_id = '{run_id}' FORMAT TSV")
    return int(cikti.strip() or 0)


# ----------------------------------------------------------------------------- ön kontroller
def kafka_acik_mi(adres: str) -> bool:
    for parca in adres.split(","):
        sunucu, _, port = parca.strip().rpartition(":")
        try:
            with socket.create_connection((sunucu, int(port)), timeout=3):
                return True
        except OSError:
            continue
    return False


def on_kontrol(mock: bool, kosular: list[dict]) -> None:
    sorunlar = []
    if not kafka_acik_mi(KAFKA):
        sorunlar.append(f"Kafka'ya bağlanılamadı ({KAFKA}).")
    try:
        clickhouse("SELECT 1")
    except RuntimeError as hata:
        sorunlar.append(str(hata))
    if not mock:
        eksik = [k["sumocfg"] for k in kosular if not Path(k["sumocfg"]).exists()]
        if eksik:
            sorunlar.append(f"{len(eksik)} senaryo dosyası yok (ilk: {eksik[0]}). "
                            "Önce 'python simulation/setup_all.py' çalıştırın.")
    if sorunlar:
        print("HATA: deney başlatılamadı:")
        for sorun in sorunlar:
            print(f"  - {sorun}")
        print("Altyapı için: docker compose -f infra/docker-compose.yml up -d --wait")
        sys.exit(1)


# ----------------------------------------------------------------------------- koşu
def komut_olustur(sablon: list[str], degerler: dict) -> list[str]:
    return [str(parca).format(**degerler) for parca in sablon]


def surec_durdur(surec: subprocess.Popen | None, ad: str) -> None:
    if surec is None or surec.poll() is not None:
        return
    print(f"    {ad} durduruluyor...")
    surec.terminate()
    try:
        surec.wait(timeout=15)
    except subprocess.TimeoutExpired:
        surec.kill()
        surec.wait()


def kosu_yap(kosu: dict, komutlar: dict, args, log_dizini: Path) -> dict:
    run_id, mode = kosu["run_id"], kosu["mode"]
    ortam = {
        **os.environ,
        "RUN_ID": run_id, "SCENARIO": kosu["scenario"], "MODE": mode, "SEED": str(kosu["seed"]),
        "SUMOCFG": kosu["sumocfg"], "TRIPINFO_OUTPUT": kosu["tripinfo"], "EMISSION_OUTPUT": kosu["emission"],
        "KAFKA_BOOTSTRAP_SERVERS": KAFKA, "PYTHONIOENCODING": "utf-8",
    }
    sim_komutu = komut_olustur(komutlar["simulation"][mode], kosu)
    karar_sablonu = (komutlar.get("decision") or {}).get(mode)
    karar_komutu = komut_olustur(karar_sablonu, kosu) if karar_sablonu else None

    if args.kuru:
        if karar_komutu:
            print(f"    [karar]      {' '.join(karar_komutu)}")
        print(f"    [simülasyon] {' '.join(sim_komutu)}")
        return {"status": "kuru", "exit_code": 0, "note": ""}

    Path(kosu["tripinfo"]).parent.mkdir(parents=True, exist_ok=True)
    karar_surec = None
    karar_log = sim_log = None
    baslangic = int(time.time() * 1000)
    durum, cikis_kodu, not_ = "failed", -1, ""
    try:
        if karar_komutu:
            karar_log = open(log_dizini / f"{run_id}_decision.log", "w", encoding="utf-8")
            karar_surec = subprocess.Popen(karar_komutu, cwd=KOK, env=ortam, stdout=karar_log,
                                           stderr=subprocess.STDOUT)
            time.sleep(args.karar_hazirlik)
            if karar_surec.poll() is not None:
                raise RuntimeError(f"karar servisi hemen kapandı (çıkış {karar_surec.returncode}), "
                                   f"log: {karar_log.name}")

        sim_log = open(log_dizini / f"{run_id}_simulation.log", "w", encoding="utf-8")
        sim_surec = subprocess.Popen(sim_komutu, cwd=KOK, env=ortam, stdout=sim_log, stderr=subprocess.STDOUT)
        try:
            cikis_kodu = sim_surec.wait(timeout=args.zaman_asimi)
            durum = "ok" if cikis_kodu == 0 else "failed"
            if cikis_kodu != 0:
                not_ = f"simülasyon {cikis_kodu} koduyla çıktı, log: {sim_log.name}"
        except subprocess.TimeoutExpired:
            surec_durdur(sim_surec, "simülasyon")
            durum, not_ = "timeout", f"{args.zaman_asimi} sn zaman aşımı"

        # ClickHouse Kafka motoru ~7,5 sn'de bir yazar; son mesajların da tabloya girmesini bekle
        time.sleep(args.bekleme)
    except (OSError, RuntimeError) as hata:
        not_ = str(hata)
    finally:
        surec_durdur(karar_surec, "karar servisi")
        for dosya in (karar_log, sim_log):
            if dosya:
                dosya.close()

    return {"status": durum, "exit_code": cikis_kodu, "note": not_, "started_ms": baslangic,
            "finished_ms": int(time.time() * 1000)}


# ----------------------------------------------------------------------------- ana akış
def kosulari_hazirla(cfg: dict, args) -> list[dict]:
    sim, deney = cfg["simulation"], cfg["experiment"]
    senaryolar = args.senaryolar or sim["scenarios"]
    seedler = args.seedler or [int(s) for s in sim["seeds"]]
    modlar = args.modlar or deney["modes"]
    for ad, secilen, gecerli in (("senaryo", senaryolar, sim["scenarios"]), ("mod", modlar, deney["modes"])):
        bilinmeyen = set(secilen) - set(gecerli)
        if bilinmeyen:
            sys.exit(f"HATA: bilinmeyen {ad}: {', '.join(bilinmeyen)} (geçerli: {', '.join(gecerli)})")

    kosular = []
    for senaryo in senaryolar:          # aynı senaryo+seed'in fixed ve adaptive koşuları art arda gelsin
        for seed in seedler:
            for mod in modlar:
                run_id = deney["run_id_format"].format(scenario=senaryo, mode=mod, seed=seed)
                kosular.append({
                    "run_id": run_id, "scenario": senaryo, "mode": mod, "seed": seed,
                    "python": sys.executable,
                    "sumocfg": str(SENARYO_DIZINI / f"{senaryo}_seed{seed}.sumocfg"),
                    "tripinfo": str(SONUC_DIZINI / "sumo" / f"{run_id}_tripinfo.xml"),
                    "emission": str(SONUC_DIZINI / "sumo" / f"{run_id}_emission.xml"),
                    "duration": int(sim["duration_sec"]),
                    "mock_adim": args.mock_adim,
                })
    return kosular


def main() -> None:
    # Windows konsolu (cp1252) Türkçe karakterlerde çökmesin
    for akis in (sys.stdout, sys.stderr):
        if hasattr(akis, "reconfigure"):
            akis.reconfigure(encoding="utf-8", errors="replace")
    cfg = yaml_oku(CONFIG_YOLU)
    ap = argparse.ArgumentParser(description="Senaryo × yöntem × seed deney koşularını çalıştırır")
    ap.add_argument("--senaryolar", nargs="+", help="yalnızca bu senaryolar (varsayılan: hepsi)")
    ap.add_argument("--seedler", nargs="+", type=int, help="yalnızca bu seed'ler (varsayılan: hepsi)")
    ap.add_argument("--modlar", nargs="+", help="yalnızca bu yöntemler: fixed adaptive (varsayılan: ikisi)")
    ap.add_argument("--mock", action="store_true", help="SUMO yerine infra/mock_producer.py kullan")
    ap.add_argument("--mock-adim", type=int, default=120, help="mock koşu başına simülasyon adımı")
    ap.add_argument("--tekrar", action="store_true", help="başarıyla bitmiş koşuları da yeniden koş")
    ap.add_argument("--kuru", action="store_true", help="hiçbir şey çalıştırma, yalnızca planı göster")
    ap.add_argument("--zaman-asimi", type=int, default=None, help="koşu başına en uzun süre (sn)")
    ap.add_argument("--bekleme", type=float, default=12.0, help="koşu sonrası ClickHouse için bekleme (sn)")
    ap.add_argument("--karar-hazirlik", type=float, default=5.0, help="karar servisinin açılması için bekleme (sn)")
    args = ap.parse_args()
    if args.zaman_asimi is None:
        args.zaman_asimi = 600 if args.mock else int(cfg["simulation"]["duration_sec"]) * 2 + 300

    komutlar = yaml_oku(KOMUT_YOLU)["mock" if args.mock else "gercek"]
    kosular = kosulari_hazirla(cfg, args)
    log_dizini = SONUC_DIZINI / "logs"
    log_dizini.mkdir(parents=True, exist_ok=True)

    if not args.kuru:
        on_kontrol(args.mock, kosular)
        bitenler = set() if args.tekrar else biten_kosular()
    else:
        bitenler = set()

    print(f"{len(kosular)} koşu planlandı ({'mock' if args.mock else 'gerçek sistem'}), "
          f"{len(bitenler & {k['run_id'] for k in kosular})} tanesi daha önce bitmiş.")

    # Ctrl+C: çalışan koşu temizlenip çıkılır
    signal.signal(signal.SIGINT, signal.default_int_handler)
    sonuclar = []
    try:
        for sira, kosu in enumerate(kosular, 1):
            print(f"\n[{sira}/{len(kosular)}] {kosu['run_id']}")
            if kosu["run_id"] in bitenler:
                print("    daha önce başarıyla bitmiş, atlanıyor (yeniden koşmak için --tekrar)")
                sonuclar.append((kosu["run_id"], "atlandı", ""))
                continue
            if not args.kuru:
                kosu_verisini_sil(kosu["run_id"])  # yarım kalmış eski koşunun verisi karışmasın

            sonuc = kosu_yap(kosu, komutlar, args, log_dizini)
            if args.kuru:
                continue
            mesaj = satir_sayisi(kosu["run_id"])
            if sonuc["status"] == "ok" and mesaj == 0:
                sonuc.update(status="failed", note="simülasyon bitti ama ClickHouse'a hiç traffic_raw gelmedi")
            kosu_kaydet({
                "run_id": kosu["run_id"], "scenario": kosu["scenario"], "mode": kosu["mode"],
                "seed": kosu["seed"], "started_ms": sonuc["started_ms"], "finished_ms": sonuc["finished_ms"],
                "status": sonuc["status"], "exit_code": sonuc["exit_code"],
                "tripinfo_path": kosu["tripinfo"], "emission_path": kosu["emission"], "note": sonuc["note"],
            })
            sure = (sonuc["finished_ms"] - sonuc["started_ms"]) / 1000
            print(f"    -> {sonuc['status']} ({sure:.0f} sn, {mesaj} ham mesaj) {sonuc['note']}")
            sonuclar.append((kosu["run_id"], sonuc["status"], sonuc["note"]))
    except KeyboardInterrupt:
        print("\nKullanıcı durdurdu. Yarım kalan koşu bir sonraki çalıştırmada baştan yapılır.")

    if not args.kuru:
        print("\n=== Özet ===")
        for run_id, durum, not_ in sonuclar:
            print(f"  {durum:8} {run_id}  {not_}")
        basarisiz = [s for s in sonuclar if s[1] not in ("ok", "atlandı")]
        sys.exit(1 if basarisiz else 0)


if __name__ == "__main__":
    main()
