"""Tek plan testi: sinyal planlarının senaryolara uygun olup olmadığını Kafka olmadan, hızlıca sınar.

Her senaryo × plan için SUMO bir kez koşulur ve K1–K3'ün hepsi koşu boyunca TEK bir planda tutulur
(normal, ana_yol_uzun, yan_yol_uzun). Adaptif kontrolün kazanç sağlayabilmesi için en azından şu beklenir:
  * S2_main_surge      : ana_yol_uzun, normal'den iyi
  * S3_side_congestion : yan_yol_uzun, normal'den iyi
Bu sağlanmıyorsa adaptif kontrol doğru planı seçse bile sabit zamanlıyı geçemez; sorun planlarda ya da
senaryo talebindedir.

--fazlar ile ayrıca her kavşakta hangi yeşil fazın hangi yaklaşımı (giriş kenarını) yönettiği ve o
yaklaşıma senaryo rota dosyasında kaç "main_" / "side_" rotalı araç geldiği yazdırılır (getControlledLinks).

Ön koşul: python simulation/setup_all.py çalıştırılmış olmalı (ağ, TLS planları ve senaryolar).
SUMO, SUMO_HOME'dan bulunur; yoksa pip'le kurulan eclipse-sumo paketi denenir.

Örnekler (depo kökünden):
  python experiments/plan_testi.py                      # 3 senaryo × 3 plan, seed 42
  python experiments/plan_testi.py --fazlar             # + faz-yaklaşım-talep tablosu
  python experiments/plan_testi.py --senaryolar S2_main_surge --seedler 42 101
"""

from __future__ import annotations

import argparse
import collections
import os
import sys
import tempfile
import xml.etree.ElementTree as ET
from pathlib import Path

import yaml

KOK = Path(__file__).resolve().parents[1]
SENARYO_DIZINI = KOK / "simulation" / "generated" / "scenarios"
PLANLAR = ["normal", "ana_yol_uzun", "yan_yol_uzun"]
BEKLENEN = {"S2_main_surge": "ana_yol_uzun", "S3_side_congestion": "yan_yol_uzun"}


def sumo_hazirla():
    """SUMO_HOME yoksa pip'teki eclipse-sumo paketinden bulur; traci ve sumolib'i döndürür."""
    if not os.environ.get("SUMO_HOME"):
        try:
            import sumo  # eclipse-sumo paketi
            os.environ["SUMO_HOME"] = sumo.SUMO_HOME
        except ImportError:
            sys.exit("HATA: SUMO bulunamadı. SUMO_HOME'u ayarlayın ya da 'pip install eclipse-sumo' kurun.")
    import sumolib
    import traci
    return traci, sumolib


def sumo_baslat(traci, sumolib, sumocfg: Path, tripinfo: str) -> None:
    traci.start([sumolib.checkBinary("sumo"), "-c", str(sumocfg), "--tripinfo-output", tripinfo,
                 "--emission-output", os.devnull, "--no-warnings", "--no-step-log"])


def tek_plan_kos(traci, sumolib, sumocfg: Path, tls_idler: list[str], plan: str, sure: int) -> dict:
    with tempfile.TemporaryDirectory() as gecici:
        tripinfo = os.path.join(gecici, "tripinfo.xml")
        sumo_baslat(traci, sumolib, sumocfg, tripinfo)
        try:
            for tls in tls_idler:
                traci.trafficlight.setProgram(tls, plan)
            isinlanma = 0
            while traci.simulation.getMinExpectedNumber() > 0 and traci.simulation.getTime() < sure:
                traci.simulationStep()
                isinlanma += traci.simulation.getStartingTeleportNumber()
        finally:
            traci.close()
        araclar = list(ET.parse(tripinfo).getroot().iter("tripinfo"))
    n = len(araclar) or 1
    return {
        "throughput": len(araclar),
        "bekleme": sum(float(a.get("waitingTime")) for a in araclar) / n,
        "zaman_kaybi": sum(float(a.get("timeLoss")) for a in araclar) / n,
        "isinlanma": isinlanma,
    }


def rota_talebi(rou_yolu: Path) -> collections.Counter:
    """(kenar, 'main'|'side') -> o kenardan geçen araç sayısı."""
    kok = ET.parse(rou_yolu).getroot()
    rotalar = {r.get("id"): r.get("edges").split() for r in kok.iter("route")}
    sayac = collections.Counter()
    for arac in kok.iter("vehicle"):
        tur = arac.get("route").split("_")[0]
        for kenar in rotalar.get(arac.get("route"), []):
            sayac[(kenar, tur)] += 1
    return sayac


def faz_raporu(traci, sumolib, cfg: dict, senaryolar: list[str], seed: int) -> None:
    sim = cfg["simulation"]
    gen = KOK / "simulation" / "generated"
    ag = sumolib.net.readNet(str(gen / sim["network_filename"]), withPrograms=True)
    talepler = {s: rota_talebi(SENARYO_DIZINI / f"{s}_seed{seed}.rou.xml") for s in senaryolar}

    sumo_baslat(traci, sumolib, SENARYO_DIZINI / f"{senaryolar[0]}_seed{seed}.sumocfg", os.devnull)
    try:
        for kavsak, tls in sim["junction_tls_map"].items():
            fazlar = traci.trafficlight.getAllProgramLogics(tls)
            normal = next((p for p in fazlar if p.programID == "normal"), fazlar[0])
            # build_tls_plans ile aynı kural: içinde y olan faz sarıdır, G/g içeren diğerleri yeşil
            yesiller = [(i, f.state) for i, f in enumerate(normal.phases)
                        if "y" not in f.state.lower() and ("G" in f.state or "g" in f.state)]
            ana_faz = sim.get("junction_main_phase", {}).get(kavsak, yesiller[0][0])
            baglar = traci.trafficlight.getControlledLinks(tls)
            print(f"\n=== {kavsak} (tls {tls})  ana faz: {ana_faz} (config junction_main_phase; "
                  "ana_yol_uzun'da uzun yanar)")
            for no, durum in yesiller:
                etiket = "ANA" if no == ana_faz else "yan"
                girisler = sorted({ag.getLane(g).getEdge() for i, b in enumerate(baglar)
                                   if i < len(durum) and durum[i] in "Gg" for g, _, _ in b},
                                  key=lambda e: e.getID())
                for kenar in girisler:
                    talep = "  ".join(f"{s.split('_')[0]}: main={talepler[s][(kenar.getID(), 'main')]:4} "
                                      f"side={talepler[s][(kenar.getID(), 'side')]:4}" for s in senaryolar)
                    print(f"  faz {no} ({etiket})  giriş {kenar.getID():>16}  şerit={kenar.getLaneNumber()} "
                          f"öncelik={kenar.getPriority():2}  | {talep}")
    finally:
        traci.close()


def main() -> None:
    for akis in (sys.stdout, sys.stderr):  # Windows konsolu (cp1252) Türkçe karakterlerde çökmesin
        if hasattr(akis, "reconfigure"):
            akis.reconfigure(encoding="utf-8", errors="replace")
    with open(KOK / "config" / "config.yaml", encoding="utf-8") as dosya:
        cfg = yaml.safe_load(dosya)
    sim = cfg["simulation"]

    ap = argparse.ArgumentParser(description="Her kavşağı tek planda tutarak planların senaryolara uygunluğunu sınar")
    ap.add_argument("--senaryolar", nargs="+", default=sim["scenarios"], choices=sim["scenarios"])
    ap.add_argument("--seedler", nargs="+", type=int, default=[int(sim["seeds"][0])])
    ap.add_argument("--fazlar", action="store_true", help="faz -> giriş kenarı -> talep tablosunu da yazdır")
    args = ap.parse_args()

    eksik = [s for s in args.senaryolar for t in args.seedler
             if not (SENARYO_DIZINI / f"{s}_seed{t}.sumocfg").exists()]
    if eksik:
        sys.exit(f"HATA: senaryo dosyaları yok ({eksik[0]}...). Önce: python simulation/setup_all.py")

    traci, sumolib = sumo_hazirla()
    tls_idler = list(sim["junction_tls_map"].values())
    sure = int(sim["duration_sec"])

    if args.fazlar:
        faz_raporu(traci, sumolib, cfg, args.senaryolar, args.seedler[0])

    print(f"\nTek plan testi ({sure} sn, seed {', '.join(map(str, args.seedler))}; değerler seed ortalaması)")
    print(f"{'senaryo':20} {'plan':13} {'throughput':>10} {'ort_bekleme':>12} {'zaman_kaybı':>12} {'ışınlanma':>10}")
    sonuclar: dict[tuple[str, str], dict] = {}
    for senaryo in args.senaryolar:
        for plan in PLANLAR:
            kosular = [tek_plan_kos(traci, sumolib, SENARYO_DIZINI / f"{senaryo}_seed{t}.sumocfg", tls_idler, plan, sure)
                       for t in args.seedler]
            ort = {k: sum(k_[k] for k_ in kosular) / len(kosular) for k in kosular[0]}
            sonuclar[(senaryo, plan)] = ort
            print(f"{senaryo:20} {plan:13} {ort['throughput']:10.0f} {ort['bekleme']:11.1f}s "
                  f"{ort['zaman_kaybi']:11.1f}s {ort['isinlanma']:10.0f}", flush=True)

    print("\nBeklenti kontrolü (adaptif kontrolün kazanç sağlayabilmesi için):")
    basarisiz = 0
    for senaryo, plan in BEKLENEN.items():
        if senaryo not in args.senaryolar:
            continue
        aday, normal = sonuclar[(senaryo, plan)], sonuclar[(senaryo, "normal")]
        iyi = aday["bekleme"] < normal["bekleme"] and aday["throughput"] >= normal["throughput"] * 0.98
        basarisiz += not iyi
        print(f"  {'✓' if iyi else '✗'} {senaryo}: {plan} bekleme {aday['bekleme']:.1f}s / throughput "
              f"{aday['throughput']:.0f}  vs  normal {normal['bekleme']:.1f}s / {normal['throughput']:.0f}")
    sys.exit(1 if basarisiz else 0)


if __name__ == "__main__":
    main()
