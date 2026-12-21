"""18 deney koşusunun SUMO tripinfo ve emission XML çıktılarını doğrular ve özetler.

ClickHouse ayakta olmadan da experiments/results/sumo/ altındaki XML dosyalarından
bekleme süresi, seyahat süresi, duruş sayısı, zaman kaybı, throughput ve CO2 özetini çıkarır.

Kullanım:
    python simulation/validate_outputs.py
    python simulation/validate_outputs.py --sumo-dir experiments/results/sumo
"""

from __future__ import annotations

import argparse
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

import yaml

ROOT_DIR = Path(__file__).resolve().parents[1]
CONFIG_PATH = ROOT_DIR / "config" / "config.yaml"
DEFAULT_SUMO_DIR = ROOT_DIR / "experiments" / "results" / "sumo"


def configure_stdio() -> None:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")


def parse_tripinfo(path: Path) -> dict[str, float | int]:
    """SUMO tripinfo XML dosyasından temel trafik göstergelerini okur."""
    tree = ET.parse(path)
    root = tree.getroot()
    trips = root.findall("tripinfo")
    if not trips:
        return {
            "throughput": 0,
            "avg_waiting_sec": 0.0,
            "avg_duration_sec": 0.0,
            "avg_time_loss_sec": 0.0,
            "avg_stops": 0.0,
        }

    n = len(trips)
    waiting = sum(float(t.attrib.get("waitingTime", 0.0)) for t in trips)
    duration = sum(float(t.attrib.get("duration", 0.0)) for t in trips)
    time_loss = sum(float(t.attrib.get("timeLoss", 0.0)) for t in trips)
    stops = sum(float(t.attrib.get("waitingCount", 0.0)) for t in trips)

    return {
        "throughput": n,
        "avg_waiting_sec": round(waiting / n, 2),
        "avg_duration_sec": round(duration / n, 2),
        "avg_time_loss_sec": round(time_loss / n, 2),
        "avg_stops": round(stops / n, 2),
    }


def parse_emission_co2_kg(path: Path) -> float:
    """SUMO emission XML dosyasından toplam CO2 emisyonunu (kg) hesaplar."""
    total_mg = 0.0
    for _event, elem in ET.iterparse(path, events=("end",)):
        if elem.tag == "vehicle":
            co2 = elem.attrib.get("CO2")
            if co2 is not None:
                total_mg += float(co2)
            elem.clear()
    return round(total_mg / 1_000_000.0, 3)


def expected_run_ids(cfg: dict) -> list[str]:
    sim = cfg["simulation"]
    exp = cfg["experiment"]
    run_ids: list[str] = []
    for scenario in sim["scenarios"]:
        for seed in sim["seeds"]:
            for mode in exp["modes"]:
                run_ids.append(exp["run_id_format"].format(scenario=scenario, mode=mode, seed=seed))
    return run_ids


def main() -> None:
    configure_stdio()
    ap = argparse.ArgumentParser(description="SUMO tripinfo ve emission XML çıktı doğrulayıcısı")
    ap.add_argument("--sumo-dir", default=str(DEFAULT_SUMO_DIR), help="SUMO XML çıktı klasörü")
    args = ap.parse_args()

    cfg = yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8"))
    sumo_dir = Path(args.sumo_dir)
    if not sumo_dir.is_absolute():
        sumo_dir = ROOT_DIR / sumo_dir

    run_ids = expected_run_ids(cfg)
    missing = 0
    print(f"{'run_id':<38} {'araç':>5} {'bekleme':>8} {'seyahat':>8} {'duruş':>6} {'CO2(kg)':>8}")
    print("-" * 80)

    for run_id in run_ids:
        trip_path = sumo_dir / f"{run_id}_tripinfo.xml"
        emis_path = sumo_dir / f"{run_id}_emission.xml"
        if not trip_path.exists() or not emis_path.exists():
            print(f"{run_id:<38} EKSİK")
            missing += 1
            continue
        metrics = parse_tripinfo(trip_path)
        co2_kg = parse_emission_co2_kg(emis_path)
        print(
            f"{run_id:<38} {metrics['throughput']:>5} "
            f"{metrics['avg_waiting_sec']:>8.2f} {metrics['avg_duration_sec']:>8.2f} "
            f"{metrics['avg_stops']:>6.2f} {co2_kg:>8.3f}"
        )

    print("-" * 80)
    print(f"Tamamlanan: {len(run_ids) - missing}/{len(run_ids)} koşu")
    if missing > 0:
        sys.exit(1)


if __name__ == "__main__":
    main()
