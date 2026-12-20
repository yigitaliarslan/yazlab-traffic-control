"""SUMO simülasyon ortamını tek komutta uçtan uca hazırlar:
1. OpenStreetMap haritasını indirir
2. SUMO .net.xml ağını oluşturur
3. K1, K2, K3 kavşakları için 3 sinyal planını üretir
4. S1, S2, S3 senaryolarını tüm seed değerleri için oluşturur

Kullanım:
    python simulation/setup_all.py
"""

from __future__ import annotations

import pathlib
import subprocess
import sys


SIM_DIR = pathlib.Path(__file__).resolve().parent


def run_step(script_name: str) -> None:
    script = SIM_DIR / script_name
    print(f"\n=== {script_name} ===")
    subprocess.run([sys.executable, str(script)], check=True)


def main() -> None:
    for step in (
        "fetch_osm.py",
        "build_network.py",
        "build_tls_plans.py",
        "generate_scenarios.py",
    ):
        run_step(step)
    print("\n[setup_all] Tüm SUMO ağı, sinyal planları ve senaryolar başarıyla hazırlandı.")


if __name__ == "__main__":
    main()
