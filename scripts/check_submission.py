"""Teslim öncesi otomatik proje denetim betiği.

Kontrol edilen maddeler:
  1. README.md içinde 9 haneli öğrenci numarası veya yasaklı kişisel bilgi olmaması
  2. config/config.yaml içinde 4 Kafka topic, 3 kavşak, 3 plan, 3 senaryo ve 3 seed bulunması
  3. Tüm senaryo (.rou.xml, .sumocfg), ağ (.net.xml) ve TLS plan (.add.xml) dosyalarının varlığı
  4. experiments/komutlar.yaml içindeki gerçek sistem betiklerinin mevcut olması
  5. GitHub katkı (commit) dağılımı özeti

Kullanım:
    python scripts/check_submission.py
"""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

import yaml

ROOT_DIR = Path(__file__).resolve().parents[1]
CONFIG_PATH = ROOT_DIR / "config" / "config.yaml"
README_PATH = ROOT_DIR / "README.md"
KOMUTLAR_PATH = ROOT_DIR / "experiments" / "komutlar.yaml"
GEN_DIR = ROOT_DIR / "simulation" / "generated"
SCENARIO_DIR = GEN_DIR / "scenarios"


def configure_stdio() -> None:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")


def check_readme() -> list[str]:
    issues: list[str] = []
    if not README_PATH.exists():
        return ["README.md bulunamadı."]
    text = README_PATH.read_text(encoding="utf-8")
    if re.search(r"\b\d{9}\b", text):
        issues.append("README.md içinde 9 haneli sayı (öğrenci numarası olabilir) tespit edildi!")
    if "Servisler tamamlandıkça" in text:
        issues.append("README.md hâlâ taslak notu içeriyor.")
    return issues


def check_config_and_scenarios() -> list[str]:
    issues: list[str] = []
    cfg = yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8"))

    topics = set(cfg["kafka"]["topics"].values())
    expected_topics = {"traffic_raw", "traffic_metrics", "control_decisions", "control_applied"}
    missing_topics = expected_topics - topics
    if missing_topics:
        issues.append(f"config.yaml eksik Kafka topic: {sorted(missing_topics)}")

    sim = cfg["simulation"]
    if len(sim["junctions"]) < 3:
        issues.append("En az 3 bağlantılı kavşak tanımlı olmalıdır.")
    if len(sim["scenarios"]) < 3:
        issues.append("En az 3 senaryo tanımlı olmalıdır.")
    if len(sim["seeds"]) < 3:
        issues.append("En az 3 seed tanımlı olmalıdır.")

    net_file = GEN_DIR / sim["network_filename"]
    tls_file = GEN_DIR / sim["tls_plans_filename"]
    if not net_file.exists():
        issues.append(f"Ağ dosyası yok: {net_file}")
    if not tls_file.exists():
        issues.append(f"TLS plan dosyası yok: {tls_file}")

    for sc in sim["scenarios"]:
        for seed in sim["seeds"]:
            for ext in ("rou.xml", "sumocfg"):
                fpath = SCENARIO_DIR / f"{sc}_seed{seed}.{ext}"
                if not fpath.exists():
                    issues.append(f"Eksik senaryo dosyası: {fpath.relative_to(ROOT_DIR)}")
    return issues


def check_komutlar() -> list[str]:
    issues: list[str] = []
    if not KOMUTLAR_PATH.exists():
        return ["experiments/komutlar.yaml bulunamadı."]
    data = yaml.safe_load(KOMUTLAR_PATH.read_text(encoding="utf-8"))
    gercek = data.get("gercek") or {}
    for group in ("simulation", "decision"):
        for _mode, cmd in (gercek.get(group) or {}).items():
            if len(cmd) >= 2:
                script = ROOT_DIR / cmd[1]
                if not script.exists():
                    issues.append(f"komutlar.yaml içindeki betik yok: {cmd[1]}")
    return issues


def print_git_balance() -> None:
    try:
        out = subprocess.check_output(
            ["git", "-C", str(ROOT_DIR), "shortlog", "-sn", "HEAD"],
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
        print("\n--- Git Commit Dağılımı (HEAD) ---")
        print(out)
    except (subprocess.SubprocessError, OSError):
        pass


def main() -> None:
    configure_stdio()
    all_issues: list[str] = []
    all_issues.extend(check_readme())
    all_issues.extend(check_config_and_scenarios())
    all_issues.extend(check_komutlar())

    print_git_balance()

    if all_issues:
        print("\n[FAIL] Tespit edilen eksikler:")
        for item in all_issues:
            print(f"  - {item}")
        sys.exit(1)

    print("\n[OK] Tüm teslim ön kontrolleri geçti.")


if __name__ == "__main__":
    main()
