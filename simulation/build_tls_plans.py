"""Seçilen 3 bağlantılı sinyalize kavşak (K1, K2, K3) için 3 farklı sinyal planı
(normal, ana_yol_uzun, yan_yol_uzun) içeren SUMO ek dosyasını (.add.xml) üretir.

Her kavşağın faz durum dizgeleri (state) doğrudan .net.xml'den okunduğu için
farklı bir OSM haritası seçildiğinde de kod değişikliği olmadan çalışır.

Kullanım:
    python simulation/build_tls_plans.py
"""

from __future__ import annotations

import pathlib
import sys
import xml.etree.ElementTree as ET
import sumolib
import yaml


ROOT_DIR = pathlib.Path(__file__).resolve().parents[1]
CONFIG_PATH = ROOT_DIR / "config" / "config.yaml"
GEN_DIR = ROOT_DIR / "simulation" / "generated"


def load_config() -> dict:
    with CONFIG_PATH.open("r", encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def classify_phase(state: str) -> str:
    if "y" in state or "Y" in state:
        return "yellow"
    if "G" in state or "g" in state:
        return "green"
    return "other"


def build_plan_phases(
    base_phases: list,
    main_green: int,
    side_green: int,
    yellow: int,
    main_phase_idx: int = 0,
) -> list[tuple[int, str]]:
    """Mevcut faz dizgelerini koruyarak ana/yan yol yeşil sürelerini doğru faza uygular."""
    result: list[tuple[int, str]] = []
    for idx, phase in enumerate(base_phases):
        kind = classify_phase(phase.state)
        if kind == "yellow":
            dur = yellow
        elif kind == "green":
            dur = main_green if idx == main_phase_idx else side_green
        else:
            dur = int(phase.duration)
        result.append((dur, phase.state))
    return result


def generate_tls_additional(net_path: pathlib.Path, out_path: pathlib.Path, cfg: dict) -> None:
    net = sumolib.net.readNet(str(net_path), withPrograms=True)
    sim_cfg = cfg["simulation"]
    tls_map: dict[str, str] = sim_cfg["junction_tls_map"]
    main_phase_map: dict[str, int] = sim_cfg.get("junction_main_phase") or {}
    durations = sim_cfg["plan_durations_sec"]
    yellow = int(durations["yellow"])

    tls_by_id = {t.getID(): t for t in net.getTrafficLights()}
    root = ET.Element("additional")

    for logical_id, tls_id in tls_map.items():
        if tls_id not in tls_by_id:
            raise KeyError(f"{logical_id} için tanımlanan tls_id='{tls_id}' ağda bulunamadı.")
        tls = tls_by_id[tls_id]
        programs = tls.getPrograms()
        if not programs:
            raise ValueError(f"tls_id='{tls_id}' için varsayılan program bulunamadı.")
        base_prog = next(iter(programs.values()))
        base_phases = base_prog.getPhases()
        main_phase_idx = int(main_phase_map.get(logical_id, 0))

        for plan_key in ("normal", "ana_yol_uzun", "yan_yol_uzun"):
            plan_cfg = durations[plan_key]
            tl_elem = ET.SubElement(
                root,
                "tlLogic",
                {
                    "id": tls_id,
                    "type": "static",
                    "programID": plan_key,
                    "offset": "0",
                },
            )
            phases = build_plan_phases(
                base_phases,
                main_green=int(plan_cfg["main_green"]),
                side_green=int(plan_cfg["side_green"]),
                yellow=yellow,
                main_phase_idx=main_phase_idx,
            )
            for dur, state in phases:
                ET.SubElement(tl_elem, "phase", {"duration": str(dur), "state": state})

        print(
            f"[build_tls_plans] {logical_id} (tls_id={tls_id}, main_phase={main_phase_idx}): "
            "3 plan oluşturuldu (normal, ana_yol_uzun, yan_yol_uzun)"
        )

    tree = ET.ElementTree(root)
    ET.indent(tree, space="  ")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tree.write(out_path, encoding="utf-8", xml_declaration=True)
    print(f"[build_tls_plans] Kaydedildi: {out_path}")


def main() -> None:
    cfg = load_config()
    net_path = GEN_DIR / cfg["simulation"]["network_filename"]
    out_path = GEN_DIR / cfg["simulation"]["tls_plans_filename"]

    if not net_path.exists():
        print(f"[build_tls_plans] Hata: {net_path} bulunamadı.", file=sys.stderr)
        sys.exit(1)

    generate_tls_additional(net_path, out_path, cfg)


if __name__ == "__main__":
    main()
