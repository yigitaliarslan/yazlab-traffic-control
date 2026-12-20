"""K1, K2, K3 bağlantılı kavşakları üzerinden geçen tekrarlanabilir 3 trafik
senaryosunu (S1_normal, S2_main_surge, S3_side_congestion) tüm seed değerleri
için .rou.xml ve .sumocfg olarak üretir.

Kullanım:
    python simulation/generate_scenarios.py
"""

from __future__ import annotations

import pathlib
import random
import sys
import xml.etree.ElementTree as ET
import sumolib
import yaml


ROOT_DIR = pathlib.Path(__file__).resolve().parents[1]
CONFIG_PATH = ROOT_DIR / "config" / "config.yaml"
GEN_DIR = ROOT_DIR / "simulation" / "generated"
SCENARIO_DIR = GEN_DIR / "scenarios"
OUTPUT_DIR = ROOT_DIR / "simulation" / "outputs"


def load_config() -> dict:
    with CONFIG_PATH.open("r", encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def collect_corridor_routes(net: sumolib.net.Net, tls_map: dict[str, str]) -> dict[str, list[list[str]]]:
    """K1, K2, K3 kavşaklarından geçen geçerli ana yol ve yan yol rotalarını bulur."""
    tls_by_id = {t.getID(): t for t in net.getTrafficLights()}
    ordered_tls = [tls_map["K1"], tls_map["K2"], tls_map["K3"]]

    in_edges_by_tls: dict[str, list] = {}
    out_edges_by_tls: dict[str, list] = {}
    for tid in ordered_tls:
        tls = tls_by_id[tid]
        in_edges_by_tls[tid] = list({c[0].getEdge() for c in tls.getConnections()})
        out_edges_by_tls[tid] = list({c[1].getEdge() for c in tls.getConnections()})

    main_routes: list[list[str]] = []
    # K1 girişinden K3 çıkışına ulaşan tüm geçerli koridor rotaları
    for start_e in in_edges_by_tls[ordered_tls[0]]:
        for end_e in out_edges_by_tls[ordered_tls[2]]:
            path, _ = net.getShortestPath(start_e, end_e)
            if path and len(path) >= 3:
                main_routes.append([e.getID() for e in path])

    # K1->K2 ve K2->K3 ara koridor rotaları (yedek / ek akış)
    for src_idx, dst_idx in ((0, 1), (1, 2)):
        for start_e in in_edges_by_tls[ordered_tls[src_idx]]:
            for end_e in out_edges_by_tls[ordered_tls[dst_idx]]:
                path, _ = net.getShortestPath(start_e, end_e)
                if path and len(path) >= 2:
                    edge_ids = [e.getID() for e in path]
                    if edge_ids not in main_routes:
                        main_routes.append(edge_ids)

    # Her kavşağa yan kollardan girip çıkan yerel/katılım rotaları
    side_routes: list[list[str]] = []
    for tid in ordered_tls:
        tls = tls_by_id[tid]
        seen_pairs: set[tuple[str, str]] = set()
        for conn in tls.getConnections():
            in_e = conn[0].getEdge()
            out_e = conn[1].getEdge()
            pair = (in_e.getID(), out_e.getID())
            if pair in seen_pairs:
                continue
            seen_pairs.add(pair)
            # Mümkünse bir önceki ve bir sonraki kenarla uzat
            prev_edges = list(in_e.getIncoming().keys())
            next_edges = list(out_e.getOutgoing().keys())
            route = [in_e.getID(), out_e.getID()]
            if prev_edges:
                route.insert(0, prev_edges[0].getID())
            if next_edges:
                route.append(next_edges[0].getID())
            if route not in side_routes:
                side_routes.append(route)

    if not main_routes:
        raise RuntimeError("K1 -> K2 -> K3 arasında geçerli ana yol rotası bulunamadı.")
    if not side_routes:
        raise RuntimeError("Kavşaklar için yan yol rotası bulunamadı.")

    return {"main": main_routes, "side": side_routes}


def sample_departures(
    rng: random.Random,
    begin: int,
    end: int,
    rate_veh_per_hour: float,
) -> list[float]:
    """Üstel (Poisson) geliş süreci ile tekrarlanabilir araç çıkış zamanları üretir."""
    if rate_veh_per_hour <= 0:
        return []
    lam = rate_veh_per_hour / 3600.0
    t = float(begin)
    times: list[float] = []
    while True:
        t += rng.expovariate(lam)
        if t >= end:
            break
        times.append(round(t, 2))
    return times


def build_scenario_vehicles(
    scenario: str,
    seed: int,
    duration: int,
    routes: dict[str, list[list[str]]],
) -> list[tuple[float, str, str]]:
    """Senaryo profiline göre (depart_time, route_id, vtype) listesi oluşturur."""
    rng = random.Random(seed)
    main_ids = [f"main_{i}" for i in range(len(routes["main"]))]
    side_ids = [f"side_{i}" for i in range(len(routes["side"]))]

    # (başlangıç, bitiş, ana_yol_saatlik_araç, yan_yol_saatlik_araç)
    if scenario == "S1_normal":
        windows = [
            (0, duration, 700, 450),
        ]
    elif scenario == "S2_main_surge":
        windows = [
            (0, 300, 650, 400),
            (300, 1200, 2100, 450),   # Ana arterde ani talep artışı
            (1200, duration, 750, 400),
        ]
    elif scenario == "S3_side_congestion":
        windows = [
            (0, 250, 650, 450),
            (250, 1300, 900, 1850),   # Yan yollardan yoğun katılım ve kavşak kuyruklanması
            (1300, duration, 650, 450),
        ]
    else:
        raise ValueError(f"Bilinmeyen senaryo: {scenario}")

    vehicles: list[tuple[float, str, str]] = []
    for w_start, w_end, main_rate, side_rate in windows:
        if w_start >= duration:
            continue
        w_end = min(w_end, duration)
        for dep in sample_departures(rng, w_start, w_end, main_rate):
            vehicles.append((dep, rng.choice(main_ids), "car"))
        for dep in sample_departures(rng, w_start, w_end, side_rate):
            vehicles.append((dep, rng.choice(side_ids), "car"))

    vehicles.sort(key=lambda item: item[0])
    return vehicles


def write_route_file(
    out_rou: pathlib.Path,
    routes: dict[str, list[list[str]]],
    vehicles: list[tuple[float, str, str]],
) -> None:
    root = ET.Element("routes")
    ET.SubElement(
        root,
        "vType",
        {
            "id": "car",
            "accel": "2.6",
            "decel": "4.5",
            "sigma": "0.5",
            "length": "4.5",
            "maxSpeed": "13.89",
            "emissionClass": "HBEFA3/PC_G_EU4",
        },
    )

    for idx, edges in enumerate(routes["main"]):
        ET.SubElement(root, "route", {"id": f"main_{idx}", "edges": " ".join(edges)})
    for idx, edges in enumerate(routes["side"]):
        ET.SubElement(root, "route", {"id": f"side_{idx}", "edges": " ".join(edges)})

    for vid, (dep, rid, vtype) in enumerate(vehicles):
        ET.SubElement(
            root,
            "vehicle",
            {
                "id": f"veh_{vid}",
                "type": vtype,
                "route": rid,
                "depart": f"{dep:.2f}",
                "departLane": "best",
                "departSpeed": "max",
            },
        )

    tree = ET.ElementTree(root)
    ET.indent(tree, space="  ")
    out_rou.parent.mkdir(parents=True, exist_ok=True)
    tree.write(out_rou, encoding="utf-8", xml_declaration=True)


def write_sumocfg(
    out_cfg: pathlib.Path,
    net_rel: str,
    rou_rel: str,
    tls_rel: str,
    duration: int,
    step_length: float,
    scenario: str,
    seed: int,
) -> None:
    root = ET.Element("configuration")
    inp = ET.SubElement(root, "input")
    ET.SubElement(inp, "net-file", {"value": net_rel})
    ET.SubElement(inp, "route-files", {"value": rou_rel})
    ET.SubElement(inp, "additional-files", {"value": tls_rel})

    time_el = ET.SubElement(root, "time")
    ET.SubElement(time_el, "begin", {"value": "0"})
    ET.SubElement(time_el, "end", {"value": str(duration)})
    ET.SubElement(time_el, "step-length", {"value": str(step_length)})

    out_el = ET.SubElement(root, "output")
    ET.SubElement(out_el, "tripinfo-output", {"value": f"../../outputs/{scenario}_seed{seed}_tripinfo.xml"})
    ET.SubElement(out_el, "emission-output", {"value": f"../../outputs/{scenario}_seed{seed}_emission.xml"})

    proc = ET.SubElement(root, "processing")
    ET.SubElement(proc, "time-to-teleport", {"value": "300"})

    rep = ET.SubElement(root, "report")
    ET.SubElement(rep, "no-step-log", {"value": "true"})

    tree = ET.ElementTree(root)
    ET.indent(tree, space="  ")
    out_cfg.parent.mkdir(parents=True, exist_ok=True)
    tree.write(out_cfg, encoding="utf-8", xml_declaration=True)


def main() -> None:
    cfg = load_config()
    sim_cfg = cfg["simulation"]
    net_path = GEN_DIR / sim_cfg["network_filename"]
    tls_path = GEN_DIR / sim_cfg["tls_plans_filename"]

    if not net_path.exists() or not tls_path.exists():
        print("[generate_scenarios] Hata: Önce ağ ve TLS planları üretilmelidir.", file=sys.stderr)
        sys.exit(1)

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    net = sumolib.net.readNet(str(net_path), withPrograms=True)
    routes = collect_corridor_routes(net, sim_cfg["junction_tls_map"])
    print(
        f"[generate_scenarios] Bulunan rota sayısı -> ana yol: {len(routes['main'])}, yan yol: {len(routes['side'])}"
    )

    duration = int(sim_cfg["duration_sec"])
    step_length = float(sim_cfg["step_length_sec"])

    for scenario in sim_cfg["scenarios"]:
        for seed in sim_cfg["seeds"]:
            vehicles = build_scenario_vehicles(scenario, int(seed), duration, routes)
            rou_name = f"{scenario}_seed{seed}.rou.xml"
            cfg_name = f"{scenario}_seed{seed}.sumocfg"
            write_route_file(SCENARIO_DIR / rou_name, routes, vehicles)
            write_sumocfg(
                SCENARIO_DIR / cfg_name,
                net_rel=f"../{sim_cfg['network_filename']}",
                rou_rel=rou_name,
                tls_rel=f"../{sim_cfg['tls_plans_filename']}",
                duration=duration,
                step_length=step_length,
                scenario=scenario,
                seed=int(seed),
            )
            print(f"[generate_scenarios] Hazır: {cfg_name} ({len(vehicles)} araç)")


if __name__ == "__main__":
    main()
