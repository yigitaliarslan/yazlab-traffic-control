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


def _extend_route_safely(
    net: sumolib.net.Net,
    edge_ids: list[str],
    forbidden_edges: set[str],
) -> list[str]:
    """Rotayı başından ve sonundan yasaklı (karşı faz) kenarlara girmeden 1 kenar uzatır."""
    route = list(edge_ids)
    first_edge = net.getEdge(route[0])
    for prev_e in first_edge.getIncoming().keys():
        pid = prev_e.getID()
        if pid not in forbidden_edges and pid not in route:
            route.insert(0, pid)
            break

    last_edge = net.getEdge(route[-1])
    for next_e in last_edge.getOutgoing().keys():
        nid = next_e.getID()
        if nid not in forbidden_edges and nid not in route:
            route.append(nid)
            break
    return route


def collect_corridor_routes(
    net: sumolib.net.Net,
    tls_map: dict[str, str],
    approaches: dict[str, dict[str, list[str]]] | None = None,
) -> dict[str, list[list[str]]]:
    """K1, K2, K3 kavşaklarının ana yol ve yan yol fazlarına birebir hizalı rotaları bulur.

    config.yaml -> simulation.junction_approaches tanımlıysa:
      - main rotalar yalnızca ana koridor giriş kenarlarından geçer (yan faz kenarlarına girmez)
      - side rotalar yalnızca yan yol giriş kenarlarından geçer (ana faz kenarlarına girmez)
    """
    tls_by_id = {t.getID(): t for t in net.getTrafficLights()}
    ordered_jids = ["K1", "K2", "K3"]

    if approaches:
        all_main_in = {eid for j in ordered_jids for eid in approaches[j]["main"]}
        all_side_in = {eid for j in ordered_jids for eid in approaches[j]["side"]}

        main_routes: list[list[str]] = []
        side_routes: list[list[str]] = []

        # 1) K1 ana giriş -> K2 ana giriş -> K2 çıkış (K3 yan girişine girmeyen çıkışlar)
        #    ve K1 ana giriş -> K3 ana giriş -> K3 çıkış koridor rotaları
        k1_main_edges = [net.getEdge(eid) for eid in approaches["K1"]["main"]]
        for target_j in ("K2", "K3"):
            target_tls = tls_by_id[tls_map[target_j]]
            target_main_in = set(approaches[target_j]["main"])
            target_outs = list({c[1].getEdge() for c in target_tls.getConnections() if c[0].getEdge().getID() in target_main_in})
            for start_e in k1_main_edges:
                for end_e in target_outs:
                    path, _ = net.getShortestPath(start_e, end_e)
                    if not path or len(path) < 3:
                        continue
                    ids = [e.getID() for e in path]
                    if any(eid in all_side_in for eid in ids):
                        continue
                    if not any(eid in target_main_in for eid in ids):
                        continue
                    ext = _extend_route_safely(net, ids, all_side_in)
                    if ext not in main_routes:
                        main_routes.append(ext)

        # 2) Her kavşağın ana girişinden doğrudan geçen ek ana yol rotaları (özellikle K3 ana arter)
        for jid in ordered_jids:
            tls = tls_by_id[tls_map[jid]]
            j_main_in = set(approaches[jid]["main"])
            seen_pairs: set[tuple[str, str]] = set()
            for conn in tls.getConnections():
                in_id = conn[0].getEdge().getID()
                out_id = conn[1].getEdge().getID()
                if in_id not in j_main_in or out_id in all_side_in:
                    continue
                if (in_id, out_id) in seen_pairs:
                    continue
                seen_pairs.add((in_id, out_id))
                ext = _extend_route_safely(net, [in_id, out_id], all_side_in)
                if not any(eid in all_side_in for eid in ext) and ext not in main_routes:
                    main_routes.append(ext)

        # 3) Yan yol rotaları: yalnızca yan giriş kenarlarından başlayıp ana faz girişlerine girmeyen rotalar
        for jid in ordered_jids:
            tls = tls_by_id[tls_map[jid]]
            j_side_in = set(approaches[jid]["side"])
            seen_pairs = set()
            for conn in tls.getConnections():
                in_id = conn[0].getEdge().getID()
                out_id = conn[1].getEdge().getID()
                if in_id not in j_side_in or out_id in all_main_in:
                    continue
                # K1 yan girişinden çıkan 38132451#6 doğrudan K2 ana girişine (38132451#7) gider; onu hariç tut
                out_next = {e.getID() for e in conn[1].getEdge().getOutgoing().keys()}
                if out_next & all_main_in:
                    continue
                if (in_id, out_id) in seen_pairs:
                    continue
                seen_pairs.add((in_id, out_id))
                ext = _extend_route_safely(net, [in_id, out_id], all_main_in)
                if not any(eid in all_main_in for eid in ext) and ext not in side_routes:
                    side_routes.append(ext)

        if not main_routes:
            raise RuntimeError("Ana yol yaklaşımları için geçerli rota bulunamadı.")
        if not side_routes:
            raise RuntimeError("Yan yol yaklaşımları için geçerli rota bulunamadı.")
        return {"main": main_routes, "side": side_routes}

    # Yedek davranış (junction_approaches tanımlı değilse)
    ordered_tls = [tls_map[j] for j in ordered_jids]
    in_edges_by_tls = {tid: list({c[0].getEdge() for c in tls_by_id[tid].getConnections()}) for tid in ordered_tls}
    out_edges_by_tls = {tid: list({c[1].getEdge() for c in tls_by_id[tid].getConnections()}) for tid in ordered_tls}
    main_routes = []
    for start_e in in_edges_by_tls[ordered_tls[0]]:
        for end_e in out_edges_by_tls[ordered_tls[2]]:
            path, _ = net.getShortestPath(start_e, end_e)
            if path and len(path) >= 3:
                main_routes.append([e.getID() for e in path])
    side_routes = []
    for tid in ordered_tls:
        for conn in tls_by_id[tid].getConnections():
            route = [conn[0].getEdge().getID(), conn[1].getEdge().getID()]
            if route not in side_routes:
                side_routes.append(route)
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
    routes = collect_corridor_routes(net, sim_cfg["junction_tls_map"], sim_cfg.get("junction_approaches"))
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
