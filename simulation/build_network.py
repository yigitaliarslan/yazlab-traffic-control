"""OpenStreetMap (.osm) dosyasını SUMO ağına (.net.xml) dönüştürür,
sinyalize kavşakları ve birbirine bağlı en az 3 kavşaklık koridoru tespit eder.

Kullanım:
    python simulation/build_network.py
"""

from __future__ import annotations

import collections
import json
import pathlib
import subprocess
import sys
import sumolib
import yaml


ROOT_DIR = pathlib.Path(__file__).resolve().parents[1]
CONFIG_PATH = ROOT_DIR / "config" / "config.yaml"
GEN_DIR = ROOT_DIR / "simulation" / "generated"


def load_config() -> dict:
    with CONFIG_PATH.open("r", encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def run_netconvert(osm_path: pathlib.Path, net_path: pathlib.Path) -> None:
    netconvert = sumolib.checkBinary("netconvert")
    cmd = [
        netconvert,
        "--osm-files", str(osm_path),
        "--output-file", str(net_path),
        "--geometry.remove",
        "--ramps.guess",
        "--junctions.join",
        "--tls.guess-signals",
        "--tls.discard-simple",
        "--tls.join",
        "--tls.default-type", "static",
        "--keep-edges.by-vclass", "passenger",
        "--remove-edges.isolated",
        "--no-turnarounds.tls",
        "--verbose", "false",
    ]
    print(f"[build_network] Çalıştırılıyor: {' '.join(cmd)}")
    subprocess.run(cmd, check=True)
    print(f"[build_network] SUMO ağı oluşturuldu: {net_path}")


def find_tls_neighbors(net: sumolib.net.Net, tls_ids: set[str], max_hops: int = 8) -> dict[str, set[str]]:
    """Her sinyalize kavşaktan kısa yol grafında ulaşılabilen komşu sinyalize kavşakları bulur."""
    edge_to_tls: dict[str, str] = {}
    tls_outgoing_edges: dict[str, set] = collections.defaultdict(set)

    for tls in net.getTrafficLights():
        tid = tls.getID()
        for conn in tls.getConnections():
            in_edge = conn[0].getEdge()
            out_edge = conn[1].getEdge()
            edge_to_tls[in_edge.getID()] = tid
            tls_outgoing_edges[tid].add(out_edge)

    neighbors: dict[str, set[str]] = {tid: set() for tid in tls_ids}
    for src in tls_ids:
        queue = collections.deque((e, 1) for e in tls_outgoing_edges[src])
        visited_edges: set[str] = set()
        while queue:
            edge, depth = queue.popleft()
            eid = edge.getID()
            if eid in visited_edges or depth > max_hops:
                continue
            visited_edges.add(eid)
            dst_tls = edge_to_tls.get(eid)
            if dst_tls and dst_tls != src:
                neighbors[src].add(dst_tls)
                continue
            for nxt in edge.getOutgoing():
                queue.append((nxt, depth + 1))

    return neighbors


def inspect_connected_tls(net_path: pathlib.Path) -> tuple[list[dict], list[str]]:
    net = sumolib.net.readNet(str(net_path), withPrograms=True)
    tls_list = net.getTrafficLights()
    tls_ids = {t.getID() for t in tls_list}
    neighbors = find_tls_neighbors(net, tls_ids)

    info: list[dict] = []
    for tls in tls_list:
        tid = tls.getID()
        in_edges = sorted({c[0].getEdge().getID() for c in tls.getConnections()})
        out_edges = sorted({c[1].getEdge().getID() for c in tls.getConnections()})
        programs = list(tls.getPrograms().keys())
        phases = []
        if programs:
            prog = tls.getPrograms()[programs[0]]
            phases = [{"duration": p.duration, "state": p.state} for p in prog.getPhases()]

        info.append(
            {
                "tls_id": tid,
                "incoming_edges": in_edges,
                "outgoing_edges": out_edges,
                "num_incoming": len(in_edges),
                "num_outgoing": len(out_edges),
                "neighbors": sorted(neighbors.get(tid, set())),
                "num_phases": len(phases),
                "phases": phases,
            }
        )

    # En az 2 girişli ve 4 fazlı (2 yeşil + 2 sarı) bağlantılı 3'lü kavşak zinciri bul
    valid_map = {
        item["tls_id"]: item
        for item in info
        if item["num_incoming"] >= 2 and item["num_phases"] >= 4
    }
    best_chain: list[str] = []
    best_score = -1
    for a, item_a in valid_map.items():
        for b in item_a["neighbors"]:
            if b not in valid_map or b == a:
                continue
            for c in valid_map[b]["neighbors"]:
                if c not in valid_map or c in (a, b):
                    continue
                score = (
                    item_a["num_incoming"]
                    + valid_map[b]["num_incoming"]
                    + valid_map[c]["num_incoming"]
                    + (2 if a in valid_map[b]["neighbors"] else 0)
                    + (2 if b in valid_map[c]["neighbors"] else 0)
                )
                if score > best_score:
                    best_score = score
                    best_chain = [a, b, c]

    info.sort(key=lambda item: (len(item["neighbors"]), item["num_incoming"]), reverse=True)
    return info, best_chain


def main() -> None:
    cfg = load_config()
    osm_path = GEN_DIR / cfg["osm"]["output_filename"]
    net_path = GEN_DIR / cfg["simulation"]["network_filename"]

    if not osm_path.exists():
        print(
            f"[build_network] Hata: {osm_path} bulunamadı. Önce 'python simulation/fetch_osm.py' çalıştırın.",
            file=sys.stderr,
        )
        sys.exit(1)

    run_netconvert(osm_path, net_path)
    tls_info, best_chain = inspect_connected_tls(net_path)

    meta_path = GEN_DIR / "tls_inventory.json"
    meta_path.write_text(
        json.dumps({"recommended_corridor": best_chain, "traffic_lights": tls_info}, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )

    print(f"[build_network] Toplam sinyalize kavşak sayısı: {len(tls_info)}")
    for idx, item in enumerate(tls_info[:10], start=1):
        print(
            f"  {idx}. tls_id={item['tls_id']} "
            f"(giriş={item['num_incoming']}, çıkış={item['num_outgoing']}, "
            f"faz={item['num_phases']}, komşu={len(item['neighbors'])})"
        )
    print(f"[build_network] Önerilen 3 bağlantılı kavşak (K1 -> K2 -> K3): {best_chain}")
    print(f"[build_network] Envanter kaydedildi: {meta_path}")


if __name__ == "__main__":
    main()
