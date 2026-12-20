"""OpenStreetMap API üzerinden gerçek yol ağını (.osm) indirir.

Önce resmi OpenStreetMap /api/0.6/map ucunu dener; gerekirse Overpass
sunucularına yedek olarak geçer.

Kullanım:
    python simulation/fetch_osm.py
"""

from __future__ import annotations

import pathlib
import sys
import requests
import yaml


ROOT_DIR = pathlib.Path(__file__).resolve().parents[1]
CONFIG_PATH = ROOT_DIR / "config" / "config.yaml"
OUTPUT_DIR = ROOT_DIR / "simulation" / "generated"

OSM_MAP_ENDPOINT = "https://api.openstreetmap.org/api/0.6/map"
OVERPASS_ENDPOINTS = [
    "https://overpass-api.de/api/interpreter",
    "https://overpass.kumi.systems/api/interpreter",
]


def load_config() -> dict:
    with CONFIG_PATH.open("r", encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def build_overpass_query(bbox: dict) -> str:
    south = bbox["south"]
    west = bbox["west"]
    north = bbox["north"]
    east = bbox["east"]
    return f"""
[out:xml][timeout:60];
(
  way["highway"~"^(motorway|trunk|primary|secondary|tertiary|unclassified|residential|motorway_link|trunk_link|primary_link|secondary_link|tertiary_link)$"]({south},{west},{north},{east});
  node["highway"="traffic_signals"]({south},{west},{north},{east});
);
(._;>;);
out body;
""".strip()


def fetch_from_osm_api(bbox: dict) -> str:
    bbox_str = f"{bbox['west']},{bbox['south']},{bbox['east']},{bbox['north']}"
    print(f"[fetch_osm] Resmi OSM API'den indiriliyor (bbox={bbox_str})...")
    resp = requests.get(
        OSM_MAP_ENDPOINT,
        params={"bbox": bbox_str},
        headers={"User-Agent": "yazlab-traffic-control/1.0"},
        timeout=90,
    )
    resp.raise_for_status()
    if "<osm" not in resp.text[:500]:
        raise ValueError("Resmi OSM API'den geçerli OSM XML alınamadı.")
    return resp.text


def fetch_osm(output_path: pathlib.Path, bbox: dict) -> pathlib.Path:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    last_error: Exception | None = None

    try:
        xml_text = fetch_from_osm_api(bbox)
        output_path.write_text(xml_text, encoding="utf-8")
        print(f"[fetch_osm] Kaydedildi: {output_path} ({output_path.stat().st_size / 1024:.1f} KB)")
        return output_path
    except Exception as exc:  # noqa: BLE001
        print(f"[fetch_osm] Uyarı (OSM API): {exc}", file=sys.stderr)
        last_error = exc

    query = build_overpass_query(bbox)
    for endpoint in OVERPASS_ENDPOINTS:
        try:
            print(f"[fetch_osm] Yedek sunucudan indiriliyor: {endpoint}")
            resp = requests.post(
                endpoint,
                data={"data": query},
                headers={"User-Agent": "yazlab-traffic-control/1.0"},
                timeout=90,
            )
            resp.raise_for_status()
            if "<osm" not in resp.text[:500]:
                raise ValueError("Geçerli OSM XML yanıtı alınamadı.")
            output_path.write_text(resp.text, encoding="utf-8")
            print(f"[fetch_osm] Kaydedildi: {output_path} ({output_path.stat().st_size / 1024:.1f} KB)")
            return output_path
        except Exception as exc:  # noqa: BLE001
            print(f"[fetch_osm] Uyarı ({endpoint}): {exc}", file=sys.stderr)
            last_error = exc

    raise RuntimeError(f"Tüm OSM kaynakları başarısız oldu: {last_error}")


def main() -> None:
    cfg = load_config()
    osm_cfg = cfg["osm"]
    out_file = OUTPUT_DIR / osm_cfg["output_filename"]
    print(f"[fetch_osm] Seçilen bölge: {osm_cfg['location_name']}")
    fetch_osm(out_file, osm_cfg["bbox"])


if __name__ == "__main__":
    main()
