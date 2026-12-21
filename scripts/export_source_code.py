"""Teslim için tüm proje kaynak kodlarını tek dosyada toplar ve repo bağlantı dosyasını üretir.

Üretilen dosyalar (varsayılan çıktı dizini: teslim/):
  - <grupNo>_kaynakkod.txt : Depodaki tüm kaynak kod ve yapılandırma dosyaları
  - <grupNo>.txt           : GitHub depo bağlantısı

Yalnızca git'te izlenen dosyalar alınır; böylece yerel/kişisel dosyalar (.gitignore'daki ya da hiç
eklenmemiş olanlar) teslime sızmaz. Git kullanılamazsa klasör taramasına geri dönülür.

Dosya adları isterlerdeki biçimde olmalı: --grup-no yalnızca grup numarasıdır (örn. 14 -> 14_kaynakkod.txt, 14.txt).

Kullanım:
    python scripts/export_source_code.py --grup-no 14
    python scripts/export_source_code.py --grup-no 14 --out-dir teslim
"""

from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]

INCLUDED_EXTENSIONS = {
    ".py",
    ".sql",
    ".yaml",
    ".yml",
    ".md",
    ".txt",
    ".json",
    ".example",
}
INCLUDED_NAMES = {"Dockerfile", ".gitignore"}
EXCLUDED_DIRS = {
    ".git",
    ".venv",
    "__pycache__",
    "generated",
    "outputs",
    "results",
    "teslim",
    "node_modules",
}


def configure_stdio() -> None:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")


def detect_repo_url() -> str:
    try:
        out = subprocess.check_output(
            ["git", "-C", str(ROOT_DIR), "remote", "get-url", "origin"],
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
        if out.endswith(".git"):
            out = out[:-4]
        return out
    except (subprocess.SubprocessError, OSError):
        return "https://github.com/yigitaliarslan/yazlab-traffic-control"


def tracked_files(root: Path) -> list[Path] | None:
    """git'te izlenen dosyaları döndürür; git yoksa ya da depo değilse None."""
    try:
        out = subprocess.check_output(
            ["git", "-C", str(root), "ls-files", "-z"],
            stderr=subprocess.DEVNULL,
        )
    except (subprocess.SubprocessError, OSError):
        return None
    return sorted(root / name for name in out.decode("utf-8").split("\0") if name)


def collect_source_files(root: Path) -> list[Path]:
    files: list[Path] = []
    candidates = tracked_files(root)
    if candidates is None:
        print("[export_source_code] UYARI: git kullanılamadı, klasör taranıyor (yerel dosyalar da girebilir)")
        candidates = sorted(root.rglob("*"))
    for path in candidates:
        if not path.is_file():
            continue
        rel_parts = path.relative_to(root).parts
        if any(part in EXCLUDED_DIRS for part in rel_parts):
            continue
        if path.name in INCLUDED_NAMES or path.suffix.lower() in INCLUDED_EXTENSIONS:
            # Büyük Grafana JSON veya makine üretimi dosyalar yerine tüm el yazımı proje dosyalarını dahil et
            files.append(path)
    return files


def export_bundle(grup_no: str, out_dir: Path, repo_url: str) -> tuple[Path, Path, int]:
    out_dir.mkdir(parents=True, exist_ok=True)
    code_path = out_dir / f"{grup_no}_kaynakkod.txt"
    link_path = out_dir / f"{grup_no}.txt"

    files = collect_source_files(ROOT_DIR)
    with code_path.open("w", encoding="utf-8") as out:
        out.write(f"# Kaynak Kod Paketi ({grup_no})\n")
        out.write(f"# Depo: {repo_url}\n")
        out.write(f"# Toplam dosya sayısı: {len(files)}\n\n")
        for fpath in files:
            rel = fpath.relative_to(ROOT_DIR).as_posix()
            out.write("=" * 80 + "\n")
            out.write(f"DOSYA: {rel}\n")
            out.write("=" * 80 + "\n")
            try:
                content = fpath.read_text(encoding="utf-8")
            except UnicodeDecodeError:
                content = fpath.read_text(encoding="utf-8", errors="replace")
            out.write(content)
            if not content.endswith("\n"):
                out.write("\n")
            out.write("\n")

    link_path.write_text(f"{repo_url}\n", encoding="utf-8")
    return code_path, link_path, len(files)


def main() -> None:
    configure_stdio()
    ap = argparse.ArgumentParser(description="Teslim kaynak kod ve repo link dosyalarını üretir")
    ap.add_argument("--grup-no", required=True, help="Grup numarası (örn. 14 -> 14_kaynakkod.txt)")
    ap.add_argument("--out-dir", default="teslim", help="Çıktı klasörü (varsayılan: teslim)")
    ap.add_argument("--repo-url", default=None, help="GitHub repo URL'si (boşsa git origin'den okunur)")
    args = ap.parse_args()

    out_dir = Path(args.out_dir)
    if not out_dir.is_absolute():
        out_dir = ROOT_DIR / out_dir

    repo_url = args.repo_url or detect_repo_url()
    code_path, link_path, count = export_bundle(args.grup_no, out_dir, repo_url)
    print(f"[export_source_code] {count} dosya birleştirildi -> {code_path}")
    print(f"[export_source_code] Depo bağlantısı yazıldı     -> {link_path}")


if __name__ == "__main__":
    main()
