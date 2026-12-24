"""Deney sonuç analizi: sabit zamanlı (fixed) ve eşik tabanlı adaptif (adaptive) kontrolün karşılaştırılması.

Veri kaynakları:
  * ClickHouse experiment_runs   -> başarıyla biten koşular ve SUMO çıktı dosyalarının yolları
  * SUMO tripinfo (koşu başına)   -> bekleme süresi, seyahat süresi, duruş sayısı, zaman kaybı, throughput,
                                     CO2 (tripinfo'da <emissions> varsa)
  * SUMO emission-output          -> CO2 (tripinfo'da emisyon yoksa buradan toplanır)
  * ClickHouse traffic_raw        -> ortalama kuyruk uzunluğu, ortalama hız
  * ClickHouse control_applied    -> uçtan uca gecikme (ms)
  * ClickHouse control_decisions  -> plan değişikliği sayısı
  * ClickHouse spark_progress     -> koşu süresince işlenen kayıt/saniye

Çıktılar (experiments/results/analiz/, git'e girmez):
  kosu_sonuclari.csv   her koşunun ölçümleri
  ozet.csv             senaryo × yöntem ortalaması ve standart sapması (seed'ler üzerinden)
  iyilesme.csv         her senaryoda adaptive'in fixed'e göre yüzde değişimi
  sonuc_ozeti.md       rapora konabilecek tablolar
  grafikler/*.png      karşılaştırma grafikleri

Kullanım (depo kökünden, ClickHouse ayaktayken):
  python experiments/analyze.py
"""

from __future__ import annotations

import argparse
import base64
import io
import math
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path

import matplotlib

matplotlib.use("Agg")  # ekran gerekmeden PNG üret
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402
import yaml  # noqa: E402

KOK = Path(__file__).resolve().parents[1]
CONFIG_YOLU = KOK / "config" / "config.yaml"
CIKTI_DIZINI = KOK / "experiments" / "results" / "analiz"

CH_URL = os.environ.get("CLICKHOUSE_URL", "http://localhost:8123")
CH_KULLANICI = os.environ.get("CLICKHOUSE_USER", "yazlab")
CH_SIFRE = os.environ.get("CLICKHOUSE_PASSWORD", "yazlab")
CH_DB = os.environ.get("CLICKHOUSE_DB", "traffic")

MOD_ADI = {"fixed": "Sabit zamanlı", "adaptive": "Eşik tabanlı adaptif"}
MOD_RENGI = {"fixed": "#8c8c8c", "adaptive": "#2a7ab9"}

# ölçüt sütunu -> (Türkçe ad, birim, daha düşük mü iyi?)
OLCUTLER = {
    "ort_bekleme_sn":      ("Ortalama bekleme süresi", "sn", True),
    "ort_seyahat_sn":      ("Ortalama seyahat süresi", "sn", True),
    "ort_durus":           ("Ortalama duruş sayısı", "duruş/araç", True),
    "ort_zaman_kaybi_sn":  ("Ortalama zaman kaybı", "sn", True),
    "toplam_co2_kg":       ("Toplam CO2 emisyonu", "kg", True),
    "co2_arac_basina_g":   ("Araç başına CO2", "g/araç", True),
    "throughput":          ("Throughput (tamamlanan araç)", "araç", False),
    "ort_kuyruk":          ("Ortalama kuyruk uzunluğu", "araç", True),
    "ort_hiz":             ("Ortalama hız", "m/s", False),
    "plan_degisikligi":    ("Plan değişikliği sayısı", "adet", None),
    "ort_e2e_gecikme_ms":  ("Ort. uçtan uca gecikme", "ms", True),
    "p95_e2e_gecikme_ms":  ("p95 uçtan uca gecikme", "ms", True),
    "spark_kayit_sn":      ("Spark işlenen kayıt/sn", "kayıt/sn", None),
}
# Ana karşılaştırma grafiğindeki ölçütler
GRAFIK_OLCUTLERI = ["ort_bekleme_sn", "ort_seyahat_sn", "ort_durus", "toplam_co2_kg",
                    "throughput", "ort_kuyruk", "ort_hiz", "ort_zaman_kaybi_sn"]


# ----------------------------------------------------------------------------- ClickHouse
def clickhouse_df(sorgu: str) -> pd.DataFrame:
    """Sorguyu ClickHouse'ta çalıştırıp sonucu DataFrame olarak döndürür."""
    url = f"{CH_URL}/?database={CH_DB}&query={urllib.parse.quote(sorgu + ' FORMAT CSVWithNames')}"
    istek = urllib.request.Request(url)
    kimlik = base64.b64encode(f"{CH_KULLANICI}:{CH_SIFRE}".encode()).decode()
    istek.add_header("Authorization", f"Basic {kimlik}")
    try:
        with urllib.request.urlopen(istek, timeout=60) as yanit:
            metin = yanit.read().decode("utf-8")
    except urllib.error.HTTPError as hata:
        raise SystemExit(f"HATA: ClickHouse sorgusu başarısız: {hata.read().decode('utf-8', 'replace')[:300]}")
    except (urllib.error.URLError, OSError) as hata:
        raise SystemExit(f"HATA: ClickHouse'a ulaşılamadı ({CH_URL}): {hata}. Altyapı ayakta mı?")
    return pd.read_csv(io.StringIO(metin)) if metin.strip() else pd.DataFrame()


def kosulari_getir(run_filtresi: str | None) -> pd.DataFrame:
    kosul = "status = 'ok'"
    if run_filtresi:
        kosul += f" AND run_id LIKE '{run_filtresi.replace(chr(39), '')}'"
    return clickhouse_df(
        "SELECT run_id, scenario, mode, seed, started_ms, finished_ms, tripinfo_path, emission_path "
        f"FROM experiment_runs FINAL WHERE {kosul} ORDER BY scenario, seed, mode")


def clickhouse_olcutleri(kosular: pd.DataFrame) -> pd.DataFrame:
    """Kuyruk, hız, gecikme, plan değişikliği ve Spark hızını koşu bazında toplar."""
    idler = ", ".join(f"'{r}'" for r in kosular["run_id"])
    ham = clickhouse_df(
        "SELECT run_id, avg(queue_length) AS ort_kuyruk, avg(avg_speed) AS ort_hiz "
        f"FROM traffic_raw WHERE run_id IN ({idler}) GROUP BY run_id")
    gecikme = clickhouse_df(
        "SELECT run_id, avg(e2e_latency_ms) AS ort_e2e_gecikme_ms, "
        "quantile(0.95)(e2e_latency_ms) AS p95_e2e_gecikme_ms "
        f"FROM control_applied WHERE run_id IN ({idler}) GROUP BY run_id")
    karar = clickhouse_df(
        "SELECT run_id, count() AS plan_degisikligi "
        f"FROM control_decisions WHERE run_id IN ({idler}) GROUP BY run_id")

    # Spark hızı: koşunun başladığı ve bittiği an arasındaki mikro-partiler
    spark_satirlari = []
    for _, k in kosular.iterrows():
        df = clickhouse_df(
            "SELECT avg(input_rows_per_sec) AS spark_kayit_sn FROM spark_progress FINAL "
            f"WHERE num_input_rows > 0 AND toUnixTimestamp64Milli(batch_ts) "
            f"BETWEEN {int(k.started_ms)} AND {int(k.finished_ms)}")
        deger = df["spark_kayit_sn"].iloc[0] if not df.empty else float("nan")
        spark_satirlari.append({"run_id": k.run_id, "spark_kayit_sn": deger})
    spark = pd.DataFrame(spark_satirlari)

    sonuc = kosular[["run_id"]].copy()
    for parca in (ham, gecikme, karar, spark):
        if not parca.empty:
            sonuc = sonuc.merge(parca, on="run_id", how="left")
    if "plan_degisikligi" in sonuc:
        sonuc["plan_degisikligi"] = sonuc["plan_degisikligi"].fillna(0)
    return sonuc


# ----------------------------------------------------------------------------- SUMO çıktıları
def tripinfo_oku(yol: Path) -> dict:
    """tripinfo.xml'i akış halinde okur (büyük dosyalarda bellek şişmesin)."""
    n = 0
    toplam = {"bekleme": 0.0, "seyahat": 0.0, "durus": 0.0, "kayip": 0.0, "co2_mg": 0.0}
    co2_var = False
    for _, eleman in ET.iterparse(yol, events=("end",)):
        if eleman.tag != "tripinfo":
            continue
        n += 1
        toplam["bekleme"] += float(eleman.get("waitingTime", 0))
        toplam["seyahat"] += float(eleman.get("duration", 0))
        toplam["durus"] += float(eleman.get("waitingCount", 0))
        toplam["kayip"] += float(eleman.get("timeLoss", 0))
        emisyon = eleman.find("emissions")
        if emisyon is not None and emisyon.get("CO2_abs") is not None:
            toplam["co2_mg"] += float(emisyon.get("CO2_abs"))
            co2_var = True
        eleman.clear()
    if n == 0:
        return {"throughput": 0}
    return {
        "throughput": n,
        "ort_bekleme_sn": toplam["bekleme"] / n,
        "ort_seyahat_sn": toplam["seyahat"] / n,
        "ort_durus": toplam["durus"] / n,
        "ort_zaman_kaybi_sn": toplam["kayip"] / n,
        "toplam_co2_kg": toplam["co2_mg"] / 1e6 if co2_var else float("nan"),
    }


def emission_co2_kg(yol: Path, adim_uzunlugu: float) -> float:
    """emission-output'taki adım başına CO2 (mg/s) değerlerini toplayıp kg'a çevirir."""
    toplam_mg = 0.0
    for _, eleman in ET.iterparse(yol, events=("end",)):
        if eleman.tag == "vehicle":
            toplam_mg += float(eleman.get("CO2", 0)) * adim_uzunlugu
        elif eleman.tag == "timestep":
            eleman.clear()
    return toplam_mg / 1e6


def sumo_olcutleri(kosular: pd.DataFrame, adim_uzunlugu: float) -> pd.DataFrame:
    satirlar = []
    for _, k in kosular.iterrows():
        satir = {"run_id": k.run_id}
        tripinfo = Path(str(k.tripinfo_path))
        if tripinfo.is_file():
            satir.update(tripinfo_oku(tripinfo))
        else:
            print(f"  UYARI: {k.run_id} için tripinfo yok ({tripinfo}); SUMO ölçütleri boş kalacak")
        emission = Path(str(k.emission_path))
        if math.isnan(satir.get("toplam_co2_kg", float("nan"))) and emission.is_file():
            satir["toplam_co2_kg"] = emission_co2_kg(emission, adim_uzunlugu)
        if satir.get("throughput"):
            satir["co2_arac_basina_g"] = satir.get("toplam_co2_kg", float("nan")) * 1000 / satir["throughput"]
        satirlar.append(satir)
    return pd.DataFrame(satirlar)


# ----------------------------------------------------------------------------- özet ve karşılaştırma
def ozet_tablosu(df: pd.DataFrame) -> pd.DataFrame:
    sutunlar = [s for s in OLCUTLER if s in df]
    ozet = df.groupby(["scenario", "mode"])[sutunlar].agg(["mean", "std", "count"])
    return ozet


def iyilesme_tablosu(df: pd.DataFrame, senaryolar: list[str]) -> pd.DataFrame:
    """Her senaryoda adaptive ortalamasının fixed ortalamasına göre yüzde değişimi."""
    ortalama = df.groupby(["scenario", "mode"]).mean(numeric_only=True)
    satirlar = []
    for senaryo in senaryolar:
        if (senaryo, "fixed") not in ortalama.index or (senaryo, "adaptive") not in ortalama.index:
            continue
        sabit, adaptif = ortalama.loc[(senaryo, "fixed")], ortalama.loc[(senaryo, "adaptive")]
        for sutun, (ad, birim, dusuk_iyi) in OLCUTLER.items():
            if dusuk_iyi is None or sutun not in ortalama or pd.isna(sabit[sutun]) or pd.isna(adaptif[sutun]):
                continue
            degisim = (adaptif[sutun] - sabit[sutun]) / sabit[sutun] * 100 if sabit[sutun] else float("nan")
            iyi_mi = (degisim < 0) if dusuk_iyi else (degisim > 0)
            satirlar.append({"senaryo": senaryo, "olcut": ad, "birim": birim,
                             "sabit_zamanli": sabit[sutun], "adaptif": adaptif[sutun],
                             "degisim_yuzde": degisim, "adaptif_daha_iyi": bool(iyi_mi)})
    return pd.DataFrame(satirlar)


# ----------------------------------------------------------------------------- grafikler
def cubuk_ciz(eksen, df: pd.DataFrame, sutun: str, senaryolar: list[str]) -> None:
    ad, birim, dusuk_iyi = OLCUTLER[sutun]
    genislik = 0.38
    for i, mod in enumerate(["fixed", "adaptive"]):
        alt = df[df["mode"] == mod].groupby("scenario")[sutun]
        ort = alt.mean().reindex(senaryolar)
        sapma = alt.std().reindex(senaryolar).fillna(0)
        konum = [x + (i - 0.5) * genislik for x in range(len(senaryolar))]
        cubuklar = eksen.bar(konum, ort.values, genislik, yerr=sapma.values, capsize=4,
                             label=MOD_ADI[mod], color=MOD_RENGI[mod])
        eksen.bar_label(cubuklar, fmt="%.1f", fontsize=7, padding=2)
    eksen.set_xticks(range(len(senaryolar)), [s.replace("_", "\n", 1) for s in senaryolar], fontsize=8)
    yon = " (düşük iyi)" if dusuk_iyi else " (yüksek iyi)" if dusuk_iyi is False else ""
    eksen.set_title(f"{ad}{yon}", fontsize=10)
    eksen.set_ylabel(birim, fontsize=8)
    eksen.grid(axis="y", alpha=0.3)
    eksen.margins(y=0.15)


def grafikleri_ciz(df: pd.DataFrame, senaryolar: list[str], dizin: Path, seed_sayisi: int) -> list[Path]:
    dizin.mkdir(parents=True, exist_ok=True)
    uretilen = []
    mevcut = [s for s in GRAFIK_OLCUTLERI if s in df and df[s].notna().any()]

    # 1) Tüm ölçütler tek sayfada
    if mevcut:
        sutun_sayisi = 2
        satir_sayisi = math.ceil(len(mevcut) / sutun_sayisi)
        sekil, eksenler = plt.subplots(satir_sayisi, sutun_sayisi, figsize=(12, 3.6 * satir_sayisi))
        eksenler = eksenler.flatten() if hasattr(eksenler, "flatten") else [eksenler]
        for eksen, sutun in zip(eksenler, mevcut):
            cubuk_ciz(eksen, df, sutun, senaryolar)
        for eksen in eksenler[len(mevcut):]:
            eksen.axis("off")
        eksenler[0].legend(fontsize=8, loc="upper left")
        sekil.suptitle(f"Sabit zamanlı vs eşik tabanlı adaptif kontrol (seed başına ortalama, n={seed_sayisi}, "
                       "hata çubuğu = std)", fontsize=12)
        sekil.tight_layout(rect=(0, 0, 1, 0.97))
        yol = dizin / "karsilastirma_tumu.png"
        sekil.savefig(yol, dpi=130)
        plt.close(sekil)
        uretilen.append(yol)

    # 2) Her ölçüt ayrı (rapora tek tek konabilsin)
    for sutun in mevcut:
        sekil, eksen = plt.subplots(figsize=(6.5, 4))
        cubuk_ciz(eksen, df, sutun, senaryolar)
        eksen.legend(fontsize=8)
        sekil.tight_layout()
        yol = dizin / f"{sutun}.png"
        sekil.savefig(yol, dpi=130)
        plt.close(sekil)
        uretilen.append(yol)
    return uretilen


def gecikme_grafigi(kosular: pd.DataFrame, senaryolar: list[str], dizin: Path) -> Path | None:
    adaptif = kosular[kosular["mode"] == "adaptive"]
    if adaptif.empty:
        return None
    idler = ", ".join(f"'{r}'" for r in adaptif["run_id"])
    df = clickhouse_df(f"SELECT scenario, e2e_latency_ms FROM control_applied WHERE run_id IN ({idler})")
    if df.empty:
        return None
    veriler = [df.loc[df["scenario"] == s, "e2e_latency_ms"].values for s in senaryolar]
    etiketler = [f"{s}\n(n={len(v)})" for s, v in zip(senaryolar, veriler)]
    sekil, eksen = plt.subplots(figsize=(7, 4))
    eksen.boxplot([v if len(v) else [float("nan")] for v in veriler], tick_labels=etiketler, showfliers=True)
    eksen.set_title("Uçtan uca gecikme (veri üretimi → planın SUMO'ya uygulanması)", fontsize=10)
    eksen.set_ylabel("ms", fontsize=8)
    eksen.tick_params(axis="x", labelsize=8)
    eksen.grid(axis="y", alpha=0.3)
    sekil.tight_layout()
    yol = dizin / "uctan_uca_gecikme.png"
    sekil.savefig(yol, dpi=130)
    plt.close(sekil)
    return yol


# ----------------------------------------------------------------------------- rapor
def md_tablo(df: pd.DataFrame) -> str:
    """pandas'ın tabulate bağımlılığı olmadan basit Markdown tablosu üretir."""
    basliklar = list(df.columns)
    satirlar = ["| " + " | ".join(basliklar) + " |", "|" + "---|" * len(basliklar)]
    for _, satir in df.iterrows():
        hucreler = []
        for deger in satir:
            if isinstance(deger, float):
                hucreler.append("-" if pd.isna(deger) else f"{deger:.2f}")
            else:
                hucreler.append(str(deger))
        satirlar.append("| " + " | ".join(hucreler) + " |")
    return "\n".join(satirlar)


def sonuc_etiketi(satir: pd.Series) -> str:
    degisim = satir["degisim_yuzde"]
    if pd.isna(degisim):
        return "-"
    if abs(degisim) < 0.05:
        return "eşit"
    return "adaptif daha iyi" if satir["adaptif_daha_iyi"] else "sabit daha iyi"


def rapor_yaz(df: pd.DataFrame, iyilesme: pd.DataFrame, senaryolar: list[str], yol: Path,
              grafikler: list[Path]) -> None:
    parcalar = ["# Deney sonuçları: sabit zamanlı vs eşik tabanlı adaptif kontrol", ""]
    parcalar.append(f"Koşu sayısı: {len(df)} (senaryo × yöntem × seed). Değerler seed'ler üzerinden ortalamadır.")
    parcalar.append("")
    for senaryo in senaryolar:
        alt = iyilesme[iyilesme["senaryo"] == senaryo]
        if alt.empty:
            continue
        tablo = alt.assign(**{
            "Değişim (%)": alt["degisim_yuzde"].map(
                lambda v: "-" if pd.isna(v) else ("0.0" if abs(v) < 0.05 else f"{v:+.1f}")
            ),
            "Sonuç": alt.apply(sonuc_etiketi, axis=1),
        })[["olcut", "birim", "sabit_zamanli", "adaptif", "Değişim (%)", "Sonuç"]]
        tablo.columns = ["Ölçüt", "Birim", "Sabit zamanlı", "Adaptif", "Değişim (%)", "Sonuç"]
        parcalar += [f"## {senaryo}", "", md_tablo(tablo), ""]

    bilgi = [s for s in ("plan_degisikligi", "spark_kayit_sn") if s in df]
    if bilgi:
        sistem = df.groupby(["scenario", "mode"])[bilgi].mean().reset_index()
        sistem.columns = ["Senaryo", "Yöntem"] + [OLCUTLER[s][0] for s in bilgi]
        parcalar += ["## Sistem ölçümleri", "", md_tablo(sistem), ""]

    parcalar += ["## Grafikler", ""] + [f"![{g.stem}](grafikler/{g.name})" for g in grafikler] + [""]
    yol.write_text("\n".join(parcalar), encoding="utf-8")


# ----------------------------------------------------------------------------- ana akış
def main() -> None:
    # Windows konsolu (cp1252) Türkçe karakterlerde çökmesin
    for akis in (sys.stdout, sys.stderr):
        if hasattr(akis, "reconfigure"):
            akis.reconfigure(encoding="utf-8", errors="replace")
    ap = argparse.ArgumentParser(description="Deney sonuçlarını analiz edip karşılaştırma grafikleri üretir")
    ap.add_argument("--run-filtresi", help="yalnızca bu desene uyan koşular (SQL LIKE, örn. 'S2%%')")
    ap.add_argument("--cikti", default=str(CIKTI_DIZINI), help="çıktı klasörü")
    args = ap.parse_args()

    with open(CONFIG_YOLU, encoding="utf-8") as dosya:
        cfg = yaml.safe_load(dosya)
    adim_uzunlugu = float(cfg["simulation"]["step_length_sec"])

    kosular = kosulari_getir(args.run_filtresi)
    if kosular.empty:
        sys.exit("Analiz edilecek başarılı koşu yok. Önce: python experiments/run_experiments.py")
    print(f"{len(kosular)} başarılı koşu bulundu.")
    senaryolar = [s for s in cfg["simulation"]["scenarios"] if s in set(kosular["scenario"])]

    print("SUMO çıktıları okunuyor...")
    sumo = sumo_olcutleri(kosular, adim_uzunlugu)
    print("ClickHouse ölçümleri alınıyor...")
    ch = clickhouse_olcutleri(kosular)
    df = kosular.merge(sumo, on="run_id", how="left").merge(ch, on="run_id", how="left")

    cikti = Path(args.cikti)
    grafik_dizini = cikti / "grafikler"
    cikti.mkdir(parents=True, exist_ok=True)
    df.drop(columns=["started_ms", "finished_ms"]).to_csv(cikti / "kosu_sonuclari.csv", index=False,
                                                          encoding="utf-8-sig")
    ozet_tablosu(df).to_csv(cikti / "ozet.csv", encoding="utf-8-sig")
    iyilesme = iyilesme_tablosu(df, senaryolar)
    iyilesme.to_csv(cikti / "iyilesme.csv", index=False, encoding="utf-8-sig")

    seed_sayisi = int(df.groupby(["scenario", "mode"]).size().max())
    grafikler = grafikleri_ciz(df, senaryolar, grafik_dizini, seed_sayisi)
    gecikme = gecikme_grafigi(kosular, senaryolar, grafik_dizini)
    if gecikme:
        grafikler.append(gecikme)
    rapor_yaz(df, iyilesme, senaryolar, cikti / "sonuc_ozeti.md", grafikler)

    print(f"\nÇıktılar: {cikti}")
    print(f"  {len(grafikler)} grafik, kosu_sonuclari.csv, ozet.csv, iyilesme.csv, sonuc_ozeti.md")
    if not iyilesme.empty:
        print("\nAdaptif'in sabit zamanlıya göre değişimi (%):")
        tablo = iyilesme.pivot_table(index="olcut", columns="senaryo", values="degisim_yuzde")
        print(tablo.round(1).to_string())


if __name__ == "__main__":
    main()
