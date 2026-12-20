"""Eşik, ardışık pencere, histerezis ve minimum kontrol aralığı tabanlı adaptif trafik karar servisi.

Akış:
  Kafka (traffic_metrics) -> DecisionEngine -> Kafka (control_decisions)

contracts/schemas.md ve config/config.yaml ile tam uyumludur:
  - density_level: "low" | "medium" | "high"
  - selected_plan: "normal" | "ana_yol_uzun" | "yan_yol_uzun"
  - RUN_ID ortam değişkeni verilirse yalnızca o koşunun adaptive mesajlarını işler;
    verilmezse tüm adaptive koşuları (run_id, junction_id) bazında ayrı ayrı takip eder.
  - SIGINT / SIGTERM ile düzgün şekilde kapanır (experiments/run_experiments.py uyumlu).

Kullanım:
    python decision/decision_service.py
    python decision/decision_service.py --kafka localhost:9094 --run-id S2_main_surge_adaptive_seed42
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import time
import warnings
from dataclasses import dataclass
from pathlib import Path

import yaml

warnings.filterwarnings("ignore", message=".*serializer does not implement.*", category=DeprecationWarning)

ROOT_DIR = Path(__file__).resolve().parents[1]
CONFIG_PATH = ROOT_DIR / "config" / "config.yaml"


def configure_stdio() -> None:
    """Windows konsolunda Türkçe karakterlerin çökmesini önler."""
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")


def load_config(path: Path = CONFIG_PATH) -> dict:
    with path.open("r", encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def now_ms() -> int:
    return int(time.time() * 1000)


@dataclass
class JunctionState:
    active_plan: str = "normal"
    current_level: str = "low"
    pending_level: str | None = None
    pending_count: int = 0
    last_change_ts_ms: int | None = None
    window_index: int = 0


class DecisionEngine:
    """(run_id, junction_id) bazında eşik + histerezis + ardışık pencere + min aralık karar motoru."""

    def __init__(self, cfg: dict) -> None:
        dec = cfg["decision"]
        thr = dec["thresholds"]
        plans = cfg["simulation"]["plans"]

        self.consecutive_windows = int(dec["consecutive_windows"])
        self.min_control_interval_ms = int(float(dec["min_control_interval_sec"]) * 1000)
        self.slide_duration_sec = float(cfg["streaming"]["slide_duration_sec"])

        self.medium_queue = float(thr["medium_queue"])
        self.high_queue = float(thr["high_queue"])
        self.medium_waiting = float(thr["medium_waiting_sec"])
        self.high_waiting = float(thr["high_waiting_sec"])
        self.hysteresis_ratio = float(thr["hysteresis_ratio"])

        self.plan_normal = str(plans["normal"])
        self.plan_main_long = str(plans["main_long"])
        self.plan_side_long = str(plans["side_long"])

        self.states: dict[tuple[str, str], JunctionState] = {}

    def classify_density(self, current_level: str, avg_queue: float, avg_waiting: float) -> str:
        """Histerezis oranını dikkate alarak anlık pencere yoğunluk düzeyini belirler."""
        h = self.hysteresis_ratio

        # Yukarı çıkış eşikleri (her durumdan doğrudan yüksek yoğunluğa geçilebilir)
        if avg_queue >= self.high_queue or avg_waiting >= self.high_waiting:
            return "high"

        if current_level == "high":
            # Yüksek yoğunluktan düşmek için her iki metrik de eşik * hysteresis_ratio altına inmeli
            if avg_queue >= self.high_queue * h or avg_waiting >= self.high_waiting * h:
                return "high"
            if avg_queue >= self.medium_queue * h or avg_waiting >= self.medium_waiting * h:
                return "medium"
            return "low"

        if current_level == "medium":
            if avg_queue >= self.medium_queue * h or avg_waiting >= self.medium_waiting * h:
                return "medium"
            return "low"

        # current_level == "low"
        if avg_queue >= self.medium_queue or avg_waiting >= self.medium_waiting:
            return "medium"
        return "low"

    def select_plan(self, density_level: str, scenario: str) -> str:
        """Yoğunluk düzeyi ve senaryoya göre uygun sinyal planını seçer."""
        if density_level == "low":
            return self.plan_normal
        if scenario == "S3_side_congestion":
            return self.plan_side_long
        return self.plan_main_long

    def build_reason(
        self,
        candidate_level: str,
        avg_queue: float,
        avg_waiting: float,
        windows: int,
    ) -> str:
        if candidate_level == "high":
            return (
                f"high density (avg_queue={avg_queue:.2f}>={self.high_queue:g} or "
                f"avg_waiting={avg_waiting:.2f}>={self.high_waiting:g}) for {windows} consecutive windows"
            )
        if candidate_level == "medium":
            return (
                f"medium density (avg_queue={avg_queue:.2f}>={self.medium_queue:g} or "
                f"avg_waiting={avg_waiting:.2f}>={self.medium_waiting:g}) for {windows} consecutive windows"
            )
        return (
            f"low density with hysteresis (avg_queue={avg_queue:.2f}, "
            f"avg_waiting={avg_waiting:.2f}) for {windows} consecutive windows"
        )

    def evaluate(self, metric: dict, current_ts_ms: int | None = None) -> dict | None:
        """Tek bir traffic_metrics mesajını değerlendirir; plan değişecekse control_decisions mesajı döndürür."""
        if metric.get("mode") != "adaptive":
            return None

        run_id = metric.get("run_id")
        junction_id = metric.get("junction_id")
        if not run_id or not junction_id:
            return None

        key = (str(run_id), str(junction_id))
        state = self.states.setdefault(key, JunctionState(active_plan=self.plan_normal))
        state.window_index += 1

        avg_queue = float(metric.get("avg_queue") or 0.0)
        avg_waiting = float(metric.get("avg_waiting_time") or 0.0)
        scenario = str(metric.get("scenario") or "S1_normal")
        seed = int(metric.get("seed") or 0)
        source_event_ts_ms = int(metric.get("latest_event_ts_ms") or now_ms())
        decision_ts_ms = current_ts_ms if current_ts_ms is not None else now_ms()

        candidate_level = self.classify_density(state.current_level, avg_queue, avg_waiting)

        if candidate_level == state.current_level:
            state.pending_level = None
            state.pending_count = 0
            return None

        if candidate_level == state.pending_level:
            state.pending_count += 1
        else:
            state.pending_level = candidate_level
            state.pending_count = 1

        if state.pending_count < self.consecutive_windows:
            return None

        # Minimum kontrol aralığı kontrolü
        if (
            state.last_change_ts_ms is not None
            and (decision_ts_ms - state.last_change_ts_ms) < self.min_control_interval_ms
        ):
            return None

        target_plan = self.select_plan(candidate_level, scenario)
        windows_confirmed = state.pending_count
        state.current_level = candidate_level
        state.pending_level = None
        state.pending_count = 0

        if target_plan == state.active_plan:
            return None

        previous_plan = state.active_plan
        state.active_plan = target_plan
        state.last_change_ts_ms = decision_ts_ms

        return {
            "run_id": str(run_id),
            "timestamp_ms": decision_ts_ms,
            "source_event_ts_ms": source_event_ts_ms,
            "sim_step": round(state.window_index * self.slide_duration_sec, 1),
            "scenario": scenario,
            "mode": "adaptive",
            "seed": seed,
            "junction_id": str(junction_id),
            "density_level": candidate_level,
            "previous_plan": previous_plan,
            "selected_plan": target_plan,
            "reason": self.build_reason(candidate_level, avg_queue, avg_waiting, windows_confirmed),
        }


def create_kafka_clients(bootstrap_servers: str, metrics_topic: str, decisions_topic: str, run_id: str | None):
    from kafka import KafkaConsumer, KafkaProducer
    from kafka.errors import KafkaError

    for attempt in range(1, 11):
        try:
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8"),
                acks=1,
                linger_ms=5,
                max_block_ms=5000,
            )
            if not producer.partitions_for(decisions_topic):
                producer.close()
                print(
                    f"[decision_service] [{attempt}/10] '{decisions_topic}' topic'i bulunamadı.",
                    flush=True,
                )
                time.sleep(2)
                continue

            group_suffix = f"{run_id}-{now_ms()}" if run_id else f"all-{now_ms()}"
            consumer = KafkaConsumer(
                metrics_topic,
                bootstrap_servers=bootstrap_servers,
                group_id=f"decision-service-{group_suffix}",
                auto_offset_reset="latest",
                enable_auto_commit=True,
                consumer_timeout_ms=500,
                value_deserializer=lambda b: json.loads(b.decode("utf-8")),
            )
            consumer.poll(timeout_ms=200)
            return consumer, producer
        except KafkaError as exc:
            print(
                f"[decision_service] [{attempt}/10] Kafka'ya bağlanılamadı ({bootstrap_servers}): "
                f"{exc.__class__.__name__}",
                flush=True,
            )
            time.sleep(2)

    raise RuntimeError(f"Kafka'ya ulaşılamadı ({bootstrap_servers}).")


def parse_args() -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Eşik + histerezis tabanlı adaptif trafik karar servisi")
    ap.add_argument(
        "--kafka",
        default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"),
        help="Kafka bootstrap adresi (varsayılan: KAFKA_BOOTSTRAP_SERVERS veya localhost:9094)",
    )
    ap.add_argument(
        "--run-id",
        default=os.environ.get("RUN_ID"),
        help="Yalnızca bu run_id'yi işle (boşsa tüm adaptive koşular işlenir)",
    )
    ap.add_argument(
        "--config",
        default=str(CONFIG_PATH),
        help="Yapılandırma dosyası yolu (varsayılan: config/config.yaml)",
    )
    return ap.parse_args()


def main() -> None:
    configure_stdio()
    args = parse_args()
    cfg = load_config(Path(args.config))
    topics = cfg["kafka"]["topics"]
    engine = DecisionEngine(cfg)

    running = True

    def handle_signal(signum, _frame):
        nonlocal running
        print(f"[decision_service] Sinyal alındı ({signum}), kapatılıyor...", flush=True)
        running = False

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    consumer, producer = create_kafka_clients(
        bootstrap_servers=args.kafka,
        metrics_topic=topics["metrics"],
        decisions_topic=topics["decisions"],
        run_id=args.run_id,
    )
    print(
        f"[decision_service] Hazır: Kafka={args.kafka} metrics={topics['metrics']} -> "
        f"decisions={topics['decisions']} run_id_filter={args.run_id or 'ALL'}",
        flush=True,
    )

    decisions_sent = 0
    try:
        while running:
            records = consumer.poll(timeout_ms=500)
            for _tp, msgs in records.items():
                for msg in msgs:
                    if not running:
                        break
                    metric = msg.value
                    if not isinstance(metric, dict):
                        continue
                    if args.run_id and metric.get("run_id") != args.run_id:
                        continue

                    decision = engine.evaluate(metric)
                    if decision is not None:
                        key = f"{decision['run_id']}:{decision['junction_id']}"
                        producer.send(topics["decisions"], key=key, value=decision)
                        producer.flush(timeout=5)
                        decisions_sent += 1
                        print(
                            f"[decision_service] {decision['run_id']} {decision['junction_id']}: "
                            f"{decision['previous_plan']} -> {decision['selected_plan']} "
                            f"(density={decision['density_level']}) | {decision['reason']}",
                            flush=True,
                        )
    finally:
        try:
            consumer.close()
        except Exception:  # noqa: BLE001
            pass
        try:
            producer.flush(timeout=10)
        finally:
            producer.close()

    print(f"[decision_service] Durdu. Üretilen toplam karar: {decisions_sent}", flush=True)


if __name__ == "__main__":
    main()
