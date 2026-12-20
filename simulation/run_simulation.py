"""SUMO + TraCI simülasyon çalıştırıcısı, Kafka producer (traffic_raw) ve consumer (control_decisions -> control_applied).

experiments/komutlar.yaml ve experiments/run_experiments.py ile doğrudan uyumludur:
  - Ortam değişkenleri: RUN_ID, SCENARIO, MODE, SEED, SUMOCFG,
    TRIPINFO_OUTPUT, EMISSION_OUTPUT, KAFKA_BOOTSTRAP_SERVERS, SIM_STEP_DELAY_SEC
  - CLI parametreleri: --sumocfg, --mode, --scenario, --seed, --run-id,
    --tripinfo-output, --emission-output, --kafka, --duration, --step-delay, --gui, --no-kafka
  - Tripinfo ve emission yolları SUMO komut satırından geçirilerek .sumocfg içindeki
    varsayılan yolları ezer (fixed ve adaptive koşuları birbirinin üzerine yazmaz).
  - Simülasyon süresi dolduğunda veya araç kalmadığında Kafka flush edilip SUMO
    kapatılır ve betik 0 çıkış koduyla kendiliğinden sonlanır.

Örnek kullanım:
    python simulation/run_simulation.py --sumocfg simulation/generated/scenarios/S2_main_surge_seed42.sumocfg --mode adaptive
    python simulation/run_simulation.py --sumocfg simulation/generated/scenarios/S1_normal_seed42.sumocfg --mode fixed --no-kafka --step-delay 0
"""

from __future__ import annotations

import argparse
import json
import os
import queue
import re
import signal
import sys
import threading
import time
import warnings
from pathlib import Path

import sumolib
import traci
import yaml

warnings.filterwarnings("ignore", message=".*serializer does not implement.*", category=DeprecationWarning)

ROOT_DIR = Path(__file__).resolve().parents[1]
CONFIG_PATH = ROOT_DIR / "config" / "config.yaml"
SCENARIO_DIR = ROOT_DIR / "simulation" / "generated" / "scenarios"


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


def infer_from_sumocfg(sumocfg: Path) -> tuple[str | None, int | None]:
    """'S2_main_surge_seed42.sumocfg' gibi dosya adından senaryo ve seed çıkarır."""
    match = re.match(r"^(?P<scenario>.+)_seed(?P<seed>\d+)$", sumocfg.stem)
    if not match:
        return None, None
    return match.group("scenario"), int(match.group("seed"))


def create_kafka_producer(bootstrap_servers: str, check_topic: str, retries: int = 10):
    from kafka import KafkaProducer
    from kafka.errors import KafkaError

    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8"),
                acks=1,
                linger_ms=5,
                max_block_ms=5000,
            )
            if producer.partitions_for(check_topic):
                return producer
            producer.close()
            print(
                f"[run_simulation] [{attempt}/{retries}] '{check_topic}' topic'i bulunamadı.",
                flush=True,
            )
        except KafkaError as exc:
            print(
                f"[run_simulation] [{attempt}/{retries}] Kafka'ya bağlanılamadı ({bootstrap_servers}): "
                f"{exc.__class__.__name__}",
                flush=True,
            )
        time.sleep(2)
    raise RuntimeError(f"Kafka'ya ulaşılamadı ({bootstrap_servers}).")


class DecisionConsumerThread(threading.Thread):
    """control_decisions topic'ini arka planda dinleyip bu run_id'ye ait kararları kuyruğa alır."""

    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        run_id: str,
        valid_junctions: set[str],
        decision_queue: queue.Queue,
        stop_event: threading.Event,
    ) -> None:
        super().__init__(name="traci-decision-consumer", daemon=True)
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.run_id = run_id
        self.valid_junctions = valid_junctions
        self.decision_queue = decision_queue
        self.stop_event = stop_event
        self.ready_event = threading.Event()
        self.error: Exception | None = None

    def run(self) -> None:
        from kafka import KafkaConsumer
        from kafka.errors import KafkaError

        consumer = None
        try:
            consumer = KafkaConsumer(
                self.topic,
                bootstrap_servers=self.bootstrap_servers,
                group_id=f"traci-consumer-{self.run_id}-{now_ms()}",
                auto_offset_reset="latest",
                enable_auto_commit=True,
                consumer_timeout_ms=500,
                value_deserializer=lambda b: json.loads(b.decode("utf-8")),
            )
            # Partition atamasının tamamlanması için ilk poll
            consumer.poll(timeout_ms=200)
            self.ready_event.set()

            while not self.stop_event.is_set():
                records = consumer.poll(timeout_ms=250)
                for _tp, msgs in records.items():
                    for msg in msgs:
                        if self.stop_event.is_set():
                            break
                        payload = msg.value
                        if not isinstance(payload, dict):
                            continue
                        if payload.get("run_id") != self.run_id:
                            continue
                        if payload.get("junction_id") not in self.valid_junctions:
                            continue
                        self.decision_queue.put(payload)
        except (KafkaError, json.JSONDecodeError, OSError) as exc:
            self.error = exc
            self.ready_event.set()
            print(f"[run_simulation] Karar dinleyici hatası: {exc}", file=sys.stderr, flush=True)
        finally:
            if consumer is not None:
                try:
                    consumer.close()
                except Exception:  # noqa: BLE001
                    pass


def collect_junction_metrics(lanes: list[str]) -> dict[str, float | int]:
    """Bir kavşağın kontrol edilen giriş şeritlerinden anlık trafik ölçümlerini toplar."""
    if not lanes:
        return {
            "queue_length": 0,
            "waiting_time": 0.0,
            "avg_speed": 0.0,
            "occupancy": 0.0,
            "vehicle_count": 0,
        }

    total_queue = 0
    total_waiting = 0.0
    total_vehicles = 0
    weighted_speed_sum = 0.0
    lane_speed_sum = 0.0
    occupancy_sum = 0.0

    for lane_id in lanes:
        veh_cnt = int(traci.lane.getLastStepVehicleNumber(lane_id))
        halting = int(traci.lane.getLastStepHaltingNumber(lane_id))
        waiting = float(traci.lane.getWaitingTime(lane_id))
        mean_speed = float(traci.lane.getLastStepMeanSpeed(lane_id))
        occ = float(traci.lane.getLastStepOccupancy(lane_id))

        total_queue += halting
        total_waiting += waiting
        total_vehicles += veh_cnt
        weighted_speed_sum += mean_speed * veh_cnt
        lane_speed_sum += mean_speed
        occupancy_sum += occ

    avg_waiting = round(total_waiting / total_vehicles, 2) if total_vehicles > 0 else 0.0
    avg_speed = (
        round(weighted_speed_sum / total_vehicles, 2)
        if total_vehicles > 0
        else round(lane_speed_sum / len(lanes), 2)
    )
    avg_occupancy = round(min(1.0, max(0.0, occupancy_sum / len(lanes))), 4)

    return {
        "queue_length": total_queue,
        "waiting_time": avg_waiting,
        "avg_speed": max(0.0, avg_speed),
        "occupancy": avg_occupancy,
        "vehicle_count": total_vehicles,
    }


def parse_args(cfg: dict) -> argparse.Namespace:
    sim_cfg = cfg["simulation"]
    exp_cfg = cfg["experiment"]
    env_cfg = exp_cfg["env_vars"]

    ap = argparse.ArgumentParser(
        description="SUMO TraCI simülasyon çalıştırıcısı (Kafka producer + adaptif plan consumer)"
    )
    ap.add_argument(
        "--sumocfg",
        default=os.environ.get("SUMOCFG"),
        help="Çalıştırılacak .sumocfg dosya yolu (verilmezse SCENARIO ve SEED'den türetilir)",
    )
    ap.add_argument(
        "--scenario",
        default=os.environ.get(env_cfg["scenario"]),
        help="Senaryo adı (örn. S1_normal, S2_main_surge, S3_side_congestion)",
    )
    ap.add_argument(
        "--mode",
        default=os.environ.get(env_cfg["mode"], exp_cfg["modes"][0]),
        choices=exp_cfg["modes"],
        help="Kontrol yöntemi: fixed veya adaptive",
    )
    ap.add_argument(
        "--seed",
        type=int,
        default=int(os.environ[env_cfg["seed"]]) if os.environ.get(env_cfg["seed"]) else None,
        help="Rastgelelik tohumu (seed)",
    )
    ap.add_argument(
        "--run-id",
        default=os.environ.get(env_cfg["run_id"]),
        help="Deney koşu kimliği (boşsa {scenario}_{mode}_seed{seed} üretilir)",
    )
    ap.add_argument(
        "--tripinfo-output",
        default=os.environ.get("TRIPINFO_OUTPUT"),
        help="SUMO tripinfo XML çıktı yolu (.sumocfg değerini ezer)",
    )
    ap.add_argument(
        "--emission-output",
        default=os.environ.get("EMISSION_OUTPUT"),
        help="SUMO emission XML çıktı yolu (.sumocfg değerini ezer)",
    )
    ap.add_argument(
        "--kafka",
        default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"),
        help="Kafka bootstrap adresi (varsayılan: KAFKA_BOOTSTRAP_SERVERS veya localhost:9094)",
    )
    ap.add_argument(
        "--duration",
        type=int,
        default=int(sim_cfg["duration_sec"]),
        help="Maksimum simülasyon süresi (saniye)",
    )
    ap.add_argument(
        "--step-delay",
        type=float,
        default=float(os.environ.get("SIM_STEP_DELAY_SEC", "0.05")),
        help="Her simülasyon adımı sonrası bekleme (sn; 0.05 = 20x hız, 0 = beklemeden)",
    )
    ap.add_argument("--gui", action="store_true", help="sumo yerine sumo-gui kullan")
    ap.add_argument("--no-kafka", action="store_true", help="Kafka bağlantısı olmadan yalnızca SUMO çalıştır")
    return ap.parse_args()


def resolve_run_params(args: argparse.Namespace, cfg: dict) -> dict:
    sim_cfg = cfg["simulation"]
    exp_cfg = cfg["experiment"]

    sumocfg_path = Path(args.sumocfg) if args.sumocfg else None
    inferred_scenario, inferred_seed = (None, None)
    if sumocfg_path is not None:
        inferred_scenario, inferred_seed = infer_from_sumocfg(sumocfg_path)

    scenario = args.scenario or inferred_scenario or sim_cfg["scenarios"][0]
    seed = args.seed if args.seed is not None else (
        inferred_seed if inferred_seed is not None else int(sim_cfg["seeds"][0])
    )
    mode = args.mode
    run_id = args.run_id or exp_cfg["run_id_format"].format(scenario=scenario, mode=mode, seed=seed)

    if sumocfg_path is None:
        sumocfg_path = SCENARIO_DIR / f"{scenario}_seed{seed}.sumocfg"
    if not sumocfg_path.is_absolute():
        sumocfg_path = (ROOT_DIR / sumocfg_path).resolve()

    tripinfo_path = Path(args.tripinfo_output) if args.tripinfo_output else None
    if tripinfo_path is not None and not tripinfo_path.is_absolute():
        tripinfo_path = (ROOT_DIR / tripinfo_path).resolve()

    emission_path = Path(args.emission_output) if args.emission_output else None
    if emission_path is not None and not emission_path.is_absolute():
        emission_path = (ROOT_DIR / emission_path).resolve()

    return {
        "run_id": run_id,
        "scenario": scenario,
        "mode": mode,
        "seed": seed,
        "sumocfg": sumocfg_path,
        "tripinfo": tripinfo_path,
        "emission": emission_path,
    }


def main() -> None:
    configure_stdio()
    cfg = load_config()
    args = parse_args(cfg)
    params = resolve_run_params(args, cfg)

    sumocfg: Path = params["sumocfg"]
    if not sumocfg.exists():
        sys.exit(f"[run_simulation] HATA: sumocfg bulunamadı: {sumocfg}")

    # Çıktı dizinlerini SUMO başlatmadan önce hazırla
    for out_path in (params["tripinfo"], params["emission"]):
        if out_path is not None:
            out_path.parent.mkdir(parents=True, exist_ok=True)

    sim_cfg = cfg["simulation"]
    topics = cfg["kafka"]["topics"]
    junction_tls_map: dict[str, str] = sim_cfg["junction_tls_map"]
    valid_plans = set(sim_cfg["plans"].values())
    normal_plan = sim_cfg["plans"]["normal"]

    stop_event = threading.Event()

    def handle_signal(signum, _frame):
        print(f"[run_simulation] Sinyal alındı ({signum}), düzgün kapatılıyor...", flush=True)
        stop_event.set()

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    producer = None
    consumer_thread = None
    decision_queue: queue.Queue = queue.Queue()

    if not args.no_kafka:
        producer = create_kafka_producer(args.kafka, topics["raw"])
        if params["mode"] == "adaptive":
            consumer_thread = DecisionConsumerThread(
                bootstrap_servers=args.kafka,
                topic=topics["decisions"],
                run_id=params["run_id"],
                valid_junctions=set(junction_tls_map.keys()),
                decision_queue=decision_queue,
                stop_event=stop_event,
            )
            consumer_thread.start()
            consumer_thread.ready_event.wait(timeout=5.0)

    sumo_bin = sumolib.checkBinary("sumo-gui" if args.gui else "sumo")
    sumo_cmd = [
        sumo_bin,
        "-c", str(sumocfg),
        "--no-step-log", "true",
        "--waiting-time-memory", "100",
        "--seed", str(params["seed"]),
    ]
    if params["tripinfo"] is not None:
        sumo_cmd += ["--tripinfo-output", str(params["tripinfo"])]
    if params["emission"] is not None:
        sumo_cmd += ["--emission-output", str(params["emission"])]

    print(
        f"[run_simulation] Başlıyor: run_id={params['run_id']} mode={params['mode']} "
        f"duration={args.duration}s step_delay={args.step_delay}s kafka={'KAPALI' if args.no_kafka else args.kafka}",
        flush=True,
    )
    if params["tripinfo"] is not None:
        print(f"[run_simulation] tripinfo -> {params['tripinfo']}", flush=True)
    if params["emission"] is not None:
        print(f"[run_simulation] emission -> {params['emission']}", flush=True)

    raw_sent = 0
    applied_sent = 0
    traci_started = False

    try:
        traci.start(sumo_cmd)
        traci_started = True

        # Her kavşağı başlangıçta 'normal' plana al ve giriş şeritlerini önbellekle
        controlled_lanes: dict[str, list[str]] = {}
        active_plans: dict[str, str] = {}
        for junction_id, tls_id in junction_tls_map.items():
            traci.trafficlight.setProgram(tls_id, normal_plan)
            active_plans[junction_id] = normal_plan
            lanes = list(dict.fromkeys(traci.trafficlight.getControlledLanes(tls_id)))
            controlled_lanes[junction_id] = lanes

        while not stop_event.is_set():
            current_time = float(traci.simulation.getTime())
            if current_time >= args.duration:
                break
            if current_time > 0 and traci.simulation.getMinExpectedNumber() <= 0:
                break

            traci.simulationStep()
            sim_step = float(traci.simulation.getTime())

            # 1) Adaptive modda gelen kararları ana TraCI iş parçacığında uygula
            if params["mode"] == "adaptive":
                while True:
                    try:
                        decision = decision_queue.get_nowait()
                    except queue.Empty:
                        break
                    j_id = decision.get("junction_id")
                    selected_plan = decision.get("selected_plan")
                    if j_id not in junction_tls_map or selected_plan not in valid_plans:
                        continue
                    if selected_plan == active_plans.get(j_id):
                        continue

                    tls_id = junction_tls_map[j_id]
                    traci.trafficlight.setProgram(tls_id, selected_plan)
                    applied_ts = now_ms()
                    active_plans[j_id] = selected_plan

                    source_ts = int(decision.get("source_event_ts_ms") or applied_ts)
                    decision_ts = int(decision.get("timestamp_ms") or applied_ts)
                    applied_msg = {
                        "run_id": params["run_id"],
                        "junction_id": j_id,
                        "sim_step": sim_step,
                        "scenario": params["scenario"],
                        "mode": params["mode"],
                        "seed": params["seed"],
                        "density_level": str(decision.get("density_level") or "medium"),
                        "selected_plan": selected_plan,
                        "source_event_ts_ms": source_ts,
                        "decision_ts_ms": decision_ts,
                        "applied_ts_ms": applied_ts,
                        "e2e_latency_ms": max(0, applied_ts - source_ts),
                    }
                    if producer is not None:
                        producer.send(
                            topics["applied"],
                            key=f"{params['run_id']}:{j_id}",
                            value=applied_msg,
                        )
                        applied_sent += 1
                    print(
                        f"[run_simulation] t={sim_step:.0f}s {j_id}: plan -> {selected_plan} "
                        f"(density={applied_msg['density_level']}, e2e={applied_msg['e2e_latency_ms']}ms)",
                        flush=True,
                    )

            # 2) Her kavşak için traffic_raw mesajı üret
            ts_ms = now_ms()
            for junction_id, lanes in controlled_lanes.items():
                metrics = collect_junction_metrics(lanes)
                raw_msg = {
                    "run_id": params["run_id"],
                    "timestamp_ms": ts_ms,
                    "sim_step": sim_step,
                    "scenario": params["scenario"],
                    "mode": params["mode"],
                    "seed": params["seed"],
                    "junction_id": junction_id,
                    "queue_length": metrics["queue_length"],
                    "waiting_time": metrics["waiting_time"],
                    "avg_speed": metrics["avg_speed"],
                    "occupancy": metrics["occupancy"],
                    "vehicle_count": metrics["vehicle_count"],
                    "active_plan": active_plans[junction_id],
                }
                if producer is not None:
                    producer.send(
                        topics["raw"],
                        key=f"{params['run_id']}:{junction_id}",
                        value=raw_msg,
                    )
                    raw_sent += 1

            if args.step_delay > 0 and not stop_event.is_set():
                time.sleep(args.step_delay)

    finally:
        stop_event.set()
        if traci_started:
            try:
                traci.close(False)
            except Exception:  # noqa: BLE001
                pass
        if consumer_thread is not None:
            consumer_thread.join(timeout=3.0)
        if producer is not None:
            try:
                producer.flush(timeout=15)
            finally:
                producer.close()

    print(
        f"[run_simulation] Tamamlandı: run_id={params['run_id']} raw={raw_sent} applied={applied_sent}",
        flush=True,
    )


if __name__ == "__main__":
    main()
