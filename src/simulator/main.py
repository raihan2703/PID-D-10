import argparse
import logging
import os
import signal
import sys
import time
from typing import Any
from src.simulator.devices import create_building_devices
from src.simulator.generator import TelemetryGenerator
from src.simulator.injector import DirtyDataInjector
from src.simulator.models import DirtyDataConfig
from src.simulator.publisher import SimulatorPublisher

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("simulator")

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Smart Building IoT Telemetry Simulator")
    parser.add_argument("--host", default=os.getenv("MQTT_BROKER_HOST", "localhost"), help="MQTT broker host")
    parser.add_argument("--port", type=int, default=int(os.getenv("MQTT_BROKER_PORT", "1883")), help="MQTT broker port")
    parser.add_argument("--interval", type=float, default=float(os.getenv("PUBLISH_INTERVAL_SEC", "1.0")), help="Publish interval per step")
    parser.add_argument("--floors", type=int, default=int(os.getenv("NUM_FLOORS", "10")), help="Number of building floors")
    parser.add_argument("--p-out-of-range", type=float, default=float(os.getenv("P_OUT_OF_RANGE", "0.05")), help="Probability of out-of-range dirty data")
    parser.add_argument("--p-missing", type=float, default=float(os.getenv("P_MISSING", "0.05")), help="Probability of missing/null dirty data")
    parser.add_argument("--p-duplicate", type=float, default=float(os.getenv("P_DUPLICATE", "0.03")), help="Probability of duplicate messages")
    parser.add_argument("--p-energy-drop", type=float, default=float(os.getenv("P_ENERGY_DROP", "0.02")), help="Probability of cumulative energy_kwh drop/reset")
    parser.add_argument("--max-iterations", type=int, default=None, help="Max iterations to run before exit")
    return parser.parse_args()

def main() -> None:
    args = parse_args()
    logger.info("Starting Smart Building IoT Simulator (%d floors, ~30 devices)...", args.floors)
    logger.info("Dirty data probabilities: out_of_range=%.2f, missing=%.2f, duplicate=%.2f, energy_drop=%.2f",
                args.p_out_of_range, args.p_missing, args.p_duplicate, args.p_energy_drop)

    devices = create_building_devices(num_floors=args.floors)
    generator = TelemetryGenerator()
    dirty_config = DirtyDataConfig(
        p_out_of_range=args.p_out_of_range,
        p_missing=args.p_missing,
        p_duplicate=args.p_duplicate,
        p_energy_drop=args.p_energy_drop
    )
    injector = DirtyDataInjector(dirty_config)

    publisher = SimulatorPublisher(
        devices=devices,
        generator=generator,
        injector=injector,
        broker_host=args.host,
        broker_port=args.port,
        interval_seconds=args.interval
    )

    def sig_handler(sig: int, frame: Any) -> None:
        logger.info("Signal %d received, stopping simulator...", sig)
        publisher.stop()

    signal.signal(signal.SIGINT, sig_handler)
    signal.signal(signal.SIGTERM, sig_handler)

    publisher.connect()

    iteration = 0
    try:
        while not publisher._stop_requested:
            published_in_step = publisher.step()
            iteration += 1
            if iteration % 10 == 0:
                stats = injector.stats
                logger.info(
                    "Simulator progress: step %d | total generated: %d | total published: %d | "
                    "dirty [out-of-range: %d, missing: %d, duplicate: %d, energy_drop: %d]",
                    iteration, stats.total_generated, publisher.total_published,
                    stats.injected_out_of_range, stats.injected_missing, stats.injected_duplicate,
                    stats.injected_energy_drop
                )
            if args.max_iterations is not None and iteration >= args.max_iterations:
                break
            time.sleep(args.interval)
    finally:
        publisher.disconnect()
        stats = injector.stats
        logger.info(
            "Final Simulator Audit: Total generated=%d, Total published=%d, "
            "Out-of-range=%d, Missing=%d, Duplicate=%d, Energy-drop=%d",
            stats.total_generated, publisher.total_published,
            stats.injected_out_of_range, stats.injected_missing, stats.injected_duplicate,
            stats.injected_energy_drop
        )

if __name__ == "__main__":
    main()

