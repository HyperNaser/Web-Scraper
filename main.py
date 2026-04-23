from pipeline_executor import YamlPipelineExecutor
from typing import Any

import logging
import threading
import time
import sys
import signal

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(filename)25s:%(funcName)-25s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[logging.StreamHandler(sys.stdout)]
)

# TODO: better typing enforcement

logger = logging.getLogger(__name__)
stop_event = threading.Event()

def signal_handler(sig: Any, frame: Any):
    logger.info("\nCtrl+C detected! Shutting down gracefully...")
    stop_event.set()
    sys.exit(0)

def main():
    start_time = time.time()

    yamlPipelineExecutor = YamlPipelineExecutor("pipelines/scraper_pipeline.yaml", stop_event=stop_event, timeout=15)
    # yamlPipelineExecutor.process_pipeline()
    yamlPipelineExecutor.start()

    logger.info(f"Extracting time took {round(time.time() - start_time, 1)}s")

signal.signal(signal.SIGINT, signal_handler)

if __name__ == "__main__":
    main()