from pipeline_executor import YamlPipelineExecutor
from typing import Any

import threading
import time
import sys
import signal


# TODO: proper logging instead of print
# TODO: better typing enforcement

stop_event = threading.Event()

def signal_handler(sig: Any, frame: Any):
    print("\nCtrl+C detected! Shutting down gracefully...")
    stop_event.set()
    sys.exit(0)

def main():
    print("entering main", flush=True)
    start_time = time.time()

    yamlPipelineExecutor = YamlPipelineExecutor("pipelines/scraper_pipeline.yaml", stop_event=stop_event, timeout=15)
    # yamlPipelineExecutor.process_pipeline()
    yamlPipelineExecutor.start()

    print(f"Extracting time took {round(time.time() - start_time, 1)}s", flush=True)

signal.signal(signal.SIGINT, signal_handler)

if __name__ == "__main__":
    main()