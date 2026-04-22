#type: ignore
from workers import WikiWorker, YahooFinanceScheduler, PostgresMasterScheduler
from pipeline_executor import YamlPipelineExecutor
from typing import Any

from multiprocessing import Queue

import threading
import time
import sys
import signal
import datetime

# TODO: proper logging instead of print
# TODO: better typing enforcement

REQUESTS_LIMIT = 15

stop_event = threading.Event()

def signal_handler(sig: Any, frame: Any):
    print("\nCtrl+C detected! Shutting down gracefully...")
    stop_event.set()
    sys.exit(0)

def main():
    print("entering main", flush=True)
    start_time = time.time()
    yamlPipelineExecutor = YamlPipelineExecutor("pipelines/scraper_pipeline.yaml", event=stop_event, timeout=15)
    yamlPipelineExecutor.process_pipeline()

    # wikiWorker = WikiWorker()
    
    # symbol_counter = 0
    # for symbol in wikiWorker.get_sp_500_companies():
    #     if symbol_counter >= REQUESTS_LIMIT:
    #         break
    #     yamlPipelineExecutor._queues["SymbolQueue"].put(symbol) #type: ignore
    #     symbol_counter += 1

    # for _ in range(20):
    #     yamlPipelineExecutor._queues["SymbolQueue"].put("DONE") #type: ignore
    
    # print("joining workers", flush=True)
    # yamlPipelineExecutor._join_workers() #type: ignore

    print(f"Extracting time took {round(time.time() - start_time, 1)}s", flush=True)

signal.signal(signal.SIGINT, signal_handler)

if __name__ == "__main__":
    main()