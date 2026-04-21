from workers import WikiWorker, YahooFinanceScheduler, PostgresMasterScheduler
from typing import Any

from multiprocessing import Queue

import threading
import time
import sys
import signal
import datetime

REQUESTS_LIMIT = 15

stop_event = threading.Event()

def signal_handler(sig: Any, frame: Any):
    print("\nCtrl+C detected! Shutting down gracefully...")
    stop_event.set()
    sys.exit(0)

def main():
    symbol_queue: Queue[str] = Queue()
    postgres_queue: Queue[tuple[str, float, datetime.datetime]] = Queue()
    start_time = time.time()

    wikiWorker = WikiWorker()

    finance_worker_schedulers: list[YahooFinanceScheduler] = []
    num_of_finance_schedulers = 4
    for i in range(num_of_finance_schedulers):
        finance_worker_schedulers.append(YahooFinanceScheduler(input_queue=symbol_queue, output_queues=[postgres_queue], stop_event=stop_event))
    
    postgres_worker_schedulers: list[PostgresMasterScheduler] = []
    num_of_postgres_schedulers = 4
    for i in range(num_of_postgres_schedulers):
        postgres_worker_schedulers.append(PostgresMasterScheduler(input_queue=postgres_queue, stop_event=stop_event))
    
    symbol_counter = 0
    for symbol in wikiWorker.get_sp_500_companies():
        if symbol_counter >= REQUESTS_LIMIT:
            break
        symbol_queue.put(symbol)
        symbol_counter += 1

    for i in range(len(finance_worker_schedulers)):
        symbol_queue.put("DONE")
        
    for i in range(len(finance_worker_schedulers)):
        finance_worker_schedulers[i].join()
        
    for i in range(len(postgres_worker_schedulers)):
        postgres_worker_schedulers[i].join()

    print(f"Extracting time took {round(time.time() - start_time, 1)}s")

signal.signal(signal.SIGINT, signal_handler)

if __name__ == "__main__":
    main()