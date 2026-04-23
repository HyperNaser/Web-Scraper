import importlib

import yaml
import logging
import time
import threading
from multiprocessing import Queue
from typing import Any, Optional, Union

logger = logging.getLogger(__name__)

class YamlPipelineExecutor(threading.Thread):
    def __init__(self, pipeline_path: str, stop_event: threading.Event, timeout: float):
        super().__init__()
        self._pipeline_path = pipeline_path
        self._stop_event = stop_event
        self._timeout = timeout

        self._queues: dict[str, Queue[Any]]= {}
        self._workers: dict[str, list[threading.Thread]]= {}
        self._queue_consumers: dict[str, int] = {}
        self._downstream_queues: dict[str, list[str]] = {}

    def _load_pipeline(self):
        with open(self._pipeline_path, "r") as file:
            self._yaml_data = yaml.safe_load(file)

    def _initialize_queues(self):
        for queue in self._yaml_data["queues"]:
            queue_name = queue["name"]
            self._queues[queue_name] = Queue()

    def _initialize_workers(self):
        for worker in self._yaml_data["workers"]:
            WorkerClass: type = getattr(importlib.import_module(worker["location"]), worker["class"])
            input_queue: str = worker.get("input_queue")
            output_queues: list[str] = worker.get("output_queues")
            worker_name: str = worker["name"]
            num_instances: int = worker.get("instances", 1)
            
            self._downstream_queues[worker_name] = output_queues
            logger.info(f"Registered {worker_name}'s downstream queues")
            if input_queue:
                self._queue_consumers[input_queue] = num_instances
                logger.info(f"Registered {num_instances} of consumers to {input_queue}'s queue")

            init_params: dict[str, Optional[Union[Queue[Any], list[Queue[Any]], threading.Event, float, list[str]]]] = {
                'input_queue': self._queues[input_queue] if input_queue else None,
                'output_queues': [self._queues[output_queue] for output_queue in output_queues] if output_queues else None,
                'stop_event': self._stop_event,
                'timeout': self._timeout
            }
            
            input_values: list[str] = worker.get("input_values")
            if input_values:
                init_params["input_values"] = input_values

            self._workers[worker_name] = []
            for _ in range(num_instances):
                self._workers[worker_name].append(WorkerClass(**init_params))

    def _join_workers(self):
        for worker_name in self._workers:
            for worker_instance in self._workers[worker_name]:
                worker_instance.join()

    def process_pipeline(self):
        self._load_pipeline()
        logger.info("Pipeline loaded")
        self._initialize_queues()
        logger.info("Queues initialized")
        self._initialize_workers()
        logger.info("Workers initialized")
    
    def run(self):
        self.process_pipeline()
        logger.info("Monitoring routine started")
        while True:
            total_workers_alive = 0
            workers_to_delete: list[str] = []
            for worker_name in self._workers:
                total_instances_alive = 0
                for worker_instance in self._workers[worker_name]:
                    if worker_instance.is_alive():
                        total_instances_alive += 1
                total_workers_alive += total_instances_alive
                logger.info(f"Total {worker_name}'s alive: {total_workers_alive}")
                if self._stop_event.is_set() or total_instances_alive == 0:
                    if self._downstream_queues[worker_name]:
                        for downstream_queue in self._downstream_queues[worker_name]:
                            num_of_consumers = self._queue_consumers[downstream_queue]
                            logger.info(f"Shutting down {num_of_consumers} consumers")
                            for _ in range(num_of_consumers):
                                self._queues[downstream_queue].put("DONE")
                    workers_to_delete.append(worker_name)
            for worker_name in workers_to_delete:
                logger.info(f"Deleting {worker_name} from workers")
                del self._workers[worker_name]
            if total_workers_alive == 0:
                break
            time.sleep(3)
        logger.info("Monitoring routine is shutting down")