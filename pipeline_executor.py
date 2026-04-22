import importlib

import yaml
import threading
from multiprocessing import Queue
from typing import Any, Optional, Union

class YamlPipelineExecutor():
    def __init__(self, pipeline_path: str, event: threading.Event, timeout: float):
        self._pipeline_path = pipeline_path
        self._queues: dict[str, Queue[Any]]= {}
        self._workers: dict[str, list[object]]= {}
        self._event = event
        self._timeout = timeout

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
            
            init_params: dict[str, Optional[Union[Queue[Any], list[Queue[Any]], threading.Event, float, list[str]]]] = {
                'input_queue': self._queues[input_queue] if input_queue else None,
                'output_queues': [self._queues[output_queue] for output_queue in output_queues] if output_queues else None,
                'stop_event': self._event,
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
                if isinstance(worker_instance, threading.Thread):
                    worker_instance.join()
                else:
                    print(f"{worker_name} does not extend threading.Thread")
                    break

    def process_pipeline(self):
        self._load_pipeline()
        self._initialize_queues()
        self._initialize_workers()
        self._join_workers()