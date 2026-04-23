import threading
from multiprocessing import Queue
from queue import Empty
from typing import Any, Union
from sqlalchemy import create_engine
from sqlalchemy.sql import text
import datetime
import os
import logging

logger = logging.getLogger(__name__)

class PostgresMasterScheduler(threading.Thread):
    def __init__(self, input_queue: Queue[Union[tuple[str, float, datetime.datetime], str]], output_queues: Any,
                 stop_event: threading.Event, timeout: float, **kwargs: Any):
        super().__init__(**kwargs)
        self._input_queue = input_queue
        self._stop_event = stop_event
        self._timeout = timeout
        self.start()
    
    def run(self):
        while not self._stop_event.is_set():
            try:
                val = self._input_queue.get(timeout=self._timeout)
            except Empty:
                logger.warning(f"Timeout of {self._timeout}s reached in {self.__class__.__name__}")
                break

            if val == "DONE":
                logger.info("Recieved done signal, shutting down...")
                break
            
            if isinstance(val, tuple):
                postgresWorker = PostgresWorker(*val)
                postgresWorker.insert_into_db()
            else:
                logger.error(f"Unable to process {val}")

class PostgresWorker():
    def __init__(self, symbol: str, price: float, extracted_time: datetime.datetime):
        self._symbol = symbol
        self._price = price
        self._extracted_time = extracted_time

        self._PG_USER = os.environ.get("PG_USER", "devuser")
        self._PG_PASS = os.environ.get("PG_PASS", "devpassword")
        self._PG_HOST = os.environ.get("PG_HOST", "db")
        self._PG_DB   = os.environ.get("PG_DB", "stock_data")

        self._engine = create_engine(f"postgresql+psycopg://{self._PG_USER}:{self._PG_PASS}@{self._PG_HOST}/{self._PG_DB}")

    def _create_insert_query(self):
        return """INSERT INTO prices (symbol, price, extracted_time) VALUES (:symbol, :price, :extracted_time)"""

    def insert_into_db(self):
        insert_query = self._create_insert_query()
        try:
            with self._engine.connect() as conn:
                conn.execute(text(insert_query), {"symbol": self._symbol,
                                                  "price": self._price,
                                                  "extracted_time": self._extracted_time})
                conn.commit()
                logger.info(f"{self._symbol} inserted into postgres database")
        except ConnectionError:
            logger.critical("Database is unreachable.")