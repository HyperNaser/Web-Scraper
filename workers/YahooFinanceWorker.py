import threading

import requests
import time
import random
import datetime
import logging

from multiprocessing import Queue
from queue import Empty

from ._config import USER_AGENT, TIMEOUT
from typing import Any, Optional, Union
from bs4 import BeautifulSoup

logger = logging.getLogger(__name__)

class YahooFinanceScheduler(threading.Thread):
    def __init__(self, input_queue: Queue[str], output_queues: Optional[list[Queue[Union[tuple[str, float, datetime.datetime], str]]]],
                stop_event: threading.Event, timeout: float, **kwargs: Any):
        super().__init__(**kwargs)
        self._input_queue = input_queue
        self._stop_event = stop_event
        self._timeout = timeout

        self._output_queues = output_queues
        self.start()

    def run(self):
        while not self._stop_event.is_set():
            try:
                symbol = self._input_queue.get(timeout=self._timeout)
            except Empty:
                logger.warning(f"Timeout of {self._timeout}s reached in {self.__class__.__name__}")
                break
            if symbol == "DONE":
                logger.info("Recieved done signal, shutting down...")
                break

            financeWorker = YahooFinanceWorker(symbol=symbol)
            price = financeWorker.get_price()
            if not price:
                continue

            if self._output_queues:
                for output_queue in self._output_queues:
                    output_queue.put((symbol, price, datetime.datetime.now(datetime.timezone.utc)))
            else:
                logging.info(f"{symbol}: {price}")

            time.sleep(random.uniform(0.2, 0.35))


class YahooFinanceWorker():
    def __init__(self, symbol: str, **kwargs: Any):
        super().__init__(**kwargs)
        self._symbol = symbol
        self._url = f"https://finance.yahoo.com/quote/{symbol}"

    def get_price(self) -> Optional[float]:
        try:
            response = requests.get(self._url, headers={
                "User-Agent": USER_AGENT,
                "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
                "Accept-Language": "en-US,en;q=0.5",
                "Accept-Encoding": "gzip, deflate, br",
                "Connection": "keep-alive",
                "Upgrade-Insecure-Requests": "1",
            }, timeout=TIMEOUT)

            if response.status_code != 200:
                raise Exception(f"Get request to [{response.url}] failed with status code [{response.status_code}]")

            soup = BeautifulSoup(response.text, "html.parser")
            price_element = soup.find("span", attrs={"data-testid": "qsp-price"})
            if not price_element:
                raise ValueError("Failed to find table with data-testid=\"qsp-price\"")

            price: str = price_element.text

            return float(price.replace(",", "").strip())
        except Exception as e:
            logger.error(f"{self._symbol}: An error occurred: {e}")
            return None