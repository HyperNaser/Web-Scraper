import requests
import threading
import logging
from bs4 import BeautifulSoup
from multiprocessing import Queue
from typing import Iterator, Any, Optional
from ._config import USER_AGENT, TIMEOUT

REQUESTS_LIMIT = 5

logger = logging.getLogger(__name__)

class WikiWorkerMasterScheduler(threading.Thread):
    def __init__(self, input_queue: Any, output_queues: Optional[list[Queue[Any]]],
                 stop_event: threading.Event, timeout: Any, **kwargs: Any):
        self._input_values = kwargs.pop("input_values")
        self._request_limit: int = REQUESTS_LIMIT
        if "request_limit" in kwargs:
            self._request_limit = kwargs.pop("request_limit")
        super().__init__(**kwargs)
        self._stop_event = stop_event
        self._output_queues = output_queues
        self.start()
    
    def run(self):
        for value in self._input_values:
            if self._stop_event.is_set():
                break
            else:
                wikiWorker = WikiWorker(value)            
                symbol_counter = 0
                for symbol in wikiWorker.get_sp_500_companies():
                    if symbol_counter >= self._request_limit:
                        logger.info(f"Limit of {self._request_limit} requests reached")
                        break
                    if self._output_queues:
                        for output_queue in self._output_queues:
                            output_queue.put(symbol)
                    symbol_counter += 1


class WikiWorker():
    def __init__(self, url: str) -> None:
        self._url = url

    @staticmethod
    def _extract_company_symbols(page_html: str):
        soup = BeautifulSoup(page_html, "html.parser")
        table = soup.find(id="constituents")
        if not table:
            raise ValueError("Failed to find table with id=\"constituents\"")
        table_rows = table.find_all("tr")
        for table_row in table_rows[1:]:
            symbol = table_row.find("td")
            if symbol == None:
                continue
            yield symbol.text.strip()

    def get_sp_500_companies(self) -> Iterator[str]:
        try:
            response = requests.get(self._url, headers={
                "User-Agent": USER_AGENT,
            }, timeout=TIMEOUT)
            if response.status_code != 200:
                raise Exception(f"Get request to [{response.url}] failed with status code [{response.status_code}]")
            yield from self._extract_company_symbols(response.text)
        except Exception as e:
            logger.error(f"An error occured: {e}")