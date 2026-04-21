import requests
from bs4 import BeautifulSoup
from typing import Iterator
from ._config import USER_AGENT, TIMEOUT

class WikiWorker():
    def __init__(self) -> None:
        self._url = "https://en.wikipedia.org/wiki/List_of_S%26P_500_companies"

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
        response = requests.get(self._url, headers={
            "User-Agent": USER_AGENT,
        }, timeout=TIMEOUT)
        if response.status_code != 200:
            raise Exception(f"Get request to [{response.url}] failed with status code [{response.status_code}]")
        yield from self._extract_company_symbols(response.text)