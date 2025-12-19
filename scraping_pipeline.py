import asyncio
import json
import logging
import os
from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Optional

import asyncpg
import httpx
from bs4 import BeautifulSoup
from langchain.text_splitter import RecursiveCharacterTextSplitter  # type: ignore[import]

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 13_5) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    )
}
DEFAULT_CHUNK_SIZE = 1000
DEFAULT_OVERLAP = 200
MAX_RETRIES = 4
CONCURRENCY = 5


@dataclass
class ChunkRecord:
    source_url: str
    chunk_index: int
    chunk_text: str
    length: int
    metadata: Dict[str, Any]

    def as_json(self) -> Dict[str, Any]:
        return {
            "source_url": self.source_url,
            "chunk_index": self.chunk_index,
            "chunk_text": self.chunk_text,
            "length": self.length,
            "metadata": self.metadata,
        }


def clean_html(html: str) -> str:
    soup = BeautifulSoup(html, "html.parser")
    for element in soup(["script", "style"]):
        element.decompose()
    return " ".join(soup.stripped_strings)


def build_splitter(
    chunk_size: int = DEFAULT_CHUNK_SIZE, chunk_overlap: int = DEFAULT_OVERLAP
) -> RecursiveCharacterTextSplitter:
    return RecursiveCharacterTextSplitter(
        chunk_size=chunk_size, chunk_overlap=chunk_overlap
    )


async def fetch_with_retries(
    client: httpx.AsyncClient,
    url: str,
    max_retries: int = MAX_RETRIES,
    backoff_factor: float = 1.5,
) -> Optional[str]:
    for attempt in range(1, max_retries + 1):
        try:
            response = await client.get(url, timeout=15.0)
            response.raise_for_status()
            return response.text
        except httpx.HTTPStatusError as exc:
            logging.warning("status error fetching %s: %s", url, exc)
            if 500 <= exc.response.status_code < 600 and attempt < max_retries:
                await asyncio.sleep(backoff_factor * attempt)
                continue
            return None
        except (httpx.TransportError, asyncio.TimeoutError) as exc:
            logging.warning("network error for %s: %s", url, exc)
        except Exception:
            logging.exception("unexpected error scraping %s", url)
            return None
        if attempt < max_retries:
            await asyncio.sleep(backoff_factor * attempt)
    logging.error("failed to fetch %s after %s attempts", url, max_retries)
    return None


def normalize_chunks(url: str, chunks: Iterable[str]) -> List[ChunkRecord]:
    normalized: List[ChunkRecord] = []
    for index, chunk in enumerate(chunks):
        chunk_length = len(chunk)
        metadata = {
            "word_count": len(chunk.split()),
            "chunk_id": index,
            "source_url": url,
        }
        normalized.append(
            ChunkRecord(
                source_url=url,
                chunk_index=index,
                chunk_text=chunk,
                length=chunk_length,
                metadata=metadata,
            )
        )
    return normalized


async def process_url(
    url: str, client: httpx.AsyncClient, splitter: RecursiveCharacterTextSplitter
) -> List[ChunkRecord]:
    html = await fetch_with_retries(client, url)
    if not html:
        return []
    clean_text = clean_html(html)
    if not clean_text:
        logging.info("no text extracted from %s", url)
        return []
    text_chunks = splitter.split_text(clean_text)
    logging.info("%s produced %s chunks", url, len(text_chunks))
    return normalize_chunks(url, text_chunks)


async def ensure_table(pool: asyncpg.Pool) -> None:
    await pool.execute(
        """
        CREATE TABLE IF NOT EXISTS web_chunks (
            id SERIAL PRIMARY KEY,
            source_url TEXT NOT NULL,
            chunk_index INTEGER NOT NULL,
            content TEXT NOT NULL,
            length INTEGER NOT NULL,
            metadata JSONB NOT NULL
        )
        """
    )


async def persist_chunks(pool: asyncpg.Pool, chunk_records: List[ChunkRecord]) -> None:
    if not chunk_records:
        return
    parameters = [
        (
            record.source_url,
            record.chunk_index,
            record.chunk_text,
            record.length,
            json.dumps(record.metadata),
        )
        for record in chunk_records
    ]
    await pool.executemany(
        "INSERT INTO web_chunks (source_url, chunk_index, content, length, metadata) VALUES ($1, $2, $3, $4, $5)",
        parameters,
    )


async def scrape_urls(urls: Iterable[str], concurrency: int = CONCURRENCY) -> None:
    dsn = os.getenv("POSTGRES_DSN", "postgresql:///scraping_practice")
    splitter = build_splitter()
    async with httpx.AsyncClient(headers=DEFAULT_HEADERS) as client:
        pool = await asyncpg.create_pool(dsn)
        await ensure_table(pool)
        semaphore = asyncio.Semaphore(concurrency)

        async def guarded(url: str) -> List[ChunkRecord]:
            async with semaphore:
                try:
                    return await process_url(url, client, splitter)
                except Exception:  # pragma: no cover
                    logging.exception("error processing %s", url)
                    return []

        tasks = [asyncio.create_task(guarded(url)) for url in urls]
        all_chunks: List[ChunkRecord] = []
        for task in asyncio.as_completed(tasks):
            chunks = await task
            if chunks:
                all_chunks.extend(chunks)
        await persist_chunks(pool, all_chunks)
        await pool.close()


async def main() -> None:
    urls_env = os.getenv("SCRAPING_URLS")
    if urls_env:
        urls = [url.strip() for url in urls_env.split(",") if url.strip()]
    else:
        urls = [
            "https://example.com",
        ]
    if not urls:
        logging.error("no URLs provided to scrape")
        return
    await scrape_urls(urls)


if __name__ == "__main__":
    asyncio.run(main())
