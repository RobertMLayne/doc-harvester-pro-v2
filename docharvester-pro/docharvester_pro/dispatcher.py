# filename: docharvester_pro/dispatcher.py
"""Route each URL to the correct fetch path."""
from __future__ import annotations
import aiohttp, asyncio, mimetypes, pathlib, re
from typing import AsyncIterator, NamedTuple, Sequence
# BeautifulSoup and SoupStrainer are imported inside _worker for efficiency
from .logger import log, Phase

_FILE_RE = re.compile(r"^(file://)?[A-Za-z]:[/\\\\]|^/")

class Job(NamedTuple):
    url: str
    content: str

# ------------------------- Heuristic ------------------------------------------------ #
def _looks_heavy(html: str) -> bool:
    scripts = html.count("<script")
    return scripts > 10 or ("webpack" in html)  # naïve but works well

async def dispatch(
    urls: Sequence[str], snapshot: bool, no_render: bool, concurrency: int
) -> AsyncIterator[Job]:
    deduped = dict.fromkeys(urls)  # preserves order
    sem = asyncio.Semaphore(concurrency)

    async def _worker(raw: str) -> Job:
        async with sem:
            if snapshot or _FILE_RE.match(raw):
                content = pathlib.Path(raw.replace("file://", "")).read_text(
                    encoding="utf-8"
                )
                log(raw, Phase.FETCH, "ok", "opened_local")
                return Job(raw, content)

            async with aiohttp.ClientSession() as sess:
                async with sess.get(raw, timeout=aiohttp.ClientTimeout(total=30)) as resp:
                    html = await resp.text()

            if no_render or not _looks_heavy(html):
                # parse <main> early for speed
                from bs4 import BeautifulSoup
                from bs4.filter import SoupStrainer
                soup = BeautifulSoup(
                    html, "html.parser", parse_only=SoupStrainer("main")
                )
                return Job(raw, str(soup or html))

            # heavy → schedule for Playwright
            from .html_render import render  # local import to avoid heavy deps at import‑time

            rendered = await render(raw)
            return Job(raw, rendered)

    for coro in asyncio.as_completed(map(_worker, deduped)):
        yield await coro
