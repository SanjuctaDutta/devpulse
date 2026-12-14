"""Stage 4: LLM clients and the batch-enrichment routine.

Two clients share one interface — `label_batch(prompt) -> str`:
  * GeminiClient  — calls the Gemini REST API with only the standard library.
  * KeywordClient — free, offline stand-in that returns the same JSON shape.

`enrich_batch` adds what production needs around the raw call: a cache, retries
with exponential backoff, and per-post failure handling.
"""

import json
import os
import time
import urllib.error
import urllib.request
from collections import OrderedDict

from core.enrichment import (
    InvalidLLMResponse,
    build_prompt,
    cache_key,
    enrich_record,
    keyword_label,
    parse_response,
)

GEMINI_URL = "https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"


class TransientLLMError(RuntimeError):
    """Rate limit, timeout or server error — worth retrying."""


class GeminiClient:
    """Minimal Gemini API client. The key comes from the GEMINI_API_KEY env var.

    In production the key is stored in Secret Manager and injected as an
    environment variable — it never appears in code or in the repository.
    """

    def __init__(self, model="gemini-2.0-flash", api_key=None, timeout=60):
        self.model = model
        self.api_key = api_key or os.environ.get("GEMINI_API_KEY")
        if not self.api_key:
            raise ValueError("GEMINI_API_KEY is not set")
        self.timeout = timeout

    @property
    def name(self):
        return self.model

    def label_batch(self, prompt):
        body = json.dumps({
            "contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {"temperature": 0.1, "responseMimeType": "application/json"},
        }).encode("utf-8")
        request = urllib.request.Request(
            GEMINI_URL.format(model=self.model),
            data=body,
            headers={"Content-Type": "application/json", "x-goog-api-key": self.api_key},
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                payload = json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as err:
            if err.code in (429, 500, 502, 503, 504):
                raise TransientLLMError(f"HTTP {err.code}") from err
            raise
        except (urllib.error.URLError, TimeoutError) as err:
            raise TransientLLMError(str(err)) from err
        try:
            return payload["candidates"][0]["content"]["parts"][0]["text"]
        except (KeyError, IndexError) as err:
            raise InvalidLLMResponse("unexpected Gemini response shape") from err


class KeywordClient:
    """Offline client: answers the same prompt format using keyword rules."""

    name = "keyword-fallback"

    def label_batch(self, prompt):
        posts = prompt.split("### POST ")[1:]
        labels = []
        for chunk in posts:
            index_text, _, text = chunk.partition("\n")
            label = keyword_label(text)
            label["index"] = int(index_text.strip())
            labels.append(label)
        return json.dumps(labels)


class LRUCache:
    """Small in-memory cache: text hash -> label. One per worker process."""

    def __init__(self, max_items=50_000):
        self.max_items = max_items
        self._items = OrderedDict()

    def get(self, key):
        if key in self._items:
            self._items.move_to_end(key)
            return self._items[key]
        return None

    def put(self, key, value):
        self._items[key] = value
        self._items.move_to_end(key)
        if len(self._items) > self.max_items:
            self._items.popitem(last=False)


def call_with_retries(client, prompt, attempts=4, base_delay=2.0, sleep=time.sleep):
    """Retry transient failures with exponential backoff: 2 s, 4 s, 8 s..."""
    for attempt in range(attempts):
        try:
            return client.label_batch(prompt)
        except TransientLLMError:
            if attempt == attempts - 1:
                raise
            sleep(base_delay * (2 ** attempt))
    raise RuntimeError("unreachable")


def enrich_batch(records, client, cache, sleep=time.sleep):
    """Label a batch of records.

    Returns (enriched_rows, failures) where failures is a list of
    (record, error_message) pairs destined for the dead-letter table.
    Cached posts skip the API call entirely.
    """
    labels = [None] * len(records)
    keys = [cache_key(r["text"]) for r in records]
    missing = []
    for i, key in enumerate(keys):
        cached = cache.get(key)
        if cached is not None:
            labels[i] = cached
        else:
            missing.append(i)

    failures = []
    if missing:
        to_label = [records[i] for i in missing]
        try:
            raw = call_with_retries(client, build_prompt(to_label), sleep=sleep)
            fresh = parse_response(raw, len(to_label))
        except (InvalidLLMResponse, TransientLLMError) as err:
            fresh = [None] * len(to_label)
            failures.extend((records[i], f"llm: {err}") for i in missing)
            missing = []
        for position, i in enumerate(missing):
            if fresh[position] is None:
                failures.append((records[i], "llm: no valid label for this post"))
            else:
                labels[i] = fresh[position]
                cache.put(keys[i], fresh[position])

    enriched = [
        enrich_record(record, label, client.name)
        for record, label in zip(records, labels)
        if label is not None
    ]
    return enriched, failures
