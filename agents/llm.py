import hashlib
import json
import logging
import os
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

log = logging.getLogger("agents.llm")

MODEL = os.getenv("AGENT_MODEL", "claude-opus-5")
EFFORT = os.getenv("AGENT_EFFORT", "high")
CACHE_DIR = Path(os.getenv("AGENT_CACHE_DIR", ".agent_cache"))

PRICE_PER_MTOK = {
    "claude-opus-5": (5.0, 25.0),
    "claude-sonnet-5": (3.0, 15.0),
    "claude-haiku-4-5": (1.0, 5.0),
}


class Usage:
    def __init__(self) -> None:
        self.input_tokens = 0
        self.output_tokens = 0
        self.cache_read = 0
        self.cache_write = 0
        self.calls = 0
        self.cache_hits = 0
        self.latency_ms = 0

    @property
    def cost_usd(self) -> float:
        cin, cout = PRICE_PER_MTOK.get(MODEL, (5.0, 25.0))
        billed_in = self.input_tokens + self.cache_write * 1.25 + self.cache_read * 0.1
        return (billed_in * cin + self.output_tokens * cout) / 1_000_000

    def summary(self) -> Dict[str, Any]:
        return {
            "model": MODEL,
            "llm_calls": self.calls,
            "cache_hits": self.cache_hits,
            "input_tokens": self.input_tokens,
            "output_tokens": self.output_tokens,
            "cache_read_tokens": self.cache_read,
            "cost_usd": round(self.cost_usd, 4),
            "latency_ms": self.latency_ms,
        }


class LLM:
    def __init__(self, prompt_version: str = "v1") -> None:
        self.prompt_version = prompt_version
        self.usage = Usage()
        self._client = None
        CACHE_DIR.mkdir(parents=True, exist_ok=True)

    @property
    def client(self):
        if self._client is None:
            import anthropic

            self._client = anthropic.Anthropic()
        return self._client

    def _cache_path(self, key: str) -> Path:
        return CACHE_DIR / f"{key}.json"

    def _key(self, system: str, user: str, schema: Dict[str, Any]) -> str:
        blob = json.dumps(
            [MODEL, self.prompt_version, system, user, schema], sort_keys=True
        ).encode()
        return hashlib.sha256(blob).hexdigest()[:32]

    def json(
        self,
        system: str,
        user: str,
        schema: Dict[str, Any],
        max_tokens: int = 16000,
        effort: Optional[str] = None,
    ) -> Dict[str, Any]:
        key = self._key(system, user, schema)
        path = self._cache_path(key)
        if path.exists():
            self.usage.cache_hits += 1
            return json.loads(path.read_text())

        t0 = time.perf_counter()
        response = self.client.messages.create(
            model=MODEL,
            max_tokens=max_tokens,
            output_config={
                "effort": effort or EFFORT,
                "format": {"type": "json_schema", "schema": schema},
            },
            system=[{"type": "text", "text": system, "cache_control": {"type": "ephemeral"}}],
            messages=[{"role": "user", "content": user}],
        )
        self.usage.latency_ms += int((time.perf_counter() - t0) * 1000)
        self.usage.calls += 1
        u = response.usage
        self.usage.input_tokens += u.input_tokens
        self.usage.output_tokens += u.output_tokens
        self.usage.cache_read += getattr(u, "cache_read_input_tokens", 0) or 0
        self.usage.cache_write += getattr(u, "cache_creation_input_tokens", 0) or 0

        if response.stop_reason == "refusal":
            raise RuntimeError(f"model refused: {response.stop_details}")

        text = next(b.text for b in response.content if b.type == "text")
        result = json.loads(text)
        path.write_text(json.dumps(result, indent=2))
        return result

    def json_batch(
        self,
        system: str,
        users: List[str],
        schema: Dict[str, Any],
        max_tokens: int = 8000,
    ) -> List[Dict[str, Any]]:
        pending, results = [], {}
        for i, user in enumerate(users):
            path = self._cache_path(self._key(system, user, schema))
            if path.exists():
                self.usage.cache_hits += 1
                results[i] = json.loads(path.read_text())
            else:
                pending.append((i, user))

        if not pending:
            return [results[i] for i in range(len(users))]

        log.info("batch: %s/%s cached, submitting %s", len(results), len(users), len(pending))
        from anthropic.types.message_create_params import MessageCreateParamsNonStreaming
        from anthropic.types.messages.batch_create_params import Request

        batch = self.client.messages.batches.create(
            requests=[
                Request(
                    custom_id=f"req-{i}",
                    params=MessageCreateParamsNonStreaming(
                        model=MODEL,
                        max_tokens=max_tokens,
                        output_config={
                            "effort": "medium",
                            "format": {"type": "json_schema", "schema": schema},
                        },
                        system=[
                            {"type": "text", "text": system, "cache_control": {"type": "ephemeral"}}
                        ],
                        messages=[{"role": "user", "content": user}],
                    ),
                )
                for i, user in pending
            ]
        )
        log.info("batch %s submitted", batch.id)

        while True:
            status = self.client.messages.batches.retrieve(batch.id)
            if status.processing_status == "ended":
                break
            time.sleep(20)

        by_user = dict(pending)
        for item in self.client.messages.batches.results(batch.id):
            idx = int(item.custom_id.split("-")[1])
            if item.result.type != "succeeded":
                log.warning("batch item %s failed: %s", idx, item.result.type)
                results[idx] = {}
                continue
            msg = item.result.message
            self.usage.calls += 1
            self.usage.input_tokens += msg.usage.input_tokens
            self.usage.output_tokens += msg.usage.output_tokens
            text = next(b.text for b in msg.content if b.type == "text")
            parsed = json.loads(text)
            results[idx] = parsed
            self._cache_path(self._key(system, by_user[idx], schema)).write_text(
                json.dumps(parsed, indent=2)
            )

        return [results.get(i, {}) for i in range(len(users))]
