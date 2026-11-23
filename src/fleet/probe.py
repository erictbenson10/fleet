"""Cheap liveness probes: one token from the model plane, and disk headroom.

Admission never grants on a probe it could not run — `probe_model` returns
False for a reachable-but-broken endpoint and *raises* when the call itself
could not be made. `admit.probe_ok_cached` catches that, records a truthful
failed probe, and withholds: the raise tells admission "we do not know", and
the record keeps an offline plane to one probe per interval (fleet#359).
"""

from __future__ import annotations

import logging
import shutil
from pathlib import Path

import httpx

from fleet.model import ModelRef

log = logging.getLogger("fleet.probe")

PROBE_TIMEOUT_S = 30.0


def completions_url(endpoint: str) -> str:
    """Normalize a base URL to an OpenAI-compatible chat-completions URL."""
    base = endpoint.rstrip("/")
    if base.endswith("/chat/completions"):
        return base
    if base.endswith("/v1"):
        return f"{base}/chat/completions"
    return f"{base}/v1/chat/completions"


async def probe_model(
    model: ModelRef,
    *,
    timeout_s: float = PROBE_TIMEOUT_S,
    api_key: str | None = None,
    client: httpx.AsyncClient | None = None,
) -> bool:
    """One-token completion against `model.endpoint` for `model.served_name`.

    The body carries the **served** name, not the ledger row name: a
    per-deployment row (`Qwen3.8-27B-FP8@a`) is a fleet-side key that vLLM has
    never heard of, and sending it makes every deployment of a healthy group
    probe as a 404.

    True only on a 2xx with a body that parses. A 4xx/5xx is a definite "no"
    (False); a transport error propagates so `admit` records a truthful failed
    probe and withholds rather than guessing.
    """
    url = completions_url(model.endpoint)
    served = model.served_name
    payload = {
        "model": served,
        "messages": [{"role": "user", "content": "ping"}],
        "max_tokens": 1,
        "temperature": 0,
        "stream": False,
    }
    headers = {"Authorization": f"Bearer {api_key}"} if api_key else {}
    owned = client is None
    http = client or httpx.AsyncClient(timeout=timeout_s)
    try:
        resp = await http.post(url, json=payload, headers=headers, timeout=timeout_s)
    finally:
        if owned:
            await http.aclose()
    if resp.status_code >= 400:
        log.warning("probe %s (model=%s) -> HTTP %s", model.name, served, resp.status_code)
        return False
    try:
        body = resp.json()
    except ValueError:
        log.warning("probe %s (model=%s) -> non-JSON body", model.name, served)
        return False
    return bool(body.get("choices") is not None or body.get("id"))


def disk_usage_fraction(path: str | Path = "/") -> float:
    """Used fraction (0..1) of the filesystem holding `path`.

    Walks up to the nearest existing parent, so probing a workdir that has not
    been created yet still measures the right filesystem.
    """
    p = Path(path)
    while not p.exists():
        if p.parent == p:
            raise FileNotFoundError(f"no existing parent for {path}")
        p = p.parent
    usage = shutil.disk_usage(p)
    if usage.total <= 0:
        raise OSError(f"filesystem for {p} reports zero total bytes")
    return usage.used / usage.total


__all__ = ["PROBE_TIMEOUT_S", "completions_url", "disk_usage_fraction", "probe_model"]
