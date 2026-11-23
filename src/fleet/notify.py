"""ntfy notifications — a stub in this pass.

Phase 1 ships the call sites, not the noise: unless `ntfy.enabled` is true in
config, every notification is logged at INFO exactly as it would be sent and no
HTTP request is made. Turning alerts on is then one config line, and the log
already proves what would have fired.
"""

from __future__ import annotations

import logging
from typing import Any

import httpx

from fleet.config import Config, NtfyConfig

log = logging.getLogger("fleet.notify")

SEND_TIMEOUT_S = 10.0


class Notifier:
    """Sends (or, disabled, narrates) ntfy messages."""

    def __init__(self, cfg: Config | NtfyConfig | None = None, *, client: httpx.AsyncClient | None = None) -> None:
        if isinstance(cfg, Config):
            self.cfg = cfg.ntfy
        else:
            self.cfg = cfg or NtfyConfig()
        self._client = client

    @property
    def enabled(self) -> bool:
        return bool(self.cfg.enabled)

    async def send(
        self,
        topic: str,
        message: str,
        *,
        title: str | None = None,
        priority: int | None = None,
        tags: list[str] | None = None,
    ) -> bool:
        """Post to `topic`. Returns True when something was actually sent."""
        headers: dict[str, str] = {}
        if title:
            headers["Title"] = title
        if priority is not None:
            headers["Priority"] = str(priority)
        if tags:
            headers["Tags"] = ",".join(tags)

        if not self.enabled:
            log.info("ntfy (disabled) topic=%s title=%r msg=%r tags=%s", topic, title, message, tags or [])
            return False

        url = f"{self.cfg.url.rstrip('/')}/{topic}"
        owned = self._client is None
        client = self._client or httpx.AsyncClient(timeout=SEND_TIMEOUT_S)
        try:
            resp = await client.post(url, content=message.encode(), headers=headers, timeout=SEND_TIMEOUT_S)
            resp.raise_for_status()
        except Exception as exc:  # noqa: BLE001 - a failed alert must never take the daemon down
            log.warning("ntfy post failed topic=%s: %s", topic, exc)
            return False
        finally:
            if owned:
                await client.aclose()
        log.info("ntfy sent topic=%s title=%r", topic, title)
        return True

    async def alert(self, message: str, *, title: str | None = None, **kw: Any) -> bool:
        """Operational alerts: probe down, queue stalled, infra storm, budget burn, disk."""
        return await self.send(self.cfg.topic_alerts, message, title=title or "fleet alert", **kw)

    async def question(self, message: str, *, title: str | None = None, **kw: Any) -> bool:
        """A question that reached the human hop; re-pinged at TTL."""
        return await self.send(self.cfg.topic_questions, message, title=title or "fleet question", **kw)


__all__ = ["SEND_TIMEOUT_S", "Notifier"]
