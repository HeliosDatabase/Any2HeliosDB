"""Stdlib REST clients for Ollama and OpenAI-compatible chat completion APIs."""
from __future__ import annotations

import json
import re
import urllib.error
import urllib.request
from typing import TYPE_CHECKING, Any, Callable, Dict, Optional, Protocol

from ..errors import Any2HeliosError, ConfigError

if TYPE_CHECKING:  # pragma: no cover - typing only
    from ..config.model import LlmConfig

_FENCE_RE = re.compile(r"```(?:sql|plpgsql|pgsql)?\s*\n(.*?)```", re.IGNORECASE | re.DOTALL)


class LLMError(Any2HeliosError):
    """Raised when an LLM backend request fails or returns an invalid payload."""


class LLMBackend(Protocol):
    """Minimal chat-completion interface consumed by the procedural adapter."""

    def complete(self, system_prompt: str, user_prompt: str) -> str:
        ...


def extract_sql_block(text: str) -> str:
    """Strip Markdown fences if the model wrapped its SQL response."""
    raw = (text or "").strip()
    m = _FENCE_RE.search(raw)
    if m:
        return m.group(1).strip()
    return raw


class CallableLLMBackend:
    """Adapter wrapping a Python callable (useful for tests and custom integrations)."""

    def __init__(self, fn: Callable[[str, str], str]) -> None:
        self._fn = fn

    def complete(self, system_prompt: str, user_prompt: str) -> str:
        return self._fn(system_prompt, user_prompt)


class _HttpJsonMixin:
    def _post_json(
        self,
        url: str,
        body: Dict[str, Any],
        headers: Dict[str, str],
        timeout: int,
    ) -> Dict[str, Any]:
        req = urllib.request.Request(
            url,
            data=json.dumps(body).encode("utf-8"),
            headers={"Content-Type": "application/json", "Accept": "application/json", **headers},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
                parsed = json.loads(raw) if raw.strip() else {}
                return parsed if isinstance(parsed, dict) else {}
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="replace")
            raise LLMError("LLM endpoint {} returned HTTP {}: {}".format(url, exc.code, detail)) from exc
        except urllib.error.URLError as exc:
            raise LLMError("failed to reach LLM endpoint {}: {}".format(url, exc.reason)) from exc


class OllamaBackend(_HttpJsonMixin):
    """Client for local/remote Ollama ``/api/chat``."""

    def __init__(
        self,
        base_url: str = "http://127.0.0.1:11434",
        model: str = "qwen2.5-coder:7b",
        timeout_sec: int = 60,
        temperature: float = 0.1,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.model = model
        self.timeout_sec = max(1, int(timeout_sec))
        self.temperature = float(temperature)

    def complete(self, system_prompt: str, user_prompt: str) -> str:
        payload = {
            "model": self.model,
            "stream": False,
            "options": {"temperature": self.temperature},
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
        }
        res = self._post_json(self.base_url + "/api/chat", payload, {}, self.timeout_sec)
        msg = res.get("message")
        if isinstance(msg, dict) and isinstance(msg.get("content"), str):
            return msg["content"]
        if isinstance(res.get("response"), str):
            return res["response"]
        raise LLMError("unexpected Ollama response payload: {!r}".format(res))


class OpenAIBackend(_HttpJsonMixin):
    """Client for OpenAI-compatible ``/v1/chat/completions`` endpoints."""

    def __init__(
        self,
        base_url: str = "https://api.openai.com",
        model: str = "gpt-4o-mini",
        api_key: Optional[str] = None,
        timeout_sec: int = 60,
        temperature: float = 0.1,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.model = model
        self.api_key = api_key
        self.timeout_sec = max(1, int(timeout_sec))
        self.temperature = float(temperature)

    def complete(self, system_prompt: str, user_prompt: str) -> str:
        endpoint = (
            self.base_url
            if self.base_url.endswith("/v1/chat/completions")
            else self.base_url + ("/chat/completions" if self.base_url.endswith("/v1") else "/v1/chat/completions")
        )
        headers: Dict[str, str] = {}
        if self.api_key:
            headers["Authorization"] = "Bearer {}".format(self.api_key)
        payload = {
            "model": self.model,
            "temperature": self.temperature,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
        }
        res = self._post_json(endpoint, payload, headers, self.timeout_sec)
        choices = res.get("choices")
        if isinstance(choices, list) and choices:
            msg = choices[0].get("message") if isinstance(choices[0], dict) else None
            if isinstance(msg, dict) and isinstance(msg.get("content"), str):
                return msg["content"]
        raise LLMError("unexpected OpenAI-compatible response payload: {!r}".format(res))


def build_llm_backend(cfg: "LlmConfig") -> LLMBackend:
    """Instantiate an :class:`LLMBackend` from ``[llm]`` configuration."""
    provider = (cfg.provider or "ollama").strip().lower()
    if provider == "ollama":
        return OllamaBackend(
            base_url=cfg.base_url,
            model=cfg.model,
            timeout_sec=cfg.timeout_sec,
            temperature=cfg.temperature,
        )
    if provider == "openai":
        return OpenAIBackend(
            base_url=cfg.base_url or "https://api.openai.com",
            model=cfg.model,
            api_key=cfg.resolved_api_key(),
            timeout_sec=cfg.timeout_sec,
            temperature=cfg.temperature,
        )
    raise ConfigError("unsupported [llm] provider {!r}".format(cfg.provider))
