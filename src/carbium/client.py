"""The clients: Carbium (blocking) and AsyncCarbium. Each served method is a typed call; rpc() takes one by name."""
from __future__ import annotations

from typing import Any, Callable, Sequence

import httpx

from ._gen import METHODS, AsyncRpcMethods, RpcMethods
from .errors import CarbiumError
from .transport import DEFAULT_ENDPOINT, AsyncTransport, Call, Transport


def _served(method: str) -> None:
    if method not in METHODS:
        raise CarbiumError("request", f"{method} is not a method the services serve", code=-32601, method=method)


class Carbium(RpcMethods):
    """A blocking client for services.carbium.sh. The key is sent in the x-api-key header and never in a URL."""

    def __init__(self, api_key: str | None = None, *, endpoint: str = DEFAULT_ENDPOINT, timeout: float = 100.0, max_attempts: int | None = None,
                 retry: bool = True, max_hint_ms: int = 30000, http_client: httpx.Client | None = None, _jitter: Callable[[], float] | None = None) -> None:
        self._transport = Transport(api_key, endpoint, timeout=timeout, max_attempts=max_attempts, retry=retry, max_hint_ms=max_hint_ms, jitter=_jitter, client=http_client)

    def _call(self, method: str, params: Any) -> Any:
        return self._transport.call(method, params)

    def rpc(self, method: str, params: Any = None) -> Any:
        """Calls a served method by its wire name, with params as the service takes them."""
        _served(method)
        return self._transport.call(method, params)

    def batch(self, calls: Sequence[Call]) -> list[dict[str, Any]]:
        """Sends up to 100 (method, params) calls in one request. Each entry comes back as {"ok", "result"} or {"ok", "error"}."""
        return self._transport.batch(calls)

    def close(self) -> None:
        self._transport.close()

    def __enter__(self) -> "Carbium":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def __repr__(self) -> str:
        return f"Carbium(endpoint={self._transport.endpoint!r})"


class AsyncCarbium(AsyncRpcMethods):
    """The same client for asyncio."""

    def __init__(self, api_key: str | None = None, *, endpoint: str = DEFAULT_ENDPOINT, timeout: float = 100.0, max_attempts: int | None = None,
                 retry: bool = True, max_hint_ms: int = 30000, http_client: httpx.AsyncClient | None = None, _jitter: Callable[[], float] | None = None) -> None:
        self._transport = AsyncTransport(api_key, endpoint, timeout=timeout, max_attempts=max_attempts, retry=retry, max_hint_ms=max_hint_ms, jitter=_jitter, client=http_client)

    async def _call(self, method: str, params: Any) -> Any:
        return await self._transport.call(method, params)

    async def rpc(self, method: str, params: Any = None) -> Any:
        _served(method)
        return await self._transport.call(method, params)

    async def batch(self, calls: Sequence[Call]) -> list[dict[str, Any]]:
        return await self._transport.batch(calls)

    async def aclose(self) -> None:
        await self._transport.aclose()

    async def __aenter__(self) -> "AsyncCarbium":
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.aclose()

    def __repr__(self) -> str:
        return f"AsyncCarbium(endpoint={self._transport.endpoint!r})"
