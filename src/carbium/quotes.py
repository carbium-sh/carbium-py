"""Carbon Quotes: quote, swap, prices and health over gRPC on services.carbium.sh:2053, under the same clients.
carbon_quotes() is an httpx client for Carbium(http_client=...), async_carbon_quotes() one for AsyncCarbium: a call that
fits the contract goes over gRPC and comes back as the HTTP answer the JSON-RPC door gives, and everything else goes
over HTTP unchanged, so methods, answers, errors and retries stay as they are. It needs the quotes extra,
pip install 'carbium[quotes]'; importing this module does not load gRPC."""
from __future__ import annotations

import asyncio
import base64
import json
import os
import re
import ssl
import threading
from pathlib import Path
from typing import Any, Callable, NamedTuple
from urllib.request import getproxies, proxy_bypass

import httpx

from ._http import checked
from .errors import CarbiumError

DEFAULT_ENDPOINT = "https://services.carbium.sh:2053"
MAX_MESSAGE = 64 * 2**20  # the whole price table is one message
PING_AFTER_MS = 30_000  # a call that hears nothing this long asks whether the connection still lives
PING_TIMEOUT_MS = 10_000  # and drops it when no answer comes: the call failed, the next attempt connects again
_HOST = "services.carbium.sh"
_U64 = 2**64 - 1
_EXTRA = "Carbon Quotes needs the quotes extra: pip install 'carbium[quotes]'"


def _modules() -> tuple[Any, Any]:
    """gRPC and the generated messages, loaded on first use."""
    try:
        import grpc
        import grpc.aio

        from ._quotes import quotes_pb2
    except Exception as e:
        if isinstance(e, ModuleNotFoundError) and (e.name or "").split(".")[0] in ("grpc", "google"):
            failure = CarbiumError("request", f"{_EXTRA} ({type(e).__name__})")  # the extra is not installed
        else:  # installed, but refused: a protobuf or grpcio version the generated code does not take, say
            failure = CarbiumError("request", f"Carbon Quotes could not load: {type(e).__name__}: {e}")
    else:
        return grpc, quotes_pb2
    raise failure


def _roots() -> bytes:
    """The certificates httpx trusts, SSL_CERT_FILE and SSL_CERT_DIR included."""
    roots = "".join(ssl.DER_cert_to_PEM_cert(cert) for cert in httpx.create_ssl_context().get_ca_certs(binary_form=True))
    if not roots:  # a directory is read during a handshake only, so its context lists none
        files = (file for folder in os.environ.get("SSL_CERT_DIR", "").split(os.pathsep) if folder for file in Path(folder).glob("*") if file.is_file() and os.access(file, os.R_OK))
        roots = "\n".join(text for file in files if "BEGIN CERTIFICATE" in (text := file.read_text(errors="replace")))
    if not roots:
        raise CarbiumError("request", "there is no certificate to trust: SSL_CERT_DIR names a directory that holds none")
    return roots.encode()


# Which calls fit the contract. A call that does not is sent over HTTP, where the service refuses it in its own words.
def _text(value: Any) -> bool:
    return isinstance(value, str) and value != ""


def _texts(value: Any) -> bool:
    return isinstance(value, list) and value != [] and all(isinstance(item, str) for item in value)


def _whole(low: int, high: int) -> Callable[[Any], bool]:
    return lambda value: type(value) is int and low <= value <= high  # a bool is an int to isinstance


def _digits(low: int, high: int) -> Callable[[Any], bool]:
    """A whole number, or text of its digits: amount_in and integrator_fee_bps are published as either."""
    fits = _whole(low, high)
    return lambda value: fits(int(value) if isinstance(value, str) and re.fullmatch(r"0|[1-9][0-9]{0,19}", value) else value)


_PARAMS: dict[str, dict[str, tuple[str, Callable[[Any], bool]]]] = {  # by method: each JSON-RPC name with its field
    "quote": {
        "src_mint": ("src_mint", _text), "dst_mint": ("dst_mint", _text), "amount_in": ("amount_in", _digits(1, _U64)),
        "slippage_bps": ("slippage_bps", _whole(0, 5000)), "dex": ("dex", lambda value: isinstance(value, str) or _texts(value)),
        "txVersion": ("tx_version", _whole(0, 1)), "swapTag": ("swap_tag", _whole(0, 1)), "maxAccounts": ("max_accounts", _whole(0, _U64)),
        "integrator_fee_bps": ("integrator_fee_bps", _digits(0, 5000)), "integrator_fee_account": ("integrator_fee_account", _text),
        "user_pubkey": ("user_pubkey", _text), "usd": ("usd", lambda value: isinstance(value, bool)), "xmm": ("xmm", _whole(0, 1)),
    },
    "swap": {
        "quote_id": ("quote_id", _text), "user_pubkey": ("user_pubkey", _text), "fee_payer": ("fee_payer", _text),
        "compute_unit_price_micro_lamports": ("compute_unit_price_micro_lamports", _whole(0, 300_000)),
    },
    "prices": {"mints": ("mints", _texts)},
    "health": {},
}
_NEEDED = {"quote": {"src_mint", "dst_mint", "amount_in", "slippage_bps"}, "swap": {"quote_id", "user_pubkey"}}


def _fields(call: Any) -> dict[str, Any] | None:
    """The message fields of a JSON-RPC call that fits the contract exactly, None for any other body."""
    if not isinstance(call, dict) or call.keys() - {"params"} != {"jsonrpc", "id", "method"} or call["jsonrpc"] != "2.0":
        return None
    method, params = call["method"], call.get("params", {})
    if not isinstance(method, str) or method not in _PARAMS:
        return None
    if isinstance(params, list) and len(params) == 1:
        params = params[0]
    known = _PARAMS[method]
    if not isinstance(params, dict) or not _NEEDED.get(method, set()) <= params.keys() <= known.keys():
        return None
    if not all(known[name][1](value) for name, value in params.items()):
        return None
    fields = {known[name][0]: value for name, value in params.items()}
    for name in ("amount_in", "integrator_fee_bps"):
        if name in fields:
            fields[name] = int(fields[name])
    if isinstance(fields.get("dex"), str):
        fields["dex"] = [fields["dex"]]
    return fields


# The 64-bit fields that are numbers in the JSON answer; every other one is an amount, in decimal text.
_COUNTS = {"last_valid_block_height", "built_unix", "priced", "stale", "noroute", "total", "table_age_secs"}


def _plain(message: Any) -> dict[str, Any]:
    """A message as a dict by its JSON names. A field that can be unset is left out when it is; a zero is not unset."""
    out: dict[str, Any] = {}
    for field in message.DESCRIPTOR.fields:
        if field.has_presence and not message.HasField(field.name):
            continue
        value = getattr(message, field.name)
        if field.is_repeated:
            value = [_plain(item) if field.message_type else item for item in value]
        elif field.message_type:
            value = _plain(value)
        elif field.type == field.TYPE_UINT64 and field.name not in _COUNTS:
            value = str(value)
        elif field.type == field.TYPE_BYTES:
            value = base64.b64encode(value).decode()
        out[field.camelcase_name] = value
    return out


def _result(method: str, message: Any, usd: bool) -> dict[str, Any]:
    """The JSON-RPC result a call's answer stands for."""
    result = _plain(message)
    if method == "quote":
        for flag in ("partial", "usdUnavailable"):
            if not result[flag]:
                del result[flag]
        for side in ("srcAmountUsd", "dstAmountUsd"):
            value = result.pop(side, None)
            if usd and "usdUnavailable" not in result:
                result[side] = value  # None: that side has no market price
    elif method == "swap":
        result.setdefault("rentLamports", None)
    elif method == "prices":  # the door writes a whole tvl with no point
        result["rows"] = [[row["mint"], row.get("priceUsd"), int(tvl) if (tvl := row["tvlUsd"]).is_integer() else tvl, row["quoteMint"]] for row in result["rows"]]
    elif method == "health":
        result["quote_refusal_ratio"] = result.pop("quoteRefusalRatio")
    return result


# What a status that carries no QuoteError is as an HTTP status. Any other one is no answer, RESOURCE_EXHAUSTED too: a
# connection reset with ENHANCE_YOUR_CALM reads as it.
_STATUS = {"UNAUTHENTICATED": 401, "PERMISSION_DENIED": 403, "INVALID_ARGUMENT": 400, "UNIMPLEMENTED": 501, "OUT_OF_RANGE": 413}


class _Asked(NamedTuple):
    request: httpx.Request
    id: Any
    method: str
    message: Any
    path: str
    reads: Callable[[bytes], Any]
    metadata: tuple[tuple[str, str], ...]
    timeout: float | None

    def respond(self, status: int, body: dict[str, Any], headers: dict[str, str]) -> httpx.Response:
        content = json.dumps({"jsonrpc": "2.0", "id": self.id, **body}).encode()
        return httpx.Response(status, headers={"content-type": "application/json", **headers}, content=content, request=self.request)


def _request_id(*metadata: Any) -> dict[str, str]:
    return {key: value for part in metadata for key, value in part or () if key == "x-request-id"}


class _Wire:
    """Everything but the I/O: what goes over gRPC and where to, and the HTTP answer for what comes back."""

    def __init__(self, endpoint: str | None) -> None:
        self.grpc, self.pb = _modules()
        url = checked(DEFAULT_ENDPOINT if endpoint is None else endpoint, "the endpoint")
        if url.raw_path not in (b"", b"/") or url.fragment:
            raise CarbiumError("request", "the endpoint must be https://host:port, or http://host:port for a local server")
        # The channel dials the host that was checked, as parsed, never the text after "://".
        host = f"[{url.host}]" if ":" in url.host else url.host
        self.target = f"dns:///{host}:{url.port or (443 if url.scheme == 'https' else 80)}"
        self.host, self.tls = url.host, url.scheme == "https"
        self.given = endpoint is not None

    def channel(self, kind: Any) -> Any:
        """A channel of grpc or of grpc.aio. It never sends a call again itself, and dials again soon after a failure, as
        the HTTP client does at each attempt. It takes the proxy httpx takes from the environment."""
        options: list[tuple[str, Any]] = [("grpc.max_receive_message_length", MAX_MESSAGE), ("grpc.enable_retries", 0),
                   ("grpc.initial_reconnect_backoff_ms", 100), ("grpc.max_reconnect_backoff_ms", 1000),
                   ("grpc.keepalive_time_ms", PING_AFTER_MS), ("grpc.keepalive_timeout_ms", PING_TIMEOUT_MS),
                   ("grpc.http2.ping_timeout_ms", PING_TIMEOUT_MS),  # grpc 1.85 and 1.86 never start the timer of the line above: 60 s
                   ("grpc.http2.max_pings_without_data", 0)]  # by default the third ping of a silent call waits a minute
        proxies = getproxies()
        proxy = None if proxy_bypass(self.host) else proxies.get("https" if self.tls else "http") or proxies.get("all")
        options.append(("grpc.http_proxy", proxy if "://" in proxy else f"http://{proxy}") if proxy else ("grpc.enable_http_proxy", 0))
        if not self.tls:
            return kind.insecure_channel(self.target, options)
        return kind.secure_channel(self.target, self.grpc.ssl_channel_credentials(_roots()), options)

    def asked(self, request: httpx.Request) -> _Asked | None:
        """The gRPC call for this request, or None when it goes over HTTP. Without an endpoint of its own only calls to
        services.carbium.sh move, so a key given for another host never leaves it."""
        if request.method != "POST" or not (self.given or request.url.host == _HOST):
            return None
        try:
            call = json.loads(request.content)
            fields = _fields(call)
            if fields is None:
                return None
            name = call["method"].capitalize()
            message = getattr(self.pb, f"{name}Request")(**fields)
        except (ValueError, httpx.RequestNotRead):  # not JSON, a text that is not Unicode, or a body sent as a stream
            return None
        metadata = tuple((key, request.headers[key]) for key in ("x-api-key", "solana-client") if key in request.headers)
        return _Asked(request, call["id"], call["method"], message, f"/carbium.quotes.v1.CarbonQuotes/{name}",
                      getattr(self.pb, f"{name}Response").FromString, metadata, request.extensions.get("timeout", {}).get("read"))

    def answer(self, asked: _Asked, message: Any, *metadata: Any) -> httpx.Response:
        usd = asked.method == "quote" and asked.message.usd
        return asked.respond(200, {"result": _result(asked.method, message, usd)}, _request_id(*metadata))

    def refusal(self, asked: _Asked, error: Any) -> httpx.Response:
        """The HTTP answer a failed call stands for; raises httpx's own error when there was none."""
        first, last = error.initial_metadata(), error.trailing_metadata()
        headers = _request_id(first, last)
        refused = self._quote_error(dict(last or ()).get("grpc-status-details-bin"))
        if refused is not None:
            why, data = refused
            if why.HasField("retry_after_ms"):
                headers["retry-after-ms"] = str(why.retry_after_ms)
            body = {"code": why.code, "message": why.message, **({} if data is None else {"data": data})}
            return asked.respond(why.http_status, {"error": body}, headers)
        name, details = error.code().name, error.details() or ""
        if name in _STATUS:
            return httpx.Response(_STATUS[name], headers=headers, text=details, request=asked.request)
        kind = httpx.ReadTimeout if name == "DEADLINE_EXCEEDED" else httpx.ConnectError
        raise kind(f"{name}: {details}", request=asked.request)

    def _quote_error(self, trailer: bytes | None) -> tuple[Any, Any] | None:
        """The trailer's QuoteError with its error.data, None when it holds none that can be read."""
        from google.protobuf.message import DecodeError

        try:
            for detail in self.pb.Status.FromString(trailer or b"").details:
                if detail.type_url.rpartition("/")[2] == "carbium.quotes.v1.QuoteError":
                    why = self.pb.QuoteError.FromString(detail.value)
                    if why.data_cut:  # the data was too large for a trailer: what the fields hold of it
                        kept = {"reason": why.reason or None, "why": why.why or None, "retryable": why.retryable if why.HasField("retryable") else None}
                        return why, {key: value for key, value in kept.items() if value is not None} or None
                    return why, json.loads(why.data_json) if why.data_json else None
        except (DecodeError, ValueError):
            pass
        return None


class _Client(httpx.Client):
    def __init__(self, wire: _Wire, **options: Any) -> None:
        super().__init__(**options)
        self._wire = wire
        self._channel: Any = None
        self._dial = threading.Lock()

    def send(self, request: httpx.Request, **options: Any) -> httpx.Response:
        asked = None if self.is_closed else self._wire.asked(request)
        if asked is None:
            return super().send(request, **options)
        with self._dial:
            if self._channel is None and not self.is_closed:
                self._channel = self._wire.channel(self._wire.grpc)
            channel = self._channel
        if channel is None:  # closed meanwhile in another thread: httpx says so
            return super().send(request, **options)
        try:
            call = channel.unary_unary(asked.path, request_serializer=type(asked.message).SerializeToString, response_deserializer=asked.reads)
            message, done = call.with_call(asked.message, timeout=asked.timeout, metadata=asked.metadata)
        except self._wire.grpc.RpcError as e:
            error = e
        except ValueError:  # what a closed channel raises
            if not self.is_closed:
                raise
            raise httpx.ReadError("the client was closed during the call", request=request) from None
        else:
            return self._wire.answer(asked, message, done.initial_metadata(), done.trailing_metadata())
        return self._wire.refusal(asked, error)

    def _hang_up(self) -> None:
        with self._dial:
            channel, self._channel = self._channel, None
        if channel is not None:
            channel.close()

    def close(self) -> None:
        super().close()
        self._hang_up()

    def __exit__(self, *exc: Any) -> None:
        super().__exit__(*exc)
        self._hang_up()


_aio_pid: int | None = None  # the process that first opened a channel of grpc.aio


class _AsyncClient(httpx.AsyncClient):
    def __init__(self, wire: _Wire, **options: Any) -> None:
        super().__init__(**options)
        self._wire = wire
        self._channel: Any = None
        self._loop: Any = None  # the event loop the channel belongs to

    async def send(self, request: httpx.Request, **options: Any) -> httpx.Response:
        global _aio_pid
        # After a fork grpc.aio lacks the thread that ends its calls: they would hang past every timeout.
        asked = None if self.is_closed or _aio_pid not in (None, os.getpid()) else self._wire.asked(request)
        if asked is None:
            return await super().send(request, **options)
        loop = asyncio.get_running_loop()
        if self._channel is None or self._loop is not loop:
            self._channel, self._loop = self._wire.channel(self._wire.grpc.aio), loop
            _aio_pid = os.getpid()
        call = self._channel.unary_unary(asked.path, request_serializer=type(asked.message).SerializeToString, response_deserializer=asked.reads)(
            asked.message, timeout=asked.timeout, metadata=asked.metadata)
        error: Any = None
        lost = "the answer could not be read"
        try:
            message = await call
        except self._wire.grpc.RpcError as e:
            error = e.with_traceback(None)
        except asyncio.CancelledError:
            task = asyncio.current_task()
            if task is None or task.cancelling():
                raise
            lost = "the client was closed during the call"  # nobody cancelled this task: aclose() did
        else:
            if message is not None:  # None: bytes that are no message
                return self._wire.answer(asked, message, await call.initial_metadata(), await call.trailing_metadata())
        del call  # an error's frames would keep it, and a call that is kept keeps the connection open past aclose()
        if error is None:
            raise httpx.ReadError(lost, request=request)
        return self._wire.refusal(asked, error)

    async def _hang_up(self) -> None:
        channel, self._channel = self._channel, None
        if channel is not None and self._loop is asyncio.get_running_loop():
            await channel.close()

    async def aclose(self) -> None:
        await super().aclose()
        await self._hang_up()

    async def __aexit__(self, *exc: Any) -> None:
        await super().__aexit__(*exc)
        await self._hang_up()


def carbon_quotes(*, endpoint: str | None = None, **options: Any) -> httpx.Client:
    """An HTTP client for Carbium(key, http_client=...) that carries quote, swap, prices and health over gRPC. Close it
    yourself: Carbium does not close a client it was given. endpoint: another gRPC address than services.carbium.sh:2053;
    the four calls then go there whatever the Carbium client's own endpoint is, with its key. options: httpx.Client's own,
    for the calls that go over HTTP."""
    return _Client(_Wire(endpoint), **options)


def async_carbon_quotes(*, endpoint: str | None = None, **options: Any) -> httpx.AsyncClient:
    """The same for AsyncCarbium. It connects at the first call, in the event loop of that call."""
    return _AsyncClient(_Wire(endpoint), **options)
