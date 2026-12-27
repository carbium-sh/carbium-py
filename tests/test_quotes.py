"""Carbon Quotes against a gRPC server on loopback: the shared cases of spec/quotes-cases.json (what goes over gRPC, the
answers, the refusals), no answer at all, the connection, and the generated module. Each runs on both clients. Skipped
without the quotes extra."""
from __future__ import annotations

import asyncio
import base64
import importlib.util
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

grpc = pytest.importorskip("grpc")

from carbium import AsyncCarbium, Carbium, CarbiumError  # noqa: E402
from carbium._quotes import quotes_pb2 as pb  # noqa: E402
from carbium.quotes import async_carbon_quotes, carbon_quotes  # noqa: E402

from conftest import Planted, err, ok  # noqa: E402

ROOT = Path(__file__).parent.parent
CASES = json.loads((ROOT / "spec/quotes-cases.json").read_text())
KEY = "c_serv_" + "Quotes1234Key"  # a made-up key, joined here so no file holds one whole
QUOTE = {"src_mint": "A", "dst_mint": "B", "amount_in": 1, "slippage_bps": 50}
HEALTH = pb.HealthResponse(ok=True).SerializeToString()
SERVICE = "/carbium.quotes.v1.CarbonQuotes/"


def rows(kind: str, want=lambda row: True):
    return [pytest.param(row, id=str(row.get("name", row.get("grpc_status")))) for row in CASES[kind] if want(row)]


class Fake(grpc.GenericRpcHandler):
    """The service on a loopback port. play: the answer's bytes, or a function of the call's context that returns or aborts."""

    def __init__(self, port: int = 0, credentials=None) -> None:
        self.play, self.calls = HEALTH, []
        self.server = grpc.server(ThreadPoolExecutor(8), handlers=[self], options=[("grpc.max_send_message_length", -1), ("grpc.so_reuseport", 0), ("grpc.http2.max_ping_strikes", 0)])
        self.port = self.server.add_secure_port(f"localhost:{port}", credentials) if credentials else self.server.add_insecure_port(f"127.0.0.1:{port}")
        self.server.start()
        self.url = f"http://127.0.0.1:{self.port}"

    def service(self, details):
        def answer(message, context):
            left = context.time_remaining()
            self.calls.append({"path": details.method, "metadata": dict(details.invocation_metadata), "message": message, "left": left})
            return self.play(context) if callable(self.play) else self.play
        return grpc.unary_unary_rpc_method_handler(answer)


@pytest.fixture
def fake():
    server = Fake()
    yield server
    server.server.stop(0)


@pytest.fixture
def waits(monkeypatch):
    """The waits between attempts, in seconds: written down, not slept."""
    seen = []

    async def rest(seconds):
        seen.append(seconds)
    monkeypatch.setattr("carbium.transport.time", SimpleNamespace(sleep=seen.append))
    monkeypatch.setattr("carbium.transport.asyncio", SimpleNamespace(sleep=rest))
    return seen


def ask(kind: str, method: str, *params, endpoint: str = "https://services.carbium.sh", quotes: str | None = None, plain: bool = False, key=None, **options):
    """One call by its wire name on the blocking or the asyncio client, over gRPC or (plain) with no adapter."""
    options = {"endpoint": endpoint, "_jitter": lambda: 0, **options}
    if kind == "blocking":
        with (httpx.Client() if plain else carbon_quotes(endpoint=quotes)) as http:
            return Carbium(key, http_client=http, **options).rpc(method, *params)

    async def main():
        async with (httpx.AsyncClient() if plain else async_carbon_quotes(endpoint=quotes)) as http:
            return await AsyncCarbium(key, http_client=http, **options).rpc(method, *params)
    return asyncio.run(main())


def failure(*args, **options) -> dict:
    with pytest.raises(CarbiumError) as caught:
        ask(*args, **options)
    return {name: value for name, value in vars(caught.value).items()}


def refuse(status: int, message: str = "", metadata=(), details: bytes | None = None):
    def play(context):
        context.set_trailing_metadata((*metadata, *([("grpc-status-details-bin", details)] if details is not None else [])))
        context.abort(next(code for code in grpc.StatusCode if code.value[0] == status), message)
    return play


def whole(value):
    """The value with its whole floats as integers: the cases are written in JavaScript, which has one kind of number."""
    return json.loads(json.dumps(value), parse_float=lambda text: int(float(text)) if float(text).is_integer() else float(text))


def given(row) -> tuple:
    return (row["params"],) if "params" in row else ()


both = pytest.mark.parametrize("kind", ["blocking", "asyncio"])


# The shared cases.
@both
@pytest.mark.parametrize("row", rows("requests", lambda row: not row.get("http")))
def test_a_call_that_fits_the_contract_goes_over_grpc_as_that_message(kind, row, fake, planted):
    fake.play = getattr(pb, f"{row['call']}Response")().SerializeToString()
    ask(kind, row["method"], *given(row), endpoint=planted.url, quotes=fake.url)
    request = getattr(pb, f"{row['call']}Request")
    assert [call["path"] for call in fake.calls] == [SERVICE + row["call"]] and planted.requests == []
    assert request.FromString(fake.calls[0]["message"]) == request.FromString(base64.b64decode(row["message_b64"]))


@both
@pytest.mark.parametrize("row", rows("requests", lambda row: row.get("http") and not row.get("batch")))
def test_a_call_that_does_not_fit_goes_over_http_unchanged(kind, row, fake, planted):
    planted.answer(400, err(-32602, "in the service's own words"))
    error = failure(kind, row["method"], *given(row), endpoint=planted.url, quotes=fake.url)
    assert fake.calls == [] and [r["json"] for r in planted.requests] == [{"jsonrpc": "2.0", "id": 1, "method": row["method"], **{k: row[k] for k in ["params"] if row.get(k) is not None}}]
    assert (error["message"], error["request_id"]) == ("in the service's own words (x-request-id: rid-1)", "rid-1")


@both
@pytest.mark.parametrize("row", rows("answers"))
def test_an_answer_is_the_json_one(kind, row, fake, planted):
    fake.play = base64.b64decode(row["message_b64"])
    result = ask(kind, row["method"], *given(row), endpoint=planted.url, quotes=fake.url)
    assert json.dumps(whole(result), sort_keys=True) == json.dumps(whole(row["result"]), sort_keys=True) and planted.requests == []


@both
@pytest.mark.parametrize("row", rows("refusals"))
def test_a_refusal_is_the_json_one_with_the_same_waits_and_attempts(kind, row, fake, planted, waits):
    params = QUOTE if row["method"] == "quote" else {"quote_id": "q", "user_pubkey": "U"} if row["method"] == "swap" else None
    planted.answer(row["http_status"], {"jsonrpc": "2.0", "id": 1, "error": row["error"]}, row["headers"])
    plain = failure(kind, row["method"], params, endpoint=planted.url, plain=True)
    waited, waits[:] = list(waits), []
    fake.play = refuse(row["grpc_status"], row["grpc_message"], [tuple(pair) for pair in row["metadata"].items()], base64.b64decode(row["details_b64"]))
    assert failure(kind, row["method"], params, endpoint=planted.url, quotes=fake.url) == plain
    assert waits == waited and len(fake.calls) == len(planted.requests) == len(waited) + 1


@both
@pytest.mark.parametrize("row", rows("no_details"))
def test_a_status_with_no_quote_error_is_an_http_status_or_no_answer(kind, row, fake, planted, waits):
    fake.play = refuse(row["grpc_status"], "said so", [("x-request-id", "rid-g")])
    error = failure(kind, "health", endpoint=planted.url, quotes=fake.url)
    if row["http_status"] is None:
        assert (error["kind"], error["http_status"], error["retryable"], len(fake.calls)) == ("transport", 0, True, 4)
    else:
        assert (error["http_status"], error["message"], len(fake.calls)) == (row["http_status"], "said so (x-request-id: rid-g)", 1)
        assert error["kind"] == ("auth" if row["http_status"] in (401, 403) else "request")


# What the cases do not hold: trailers nobody should send.
@both
@pytest.mark.parametrize("details", [b"\xff\xff", b"", pb.Status(code=3).SerializeToString()])
def test_a_trailer_that_holds_no_quote_error_is_read_as_the_bare_status(kind, details, fake, planted):
    fake.play = refuse(3, "bare", details=details)
    error = failure(kind, "health", endpoint=planted.url, quotes=fake.url)
    assert (error["kind"], error["http_status"], error["message"], error["code"]) == ("request", 400, "bare", None)


# No answer.
class Raw:
    """A server that speaks only as much HTTP/2 as it takes to break a call: calm resets the stream with
    ENHANCE_YOUR_CALM, cut closes the connection once the request came."""

    def __init__(self, how: str) -> None:
        self.how, self.calls, self.ended = how, 0, threading.Event()  # ended: the client closed a connection
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.url = f"http://127.0.0.1:{self.listener.getsockname()[1]}"
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self) -> None:
        while True:
            try:
                peer, _ = self.listener.accept()
            except OSError:
                return
            threading.Thread(target=self._serve, args=(peer,), daemon=True).start()

    def _serve(self, peer: socket.socket) -> None:
        with peer, peer.makefile("rb") as read:
            read.read(24)  # the preface
            peer.sendall(b"\0\0\0\4\0\0\0\0\0")  # SETTINGS
            while head := read.read(9):
                read.read(int.from_bytes(head[:3], "big"))
                if head[3] == 1:  # HEADERS: one call
                    self.calls += 1
                    if self.how == "cut":
                        return
                    peer.sendall(b"\0\0\4\3\0" + head[5:9] + (11).to_bytes(4, "big"))  # RST_STREAM
        self.ended.set()


@both
@pytest.mark.parametrize("how", ["calm", "cut"])
def test_a_reset_and_a_cut_connection_are_no_answer_after_4_calls(kind, how, planted):
    server = Raw(how)
    error = failure(kind, "health", endpoint=planted.url, quotes=server.url)
    server.listener.close()
    assert (error["kind"], error["http_status"], error["retryable"], server.calls) == ("transport", 0, True, 4) and planted.requests == []


@both
def test_a_refused_port_is_no_answer_after_4_attempts(kind, planted, waits):
    with socket.create_server(("127.0.0.1", 0)) as listener:
        port = listener.getsockname()[1]
    url = f"http://127.0.0.1:{port}"
    error = failure(kind, "health", endpoint=planted.url, quotes=url)
    assert (error["kind"], error["http_status"], len(waits)) == ("transport", 0, 3) and planted.requests == []


def test_a_client_finds_a_server_that_came_back_within_its_own_retries():
    with socket.create_server(("127.0.0.1", 0)) as listener:
        port = listener.getsockname()[1]
    with carbon_quotes(endpoint=f"http://127.0.0.1:{port}") as http:
        client = Carbium(http_client=http)
        for _ in range(3):  # a long outage: gRPC's own wait before it dials again must not outgrow the client's
            pytest.raises(CarbiumError, client.health)
        server = Fake(port)
        assert client.health()["ok"] is True
        server.server.stop(0)


@both
def test_the_clients_timeout_is_the_calls_deadline_and_ends_as_a_time_out(kind, fake, planted, waits):
    fake.play = lambda context: time.sleep(1.5) or HEALTH
    error = failure(kind, "health", endpoint=planted.url, quotes=fake.url, timeout=1)
    assert (error["kind"], error["message"], len(fake.calls)) == ("transport", "the call timed out", 4)
    assert all(0 < call["left"] < 1.1 for call in fake.calls), [call["left"] for call in fake.calls]


def test_a_users_cancel_stays_a_cancel_after_one_call(fake):
    fake.play = lambda context: time.sleep(0.5) or HEALTH

    async def main():
        async with async_carbon_quotes(endpoint=fake.url) as http:
            call = asyncio.create_task(AsyncCarbium(http_client=http).health())
            while not fake.calls:
                await asyncio.sleep(0.01)
            call.cancel()
            with pytest.raises(asyncio.CancelledError):
                await call
    asyncio.run(main())
    threading.Timer(0.2, signal.pthread_kill, (threading.get_ident(), signal.SIGINT)).start()
    with carbon_quotes(endpoint=fake.url) as http, pytest.raises(KeyboardInterrupt):
        Carbium(http_client=http).health()
    assert len(fake.calls) == 2


# What stays on HTTP, and where a key goes.
@both
def test_other_methods_and_batches_stay_on_http(kind, fake, planted):
    planted.answer(200, ok(7)).answer(200, [ok(8)])
    assert ask(kind, "getSlot", [], endpoint=planted.url, quotes=fake.url) == 7
    with carbon_quotes(endpoint=fake.url) as http:
        assert Carbium(endpoint=planted.url, http_client=http).batch([("getSlot", [])])[0]["result"] == 8
        body = {"jsonrpc": "2.0", "id": 1, "method": "health"}
        batches = [[{**body, "method": row["method"], "params": row["params"]}] for row in CASES["requests"] if row.get("batch")]
        assert len(batches) == 1  # the client refuses such a batch itself, so this one is posted by hand
        for other in (*batches, {**body, "more": 1}, {"jsonrpc": "2.0", "method": "health"}, {**body, "method": ["health"]}):
            http.post(planted.url, json=other)
        http.post(planted.url, content=iter([json.dumps(body).encode()]))
        http.get(planted.url)
    assert fake.calls == [] and len(planted.requests) == 8


@both
def test_with_an_endpoint_of_the_clients_own_and_none_for_the_adapter_nothing_leaves_it(kind, planted, monkeypatch):
    def dialled(*args, **options):
        raise AssertionError("a gRPC channel was opened")
    for module in (grpc, grpc.aio):
        monkeypatch.setattr(module, "secure_channel", dialled)
    planted.answer(200, ok({"ok": True}))
    assert ask(kind, "health", endpoint=planted.url, key=KEY) == {"ok": True}
    assert planted.requests[0]["headers"]["x-api-key"] == KEY


@both
def test_the_key_goes_as_metadata_and_none_without_one(kind, fake):
    ask(kind, "health", quotes=fake.url, key=KEY)
    ask(kind, "health", quotes=fake.url)
    first, second = (call["metadata"] for call in fake.calls)
    assert first["x-api-key"] == KEY and first["solana-client"].startswith("python/carbium@") and "x-api-key" not in second


@pytest.mark.parametrize("make", [carbon_quotes, async_carbon_quotes])
def test_the_default_address_and_the_check_of_another(make, monkeypatch):
    seen = []
    for module in (grpc, grpc.aio):
        for name in ("secure_channel", "insecure_channel"):
            monkeypatch.setattr(module, name, lambda target, *rest, _name=name: seen.append((_name, target)))
    for endpoint in (None, "http://[::1]:9", "http://LOCALHOST:9/", "https://example.com"):
        client = make(endpoint=endpoint)
        client._wire.channel(grpc)
    assert seen == [("secure_channel", "dns:///services.carbium.sh:2053"), ("insecure_channel", "dns:///[::1]:9"),
                    ("insecure_channel", "dns:///localhost:9"), ("secure_channel", "dns:///example.com:443")]
    for endpoint in ("http://example.com", "services.carbium.sh:2053", f"https://example.com/{KEY}", "https://example.com/path", ""):
        with pytest.raises(CarbiumError) as caught:
            make(endpoint=endpoint)
        assert caught.value.kind == "request" and KEY not in caught.value.message


# The connection.
@both
def test_an_answer_over_grpcs_own_4_mb_limit_arrives(kind, fake):
    fake.play = pb.PricesResponse(rows=[pb.PriceRow(mint="M" * 44, quote_mint="Q" * 44)] * 60_000).SerializeToString()
    assert len(fake.play) > 5 * 2**20 and len(ask(kind, "prices", quotes=fake.url)["rows"]) == 60_000


@pytest.mark.parametrize("how", ["close", "with", "aclose", "async with"])
def test_closing_the_client_ends_its_connection(how):
    server = Raw("calm")
    if how in ("close", "with"):
        http = carbon_quotes(endpoint=server.url)
        client = Carbium(http_client=http, retry=False)
        with http if how == "with" else nullcontext():
            pytest.raises(CarbiumError, client.health)
            assert server.calls == 1 and not server.ended.wait(0.2)
        http.close() if how == "close" else None
        assert server.ended.wait(5)
    else:
        async def main():
            http = async_carbon_quotes(endpoint=server.url)
            async with http if how == "async with" else nullcontext():
                with pytest.raises(CarbiumError):
                    await AsyncCarbium(http_client=http, retry=False).health()
                assert server.calls == 1 and not await asyncio.to_thread(server.ended.wait, 0.2)
            if how == "aclose":
                await http.aclose()
            assert await asyncio.to_thread(server.ended.wait, 5)
        asyncio.run(main())
    server.listener.close()


class Relay:
    """Passes bytes between a client and a server until freeze(): the connections open then stay open and fall silent, as
    behind a router that forgot them. Later ones work."""

    def __init__(self, port: int) -> None:
        self.port, self.opened = port, []
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.url = f"http://127.0.0.1:{self.listener.getsockname()[1]}"
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self) -> None:
        while True:
            try:
                near, _ = self.listener.accept()
            except OSError:
                return
            far, silent = socket.create_connection(("127.0.0.1", self.port)), threading.Event()
            self.opened.append(silent)
            for a, b in ((near, far), (far, near)):
                threading.Thread(target=self._pass, args=(a, b, silent), daemon=True).start()

    def _pass(self, a: socket.socket, b: socket.socket, silent: threading.Event) -> None:
        try:
            while data := a.recv(65536):
                if not silent.is_set():
                    b.sendall(data)
            if not silent.is_set():
                b.shutdown(socket.SHUT_WR)
        except OSError:
            pass

    def freeze(self) -> None:
        for silent in self.opened:
            silent.set()


@both
def test_a_connection_that_falls_silent_during_a_call_is_dropped_and_the_next_call_gets_a_new_one(kind, fake, monkeypatch):
    """The connection answers pings for 4 s first: gRPC holds the third ping of a silent call back unless told not to."""
    monkeypatch.setattr("carbium.quotes.PING_AFTER_MS", 300)
    monkeypatch.setattr("carbium.quotes.PING_TIMEOUT_MS", 2000)
    relay, over = Relay(fake.port), threading.Event()
    fake.play = lambda context: HEALTH if len(fake.calls) != 2 else over.wait(25) and HEALTH

    async def main():
        http = (carbon_quotes if kind == "blocking" else async_carbon_quotes)(endpoint=relay.url)
        make = Carbium if kind == "blocking" else AsyncCarbium

        async def health(**options):
            client = make(http_client=http, timeout=20, **options)
            return client.health() if kind == "blocking" else await client.health()
        assert (await health())["ok"] is True and len(relay.opened) == 1
        threading.Timer(4, relay.freeze).start()
        started = time.monotonic()
        with pytest.raises(CarbiumError) as caught:
            await health(retry=False)
        took = time.monotonic() - started
        assert (caught.value.kind, caught.value.http_status, caught.value.retryable) == ("transport", 0, True)
        assert "timed out" not in caught.value.message and 4 <= took < 14, (caught.value.message, took)
        assert (await health())["ok"] is True and len(relay.opened) == 2  # with its retry: a call made in that very moment can still get the dying connection
        http.close() if kind == "blocking" else await http.aclose()
    asyncio.run(main())
    over.set()
    relay.listener.close()


@both
def test_a_script_that_never_closes_its_client_ends_by_itself_and_prints_nothing(kind, fake):
    fake.play = pb.QuoteResponse(quote_id="q").SerializeToString()
    call = f".quote(**{QUOTE!r})"
    script = (f"from carbium import Carbium\nfrom carbium.quotes import carbon_quotes\ncarbium = Carbium(http_client=carbon_quotes(endpoint={fake.url!r}))\nprint(carbium{call}['quoteId'])"
              if kind == "blocking" else f"""import asyncio
from carbium import AsyncCarbium
from carbium.quotes import async_carbon_quotes
async def main():
    global carbium
    carbium = AsyncCarbium(http_client=async_carbon_quotes(endpoint={fake.url!r}))
    print((await carbium{call})['quoteId'])
asyncio.run(main())""")
    for local in (False, True):  # the client kept by a global name to the very end, or gone with its scope
        text = script if not local else script.replace("    global carbium\n", "") if kind == "asyncio" else "def main():\n    " + script.replace("\n", "\n    ") + "\nmain()"
        child = subprocess.run([sys.executable, "-W", "always", "-c", text], capture_output=True, text=True, timeout=60)
        assert (child.returncode, child.stdout, child.stderr) == (0, "q\n", "")


def test_one_connection_serves_all_calls_and_close_ends_it(fake):
    peers = []
    fake.play = lambda context: peers.append(context.peer()) or HEALTH
    http = carbon_quotes(endpoint=fake.url)
    client = Carbium(http_client=http)
    with ThreadPoolExecutor(8) as pool:
        list(pool.map(lambda _: client.health(), range(16)))
    assert len(peers) == 16 and len(set(peers)) == 1
    http.close()
    with pytest.raises(RuntimeError, match="closed"):  # httpx's own words
        client.health()

    async def main():
        http = async_carbon_quotes(endpoint=fake.url)
        client = AsyncCarbium(http_client=http)
        await asyncio.gather(*(client.health() for _ in range(16)))
        fake.play = lambda context: time.sleep(0.5) or HEALTH
        open_call = asyncio.create_task(AsyncCarbium(http_client=http, retry=False).health())
        await asyncio.sleep(0.2)
        await http.aclose()
        with pytest.raises(CarbiumError) as caught:  # not a CancelledError: nobody cancelled the task
            await open_call
        assert caught.value.kind == "transport"
        with pytest.raises(RuntimeError, match="closed"):
            await client.health()
    asyncio.run(main())
    assert len(set(peers)) == 2


def test_an_asyncio_client_used_in_a_second_event_loop_connects_again(fake):
    client = AsyncCarbium(http_client=async_carbon_quotes(endpoint=fake.url))
    for _ in range(2):
        assert asyncio.run(client.health())["ok"] is True


@both
def test_a_proxy_of_the_environment_still_carries_what_stays_on_http(kind, fake, planted, monkeypatch):
    monkeypatch.setenv("HTTP_PROXY", planted.url)
    planted.answer(200, ok(7))
    assert ask(kind, "getSlot", [], endpoint="http://localhost:9", quotes=fake.url) == 7
    assert planted.routes == ["POST http://localhost:9/"]


class Proxy(Relay):
    """An HTTP proxy that opens tunnels: it writes down who asked for which, and refuses what it cannot reach."""

    def __init__(self) -> None:
        self.asked = []
        super().__init__(0)
        self.address = self.url.removeprefix("http://")

    def _accept(self) -> None:
        while True:
            try:
                near, _ = self.listener.accept()
            except OSError:
                return
            head = b""
            while not head.endswith(b"\r\n\r\n") and (byte := near.recv(1)):
                head += byte
            self.asked.append(head.split(b"\r\n")[0].decode().rsplit(" ", 1)[0])
            try:
                far = socket.create_connection(("127.0.0.1", int(head.split()[1].rsplit(b":", 1)[1])))
            except OSError:
                near.sendall(b"HTTP/1.1 502 Bad Gateway\r\n\r\n")
                near.close()
                continue
            near.sendall(b"HTTP/1.1 200 OK\r\n\r\n")
            for a, b in ((near, far), (far, near)):
                threading.Thread(target=self._pass, args=(a, b, threading.Event()), daemon=True).start()


@pytest.fixture
def proxy(monkeypatch):
    for name in ("http_proxy", "https_proxy", "all_proxy", "no_proxy", "grpc_proxy", "no_grpc_proxy"):
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name.upper(), raising=False)
    server = Proxy()
    yield server
    server.listener.close()


@pytest.mark.parametrize("env, tunnels", [
    ({}, False), ({"HTTPS_PROXY": "http://{}"}, True), ({"https_proxy": "{}"}, True), ({"ALL_PROXY": "http://{}"}, True), ({"all_proxy": "http://{}"}, True),
    ({"http_proxy": "http://{}"}, False), ({"https_proxy": "http://{}", "NO_PROXY": "localhost"}, False), ({"https_proxy": "http://{}", "no_proxy": "localhost"}, False),
], ids=lambda value: " ".join(value) if isinstance(value, dict) else "")
def test_grpc_takes_the_proxy_httpx_takes(env, tunnels, proxy, monkeypatch):
    for name, value in env.items():
        monkeypatch.setenv(name, value.format(proxy.address))
    with socket.create_server(("127.0.0.1", 0)) as listener:
        port = listener.getsockname()[1]
    with pytest.raises(httpx.HTTPError):
        httpx.get(f"https://localhost:{port}")
    assert proxy.asked == [f"CONNECT localhost:{port}"] * tunnels
    proxy.asked.clear()
    assert failure("blocking", "health", quotes=f"https://localhost:{port}", max_attempts=1)["kind"] == "transport"
    assert set(proxy.asked) == ({f"CONNECT localhost:{port}"} if tunnels else set())


@both
def test_a_call_arrives_through_an_http_proxy(kind, fake, proxy, monkeypatch):
    monkeypatch.setenv("HTTP_PROXY", proxy.url)
    assert ask(kind, "health", quotes=fake.url)["ok"] is True and proxy.asked == [f"CONNECT 127.0.0.1:{fake.port}"]


def test_httpxs_own_options_are_kept_for_the_calls_that_go_over_http(planted):
    planted.answer(200, ok(7), times=2)
    with carbon_quotes(headers={"x-mine": "1"}) as http:
        Carbium(endpoint=planted.url, http_client=http).get_slot()

    async def main():
        async with async_carbon_quotes(headers={"x-mine": "1"}) as http:
            await AsyncCarbium(endpoint=planted.url, http_client=http).get_slot()
    asyncio.run(main())
    assert [request["headers"].get("x-mine") for request in planted.requests] == ["1", "1"]


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")
def test_after_a_fork_the_asyncio_client_answers_over_http_when_the_parent_used_grpc(fake, planted):
    """grpc.aio's own thread does not live on in the child: a call over gRPC there hung past every timeout."""
    planted.answer(200, ok({"ok": "over http"}), times=2)
    child = subprocess.run([sys.executable, "-W", "ignore", "-c", f"""
import asyncio, os, signal
from carbium import AsyncCarbium
from carbium.quotes import async_carbon_quotes
def client():
    return AsyncCarbium(endpoint={planted.url!r}, http_client=async_carbon_quotes(endpoint={fake.url!r}), timeout=3, max_attempts=1)
kept = client()
print(asyncio.run(kept.health())["ok"], flush=True)
if os.fork() == 0:
    signal.alarm(15)
    for each in (kept, client()):  # the parent's, and one made in the child
        print(asyncio.run(each.health())["ok"], flush=True)
    os._exit(0)
print(os.waitstatus_to_exitcode(os.wait()[1]))
"""], capture_output=True, text=True, timeout=60)
    assert child.stdout.split("\n") == ["True", "over http", "over http", "0", ""], child.stderr
    assert len(fake.calls) == 1


@both
def test_an_answer_that_cannot_be_read_is_no_answer(kind, fake, planted, waits):
    fake.play = b"\xff\xff\xff"
    error = failure(kind, "health", endpoint=planted.url, quotes=fake.url)
    assert (error["kind"], error["http_status"], len(fake.calls)) == ("transport", 0, 4)


def test_a_close_in_another_thread_ends_a_call_with_an_error_of_httpx(fake):
    http = carbon_quotes(endpoint=fake.url)
    asked = http._wire.asked
    http._wire.asked = lambda request: (asked(request), http.close())[0]  # closed after the first look, before the dial
    with pytest.raises(RuntimeError, match="closed"):
        Carbium(http_client=http).health()
    assert http._channel is None

    http = carbon_quotes(endpoint=fake.url)
    dial = http._wire.channel

    def closed_under_the_call(kind):
        channel = dial(kind)
        return SimpleNamespace(close=channel.close, unary_unary=lambda *args, **options: (http.close(), channel.unary_unary(*args, **options))[1])
    http._wire.channel = closed_under_the_call
    with pytest.raises(CarbiumError) as caught:
        Carbium(http_client=http, retry=False).health()
    assert caught.value.kind == "transport" and "closed during the call" in caught.value.message


@pytest.mark.skipif(shutil.which("openssl") is None, reason="the certificate is made with openssl")
@both
def test_tls_trusts_what_the_http_client_trusts(kind, tmp_path, monkeypatch):
    subprocess.run(["openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes", "-days", "2", "-subj", "/CN=localhost",
                    "-addext", "subjectAltName=DNS:localhost", "-keyout", tmp_path / "k.pem", "-out", tmp_path / "c.pem"], check=True, capture_output=True)
    server = Fake(credentials=grpc.ssl_server_credentials([((tmp_path / "k.pem").read_bytes(), (tmp_path / "c.pem").read_bytes())]))
    url = f"https://localhost:{server.port}"
    assert failure(kind, "health", quotes=url, max_attempts=1)["kind"] == "transport" and server.calls == []
    monkeypatch.setenv("SSL_CERT_FILE", str(tmp_path / "c.pem"))
    assert ask(kind, "health", quotes=url)["ok"] is True
    monkeypatch.delenv("SSL_CERT_FILE")
    monkeypatch.setenv("SSL_CERT_DIR", str(tmp_path))  # the key beside the certificate is passed over
    assert ask(kind, "health", quotes=url)["ok"] is True
    (tmp_path / "none").mkdir()
    monkeypatch.setenv("SSL_CERT_DIR", f"{tmp_path / 'none'}{os.pathsep}{tmp_path / 'missing'}")
    error = failure(kind, "health", quotes=url)
    assert error["kind"] == "request" and "SSL_CERT_DIR" in error["message"]
    server.server.stop(0)


# The generated module.
def test_the_contract_is_held_under_names_of_its_own():
    assert (pb.DESCRIPTOR.name, pb.DESCRIPTOR.package) == ("carbium/sdk/quotes/v1/quotes.proto", "carbium.sdk.quotes.v1")


@pytest.mark.skipif(importlib.util.find_spec("grpc_tools") is None, reason="the generator needs grpcio-tools")
def test_the_committed_quotes_module_is_what_the_generator_makes(tmp_path):
    made = subprocess.run([sys.executable, str(ROOT / "scripts/generate_quotes.py"), str(tmp_path)], capture_output=True, text=True)
    assert made.returncode == 0, made.stderr
    names = sorted(p.name for p in tmp_path.iterdir())
    assert names == ["quotes_pb2.py", "quotes_pb2.pyi"]
    for name in names:
        assert (tmp_path / name).read_text() == (ROOT / "src/carbium/_quotes" / name).read_text(), name


@pytest.mark.skipif(importlib.util.find_spec("grpc_tools") is None or importlib.util.find_spec("google.rpc") is None, reason="needs grpcio-tools and googleapis-common-protos")
@pytest.mark.parametrize("ours_first", [True, False])
@pytest.mark.parametrize("changed", [False, True])
def test_a_programs_own_copy_of_the_contract_and_googles_status_load_beside_it_in_either_order(ours_first, changed, tmp_path):
    """changed: the program's copy is of a newer contract, which protobuf refuses beside a file it knows by the same name."""
    contract = (ROOT / "spec/quotes.proto").read_text()
    (tmp_path / "quotes.proto").write_text(contract + "message Later { string text = 1; }\n" if changed else contract)
    subprocess.run([sys.executable, "-m", "grpc_tools.protoc", "-I.", "--python_out=.", "--grpc_python_out=.", "quotes.proto"], cwd=tmp_path, check=True)
    ours, theirs = "from carbium.quotes import carbon_quotes; carbon_quotes()", "import quotes_pb2, quotes_pb2_grpc; from google.rpc import status_pb2, error_details_pb2"
    child = subprocess.run([sys.executable, "-c", "\n".join([ours, theirs] if ours_first else [theirs, ours]) + """
from carbium._quotes import quotes_pb2 as own
detail = status_pb2.Status(code=9)
detail.details.add().Pack(quotes_pb2.QuoteError(code=-32055))
assert own.QuoteError.FromString(own.Status.FromString(detail.SerializeToString()).details[0].value).code == -32055
print("both")"""], cwd=tmp_path, capture_output=True, text=True, env={**os.environ, "PYTHONPATH": str(tmp_path)})
    assert (child.returncode, child.stdout) == (0, "both\n"), child.stderr
