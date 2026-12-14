"""An http:// or ws:// endpoint is refused unless its host is loopback, before any request leaves, at every place a key,
a token or a secret is then sent: the RPC clients, the account API, DCA, tokens, the socket and the stream."""

from __future__ import annotations

import asyncio
import socket

import pytest

from carbium import (AsyncCarbium, AsyncCarbiumAccount, AsyncCarbiumDca, AsyncCarbiumTokens, Carbium, CarbiumAccount,
                     CarbiumDca, CarbiumError, CarbiumSocket, CarbiumStream, CarbiumTokens)

from conftest import ok

KEY = "c_serv_" + "Rule1234Key"  # made-up credentials, joined here so no file holds one whole
ACCT = "c_acct_" + "Rule1234Acct"

REFUSED = [
    "http://example.com", "ws://example.com", "http://203.0.113.10:8899",
    "http://localhost.example.com", "http://127.0.0.1.example.com", "http://user@127.0.0.1@example.com",
    "http://127.0.0.1@example.com", "http://user@127.0.0.1", "http://@127.0.0.1", "http://localhost.", "http://foo.localhost",
    "http://0.0.0.0", "http://[::]", "http://[::ffff:127.0.0.1]", "http://[::1%25lo]", "http://127.1", "http://2130706433",
    "http://127.0.0.1\\@example.com", "http://127.0.0.1?x@example.com:443", "services.carbium.sh", "localhost:8899",
    "ftp://127.0.0.1",
]
LOOPBACK = ["127.0.0.1", "127.9.9.9", "localhost", "LOCALHOST", "[::1]"]

BUILDERS = {
    "Carbium": lambda e: Carbium(KEY, endpoint=e),
    "AsyncCarbium": lambda e: AsyncCarbium(KEY, endpoint=e),
    "CarbiumAccount": lambda e: CarbiumAccount(ACCT, base_url=e),
    "AsyncCarbiumAccount": lambda e: AsyncCarbiumAccount(ACCT, base_url=e),
    "CarbiumDca": lambda e: CarbiumDca(api_key="dca-key", base_url=e),
    "AsyncCarbiumDca": lambda e: AsyncCarbiumDca(api_key="dca-key", base_url=e),
    "CarbiumTokens": lambda e: CarbiumTokens(base_url=e),
    "AsyncCarbiumTokens": lambda e: AsyncCarbiumTokens(base_url=e),
    "CarbiumSocket": lambda e: CarbiumSocket(KEY, url=e),
}


@pytest.fixture
def no_network(monkeypatch):
    """Any connect or name lookup fails the test: a refusal must come before either."""
    def dialled(*args, **kwargs):
        raise AssertionError("a connection or a name lookup was attempted")
    monkeypatch.setattr(socket.socket, "connect", dialled)
    monkeypatch.setattr(socket.socket, "connect_ex", dialled)
    monkeypatch.setattr(socket, "getaddrinfo", dialled)


def refused(name: str, endpoint: str, make) -> None:
    with pytest.raises(CarbiumError) as caught:
        make()
    assert caught.value.kind == "request", (name, endpoint)
    assert endpoint not in str(caught.value), (name, endpoint)


def test_a_cleartext_endpoint_on_a_host_that_is_not_loopback_is_refused_before_any_connection(no_network):
    for name, build in BUILDERS.items():
        for endpoint in REFUSED:
            refused(name, endpoint, lambda: build(endpoint))
    for endpoint in REFUSED:
        refused("CarbiumStream", endpoint, lambda: asyncio.run(CarbiumStream.connect(KEY, endpoint=endpoint)))
    message = str(pytest.raises(CarbiumError, lambda: Carbium(KEY, endpoint="http://example.com")).value)
    assert "use https or wss" in message and "loopback host" in message


# A key or token in a URL, one shape a row: the same 24 rows run in every Carbium SDK. {s} is the scheme (https, or wss
# for the socket), {S} and {M} its upper and mixed case; V is a key-like value with no label.
V = "Opaque0Value1"
SHAPES = [
    f"{{s}}://{{h}}/?api-key={V}", f"{{s}}://{{h}}/?API-KEY={V}", f"{{s}}://{{h}}/?apiKey={V}", f"{{s}}://{{h}}/?a=1&Api_Key={V}",
    f"{{s}}://{{h}}/?token={V}", f"{{s}}://{{h}}/?x={KEY}", f"{{s}}://{{h}}/{KEY}", f"{{s}}://{{h}}/v1/{KEY}", f"{{s}}://{{h}}/a/b/{KEY}/c",
    f"{{s}}://{{h}}/v1/{KEY.upper()}", f"{{S}}://{{h}}/v1/{KEY}", f"{{M}}://{{h}}/?api-key={V}", f"{{s}}://{KEY}@{{h}}/",
    f"{{s}}://u:{KEY}@{{h}}/", f"{{s}}://{{h}}/#{KEY}", f"{{s}}://{{h}}/#api-key={V}", f"{{s}}://{{h}}/?api%2Dkey={V}",
    f"{{s}}://{{h}}/?x={KEY.replace('_', '%5F')}", f"{{s}}://{{h}}/v1/{KEY.replace('_', '%255F')}", f"{{s}}://{{h}}/v1/{ACCT}",
    f"{{s}}://{{h}}/?s=whsec_{V}", f"{{s}}://{{h}}/v1/{KEY.replace('_s', '_' + chr(9) + 's')}", f"{{s}}://{{h}}/?api-ke" + chr(10) + f"y={V}",
    f"{{s}}://{{h}}/v1/api-key.{V}",
]


def shape(template: str, scheme: str, host: str = "example.test") -> str:
    return template.replace("{s}", scheme).replace("{S}", scheme.upper()).replace("{M}", scheme.capitalize()).replace("{h}", host)


def test_a_key_or_token_in_a_url_is_refused_in_every_spelling_and_position_before_any_connection(no_network):
    for template in SHAPES:
        url = shape(template, "https")
        makers = {name: (lambda b=build: b(url)) for name, build in BUILDERS.items()}
        makers["CarbiumSocket wss"] = lambda: CarbiumSocket(KEY, url=shape(template, "wss"))
        makers["CarbiumStream"] = lambda: asyncio.run(CarbiumStream.connect(KEY, endpoint=url))
        for name, make in makers.items():
            with pytest.raises(CarbiumError) as caught:
                make()
            message = caught.value.message
            assert caught.value.kind == "request" and "must not carry a key or a token" in message, (name, url, message)
            assert not any(part in message for part in ("example", V, "Rule1234")), (name, url, message)


def test_every_served_endpoint_and_local_address_still_passes_and_the_socket_maps_https_in_any_case(no_network):
    for url in ("https://services.carbium.sh", "https://carbium.sh", "https://dex.carbium.io/api/dca", "https://tokens.carbium.io",
                "HTTPS://services.carbium.sh", "https://example.test/v1/tokens?cluster=mainnet-beta", "http://127.0.0.1:8899", "http://localhost:8899"):
        for build in BUILDERS.values():
            build(url)
    assert CarbiumSocket(KEY, url="HTTPS://services.carbium.sh").url == "wss://services.carbium.sh"
    assert CarbiumSocket(KEY, url="Http://127.0.0.1:8900/").url == "ws://127.0.0.1:8900"
    assert CarbiumSocket(KEY, url="Wss://services.carbium.sh").url == "Wss://services.carbium.sh"


def test_a_loopback_cleartext_endpoint_is_accepted_and_answers(planted):
    port = planted.url.rsplit(":", 1)[1]
    for name, build in BUILDERS.items():
        for host in LOOPBACK:
            build(f"http://{host}:{port}")
        build("https://example.com")
    for host in LOOPBACK:
        CarbiumSocket(KEY, url=f"ws://{host}:{port}")
    planted.answer(200, ok(42), times=2)
    for host in ("127.0.0.1", "localhost"):
        assert Carbium(KEY, endpoint=f"http://{host}:{port}").get_slot() == 42
    assert len(planted.requests) == 2


def test_each_client_takes_only_its_own_scheme_family(no_network):
    """HTTP and stream clients take https (or http on loopback); the socket takes wss (or ws on loopback) and still maps
    an http or https URL to ws or wss, as before."""
    for endpoint in ("wss://example.com", "ws://127.0.0.1:9"):
        for name, build in BUILDERS.items():
            if name != "CarbiumSocket":
                refused(name, endpoint, lambda: build(endpoint))
        refused("CarbiumStream", endpoint, lambda: asyncio.run(CarbiumStream.connect(KEY, endpoint=endpoint)))
    assert CarbiumSocket(KEY, url="https://example.com").url == "wss://example.com"
    assert CarbiumSocket(KEY, url="http://127.0.0.1:9").url == "ws://127.0.0.1:9"


def test_an_address_the_connection_cannot_open_is_refused_without_quoting_it(no_network):
    """A fragment or an out-of-range port, which websockets would refuse with the URL in its message, and an
    international label that does not decode, which httpx would raise as idna's own error, quoting the host."""
    for name, make, address in [
        ("CarbiumSocket", lambda: CarbiumSocket(KEY, url="ws://127.0.0.1:9/x#session=abc123"), "session=abc123"),
        ("CarbiumSocket", lambda: CarbiumSocket(KEY, url="ws://127.0.0.1:65536/x"), "65536"),
        ("CarbiumSocket", lambda: CarbiumSocket(KEY, url="wss://xn--zz.example"), "xn--zz"),
        ("Carbium", lambda: Carbium(KEY, endpoint="https://xn--zz.example"), "xn--zz"),
        ("CarbiumAccount", lambda: CarbiumAccount(ACCT, base_url="https://xn--localhost"), "xn--localhost"),
    ]:
        refused(name, address, make)
