"""One JSON exchange over HTTP for the account, DCA and token clients. Nothing here retries: each client reads the
answer and decides, and these three APIs leave the retry to the caller."""
from __future__ import annotations

import ipaddress
import json
import re
from typing import Any, NamedTuple

import httpx

from .errors import CarbiumError, Cause

NOT_JSON: Any = object()  # Answer.json when the body is not JSON
_SAFE_INT = 2**53 - 1
HEADER_SAFE = re.compile(r"[\x21-\x7e]+")  # a credential that can go in a header: the HTTP library would quote any other in its error


def _exact(value: Any) -> Any:
    """Integers past 2^53 as decimal strings, as the TypeScript SDK sends a bigint: a JSON number that large is
    rounded by most readers."""
    if isinstance(value, int) and not isinstance(value, bool) and abs(value) > _SAFE_INT:
        return str(value)
    if isinstance(value, dict):
        return {key: _exact(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_exact(item) for item in value]
    return value


def _parse(text: str) -> Any:
    if not text.strip():
        return None
    try:
        return json.loads(text)
    except ValueError:
        return NOT_JSON


class Answer(NamedTuple):
    status: int
    headers: dict[str, str]  # names in lower case
    text: str
    json: Any  # None for an empty body, NOT_JSON when the body is not JSON


class Exchange(NamedTuple):
    """One request, built once and sent by the blocking or the async client."""

    kind: str  # the error kind of a failure: account, dca or tokens
    method: str  # the call's name, for errors
    verb: str
    url: str
    headers: dict[str, str]
    params: dict[str, Any] | None  # query values; None ones are left out
    body: Any  # sent as JSON; None sends no body
    timeout: float


_UNSAFE = re.compile(r"[^\x21-\x7e]|\\")  # a space, a control or non-ASCII character, or a backslash
# A key label anywhere (host, user, path at any depth, query, fragment), the subprotocol form api-key.<key>, or a
# parameter whose name is or ends in api-key, api_key, apiKey or token, in any case.
_KEY_IN_URL = re.compile(r"c_serv_|c_acct_|whsec_|api-key\.|(api[-_]?key|token)=", re.IGNORECASE)
_PERCENT = re.compile(r"%([0-9A-Fa-f]{2})")
_LOOPBACK_V4 = ipaddress.ip_network("127.0.0.0/8")


def _loopback(host: str) -> bool:
    """Whether the parsed host is provably this machine: localhost, an IPv4 address in 127.0.0.0/8 or the IPv6 address
    ::1. No name is looked up, and an IPv4-mapped or zoned address is not loopback (is_loopback says otherwise)."""
    if host == "localhost":
        return True
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return False
    if address.version == 4:
        return address in _LOOPBACK_V4
    return address.scope_id is None and int(address) == 1


def _decoded(text: str) -> str:
    """The text without tabs and line breaks (a URL parser drops them), percent-decoded until it no longer changes, so a
    split or encoded label or name reads as itself."""
    text = re.sub(r"[\t\n\r]", "", text)
    while (once := _PERCENT.sub(lambda m: chr(int(m[1], 16)), text)) != text:
        text = once
    return text


def checked(url: str, what: str, schemes: tuple[str, str] = ("https", "http")) -> httpx.URL:
    """The address parsed, as the connection will read it. It is refused now, without quoting it, if it carries a key or
    a token in any spelling or position (see _KEY_IN_URL; also percent-encoded or split by a tab or line break), and
    unless it is a schemes[0] address (https or wss), or a schemes[1] address (http or ws) for a loopback host, with a
    host name and no user or password."""
    if isinstance(url, str) and _KEY_IN_URL.search(_decoded(url)):
        raise CarbiumError("request", f"{what} must not carry a key or a token: pass the key as api_key, which is sent in a header (a key in a URL ends up in logs and referers)")
    try:
        parsed = None if _UNSAFE.search(url) else httpx.URL(url)
        host = parsed.host if parsed is not None else ""  # decodes an xn-- label, which can fail
    except (httpx.InvalidURL, TypeError, UnicodeError):
        parsed, host = None, ""
    if parsed is None or parsed.scheme not in schemes or not host:
        raise CarbiumError("request", f"{what} must be an absolute {schemes[0]} or {schemes[1]} address with a host name")
    if parsed.userinfo or "@" in url.partition("://")[2].split("/", 1)[0]:
        raise CarbiumError("request", f"{what} must not carry a user or password")
    if parsed.scheme == schemes[1] and not _loopback(host):
        raise CarbiumError("request", f"use https or wss for {what}: http and ws are only for a loopback host (localhost, 127.0.0.0/8 or [::1]), such as a local stand-in")
    return parsed


def checked_url(url: str, what: str) -> str:
    """An https address, or an http one for a loopback host, checked by checked()."""
    checked(url, what)
    return url


def scrubbed(answer: Answer, secret: str) -> Answer:
    """The answer with a credential the service echoed cut out, before any of it reaches an error."""
    if not secret or secret not in answer.text:
        return answer
    text = answer.text.replace(secret, "…")
    return answer._replace(text=text, json=_parse(text))


def _arguments(x: Exchange) -> dict[str, Any]:
    headers = {"accept": "application/json", **x.headers}
    content = None
    if x.body is not None:
        headers["content-type"] = "application/json"
        content = json.dumps(_exact(x.body), separators=(",", ":")).encode()
    params = {key: value for key, value in (x.params or {}).items() if value is not None}
    return {"method": x.verb, "url": x.url, "headers": headers, "params": params or None, "content": content, "timeout": x.timeout}


def answer_of(response: httpx.Response) -> Answer:
    return Answer(response.status_code, {k.lower(): v for k, v in response.headers.items()}, response.text, _parse(response.text))


def failed(x: Exchange, exc: httpx.HTTPError) -> CarbiumError:
    """The error for a call that got no answer. Its cause is a stand-in: the HTTP library's exception holds the request."""
    message = "the call timed out" if isinstance(exc, httpx.TimeoutException) else str(exc) or type(exc).__name__
    error = CarbiumError(x.kind, message, method=x.method, retryable=x.verb == "GET")
    error.__cause__ = Cause(exc)
    return error


def send(client: httpx.Client, x: Exchange) -> Answer:
    try:
        response = client.request(**_arguments(x))
    except httpx.HTTPError as exc:
        failure = failed(x, exc)
    else:
        return answer_of(response)
    raise failure  # outside the except block, so the original is not kept as the context either


async def asend(client: httpx.AsyncClient, x: Exchange) -> Answer:
    try:
        response = await client.request(**_arguments(x))
    except httpx.HTTPError as exc:
        failure = failed(x, exc)
    else:
        return answer_of(response)
    raise failure
