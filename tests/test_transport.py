"""The request and retry rules, each against a planted server. The cases mirror the TypeScript SDK's tests."""
from __future__ import annotations

import asyncio
import copy
import email.utils
import inspect
import json
import pickle
import sys
import threading
import time
import traceback

import pytest

from carbium import AsyncCarbium, Carbium, CarbiumAccount, CarbiumDca, CarbiumError, CarbiumSocket, CarbiumTokens, redact
from carbium.retry import Plan, decide_retry

from conftest import err, ok

KEY = "c_serv_" + "Test1234Key"  # a made-up key, joined here so no file holds one whole


def client(planted, **options) -> Carbium:
    return Carbium(KEY, endpoint=planted.url, _jitter=lambda: 0, **options)


def failure(call) -> CarbiumError:
    with pytest.raises(CarbiumError) as caught:
        call()
    return caught.value


def test_a_429_waits_at_least_retry_after_then_sends_once_more(planted):
    planted.answer(429, err(-32005, "rate limit exceeded", "RATE_LIMITED"), {"Retry-After": "2"}).answer(200, ok(7))
    assert client(planted).get_slot() == 7
    assert len(planted.requests) == 2
    assert 2000 <= planted.gaps_ms[0] < 2600


def test_retry_after_ms_wins_over_retry_after(planted):
    planted.answer(429, err(-32005, "rate limit exceeded", "RATE_LIMITED"), {"Retry-After": "2", "retry-after-ms": "1200"}).answer(200, ok())
    client(planted).get_slot()
    assert 1200 <= planted.gaps_ms[0] < 1800


def test_credits_exhausted_is_never_sent_again(planted):
    planted.answer(402, err(-32002, "credits exhausted", "CREDITS_EXHAUSTED", retryable=False), {"Retry-After": "1"})
    e = failure(client(planted).get_slot)
    assert len(planted.requests) == 1
    assert (e.kind, e.retryable, e.retry_after_ms, e.request_id) == ("credits", False, 1000, "rid-1")
    assert e.message.endswith("credits exhausted (x-request-id: rid-1)")


def test_the_months_quotes_used_up_stops_the_free_plan_and_slows_a_paid_one(planted):
    ask = lambda: client(planted).quote(src_mint="a", dst_mint="b", amount_in=1, slippage_bps=50)
    planted.answer(402, err(-32002, "this month's quotes of the free plan are used up", "FREE_QUOTES_SPENT"))
    e = failure(ask)
    assert (len(planted.requests), e.kind, e.reason, e.retryable) == (1, "credits", "FREE_QUOTES_SPENT", False)
    planted.answer(429, err(-32005, "this month's quotes of your plan are used up", "QUOTES_SPENT"), {"retry-after-ms": "600"}).answer(200, ok({"quoteId": "q1"}))
    assert ask()["quoteId"] == "q1" and len(planted.requests) == 3
    assert 600 <= planted.gaps_ms[-1] < 1200


def test_a_node_error_with_the_same_code_is_not_a_credits_error(planted):
    planted.answer(200, err(-32002, "Transaction simulation failed"))
    e = failure(lambda: client(planted).rpc("simulateTransaction", ["AA=="]))
    assert (len(planted.requests), e.kind, e.reason) == (1, "node", None)


def test_credits_pending_waits_the_hint(planted):
    planted.answer(429, err(-32005, "credits pending", "CREDITS_PENDING"), {"retry-after-ms": "300"}).answer(200, ok())
    client(planted).get_slot()
    assert 300 <= planted.gaps_ms[0] < 900


def test_a_503_is_tried_four_times(planted):
    planted.answer(503, err(-32005, "load shed", "LOAD_SHED"), times=4)
    e = failure(client(planted).get_slot)
    assert (len(planted.requests), e.kind, e.retryable) == (4, "upstream", True)


def test_send_transaction_is_never_sent_twice(planted):
    planted.answer(503, err(-32011, "upstream down"))
    e = failure(lambda: client(planted).send_transaction("AA=="))
    assert (len(planted.requests), e.kind, e.method) == (1, "upstream", "sendTransaction")


def test_retry_off_sends_once_and_reports_the_hint(planted):
    planted.answer(429, err(-32005, "rate limit exceeded", "RATE_LIMITED"), {"retry-after-ms": "50"})
    e = failure(client(planted, retry=False).get_slot)
    assert (len(planted.requests), e.kind, e.retry_after_ms) == (1, "rate_limit", 50)


def test_a_hint_longer_than_the_cap_is_handed_to_the_caller(planted):
    planted.answer(503, err(-32011, "upstream down"), {"Retry-After": "60"})
    e = failure(client(planted).get_slot)
    assert (len(planted.requests), e.retry_after_ms, e.retryable) == (1, 60000, True)


def test_a_hint_longer_than_the_cap_on_a_200_answer_comes_back_at_once(planted):
    planted.answer(200, err(-32004, "Block not available for slot 5", retryAfterMs=5000)).answer(200, ok())
    started = time.monotonic()
    e = failure(lambda: client(planted, max_hint_ms=1000).get_block(5))
    assert time.monotonic() - started < 1 and (len(planted.requests), e.kind, e.code, e.retry_after_ms, e.retryable) == (1, "node", -32004, 5000, True)


def test_the_request_carries_the_key_in_a_header_and_nothing_else(planted):
    planted.answer(200, ok())
    client(planted).get_slot()
    sent = planted.requests[0]
    assert sent["path"] == "/" and sent["headers"]["x-api-key"] == KEY and "authorization" not in sent["headers"]
    assert sent["headers"]["solana-client"].startswith("python/carbium@")
    assert list(sent["json"]) == ["jsonrpc", "id", "method", "params"] and sent["json"]["params"] == []
    assert KEY not in sent["path"]


def test_version_one_transactions_are_asked_for_unless_the_caller_chose(planted):
    planted.answer(200, ok(None), times=3)
    c = client(planted)
    c.get_transaction("sig")
    c.get_block(5, {"transactionDetails": "none"})
    c.get_transaction("sig", {"maxSupportedTransactionVersion": 0})
    sent = [r["json"]["params"] for r in planted.requests]
    assert sent[0] == ["sig", {"maxSupportedTransactionVersion": 1}]
    assert sent[1] == [5, {"transactionDetails": "none", "maxSupportedTransactionVersion": 1}]
    assert sent[2] == ["sig", {"maxSupportedTransactionVersion": 0}]


def test_a_busy_index_is_tried_at_most_4_times_as_every_429_and_the_caller_can_only_lower_that(planted):
    planted.answer(429, err(-32010, "index busy", "CHOT_INDEX_UNAVAILABLE"), times=6)
    failure(client(planted).get_slot)
    assert len(planted.requests) == 4
    planted.requests.clear()
    failure(client(planted, max_attempts=2).get_slot)
    assert len(planted.requests) == 2


def test_a_node_behind_the_asked_slot_waits_for_it_to_catch_up(planted):
    planted.answer(200, err(-32016, "Minimum context slot has not been reached", contextSlot=100)).answer(200, ok())
    client(planted).get_balance("So11111111111111111111111111111111111111112", {"minContextSlot": 105})
    assert 1100 <= planted.gaps_ms[0] < 1700


def test_a_timeout_is_a_network_error_with_no_answer_tried_4_times_and_keeps_its_cause(planted):
    planted.answer(200, ok(), delay=1.5, times=4)
    e = failure(client(planted, timeout=0.15).get_slot)
    assert (len(planted.requests), e.kind, e.http_status) == (4, "transport", 0)
    assert e.__cause__ is not None and "timeout" in e.__cause__.type_name.lower()


def test_the_three_503_not_configured_answers_are_sent_once_and_another_quote_upstream_503_is_retried(planted):
    for message in ("quote upstream not configured", "swap upstream not configured", "quote plane upstream not configured"):
        planted.requests.clear(), planted.script.clear()
        planted.answer(503, err(-32011, message))
        assert (failure(client(planted).get_slot).http_status, len(planted.requests)) == (503, 1), message
    planted.requests.clear(), planted.script.clear()
    planted.answer(503, err(-32011, "quote upstream stale")).answer(200, ok(1))
    assert client(planted).get_slot() == 1 and len(planted.requests) == 2


def test_the_guides_at_most_4_rows_compat_verbs_and_the_internal_error_ones_are_tried_4_times_another_message_once(planted):
    for status, error in ((503, err(-32011, "compat verbs not initialised")), (200, err(-32603, "Internal error")),
                          (200, err(-32603, "das upstream refused the request"))):
        planted.requests.clear(), planted.script.clear()
        planted.answer(status, error, times=4)
        assert (failure(client(planted).get_slot).retryable, len(planted.requests)) == (True, 4), error
    planted.requests.clear(), planted.script.clear()
    planted.answer(200, err(-32603, "boom"))
    failure(client(planted).get_slot)
    assert len(planted.requests) == 1


def test_upstream_rpc_unavailable_waits_its_retry_after_then_the_standard_backoff(planted):
    planted.answer(503, err(-32011, "upstream RPC unavailable, retry later"), {"Retry-After": "2"})
    planted.answer(503, err(-32011, "upstream RPC unavailable, retry later")).answer(200, ok(7))
    assert client(planted).get_slot() == 7 and len(planted.requests) == 3
    assert 2000 <= planted.gaps_ms[0] < 2600 and 500 <= planted.gaps_ms[1] < 1000, planted.gaps_ms


def test_a_500_on_a_read_is_retried_and_a_500_on_a_send_is_not(planted):
    planted.answer(500, err(-32603, "Internal error")).answer(200, ok(5))
    assert client(planted).get_slot() == 5 and len(planted.requests) == 2
    planted.requests.clear()
    planted.answer(500, err(-32603, "Internal error"))
    e = failure(lambda: client(planted).send_transaction("AA=="))
    assert (len(planted.requests), e.http_status) == (1, 500)


def test_an_answer_that_is_not_json_rpc_is_an_upstream_error(planted):
    planted.answer(200, raw="null").answer(200, raw="<html>bad gateway</html>")
    first = failure(client(planted).get_slot)
    second = failure(client(planted).get_slot)
    assert (first.kind, first.request_id) == ("upstream", "rid-1")
    assert second.kind == "upstream" and "bad gateway" in second.message
    assert len(planted.requests) == 2


def test_a_network_error_keeps_its_cause():
    e = failure(Carbium(KEY, endpoint="http://127.0.0.1:9", max_attempts=1, _jitter=lambda: 0).get_slot)
    assert (e.kind, e.http_status, e.retryable) == ("transport", 0, True) and e.__cause__ is not None


def test_a_send_with_skip_preflight_needs_no_compute_permit_and_two_get_block_calls_share_a_batch(planted):
    planted.answer(200, [{"jsonrpc": "2.0", "id": i, "result": None} for i in range(1, 5)])
    results = client(planted).batch([("simulateTransaction", ["a"]), ("sendTransaction", ["b", {"skipPreflight": True}]), ("getBlock", [1]), ("getBlock", [2])])
    assert len(results) == 4 and [r["method"] for r in planted.requests[0]["json"]] == ["simulateTransaction", "sendTransaction", "getBlock", "getBlock"]


def test_a_batch_the_service_would_refuse_is_refused_before_it_is_sent(planted):
    c = client(planted)
    many_keys = ["So11111111111111111111111111111111111111112"] * 2000
    for calls, expect in [
        ([], "1 to 100"),
        ([("getSlot", [])] * 101, "1 to 100"),
        ([("getProgramAccounts", ["x"])], "cannot be sent in a batch"),
        ([("quote", {})], "cannot be sent in a batch"),
        ([("getAsset", {"id": "x"}), ("getSlot", [])], "only with other DAS"),
        ([("getAccountInfo", ["a"]), ("getAccountInfo", ["b"]), ("getAccountInfo", ["c"])], "at most 2"),
        ([("getMultipleAccounts", [many_keys])], "51200"),
        ([("notAMethod", [])], "not a method"),
        ([("simulateTransaction", ["a"]), ("simulateTransaction", ["b"])], "compute permit"),
        ([("simulateTransaction", ["a"]), ("sendTransaction", ["b"])], "compute permit"),
        ([("getBlock", [1]), ("getBlock", [2]), ("getBlock", [3])], "getBlock calls, not 3"),
        ([("getSlot", []), ("getTokenLargestAccounts", ["m"])], "cannot be sent in a batch"),
    ]:
        e = failure(lambda: c.batch(calls))
        assert e.kind == "request" and expect in e.message, (calls[:1], e.message)
    assert planted.requests == []
    assert failure(lambda: c.batch([("notAMethod", [])])).code == -32601


def test_a_batch_comes_back_in_the_order_it_was_sent(planted):
    planted.answer(200, [err(-32602, "invalid params", id=2), ok("second", id=3), ok("first", id=1)])
    out = client(planted).batch([("getSlot", []), ("getBalance", [1]), ("getBlockHeight", [])])
    assert [entry["ok"] for entry in out] == [True, False, True]
    assert (out[0]["result"], out[2]["result"]) == ("first", "second")
    assert (out[1]["error"].kind, out[1]["error"].method) == ("request", "getBalance")


def test_a_batch_refused_as_a_whole_raises_once(planted):
    planted.answer(400, [err(-32600, "batch too large", "BATCH_TOO_LARGE", id=None)])
    planted.answer(200, [err(-32600, "scan not batchable", "SCAN_NOT_BATCHABLE", id=1), err(-32600, "scan not batchable", "SCAN_NOT_BATCHABLE", id=2)])
    c = client(planted)
    assert failure(lambda: c.batch([("getSlot", [])])).kind == "request"
    assert failure(lambda: c.batch([("getSlot", []), ("getBlockHeight", [])])).reason == "SCAN_NOT_BATCHABLE"


def test_no_key_or_secret_survives_in_anything_an_error_shows(planted):
    leaked = KEY + "Leaked"
    account, secret = "c_acct_" + "Abc123Def456", "whsec_" + "MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"
    text = f"bad key {leaked} and {account} and {secret} at https://x.example/?api-key={leaked}"
    planted.answer(401, err(-32001, text, "UNKNOWN_KEY", detail={"echo": [text]}))
    e = failure(client(planted).get_slot)
    shown = " ".join([str(e), repr(e), e.message, json.dumps(e.data), repr(e.args)])
    for value in (leaked, account, secret):
        assert value not in shown
    assert "c_serv_…" in shown and "api-key=…" in shown
    assert KEY not in repr(client(planted)) and KEY not in str(client(planted))


def test_a_key_is_cut_wherever_its_label_appears_after_a_letter_a_digit_an_underscore_or_a_symbol():
    tail = "ABCDEFGHIJKLMNOP"
    assert redact("1c_acct_" + tail) == "1c_acct_…"  # a digit before the label let it through whole
    assert redact("xc_serv_" + tail) == "xc_serv_…"  # and a letter
    assert redact("x_c_serv_" + tail) == "x_c_serv_…"  # \b let it through whole
    assert redact("_whsec_" + tail) == "_whsec_…"
    assert redact("id=_c_acct_" + tail + " and (c_serv_" + tail + ")") == "id=_c_acct_… and (c_serv_…)"
    # the accepted cost: a label inside a longer word loses its tail too
    assert redact("sync" + "_acct_balance and magi" + "c_serv_" + "status") == "sync" + "_acct_… and magi" + "c_serv_…"


def test_a_key_split_by_a_character_that_does_not_show_is_cut_whole_and_other_text_keeps_its_characters():
    key = "c_serv_" + "AbCdEfGhTailTailTail"
    escaped = ["\\u200b", "\\u0000", "\\udb40\\udc41", "\\u{200b}", "\\0", "\\x00", "\\b", "\\U000e0041"]  # as raw JSON, Rust, Go or Python text writes one
    for hidden in [*"\0\x7f\u00ad\u180e\u200b\u202e\u2060\ufe0f\ufeff\U000e0041", *escaped]:
        for at in (3, 9, 15):  # in the label, right after it, and later: the part after the split went through
            assert redact(f"bad key {key[:at]}{hidden}{key[at:]}, stop") == "bad key c_serv_…, stop", (ascii(hidden), at)
    assert redact("?api-\u200bkey=" + "a1b2c3" + "\u200bd4&x=1") == "?api-key=…&x=1"
    for plain in ("a \U0001f469\u200d\U0001f4bb here", "C:\\bin\\u200b"):
        assert redact(plain) == plain


def test_a_key_in_an_errors_code_reason_or_request_id_is_cut_as_in_its_message():
    key = "c_serv_" + "AbCdEfGhTailTailTail"
    e = CarbiumError("dca", "refused", code=f"bad_{key}", reason=f"R {key}", request_id=f"r-{key}")
    assert (e.code, e.reason, e.request_id, e.message) == ("bad_c_serv_…", "R c_serv_…", "r-c_serv_…", "refused (x-request-id: r-c_serv_…)")


def test_a_key_of_the_wrong_kind_is_refused_at_once():
    assert failure(lambda: Carbium("c_acct_" + "Abc123")).kind == "auth"
    assert failure(lambda: Carbium("not a key")).kind == "auth"
    assert KEY not in failure(lambda: Carbium(KEY + "!")).message
    Carbium("").close()  # an empty key means keyless


def test_a_name_the_services_do_not_serve_is_refused_before_it_is_sent(planted):
    e = failure(lambda: client(planted).rpc("notAMethod"))
    assert (e.kind, e.code, planted.requests) == ("request", -32601, [])


def test_the_async_client_follows_the_same_rules(planted):
    planted.answer(429, err(-32005, "rate limit exceeded", "RATE_LIMITED"), {"retry-after-ms": "300"}).answer(200, ok(9))
    planted.answer(402, err(-32002, "credits exhausted", "CREDITS_EXHAUSTED"))

    async def run():
        async with AsyncCarbium(KEY, endpoint=planted.url, _jitter=lambda: 0) as c:
            first = await c.get_slot()
            with pytest.raises(CarbiumError) as caught:
                await c.get_slot()
            return first, caught.value

    first, e = asyncio.run(run())
    assert first == 9 and 300 <= planted.gaps_ms[0] < 900
    assert (e.kind, len(planted.requests)) == ("credits", 3)


SOL, USDC, SYSTEM = "So11111111111111111111111111111111111111112", "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v", "11111111111111111111111111111111"


ACCT = "c_acct_" + "Test1234Acct"
ADDRESS = "So11111111111111111111111111111111111111112"


def reachable(value, depth: int = 4) -> list[str]:
    """The repr of everything reachable from a value: an exception's chain and args, and every attribute, a few levels down."""
    out, seen, todo = [], set(), [(value, 0)]
    while todo and len(out) < 5000:
        item, level = todo.pop()
        if id(item) in seen or item is None:
            continue
        seen.add(id(item))
        try:
            out.append(repr(item))
        except Exception:
            continue
        if level >= depth or isinstance(item, (str, bytes, int, float, bool)):
            continue
        children = list(item) if isinstance(item, (list, tuple, set)) else list(item.values()) + list(item) if isinstance(item, dict) else []
        for name in dir(item):
            if name.startswith("__") and name not in ("__cause__", "__context__"):
                continue
            try:
                child = getattr(item, name)
            except Exception:
                continue
            if not callable(child) or isinstance(child, BaseException):
                children.append(child)
        todo += [(child, level + 1) for child in children]
    return out


def test_a_transport_failures_whole_chain_holds_no_key():
    for call, held in ((Carbium(KEY, endpoint="http://127.0.0.1:9", max_attempts=1).get_slot, KEY),
                       (CarbiumAccount(ACCT, base_url="http://127.0.0.1:9").keys_list, ACCT)):
        e = failure(call)
        assert e.__cause__ is not None and "ConnectError" in str(e.__cause__)
        shown = "".join(traceback.format_exception(e)) + " ".join(reachable(e.__cause__)) + " ".join(reachable(e.__context__))
        assert held not in shown, held


def test_a_key_with_a_trailing_newline_is_refused_at_construction():
    for make, held in ((lambda: Carbium(KEY + "\n"), KEY), (lambda: AsyncCarbium(KEY + "\n"), KEY), (lambda: CarbiumSocket(KEY + "\n"), KEY),
                       (lambda: CarbiumAccount(ACCT + "\n"), ACCT)):
        e = failure(make)
        assert e.kind == "auth" and held not in e.message


def test_batch_errors_carry_retryable_the_wait_and_the_request_id(planted):
    planted.answer(200, [ok(1, id=1), err(-32005, "busy", id=2, retryAfterMs=700), err(-32602, "invalid params", id=3)])
    planted.answer(200, [err(-32600, "scan not batchable", "SCAN_NOT_BATCHABLE", id=4, retryable=False), err(-32600, "scan not batchable", "SCAN_NOT_BATCHABLE", id=5, retryable=False)])
    c = client(planted)
    out = c.batch([("getSlot", []), ("getBalance", ["x"]), ("getBlockHeight", [])])
    busy, bad = out[1]["error"], out[2]["error"]
    assert (busy.retryable, busy.retry_after_ms, busy.request_id) == (True, 700, "rid-1")
    assert (bad.retryable, bad.retry_after_ms, bad.request_id) == (False, None, "rid-1")
    whole = failure(lambda: c.batch([("getSlot", []), ("getBlockHeight", [])]))
    assert (whole.retryable, whole.request_id, whole.reason) == (False, "rid-2", "SCAN_NOT_BATCHABLE")


PAGE = ("getSignaturesForAddress", ["a"])
ASSET = ("getAsset", {"id": "x"})


def history(id, **data) -> dict:
    return err(-32011, "address history index temporarily unavailable, retry", "HISTORY_INDEX_UNAVAILABLE", id=id, **{"retryable": True, **data})


def das_timeout(id) -> dict:
    return err(-32011, "das upstream timed out", id=id)


def sent_ids(planted) -> list[list[int]]:
    return [[call["id"] for call in r["json"]] for r in planted.requests]


def run_batch(kind: str, planted, calls) -> list[dict]:
    if kind == "sync":
        return client(planted).batch(calls)

    async def run():
        async with AsyncCarbium(KEY, endpoint=planted.url, _jitter=lambda: 0) as c:
            return await c.batch(calls)

    return asyncio.run(run())


@pytest.fixture
def waits(monkeypatch) -> list[float]:
    """The waits of a sync client in milliseconds, recorded and not slept."""
    waited: list[float] = []
    monkeypatch.setattr("carbium.transport.time.sleep", lambda seconds: waited.append(seconds * 1000))
    return waited


@pytest.mark.parametrize("kind", ["sync", "async"])
def test_a_batchs_refused_history_page_is_sent_again_alone_and_the_results_keep_their_order(planted, kind):
    planted.answer(200, [ok("height", id=3), history(2), ok("slot", id=1)]).answer(200, [ok("page", id=2)])
    out = run_batch(kind, planted, [("getSlot", []), PAGE, ("getBlockHeight", [])])
    assert out == [{"ok": True, "result": "slot"}, {"ok": True, "result": "page"}, {"ok": True, "result": "height"}]
    assert planted.requests[1]["json"] == [planted.requests[0]["json"][1]] and len(planted.requests) == 2
    assert 1000 <= planted.gaps_ms[0] < 1600


@pytest.mark.parametrize("kind", ["sync", "async"])
@pytest.mark.parametrize("late", [[2], [2, 3]])
def test_a_das_batchs_timed_out_calls_are_sent_again_without_the_others(planted, kind, late):
    planted.answer(200, [das_timeout(i) if i in late else ok(i, id=i) for i in (1, 2, 3)]).answer(200, [ok(i, id=i) for i in reversed(late)])
    assert run_batch(kind, planted, [ASSET] * 3) == [{"ok": True, "result": i} for i in (1, 2, 3)]
    assert sent_ids(planted) == [[1, 2, 3], late]
    assert 250 <= planted.gaps_ms[0] < 850


@pytest.mark.parametrize("pages", [1, 2])
@pytest.mark.parametrize("options, expect", [({}, [1000, 2000, 4000]), ({"max_attempts": 2}, [1000]), ({"retry": False}, [])])
def test_a_batch_of_history_pages_that_never_clear_gives_each_its_own_error(planted, waits, pages, options, expect):
    planted.answer(200, [history(i + 1) for i in range(pages)])
    out = client(planted, **options).batch([PAGE] * pages)
    assert waits == expect and sent_ids(planted) == [list(range(1, pages + 1))] * (len(expect) + 1)
    assert [(e["error"].code, e["error"].reason, e["error"].method, e["error"].retryable) for e in out] == [
        (-32011, "HISTORY_INDEX_UNAVAILABLE", "getSignaturesForAddress", True)] * pages
    assert {e["error"].request_id for e in out} == {f"rid-{len(expect) + 1}"}  # its last answer's


@pytest.mark.parametrize("status", [429, 503])
def test_one_attempt_count_covers_a_batch_and_what_it_sends_again(planted, waits, status):
    planted.answer(status, err(-32005, "slow down", "RATE_LIMITED")).answer(200, [ok(7, id=1), history(2)]).answer(200, [history(2)])
    out = client(planted).batch([("getSlot", []), PAGE])
    assert sent_ids(planted) == [[1, 2], [1, 2], [2], [2]] and waits == [250, 2000, 4000]
    assert out[0] == {"ok": True, "result": 7} and out[1]["error"].reason == "HISTORY_INDEX_UNAVAILABLE"


@pytest.mark.parametrize("status, body, requests", [
    (402, err(-32002, "credits exhausted", "CREDITS_EXHAUSTED", retryable=False), 2),
    (503, err(-32011, "upstream down"), 4),
    (200, {"not": "json-rpc"}, 2),
    (200, err(-32601, "method not found"), 2),
    (200, [], 2),
    (200, [{"jsonrpc": "2.0", "id": 2}], 2),  # neither result nor error
    (200, [err(-32600, "batch too large", "BATCH_TOO_LARGE", id=None)], 2),
    (200, [{**ok("stray"), "id": [2]}, ok("stray", id=1)], 2),  # an id no call has, and one already answered
])
@pytest.mark.parametrize("kind", ["sync", "async"])
def test_a_failed_resend_loses_no_answer_and_leaves_the_element_its_own_error(planted, waits, kind, status, body, requests):
    planted.answer(200, [ok(7, id=1), history(2)]).answer(status, body)
    out = run_batch(kind, planted, [("getSlot", []), PAGE])
    assert sent_ids(planted) == [[1, 2]] + [[2]] * (requests - 1)
    assert out[0] == {"ok": True, "result": 7}
    assert (out[1]["error"].code, out[1]["error"].reason, out[1]["error"].request_id) == (-32011, "HISTORY_INDEX_UNAVAILABLE", "rid-1")


def test_a_client_closed_while_a_batch_waits_still_returns_the_answers_it_holds(planted, monkeypatch):
    planted.answer(200, [ok(7, id=1), history(2)])
    c = client(planted)
    monkeypatch.setattr("carbium.transport.time.sleep", lambda seconds: c.close())
    out = c.batch([("getSlot", []), PAGE])
    assert out[0] == {"ok": True, "result": 7} and out[1]["error"].code == -32011 and len(planted.requests) == 1


def test_cancelling_an_async_batch_while_it_waits_cancels_it(planted):
    planted.answer(200, [ok(7, id=1), history(2)])

    async def run():
        async with AsyncCarbium(KEY, endpoint=planted.url, _jitter=lambda: 0) as c:
            task = asyncio.create_task(c.batch([("getSlot", []), PAGE]))
            await asyncio.sleep(0.5)  # answered, and inside the 1 s wait
            task.cancel()
            await task

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(run())
    assert len(planted.requests) == 1


def test_only_the_two_elements_the_guide_names_are_ever_sent_again(planted, waits):
    others = [err(-32005, "busy", id=2), err(-32602, "invalid params", id=3), err(-32011, "upstream down", id=4), history(5, retryable=False)]
    planted.answer(200, [history(1), *others]).answer(200, [ok("page", id=1)])
    out = client(planted).batch([PAGE, ("getSlot", []), ("getBalance", ["x"]), ("getHealth", []), PAGE])
    assert sent_ids(planted) == [[1, 2, 3, 4, 5], [1]] and out[0] == {"ok": True, "result": "page"}
    assert [e["error"].code for e in out[1:]] == [-32005, -32602, -32011, -32011]


@pytest.mark.parametrize("kind", ["sync", "async"])
@pytest.mark.parametrize("send", [1, 2])
def test_a_batch_holding_a_send_is_never_sent_again_and_returns_its_signature_at_once(planted, waits, kind, send):
    planted.answer(200, [ok("signature", id=send), history(3 - send)])
    calls = [("sendTransaction", ["AA=="]), PAGE]
    out = run_batch(kind, planted, calls if send == 1 else calls[::-1])
    assert (len(planted.requests), waits) == (1, []) and out[send - 1] == {"ok": True, "result": "signature"}
    assert out[2 - send]["error"].retryable is True


def test_a_batch_element_whose_hint_is_over_the_cap_is_not_waited_for(planted, waits):
    planted.answer(200, [ok(7, id=1), history(2)], {"Retry-After": "60"})
    out = client(planted).batch([("getSlot", []), PAGE])
    assert (len(planted.requests), waits, out[1]["error"].retry_after_ms) == (1, [], 60000)


def test_the_retry_table_has_a_row_for_a_refused_history_page_in_a_batch():
    row = {"method": "getSignaturesForAddress", "status": 200, "code": -32011, "reason": "HISTORY_INDEX_UNAVAILABLE"}
    assert decide_retry(**row) == Plan(1000, 4000, 4)
    assert decide_retry(**row, retryable=False) is None and decide_retry(**{**row, "method": "sendTransaction"}) is None
    assert decide_retry(**{**row, "reason": "ANOTHER"}) is None and decide_retry(**{**row, "code": -32010}) is None


def test_an_error_survives_pickle_and_copy_with_every_field():
    e = CarbiumError("rate_limit", "slow down", http_status=429, code=-32005, reason="RATE_LIMITED", retryable=True, retry_after_ms=300,
                     request_id="rid-9", method="getSlot", data={"echo": [1, {"a": None}]})
    for twin in (pickle.loads(pickle.dumps(e)), copy.copy(e), copy.deepcopy(e)):
        assert type(twin) is CarbiumError and vars(twin) == vars(e) and (str(twin), twin.args) == (str(e), e.args)


def test_a_node_behind_with_no_context_slot_waits_the_floor_and_a_hint_wins_over_the_row(planted):
    planted.answer(200, err(-32016, "Minimum context slot has not been reached")).answer(200, ok())
    planted.answer(200, err(-32016, "Minimum context slot has not been reached", contextSlot=104, retryAfterMs=1500)).answer(200, ok())
    c = client(planted)
    c.get_balance(ADDRESS, {"minContextSlot": 105})
    c.get_balance(ADDRESS, {"minContextSlot": 105})
    assert planted.gaps_ms[0] < 1000, planted.gaps_ms
    assert 1500 <= planted.gaps_ms[2] < 2100, planted.gaps_ms


def test_bad_params_are_sent_once_but_a_walk_that_read_no_history_is_sent_again(planted):
    planted.answer(200, err(-32602, "invalid params: Invalid param: WrongSize"))
    planted.answer(200, err(-32602, "the walk read no history: the validator answered no page within the walk's time budget")).answer(200, ok({"data": []}))
    c = client(planted)
    e = failure(lambda: c.get_transactions_for_address(ADDRESS))
    assert (len(planted.requests), e.kind, e.code, e.retryable) == (1, "request", -32602, False)
    assert c.get_transactions_for_address(ADDRESS) == {"data": []}
    assert [r["json"]["method"] for r in planted.requests] == ["getTransactionsForAddress"] * 3 and 250 <= planted.gaps_ms[1] < 850, planted.gaps_ms


def test_a_walk_that_read_no_history_the_message_decides_not_the_filter(planted):
    stays = "the walk read no history: a token filter's pages come from the address history index, and it has none for this request. Check the address, the commitment (confirmed or finalized) and the paginationToken, which is a signature an earlier page of this method returned"
    passes = "the walk read no history: the validator answered no page within the walk's time budget, or answered an error. Retry; if it persists, check the address and paginationToken"
    planted.answer(200, err(-32602, stays)).answer(200, err(-32602, passes)).answer(200, ok({"data": []}))
    c, wallet = client(planted), {"filters": {"tokenAccounts": "balanceChanged"}}
    e = failure(lambda: c.get_transactions_for_address(ADDRESS, wallet))
    assert (len(planted.requests), e.kind, e.code, e.retryable) == (1, "request", -32602, False)
    assert c.get_transactions_for_address(ADDRESS, wallet) == {"data": []} and len(planted.requests) == 3


def test_an_endpoint_that_is_not_an_http_address_is_refused_at_construction():
    for bad in ("http://[::1", "ftp://x", "https://", "not a url", "http://exa\x00mple.com"):
        for make in (lambda: Carbium(KEY, endpoint=bad), lambda: CarbiumAccount(ACCT, base_url=bad), lambda: CarbiumDca(base_url=bad), lambda: CarbiumTokens(base_url=bad)):
            assert failure(make).kind == "request", bad


def test_threads_sharing_a_client_never_get_the_same_call_id():
    c, ids, lock = Carbium(KEY), [], threading.Lock()

    def work():
        mine = [c._transport._one("getSlot", None)["id"] for _ in range(20000)]
        with lock:
            ids.extend(mine)

    before = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)
    try:
        threads = [threading.Thread(target=work) for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
    finally:
        sys.setswitchinterval(before)
    assert len(set(ids)) == len(ids) == 160000


def test_a_429_marked_not_retryable_is_sent_once(planted):
    planted.answer(429, err(-32005, "rate limit exceeded", "RATE_LIMITED", retryable=False), times=3)
    e = failure(client(planted).get_slot)
    assert (len(planted.requests), e.kind, e.retryable) == (1, "rate_limit", False)


@pytest.mark.parametrize("kind", ["sync", "async"])
@pytest.mark.parametrize("calls", [[("sendTransaction", ["AA=="]), ("getSlot", [])], [("getSlot", []), ("sendTransaction", ["AA=="])]])
def test_a_batch_holding_send_transaction_is_sent_once_on_a_429(planted, kind, calls):
    planted.answer(429, err(-32005, "rate limit exceeded", "RATE_LIMITED"), times=3)
    e = failure(lambda: run_batch(kind, planted, calls))
    assert (len(planted.requests), e.kind) == (1, "rate_limit")


def test_the_hint_in_the_error_data_sets_the_wait_and_wins_over_retry_after(planted):
    planted.answer(429, err(-32005, "rate limit exceeded", "RATE_LIMITED", retryAfterMs=1200), {"Retry-After": "3"}).answer(200, ok())
    client(planted).get_slot()
    assert 1200 <= planted.gaps_ms[0] < 1800, planted.gaps_ms


def test_a_retry_after_date_sets_the_wait(planted):
    planted.answer(429, err(-32005, "rate limit exceeded", "RATE_LIMITED"), {"Retry-After": email.utils.formatdate(time.time() + 3, usegmt=True)}).answer(200, ok())
    client(planted).get_slot()
    assert 1900 <= planted.gaps_ms[0] < 3600, planted.gaps_ms


def test_a_quote_with_no_route_under_the_account_cap_is_a_route_error_sent_once(planted):
    planted.answer(200, err(-32055, "no route fits the account cap", why="accounts_over_cap"), times=4)
    e = failure(lambda: client(planted).quote(src_mint=SOL, dst_mint=USDC, amount_in=1, slippage_bps=50, swapTag=1))
    assert (e.kind, e.code, e.http_status, e.retryable, len(planted.requests)) == ("route", -32055, 200, False, 1)


def test_a_plain_text_400_from_the_door_is_a_request_error_with_its_text_and_an_echoed_key_cut(planted):
    text = "Failed to parse the request body"
    planted.answer(400, raw=text, content_type="text/plain").answer(400, raw=f"bad key {KEY}Leaked", content_type="text/plain")
    e = failure(lambda: client(planted).get_slot())
    assert (e.kind, e.http_status, e.code, e.method, e.message) == ("request", 400, None, "getSlot", f"{text} (x-request-id: rid-1)")
    leaked = failure(lambda: client(planted).get_slot())
    assert KEY not in str(leaked) and "c_serv_…" in str(leaked)
    assert len(planted.requests) == 2


def test_a_quote_with_no_route_is_a_route_error_sent_once_with_its_why_as_served(planted):
    planted.answer(200, err(-32051, "no route", reason="no_route", why="curve_room_exceeded"), times=4)
    e = failure(lambda: client(planted).quote(src_mint=SOL, dst_mint=USDC, amount_in=1, slippage_bps=50))
    assert (e.kind, e.code, e.http_status, e.retryable, e.data["why"], len(planted.requests)) == ("route", -32051, 200, False, "curve_room_exceeded", 1)


def test_a_quote_sends_the_account_cap_and_the_integrator_fee_under_their_long_names_and_leaves_unset_ones_out(planted):
    planted.answer(200, ok({"quoteId": "q"}), times=2)
    c = client(planted)
    c.quote(src_mint=SOL, dst_mint=USDC, amount_in=1, slippage_bps=50, maxAccounts=8, integrator_fee_bps=25, integrator_fee_account=SYSTEM)
    c.quote(src_mint=SOL, dst_mint=USDC, amount_in=1, slippage_bps=50)
    base = {"src_mint": SOL, "dst_mint": USDC, "amount_in": 1, "slippage_bps": 50}
    assert [r["json"]["params"] for r in planted.requests] == [{**base, "maxAccounts": 8, "integrator_fee_bps": 25, "integrator_fee_account": SYSTEM}, base]


def test_a_quote_sends_the_signing_wallet_usd_and_xmm_and_a_swap_sends_its_fee_payer(planted):
    planted.answer(200, ok({"quoteId": "q", "feeSkipped": "waived"}))
    planted.answer(200, ok({"transaction": "t", "feeSkipped": "waived", "feePayer": SYSTEM}))
    c = client(planted)
    assert c.quote(src_mint=SOL, dst_mint=USDC, amount_in=1, slippage_bps=50, user_pubkey=SYSTEM, usd=True, xmm=0)["feeSkipped"] == "waived"
    c.swap(quote_id="q", user_pubkey=SYSTEM, fee_payer=SYSTEM)
    assert [r["json"]["params"] for r in planted.requests] == [
        {"src_mint": SOL, "dst_mint": USDC, "amount_in": 1, "slippage_bps": 50, "user_pubkey": SYSTEM, "usd": True, "xmm": 0},
        {"quote_id": "q", "user_pubkey": SYSTEM, "fee_payer": SYSTEM},
    ]


PAYER, USER = "cqVSBkuQq8HkkY81uuVbSJGMvV2YJ1inQawDdGjC9P8", "HA7t8N44QvoyGyLMYH7NhgiNFeVeUsYQGhtGgMPoQmKa"
# Two recorded answers of the exchange as the service renders them, their transactions cut: one names an account the payer opens, one none.
SPONSORED = [json.loads(text) for text in (
    '''{"transaction":"AQ==","blockhash":"Cvr8SMJ22TF5WtLCbJ9yHoJkj83gR419RxqCXRuRpU6R","lastValidBlockHeight":464358718,"minAmountOut":"296837","computeUnitLimit":193889,"priorityFeeLamports":"1939","rentLamports":"754475","ataCreates":1,"swapTag":1,"feePayer":"cqVSBkuQq8HkkY81uuVbSJGMvV2YJ1inQawDdGjC9P8","repaid":false,"networkFeeLamports":"11939","lendLamports":"754475","payerMaxLamports":"1520889","payerAccounts":[{"address":"DUwis9V8SX7rt8qUNQCNX8YNPpjD448XDkDs1Ubuo2zw","owner":"HA7t8N44QvoyGyLMYH7NhgiNFeVeUsYQGhtGgMPoQmKa","mint":"EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v","lamports":"754475"}],"feeSkipped":"waived"}''',
    '''{"transaction":"AQ==","blockhash":"7QRzYixq3d2Sw5XD3aHQjuqTE47JDns6FkFLBjMG9a8X","lastValidBlockHeight":464358655,"minAmountOut":"296951","computeUnitLimit":222639,"priorityFeeLamports":"2226","rentLamports":"754475","ataCreates":1,"txVersion":1,"feePayer":"cqVSBkuQq8HkkY81uuVbSJGMvV2YJ1inQawDdGjC9P8","repaid":false,"networkFeeLamports":"12226","lendLamports":"754475","payerMaxLamports":"766701","payerAccounts":[],"feeSkipped":"waived"}''')]


@pytest.mark.parametrize("client_type", [Carbium, AsyncCarbium])
def test_swap_sponsored_sends_a_payer_that_is_not_repaid_and_reads_back_what_it_can_cost(planted, client_type):
    for answer in SPONSORED:
        planted.answer(200, ok(answer))
    c = client_type(KEY, endpoint=planted.url)
    ask = lambda **more: (lambda out: asyncio.run(out) if inspect.isawaitable(out) else out)(c.swap_sponsored(quote_id="q", user_pubkey=USER, payer=PAYER, **more))
    swap = ask()
    assert (swap["feePayer"], swap["repaid"], swap["networkFeeLamports"], swap["lendLamports"], swap["payerMaxLamports"]) == (PAYER, False, "11939", "754475", "1520889")
    assert [(a["address"], a["owner"], a["mint"], a["lamports"]) for a in swap["payerAccounts"]] == [
        ("DUwis9V8SX7rt8qUNQCNX8YNPpjD448XDkDs1Ubuo2zw", USER, "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v", "754475")]
    assert ask(compute_unit_price_micro_lamports=10_000) == SPONSORED[1]
    payer = {"key": PAYER, "repaid": False}
    assert [(r["json"]["method"], r["json"]["params"]) for r in planted.requests] == [
        ("swap", {"quote_id": "q", "user_pubkey": USER, "fee_payer": payer}),
        ("swap", {"quote_id": "q", "user_pubkey": USER, "compute_unit_price_micro_lamports": 10_000, "fee_payer": payer})]


def attribute_walk(root, depth: int = 4) -> list:
    """Every object reachable through attribute dicts, dict values, lists and tuples, the way an error reporter or a
    debug log walks an object's attributes."""
    out, seen, todo = [], set(), [(root, 0)]
    while todo:
        item, level = todo.pop()
        if id(item) in seen:
            continue
        seen.add(id(item))
        out.append(item)
        if level >= depth or isinstance(item, (str, bytes)):
            continue
        children = list(vars(item).values()) if isinstance(getattr(item, "__dict__", None), dict) else []
        children += list(item.values()) if isinstance(item, dict) else list(item) if isinstance(item, (list, tuple)) else []
        todo += [(child, level + 1) for child in children]
    return out


def shown(item) -> str:
    try:
        return repr(item) + " " + str(item)
    except Exception:
        return ""


def test_no_client_holds_its_key_where_printing_its_attributes_would_show_it():
    from carbium import AsyncCarbiumAccount, AsyncCarbiumDca

    session, dca_key = "st" + "Vars0Check0Session00", "dca-" + "vars-check-key-1"
    clients = [(Carbium(KEY), KEY), (AsyncCarbium(KEY), KEY), (CarbiumAccount(ACCT), ACCT), (AsyncCarbiumAccount(ACCT), ACCT),
               (CarbiumAccount(session_token=session), session), (AsyncCarbiumAccount(session_token=session), session),
               (CarbiumDca(dca_key), dca_key), (AsyncCarbiumDca(dca_key), dca_key), (CarbiumSocket(KEY), KEY)]
    for client, held in clients:
        walked = attribute_walk(client)
        assert len(walked) > 10, type(client).__name__  # the walk reaches into the HTTP client's own state
        for item in walked:
            assert not (isinstance(item, str) and held in item), type(client).__name__
            assert held not in shown(item), (type(client).__name__, type(item).__name__)


def test_the_key_wrapper_prints_a_placeholder_and_is_never_pickled():
    from carbium.errors import Secret

    secret = Secret(KEY)
    assert KEY not in repr(secret) + str(secret) + str(vars(secret) if hasattr(secret, "__dict__") else "") and secret.reveal() == KEY
    for copier in (pickle.dumps, copy.copy, copy.deepcopy):
        with pytest.raises(TypeError):
            copier(secret)
