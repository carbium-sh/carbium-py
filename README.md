# carbium

The guide in your language: [Español](https://carbium.sh/es/sdk/python) · [日本語](https://carbium.sh/ja/sdk/python) · [Português](https://carbium.sh/pt/sdk/python) · [한국어](https://carbium.sh/ko/sdk/python) · [简体中文](https://carbium.sh/zh/sdk/python) · [Bahasa Indonesia](https://carbium.sh/id/sdk/python) · [Deutsch](https://carbium.sh/de/sdk/python) · [Français](https://carbium.sh/fr/sdk/python) · [Italiano](https://carbium.sh/it/sdk/python)

Typed Python client for Carbium's Solana services on [services.carbium.sh](https://carbium.sh): JSON-RPC (every
served method, DAS included), quote and swap (`quote`, `swap`, `prices` and `health`), WebSocket
subscriptions, Carbon Stream (Yellowstone gRPC, an optional extra), the account API, webhook signature checks, the DCA
API on the dex and the token API. Blocking and asyncio clients. Python 3.11 and newer. Types ship with the package.

The package never holds a private key, signs or sends on its own: swap and DCA calls return one unsigned transaction
for your own wallet to sign, and `send_transaction` takes a transaction you signed, as a string: base58, or base64
with `encoding` set to `base64`. Every method it offers is served; what the services do not serve is not here.

```sh
python3 -m venv .venv && . .venv/bin/activate
pip install carbium
```

On Debian and Ubuntu, `sudo apt install python3-venv` comes first. Carbon Stream needs the extra: `pip install
'carbium[stream]'`, and quotes over gRPC `pip install 'carbium[quotes]'`. To update: `pip install -U carbium`; each version's
notes are at https://github.com/carbium-sh/carbium-py/releases.

## Quick start

A service key (`c_serv_…`) comes from the dashboard at carbium.sh; put it in `CARBIUM_KEY`. Without one,
services.carbium.sh answers twelve methods at 30 calls a minute per IP address: `quote`, `swap`, `prices`, `health`
and the reads `get_health`, `get_version`, `get_slot`, `get_block_height`, `get_epoch_info`, `get_latest_blockhash`,
`is_blockhash_valid` and `get_genesis_hash`. Every other call is refused
with 401, which the quick start's `except` prints.

```python
import os

from carbium import Carbium, CarbiumError

carbium = Carbium(os.environ.get("CARBIUM_KEY"))
try:
    answer = carbium.get_latest_blockhash()
    value = answer["value"]
    print("blockhash", value["blockhash"], "valid until block height", value["lastValidBlockHeight"], "at slot", answer["context"]["slot"])
except CarbiumError as error:
    print(error.kind, error.http_status, error.code, error.reason, error.message)
```

## RPC, DAS and the quote

```python
import os

from carbium import AsyncCarbium, Carbium

carbium = Carbium(os.environ["CARBIUM_KEY"])

# Standard Solana methods take positional params, as on the wire, in snake case.
balance = carbium.get_balance("So11111111111111111111111111111111111111112")
accounts = carbium.get_multiple_accounts([a, b], {"encoding": "base64"})

# DAS methods take their fields by name.
asset = carbium.get_asset(id=mint)

# Any served method by its wire name.
slot = carbium.rpc("getSlot", [{"commitment": "confirmed"}])

# A JSON-RPC batch: 1 to 100 calls, at most two permit methods, one simulateTransaction or preflighted
# sendTransaction and two getBlock calls, DAS only with DAS.
results = carbium.batch([("getSlot", []), ("getHealth", [])])

# A transaction your own wallet signed, sent as base64. It is never sent twice. With the package solders:
# tx = VersionedTransaction.from_bytes(b64decode(swap["transaction"]))
# signed_base64 = b64encode(bytes(VersionedTransaction(tx.message, [keypair]))).decode()
signature = carbium.send_transaction(signed_base64, {"encoding": "base64"})

# A quote, and one with an account cap (the transaction loads, or the router instruction lists, at most this many) and your own integrator fee.
quote = carbium.quote(src_mint=SOL, dst_mint=USDC, amount_in=100_000_000, slippage_bps=50)
capped = carbium.quote(src_mint=SOL, dst_mint=USDC, amount_in=100_000_000, slippage_bps=50,
                       maxAccounts=32, integrator_fee_bps=25, integrator_fee_account=treasury)
# capped["integratorFee"] is {amount, feeBps, mint, account}; destAmountOut and minAmountOut are what the trader
# receives after it.

# The same calls on asyncio.
async def latest_slot() -> int:
    async with AsyncCarbium(os.environ["CARBIUM_KEY"]) as client:
        return await client.get_slot()
```

Token scans (`getTokenAccountsByOwner`, `getTokenAccountsByDelegate`) are billed by rows, 1 credit for 20 then 1 per
row, up to 9,981 credits; `getProgramAccounts` costs 10; a `getTransactionsForAddress` walk costs 1 plus 1 per upstream
call after the first, up to 1,025 at `limit` 1000. Name a mint, keep `limit` small, and read "Scans" and "History" in
https://carbium.sh/skill/rpc.md before running one in a loop.

The integrator fee is taken in the token `integratorFee.mint` names. A SOL fee goes to that wallet itself, a token fee
to its associated token account; when that is missing, the swap opens it and the trader pays its rent, once. A fee that
cannot be paid is skipped and the swap still lands: a small SOL fee to a wallet that holds no SOL is lost, so keep 0.001
SOL on it.

A quote with no route under `maxAccounts` answers `-32055` (kind `route`): change the ask, a retry gives the same
answer.

Carbium's router fee depends on the pair: 0 between USDC and USDT and when SOL or USDC buys SPDR
(`SPDRqi64yCd5seujmhHs6sdzCkkS5BqgJ4BN3arDDWA`), 0.02% between SOL and USDC and between any other two of USDC, USDT,
PYUSD, USDG, USD1 and USDS, 0.05% for every other pair. `platformFee` in the quote names it, and is absent when no fee
is taken: also on a very small amount, and for some Token-2022 tokens.

From 1 January 2027 every quote plan has a number of quotes a month (https://carbium.sh/pricing.md). Past it, `quote`
and `prices` on the free plan answer 402 with `reason` `FREE_QUOTES_SPENT` until the 1st of the next month, 00:00 UTC,
or until you take a paid quote plan. On a paid plan they go on at up to 10 a second, once the quotes you added are used
too, and above that answer 429 `QUOTES_SPENT`. The account client's `usage_quote()` says in `month` how many are used.

Name the wallet that will sign with `user_pubkey=`: a wallet on Carbium's fee list is quoted with no router fee
(`feeSkipped` is `"waived"` and `platformFee` absent) unless you ask an integrator fee. `usd=True` adds `srcAmountUsd`
and `dstAmountUsd`, or `usdUnavailable`.

Check a swap transaction before your wallet signs it: a tampered answer can take more than the quote says. Sign only a
version 0 transaction that your wallet alone signs and pays for and that holds nothing but a compute-unit limit and price
under your cap, idempotent creates of your own token accounts, and one Carbium Router instruction
(`cqXpiki8fwAWY72xtzqPLmstzf3MZ4kjJBhRatZrWMs`), last, carrying the quote's input, a floor at least its minimum and route
legs that spend exactly their share; then simulate it on an RPC you trust and sign only if your output rises by at least
the minimum and nothing else of yours falls. The TypeScript SDK's `swapRefusals` and `swapBalanceRefusals` make both
checks and are the reference for the byte layout:
https://github.com/carbium-sh/carbium-js/blob/main/packages/sdk/src/swap-check.ts

A swap your app pays for, on any pair: `swap_sponsored(quote_id=quote["quoteId"], user_pubkey=user, payer=app)` names
your app's own wallet as payer. It covers the network fee and the rent of every account the swap leaves open and is
not paid back; the user needs no SOL beyond the SOL they sell. The answer says what that can cost the payer:
`networkFeeLamports`, `lendLamports` (what the router borrows from it inside the swap), `payerAccounts` (each token
account it opens; that stays its owner's, the user or your integrator fee wallet) and `payerMaxLamports`, all of it
together. A user can close an account you opened and keep its rent, so limit what you pay per user. The payer signs
key 0, the user key 1, over the same bytes. This package does not check the transaction: before either signs, run the
TypeScript SDK's two checks on it with `feePayer` and `repaid: false`, or the list under "Fee payer" in
https://carbium.sh/skill/quote.md. Two refusals of its own: `fee_payer_short`, the payer holds less than
`payerMaxLamports` and a wallet's rent minimum (fund it), or is no plain wallet; and `gasless_out_short`, the user
would keep some SOL but less than that minimum: on a swap from SOL, sell all of it or leave the minimum.

Quote with `quote`. The old REST path `GET /cq1/quote` is no longer offered, and with it went `cq1_quote` (sync and
async) and the `Cq1Quote`, `Cq1RouteStep` and `Cq1SwapInfo` types; to move off it, see "Moving off `GET /cq1/quote`" in
https://carbium.sh/skill/quote.md.

## Errors and retries

Every failure is a `CarbiumError`.

| Field | Meaning |
|---|---|
| `kind` | `auth`, `credits`, `rate_limit`, `request`, `upstream`, `node`, `route`, `transport`, `socket`, `stream`, `account`, `dca`, `tokens`, `webhook` |
| `http_status` | the HTTP status, 0 when nothing answered |
| `code` | the JSON-RPC code, an HTTP API's error string, or a close code |
| `reason` | the door's `error.data.reason`, a close reason, or a gRPC status name |
| `retryable` | whether waiting and sending the same request can change the answer |
| `retry_after_ms` | the server's wait hint |
| `request_id` | `x-request-id`, to quote to support |
| `data` | `error.data` as served |

The RPC client follows "One retry and backoff policy (all planes)" in https://carbium.sh/skill/account.md: it waits the
larger of the server's hint (`retry-after-ms`, else `retryAfterMs` in the error's data, else `Retry-After`) and 250 ms
doubling to 4 s, plus up to 250 ms of jitter, and tries at most 4 times unless the published row says otherwise; a 500, 502, 503 or 504 on a read is retried (a 504 once), except
a 502 `response too large`, a 504 `upstream_slow` and the 503s that say no quote service stands behind the endpoint
(`quote upstream not configured`, `swap upstream not configured`, `quote plane upstream not configured`). A hint over
`max_hint_ms` (30 s by default) is not waited for: the error comes back at once with it in `retry_after_ms`.
`send_transaction`, 401, 402 (credits, or the free plan's quotes of the month, used up), 403, bad params (apart from `get_transactions_for_address`'s `-32602`
"the walk read no history", which is retried unless it names a token filter: then check the address, the commitment and
the pagination token), unknown methods and every answer marked `retryable: false` are never retried. In a batch only the elements refused with `HISTORY_INDEX_UNAVAILABLE` or `das upstream timed out` are sent again,
under the same limits and never when the batch holds a `sendTransaction`; what still fails comes back as that element's
own error. `Carbium(retry=False)` turns retries off; `max_attempts` lowers the attempt count. The account, DCA and token
clients never retry: they hand back `retryable` and `retry_after_ms` (an account 429 is retryable when it carries
`Retry-After`; the sign-up registration cap carries none and is not retried sooner). Keys, session tokens and webhook
secrets never appear in error messages, data, reprs or logs. An endpoint or URL that carries a key or a token is
refused, in any spelling: a key label (`c_serv_`, `c_acct_`, `whsec_`) anywhere in it, the subprotocol form
`api-key.<key>`, or a parameter whose name is or ends in `api-key`, `api_key`, `apiKey` or `token` (such as `x-api-key`
or `access_token`), in any case, also percent-encoded or split by a tab or line break; pass it as `api_key` or
`session_token`, which go in a header. An http:// or ws:// endpoint is refused unless its host is loopback (localhost,
127.0.0.0/8 or [::1]), so a plain-http endpoint on a LAN host no longer works: use https or wss. The check reads the URL
only. A proxy set in the environment (`HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY`) carries even a loopback request unless
`NO_PROXY` names the host as the URL writes it, and an `http_client` you pass in brings its own proxies, redirects and
transport: both are outside it. The WebSocket uses the proxy too. Carbon Stream reads only the lower-case names
(`https_proxy`, `no_proxy`).

## WebSocket subscriptions (asyncio)

```python
import asyncio
import os

from carbium import CarbiumSocket


async def main() -> None:
    async with CarbiumSocket(os.environ["CARBIUM_KEY"], on_reseed=lambda info: print("re-read state", info)) as socket:
        sub = socket.account_subscribe(pubkey, lambda n: print(n["context"]["slot"], n["value"]["lamports"]), {"commitment": "confirmed"})
        await sub.ready
        ...
        await sub.unsubscribe()

asyncio.run(main())
```

All nine served subscriptions have a call (`account_subscribe`, `program_subscribe`, `logs_subscribe`,
`signature_subscribe`, `slot_subscribe`, `root_subscribe`, `slots_updates_subscribe`, `block_subscribe`,
`price_subscribe`). `price_subscribe` pushes the prices table as it changes (it needs the quote module, a quote plan
with price streams and a key with the QUOTE scope, -32001 otherwise): first the table, or the 1 to 1,000 mints you name
(`mints=None` for all of it), with its header, then the changed rows only; about once a minute a notification carries
the header again, and after a reconnect the stream starts again with a snapshot that replaces your table. The key
travels in the `x-api-key` header, never in the address. The client follows the server's close codes: it reconnects and
binds every live subscription again after 1013, 1012, 1001 and network drops, reconnects once after 1008
`credits_exhausted`, and stops with `on_fatal` on a key refusal (close 1008 `key_…`, or a handshake refused with 401 or
403), except a first handshake refused because the plan term ended: the account moves to Free within about a minute, so
it waits a minute and tries once more; a handshake refused with 429 waits its `Retry-After`. Nothing is replayed by the
server after a disconnect: `on_reseed` fires after every reconnect so you re-read what you may have missed
(`info["gap"]` is true after `stream_gap_reseed_required`). `signature_subscribe` fires once; after a reconnect, check
`getSignatureStatuses`. With no subscription left the socket closes its connection: at once after the last
`unsubscribe()`, half a second later when the last one ended by itself (the one message of `signature_subscribe`, a
refusal); the next subscribe opens it again.

## Carbon Stream (Yellowstone gRPC, asyncio)

Install the extra beside the package: `pip install 'carbium[stream]'` (grpcio and protobuf; nothing else needs them,
and `import carbium` never loads them). The key needs the grpc scope and a plan with streams.

```python
import os

from carbium import CarbiumStream


async def main() -> None:
    async with await CarbiumStream.connect(os.environ["CARBIUM_KEY"]) as stream:
        live = stream.subscribe_with_reconnect(
            {"transactions": {"pool": {"account_include": [program_id], "vote": False, "failed": False}}},
            on_update=lambda u: handle(u.transaction) if u.HasField("transaction") else None,
            on_reseed=lambda info: reload_over_rpc(),
        )
        ...
        live.close()
        await live.done
```

Filters use the proto field names (`accounts`, `slots`, `transactions`, `transactions_status`, `blocks`, `blocks_meta`,
`entry`, `commitment`, `accounts_data_slice`, `from_slot`), and updates are the Yellowstone `SubscribeUpdate` messages.
`subscribe_with_reconnect` puts the whole filter set in the first message (a filter change needs a new stream), pings
every 10 s, retries with the published waits, re-seeds through `on_reseed` on `OUT_OF_RANGE` (after a wait when it comes
again within 30 s), and resumes from the last slot when the retained floor allows (a resume can replay a slot you
already saw: dedupe on `(slot, signature)`); when it cannot resume (confirmed or finalized commitment, no slot seen yet,
a floor past the last slot or one that cannot be read, or no floor at all: nothing retained to replay), it re-seeds
through `on_reseed` before it goes live. It stops on a key, plan, argument or credits refusal and raises it from
`live.done`. Fields the service refuses (`token_accounts`, cuckoo filters, `include_update_parent`, `block_footer`), a
`transactions_status` filter that names no account and no signature (`account_exclude` alone does not count), and a
`transactions` filter that names neither and sets neither `vote` nor `failed` are caught before any call. The seven
unary calls (`get_slot`, `get_block_height`, `get_latest_blockhash`, `is_blockhash_valid`, `get_version`, `ping`,
`subscribe_replay_info`) are on the same object.
`on_update` is called, never awaited, and must not block (a reader that takes no frame for 10 s is cut): a coroutine
function is refused, so hand slow work to your own task or queue. An exception from a handler stops the stream and is
raised from `live.done`. The key travels as `x-token` metadata; gRPC's own `GRPC_TRACE` logging prints metadata, so
leave it off while a key is in use. The generated messages come from the upstream Yellowstone protos (Apache-2.0): see
`carbium/_geyser/NOTICE`.

## Carbon Quotes (quote, swap, prices and health over gRPC)

The same four calls can go over gRPC. Install the extra, `pip install 'carbium[quotes]'` (grpcio and protobuf), and give
the client this HTTP client; nothing else in your code changes:

```python
import os

from carbium import Carbium
from carbium.quotes import carbon_quotes

with carbon_quotes() as http:
    carbium = Carbium(os.environ.get("CARBIUM_KEY"), http_client=http)
    quote = carbium.quote(src_mint=SOL, dst_mint=USDC, amount_in=100_000_000, slippage_bps=50)
```

For asyncio it is `AsyncCarbium(key, http_client=async_carbon_quotes())`, closed with `async with` or `aclose()`. Close it
yourself: a client does not close an `http_client` you gave it. Keep one for the life of your program, as it holds one
connection. Methods, inputs, answers, errors, retries and the timeout are the ones above. `quote`, `swap`, `prices` and
`health` go to services.carbium.sh, on port 443 like every other call, with the key as `x-api-key` metadata (the service also
answers on port 2053: `carbon_quotes(endpoint="https://services.carbium.sh:2053")`); every other call, a batch, and a call with a
parameter the contract does not hold (an older name such as `dexes`, say) go over HTTP as before. When the `Carbium` client
has an `endpoint` of its own, all calls stay on it unless you also name a gRPC address, `carbon_quotes(endpoint=...)`: the
four calls and their key then go to that one. `carbon_quotes(proxy=..., verify=...)` and httpx's other options are for the
calls that go over HTTP, not for the gRPC connection; that one follows `HTTPS_PROXY`, `ALL_PROXY`, `NO_PROXY`,
`SSL_CERT_FILE` and `SSL_CERT_DIR`, and only an http:// proxy carries it: with any other it connects directly. In a process
forked after its parent used the asyncio client, that client sends everything over HTTP. gRPC's own `GRPC_TRACE` logging prints metadata, so leave it off while a key
is in use. The contract is at https://carbium.sh/proto/carbium/quotes/v1/quotes.proto.

## Webhooks

```python
import os

from carbium import verify_webhook

# in your HTTPS handler, with the RAW body bytes (never a re-encoded JSON string)
events = verify_webhook(raw_body, request.headers, os.environ["CARBIUM_WEBHOOK_SECRET"])
```

Standard Webhooks: HMAC-SHA256 over `webhook-id.webhook-timestamp.body` with the secret's base64 after `whsec_`,
`v1,` entries in `webhook-signature` (two during a rotation), 300 s of clock tolerance, header names in any case.
Raises a `CarbiumError` of kind `webhook` with reason `missing_header`, `bad_timestamp`, `stale`, `bad_secret`,
`no_match` or `bad_json`. Dedupe on `webhook-id`: it stays the same across retries.

## Account API

An account API key (`c_acct_…`, made on the dashboard) runs the account by API: service keys, webhooks, usage and
records. Put it in `CARBIUM_ACCOUNT_KEY`.

```python
import os

from carbium import CarbiumAccount

account = CarbiumAccount(os.environ["CARBIUM_ACCOUNT_KEY"])
keys = account.keys_list()
created = account.webhooks_create({"key_id": keys[0]["key_id"], "url": "https://hooks.example.com/carbium", "addresses": [wallet]})
result = account.webhooks_test(created["webhook"]["webhook_id"])  # read result["outcome"]
```

Every operation of the account API has one call, generated from its description, 57 in all. The names are the
TypeScript SDK's in snake case: `keys_list`, `keys_create`, `keys_rotate`, `webhooks_test`, `usage_daily`,
`account_balance`, `self`, `activity`, and so on. Path ids are integers. A call that takes a session (made by a
sign-in) is refused before it is sent when the client holds only an account key: pass `session_token=` for those.
`usage_quote(group="key")` answers one line per day, service key and kind of call: `key_id` says which key used the quotes,
`failed_by` why calls failed (`{"lamports_short": 19}`). `key_id` is `None` for a key rotated or deleted since.
The public calls (`terms`, `plans`, `signup_challenge`, `pin_start`, `pin_verify`, `wallet_login`, `partners_questions`)
send no credential.

Ask to work with Carbium: read the questions, then send one request. It goes to Carbium in your name, so read it before you send it.

```python
from uuid import uuid4

questions = account.partners_questions()  # "common" for everybody, "kinds" with the fields of each kind of partner
request_id = str(uuid4())  # keep it: the same id sent again answers as the first time and makes no second request
sent = account.partners_request({"id": request_id, "kind": "other", "name": "Ada Example", "email": "ada@example.com", "company": "Example Labs",
                                 "message": "We would like to show your quotes in our app.", "details": {"subject": "Quotes in our app"}})
```

`sent["reference"]` names the request to support. To ask for a sponsored plan too, add `"sponsor": "yes"` with `sponsor_plan`, `sponsor_months` and
`sponsor_use`: the choices are in `questions["common"]`. A 400 names the first wrong answer in the error's `data`: `field`, `code` and `reason`.

## DCA API

```python
from carbium import CarbiumDca

dca = CarbiumDca()
quote = dca.quote({"inputMint": USDC, "outputMint": SOL, "amount": "1000000"})
build = dca.open({"owner": owner, "inputMint": USDC, "outputMint": SOL, "cycles": 10, "amountPerCycle": "1000000", "frequency": "daily"})
# build["txn_base64"] is unsigned: sign it with the owner's wallet, then send it yourself or relay it:
sent = dca.send({"txn_base64": signed_base64})
```

Reads: `quote`, `positions`, `history`, `position`, `health`. Builders: `open`, `update`, `withdraw`, `close`. `send`
relays bytes the owner signed, once. An answer with `ok: false` is an error even at HTTP 200, and the codes
`rate_limited`, `rate_limited_open`, `rpc_unavailable`, `quote_unavailable`, `door_busy`, `signer_unavailable`,
`internal` and `swap_tag_not_applied` may be tried again at any status; after `internal` or `dca_unavailable` from `send`, read the
position before sending again. Errors are kind `dca` with the API's `err` string as `code`.

Every new DCA has a signer of its own. The opening's answer names it in `signer`, and the opening puts a small SOL deposit
on it, `cost["signerDeposit"]`, which pays the network fee of each buy; what is left comes back when the DCA ends. For the
deposit in a quote's `cost`, pass `cycles` and `owner`. Verify the signer before the owner signs, with `keeperOf` in the
DCA guide's [check.mjs](https://carbium.io/docs/dca/check.mjs). `certified` is still accepted and changes nothing.

## Token API

```python
from carbium import CarbiumTokens

tokens = CarbiumTokens()
sol = tokens.lookup("So11111111111111111111111111111111111111112")  # None when the registry does not hold it
top = tokens.search("", limit=20)
found = tokens.batch(mints)  # 1 to 500 mints
src = tokens.image_url(mint)
```

Keyless, 300 requests a minute per client. The four public routes: `search`, `lookup` (None until a mint is indexed),
`batch` (unknown mints are queued by the service) and `image_url` (always answers, with a fallback image).

## Limits checked before sending

Body 51,200 bytes; a batch holds 1 to 100 calls with at most two permit methods, one call that needs a compute permit
(`simulateTransaction`, `sendTransaction` with preflight) and two `getBlock` calls (the client refuses a batch over them
before sending it, a request error with no code; the door's own answer to one is 400 `-32600` `BATCH_PERMIT_CAP`); DAS only with DAS; the scans (`getTokenLargestAccounts` among them),
`getSupply`, `getLargestAccounts`, the fee extras, `getTransactionsForAddress`, `prices`, `health`, `quote` and `swap`
never batch; a method the services do not serve is refused before it is sent; token `batch` takes up to 500 mints.

Every JSON-RPC call over HTTP names this package and its version in the header `solana-client` (`python/carbium@<version>`), so that we
can count which versions are in use. It holds no key and nothing about your app.

## Contributing

Enable the leak check once per clone: `git config core.hooksPath hooks`.

MIT. Docs: https://carbium.sh/docs and https://carbium.sh/skill.md.
