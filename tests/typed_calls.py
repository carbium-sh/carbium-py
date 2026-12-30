"""What a type checker must read from the calls no README block shows. Checked by test_readme.py, never run."""
from typing import Literal, assert_type

from carbium import AsyncCarbium, Carbium
from carbium._gen import SignatureInfo, SponsoredSwap, TransactionsForAddress, TransactionsForAddressConfig, TransactionsForAddressDataItem1


def calls(c: Carbium, wallet: str, config: TransactionsForAddressConfig, details: Literal["signatures", "full"]) -> None:
    assert_type(c.get_transactions_for_address(wallet)["data"], list[SignatureInfo])
    assert_type(c.get_transactions_for_address(wallet, {"transactionDetails": "signatures"})["data"], list[SignatureInfo])
    assert_type(c.get_transactions_for_address(wallet, {"transactionDetails": "full", "limit": 5})["data"], list[TransactionsForAddressDataItem1])
    either: TransactionsForAddress = c.get_transactions_for_address(wallet, config)  # a config that does not say which
    either = c.get_transactions_for_address(wallet, {"transactionDetails": details})
    assert_type([row["slot"] for row in either["data"]], list[int])
    assert_type(c.get_token_supply(wallet)["value"]["uiAmount"], int | float | None)  # a fraction stays one
    c.get_blocks(1.0, 2.0)  # a param takes what it took
    c.get_slot({"minContextSlot": 1.0})


async def awaited(c: AsyncCarbium, wallet: str) -> None:
    assert_type((await c.get_transactions_for_address(wallet))["data"], list[SignatureInfo])
    assert_type((await c.get_transactions_for_address(wallet, {"transactionDetails": "full"}))["data"], list[TransactionsForAddressDataItem1])
    assert_type(await c.swap_sponsored(quote_id="q", user_pubkey=wallet, payer=wallet), SponsoredSwap)
