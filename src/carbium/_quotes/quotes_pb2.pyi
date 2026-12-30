from google.protobuf import any_pb2 as _any_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class Param(_message.Message):
    __slots__ = ("text", "flag", "whole", "fraction")
    TEXT_FIELD_NUMBER: _ClassVar[int]
    FLAG_FIELD_NUMBER: _ClassVar[int]
    WHOLE_FIELD_NUMBER: _ClassVar[int]
    FRACTION_FIELD_NUMBER: _ClassVar[int]
    text: str
    flag: bool
    whole: int
    fraction: float
    def __init__(self, text: _Optional[str] = ..., flag: _Optional[bool] = ..., whole: _Optional[int] = ..., fraction: _Optional[float] = ...) -> None: ...

class QuoteRequest(_message.Message):
    __slots__ = ("src_mint", "dst_mint", "amount_in", "slippage_bps", "dex", "tx_version", "swap_tag", "max_accounts", "integrator_fee_bps", "integrator_fee_account", "user_pubkey", "usd", "xmm", "more")
    class MoreEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: Param
        def __init__(self, key: _Optional[str] = ..., value: _Optional[_Union[Param, _Mapping]] = ...) -> None: ...
    SRC_MINT_FIELD_NUMBER: _ClassVar[int]
    DST_MINT_FIELD_NUMBER: _ClassVar[int]
    AMOUNT_IN_FIELD_NUMBER: _ClassVar[int]
    SLIPPAGE_BPS_FIELD_NUMBER: _ClassVar[int]
    DEX_FIELD_NUMBER: _ClassVar[int]
    TX_VERSION_FIELD_NUMBER: _ClassVar[int]
    SWAP_TAG_FIELD_NUMBER: _ClassVar[int]
    MAX_ACCOUNTS_FIELD_NUMBER: _ClassVar[int]
    INTEGRATOR_FEE_BPS_FIELD_NUMBER: _ClassVar[int]
    INTEGRATOR_FEE_ACCOUNT_FIELD_NUMBER: _ClassVar[int]
    USER_PUBKEY_FIELD_NUMBER: _ClassVar[int]
    USD_FIELD_NUMBER: _ClassVar[int]
    XMM_FIELD_NUMBER: _ClassVar[int]
    MORE_FIELD_NUMBER: _ClassVar[int]
    src_mint: str
    dst_mint: str
    amount_in: int
    slippage_bps: int
    dex: _containers.RepeatedScalarFieldContainer[str]
    tx_version: int
    swap_tag: int
    max_accounts: int
    integrator_fee_bps: int
    integrator_fee_account: str
    user_pubkey: str
    usd: bool
    xmm: int
    more: _containers.MessageMap[str, Param]
    def __init__(self, src_mint: _Optional[str] = ..., dst_mint: _Optional[str] = ..., amount_in: _Optional[int] = ..., slippage_bps: _Optional[int] = ..., dex: _Optional[_Iterable[str]] = ..., tx_version: _Optional[int] = ..., swap_tag: _Optional[int] = ..., max_accounts: _Optional[int] = ..., integrator_fee_bps: _Optional[int] = ..., integrator_fee_account: _Optional[str] = ..., user_pubkey: _Optional[str] = ..., usd: _Optional[bool] = ..., xmm: _Optional[int] = ..., more: _Optional[_Mapping[str, Param]] = ...) -> None: ...

class QuoteResponse(_message.Message):
    __slots__ = ("src_amount_in", "dest_amount_out", "min_amount_out", "slippage_bps", "swap_mode", "input_mint", "output_mint", "route_plan", "quote_id", "partial", "requested_amount_in", "platform_fee", "integrator_fee", "fee_skipped", "tx_version", "swap_tag", "src_amount_usd", "dst_amount_usd", "usd_unavailable")
    SRC_AMOUNT_IN_FIELD_NUMBER: _ClassVar[int]
    DEST_AMOUNT_OUT_FIELD_NUMBER: _ClassVar[int]
    MIN_AMOUNT_OUT_FIELD_NUMBER: _ClassVar[int]
    SLIPPAGE_BPS_FIELD_NUMBER: _ClassVar[int]
    SWAP_MODE_FIELD_NUMBER: _ClassVar[int]
    INPUT_MINT_FIELD_NUMBER: _ClassVar[int]
    OUTPUT_MINT_FIELD_NUMBER: _ClassVar[int]
    ROUTE_PLAN_FIELD_NUMBER: _ClassVar[int]
    QUOTE_ID_FIELD_NUMBER: _ClassVar[int]
    PARTIAL_FIELD_NUMBER: _ClassVar[int]
    REQUESTED_AMOUNT_IN_FIELD_NUMBER: _ClassVar[int]
    PLATFORM_FEE_FIELD_NUMBER: _ClassVar[int]
    INTEGRATOR_FEE_FIELD_NUMBER: _ClassVar[int]
    FEE_SKIPPED_FIELD_NUMBER: _ClassVar[int]
    TX_VERSION_FIELD_NUMBER: _ClassVar[int]
    SWAP_TAG_FIELD_NUMBER: _ClassVar[int]
    SRC_AMOUNT_USD_FIELD_NUMBER: _ClassVar[int]
    DST_AMOUNT_USD_FIELD_NUMBER: _ClassVar[int]
    USD_UNAVAILABLE_FIELD_NUMBER: _ClassVar[int]
    src_amount_in: int
    dest_amount_out: int
    min_amount_out: int
    slippage_bps: int
    swap_mode: str
    input_mint: str
    output_mint: str
    route_plan: _containers.RepeatedCompositeFieldContainer[Leg]
    quote_id: str
    partial: bool
    requested_amount_in: int
    platform_fee: PlatformFee
    integrator_fee: IntegratorFee
    fee_skipped: str
    tx_version: int
    swap_tag: int
    src_amount_usd: float
    dst_amount_usd: float
    usd_unavailable: bool
    def __init__(self, src_amount_in: _Optional[int] = ..., dest_amount_out: _Optional[int] = ..., min_amount_out: _Optional[int] = ..., slippage_bps: _Optional[int] = ..., swap_mode: _Optional[str] = ..., input_mint: _Optional[str] = ..., output_mint: _Optional[str] = ..., route_plan: _Optional[_Iterable[_Union[Leg, _Mapping]]] = ..., quote_id: _Optional[str] = ..., partial: _Optional[bool] = ..., requested_amount_in: _Optional[int] = ..., platform_fee: _Optional[_Union[PlatformFee, _Mapping]] = ..., integrator_fee: _Optional[_Union[IntegratorFee, _Mapping]] = ..., fee_skipped: _Optional[str] = ..., tx_version: _Optional[int] = ..., swap_tag: _Optional[int] = ..., src_amount_usd: _Optional[float] = ..., dst_amount_usd: _Optional[float] = ..., usd_unavailable: _Optional[bool] = ...) -> None: ...

class Leg(_message.Message):
    __slots__ = ("hop", "percent", "swap_info")
    HOP_FIELD_NUMBER: _ClassVar[int]
    PERCENT_FIELD_NUMBER: _ClassVar[int]
    SWAP_INFO_FIELD_NUMBER: _ClassVar[int]
    hop: int
    percent: str
    swap_info: SwapInfo
    def __init__(self, hop: _Optional[int] = ..., percent: _Optional[str] = ..., swap_info: _Optional[_Union[SwapInfo, _Mapping]] = ...) -> None: ...

class SwapInfo(_message.Message):
    __slots__ = ("amm_key", "label", "input_mint", "output_mint", "in_amount", "out_amount")
    AMM_KEY_FIELD_NUMBER: _ClassVar[int]
    LABEL_FIELD_NUMBER: _ClassVar[int]
    INPUT_MINT_FIELD_NUMBER: _ClassVar[int]
    OUTPUT_MINT_FIELD_NUMBER: _ClassVar[int]
    IN_AMOUNT_FIELD_NUMBER: _ClassVar[int]
    OUT_AMOUNT_FIELD_NUMBER: _ClassVar[int]
    amm_key: str
    label: str
    input_mint: str
    output_mint: str
    in_amount: int
    out_amount: int
    def __init__(self, amm_key: _Optional[str] = ..., label: _Optional[str] = ..., input_mint: _Optional[str] = ..., output_mint: _Optional[str] = ..., in_amount: _Optional[int] = ..., out_amount: _Optional[int] = ...) -> None: ...

class PlatformFee(_message.Message):
    __slots__ = ("amount", "fee_bps", "mint")
    AMOUNT_FIELD_NUMBER: _ClassVar[int]
    FEE_BPS_FIELD_NUMBER: _ClassVar[int]
    MINT_FIELD_NUMBER: _ClassVar[int]
    amount: int
    fee_bps: int
    mint: str
    def __init__(self, amount: _Optional[int] = ..., fee_bps: _Optional[int] = ..., mint: _Optional[str] = ...) -> None: ...

class IntegratorFee(_message.Message):
    __slots__ = ("amount", "fee_bps", "mint", "account")
    AMOUNT_FIELD_NUMBER: _ClassVar[int]
    FEE_BPS_FIELD_NUMBER: _ClassVar[int]
    MINT_FIELD_NUMBER: _ClassVar[int]
    ACCOUNT_FIELD_NUMBER: _ClassVar[int]
    amount: int
    fee_bps: int
    mint: str
    account: str
    def __init__(self, amount: _Optional[int] = ..., fee_bps: _Optional[int] = ..., mint: _Optional[str] = ..., account: _Optional[str] = ...) -> None: ...

class SwapRequest(_message.Message):
    __slots__ = ("quote_id", "user_pubkey", "compute_unit_price_micro_lamports", "fee_payer", "more")
    class MoreEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: Param
        def __init__(self, key: _Optional[str] = ..., value: _Optional[_Union[Param, _Mapping]] = ...) -> None: ...
    QUOTE_ID_FIELD_NUMBER: _ClassVar[int]
    USER_PUBKEY_FIELD_NUMBER: _ClassVar[int]
    COMPUTE_UNIT_PRICE_MICRO_LAMPORTS_FIELD_NUMBER: _ClassVar[int]
    FEE_PAYER_FIELD_NUMBER: _ClassVar[int]
    MORE_FIELD_NUMBER: _ClassVar[int]
    quote_id: str
    user_pubkey: str
    compute_unit_price_micro_lamports: int
    fee_payer: str
    more: _containers.MessageMap[str, Param]
    def __init__(self, quote_id: _Optional[str] = ..., user_pubkey: _Optional[str] = ..., compute_unit_price_micro_lamports: _Optional[int] = ..., fee_payer: _Optional[str] = ..., more: _Optional[_Mapping[str, Param]] = ...) -> None: ...

class SwapResponse(_message.Message):
    __slots__ = ("transaction", "blockhash", "last_valid_block_height", "min_amount_out", "compute_unit_limit", "priority_fee_lamports", "rent_lamports", "ata_creates", "tx_version", "route_rerouted", "swap_tag", "fee_payer", "gasless_advance_lamports", "gasless_reimburse_lamports", "fee_skipped")
    TRANSACTION_FIELD_NUMBER: _ClassVar[int]
    BLOCKHASH_FIELD_NUMBER: _ClassVar[int]
    LAST_VALID_BLOCK_HEIGHT_FIELD_NUMBER: _ClassVar[int]
    MIN_AMOUNT_OUT_FIELD_NUMBER: _ClassVar[int]
    COMPUTE_UNIT_LIMIT_FIELD_NUMBER: _ClassVar[int]
    PRIORITY_FEE_LAMPORTS_FIELD_NUMBER: _ClassVar[int]
    RENT_LAMPORTS_FIELD_NUMBER: _ClassVar[int]
    ATA_CREATES_FIELD_NUMBER: _ClassVar[int]
    TX_VERSION_FIELD_NUMBER: _ClassVar[int]
    ROUTE_REROUTED_FIELD_NUMBER: _ClassVar[int]
    SWAP_TAG_FIELD_NUMBER: _ClassVar[int]
    FEE_PAYER_FIELD_NUMBER: _ClassVar[int]
    GASLESS_ADVANCE_LAMPORTS_FIELD_NUMBER: _ClassVar[int]
    GASLESS_REIMBURSE_LAMPORTS_FIELD_NUMBER: _ClassVar[int]
    FEE_SKIPPED_FIELD_NUMBER: _ClassVar[int]
    transaction: bytes
    blockhash: str
    last_valid_block_height: int
    min_amount_out: int
    compute_unit_limit: int
    priority_fee_lamports: int
    rent_lamports: int
    ata_creates: int
    tx_version: int
    route_rerouted: RouteRerouted
    swap_tag: int
    fee_payer: str
    gasless_advance_lamports: int
    gasless_reimburse_lamports: int
    fee_skipped: str
    def __init__(self, transaction: _Optional[bytes] = ..., blockhash: _Optional[str] = ..., last_valid_block_height: _Optional[int] = ..., min_amount_out: _Optional[int] = ..., compute_unit_limit: _Optional[int] = ..., priority_fee_lamports: _Optional[int] = ..., rent_lamports: _Optional[int] = ..., ata_creates: _Optional[int] = ..., tx_version: _Optional[int] = ..., route_rerouted: _Optional[_Union[RouteRerouted, _Mapping]] = ..., swap_tag: _Optional[int] = ..., fee_payer: _Optional[str] = ..., gasless_advance_lamports: _Optional[int] = ..., gasless_reimburse_lamports: _Optional[int] = ..., fee_skipped: _Optional[str] = ...) -> None: ...

class RouteRerouted(_message.Message):
    __slots__ = ("why", "dead_pool", "quoted_out", "rerouted_out", "floor")
    WHY_FIELD_NUMBER: _ClassVar[int]
    DEAD_POOL_FIELD_NUMBER: _ClassVar[int]
    QUOTED_OUT_FIELD_NUMBER: _ClassVar[int]
    REROUTED_OUT_FIELD_NUMBER: _ClassVar[int]
    FLOOR_FIELD_NUMBER: _ClassVar[int]
    why: str
    dead_pool: str
    quoted_out: int
    rerouted_out: int
    floor: int
    def __init__(self, why: _Optional[str] = ..., dead_pool: _Optional[str] = ..., quoted_out: _Optional[int] = ..., rerouted_out: _Optional[int] = ..., floor: _Optional[int] = ...) -> None: ...

class PricesRequest(_message.Message):
    __slots__ = ("mints",)
    MINTS_FIELD_NUMBER: _ClassVar[int]
    mints: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, mints: _Optional[_Iterable[str]] = ...) -> None: ...

class PricesResponse(_message.Message):
    __slots__ = ("sol_usd", "built_unix", "priced", "stale", "noroute", "total", "rows")
    SOL_USD_FIELD_NUMBER: _ClassVar[int]
    BUILT_UNIX_FIELD_NUMBER: _ClassVar[int]
    PRICED_FIELD_NUMBER: _ClassVar[int]
    STALE_FIELD_NUMBER: _ClassVar[int]
    NOROUTE_FIELD_NUMBER: _ClassVar[int]
    TOTAL_FIELD_NUMBER: _ClassVar[int]
    ROWS_FIELD_NUMBER: _ClassVar[int]
    sol_usd: float
    built_unix: int
    priced: int
    stale: int
    noroute: int
    total: int
    rows: _containers.RepeatedCompositeFieldContainer[PriceRow]
    def __init__(self, sol_usd: _Optional[float] = ..., built_unix: _Optional[int] = ..., priced: _Optional[int] = ..., stale: _Optional[int] = ..., noroute: _Optional[int] = ..., total: _Optional[int] = ..., rows: _Optional[_Iterable[_Union[PriceRow, _Mapping]]] = ...) -> None: ...

class PriceRow(_message.Message):
    __slots__ = ("mint", "price_usd", "tvl_usd", "quote_mint")
    MINT_FIELD_NUMBER: _ClassVar[int]
    PRICE_USD_FIELD_NUMBER: _ClassVar[int]
    TVL_USD_FIELD_NUMBER: _ClassVar[int]
    QUOTE_MINT_FIELD_NUMBER: _ClassVar[int]
    mint: str
    price_usd: float
    tvl_usd: float
    quote_mint: str
    def __init__(self, mint: _Optional[str] = ..., price_usd: _Optional[float] = ..., tvl_usd: _Optional[float] = ..., quote_mint: _Optional[str] = ...) -> None: ...

class HealthRequest(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class HealthResponse(_message.Message):
    __slots__ = ("ok", "quote_upstream", "can_build", "families", "pool_store", "chain_rpc", "priced", "total", "stale", "table_age_secs", "quote_refusal_ratio")
    OK_FIELD_NUMBER: _ClassVar[int]
    QUOTE_UPSTREAM_FIELD_NUMBER: _ClassVar[int]
    CAN_BUILD_FIELD_NUMBER: _ClassVar[int]
    FAMILIES_FIELD_NUMBER: _ClassVar[int]
    POOL_STORE_FIELD_NUMBER: _ClassVar[int]
    CHAIN_RPC_FIELD_NUMBER: _ClassVar[int]
    PRICED_FIELD_NUMBER: _ClassVar[int]
    TOTAL_FIELD_NUMBER: _ClassVar[int]
    STALE_FIELD_NUMBER: _ClassVar[int]
    TABLE_AGE_SECS_FIELD_NUMBER: _ClassVar[int]
    QUOTE_REFUSAL_RATIO_FIELD_NUMBER: _ClassVar[int]
    ok: bool
    quote_upstream: bool
    can_build: bool
    families: _containers.RepeatedScalarFieldContainer[str]
    pool_store: bool
    chain_rpc: bool
    priced: int
    total: int
    stale: int
    table_age_secs: int
    quote_refusal_ratio: float
    def __init__(self, ok: _Optional[bool] = ..., quote_upstream: _Optional[bool] = ..., can_build: _Optional[bool] = ..., families: _Optional[_Iterable[str]] = ..., pool_store: _Optional[bool] = ..., chain_rpc: _Optional[bool] = ..., priced: _Optional[int] = ..., total: _Optional[int] = ..., stale: _Optional[int] = ..., table_age_secs: _Optional[int] = ..., quote_refusal_ratio: _Optional[float] = ...) -> None: ...

class QuoteError(_message.Message):
    __slots__ = ("code", "http_status", "message", "reason", "why", "retryable", "retry_after_ms", "data_json", "data_cut")
    CODE_FIELD_NUMBER: _ClassVar[int]
    HTTP_STATUS_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    WHY_FIELD_NUMBER: _ClassVar[int]
    RETRYABLE_FIELD_NUMBER: _ClassVar[int]
    RETRY_AFTER_MS_FIELD_NUMBER: _ClassVar[int]
    DATA_JSON_FIELD_NUMBER: _ClassVar[int]
    DATA_CUT_FIELD_NUMBER: _ClassVar[int]
    code: int
    http_status: int
    message: str
    reason: str
    why: str
    retryable: bool
    retry_after_ms: int
    data_json: str
    data_cut: bool
    def __init__(self, code: _Optional[int] = ..., http_status: _Optional[int] = ..., message: _Optional[str] = ..., reason: _Optional[str] = ..., why: _Optional[str] = ..., retryable: _Optional[bool] = ..., retry_after_ms: _Optional[int] = ..., data_json: _Optional[str] = ..., data_cut: _Optional[bool] = ...) -> None: ...

class Status(_message.Message):
    __slots__ = ("code", "message", "details")
    CODE_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    DETAILS_FIELD_NUMBER: _ClassVar[int]
    code: int
    message: str
    details: _containers.RepeatedCompositeFieldContainer[_any_pb2.Any]
    def __init__(self, code: _Optional[int] = ..., message: _Optional[str] = ..., details: _Optional[_Iterable[_Union[_any_pb2.Any, _Mapping]]] = ...) -> None: ...
