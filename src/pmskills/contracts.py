"""Polymarket's contracts on Polygon: exchange addresses, the event layouts read from their logs,
and the eth_getLogs filters of the downloaded log sources (`LOG_SOURCES`).

One match on an exchange emits one OrderFilled per maker order plus one for the taker order, so a
log is a fill, not a trade. A fill whose taker is an exchange contract is a taker order.
Addresses are lower-case, as eth_getLogs returns them.

Exchange V1 (to the 2026-04-28 cutover; github.com/Polymarket/ctf-exchange,
`src/exchange/interfaces/ITrading.sol`):

    event OrderFilled(bytes32 indexed orderHash, address indexed maker, address indexed taker,
                      uint256 makerAssetId, uint256 takerAssetId, uint256 makerAmountFilled,
                      uint256 takerAmountFilled, uint256 fee)

An asset id of 0 is USDC, so the side with asset 0 pays USDC for tokens.

Exchange V2 (github.com/Polymarket/ctf-exchange-v2, README contract table,
`src/exchange/mixins/Events.sol`, `src/exchange/interfaces/ITrading.sol`; and
docs.polymarket.com/resources/contracts):

    event OrderFilled(bytes32 indexed orderHash, address indexed maker, address indexed taker,
                      Side side, uint256 tokenId, uint256 makerAmountFilled,
                      uint256 takerAmountFilled, uint256 fee, bytes32 builder, bytes32 metadata)

`Side` is a uint8 enum, 0 = BUY and 1 = SELL, the side of the maker's order.
"""

EXCHANGES_V1: dict[str, str] = {
    "0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e": "ctf",
    "0xc5d563a36ae78145c45a50134d48a1215220f80a": "negrisk",
}
ORDER_FILLED_V1 = "0xd0a08e8c493f9c94f29311604c9de1b4e8c8d4c06bd0c789af57f2d65bfec0f6"
# The five non-indexed words of the exchange V1 data section, in order.
DATA_WORDS_V1 = [
    "maker_asset_id",
    "taker_asset_id",
    "maker_amount_filled",
    "taker_amount_filled",
    "fee",
]

EXCHANGES_V2: dict[str, str] = {
    "0xe111180000d2663c0091e4f400237545b87b996b": "ctf_v2",
    "0xe2222d279d744050d28e00520010520000310f59": "negrisk_v2",
    # ExchangeV3, the exchange of Polymarket "Protocol V2" (proxy; github.com/Polymarket/
    # polymarket-v2-external), same OrderFilled layout. Parlays since June 2026, ordinary markets
    # since its October 2026 test; new markets move to it from 2026-11-02. Its fills on ordinary
    # markets are verified against their pUSD and position token transfers (#38).
    "0xe3333700ca9d93003f00f0f71f8515005f6c00aa": "exchange_v3",
}
EXCHANGE_V3 = "0xe3333700ca9d93003f00f0f71f8515005f6c00aa"
# Top byte of an ExchangeV3 token id: the Protocol V2 module (1 binary, 2 neg-risk, 3 parlays;
# docs/position-ids.md there). Parlay positions are in no market, so their fills are left out (#40).
PARLAY_MODULE = "03"
ORDER_FILLED_V2 = "0xd543adfd945773f1a62f74f0ee55a5e3b9b1a28262980ba90b1a89f2ea84d8ee"
# The seven non-indexed words of the exchange V2 data section, in order.
DATA_WORDS_V2 = [
    "side",
    "token_id",
    "maker_amount_filled",
    "taker_amount_filled",
    "fee",
    "builder",
    "metadata",
]

# Refunds of Polymarket's fee modules, which wrap exchange V1 matchOrders and refund the fee above
# the operator's in the asset it was charged in (github.com/Polymarket/exchange-fee-module). Emitted
# only for a refund > 0; checked on chain (2026-10-27):
#   - FEE_REFUNDED, module 0xe3f18acc… (2026):
#       FeeRefunded(bytes32 indexed orderHash, address indexed to, uint256 id, uint256 refund,
#                   uint256 indexed feeCharged)
#   - FEE_REFUNDED_OLD, module 0x56c79347… (2023-2025), no order hash:
#       FeeRefunded(address token, address to, uint256 id, uint256 amount)
# `id` is the token id of a fee in tokens (a buy), 0 for USDC. Fetched with no address filter; the
# trade table joins refunds to fills within their transaction, so a log of another contract
# cannot match.
FEE_REFUNDED = "0xb608d2bf25d8b4b744ba23ce2ea9802ea955e216c064a62f42152fbf98958d24"
FEE_REFUNDED_OLD = "0x18fe0464eb77016dc4e227eb0d690e4002756d82b442143bbfb874548952b5f2"
# The fee modules that emit them, with their refund topic, as found in our downloads: the 2023-2025
# module, the 2026 module and a second module with the 2026 layout (seen in 2026-03).
FEE_MODULES: dict[str, str] = {
    "0x56c79347e95530c01a2fc76e732f9566da16e113": FEE_REFUNDED_OLD,
    "0xe3f18acc55091e2c48d883fc8c8413319d4ab7b0": FEE_REFUNDED,
    "0xb768891e3130f6df18214ac804d4db76c2c37730": FEE_REFUNDED,
}

# eth_getLogs filters of the downloaded log sources (download/logs.py).
LOG_SOURCES: dict[str, dict] = {
    "order_filled_v1": {"address": list(EXCHANGES_V1), "topics": [[ORDER_FILLED_V1]]},
    "order_filled_v2": {"address": list(EXCHANGES_V2), "topics": [[ORDER_FILLED_V2]]},
    "fee_refunded": {"topics": [[FEE_REFUNDED, FEE_REFUNDED_OLD]]},
}
