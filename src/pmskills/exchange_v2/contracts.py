"""Exchange-V2 contracts and the OrderFilled event layout.

Sources: github.com/Polymarket/ctf-exchange-v2 (README contract table, `src/exchange/mixins/Events.sol`,
`src/exchange/interfaces/ITrading.sol`) and docs.polymarket.com/resources/contracts.

    event OrderFilled(bytes32 indexed orderHash, address indexed maker, address indexed taker,
                      Side side, uint256 tokenId, uint256 makerAmountFilled,
                      uint256 takerAmountFilled, uint256 fee, bytes32 builder, bytes32 metadata)

`Side` is a uint8 enum, 0 = BUY and 1 = SELL, the side of the maker's order. One match emits one
OrderFilled per maker order plus one for the taker order, so a log is a fill, not a trade.
"""

# Lower-case addresses, as eth_getLogs returns them.
EXCHANGES: dict[str, str] = {
    "0xe111180000d2663c0091e4f400237545b87b996b": "ctf_v2",
    "0xe2222d279d744050d28e00520010520000310f59": "negrisk_v2",
    # "Polymarket Protocol V2" exchange proxy, canary markets (fills in June 2026); emits the same
    # OrderFilled topic. Fetched and labelled separately, not part of the exchange-V2 target.
    "0xe3333700ca9d93003f00f0f71f8515005f6c00aa": "protocol_v2_proxy",
}
ORDER_FILLED = "0xd543adfd945773f1a62f74f0ee55a5e3b9b1a28262980ba90b1a89f2ea84d8ee"
ORDER_FILLED_SIG = (
    "OrderFilled(bytes32,address,address,uint8,uint256,uint256,uint256,uint256,bytes32,bytes32)"
)
# The seven non-indexed words of the data section, in order.
DATA_WORDS = [
    "side",
    "token_id",
    "maker_amount_filled",
    "taker_amount_filled",
    "fee",
    "builder",
    "metadata",
]
