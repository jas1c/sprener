
import time
import asyncio
import logging
import processing_tickers

from cryptofeed import FeedHandler
from collections import defaultdict
from add_htx import HTXPerp, HTXSpot
from add_mexc import MEXCPerp, MEXCSpot
from cryptofeed.defines import TICKER, L2_BOOK
from logging.handlers import RotatingFileHandler
from cryptofeed.exchanges import Binance, BinanceFutures, OKX, Bybit
from spreed_and_alert import find_spreads, print_spread, send_spread_alert
from resub_and_check import loop_monitor, one_shot_resubscribe_controller, build_expected

time_start = time.time()
print(f"START PARSING SYMBOL: {time_start}")

f = None
def_started = True
prices = defaultdict(dict)

root = logging.getLogger()
root.setLevel(logging.INFO)
for h in root.handlers[:]:
    root.removeHandler(h)
feed_handler = RotatingFileHandler(
    "feedhandler.log",
    maxBytes=10 * 1024 * 1024,  # 10 MB
    backupCount=2,
    encoding="utf-8")
feed_handler.setFormatter(logging.Formatter(
    "%(asctime)s | %(name)s | %(levelname)s | %(message)s"))
root.addHandler(feed_handler)


tickers_binance_spot = processing_tickers.filter_symbols(Binance, processing_tickers.get_binance_spot_symbols())
tickers_binance_perp = processing_tickers.filter_symbols(BinanceFutures, processing_tickers.get_binance_perp_symbols())
tickers_bybit_spot = processing_tickers.filter_symbols(Bybit, processing_tickers.get_bybit_spot_symbols())
tickers_bybit_perp = processing_tickers.filter_symbols(Bybit, processing_tickers.get_bybit_perp_symbols())
tickers_okx_spot = processing_tickers.filter_symbols(OKX, processing_tickers.get_okx_spot_symbols())
tickers_okx_perp = processing_tickers.filter_symbols(OKX, processing_tickers.get_okx_perp_symbols())
tickers_mexc_spot = list(processing_tickers.get_mexc_spot_symbols())
tickers_mexc_perp = list(processing_tickers.get_mexc_perp_symbols())
tickers_htx_spot = list(processing_tickers.get_htx_spot_symbols())
tickers_htx_perp = list(processing_tickers.get_htx_perp_symbols())
#print(len(tickers_htx_perp)+len(tickers_htx_spot)+len(tickers_mexc_spot)+len(tickers_mexc_perp)+len(tickers_okx_spot)+len(tickers_okx_perp)+len(tickers_bybit_perp)+len(tickers_bybit_spot)+len(tickers_binance_perp)+len(tickers_binance_spot))

(tickers_binance_spot,
 tickers_binance_perp,
 tickers_bybit_spot,
 tickers_bybit_perp,
 tickers_okx_spot,
 tickers_okx_perp,
 tickers_htx_spot,
 tickers_htx_perp,
 tickers_mexc_spot,
 tickers_mexc_perp) = processing_tickers.build_filtered_tickers(
 tickers_binance_spot,
 tickers_binance_perp,
 tickers_bybit_spot,
 tickers_bybit_perp,
 tickers_okx_spot,
 tickers_okx_perp,
 tickers_htx_spot,
 tickers_htx_perp,
 tickers_mexc_spot,
 tickers_mexc_perp)


expected = build_expected(
    tickers_binance_spot, tickers_binance_perp,
    tickers_okx_spot, tickers_okx_perp,
    tickers_htx_spot, tickers_htx_perp,
    tickers_bybit_spot, tickers_bybit_perp,
    tickers_mexc_spot, tickers_mexc_perp
)

scanner_lock = asyncio.Lock()
async def spread_scanner(interval=2):
    loop = asyncio.get_running_loop()

    while True:
        if scanner_lock.locked():
            await asyncio.sleep(interval)
            continue

        async with scanner_lock:
            prices_snapshot = {sym: markets.copy() for sym, markets in prices.items()}
            results = await loop.run_in_executor(
                None, find_spreads, prices_snapshot, 7.0, 5
            )

            for r in results:
                if print_spread(r):
                    asyncio.create_task(send_spread_alert([r]))

        await asyncio.sleep(interval)


async def update_price_spot(trade, receipt_timestamp):

    now = time.time()
    market = "spot"
    prices[trade.symbol.split("-", 1)[0]][(trade.exchange, market)] = {
        "bid": float(trade.bid),
        "ask": float(trade.ask),
        "ts": float(now)
    }

    global def_started
    if def_started:
        global f
        print(f"START SCREENER: {time_start}| difference: {time.time() - time_start}")
        asyncio.get_running_loop().create_task(spread_scanner())
        asyncio.get_running_loop().create_task(loop_monitor())
        asyncio.get_running_loop().create_task(one_shot_resubscribe_controller(f, prices, expected, CALLBACKS))
        def_started = False


async def update_price_perp(trade, receipt_timestamp):

    now = time.time()
    market = "perp"
    prices[trade.symbol.split("-", 2)[0]][(trade.exchange, market)] = {
        "bid": float(trade.bid),
        "ask": float(trade.ask),
        "ts": float(now)
    }


L2_THROTTLE = 0.7
_last_l2_update = {}
async def update_price_spot_l2(book, receipt_timestamp):
    now = time.time()
    symbol = book.symbol.split("-", 1)[0]
    market = "spot"
    exchange = book.exchange

    key = (exchange, symbol)
    last_ts = _last_l2_update.get(key, 0.0)
    if now - last_ts < L2_THROTTLE:
        return
    _last_l2_update[key] = now

    bids = None
    asks = None

    if hasattr(book, "bids") and hasattr(book, "asks"):
        bids = book.bids
        asks = book.asks

    elif hasattr(book, "book"):
        b = getattr(book, "book")
        if isinstance(b, dict):
            bids = b.get("bids") or b.get("bid")
            asks = b.get("asks") or b.get("ask")

        else:
            bids = getattr(b, "bids", None)
            asks = getattr(b, "asks", None)

    if not bids or not asks:
        return

    try:
        best_bid = max(bids)
        best_ask = min(asks)
    except Exception:
        return

    prices[symbol][(exchange, market)] = {
        "bid": float(best_bid),
        "ask": float(best_ask),
        "ts": now
    }

CALLBACKS = {
    "spot": {
        TICKER: update_price_spot,
        L2_BOOK: update_price_spot_l2,
    },
    "perp": {
        TICKER: update_price_perp,
    }
}
def chunked(lst, size):
    for i in range(0, len(lst), size):
        yield lst[i:i + size]


def main():

    global f

    f = FeedHandler()

    f.add_feed(Binance(symbols=tickers_binance_spot, channels=[TICKER], callbacks={TICKER: update_price_spot}))
    f.add_feed(OKX(symbols=tickers_okx_spot, channels=[TICKER], callbacks={TICKER: update_price_spot}))
    f.add_feed(Bybit(symbols=tickers_bybit_spot, channels=[L2_BOOK], callbacks={L2_BOOK: update_price_spot_l2}))
    for chunk in chunked(tickers_htx_spot, 30):
        f.add_feed(HTXSpot(symbols=chunk, channels=[TICKER], callbacks={TICKER: update_price_spot}))
    for chunk in chunked(tickers_mexc_spot, 30):
        f.add_feed(MEXCSpot(symbols=chunk, channels=[TICKER], callbacks={TICKER: update_price_spot}))

    f.add_feed(BinanceFutures(symbols=tickers_binance_perp, channels=[TICKER], callbacks={TICKER: update_price_perp}))
    f.add_feed(OKX(symbols=tickers_okx_perp, channels=[TICKER], callbacks={TICKER: update_price_perp}))
    f.add_feed(Bybit(symbols=tickers_bybit_perp, channels=[TICKER], callbacks={TICKER: update_price_perp}))
    for chunk in chunked(tickers_htx_perp, 30):
        f.add_feed(HTXPerp(symbols=chunk, channels=[TICKER], callbacks={TICKER: update_price_perp}))
    for chunk in chunked(tickers_mexc_perp, 30):
        f.add_feed(MEXCPerp(symbols=chunk, channels=[TICKER], callbacks={TICKER: update_price_perp}))

    f.run()


if __name__ == "__main__":
    main()
