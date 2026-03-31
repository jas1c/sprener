
import asyncio

from cryptofeed import FeedHandler
from collections import defaultdict
from add_htx import HTXPerp, HTXSpot
from add_mexc import MEXCPerp, MEXCSpot
from spreed_and_alert import mistake_alert
from cryptofeed.defines import TICKER, L2_BOOK
from cryptofeed.exchanges import Binance, BinanceFutures, OKX, Bybit


def build_expected(
    tickers_binance_spot, tickers_binance_perp,
    tickers_okx_spot, tickers_okx_perp,
    tickers_htx_spot, tickers_htx_perp,
    tickers_bybit_spot, tickers_bybit_perp,
    tickers_mexc_spot, tickers_mexc_perp
):
    expected = set()

    for s in tickers_binance_spot:
        expected.add(("BINANCE", s, "spot"))

    for s in tickers_binance_perp:
        expected.add(("BINANCE_FUTURES", s, "perp"))

    for s in tickers_okx_spot:
        expected.add(("OKX", s, "spot"))

    for s in tickers_okx_perp:
        expected.add(("OKX", s, "perp"))

    for s in tickers_htx_spot:
        expected.add(("HTX_SPOT", s, "spot"))

    for s in tickers_htx_perp:
        expected.add(("HTX_PERP", s, "perp"))

    for s in tickers_bybit_spot:
        expected.add(("BYBIT", s, "spot"))

    for s in tickers_bybit_perp:
        expected.add(("BYBIT", s, "perp"))

    for s in tickers_mexc_spot:
        expected.add(("MEXC_SPOT", s, "spot"))

    for s in tickers_mexc_perp:
        expected.add(("MEXC_PERP", s, "perp"))

    return expected


def get_connected_from_prices(prices):
    connected = set()

    for base_symbol, markets in prices.items():
        for (exchange, market) in markets.keys():
            if market == "spot":
                symbol = f"{base_symbol}-USDT"
            elif market == "perp":
                symbol = f"{base_symbol}-USDT-PERP"
            else:
                continue

            connected.add((exchange, symbol, market))

    return connected


def chunked(lst, size):
    for i in range(0, len(lst), size):
        yield lst[i:i + size]


def resubscribe_dead_tickers(f: FeedHandler, dead, callbacks):
    if not dead:
        print("✅ No dead tickers to resubscribe")
        return

    print(f"🔁 Resubscribing {len(dead)} tickers")

    by_exchange = defaultdict(list)
    for ex, sym, market in dead:
        by_exchange[(ex, market)].append(sym)

    for (exchange, market), symbols in by_exchange.items():
        for chunk in chunked(symbols, 20):
            try:
                if exchange == "BINANCE" and market == "spot":
                    f.add_feed(
                        Binance(
                            symbols=chunk,
                            channels=[TICKER],
                            callbacks=callbacks["spot"]
                        )
                    )

                elif exchange == "BINANCE_FUTURES" and market == "perp":
                    f.add_feed(
                        BinanceFutures(
                            symbols=chunk,
                            channels=[TICKER],
                            callbacks=callbacks["perp"]
                        )
                    )

                elif exchange == "OKX" and market == "spot":
                    f.add_feed(
                        OKX(
                            symbols=chunk,
                            channels=[TICKER],
                            callbacks=callbacks["spot"]
                        )
                    )

                elif exchange == "OKX" and market == "perp":
                    f.add_feed(
                        OKX(
                            symbols=chunk,
                            channels=[TICKER],
                            callbacks=callbacks["perp"]
                        )
                    )

                elif exchange == "BYBIT" and market == "spot":
                    f.add_feed(
                        Bybit(
                            symbols=chunk,
                            channels=[L2_BOOK],
                            callbacks={L2_BOOK: callbacks["spot"][L2_BOOK]}
                        )
                    )

                elif exchange == "BYBIT" and market == "perp":
                    f.add_feed(
                        Bybit(
                            symbols=chunk,
                            channels=[TICKER],
                            callbacks=callbacks["perp"]
                        )
                    )

                elif exchange == "HTX_SPOT":
                    f.add_feed(
                        HTXSpot(
                            symbols=chunk,
                            channels=[TICKER],
                            callbacks=callbacks["spot"]
                        )
                    )

                elif exchange == "HTX_PERP":
                    f.add_feed(
                        HTXPerp(
                            symbols=chunk,
                            channels=[TICKER],
                            callbacks=callbacks["perp"]
                        )
                    )

                elif exchange == "MEXC_SPOT":
                    f.add_feed(
                        MEXCSpot(
                            symbols=chunk,
                            channels=[TICKER],
                            callbacks=callbacks["spot"]
                        )
                    )

                elif exchange == "MEXC_PERP":
                    f.add_feed(
                        MEXCPerp(
                            symbols=chunk,
                            channels=[TICKER],
                            callbacks=callbacks["perp"]
                        )
                    )

            except Exception as e:
                print("❌ resubscribe error:", e)


async def one_shot_resubscribe_controller(
    f: FeedHandler,
    prices,
    expected,
    callbacks,
    delay_before=222
):
    await asyncio.sleep(delay_before)

    connected = get_connected_from_prices(prices)
    dead = expected - connected

    print(f"🚨 Missing before resub: {len(dead)}")
    asyncio.create_task(mistake_alert(f"{len(dead)} tickers dead", "reSUBSCRIBE"))

    resubscribe_dead_tickers(f, dead, callbacks)

    await asyncio.sleep(30)

    connected_after = get_connected_from_prices(prices)
    still_dead = expected - connected_after

    print(f"❗ Missing after resub: {len(still_dead)}")

    if still_dead:
        asyncio.create_task(mistake_alert(f"{len(still_dead)} tickers still dead", "NO SUBSCRIBE"))


async def loop_monitor():
    loop = asyncio.get_running_loop()
    last = loop.time()

    while True:
        await asyncio.sleep(1)
        now = loop.time()
        lag = now - last - 1

        if lag > 0.7:
            asyncio.create_task(mistake_alert(f"{round(lag, 3)} seconds", "LOOP LAG"))

        last = now
