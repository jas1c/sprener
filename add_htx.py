
import json
import gzip
import asyncio

from cryptofeed.feed import Feed
from cryptofeed.types import Ticker
from cryptofeed.defines import TICKER
from cryptofeed.symbols import Symbols
from cryptofeed.connection import WebsocketEndpoint
from processing_tickers import normalizedTOexchange_HTX_perp, normalizedTOexchange_HTX_spot, exchangeTOnormalizet_HTX_spot, exchangeTOnormalizet_HTX_perp


class HTXSpot(Feed):
    id = "HTX_SPOT"

    websocket_endpoints = [
        WebsocketEndpoint("wss://api.htx.com/ws")
    ]

    websocket_channels = {
        TICKER: "ticker"
    }

    channels = {
        TICKER: "ticker"
    }

    @classmethod
    def build_symbol_mapping(cls):
        Symbols.set(cls.id, normalizedTOexchange_HTX_spot, exchangeTOnormalizet_HTX_spot)
        return exchangeTOnormalizet_HTX_spot

    def __init__(self, **kwargs):
        if self.id not in Symbols.data:
            self.build_symbol_mapping()

        super().__init__(**kwargs)

    async def subscribe(self, conn):
        symbols = list(set(self.subscription[TICKER]))

        for exch_symbol in symbols:
            msg = {
                "sub": f"market.{exch_symbol}.ticker",
                "id": exch_symbol
            }
            await conn.write(json.dumps(msg))
            await asyncio.sleep(0.05)

    async def message_handler(self, msg, conn, timestamp):
        if isinstance(msg, (bytes, bytearray)):
            msg = gzip.decompress(msg).decode()

        data = json.loads(msg)

        # ping / pong
        if "ping" in data:
            await conn.write(json.dumps({"pong": data["ping"]}))
            return

        if "tick" not in data:
            return

        exch_symbol = data["ch"].split(".")[1]
        std_symbol = self.exchange_symbol_mapping.get(exch_symbol)
        if not std_symbol:
            return

        tick = data["tick"]

        ticker = Ticker(
            exchange=self.id,
            symbol=std_symbol,
            bid=float(tick["bid"]),
            ask=float(tick["ask"]),
            timestamp=timestamp,
            raw=data
        )

        await self.callback(TICKER, ticker, timestamp)


class HTXPerp(Feed):
    id = "HTX_PERP"

    websocket_endpoints = [
        WebsocketEndpoint("wss://api.hbdm.com/linear-swap-ws")
    ]

    websocket_channels = {TICKER: "ticker"}

    channels = {TICKER: "ticker"}

    @classmethod
    def build_symbol_mapping(cls):
        Symbols.set(cls.id, normalizedTOexchange_HTX_perp, exchangeTOnormalizet_HTX_perp,)
        return exchangeTOnormalizet_HTX_perp

    def __init__(self, **kwargs):
        if self.id not in Symbols.data:
            self.build_symbol_mapping()

        super().__init__(**kwargs)

    async def subscribe(self, conn):
        symbols = set(self.subscription[TICKER])

        for exch_symbol in symbols:
            msg = {
                "sub": f"market.{exch_symbol}.bbo",
                "id": exch_symbol
            }
            await conn.write(json.dumps(msg))
            await asyncio.sleep(0.05)

    async def message_handler(self, msg, conn, timestamp):
        if isinstance(msg, (bytes, bytearray)):
            msg = gzip.decompress(msg).decode()

        data = json.loads(msg)

        if "ping" in data:
            await conn.write(json.dumps({"pong": data["ping"]}))
            return

        if "tick" not in data or "ch" not in data:
            return

        ch = data["ch"]
        if not ch.endswith(".bbo"):
            return

        exch_symbol = ch.split(".")[1]
        std_symbol = self.exchange_symbol_mapping.get(exch_symbol)
        if not std_symbol:
            return

        tick = data["tick"]

        bid_raw = tick.get("bid")
        ask_raw = tick.get("ask")

        if not bid_raw or not ask_raw:
            return

        bid_price = bid_raw[0]
        ask_price = ask_raw[0]

        ticker = Ticker(
            exchange=self.id,
            symbol=std_symbol,
            bid=float(bid_price),
            ask=float(ask_price),
            timestamp=timestamp,
            raw=data
        )

        await self.callback(TICKER, ticker, timestamp)