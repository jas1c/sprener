
import json
import asyncio

from cryptofeed.feed import Feed
from cryptofeed.types import Ticker
from cryptofeed.defines import TICKER
from cryptofeed.symbols import Symbols
from cryptofeed.connection import WebsocketEndpoint

from processing_tickers import (
    normalizedTOexchange_MEXC_spot,
    exchangeTOnormalizet_MEXC_spot,
    normalizedTOexchange_MEXC_perp,
    exchangeTOnormalizet_MEXC_perp,
)

from buf.PushDataV3ApiWrapper_pb2 import PushDataV3ApiWrapper


# ==========================================================
# ======================= MEXC SPOT ========================
# ==========================================================

class MEXCSpot(Feed):
    id = "MEXC_SPOT"

    websocket_endpoints = [
        WebsocketEndpoint("wss://wbs-api.mexc.com/ws")
    ]

    websocket_channels = {
        TICKER: "ticker"
    }

    channels = {
        TICKER: "ticker"
    }

    @classmethod
    def build_symbol_mapping(cls):
        Symbols.set(cls.id,
                    normalizedTOexchange_MEXC_spot,
                    exchangeTOnormalizet_MEXC_spot)
        return exchangeTOnormalizet_MEXC_spot

    def __init__(self, **kwargs):
        if self.id not in Symbols.data:
            self.build_symbol_mapping()
        super().__init__(**kwargs)

    async def subscribe(self, conn):
        for exch_symbol in set(self.subscription[TICKER]):
            msg = {
                "method": "SUBSCRIPTION",
                "params": [
                    f"spot@public.aggre.bookTicker.v3.api.pb@100ms@{exch_symbol}"
                ]
            }

            await conn.write(json.dumps(msg))
            await asyncio.sleep(0.05)

    async def message_handler(self, msg, conn, timestamp):
        if isinstance(msg, str):
            data = json.loads(msg)

            if data.get("method") == "PING":
                await conn.write(json.dumps({"method": "PONG"}))
                return

            return

        if not isinstance(msg, (bytes, bytearray)):
            return

        wrapper = PushDataV3ApiWrapper()
        wrapper.ParseFromString(msg)

        if not wrapper.channel.startswith(
                "spot@public.aggre.bookTicker.v3.api.pb"
        ):
            return

        if not wrapper.HasField("publicAggreBookTicker"):
            return

        pb = wrapper.publicAggreBookTicker

        exch_symbol = wrapper.symbol
        std_symbol = self.exchange_symbol_mapping.get(exch_symbol)

        if not std_symbol:
            return

        # --- Создаём ticker ---
        ticker = Ticker(
            exchange=self.id,
            symbol=std_symbol,
            bid=float(pb.bidPrice),
            ask=float(pb.askPrice),
            timestamp=timestamp,
            raw=wrapper
        )

        await self.callback(TICKER, ticker, timestamp)


# ==========================================================
# ======================= MEXC PERP ========================
# ==========================================================

class MEXCPerp(Feed):
    id = "MEXC_PERP"

    websocket_endpoints = [
        WebsocketEndpoint("wss://contract.mexc.com/edge")
    ]

    websocket_channels = {
        TICKER: "ticker"
    }

    channels = {
        TICKER: "ticker"
    }

    @classmethod
    def build_symbol_mapping(cls):
        Symbols.set(cls.id,
                    normalizedTOexchange_MEXC_perp,
                    exchangeTOnormalizet_MEXC_perp)
        return exchangeTOnormalizet_MEXC_perp

    def __init__(self, **kwargs):
        if self.id not in Symbols.data:
            self.build_symbol_mapping()
        super().__init__(**kwargs)

    async def _ping_loop(self, conn):
        while True:
            try:
                await conn.write(json.dumps({"method": "ping"}))
                await asyncio.sleep(20)

            except Exception:
                return

    async def subscribe(self, conn):
        asyncio.create_task(self._ping_loop(conn))
        for exch_symbol in set(self.subscription[TICKER]):
            msg = {
                "method": "sub.ticker",
                "param": {
                    "symbol": exch_symbol
                }
            }

            await conn.write(json.dumps(msg))
            await asyncio.sleep(0.05)

    async def message_handler(self, msg, conn, timestamp):
        if isinstance(msg, (bytes, bytearray)):
            msg = msg.decode()
        try:
            data = json.loads(msg)
        except Exception:
            return
        if data.get("method") == "ping":
            await conn.write(json.dumps({"method": "pong"}))
            return
        if "code" in data and "msg" in data:
            return
        if data.get("channel") != "push.ticker":
            return
        tick = data.get("data")
        if not tick:
            return
        if "bid1" not in tick or "ask1" not in tick:
            return

        exch_symbol = tick.get("symbol")
        std_symbol = self.exchange_symbol_mapping.get(exch_symbol)

        if not std_symbol:
            return

        bid = float(tick["bid1"])
        ask = float(tick["ask1"])

        ticker = Ticker(
            exchange=self.id,
            symbol=std_symbol,
            bid=bid,
            ask=ask,
            timestamp=timestamp,
            raw=data
        )

        await self.callback(TICKER, ticker, timestamp)
