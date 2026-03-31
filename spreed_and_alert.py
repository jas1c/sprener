
import os
import time
import aiohttp
import asyncio
import logging
import requests
from dotenv import load_dotenv
from collections import OrderedDict
from logging.handlers import RotatingFileHandler


class LimitedDict(OrderedDict):
    def __init__(self, max_size: int):
        super().__init__()
        self.max_size = max_size

    def __setitem__(self, key, value):
        if key in self:
            self.move_to_end(key)
        super().__setitem__(key, value)

        if len(self) > self.max_size:
            self.popitem(last=False)

    def get(self, key, default=None):
        if key in self:
            self.move_to_end(key)
            return super().get(key)
        return default


load_dotenv()

DECIMAL_100 = float("100")
SPREAD_UPDATE_PCT = float("10")
TIME_LIMIT_UPDATE = 43200.00 # 12 часов
last_printed_spreads = LimitedDict(max_size=77)

MISTAKE_ALERT_COOLDOWN = 7777
_last_mistake_alert = LimitedDict(max_size=77)

all_good = time.time()


def print_spread(tiker) -> bool:
    """
    Возвращает True, если прошло достаточно времени или спред увеличился на SPREAD_UPDATE_PCT %, иначе - False.
    """

    key = (
        tiker["buy"]["exchange"],
        tiker["symbol"],
        tiker["buy"]["market"]
    )

    last = last_printed_spreads.get(key)

    if last is None:
        last_printed_spreads[key] = {
            "time_output": tiker["time"],
            "spread_pct": tiker["spread%"]
        }
        return True

    if tiker["time"] - last["time_output"] >= TIME_LIMIT_UPDATE:
        last_printed_spreads[key]["time_output"] = tiker["time"]
        last_printed_spreads[key]["spread_pct"] = tiker["spread%"]
        return True

    if tiker["spread%"] - last["spread_pct"] >= SPREAD_UPDATE_PCT:
        last_printed_spreads[key]["spread_pct"] = tiker["spread%"]
        last_printed_spreads[key]["time_output"] = tiker["time"]
        return True

    return False


def find_spreads(prices, max_age, min_spread_pct):
    global all_good
    min_spread_pct = float(min_spread_pct)
    now = time.time()
    results = []
    a = []

    for symbol, markets in prices.items():

        min_buy = None
        max_sell = None
        min_src = None
        max_src = None

        for (exchange, market), p in markets.items():
            ts = p["ts"]
            delay = now - ts

            if now - all_good > 777:
                all_good = now
                mistake_alert_sync(f">>>ALL>>>",
                                   f">>>GOOD>>>")

            if delay > 777:
                key = (exchange, symbol, market)
                last_ts = _last_mistake_alert.get(key)

                if last_ts is None or now - last_ts >= MISTAKE_ALERT_COOLDOWN:
                    mistake_alert_sync(
                        f">>>{exchange}\n>>>{symbol}\n>>>{market}",
                        f"Time MISTAKE for {round(now - ts, 2)}sec"
                    )
                _last_mistake_alert[key] = now

            if delay > max_age:
                continue

            ask = float(p["ask"])
            bid = float(p["bid"])

            if ask <= 0 or bid <= 0:
                continue

            if min_buy is None or ask < min_buy:
                min_buy = ask
                min_src = (exchange, market)

            if market == "perp":
                if max_sell is None or bid > max_sell:
                    max_sell = bid
                    max_src = (exchange, market)

        if min_buy is None or max_sell is None:
            continue

        if min_buy <= 0:
            continue

        spread = max_sell - min_buy
        if spread <= 0:
            continue

        spread_pct = (spread / min_buy) * 100.0
        if spread_pct < min_spread_pct:
            continue

        results.append({
            "symbol": symbol,
            "spread": spread,
            "spread%": spread_pct,
            "time": now,
            "buy": {
                "exchange": min_src[0],
                "market": min_src[1],
                "price": min_buy
            },
            "sell": {
                "exchange": max_src[0],
                "market": max_src[1],
                "price": max_sell
            }
        })
    return results







#------------------
#   ALERT in TG
#------------------


TG_BOT_TOKEN_MISTAKE = os.getenv("TG_BOT_TOKEN_MISTAKE")
TG_CHAT_ID_MISTAKE = os.getenv("TG_CHAT_ID_MISTAKE")

TG_BOT_TOKEN_ALERT = os.getenv("TG_BOT_TOKEN_ALERT")
TG_CHAT_ID_ALERT = os.getenv("TG_CHAT_ID_ALERT")

if not all([
    TG_BOT_TOKEN_MISTAKE,
    TG_CHAT_ID_MISTAKE,
    TG_BOT_TOKEN_ALERT,
    TG_CHAT_ID_ALERT
]):
    raise RuntimeError("❌ Telegram env vars are not set")

TG_API_URL_MISTAKE = f"https://api.telegram.org/bot{TG_BOT_TOKEN_MISTAKE}/sendMessage"
TG_API_URL_ALERT = f"https://api.telegram.org/bot{TG_BOT_TOKEN_ALERT}/sendMessage"

MAX_RETRIES = 5
RETRY_DELAY = 2.0
REQUEST_TIMEOUT = 10


logger = logging.getLogger("tg_alerts")
logger.setLevel(logging.INFO)
logger.propagate = False

handler = RotatingFileHandler(
    "tg_alerts.log",
    maxBytes=5 * 1024 * 1024,  # 5 MB
    backupCount=3,
    encoding="utf-8"
)

formatter = logging.Formatter(
    "%(asctime)s | %(levelname)s | %(message)s"
)
handler.setFormatter(formatter)

logger.addHandler(handler)


def format_spreads(spreads: list[dict]) -> str:

    lines = ["🚨 *SPREAD ALERT* 🚨\n"]

    for r in spreads:
        lines.append(
            f"*{r['symbol']}*\n"
            f"📈 Spread: *{r['spread%']:.2f}%*\n"
            f"🟢 BUY: {r['buy']['exchange']} {r['buy']['market']} @ `{r['buy']['price']}`\n"
            f"🔴 SELL: {r['sell']['exchange']} {r['sell']['market']} @ `{r['sell']['price']}`\n"
            f"⏱ {time.strftime('%H:%M:%S', time.localtime(r['time']))}\n"
            "────────────"
        )
    return "\n".join(lines)


async def send_spread_alert(alert: list[dict]) -> None:

    payload = {
        "chat_id": TG_CHAT_ID_ALERT,
        "text": format_spreads(alert),
        "parse_mode": "HTML",
        "disable_web_page_preview": True
    }

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            timeout = aiohttp.ClientTimeout(total=REQUEST_TIMEOUT)

            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.post(TG_API_URL_ALERT, json=payload) as resp:
                    text = await resp.text()

                    if resp.status == 200:
                        logger.info(
                            f"Alert sent successfully | symbols: {[r['symbol'] for r in alert]}"
                        )
                        return
                    else:
                        raise RuntimeError(
                            f"Telegram error {resp.status}: {text}"
                        )

        except Exception as e:
            logger.warning(
                f"Attempt {attempt}/{MAX_RETRIES} failed: {e}"
            )

            if attempt < MAX_RETRIES:
                await asyncio.sleep(RETRY_DELAY * attempt)

            elif resp.status == 429:
                retry = text.get("parameters", {}).get("retry_after", 5)
                logging.warning(f"TG rate limit, sleep {retry}s")
                await asyncio.sleep(retry)
                continue

            else:
                logger.error(
                    f"Failed to send alert after {MAX_RETRIES} attempts | "
                    f"symbols: {[r['symbol'] for r in alert]}"
                )


async def mistake_alert(alert, name_mistake) -> None:

    payload = {
        "chat_id": TG_CHAT_ID_MISTAKE,
        "text": f"{alert}\n____________________\n{name_mistake}",
        "parse_mode": "HTML",
        "disable_web_page_preview": True
    }

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            timeout = aiohttp.ClientTimeout(total=REQUEST_TIMEOUT)

            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.post(TG_API_URL_MISTAKE, json=payload) as resp:
                    text = await resp.text()

                    if resp.status == 200:
                        logger.info(
                            f"Alert for !!!MISTAKE!!!: {name_mistake} sent successfully | symbols: {[r[0] for r in alert]}"
                        )
                        return

                    elif resp.status == 429:
                        retry = text.get("parameters", {}).get("retry_after", 5)
                        logging.warning(f"TG rate limit, sleep {retry}s")
                        await asyncio.sleep(retry)
                        continue

                    else:
                        raise RuntimeError(
                            f"Telegram error {resp.status}: {text}"
                        )

        except Exception as e:
            logger.warning(
                f"for !!!MISTAKE!!!: {name_mistake} Attempt {attempt}/{MAX_RETRIES} failed: {e}"
            )

            if attempt < MAX_RETRIES:
                await asyncio.sleep(RETRY_DELAY * attempt)
            else:
                logger.error(
                    f"Failed to send alert for !!!MISTAKE!!!: {name_mistake} after {MAX_RETRIES} attempts | "
                    f"symbols: {[r[0] for r in alert]}"
                )


def mistake_alert_sync(alert, name_mistake) -> None:
    payload = {
        "chat_id": TG_CHAT_ID_MISTAKE,
        "text": f"{alert}\n____________________\n{name_mistake}",
        "parse_mode": "HTML",
        "disable_web_page_preview": True
    }

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = requests.post(
                TG_API_URL_MISTAKE,
                json=payload,
                timeout=REQUEST_TIMEOUT
            )

            if resp.status_code == 200:
                logger.info(
                    f"Alert for !!!MISTAKE!!!: {name_mistake} sent successfully"
                )
                return

            elif resp.status_code == 429:
                try:
                    data = resp.json()
                    retry = data.get("parameters", {}).get("retry_after", 5)
                except Exception:
                    retry = 5

                logger.warning(f"TG rate limit, sleep {retry}s")
                time.sleep(retry)
                continue

            else:
                raise RuntimeError(
                    f"Telegram error {resp.status_code}: {resp.text}"
                )

        except Exception as e:
            logger.warning(
                f"for !!!MISTAKE!!!: {name_mistake} "
                f"Attempt {attempt}/{MAX_RETRIES} failed: {e}"
            )

            if attempt < MAX_RETRIES:
                time.sleep(RETRY_DELAY * attempt)
            else:
                logger.error(
                    f"Failed to send alert for !!!MISTAKE!!!: {name_mistake} "
                    f"after {MAX_RETRIES} attempts"
                )
