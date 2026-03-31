
import urllib3
import requests
from cryptofeed.exceptions import UnsupportedSymbol


urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)


# Фильтр тикеров
def filter_symbols(exchange_cls, symbols):
    """
    exchange_cls: класс биржи cryptofeed (OKX, BINANCE, BYBIT, etc)
    symbols: iterable стандартизированных символов, например {"BTC-USDT", "ETH-USDT"}

    return: set поддерживаемых символов
    """
    exchange = exchange_cls()
    valid = set()

    for symbol in symbols:
        try:
            exchange.std_symbol_to_exchange_symbol(symbol)
            valid.add(symbol)
        except UnsupportedSymbol:
            pass  # символ не поддерживается
        except Exception as e:
            # на случай нестандартных ошибок
            print(f"[WARN] {exchange.id}: {symbol} -> {e}")

    return valid


def build_filtered_tickers(
    tickers_binance_spot,
    tickers_binance_perp,
    tickers_bybit_spot,
    tickers_bybit_perp,
    tickers_okx_spot,
    tickers_okx_perp,
    tickers_htx_spot,
    tickers_htx_perp,
    tickers_mexc_spot,
    tickers_mexc_perp,
):
    """
    Возвращает те же списки тикеров, но только для активов,
    которые присутствуют минимум в 2 рынках (любая биржа/spot/perp).
    """

    from collections import defaultdict

    # 1. Собираем карту: base -> набор рынков где он есть
    base_map = defaultdict(set)

    exchange_symbol_lists = [
        ("binance", "spot", tickers_binance_spot),
        ("binance", "perp", tickers_binance_perp),
        ("bybit", "spot", tickers_bybit_spot),
        ("bybit", "perp", tickers_bybit_perp),
        ("okx", "spot", tickers_okx_spot),
        ("okx", "perp", tickers_okx_perp),
        ("htx", "spot", tickers_htx_spot),
        ("htx", "perp", tickers_htx_perp),
        ("mexc", "spot", tickers_mexc_spot),
        ("mexc", "perp", tickers_mexc_perp),
    ]

    for exchange, market, symbols in exchange_symbol_lists:
        for s in symbols:
            base = s.split("-", 1)[0]
            base_map[base].add((exchange, market))

    # 2. Оставляем только активы, у которых есть хотя бы 2 рынка
    allowed_bases = {
        base for base, markets in base_map.items()
        if len(markets) >= 2
    }

    # 3. Функция фильтра одного списка тикеров
    def filter_symbols(symbols):
        return [s for s in symbols if s.split("-", 1)[0] in allowed_bases]

    # 4. Возвращаем уже очищенные списки
    return (
        filter_symbols(tickers_binance_spot),
        filter_symbols(tickers_binance_perp),
        filter_symbols(tickers_bybit_spot),
        filter_symbols(tickers_bybit_perp),
        filter_symbols(tickers_okx_spot),
        filter_symbols(tickers_okx_perp),
        filter_symbols(tickers_htx_spot),
        filter_symbols(tickers_htx_perp),
        filter_symbols(tickers_mexc_spot),
        filter_symbols(tickers_mexc_perp),
    )


# ==========================================================
# ===================== BINANCE SYMBOL =====================
# ==========================================================
def get_binance_spot_symbols():
    url = "https://api.binance.com/api/v3/exchangeInfo"
    data = requests.get(url, timeout=10).json()

    symbols = set()
    for s in data["symbols"]:
        if (
            s["status"] == "TRADING"
            and s["quoteAsset"] == "USDT"
        ):
            symbols.add(f'{s["baseAsset"]}-USDT')

    return symbols


def get_binance_perp_symbols():
    url = "https://fapi.binance.com/fapi/v1/exchangeInfo"
    data = requests.get(url, timeout=10).json()

    symbols = set()
    for s in data["symbols"]:
        if (
            s["status"] == "TRADING"
            and s["quoteAsset"] == "USDT"
            and s["contractType"] == "PERPETUAL"
        ):
            symbols.add(f'{s["baseAsset"]}-USDT-PERP')

    return symbols


# ==========================================================
# ====================== BYBIT SYMBOL ======================
# ==========================================================

def get_bybit_spot_symbols():
    url = "https://api.bybit.com/v5/market/instruments-info"
    params = {
        "category": "spot",
        "status": "Trading",
        "limit": 1000
    }

    symbols = set()

    while True:
        r = requests.get(url, params=params, timeout=10).json()
        for s in r["result"]["list"]:
            if s["quoteCoin"] == "USDT":
                symbols.add(f'{s["baseCoin"]}-USDT')

        cursor = r["result"].get("nextPageCursor")
        if not cursor:
            break
        params["cursor"] = cursor

    return symbols


def get_bybit_perp_symbols():
    url = "https://api.bybit.com/v5/market/instruments-info"
    params = {
        "category": "linear",
        "status": "Trading",
        "limit": 1000
    }

    symbols = set()

    while True:
        r = requests.get(url, params=params, timeout=10).json()
        for s in r["result"]["list"]:
            if s["quoteCoin"] == "USDT":
                symbols.add(f'{s["baseCoin"]}-USDT-PERP')

        cursor = r["result"].get("nextPageCursor")
        if not cursor:
            break
        params["cursor"] = cursor

    return symbols


# ==========================================================
# ======================= OKX SYMBOL =======================
# ==========================================================

def get_okx_spot_symbols():
    url = "https://www.okx.com/api/v5/public/instruments"
    params = {"instType": "SPOT"}

    r = requests.get(url, params=params, timeout=10).json()
    symbols = set()

    for s in r["data"]:
        base, quote = s["instId"].split("-")
        if quote == "USDT":
            symbols.add(f"{base}-USDT")

    return symbols


def get_okx_perp_symbols():
    url = "https://www.okx.com/api/v5/public/instruments"
    params = {"instType": "SWAP"}

    r = requests.get(url, params=params, timeout=10).json()
    symbols = set()

    for s in r["data"]:
        base, quote, _ = s["instId"].split("-")
        if quote == "USDT":
            symbols.add(f"{base}-USDT-PERP")

    return symbols


# ==========================================================
# ======================= HTX SYMBOL =======================
# ==========================================================

normalizedTOexchange_HTX_spot = {}
exchangeTOnormalizet_HTX_spot = {}

normalizedTOexchange_HTX_perp = {}
exchangeTOnormalizet_HTX_perp = {}


def get_htx_spot_symbols():
    url = "https://api.huobi.pro/v1/common/symbols"
    data = requests.get(url, timeout=10, verify=False).json()

    symbols = set()
    for s in data["data"]:
        if (
            s["state"] == "online"
            and s["quote-currency"] == "usdt"
        ):
            base = s["base-currency"].upper()
            exch = s["base-currency"]
            std = f"{base}-USDT"

            symbols.add(std)
            normalizedTOexchange_HTX_spot[std] = exch
            exchangeTOnormalizet_HTX_spot[exch] = std

    return symbols

def get_htx_perp_symbols():
    url = "https://api.hbdm.com/linear-swap-api/v1/swap_contract_info"
    data = requests.get(url, timeout=10, verify=False).json()

    symbols = set()
    for s in data["data"]:
        if s["contract_status"] == 1:

            base = s["symbol"]
            exch = s["contract_code"]
            std = f"{base}-USDT-PERP"

            symbols.add(std)
            normalizedTOexchange_HTX_perp[std] = exch
            exchangeTOnormalizet_HTX_perp[exch] = std

    return symbols



# ==========================================================
# ====================== MEXC SYMBOL =======================
# ==========================================================

normalizedTOexchange_MEXC_spot = {}
exchangeTOnormalizet_MEXC_spot = {}

normalizedTOexchange_MEXC_perp = {}
exchangeTOnormalizet_MEXC_perp = {}


def get_mexc_spot_symbols():
    url = "https://api.mexc.com/api/v3/exchangeInfo"
    data = requests.get(url, timeout=10).json()
    symbols = set()

    excluded = {"GAS", "ARC"}

    for s in data["symbols"]:
        if s["quoteAsset"] != "USDT":
            continue
        if str(s["status"]) not in ["1", "ENABLED", "TRADING"]:
            continue
        if "SPOT" not in s.get("permissions", []):
            continue

        base = s["baseAsset"].upper()
        if base in excluded:
            continue

        exch = s["symbol"]
        std = f"{base}-USDT"
        symbols.add(std)

        normalizedTOexchange_MEXC_spot[std] = exch
        exchangeTOnormalizet_MEXC_spot[exch] = std

    return symbols



def get_mexc_perp_symbols():
    url = "https://contract.mexc.com/api/v1/contract/detail"
    data = requests.get(url, timeout=10).json()
    symbols = set()

    for s in data["data"]:
        if s["state"] == 0:
            base = s["baseCoin"].upper()
            exch = s["symbol"]
            std = f"{base}-USDT-PERP"
            symbols.add(std)

            normalizedTOexchange_MEXC_perp[std] = exch
            exchangeTOnormalizet_MEXC_perp[exch] = std

    return symbols
