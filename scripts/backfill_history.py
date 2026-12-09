import argparse
import csv
import io
import os
import time
import urllib.error
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor

import clickhouse_connect

from envfile import load_env

load_env()

URL = "https://data.binance.vision/data/spot/monthly/klines/{s}/1m/{s}-1m-{ym}.zip"
START, END = (2024, 5), (2026, 10)   # END is before the batch and live window, so nothing overlaps
SYMBOLS = ("BTC ETH BNB XRP ADA DOGE SOL TRX DOT LTC LINK AVAX ATOM UNI ETC XLM BCH FIL NEAR ALGO VET ICP APT "
           "ARB OP INJ AAVE GRT SAND MANA AXS THETA XTZ EGLD FLOW CHZ CRV MKR SNX LDO RUNE KAVA ZIL ENJ BAT "
           "ZEC DASH NEO IOTA EOS").split()
COLUMNS = ["source", "symbol", "interval", "open_time_ms", "close_time_ms", "open_price_raw", "high_price_raw",
           "low_price_raw", "close_price_raw", "volume_raw", "number_of_trades"]


def months():
    y, m = START
    while (y, m) <= END:
        yield f"{y}-{m:02d}"
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)


def download(symbol, ym):
    request = urllib.request.Request(URL.format(s=symbol, ym=ym), headers={"User-Agent": "medallion-backfill/1.0"})
    for attempt in range(3):
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                return response.read()
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return None                      # this pair did not exist or was delisted that month
            time.sleep(3 * (attempt + 1))
        except Exception:
            time.sleep(3 * (attempt + 1))
    raise RuntimeError(f"could not download {symbol} {ym}")


def parse(symbol, blob):
    rows = []
    with zipfile.ZipFile(io.BytesIO(blob)) as z, z.open(z.namelist()[0]) as f:
        for rec in csv.reader(io.TextIOWrapper(f, encoding="utf-8")):
            if not rec or not rec[0].isdigit():
                continue                          # header line, if the file has one
            open_ms, close_ms = int(rec[0]), int(rec[6])
            if len(rec[0]) >= 16:
                open_ms //= 1000                  # newer files use microseconds
            if len(rec[6]) >= 16:
                close_ms //= 1000
            rows.append(("backfill", symbol, "1m", open_ms, close_ms,
                         rec[1], rec[2], rec[3], rec[4], rec[5], int(rec[8])))
    return rows


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--target-rows", type=int, default=50_500_000)
    parser.add_argument("--max-files", type=int, default=0)
    parser.add_argument("--workers", type=int, default=4)
    args = parser.parse_args()

    ch = clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "localhost"),
        port=int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123")),
        username=os.getenv("CLICKHOUSE_USER", "default"),
        password=os.environ["CLICKHOUSE_PASSWORD"],
        database="medallion_warehouse",
    )
    done = {(s, int(ym)) for s, ym in ch.query(
        "SELECT symbol, toYYYYMM(open_time) FROM bronze_market_candles WHERE source = 'backfill' "
        "GROUP BY symbol, toYYYYMM(open_time)").result_rows}
    total = ch.query("SELECT count() FROM bronze_market_candles").result_rows[0][0]
    todo = [(f"{s}USDT", ym) for s in SYMBOLS for ym in months()
            if (f"{s}USDT", int(ym.replace("-", ""))) not in done]
    if args.max_files:
        todo = todo[:args.max_files]
    print(f"bronze has {total:,} rows, {len(todo)} files to load, stopping at {args.target_rows:,} rows")

    inserted = files = missing = 0
    started = time.time()
    step = args.workers * 2
    with ThreadPoolExecutor(args.workers) as pool:
        for i in range(0, len(todo), step):
            batch = todo[i:i + step]
            for (symbol, ym), blob in zip(batch, pool.map(lambda t: download(*t), batch)):
                if blob is None:
                    missing += 1
                    continue

                rows = parse(symbol, blob)
                if rows:
                    for attempt in range(4):
                        try:
                            ch.insert("landing_market_candles", rows, column_names=COLUMNS)
                            break
                        except Exception as exc:
                            if attempt == 3:
                                raise
                            print(f"insert failed ({type(exc).__name__}), retry {attempt + 1}", flush=True)
                            time.sleep(10)

                    inserted += len(rows)
                    files += 1

            print(f"{files} files, {inserted:,} rows, {missing} missing files, bronze about {total + inserted:,}, "
                  f"{(time.time() - started) / 60:.1f} min", flush=True)
            if total + inserted >= args.target_rows:
                break

    rejected = ch.query("SELECT count() FROM quarantine_market_candles WHERE source = 'backfill'").result_rows[0][0]
    print(f"DONE: {inserted:,} rows loaded, {rejected:,} rejected by the contract, {missing} files did not exist")


if __name__ == "__main__":
    main()