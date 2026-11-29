import argparse
import json
import subprocess
import sys
import time
from datetime import datetime, timezone

TOPIC = "binance.klines.1m"
MINUTE = 60_000
FIVE = 5 * MINUTE


def candle(symbol, open_ms, price="3000.00"):
    return {
        "schema_version": "1.0.0", "symbol": symbol, "interval": "1m",
        "open_time": open_ms, "close_time": open_ms + 59999,
        "open_price": "3000.00", "high_price": "3020.00", "low_price": "2990.00",
        "close_price": price, "volume": "1.5", "number_of_trades": 10,
        "produced_at": int(time.time() * 1000),
    }


def key_of(e):
    return f"{e['symbol']}|{e['interval']}|{e['open_time']}"


def publish(lines, keyed):
    cmd = ["docker", "exec", "-i", "crypto-kafka", "/opt/kafka/bin/kafka-console-producer.sh",
           "--bootstrap-server", "localhost:9092", "--topic", TOPIC]
    if keyed:
        cmd += ["--property", "parse.key=true"]          # key and value are separated by a tab
    result = subprocess.run(cmd, input="".join(l + "\n" for l in lines).encode("utf-8"), capture_output=True)
    if result.returncode != 0:
        sys.exit(result.stderr.decode("utf-8", "replace"))


def main():
    parser = argparse.ArgumentParser(description="Inject test events into the klines topic.")
    parser.add_argument("mode", choices=["late-in", "too-late", "bad-schema", "garbage"])
    parser.add_argument("--symbol", default="ETHUSDT")
    parser.add_argument("--minutes-ago", type=int, default=180)
    args = parser.parse_args()
    now = int(time.time() * 1000)
    floor_minute = now - now % MINUTE

    if args.mode == "late-in":
        # Two new candles in a 5-minute window that closed a few minutes ago, 20 seconds apart.
        # Both are inside the allowed lateness, so the window should fire twice (1 candle, then 2).
        window_start = (now - 8 * MINUTE) - (now - 8 * MINUTE) % FIVE
        for i, price in enumerate(("3000.00", "3010.00"), start=1):
            e = candle(args.symbol, window_start + i * MINUTE, price)
            publish([f"{key_of(e)}\t{json.dumps(e)}"], keyed=True)
            print(f"sent {key_of(e)}, window starts {datetime.fromtimestamp(window_start / 1000, timezone.utc):%H:%M} UTC")
            if i == 1:
                time.sleep(20)
    elif args.mode == "too-late":
        e = candle(args.symbol, floor_minute - args.minutes_ago * MINUTE)
        publish([f"{key_of(e)}\t{json.dumps(e)}"], keyed=True)
        print(f"sent {key_of(e)} ({args.minutes_ago} minutes old)")
    elif args.mode == "bad-schema":
        e = candle("BADUSDT", floor_minute - 3 * MINUTE)
        del e["close_price"]
        e["open_price"] = "not-a-number"
        publish([f"{key_of(e)}\t{json.dumps(e)}"], keyed=True)
        print("sent a valid JSON message that breaks the schema (missing close_price, bad open_price)")
    else:
        publish(["this-is-not-json"], keyed=False)
        print("sent a message that is not JSON")


if __name__ == "__main__":
    main()