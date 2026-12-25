"""Convert official TLC yellow taxi parquet into canonical CSV (UTC interpretation)."""
import argparse
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
import urllib.request

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--month", default="2025-01")
    parser.add_argument("--limit", type=int, default=10000)
    parser.add_argument("--output", type=Path, default=Path("data/downloads/trips.csv"))
    args = parser.parse_args()
    import pyarrow.parquet as pq
    import re
    if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", args.month) or args.limit < 1:
        parser.error("invalid month or limit")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    parquet = args.output.parent / f"yellow_tripdata_{args.month}.parquet"
    if not parquet.exists():
        temporary = parquet.with_suffix(".parquet.part")
        urllib.request.urlretrieve(
            f"https://d37ci6vzurychx.cloudfront.net/trip-data/{parquet.name}", temporary)
        temporary.replace(parquet)
    fields = ["tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "total_amount"]
    count = 0
    from datetime import timezone
    with args.output.open("w", encoding="utf-8") as out:
        for batch in pq.ParquetFile(parquet).iter_batches(columns=fields):
            for row in batch.to_pylist():
                try:
                    pickup, dropoff = [int(row[field].replace(tzinfo=timezone.utc).timestamp()*1000)
                                       for field in fields[:2]]
                    zone = int(row[fields[2]])
                    cents = int((Decimal(str(row[fields[3]]))*100).quantize(
                        Decimal("1"), rounding=ROUND_HALF_UP))
                except (ValueError, TypeError, AttributeError, ArithmeticError):
                    continue
                if not (0 <= pickup <= 4102444800000 and 0 < dropoff-pickup <= 86400000
                        and 1 <= zone <= 265 and 0 <= cents <= 10000000):
                    continue
                out.write(f"tlc-{args.month}-{count},{pickup},{dropoff},{zone},{cents}\n")
                count += 1
                if count == args.limit:
                    return
if __name__ == "__main__":
    main()
