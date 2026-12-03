from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

BASE = Path(__file__).resolve().parent.parent
RAW = BASE / "data/raw/polymarket/data/prices"
OUT = BASE / "data/processed/spark_compatible_prices"
SEASONS = ["2024-25", "2025-26"]


def convert(season):
    source = pq.ParquetFile(RAW / f"prices-{season}.parquet")
    schema = source.schema_arrow
    index = schema.get_field_index("timestamp")
    target = schema.set(index, pa.field("timestamp", pa.timestamp("us", tz="UTC")))
    path = OUT / f"prices-{season}.parquet"
    rows = 0
    with pq.ParquetWriter(path, target) as writer:
        for batch in source.iter_batches(batch_size=1_000_000):
            table = pa.Table.from_batches([batch])
            table = table.set_column(index, "timestamp", table.column(index).cast(target.field(index).type))
            writer.write_table(table)
            rows += table.num_rows
    print(f"{season}: {rows:,} rows -> {path.relative_to(BASE)}")


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    for season in SEASONS:
        convert(season)


if __name__ == "__main__":
    main()
