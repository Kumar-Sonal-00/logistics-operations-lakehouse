from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def filter_by_watermark(
    df: DataFrame,
    watermark_col: str,
    last_watermark_ts: str | None,
) -> DataFrame:
    """Filters records strictly newer than `last_watermark_ts` (ISO-8601 string)."""
    if not last_watermark_ts:
        return df

    ts_col = F.to_timestamp(F.col(watermark_col))
    cutoff = F.to_timestamp(F.lit(last_watermark_ts))
    return df.filter(ts_col > cutoff)
