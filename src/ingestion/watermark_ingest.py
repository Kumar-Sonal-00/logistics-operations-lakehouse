import json
from datetime import datetime, timezone
from pathlib import Path
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def load_watermark(checkpoint_path: str | Path) -> str | None:
    """Loads persisted ISO-8601 watermark timestamp from a JSON checkpoint file if it exists."""
    path = Path(checkpoint_path)
    if not path.exists():
        return None
    data = json.loads(path.read_text(encoding="utf-8"))
    return data.get("last_watermark_ts")


def save_watermark(checkpoint_path: str | Path, watermark_ts: str) -> None:
    """Persists watermark timestamp only after a batch has succeeded."""
    path = Path(checkpoint_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "last_watermark_ts": watermark_ts,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    path.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def compute_next_watermark(df: DataFrame, watermark_col: str, current_watermark_ts: str | None) -> str | None:
    """Computes the maximum observed event timestamp in the batch without regressing the watermark."""
    if df.rdd.isEmpty():
        return current_watermark_ts

    max_ts = (
        df.select(F.max(F.to_timestamp(F.col(watermark_col))).alias("max_ts"))
        .collect()[0]["max_ts"]
    )
    if max_ts is None:
        return current_watermark_ts

    candidate_iso = max_ts.astimezone(timezone.utc).isoformat() if max_ts.tzinfo else f"{max_ts.isoformat()}Z"
    if not current_watermark_ts:
        return candidate_iso

    cur_dt = datetime.fromisoformat(current_watermark_ts.replace("Z", "+00:00"))
    cand_dt = datetime.fromisoformat(candidate_iso.replace("Z", "+00:00"))
    return candidate_iso if cand_dt > cur_dt else current_watermark_ts


def filter_by_watermark(
    df: DataFrame,
    watermark_col: str,
    last_watermark_ts: str | None,
    late_arrival_seconds: int = 0,
) -> DataFrame:
    """
    Filters incoming records using event time (`watermark_col`) with an optional
    late-arrival grace window (`late_arrival_seconds`) so delayed events within the
    allowed window are retained while deduplication handles duplicates downstream.
    """
    if not last_watermark_ts:
        return df

    event_epoch = F.to_timestamp(F.col(watermark_col)).cast("long")
    cutoff_epoch = F.to_timestamp(F.lit(last_watermark_ts)).cast("long") - int(late_arrival_seconds)
    return df.filter(event_epoch >= cutoff_epoch)
