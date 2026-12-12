from typing import Iterable, List
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def evaluate_shipment_dq(df: DataFrame, allowed_statuses: Iterable[str]) -> DataFrame:
    """Adds a `quarantine_reason` column (NULL when valid) for shipment/tracking rows."""
    allowed_list: List[str] = list(allowed_statuses)

    missing_shipment_id = F.col("shipment_id").isNull() | (F.trim(F.col("shipment_id")) == "")
    missing_carrier_id = F.col("carrier_id").isNull() | (F.trim(F.col("carrier_id")) == "")
    invalid_weight = F.col("weight_kg").isNull() | (F.col("weight_kg") <= 0)
    invalid_status = F.col("status").isNull() | (~F.col("status").isin(allowed_list))

    reason = (
        F.when(missing_shipment_id, F.lit("MISSING_SHIPMENT_ID"))
        .when(missing_carrier_id, F.lit("MISSING_CARRIER_ID"))
        .when(invalid_weight, F.lit("INVALID_WEIGHT"))
        .when(invalid_status, F.lit("INVALID_STATUS"))
        .otherwise(F.lit(None).cast("string"))
    )

    return df.withColumn("quarantine_reason", reason)
