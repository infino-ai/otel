"""Transform decoded ``Metric`` protos into Infino rows.

A single ``Metric`` fans out to **one row per data point** (matching
``schemas/metrics.py``). A metric with N data points across M
resource/scope combinations yields N×M rows. The result is a
``pyarrow.RecordBatch`` typed to that schema (see ``transform/_util.py``
for the Arrow end-to-end rationale).
"""

from __future__ import annotations

import json

import pyarrow as pa

from .. import otlp
from ..decode import OtlpRecord
from ..schemas.metrics import SCHEMA
from ._util import to_record_batch

# Oneof field name → metric_type string.
_METRIC_TYPE = {
    "gauge": "gauge",
    "sum": "sum",
    "histogram": "histogram",
    "exponential_histogram": "exp_hist",
    "summary": "summary",
}


def transform_metrics(records: list[OtlpRecord]) -> pa.RecordBatch:
    """Transform a list of decoded metrics into a RecordBatch.

    Each metric is fanned out to one row per data point.
    """
    cols: dict[str, list] = {f.name: [] for f in SCHEMA}
    for r in records:
        _append_metric(cols, r)
    return to_record_batch(cols, SCHEMA)


def _append_metric(cols: dict[str, list], r: OtlpRecord) -> None:
    metric = r.record
    which = metric.WhichOneof("data")
    if which is None:
        # A Metric with no data variant is malformed; emit nothing.
        return
    data_points = getattr(metric, which).data_points
    n = len(data_points)
    if n == 0:
        return

    # Columns constant across all data points of this metric.
    if which == "sum":
        # Sum-specific fields (apply to every data point of a Sum metric).
        is_monotonic: Any = metric.sum.is_monotonic
        aggregation_temporal: Any = metric.sum.aggregation_temporality or None
    else:
        is_monotonic = None
        aggregation_temporal = None
    cols["name"].extend([metric.name] * n)
    cols["description"].extend([metric.description or None] * n)
    cols["unit"].extend([metric.unit or None] * n)
    cols["metric_type"].extend([_METRIC_TYPE[which]] * n)
    cols["is_monotonic"].extend([is_monotonic] * n)
    cols["aggregation_temporal"].extend([aggregation_temporal] * n)
    cols["resource"].extend([otlp.resource_to_json(r.resource)] * n)
    cols["scope"].extend([otlp.scope_to_json(r.scope)] * n)

    # Per-data-point columns.
    timestamps = [None] * n
    values = [None] * n
    counts = [None] * n
    sums = [None] * n
    bucket_counts = [None] * n
    bounds = [None] * n
    quantiles = [None] * n
    attributes = [None] * n
    for i, dp in enumerate(data_points):
        timestamps[i] = dp.time_unix_nano or None
        attributes[i] = otlp.kvlist_to_json(dp.attributes)
        _fill_datapoint(
            which, dp, i, values, counts, sums, bucket_counts, bounds, quantiles
        )
    cols["timestamp"].extend(timestamps)
    cols["value"].extend(values)
    cols["count"].extend(counts)
    cols["sum"].extend(sums)
    cols["bucket_counts"].extend(bucket_counts)
    cols["bounds"].extend(bounds)
    cols["quantiles"].extend(quantiles)
    cols["attributes"].extend(attributes)


def _fill_datapoint(
    which: str,
    dp,
    i: int,
    values: list,
    counts: list,
    sums: list,
    bucket_counts: list,
    bounds: list,
    quantiles: list,
) -> None:
    """Fill data-point-specific fields (at index ``i``) based on the metric type."""
    if which in ("gauge", "sum"):
        # NumberDataPoint: value is a oneof (as_double | as_int).
        v = dp.WhichOneof("value")
        if v == "as_double":
            values[i] = dp.as_double
        elif v == "as_int":
            values[i] = int(dp.as_int)
    elif which == "histogram":
        counts[i] = int(dp.count) if dp.count else None
        sums[i] = dp.sum if dp.sum else None
        if dp.bucket_counts:
            bucket_counts[i] = json.dumps([int(c) for c in dp.bucket_counts])
        if dp.explicit_bounds:
            bounds[i] = json.dumps(list(dp.explicit_bounds))
    elif which == "exponential_histogram":
        counts[i] = int(dp.count) if dp.count else None
        sums[i] = dp.sum if dp.sum else None
        # Exponential histograms store bucket counts as nested
        # positive/negative Buckets (offset + bucket_counts[]). Serialize the
        # full shape so no information is lost.
        bucket_counts[i] = json.dumps(
            {
                "scale": dp.scale,
                "zero_count": int(dp.zero_count) if dp.zero_count else None,
                "positive": {
                    "offset": dp.positive.offset,
                    "bucket_counts": [int(c) for c in dp.positive.bucket_counts],
                } if dp.positive.bucket_counts or dp.positive.offset else None,
                "negative": {
                    "offset": dp.negative.offset,
                    "bucket_counts": [int(c) for c in dp.negative.bucket_counts],
                } if dp.negative.bucket_counts or dp.negative.offset else None,
            },
            separators=(",", ":"),
        )
    elif which == "summary":
        counts[i] = int(dp.count) if dp.count else None
        sums[i] = dp.sum if dp.sum else None
        if dp.quantile_values:
            quantiles[i] = json.dumps(
                [
                    {"quantile": q.quantile, "value": q.value}
                    for q in dp.quantile_values
                ],
                separators=(",", ":"),
            )
