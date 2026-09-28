"""Shared Arrow helper for the per-signal transforms.

The transforms build per-column Python lists in a single pass over the
records, then construct one ``pyarrow.RecordBatch`` typed to the signal's
schema (see :mod:`infino_otel.schemas`). Arrow then flows end to end: the
batcher batches RecordBatches, the consumer assembles sub-batch Tables, and
the Infino SDK appends Arrow directly — no per-row dicts and no
dict-to-Arrow coercion anywhere in the write path.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

import pyarrow as pa


def to_record_batch(cols: Mapping[str, Sequence], schema: pa.Schema) -> pa.RecordBatch:
    """Build a RecordBatch typed to ``schema`` from per-column value lists.

    ``cols`` maps each field name in ``schema`` to the list of that column's
    values (one per row, in row order). Empty lists yield a valid zero-row
    batch (the "this message produced no rows" case).
    """
    return pa.RecordBatch.from_arrays(
        [pa.array(cols[f.name], type=f.type) for f in schema],
        schema=schema,
    )
