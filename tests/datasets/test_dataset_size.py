"""
Unit tests for the Dataset `size` and `encodingFormat` properties (issue #31).

No database is required — schema validation happens at construction time
(Pydantic `@model_validator`, backed by the JSON Schema files).

`size` is a number of bytes, unlike the `contentSize` of a file node, which is
a string carrying its unit ("154411 B"). The dataset list filters and sorts on
the number, so a string must not slip through.
"""

from uuid import uuid4

import pytest
from pydantic import ValidationError

from moma_management.domain.dataset import Dataset
from moma_management.domain.generated.nodes.node_schema import Node


def _make_dataset(**properties) -> Dataset:
    """Build a minimal sc:Dataset carrying the supplied properties."""
    return Dataset(
        nodes=[
            Node(id=str(uuid4()), labels=["sc:Dataset"],
                 properties={"name": "ds", **properties}),
        ],
        edges=[],
    )


def test_summary_properties_accepted():
    """The profiler's values parse: a byte count and a list of MIME types."""
    ds = _make_dataset(size=48213337,
                       encodingFormat=["text/csv", "application/pdf"])
    assert ds is not None


def test_summary_properties_are_optional():
    """Datasets stored before the backfill carry neither property."""
    assert _make_dataset() is not None


@pytest.mark.parametrize("size", ["48213337", "154411 B", -1])
def test_size_must_be_a_positive_number(size):
    """A string (even a numeric one) or a negative size must be rejected."""
    with pytest.raises(ValidationError):
        _make_dataset(size=size)


def test_encoding_formats_rejects_duplicates():
    """The formats are a set: the profiler deduplicates before sending them."""
    with pytest.raises(ValidationError):
        _make_dataset(encodingFormat=["text/csv", "text/csv"])
