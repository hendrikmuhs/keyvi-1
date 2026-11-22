# Usage: py.test tests
from __future__ import annotations

import gc
import json
import re

import pytest
from keyvi.index import Index

import keyvi

# the Cython bindings do not support JSON2 index segments
pytestmark = pytest.mark.skipif(
    hasattr(keyvi.compiler, "_json_dictionary_compilers"),
    reason="segment_value_store json2 is supported by the pybind bindings",
)


@pytest.mark.parametrize("key", ["segment_value_store", b"segment_value_store"])
@pytest.mark.parametrize("value", ["json2", b"json2"])
def test_json2_segments_are_rejected(tmp_path, key, value):
    with pytest.raises(ValueError, match="segment_value_store"):
        Index(str(tmp_path / "index"), {key: value})


def test_invalid_segment_value_store(tmp_path):
    # invalid values are rejected by the index, not as a pybind only feature
    with pytest.raises(ValueError, match="invalid segment_value_store") as e:
        Index(str(tmp_path / "index"), {"segment_value_store": "jsn"})
    assert "pybind" not in str(e.value)


def test_json_segments(tmp_path):
    index = Index(str(tmp_path / "index"), {"segment_value_store": "json"})
    index.set("a", '{"b": 1}')
    index.flush()
    assert index["a"].value == {"b": 1}
    del index


def make_json2_segment(segment_file):
    """Turn a JSON segment into one that reports JSON2 (the values are not readable, only the type matters)."""
    with open(segment_file, "rb") as f:
        data = f.read()
    data, n_version = re.subn(rb'"version":"\d"', b'"version":"4"', data, count=1)
    data, n_type = re.subn(
        rb'"value_store_type":"5"', b'"value_store_type":"8"', data, count=1
    )
    assert n_version == 1
    assert n_type == 1
    with open(segment_file, "wb") as f:
        f.write(data)


def test_index_with_json2_segments_is_rejected(tmp_path):
    index_dir = tmp_path / "index"
    index = Index(str(index_dir))
    index.set("a", '{"b": 1}')
    index.flush()
    del index
    gc.collect()

    with open(index_dir / "index.toc") as toc:
        segments = json.load(toc)["files"]
    assert segments
    make_json2_segment(index_dir / segments[0])

    with pytest.raises(ValueError, match="uses JSON2"):
        Index(str(index_dir))
