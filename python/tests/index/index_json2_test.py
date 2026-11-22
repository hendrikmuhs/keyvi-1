# Usage: py.test tests
from __future__ import annotations

import gc
import glob
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import pytest
from keyvi.compiler import JsonDictionaryCompiler
from keyvi.dictionary import Dictionary
from keyvi.index import Index

import keyvi

# segment_value_store is only supported by the pybind bindings
pytestmark = pytest.mark.skipif(
    not hasattr(keyvi.compiler, "_json_dictionary_compilers"),
    reason="segment_value_store is only supported by the pybind bindings",
)

JSON = 5
JSON2 = 8


def value_store_type(filename):
    return Dictionary(filename).statistics()["General"]["value_store_type"]


def segment_types(index_dir):
    types = []
    for filename in glob.glob(os.path.join(index_dir, "*.kv")):
        try:
            types.append(value_store_type(filename))
        except (OSError, ValueError, RuntimeError):
            # removed after a merge
            continue
    return types


def wait_for(condition, timeout=30):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if condition():
            return True
        time.sleep(0.2)
    return condition()


def add_segments(index, prefix, number_of_segments, expected):
    for segment in range(number_of_segments):
        key_values = []
        for i in range(10):
            key = f"{prefix}-{segment:03d}-{i:02d}"
            expected[key] = {"segment": segment, "i": i, "text": key * 3}
            key_values.append((key, json.dumps(expected[key])))
        index.bulk_set(key_values)
        index.flush()


def check_values(index, expected):
    for key, value in expected.items():
        assert key in index, f"missing key: {key}"
        assert index[key].value == value


# all merges external, with the default merger (keyvimerger.py)
EXTERNAL_MERGE = {
    "segment_external_merge_key_threshold": "0",
    "refresh_interval": "100",
}


def test_json2_external_merge():
    with tempfile.TemporaryDirectory() as test_dir:
        index_dir = os.path.join(test_dir, "index")
        index = Index(index_dir, {**EXTERNAL_MERGE, "segment_value_store": "json2"})
        expected = {}
        add_segments(index, "a", 20, expected)

        # segments get merged and are JSON2
        assert wait_for(lambda: len(segment_types(index_dir)) <= 2), segment_types(
            index_dir
        )
        assert set(segment_types(index_dir)) == {JSON2}
        check_values(index, expected)
        del index
        gc.collect()


def test_json2_external_merge_migration():
    with tempfile.TemporaryDirectory() as test_dir:
        index_dir = os.path.join(test_dir, "index")
        expected = {}

        # an existing index with JSON segments
        index = Index(index_dir, EXTERNAL_MERGE)
        add_segments(index, "old", 10, expected)
        assert wait_for(lambda: len(segment_types(index_dir)) <= 2)
        assert set(segment_types(index_dir)) == {JSON}
        del index
        gc.collect()

        # opt-in: new segments are JSON2, merges migrate the JSON segments
        index = Index(index_dir, {**EXTERNAL_MERGE, "segment_value_store": "json2"})
        add_segments(index, "new", 20, expected)
        assert wait_for(
            lambda: (
                set(segment_types(index_dir)) == {JSON2}
                and len(segment_types(index_dir)) <= 2
            )
        ), segment_types(index_dir)
        check_values(index, expected)
        del index
        gc.collect()


def test_merger_script_json2_option():
    merger_script = Path(keyvi.__file__).parent / "keyvimerger.py"

    with tempfile.TemporaryDirectory() as test_dir:
        segment = os.path.join(test_dir, "segment.kv")
        c = JsonDictionaryCompiler({"memory_limit_mb": "10"})
        c.add("a", '{"x": 1}')
        c.compile()
        c.write_to_file(segment)

        json_out = os.path.join(test_dir, "json.kv")
        json2_out = os.path.join(test_dir, "json2.kv")
        subprocess.check_call(
            [sys.executable, str(merger_script), "-i", segment, "-o", json_out]
        )
        subprocess.check_call(
            [
                sys.executable,
                str(merger_script),
                "--index-json2-segments",
                "-i",
                segment,
                "-o",
                json2_out,
            ]
        )
        assert value_store_type(json_out) == JSON
        assert value_store_type(json2_out) == JSON2
        assert Dictionary(json2_out)["a"].value == {"x": 1}

    # index internal, not shown in the help
    help_text = subprocess.check_output(
        [sys.executable, str(merger_script), "-h"], text=True
    )
    assert "index-json2-segments" not in help_text
