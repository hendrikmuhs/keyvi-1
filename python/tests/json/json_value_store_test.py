# Usage: py.test tests
from __future__ import annotations

import json
import os
import tempfile

import pytest
from keyvi.compiler import (
    JsonDictionaryCompiler,
    JsonDictionaryMerger,
    SecondaryKeyJsonDictionaryCompiler,
)
from keyvi.dictionary import Dictionary, SecondaryKeyDictionary

import keyvi

# the format of JSON dictionaries (value_store) is only available in the pybind bindings
pytestmark = pytest.mark.skipif(
    not hasattr(keyvi.compiler, "_json_dictionary_compilers"),
    reason="value_store is only supported by the pybind bindings",
)

JSON = 5
JSON2 = 8

VALUES = {
    "a": {"x": 1},
    "b": [1, 2, 3],
    "c": "some string",
    "d": {"text": "y" * 200, "f": 1.5},
}


def compile_to(tmp_dir, name, params, data=VALUES):
    c = JsonDictionaryCompiler(params)
    for key, value in data.items():
        c.add(key, json.dumps(value))
    c.compile()
    filename = os.path.join(tmp_dir, name)
    c.write_to_file(filename)
    return filename


def value_store_type(filename):
    return Dictionary(filename).statistics()["General"]["value_store_type"]


@pytest.fixture
def tmp_dir():
    with tempfile.TemporaryDirectory() as d:
        yield d


def test_default_is_json(tmp_dir):
    c = JsonDictionaryCompiler({"memory_limit_mb": "10"})
    assert c.value_store == "json"
    assert value_store_type(compile_to(tmp_dir, "default.kv", {})) == JSON


@pytest.mark.parametrize("compression", ["", "zlib", "snappy", "zstd"])
def test_json2(tmp_dir, compression):
    params = {
        "memory_limit_mb": "10",
        "value_store": "json2",
        "compression": compression,
    }
    assert JsonDictionaryCompiler(params).value_store == "json2"

    filename = compile_to(tmp_dir, "json2.kv", params)
    assert value_store_type(filename) == JSON2
    d = Dictionary(filename)
    for key, value in VALUES.items():
        assert d[key].value == value


def test_json2_is_smaller(tmp_dir):
    json_file = compile_to(
        tmp_dir, "json.kv", {"compression": "zstd", "compression_threshold": "0"}
    )
    json2_file = compile_to(
        tmp_dir, "json2.kv", {"compression": "zstd", "value_store": "json2"}
    )
    json_size = Dictionary(json_file).statistics()["Value Store"]["size"]
    json2_size = Dictionary(json2_file).statistics()["Value Store"]["size"]
    # code byte + zstd magic number per value
    assert json2_size == json_size - 5 * len(VALUES)


def test_factory_types():
    for params in ({}, {"value_store": "json"}, {"value_store": "json2"}):
        c = JsonDictionaryCompiler(params)
        assert isinstance(c, JsonDictionaryCompiler)
        sk = SecondaryKeyJsonDictionaryCompiler(["user_id"], params)
        assert isinstance(sk, SecondaryKeyJsonDictionaryCompiler)
        assert sk.value_store == c.value_store

    assert (
        type(JsonDictionaryCompiler({"value_store": "json2"})).__name__
        == "_JsonDictionaryCompiler_json2"
    )
    assert JsonDictionaryCompiler.__module__ == "keyvi._core.compiler"
    assert "value_store" in JsonDictionaryCompiler.__doc__


def test_invalid_params():
    with pytest.raises(ValueError, match="unknown value_store: jsno2"):
        JsonDictionaryCompiler({"value_store": "jsno2"})
    with pytest.raises(ValueError):
        SecondaryKeyJsonDictionaryCompiler(["user_id"], {"value_store": "jsno2"})
    # the hidden classes check the format, too
    with pytest.raises(ValueError, match="does not match"):
        keyvi.compiler._json_dictionary_compilers["json"]({"value_store": "json2"})


def test_context_manager(tmp_dir):
    filename = os.path.join(tmp_dir, "ctx.kv")
    with JsonDictionaryCompiler({"value_store": "json2"}) as c:
        c["a"] = '{"x": 1}'
    c.write_to_file(filename)
    assert Dictionary(filename)["a"].value == {"x": 1}


def test_secondary_key_json2(tmp_dir):
    c = SecondaryKeyJsonDictionaryCompiler(
        ["user_id"], {"memory_limit_mb": "10", "value_store": "json2"}
    )
    c.add("my_key", {"user_id": "1"}, '{"a" : 2}')
    c.add("my_key", {"user_id": "2"}, '{"a" : 3}')
    c.compile()
    filename = os.path.join(tmp_dir, "sk.kv")
    c.write_to_file(filename)

    d = SecondaryKeyDictionary(filename)
    assert d.get("my_key", {"user_id": "1"}).value == {"a": 2}
    assert d.get("my_key", {"user_id": "2"}).value == {"a": 3}
    assert d.get("my_key", {"user_id": "3"}) is None


@pytest.mark.parametrize("value_store", ["json", "json2"])
def test_merger_format_from_inputs(tmp_dir, value_store):
    file_1 = compile_to(tmp_dir, "1.kv", {"value_store": value_store}, {"a": 1, "b": 2})
    file_2 = compile_to(tmp_dir, "2.kv", {"value_store": value_store}, {"b": 3, "c": 4})

    merger = JsonDictionaryMerger({"memory_limit_mb": "10"})
    assert merger.value_store is None
    merger.set_manifest("my manifest")
    merger.add(file_1)
    assert merger.value_store == value_store
    merger.add(file_2)
    merged_file = os.path.join(tmp_dir, "merged.kv")
    merger.merge(merged_file)

    assert value_store_type(merged_file) == {"json": JSON, "json2": JSON2}[value_store]
    d = Dictionary(merged_file)
    assert d.manifest() == "my manifest"
    assert [d[k].value for k in "abc"] == [1, 3, 4]


def test_merger_mixed_formats(tmp_dir):
    json_file = compile_to(tmp_dir, "json.kv", {}, {"a": 1})
    json2_file = compile_to(tmp_dir, "json2.kv", {"value_store": "json2"}, {"b": 2})

    merger = JsonDictionaryMerger()
    merger.add(json_file)
    # migration is only supported for index segments
    with pytest.raises(ValueError, match="same type"):
        merger.add(json2_file)


def test_merger_failed_first_add_does_not_set_format(tmp_dir):
    json2_file = compile_to(
        tmp_dir, "json2.kv", {"value_store": "json2", "compression": "zstd"}
    )
    json_file = compile_to(tmp_dir, "json.kv", {}, {"a": 1})

    # a JSON2 file with a valid header, but an unknown compression: loading it fails
    with open(json2_file, "rb") as f:
        data = f.read()
    assert data.count(b'"zstd"') == 1
    broken_file = os.path.join(tmp_dir, "broken.kv")
    with open(broken_file, "wb") as f:
        f.write(data.replace(b'"zstd"', b'"zstx"'))

    merger = JsonDictionaryMerger()
    with pytest.raises(ValueError, match="zstx"):
        merger.add(broken_file)
    assert merger.value_store is None

    # the format is determined by the first input that was added successfully
    merger.add(json_file)
    assert merger.value_store == "json"
    merged_file = os.path.join(tmp_dir, "merged.kv")
    merger.merge(merged_file)
    assert value_store_type(merged_file) == JSON
    assert Dictionary(merged_file)["a"].value == 1


def test_json2_ignores_compression_threshold(tmp_dir):
    # compression_threshold does not apply to json2, every value is compressed
    params = {"value_store": "json2", "compression": "zstd"}
    without_threshold = compile_to(tmp_dir, "1.kv", params)
    with_threshold = compile_to(
        tmp_dir, "2.kv", {**params, "compression_threshold": "1000000"}
    )
    assert (
        Dictionary(without_threshold).statistics()["Value Store"]
        == Dictionary(with_threshold).statistics()["Value Store"]
    )
    d = Dictionary(with_threshold)
    for key, value in VALUES.items():
        assert d[key].value == value


def test_merger_ignores_value_store(tmp_dir):
    # value_store does not apply to the merger, the format is determined by the inputs
    json_file = compile_to(tmp_dir, "json.kv", {}, {"a": 1})
    merger = JsonDictionaryMerger({"value_store": "json2"})
    merger.add(json_file)
    merged_file = os.path.join(tmp_dir, "merged.kv")
    merger.merge(merged_file)
    assert merger.value_store == "json"
    assert value_store_type(merged_file) == JSON


def test_merger_invalid():
    merger = JsonDictionaryMerger()
    with pytest.raises(RuntimeError, match="not merged yet"):
        merger.write_to_file(os.path.join(tempfile.gettempdir(), "never_written.kv"))


def test_merger_no_inputs(tmp_dir):
    merger = JsonDictionaryMerger()
    merged_file = os.path.join(tmp_dir, "empty.kv")
    merger.merge(merged_file)
    assert merger.value_store == "json"
    assert len(Dictionary(merged_file)) == 0


def test_no_subclassing():
    # subclassing is not supported, it fails on class definition
    with pytest.raises(TypeError, match="JsonDictionaryCompiler can not be subclassed"):

        class MyCompiler(JsonDictionaryCompiler):
            pass

    with pytest.raises(
        TypeError, match="SecondaryKeyJsonDictionaryCompiler can not be subclassed"
    ):

        class MySecondaryKeyCompiler(SecondaryKeyJsonDictionaryCompiler):
            pass

    # also not the classes of the formats
    for compilers in (
        keyvi.compiler._json_dictionary_compilers,
        keyvi.compiler._secondary_key_json_dictionary_compilers,
    ):
        for impl in compilers.values():
            with pytest.raises(TypeError):
                type("MyCompiler", (impl,), {})

    assert "can not be subclassed" in JsonDictionaryCompiler.__doc__
