"""Factories for the JSON dictionary compilers.

A JSON dictionary can be written in different formats, selected with the ``value_store`` parameter. Every format
has its own (hidden) compiler class, the factories select it on construction: calls go directly to the compiler of
the format, there is no dispatch per call.

The compilers can not be subclassed, wrap them instead.
"""

from __future__ import annotations

import abc

from keyvi._core import compiler as _compiler


def _select(compilers: dict, params: dict | None) -> type:
    name = (params or {}).get("value_store", _compiler._default_json_format)
    try:
        return compilers[name]
    except KeyError:
        msg = f"unknown value_store: {name}"
        raise ValueError(msg) from None


def _forbid_subclassing(cls: type) -> None:
    base = next(
        b
        for b in cls.__mro__[1:]
        if b in (JsonDictionaryCompiler, SecondaryKeyJsonDictionaryCompiler)
    )
    msg = f"{base.__name__} can not be subclassed, wrap it instead"
    raise TypeError(msg)


# abc.ABC without abstract methods: the formats are registered as virtual subclasses (isinstance)
class JsonDictionaryCompiler(abc.ABC):  # noqa: B024
    def __init_subclass__(cls, **kwargs):
        _forbid_subclassing(cls)

    def __new__(cls, params: dict | None = None):
        params = {} if params is None else params
        # an instance of the compiler of the format, python skips __init__ as it is not an instance of cls
        return _select(_compiler._json_dictionary_compilers, params)(params)


class SecondaryKeyJsonDictionaryCompiler(abc.ABC):  # noqa: B024
    def __init_subclass__(cls, **kwargs):
        _forbid_subclassing(cls)

    def __new__(cls, secondary_key_names: list[str], params: dict | None = None):
        params = {} if params is None else params
        return _select(_compiler._secondary_key_json_dictionary_compilers, params)(
            secondary_key_names, params
        )


for _factory, _compilers in (
    (JsonDictionaryCompiler, _compiler._json_dictionary_compilers),
    (
        SecondaryKeyJsonDictionaryCompiler,
        _compiler._secondary_key_json_dictionary_compilers,
    ),
):
    _factory.__module__ = _compiler.__name__
    _factory.__doc__ = _compilers[_compiler._default_json_format].__doc__
    # isinstance(compiler, JsonDictionaryCompiler) is True for every format
    for _impl in _compilers.values():
        _factory.register(_impl)

    setattr(_compiler, _factory.__name__, _factory)
