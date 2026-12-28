import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from gluestick.singer import parse_objs


class TestParseObjs:
    def test_non_string_passthrough(self):
        assert parse_objs(42) == 42
        assert parse_objs(None) is None
        assert parse_objs([1, 2]) == [1, 2]
        assert parse_objs({"name": "Azmat"}) == {"name": "Azmat"}
        for value in (1j, [1j], {"a": 1j}):
            assert parse_objs(value) is value

    def test_parses_stringified_dict_via_literal_eval(self):
        result = parse_objs("{'customer_name': 'Azmat', 'age': 30}")
        assert result == {"customer_name": "Azmat", "age": 30}

    def test_parses_stringified_list_via_literal_eval(self):
        result = parse_objs("[1, 2, 3]")
        assert result == [1, 2, 3]

    def test_parses_json_dict(self):
        result = parse_objs('{"customer_name": "Azmat", "age": 30}')
        assert result == {"customer_name": "Azmat", "age": 30}

    def test_parses_json_array(self):
        result = parse_objs('[{"product_id": 1}, {"product_id": 2}]')
        assert result == [{"product_id": 1}, {"product_id": 2}]

    def test_json_fallback_when_literal_eval_fails(self):
        result = parse_objs('{"is_active": true, "score": null}')
        assert result == {"is_active": True, "score": None}

    @pytest.mark.parametrize("value", [
        "314159J",
        "  -2.5j  ",
        "1+2j",
    ])
    def test_complex_results_preserve_original_string(self, value) -> None:
        assert parse_objs(value) == value
        assert json.loads(json.dumps(parse_objs(value))) == value

    @pytest.mark.parametrize(("value", "expected"), [
        ("123", 123),
        ("1.5", 1.5),
        ("True", True),
        ("None", None),
        ("null", None),
        ('"hello"', "hello"),
        ("[1j]", [1j]),
        ("[314159J]", [314159j]),
        ("{'items': [1, {'value': -2j}]}", {"items": [1, {"value": -2j}]}),
        ("(1, 2j)", (1, 2j)),
        ("{1j, 2}", {1j, 2}),
        ("{1j: 'value'}", {1j: "value"}),
        ("[1], [2]", ([1], [2])),
        ("{1: (2, 3)}", {1: (2, 3)}),
        ("  {1, 2}  ", {1, 2}),
        ("set()", set()),
        ("b'hello'", b"hello"),
        ("...", Ellipsis),
        ("{'items': [1, {'value': {2, 3}}]}", {"items": [1, {"value": {2, 3}}]}),
        ("[b'hello']", [b"hello"]),
        ("{(1, 2): 'value'}", {(1, 2): "value"}),
        ("{'a': 1j, 'a': 2}", {"a": 2}),
        (" \t[1, 2] ", [1, 2]),
        ('["314159J", "1+2j"]', ["314159J", "1+2j"]),
    ])
    def test_other_literal_conversions_are_preserved(self, value, expected) -> None:
        result = parse_objs(value)
        assert type(result) is type(expected)
        assert result == expected

    @pytest.mark.parametrize("value", [
        "plain text",
        "[broken]",
        "[1j, unknown]",
        "1j * 2",
    ])
    def test_invalid_input_still_raises_json_decode_error(self, value) -> None:
        with pytest.raises(json.JSONDecodeError):
            parse_objs(value)
