import pytest

from featureforge.spec.entity_key import decode_entity_value, encode_entity_value

KEYS = ["user_id", "content_id"]


def test_one_key_keeps_the_raw_value():
    assert encode_entity_value(["user_id"], {"user_id": "a:b%c"}) == "a:b%c"
    assert decode_entity_value(["user_id"], "a:b%c") == {"user_id": "a:b%c"}


def test_several_keys_follow_the_order_of_the_spec():
    values = {"content_id": "c:9", "user_id": "u1"}
    assert encode_entity_value(KEYS, values) == "u1:c%3A9"
    assert encode_entity_value(KEYS[::-1], values) == "c%3A9:u1"


def test_round_trip_keeps_colons_percent_signs_and_unicode():
    values = {"user_id": "u:1", "content_id": "c%2Fé"}
    assert decode_entity_value(KEYS, encode_entity_value(KEYS, values)) == values


def test_different_tuples_never_share_an_encoding():
    first = encode_entity_value(KEYS, {"user_id": "a:b", "content_id": "c"})
    second = encode_entity_value(KEYS, {"user_id": "a", "content_id": "b:c"})
    assert first != second


@pytest.mark.parametrize("bad", [None, "", "a b", "a\tb"])
def test_a_part_must_be_a_non_empty_string_without_whitespace(bad):
    with pytest.raises(ValueError, match="without whitespace"):
        encode_entity_value(KEYS, {"user_id": "u1", "content_id": bad})


def test_a_missing_key_is_rejected():
    with pytest.raises(ValueError, match="content_id"):
        encode_entity_value(KEYS, {"user_id": "u1"})


def test_decode_rejects_a_wrong_number_of_parts():
    with pytest.raises(ValueError, match="2 keys"):
        decode_entity_value(KEYS, "u1")
