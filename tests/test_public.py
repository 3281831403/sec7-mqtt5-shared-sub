"""Public smoke tests for MQTT 5 shared subscription planning."""

from __future__ import annotations

import pytest

from mqtt5sub import (
    match_filter,
    parse_subscribe_options,
    parse_topic_filter,
    plan_delivery,
)


def subscription(client_id, filter, options=0, identifiers=()):
    return {
        "client_id": client_id,
        "filter": filter,
        "options": options,
        "subscription_ids": list(identifiers),
    }


def message(topic="sensors/room1/temp", qos=1, publisher="publisher"):
    return {"topic": topic, "qos": qos, "publisher_client_id": publisher}


def test_shared_filter_separates_group_and_levels():
    parsed = parse_topic_filter("$share/g1/sensors/+/temp")

    assert parsed["shared"] is True
    assert parsed["group"] == "g1"
    assert parsed["levels"] == ["sensors", "+", "temp"]
    with pytest.raises(ValueError):
        parse_topic_filter("$share//sensors")


def test_multi_level_wildcard_matches_the_parent_level():
    assert match_filter("sport/#", "sport") is True
    assert match_filter("sport/#", "sport/tennis") is True
    assert match_filter("#", "$SYS/broker") is False


def test_option_byte_rejects_reserved_encodings():
    decoded = parse_subscribe_options(0b00010110)
    assert decoded == {
        "qos": 2,
        "no_local": True,
        "retain_as_published": False,
        "retain_handling": 1,
    }
    with pytest.raises(ValueError):
        parse_subscribe_options(0b11000001)
    with pytest.raises(ValueError):
        parse_subscribe_options(0b00110000)


def test_no_local_suppresses_self_publication():
    subs = [subscription("edge-a", "sensors/+/temp", options=0b00000100)]
    assert plan_delivery(subs, message(publisher="edge-a"), {}) == []
    assert plan_delivery(subs, message(publisher="edge-b"), {})[0]["client_id"] == "edge-a"


def test_shared_group_picks_one_member_and_rotates():
    subs = [
        subscription("worker-a", "$share/pool/jobs/#", options=0b00000001),
        subscription("worker-b", "$share/pool/jobs/#", options=0b00000001),
    ]
    state = {}
    first = plan_delivery(subs, message(topic="jobs/1", qos=1), state)
    second = plan_delivery(subs, message(topic="jobs/2", qos=1), state)

    assert [item["client_id"] for item in first] == ["worker-a"]
    assert [item["client_id"] for item in second] == ["worker-b"]