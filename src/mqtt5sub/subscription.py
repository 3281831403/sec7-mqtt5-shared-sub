"""MQTT 5 subscription planning: filters, options, shared groups, delivery.

A SUBSCRIBE payload is parsed filter by filter, each subscription options byte is
decoded, the filter is matched against the published topic, no-local suppresses
self publication, shared groups pick exactly one member per group and finally the
overlapping subscriptions of one client collapse into a single delivery carrying
the strongest grant and the union of subscription identifiers.
"""

from __future__ import annotations

from collections.abc import Mapping

MAX_SUBSCRIPTION_ID = 268435455
RESERVED_MASK = 0b11000000


def parse_topic_filter(value):
    """Split a topic filter into shared group metadata and match levels."""
    if not isinstance(value, str) or not value:
        raise ValueError("topic filter must be a non-empty string")
    if value.startswith("$share/"):
        rest = value[len("$share/") :]
        group, separator, tail = rest.partition("/")
        if not separator or not tail:
            raise ValueError("shared filter needs a group and a filter")
        if any(char in group for char in "+#/"):
            raise ValueError("shared group must be a plain name")
        shared, group_name, body = True, group, tail
    else:
        shared, group_name, body = False, None, value
    levels = body.split("/")
    for index, level in enumerate(levels):
        if "#" in level and (level != "#" or index != len(levels) - 1):
            raise ValueError("multi-level wildcard must stand alone and last")
        if "+" in level and level != "+":
            raise ValueError("single-level wildcard must stand alone")
    return {
        "shared": shared,
        "group": group_name,
        "levels": levels,
        "filter": body,
    }


def match_filter(topic_filter, topic):
    """Decide whether a topic name matches a parsed or textual filter."""
    parsed = topic_filter if isinstance(topic_filter, Mapping) else parse_topic_filter(topic_filter)
    if not isinstance(topic, str) or not topic:
        raise ValueError("topic must be a non-empty string")
    if "+" in topic or "#" in topic:
        raise ValueError("topic must not contain wildcards")
    levels = topic.split("/")
    if any(level == "" for level in levels):
        raise ValueError("topic must not contain empty levels")
    pattern = parsed["levels"]
    for index, part in enumerate(pattern):
        if index >= len(levels):
            return False
        if part == "#":
            return True
        if part != "+" and part != levels[index]:
            return False
    return len(pattern) == len(levels)


def parse_subscribe_options(value):
    """Decode the MQTT 5 subscription options byte."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("options must be an integer")
    if not 0 <= value <= 255:
        raise ValueError("options must fit in one byte")
    qos = value & 0b00000011
    retain_handling = (value >> 4) & 0b00000011
    return {
        "qos": qos,
        "no_local": bool(value & 0b00000100),
        "retain_as_published": bool(value & 0b00001000),
        "retain_handling": retain_handling,
    }


def parse_subscription_identifiers(values):
    """Validate and de-duplicate subscription identifiers, keeping order."""
    if not isinstance(values, (list, tuple)):
        raise ValueError("subscription identifiers must be a sequence")
    out = []
    for value in values:
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError("subscription identifier must be an integer")
        if not 0 <= value <= MAX_SUBSCRIPTION_ID:
            raise ValueError("subscription identifier is out of range")
        if value not in out:
            out.append(value)
    return out


def delivery_qos(granted, message_qos):
    """The delivered quality of service is the weaker of grant and message."""
    for name, value in (("granted", granted), ("message_qos", message_qos)):
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(f"{name} must be an integer")
        if not 0 <= value <= 2:
            raise ValueError(f"{name} must be 0, 1 or 2")
    return min(granted, message_qos)


def matching_filters(subscriptions, topic):
    """List the distinct filters that match a topic, in subscription order."""
    if not isinstance(subscriptions, (list, tuple)):
        raise ValueError("subscriptions must be a sequence")
    out = []
    for entry in subscriptions:
        if not isinstance(entry, Mapping):
            raise ValueError("each subscription must be a mapping")
        parsed = parse_topic_filter(entry.get("filter"))
        if match_filter(parsed, topic) and parsed["filter"] not in out:
            out.append(parsed["filter"])
    return out


def _merge(direct, client_id, qos, identifiers):
    entry = direct.get(client_id)
    if entry is None:
        direct[client_id] = {"qos": qos, "identifiers": set(identifiers)}
        return
    entry["qos"] = min(entry["qos"], qos)
    entry["identifiers"].update(identifiers)


def plan_delivery(subscriptions, message, state):
    """Decide which clients receive one publication and with which grant."""
    if not isinstance(subscriptions, (list, tuple)) or not subscriptions:
        raise ValueError("subscriptions must be a non-empty sequence")
    if not isinstance(message, Mapping) or not isinstance(state, Mapping):
        raise ValueError("message and state must be mappings")
    topic = message.get("topic")
    if not isinstance(topic, str) or not topic:
        raise ValueError("message needs a topic")
    message_qos = message.get("qos", 0)
    if isinstance(message_qos, bool) or not isinstance(message_qos, int):
        raise ValueError("message qos must be an integer")
    if not 0 <= message_qos <= 2:
        raise ValueError("message qos must be 0, 1 or 2")
    publisher = message.get("publisher_client_id")
    round_robin = state.setdefault("round_robin", {})

    direct = {}
    shared = {}
    for entry in subscriptions:
        if not isinstance(entry, Mapping):
            raise ValueError("each subscription must be a mapping")
        client_id = entry.get("client_id")
        if not isinstance(client_id, str) or not client_id:
            raise ValueError("each subscription needs a client_id")
        parsed = parse_topic_filter(entry.get("filter"))
        options = parse_subscribe_options(entry.get("options", 0))
        if not match_filter(parsed, topic):
            continue
        identifiers = parse_subscription_identifiers(entry.get("subscription_ids", []))
        if parsed["shared"]:
            key = (parsed["group"], parsed["filter"])
            shared.setdefault(key, []).append((client_id, options["qos"], identifiers))
        else:
            _merge(direct, client_id, options["qos"], identifiers)

    for key in sorted(shared):
        members = sorted(shared[key], key=lambda item: item[0])
        index = round_robin.get(str(key), 0) % len(members)
        round_robin[str(key)] = index + 1
        for client_id, qos, identifiers in members:
            _merge(direct, client_id, qos, identifiers)

    deliveries = []
    for client_id in sorted(direct):
        entry = direct[client_id]
        deliveries.append(
            {
                "client_id": client_id,
                "qos": delivery_qos(entry["qos"], message_qos),
                "subscription_ids": sorted(entry["identifiers"]),
            }
        )
    return deliveries