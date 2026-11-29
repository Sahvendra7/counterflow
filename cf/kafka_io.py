"""Thin kafka-python wrappers with reconnect: the shared sandbox cluster has no availability guarantee."""
import json
import logging
import math
import time

from kafka import KafkaConsumer, KafkaProducer

from . import config

log = logging.getLogger("cf.kafka")


def _reject_constant(c):
    raise ValueError(f"non-finite JSON constant {c}")


def _finite_float(s):
    f = float(s)
    if not math.isfinite(f):   # "1e999" parses to inf without ever hitting parse_constant
        raise ValueError(f"non-finite number {s[:20]}")
    return f


def _decode(b):
    """Strict JSON: NaN / Infinity / overflowing numbers are malformed input, not values. They would otherwise
    reach latency maths and make every later SSE snapshot invalid JSON."""
    try:
        return json.loads(b, parse_constant=_reject_constant, parse_float=_finite_float)
    except (ValueError, UnicodeDecodeError, TypeError):
        raw = b if isinstance(b, (bytes, bytearray)) else str(b).encode("utf-8", "replace")
        return {"__invalid__": raw[:200].decode("utf-8", "replace")}


def _encode(v):
    return json.dumps(v, separators=(",", ":"), allow_nan=False).encode()


def make_consumer(topics, group, offset="latest"):
    return KafkaConsumer(*topics, group_id=group, auto_offset_reset=offset, enable_auto_commit=True,
                         value_deserializer=_decode, metadata_max_age_ms=15000, **config.kafka_kwargs())


def make_producer(**overrides):
    opts = dict(linger_ms=5, acks=1, retries=5, **config.kafka_kwargs())
    opts.update(overrides)
    return KafkaProducer(value_serializer=_encode,
                         key_serializer=lambda k: k.encode() if k else None, **opts)


def send_all(producer, outs):
    for topic_key, key, value in outs:
        try:
            producer.send(config.TOPICS[topic_key], key=key, value=value)
        except (TypeError, ValueError):   # unserializable output (a bug upstream): log it, never crash-loop on it
            log.error("dropped unserializable %s record key=%r: %.300r", topic_key, key, value)


def run_forever(topics, group, on_message, on_tick=None, tick_s=1.0):
    """Consume topics forever. on_message(topic_key, value) and on_tick() return [(topic_key, key, value)]."""
    backoff = 1
    while True:
        consumer = producer = None
        try:
            consumer = make_consumer(topics, group)
            producer = make_producer()
            log.info("connected: consuming %s as %s", topics, group)
            backoff, next_tick = 1, time.monotonic() + tick_s
            while True:
                batch = consumer.poll(timeout_ms=200, max_records=500)
                for records in batch.values():
                    for r in records:
                        send_all(producer, on_message(config.TOPIC_KEYS.get(r.topic, r.topic), r.value))
                if on_tick and time.monotonic() >= next_tick:
                    next_tick = time.monotonic() + tick_s
                    send_all(producer, on_tick())
        except KeyboardInterrupt:
            raise
        except Exception:  # broker drop, auth blip, etc. -> reconnect, never exit
            log.exception("kafka loop failed; reconnecting in %ss", backoff)
        finally:
            for c in (consumer, producer):   # close before backing off, so a dead connection is not held
                try:
                    c and c.close()
                except Exception:
                    log.warning("close failed", exc_info=True)
        time.sleep(backoff)
        backoff = min(backoff * 2, 15)
