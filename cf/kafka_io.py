"""Thin kafka-python wrappers with reconnect: the shared sandbox cluster has no availability guarantee."""
import json
import logging
import time

from kafka import KafkaConsumer, KafkaProducer

from . import config

log = logging.getLogger("cf.kafka")


def _decode(b):
    try:
        return json.loads(b)
    except (ValueError, UnicodeDecodeError):
        return {"__invalid__": b[:200].decode("utf-8", "replace")}


def make_consumer(topics, group, offset="latest"):
    return KafkaConsumer(*topics, group_id=group, auto_offset_reset=offset, enable_auto_commit=True,
                         value_deserializer=_decode, metadata_max_age_ms=15000, **config.kafka_kwargs())


def make_producer(**overrides):
    opts = dict(linger_ms=5, acks=1, retries=5, **config.kafka_kwargs())
    opts.update(overrides)
    return KafkaProducer(value_serializer=lambda v: json.dumps(v, separators=(",", ":")).encode(),
                         key_serializer=lambda k: k.encode() if k else None, **opts)


def send_all(producer, outs):
    for topic_key, key, value in outs:
        producer.send(config.TOPICS[topic_key], key=key, value=value)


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
            time.sleep(backoff)
            backoff = min(backoff * 2, 15)
        finally:
            for c in (consumer, producer):
                try:
                    c and c.close()
                except Exception:
                    pass
