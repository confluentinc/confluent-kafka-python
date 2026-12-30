#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""Argument handling of Producer.produce().

produce() has its own parser for the common argument types and passes all other
calls to PyArg_ParseTupleAndKeywords(): these tests cover both, and pin down
that they accept and reject the same calls.
"""

import ctypes
import sys

import pytest

from confluent_kafka import OFFSET_BEGINNING, Consumer, Producer, TopicPartition

TOPIC = 'test-topic'
TIMESTAMP = 1700000000000


class StrSubclass(str):
    pass


class BytesSubclass(bytes):
    pass


class IntSubclass(int):
    pass


class Index:
    def __index__(self):
        return 2


def on_delivery(err, msg):
    pass


@pytest.fixture(scope='module')
def cluster():
    """A producer with a mock cluster, and a consumer that reads from it."""
    producer = Producer({'test.mock.num.brokers': 1, 'linger.ms': 0})
    metadata = producer.list_topics(TOPIC, timeout=30)
    brokers = ','.join('{}:{}'.format(b.host, b.port) for b in metadata.brokers.values())
    consumer = Consumer({'bootstrap.servers': brokers, 'group.id': 'g', 'fetch.wait.max.ms': 10})
    consumer.assign([TopicPartition(TOPIC, p, OFFSET_BEGINNING) for p in metadata.topics[TOPIC].partitions])
    yield producer, consumer
    consumer.close()
    producer.close()


@pytest.fixture
def producer():
    producer = Producer({'bootstrap.servers': 'localhost:1', 'message.timeout.ms': 10})
    yield producer
    producer.purge()
    producer.close()


@pytest.mark.parametrize(
    "args,kwargs,expected",
    [
        # value, key, partition, timestamp, headers: None is not checked
        ((TOPIC,), {}, (None, None, None, None, None)),
        ((TOPIC, b'v'), {}, (b'v', None, None, None, None)),
        ((TOPIC, b'v', b'k'), {}, (b'v', b'k', None, None, None)),
        ((TOPIC, 'v\u00e4l', 'k\u00e9y'), {}, ('v\u00e4l'.encode(), 'k\u00e9y'.encode(), None, None, None)),
        ((TOPIC, b'', ''), {}, (b'', b'', None, None, None)),
        ((TOPIC, None, None), {}, (None, None, None, None, None)),
        ((TOPIC, b'a\0b', 'c\0d'), {}, (b'a\0b', b'c\0d', None, None, None)),
        (
            (TOPIC, b'v', b'k', 1, on_delivery, None, TIMESTAMP, {'h': b'1'}),
            {},
            (b'v', b'k', 1, TIMESTAMP, [('h', b'1')]),
        ),
        (
            (TOPIC, b'v', b'k'),
            {'headers': [('h', b'1'), ('h', None)], 'partition': 2, 'timestamp': TIMESTAMP, 'on_delivery': on_delivery},
            (b'v', b'k', 2, TIMESTAMP, [('h', b'1'), ('h', None)]),
        ),
        (
            (),
            {'headers': None, 'timestamp': TIMESTAMP, 'partition': 3, 'key': b'k', 'value': b'v', 'topic': TOPIC},
            (b'v', b'k', 3, TIMESTAMP, None),
        ),
        ((TOPIC, b'v'), {'partition': -1, 'timestamp': 0}, (b'v', None, None, None, None)),
        # Keyword that is not an interned string
        ((TOPIC,), {''.join(['val', 'ue']): b'v'}, (b'v', None, None, None, None)),
        ((TOPIC,), {StrSubclass('value'): b'v'}, (b'v', None, None, None, None)),
        # Other types that are accepted
        ((StrSubclass(TOPIC), BytesSubclass(b'v'), StrSubclass('k')), {}, (b'v', b'k', None, None, None)),
        (
            (TOPIC, (ctypes.c_char * 3)(*b'xyz'), (ctypes.c_char * 2)(*b'ab')),
            {},
            (b'xyz', b'ab', None, None, None),
        ),
        ((TOPIC, b'v'), {'partition': True, 'timestamp': True}, (b'v', None, 1, 1, None)),
        ((TOPIC, b'v'), {'partition': IntSubclass(1), 'timestamp': IntSubclass(5)}, (b'v', None, 1, 5, None)),
        ((TOPIC, b'v'), {'partition': Index(), 'timestamp': Index()}, (b'v', None, 2, 2, None)),
    ],
)
def test_produce_accepted_arguments(cluster, args, kwargs, expected):
    producer, consumer = cluster

    assert producer.produce(*args, **kwargs) is None
    assert producer.flush(30) == 0

    msg = consumer.poll(30)
    assert msg is not None
    assert msg.error() is None
    value, key, partition, timestamp, headers = expected
    assert (msg.topic(), msg.value(), msg.key(), msg.headers()) == (TOPIC, value, key, headers)
    if partition is not None:
        assert msg.partition() == partition
    if timestamp is not None:
        assert msg.timestamp()[1] == timestamp


@pytest.mark.parametrize(
    "kwargs,called",
    [
        ({'callback': 'a'}, ['a']),
        ({'on_delivery': 'b'}, ['b']),
        ({'callback': 'a', 'on_delivery': 'b'}, ['a']),
        ({'callback': None, 'on_delivery': 'b'}, []),
        ({'on_delivery': None}, []),
    ],
)
def test_produce_delivery_callback_arguments(cluster, kwargs, called):
    producer, consumer = cluster
    calls = []
    callbacks = {name: name and (lambda err, msg, name=name: calls.append(name)) for name in ('a', 'b', None)}

    producer.produce(TOPIC, b'v', **{arg: callbacks[name] for arg, name in kwargs.items()})
    assert producer.flush(30) == 0
    assert calls == called
    assert consumer.poll(30).value() == b'v'


@pytest.mark.parametrize(
    "args,kwargs,error,match",
    [
        ((), {}, TypeError, "missing required argument 'topic'"),
        ((), {'value': b'v'}, TypeError, "missing required argument 'topic'"),
        ((TOPIC,) + (None,) * 8, {}, TypeError, "takes at most 8 arguments"),
        ((TOPIC,), {'topic': TOPIC}, TypeError, "given by name \\('topic'\\) and position"),
        ((TOPIC, b'v'), {'value': b'v'}, TypeError, "given by name \\('value'\\) and position"),
        ((TOPIC,), {'unknown': 1}, TypeError, "unknown"),
        ((None,), {}, TypeError, "must be str, not None"),
        ((TOPIC.encode(),), {}, TypeError, "must be str, not bytes"),
        (('a\0b',), {}, ValueError, "embedded null character"),
        (('\ud800',), {}, UnicodeEncodeError, "surrogates not allowed"),
        ((TOPIC, 1), {}, TypeError, "bytes-like object is required, not 'int'"),
        ((TOPIC, b'v', [b'k']), {}, TypeError, "bytes-like object is required, not 'list'"),
        # Mutable, or not guaranteed to outlive the parsing
        ((TOPIC, bytearray(b'v')), {}, TypeError, "bytes-like object, not bytearray"),
        ((TOPIC, b'v', bytearray(b'k')), {}, TypeError, "bytes-like object, not bytearray"),
        ((TOPIC, memoryview(b'v')), {}, TypeError, "bytes-like object, not memoryview"),
        ((TOPIC, '\ud800'), {}, UnicodeEncodeError, "surrogates not allowed"),
        ((TOPIC, b'v', '\ud800'), {}, UnicodeEncodeError, "surrogates not allowed"),
        ((TOPIC,), {'partition': None}, TypeError, "NoneType"),
        ((TOPIC,), {'partition': '1'}, TypeError, "str"),
        ((TOPIC,), {'partition': 1.0}, TypeError, "float"),
        ((TOPIC,), {'partition': 2**31}, OverflowError, "greater than maximum"),
        ((TOPIC,), {'partition': -(2**31) - 1}, OverflowError, "less than minimum"),
        ((TOPIC,), {'partition': 2**80}, OverflowError, "too large"),
        ((TOPIC,), {'timestamp': None}, TypeError, "NoneType"),
        ((TOPIC,), {'timestamp': 1.5}, TypeError, "float"),
        ((TOPIC,), {'timestamp': 2**63}, OverflowError, "too"),
        ((TOPIC,), {'headers': 1}, TypeError, "expected headers to be dict or list"),
    ],
)
def test_produce_rejected_arguments(producer, args, kwargs, error, match):
    with pytest.raises(error, match=match):
        producer.produce(*args, **kwargs)


@pytest.mark.parametrize("partition", [1, True], ids=["fast parser", "generic parser"])
def test_produce_does_not_leak_arguments(producer, partition):
    topic, value, key = TOPIC + '-refs', b'v' * 100, 'k' * 100
    headers = {'h': b'1'}
    arguments = (topic, value, key, headers, on_delivery)
    refcounts = [sys.getrefcount(arg) for arg in arguments]

    for _ in range(100):
        producer.produce(topic, value, key, headers=headers, partition=partition, on_delivery=on_delivery)
        with pytest.raises(TypeError):
            producer.produce(topic, value, key, headers=headers, partition=None, on_delivery=on_delivery)
    producer.purge()
    producer.flush(30)

    assert [sys.getrefcount(arg) for arg in arguments] == refcounts
