#!/usr/bin/env python
import time

import pytest

from confluent_kafka import (
    OFFSET_INVALID,
    TIMESTAMP_NOT_AVAILABLE,
    Consumer,
    KafkaError,
    KafkaException,
    Message,
    Producer,
    TopicPartition,
)
from tests.common import TestConsumer, call_until_callback_raises


def test_basic_api():
    """Basic API tests, these wont really do anything since there is no
    broker configured."""

    with pytest.raises(TypeError) as ex:
        kc = TestConsumer()
    assert ex.match('expected configuration dict')

    def dummy_commit_cb(err, partitions):
        pass

    kc = TestConsumer(
        {
            'group.id': 'test',
            'socket.timeout.ms': '100',
            'session.timeout.ms': 1000,  # Avoid close() blocking too long
            'on_commit': dummy_commit_cb,
        }
    )

    kc.subscribe(["test"])
    kc.unsubscribe()

    def dummy_assign_revoke(consumer, partitions):
        pass

    kc.subscribe(["test"], on_assign=dummy_assign_revoke, on_revoke=dummy_assign_revoke)
    kc.unsubscribe()

    msg = kc.poll(timeout=0.001)
    if msg is None:
        print('OK: poll() timeout')
    elif msg.error():
        print('OK: consumer error: %s' % msg.error().str())
    else:
        print('OK: consumed message')

    if msg is not None:
        assert msg.timestamp() == (TIMESTAMP_NOT_AVAILABLE, -1)

    msglist = kc.consume(num_messages=10, timeout=0.001)
    assert len(msglist) == 0, "expected 0 messages, not %d" % len(msglist)

    with pytest.raises(ValueError) as ex:
        kc.consume(-100)
    assert 'num_messages must be between 0 and 1000000 (1M)' == str(ex.value)

    with pytest.raises(ValueError) as ex:
        kc.consume(1000001)
    assert 'num_messages must be between 0 and 1000000 (1M)' == str(ex.value)

    partitions = list(map(lambda part: TopicPartition("test", part), range(0, 100, 3)))
    kc.assign(partitions)

    with pytest.raises(KafkaException) as ex:
        kc.seek(TopicPartition("test", 0, 123))
    assert 'Erroneous state' in str(ex.value)

    # Verify assignment
    assignment = kc.assignment()
    assert partitions == assignment

    # Pause partitions
    kc.pause(partitions)

    # Resume partitions
    kc.resume(partitions)

    # Get cached watermarks, should all be invalid.
    lo, hi = kc.get_watermark_offsets(partitions[0], cached=True)
    assert lo == -1001 and hi == -1001
    assert lo == OFFSET_INVALID and hi == OFFSET_INVALID

    # Query broker for watermarks, should raise an exception.
    try:
        lo, hi = kc.get_watermark_offsets(partitions[0], timeout=0.5, cached=False)
    except KafkaException as e:
        assert e.args[0].code() in (
            KafkaError._TIMED_OUT,
            KafkaError._WAIT_COORD,
            KafkaError.LEADER_NOT_AVAILABLE,
            KafkaError._ALL_BROKERS_DOWN,
        )

    kc.unassign(partitions)

    kc.commit(asynchronous=True)

    try:
        kc.commit(asynchronous=False)
    except KafkaException as e:
        assert e.args[0].code() in (KafkaError._TIMED_OUT, KafkaError._NO_OFFSET)

    # Get current position, should all be invalid.
    kc.position(partitions)
    assert len([p for p in partitions if p.offset == OFFSET_INVALID]) == len(partitions)

    try:
        kc.committed(partitions, timeout=0.001)
    except KafkaException as e:
        assert e.args[0].code() == KafkaError._TIMED_OUT

    try:
        kc.list_topics(timeout=0.2)
    except KafkaException as e:
        assert e.args[0].code() in (KafkaError._TIMED_OUT, KafkaError._TRANSPORT)

    try:
        kc.list_topics(topic="hi", timeout=0.1)
    except KafkaException as e:
        assert e.args[0].code() in (KafkaError._TIMED_OUT, KafkaError._TRANSPORT)

    kc.close()


def test_store_offsets():
    """Basic store_offsets() tests"""

    c = TestConsumer(
        {
            'group.id': 'test',
            'enable.auto.commit': True,
            'enable.auto.offset.store': False,
            'socket.timeout.ms': 50,
            'session.timeout.ms': 100,
        }
    )

    c.subscribe(["test"])

    try:
        c.store_offsets(offsets=[TopicPartition("test", 0, 42)])
    except KafkaException as e:
        assert e.args[0].code() == KafkaError._UNKNOWN_PARTITION

    c.unsubscribe()
    c.close()


def test_store_offsets_params():
    """Verify that store_offsets() handles message and offsets params being Py_None (issue #1642)"""
    c = TestConsumer(
        {
            'group.id': 'x',
            'enable.auto.commit': True,
            'enable.auto.offset.store': False,
        }
    )

    test_tp = TopicPartition("test", 0, -1)
    test_msg = Message(topic=test_tp.topic, partition=test_tp.partition, offset=test_tp.offset)

    c.assign([test_tp])

    # Valid ways to use store_offsets() - must provide either message or offsets
    c.store_offsets(message=test_msg)
    c.store_offsets(offsets=[test_tp])
    c.store_offsets(message=test_msg, offsets=None)
    c.store_offsets(message=None, offsets=[test_tp])

    # Invalid: both message and offsets provided
    with pytest.raises(Exception) as ex:
        c.store_offsets(message=test_msg, offsets=[test_tp])
    assert "mutually exclusive" in str(ex.value)

    # Invalid: neither message nor offsets provided
    with pytest.raises(Exception) as ex:
        c.store_offsets()
    assert "expected either message or offsets" in str(ex.value)

    with pytest.raises(Exception) as ex:
        c.store_offsets(message=None)
    assert "expected either message or offsets" in str(ex.value)

    with pytest.raises(Exception) as ex:
        c.store_offsets(offsets=None)
    assert "expected either message or offsets" in str(ex.value)

    with pytest.raises(Exception) as ex:
        c.store_offsets(message=None, offsets=None)
    assert "expected either message or offsets" in str(ex.value)

    c.close()


def test_on_commit():
    """Verify that on_commit is only called once per commit() (issue #71)"""

    class CommitState(object):
        def __init__(self, topic, partition):
            self.topic = topic
            self.partition = partition
            self.once = True

    def commit_cb(cs, err, ps):
        print('on_commit: err %s, partitions %s' % (err, ps))
        assert cs.once is True
        assert err == KafkaError._NO_OFFSET
        assert len(ps) == 1
        p = ps[0]
        assert p.topic == cs.topic
        assert p.partition == cs.partition
        cs.once = False

    cs = CommitState('test', 2)

    c = TestConsumer(
        {
            'group.id': 'x',
            'enable.auto.commit': False,
            'socket.timeout.ms': 50,
            'session.timeout.ms': 100,
            'on_commit': lambda err, ps: commit_cb(cs, err, ps),
        }
    )

    c.assign([TopicPartition(cs.topic, cs.partition)])

    for i in range(1, 3):
        c.poll(0.1)

        if cs.once:
            # Try commit once
            try:
                c.commit(asynchronous=False)
            except KafkaException as e:
                print('commit failed with %s (expected)' % e)
                assert e.args[0].code() == KafkaError._NO_OFFSET

    c.close()


def test_commit_params():
    """Verify that commit() handles message and offsets params being Py_None (issue #1642)"""
    c = TestConsumer(
        {
            'group.id': 'x',
            'enable.auto.commit': False,
        }
    )

    test_tp = TopicPartition("test", 0)
    test_msg = Message(topic=test_tp.topic, partition=test_tp.partition)

    c.assign([test_tp])

    # All of these are valid ways to use commit()
    c.commit(message=None)
    c.commit(offsets=None)
    c.commit(message=None, offsets=None)
    c.commit(**{'asynchronous': True})
    c.commit(asynchronous=True)
    c.commit()
    c.commit(message=None, offsets=None, asynchronous=True)
    c.commit(message=None, offsets=[test_tp])
    c.commit(offsets=[test_tp])
    c.commit(message=test_msg, offsets=None)
    c.commit(message=test_msg)

    # Invalid way to use commit() - both message and offsets provided
    with pytest.raises(Exception) as ex:
        c.commit(message=test_msg, offsets=[])
    assert "mutually exclusive" in str(ex.value)

    c.close()


def test_subclassing():
    class SubConsumer(Consumer):
        def poll(self, somearg):
            assert isinstance(somearg, str)
            super(SubConsumer, self).poll(timeout=0.0001)

    sc = SubConsumer({"group.id": "test", "session.timeout.ms": "90"})
    sc.poll("astring")
    sc.close()


def test_offsets_for_times():
    c = TestConsumer(
        {
            'group.id': 'test',
            'enable.auto.commit': True,
            'enable.auto.offset.store': False,
            'socket.timeout.ms': 50,
            'session.timeout.ms': 100,
        }
    )
    # Query broker for timestamps for partition
    try:
        test_topic_partition = TopicPartition("test", 0, 100)
        c.offsets_for_times([test_topic_partition], timeout=0.1)
    except KafkaException as e:
        assert e.args[0].code() in (
            KafkaError._TIMED_OUT,
            KafkaError._WAIT_COORD,
            KafkaError.LEADER_NOT_AVAILABLE,
            KafkaError._ALL_BROKERS_DOWN,
        )
    c.close()


def test_multiple_close_does_not_throw_exception():
    """Calling Consumer.close() multiple times should not throw Runtime Exception"""
    c = TestConsumer(
        {
            'group.id': 'test',
            'enable.auto.commit': True,
            'enable.auto.offset.store': False,
            'socket.timeout.ms': 50,
            'session.timeout.ms': 100,
        }
    )

    c.subscribe(["test"])

    c.unsubscribe()
    c.close()
    c.close()


def test_any_method_after_close_throws_exception():
    """Calling any consumer method after close should throw a RuntimeError"""
    c = TestConsumer(
        {
            'group.id': 'test',
            'enable.auto.commit': True,
            'enable.auto.offset.store': False,
            'socket.timeout.ms': 50,
            'session.timeout.ms': 100,
        }
    )

    c.subscribe(["test"])
    c.unsubscribe()
    c.close()

    with pytest.raises(RuntimeError) as ex:
        c.subscribe(['test'])
    assert ex.match('Consumer closed')

    with pytest.raises(RuntimeError) as ex:
        c.unsubscribe()
    assert ex.match('Consumer closed')

    with pytest.raises(RuntimeError) as ex:
        c.poll()
    assert ex.match('Consumer closed')

    with pytest.raises(RuntimeError) as ex:
        c.consume()
    assert ex.match('Consumer closed')

    with pytest.raises(RuntimeError) as ex:
        c.assign([TopicPartition('test', 0)])
    assert ex.match('Consumer closed')

    with pytest.raises(RuntimeError) as ex:
        c.unassign([TopicPartition('test', 0)])
    assert ex.match('Consumer closed')

    with pytest.raises(RuntimeError) as ex:
        c.assignment()
    assert ex.match('Consumer closed')

    with pytest.raises(RuntimeError) as ex:
        c.commit()
    assert ex.match('Consumer closed')

    with pytest.raises(RuntimeError) as ex:
        c.committed([TopicPartition("test", 0)])
    assert ex.match('Consumer closed')

    with pytest.raises(RuntimeError) as ex:
        c.position([TopicPartition("test", 0)])
    assert ex.match('Consumer closed')

    with pytest.raises(RuntimeError) as ex:
        c.seek(TopicPartition("test", 0, 0))
    assert ex.match('Consumer closed')

    with pytest.raises(RuntimeError) as ex:
        lo, hi = c.get_watermark_offsets(TopicPartition("test", 0))
    assert ex.match('Consumer closed')

    with pytest.raises(RuntimeError) as ex:
        c.pause([TopicPartition("test", 0)])
    assert ex.match('Consumer closed')

    with pytest.raises(RuntimeError) as ex:
        c.resume([TopicPartition("test", 0)])
    assert ex.match('Consumer closed')


def test_pause_after_close_raises_runtime_error():
    """Regression test: Consumer__pause_internal must check self->rk before
    calling into librdkafka, same as every other _internal method. Prior
    to this fix, pause() after close() dereferenced a NULL self->rk and
    segfaulted the process instead of raising RuntimeError."""
    c = TestConsumer(
        {
            'group.id': 'test',
            'bootstrap.servers': 'nonexistent-broker:9092',
            'socket.timeout.ms': 50,
            'session.timeout.ms': 100,
        }
    )
    c.close()
    with pytest.raises(RuntimeError) as ex:
        c.pause([])
    assert ex.match('Consumer closed')


def test_resume_after_close_raises_runtime_error():
    """Same regression as test_pause_after_close_raises_runtime_error, for
    Consumer__resume_internal."""
    c = TestConsumer(
        {
            'group.id': 'test',
            'bootstrap.servers': 'nonexistent-broker:9092',
            'socket.timeout.ms': 50,
            'session.timeout.ms': 100,
        }
    )
    c.close()
    with pytest.raises(RuntimeError) as ex:
        c.resume([])
    assert ex.match('Consumer closed')


def test_calling_store_offsets_after_close_throws_erro():
    """calling store_offset after close should throw RuntimeError"""

    c = TestConsumer(
        {
            'group.id': 'test',
            'enable.auto.commit': True,
            'enable.auto.offset.store': False,
            'socket.timeout.ms': 50,
            'session.timeout.ms': 100,
        }
    )

    c.subscribe(["test"])
    c.unsubscribe()
    c.close()

    with pytest.raises(RuntimeError) as ex:
        c.store_offsets(offsets=[TopicPartition("test", 0, 42)])
    assert ex.match('Consumer closed')

    with pytest.raises(RuntimeError) as ex:
        c.offsets_for_times([TopicPartition("test", 0)])
    assert ex.match('Consumer closed')


def test_consumer_without_groupid():
    """Consumer should raise exception if group.id is not set"""

    with pytest.raises(ValueError) as ex:
        TestConsumer({'bootstrap.servers': "mybroker:9092"})
    assert ex.match('group.id must be set')


def test_callback_exception_no_system_error():
    """Test all consumer callbacks exception handling with separate assertions for each callback"""

    # Test error_cb callback
    error_called = []

    def error_cb_that_raises(error):
        """Error callback that raises an exception, but only the first time"""
        error_called.append(error)
        if len(error_called) == 1:
            raise RuntimeError("Test exception from error_cb")

    consumer1 = TestConsumer(
        {
            'group.id': 'test-error-callback',
            'bootstrap.servers': 'nonexistent-broker:9092',
            'socket.timeout.ms': 100,
            'session.timeout.ms': 1000,
            'error_cb': error_cb_that_raises,
        }
    )

    consumer1.subscribe(['test-topic'])

    # Test error_cb callback
    with pytest.raises(RuntimeError) as exc_info:
        call_until_callback_raises(lambda: consumer1.poll(timeout=0.2))

    # Verify error_cb was called and raised the expected exception
    assert "Test exception from error_cb" in str(exc_info.value)
    assert len(error_called) > 0
    consumer1.close()

    # Test stats_cb callback
    stats_called = []

    def stats_cb_that_raises(stats_json):
        """Stats callback that raises an exception, but only the first
        time -- statistics.interval.ms fires independently of consume(),
        so a later call (e.g. during close()'s own internal polling) must
        not raise again and turn the unguarded close() below flaky."""
        stats_called.append(stats_json)
        if len(stats_called) == 1:
            raise RuntimeError("Test exception from stats_cb")

    consumer2 = TestConsumer(
        {
            'group.id': 'test-stats-callback',
            'bootstrap.servers': 'nonexistent-broker:9092',
            'socket.timeout.ms': 100,
            'session.timeout.ms': 1000,
            'statistics.interval.ms': 100,  # Enable stats callback
            'stats_cb': stats_cb_that_raises,
        }
    )

    consumer2.subscribe(['test-topic'])

    # Test stats_cb callback
    with pytest.raises(RuntimeError) as exc_info:
        call_until_callback_raises(lambda: consumer2.poll(timeout=0.2))

    # Verify stats_cb was called and raised the expected exception
    assert "Test exception from stats_cb" in str(exc_info.value)
    assert len(stats_called) > 0
    consumer2.close()

    # Test throttle_cb callback (may not be triggered in this scenario)
    throttle_called = []

    def throttle_cb_that_raises(throttle_event):
        """Throttle callback that raises an exception"""
        throttle_called.append(throttle_event)
        raise RuntimeError("Test exception from throttle_cb")

    consumer3 = TestConsumer(
        {
            'group.id': 'test-throttle-callback',
            'bootstrap.servers': 'nonexistent-broker:9092',
            'socket.timeout.ms': 100,
            'session.timeout.ms': 1000,
            'throttle_cb': throttle_cb_that_raises,
        }
    )

    consumer3.subscribe(['test-topic'])

    # Test throttle_cb callback - may not be triggered, so we'll just verify it doesn't crash
    try:
        consumer3.poll(timeout=0.5)
        # If no exception is raised, that's also fine - throttle_cb may not be triggered
        print("Throttle callback not triggered in this scenario")
    except RuntimeError as exc_info:
        # If throttle_cb was triggered and raised an exception, verify it
        if "Test exception from throttle_cb" in str(exc_info.value):
            assert len(throttle_called) > 0
            print("Throttle callback was triggered and raised exception")

    consumer3.close()


def test_error_callback_exception_different_error_types():
    """Test error callback with different exception types"""

    def error_cb_kafka_exception(error):
        """Error callback that raises KafkaException"""
        raise KafkaException(error)

    def error_cb_value_error(error):
        """Error callback that raises ValueError"""
        raise ValueError(f"Custom error: {error}")

    def error_cb_runtime_error(error):
        """Error callback that raises RuntimeError"""
        raise RuntimeError(f"Runtime error: {error}")

    # Test with KafkaException
    consumer1 = TestConsumer(
        {
            'group.id': 'test-kafka-exception',
            'bootstrap.servers': 'nonexistent-broker:9092',
            'socket.timeout.ms': 100,
            'session.timeout.ms': 1000,
            'error_cb': error_cb_kafka_exception,
        }
    )
    consumer1.subscribe(['test-topic'])

    with pytest.raises(KafkaException):
        call_until_callback_raises(lambda: consumer1.consume(timeout=0.2))
    consumer1.close()

    # Test with ValueError
    consumer2 = TestConsumer(
        {
            'group.id': 'test-value-error',
            'bootstrap.servers': 'nonexistent-broker:9092',
            'socket.timeout.ms': 100,
            'session.timeout.ms': 1000,
            'error_cb': error_cb_value_error,
        }
    )
    consumer2.subscribe(['test-topic'])

    with pytest.raises(ValueError) as exc_info:
        call_until_callback_raises(lambda: consumer2.consume(timeout=0.2))
    assert "Custom error:" in str(exc_info.value)
    consumer2.close()

    # Test with RuntimeError
    consumer3 = TestConsumer(
        {
            'group.id': 'test-runtime-error',
            'bootstrap.servers': 'nonexistent-broker:9092',
            'socket.timeout.ms': 100,
            'session.timeout.ms': 1000,
            'error_cb': error_cb_runtime_error,
        }
    )
    consumer3.subscribe(['test-topic'])

    with pytest.raises(RuntimeError) as exc_info:
        call_until_callback_raises(lambda: consumer3.consume(timeout=0.2))
    assert "Runtime error:" in str(exc_info.value)
    consumer3.close()


def test_consumer_context_manager_basic():
    """Test basic Consumer context manager usage and return value"""
    config = {'group.id': 'test', 'socket.timeout.ms': 10, 'session.timeout.ms': 100}

    # Test __enter__ returns self
    consumer = Consumer(config)
    entered = consumer.__enter__()
    assert entered is consumer
    consumer.__exit__(None, None, None)  # Clean up

    # Test basic context manager usage
    with Consumer(config) as consumer:
        assert consumer is not None
        consumer.subscribe(['mytopic'])
        consumer.unsubscribe()

    # Consumer should be closed after exiting context
    with pytest.raises(RuntimeError, match="Consumer closed"):
        consumer.subscribe(['mytopic'])


def test_consumer_context_manager_exception_propagation():
    """Test exceptions propagate and consumer is cleaned up"""
    config = {'group.id': 'test', 'socket.timeout.ms': 10, 'session.timeout.ms': 100}

    # Test exception propagation
    exception_caught = False
    try:
        with Consumer(config) as consumer:
            consumer.subscribe(['mytopic'])
            raise ValueError("Test exception")
    except ValueError as e:
        assert str(e) == "Test exception"
        exception_caught = True

    assert exception_caught, "Exception should have propagated"

    # Consumer should be closed even after exception
    with pytest.raises(RuntimeError, match="Consumer closed"):
        consumer.subscribe(['mytopic'])


def test_consumer_context_manager_exit_with_exceptions():
    """Test __exit__ properly handles exception arguments"""
    config = {'group.id': 'test', 'socket.timeout.ms': 10, 'session.timeout.ms': 100}

    consumer = Consumer(config)
    consumer.subscribe(['mytopic'])

    # Simulate exception in with block
    exc_type = ValueError
    exc_value = ValueError("Test error")
    exc_traceback = None

    # __exit__ should cleanup and return None (propagate exception)
    result = consumer.__exit__(exc_type, exc_value, exc_traceback)
    assert result is None  # None means propagate exception

    # Consumer should be closed
    with pytest.raises(RuntimeError):
        consumer.subscribe(['mytopic'])


def test_consumer_context_manager_after_exit():
    """Test Consumer behavior after context manager exit"""
    config = {'group.id': 'test', 'socket.timeout.ms': 10, 'session.timeout.ms': 100}

    # Normal exit
    with Consumer(config) as consumer:
        consumer.subscribe(['mytopic'])
        consumer.unsubscribe()

    # All methods should fail after context exit
    with pytest.raises(RuntimeError, match="Consumer closed"):
        consumer.subscribe(['mytopic'])

    with pytest.raises(RuntimeError, match="Consumer closed"):
        consumer.poll()

    # close() is idempotent - calling it on already-closed consumer should not raise
    consumer.close()  # Should succeed silently

    # Test already-closed consumer edge case
    # Using __enter__ and __exit__ directly on already-closed consumer
    entered = consumer.__enter__()
    assert entered is consumer

    # Operations should still fail
    with pytest.raises(RuntimeError):
        consumer.subscribe(['mytopic'])

    # __exit__ should handle already-closed gracefully
    result = consumer.__exit__(None, None, None)
    assert result is None


def test_consumer_context_manager_multiple_instances():
    """Test Consumer context manager with multiple instances"""
    config = {'group.id': 'test', 'socket.timeout.ms': 10, 'session.timeout.ms': 100}

    # Test multiple sequential instances
    with Consumer(config) as consumer1:
        consumer1.subscribe(['mytopic'])

    with Consumer(config) as consumer2:
        consumer2.subscribe(['mytopic'])
        # Both should be independent
        assert consumer1 is not consumer2

    # Both should be closed
    with pytest.raises(RuntimeError):
        consumer1.subscribe(['mytopic'])
    with pytest.raises(RuntimeError):
        consumer2.subscribe(['mytopic'])

    # Test nested context managers
    with Consumer(config) as consumer1:
        with Consumer(config) as consumer2:
            assert consumer1 is not consumer2
            consumer1.subscribe(['mytopic'])
            consumer2.subscribe(['mytopic2'])
        # consumer2 should be closed, consumer1 still open
        consumer1.unsubscribe()

    # Both should be closed now
    with pytest.raises(RuntimeError):
        consumer1.subscribe(['mytopic'])
    with pytest.raises(RuntimeError):
        consumer2.subscribe(['mytopic2'])


def test_uninitialized_consumer_methods():
    """Test that all Consumer methods raise RuntimeError when called on uninitialized instance."""

    class UninitializedConsumer(Consumer):
        def __init__(self, config):
            # Don't call super().__init__() - leaves self->rk as NULL
            pass

    consumer = UninitializedConsumer({'group.id': 'test'})

    with pytest.raises(RuntimeError, match="Consumer closed"):
        consumer.subscribe(['topic'])

    with pytest.raises(RuntimeError, match="Consumer closed"):
        consumer.unsubscribe()

    with pytest.raises(RuntimeError, match="Consumer closed"):
        consumer.poll()

    with pytest.raises(RuntimeError, match="Consumer closed"):
        consumer.consume()

    with pytest.raises(RuntimeError, match="Consumer closed"):
        consumer.assign([TopicPartition('topic', 0)])

    with pytest.raises(RuntimeError, match="Consumer closed"):
        consumer.unassign()

    with pytest.raises(RuntimeError, match="Consumer closed"):
        consumer.assignment()

    with pytest.raises(RuntimeError, match="Consumer closed"):
        consumer.commit()

    with pytest.raises(RuntimeError, match="Consumer closed"):
        consumer.committed([TopicPartition('topic', 0)])

    with pytest.raises(RuntimeError, match="Consumer closed"):
        consumer.position([TopicPartition('topic', 0)])

    with pytest.raises(RuntimeError, match="Consumer closed"):
        consumer.seek(TopicPartition('topic', 0, 0))

    with pytest.raises(RuntimeError, match="Consumer closed"):
        consumer.get_watermark_offsets(TopicPartition('topic', 0))

    with pytest.raises(RuntimeError, match="Consumer closed"):
        consumer.store_offsets([TopicPartition('topic', 0, 42)])

    with pytest.raises(RuntimeError, match="Consumer closed"):
        consumer.offsets_for_times([TopicPartition('topic', 0)])

    with pytest.raises(RuntimeError, match="Handle has been closed"):
        consumer.list_topics()

    consumer.close()  # Should succeed

    with pytest.raises(RuntimeError, match="Consumer closed"):
        consumer.consumer_group_metadata()

    with pytest.raises(RuntimeError, match="Consumer closed"):
        consumer.paused()


def test_paused_basic():
    """Verify Consumer.paused() tracks paused partitions without a broker."""
    conf = {'group.id': 'test', 'socket.timeout.ms': 10, 'session.timeout.ms': 100}
    c = TestConsumer(conf)

    tp0 = TopicPartition("topic_a", 0)
    tp1 = TopicPartition("topic_a", 1)
    tp2 = TopicPartition("topic_b", 0)

    # Empty before assignment
    assert c.paused() == []

    # Pausing an unassigned partition is rejected per-partition by librdkafka
    # and must not mark it paused.
    c.pause([tp0])
    assert c.paused() == []

    c.assign([tp0, tp1, tp2])
    assert c.paused() == []

    # Pause a subset (also verify duplicate/idempotent pause and order)
    c.pause([tp2, tp0])
    c.pause([tp0])
    paused = c.paused()
    assert paused == [tp0, tp2]
    assert tp0 in paused
    assert tp1 not in paused
    assert tp2 in paused

    # Resuming an unassigned partition does not disturb paused ones;
    # resuming a subset leaves the remaining paused partition(s).
    c.resume([tp0])
    assert c.paused() == [tp2]

    # Resuming the rest clears paused()
    c.resume([tp2])
    assert c.paused() == []

    c.close()

    with pytest.raises(RuntimeError, match="Consumer closed"):
        c.paused()


def test_paused_across_assignment_changes():
    """Verify paused() reflects current assignment while preserving librdkafka pause state."""
    conf = {'group.id': 'test', 'socket.timeout.ms': 10, 'session.timeout.ms': 100}
    c = Consumer(conf)

    tp0 = TopicPartition("test", 0)
    tp1 = TopicPartition("test", 1)

    # unassign() hides paused partitions while unassigned, and re-assigning restores them
    c.assign([tp0, tp1])
    c.pause([tp0, tp1])
    assert c.paused() == [tp0, tp1]
    c.unassign()
    assert c.paused() == []
    c.assign([tp0, tp1])
    assert c.paused() == [tp0, tp1]

    c.resume([tp0, tp1])
    assert c.paused() == []

    # assign() to a different partition set omits unassigned tp0, then restores it when reassigned
    c.pause([tp0])
    assert c.paused() == [tp0]
    c.assign([tp1])
    assert c.paused() == []
    c.assign([tp0, tp1])
    assert c.paused() == [tp0]

    # incremental_unassign() omits unassigned tp0; incremental_assign() restores it
    c.pause([tp1])
    assert c.paused() == [tp0, tp1]
    c.incremental_unassign([tp0])
    assert c.paused() == [tp1]
    c.incremental_assign([tp0])
    assert c.paused() == [tp0, tp1]

    # resume() while unassigned clears the tracked pause state
    c.unassign()
    assert c.paused() == []
    c.resume([tp0])
    c.assign([tp0, tp1])
    assert c.paused() == [tp1]

    # unsubscribe() without prior assignment (or once assignment is cleared) has no paused partitions
    c.unassign()
    c.subscribe(["test"])
    c.unsubscribe()
    assert c.paused() == []

    c.close()


def test_paused_mutated_topic_partition():
    """Verify mutating a user TopicPartition after pause() does not corrupt paused()."""
    conf = {'group.id': 'test', 'socket.timeout.ms': 10, 'session.timeout.ms': 100}
    c = TestConsumer(conf)

    tp = TopicPartition("test", 0)
    c.assign([tp])
    c.pause([tp])

    tp.partition = 99
    assert c.paused() == [TopicPartition("test", 0)]

    c.close()


def _make_mock_cluster(topic, values, num_partitions=1):
    """Create a 1-broker mock cluster and produce `values` to partitions 0..num_partitions-1."""
    producer = Producer({'test.mock.num.brokers': 1})
    brokers = producer.list_topics(timeout=10).brokers.values()
    bootstrap = ','.join(f'{b.host}:{b.port}' for b in brokers)
    for partition in range(num_partitions):
        for val in values:
            producer.produce(topic, value=val, partition=partition)
    assert producer.flush(10) == 0
    return producer, bootstrap


def _poll_until_message(consumer, timeout_s=2.0):
    """Poll until a non-error message arrives, or return None on timeout."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        msg = consumer.poll(0.05)
        if msg is not None:
            assert msg.error() is None, msg.error()
            return msg
    return None


def _poll_until_partition_message(consumer, partition, timeout_s=2.0):
    """Poll until a non-error message from `partition` arrives, or return None on timeout."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        msg = consumer.poll(0.05)
        if msg is not None:
            assert msg.error() is None, msg.error()
            if msg.partition() == partition:
                return msg
    return None


@pytest.mark.parametrize('unassign_first', [False, True], ids=['assign', 'unassign_then_assign'])
def test_paused_persists_across_reassignment_mock_broker(unassign_first):
    """Verify paused() matches actual delivery when reassigning a paused partition."""
    topic = 'test-paused-reassign'
    producer, bootstrap = _make_mock_cluster(topic, [b'msg-0', b'msg-1'])

    c = Consumer({'bootstrap.servers': bootstrap, 'group.id': 'test-paused-reassign'})
    try:
        # Unpaused control: reassigning at offset 1 delivers offset 1 immediately.
        c.assign([TopicPartition(topic, 0, 0)])
        m0 = _poll_until_message(c, timeout_s=5.0)
        assert m0 is not None and m0.offset() == 0
        if unassign_first:
            c.unassign()
        c.assign([TopicPartition(topic, 0, 1)])
        assert c.paused() == []
        m1_ctrl = _poll_until_message(c, timeout_s=5.0)
        assert m1_ctrl is not None and m1_ctrl.offset() == 1 and m1_ctrl.value() == b'msg-1'

        # Paused case: consume offset 0, pause, reassign at offset 1.
        c.assign([TopicPartition(topic, 0, 0)])
        m0 = _poll_until_message(c, timeout_s=5.0)
        assert m0 is not None and m0.offset() == 0

        tp = TopicPartition(topic, 0)
        c.pause([tp])
        assert c.paused() == [tp]

        if unassign_first:
            c.unassign()
        c.assign([TopicPartition(topic, 0, 1)])

        assert c.paused() == [tp]
        assert _poll_until_message(c, timeout_s=0.5) is None

        c.resume([tp])
        assert c.paused() == []
        m1 = _poll_until_message(c, timeout_s=5.0)
        assert m1 is not None and m1.offset() == 1 and m1.value() == b'msg-1'
    finally:
        c.close()
        producer.flush(1)


def test_paused_persists_across_different_partition_set_mock_broker():
    """Verify pause state persists when switching to another partition set and back."""
    topic = 'test-paused-diff-parts'
    producer, bootstrap = _make_mock_cluster(topic, [b'msg-0', b'msg-1'], num_partitions=2)

    c = Consumer({'bootstrap.servers': bootstrap, 'group.id': 'test-paused-diff-parts'})
    try:
        tp0 = TopicPartition(topic, 0)

        c.assign([TopicPartition(topic, 0, 0)])
        m0 = _poll_until_message(c, timeout_s=5.0)
        assert m0 is not None and m0.offset() == 0

        c.pause([tp0])
        assert c.paused() == [tp0]

        # Switching to partition 1 omits tp0 from paused() and delivers tp1 normally.
        c.assign([TopicPartition(topic, 1, 0)])
        assert c.paused() == []
        m_p1 = _poll_until_message(c, timeout_s=5.0)
        assert m_p1 is not None and m_p1.partition() == 1 and m_p1.offset() == 0

        # Returning to tp0 surfaces the preserved pause state and blocks delivery until resume().
        c.assign([TopicPartition(topic, 0, 1)])
        assert c.paused() == [tp0]
        assert _poll_until_message(c, timeout_s=0.5) is None

        c.resume([tp0])
        assert c.paused() == []
        m1 = _poll_until_message(c, timeout_s=5.0)
        assert m1 is not None and m1.partition() == 0 and m1.offset() == 1
    finally:
        c.close()
        producer.flush(1)


def test_paused_persists_across_incremental_unassign_assign_mock_broker():
    """Verify paused() matches delivery across incremental_unassign() and incremental_assign()."""
    topic = 'test-paused-incremental'
    producer, bootstrap = _make_mock_cluster(topic, [b'msg-0', b'msg-1'], num_partitions=2)

    c = Consumer({'bootstrap.servers': bootstrap, 'group.id': 'test-paused-incremental'})
    try:
        tp0 = TopicPartition(topic, 0)

        c.incremental_assign([TopicPartition(topic, 0, 0), TopicPartition(topic, 1, 0)])
        m0 = _poll_until_partition_message(c, 0, timeout_s=5.0)
        assert m0 is not None and m0.offset() == 0

        c.pause([tp0])
        assert c.paused() == [tp0]

        c.incremental_unassign([tp0])
        assert c.paused() == []

        c.incremental_assign([TopicPartition(topic, 0, 1)])
        assert c.paused() == [tp0]
        assert _poll_until_partition_message(c, 0, timeout_s=0.5) is None

        c.resume([tp0])
        assert c.paused() == []
        m1 = _poll_until_partition_message(c, 0, timeout_s=5.0)
        assert m1 is not None and m1.offset() == 1
    finally:
        c.close()
        producer.flush(1)


def test_paused_resume_while_unassigned_mock_broker():
    """Verify resume() while unassigned clears librdkafka pause state for future assignments."""
    topic = 'test-paused-resume-unassigned'
    producer, bootstrap = _make_mock_cluster(topic, [b'msg-0', b'msg-1'])

    c = Consumer({'bootstrap.servers': bootstrap, 'group.id': 'test-paused-resume-unassigned'})
    try:
        tp0 = TopicPartition(topic, 0)
        c.assign([TopicPartition(topic, 0, 0)])
        m0 = _poll_until_message(c, timeout_s=5.0)
        assert m0 is not None and m0.offset() == 0

        c.pause([tp0])
        assert c.paused() == [tp0]
        c.unassign()
        assert c.paused() == []

        c.resume([tp0])
        c.assign([TopicPartition(topic, 0, 1)])
        assert c.paused() == []
        m1 = _poll_until_message(c, timeout_s=5.0)
        assert m1 is not None and m1.offset() == 1
    finally:
        c.close()
        producer.flush(1)


def test_paused_persists_across_unsubscribe_mock_broker():
    """Verify pause state persists across unsubscribe() and later assign()."""
    topic = 'test-paused-unsubscribe'
    producer, bootstrap = _make_mock_cluster(topic, [b'msg-0', b'msg-1'])

    c = Consumer(
        {
            'bootstrap.servers': bootstrap,
            'group.id': 'test-paused-unsubscribe',
            'auto.offset.reset': 'earliest',
        }
    )
    try:
        tp0 = TopicPartition(topic, 0)
        c.subscribe([topic])
        m0 = _poll_until_message(c, timeout_s=5.0)
        assert m0 is not None and m0.offset() == 0

        c.pause([tp0])
        assert c.paused() == [tp0]

        c.unsubscribe()
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline and c.assignment():
            c.poll(0.05)
        assert c.assignment() == []
        assert c.paused() == []

        c.assign([TopicPartition(topic, 0, 1)])
        assert c.paused() == [tp0]
        assert _poll_until_message(c, timeout_s=0.5) is None

        c.resume([tp0])
        assert c.paused() == []
        m1 = _poll_until_message(c, timeout_s=5.0)
        assert m1 is not None and m1.offset() == 1
    finally:
        c.close()
        producer.flush(1)
