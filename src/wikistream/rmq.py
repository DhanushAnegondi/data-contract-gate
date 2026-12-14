import queue
import threading
import time
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

import pika
from pika.exceptions import (
    AMQPConnectionError,
    ChannelClosed,
    ChannelClosedByBroker,
    ConnectionClosed,
    StreamLostError,
)

CONFIRM_TIMEOUT_S = 10
FIRST_DELIVERY_S = 2.0
CHUNK_DRAIN_S = 2.0
NEXT_DELIVERY_S = 0.2  # gap that ends a chunk once the first delivery arrived
READ_STALL_S = 5.0
PREFETCH = 1000
LOST = (AMQPConnectionError, ConnectionClosed, StreamLostError)


class BrokerUnavailable(RuntimeError): ...


class PublishNotConfirmed(RuntimeError): ...


@dataclass(frozen=True, slots=True)
class Delivery:
    offset: int
    body: bytes
    headers: dict[str, object]
    tag: int


class Stream:
    def __init__(self, url: str) -> None:
        self._done = threading.Condition()
        try:
            self._conn = pika.Connection(pika.URLParameters(url), on_close_callback=self._on_close)
        except LOST as e:
            raise BrokerUnavailable(str(e)) from e
        self._publisher = None
        self._consumer = None
        self._outstanding: set[int] = set()
        self._sent = 0
        self._nacked = False

    def declare(self, stream: str, max_age: str, max_bytes: int) -> None:
        ch = self._conn.channel()
        ch.queue_declare(
            stream,
            durable=True,
            arguments={
                "x-queue-type": "stream",
                "x-max-age": max_age,
                "x-max-length-bytes": max_bytes,
            },
        )
        ch.close()

    def exists(self, stream: str) -> bool:
        try:
            ch = self._conn.channel()
            ch.queue_declare(stream, passive=True)
            ch.close()
        except ChannelClosedByBroker as e:
            if e.reply_code == 404:
                return False
            raise
        except (*LOST, ChannelClosed) as e:
            raise BrokerUnavailable(str(e)) from e
        return True

    def _open(self, stream, offset, prefetch):
        ch = self._conn.channel()
        ch.basic_qos(prefetch_count=prefetch)
        inbox: queue.Queue = queue.Queue()
        ch.basic_consume(
            stream,
            lambda _c, m, p, b: inbox.put((m.delivery_tag, p.headers, b)),
            arguments={"x-stream-offset": offset},
        )
        return ch, inbox

    def _next(self, ch, inbox, timeout):
        try:
            tag, headers, body = inbox.get(timeout=timeout)
        except queue.Empty:
            if ch.is_closed or self._conn.is_closed:
                raise BrokerUnavailable("connection or channel closed") from None
            return None
        headers = dict(headers or {})
        return Delivery(headers.pop("x-stream-offset"), body, headers, tag)

    def consume(
        self, stream: str, offset: int, prefetch: int, idle_s: float
    ) -> Iterator[Delivery | None]:
        ch, inbox = self._open(stream, offset, prefetch)
        self._consumer = ch
        try:
            while True:
                d = self._next(ch, inbox, idle_s)
                if d is None or d.offset >= offset:
                    yield d
                else:
                    ch.basic_ack(d.tag)
        finally:
            if ch.is_open:
                ch.close()

    def tail_offset(self, stream: str) -> int:
        ch, inbox = self._open(stream, "last", PREFETCH)
        top, wait, deadline = -1, FIRST_DELIVERY_S, float("inf")
        try:
            while time.monotonic() < deadline and (d := self._next(ch, inbox, wait)) is not None:
                if top < 0:
                    deadline = time.monotonic() + CHUNK_DRAIN_S
                top, wait = max(top, d.offset), NEXT_DELIVERY_S
                ch.basic_ack(d.tag)
        finally:
            ch.close()
        return top + 1

    def offset_at(self, stream: str, ts_s: float) -> int:
        ch, inbox = self._open(stream, datetime.fromtimestamp(int(ts_s), UTC), 1)
        try:
            d = self._next(ch, inbox, FIRST_DELIVERY_S)
        finally:
            ch.close()
        return d.offset if d is not None else self.tail_offset(stream)

    def read_range(self, stream: str, start: int, end: int) -> Iterator[Delivery]:
        end = min(end, self.tail_offset(stream))
        if start >= end:
            return
        ch, inbox = self._open(stream, start, PREFETCH)
        try:
            while True:
                d = self._next(ch, inbox, READ_STALL_S)
                if d is None:
                    raise BrokerUnavailable(
                        f"{stream}: no delivery below {end} for {READ_STALL_S} s"
                    )
                ch.basic_ack(d.tag)
                if d.offset >= end:
                    return
                if d.offset >= start:
                    yield d
                if d.offset == end - 1:
                    return
        finally:
            if ch.is_open:
                ch.close()

    def _on_confirm(self, frame) -> None:
        m = frame.method
        with self._done:
            if isinstance(m, pika.spec.Basic.Nack):
                self._nacked = True
            if m.multiple:
                self._outstanding = {t for t in self._outstanding if t > m.delivery_tag}
            else:
                self._outstanding.discard(m.delivery_tag)
            self._done.notify_all()

    def _on_return(self, _ch, _method, _props, _body) -> None:
        with self._done:
            self._nacked = True
            self._done.notify_all()

    def _on_close(self, _conn, _reason) -> None:
        with self._done:
            self._done.notify_all()

    def publish_batch(
        self, stream: str, messages: Sequence[tuple[bytes, dict[str, object]]]
    ) -> None:
        if not messages:
            return
        try:
            if self._publisher is None:
                self._publisher = self._conn.channel()
                self._publisher.add_on_return_callback(self._on_return)
                self._publisher.confirm_delivery(self._on_confirm)
            with self._done:
                self._outstanding.update(range(self._sent + 1, self._sent + len(messages) + 1))
                self._sent += len(messages)
                self._nacked = False
            for body, headers in messages:
                self._publisher.basic_publish(
                    "", stream, body, pika.BasicProperties(headers=headers), mandatory=True
                )
        except LOST as e:
            raise BrokerUnavailable(str(e)) from e
        with self._done:
            confirmed = self._done.wait_for(
                lambda: not self._outstanding or self._conn.is_closed,
                CONFIRM_TIMEOUT_S,
            )
            nacked, self._nacked = self._nacked, False
            self._outstanding.clear()
        if self._conn.is_closed:
            raise BrokerUnavailable(f"{stream}: connection closed before {len(messages)} confirms")
        if nacked or not confirmed:
            raise PublishNotConfirmed(
                f"{stream}: {len(messages)} messages, nacked or returned={nacked}"
            )

    def ack(self, tag: int) -> None:
        self._consumer.basic_ack(tag, multiple=True)

    def close(self) -> None:
        if self._conn.is_open:
            self._conn.close()
