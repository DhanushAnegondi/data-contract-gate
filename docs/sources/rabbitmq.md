# Source cards: RabbitMQ streams (R1) and pika (R2)
Fetched 2026-12-14. Quotes verified byte-for-byte against the page markdown source
(github.com/rabbitmq/rabbitmq-website `docs/*.md`, the source of rabbitmq.com/docs) unless noted.

## R1 RabbitMQ (docs version shown on rabbitmq.com/docs/streams: 4.4; latest release 4.4.1)

### rmq-1 declare a stream
claim: A stream is declared over AMQP 0.9.1 by setting queue argument x-queue-type to stream.
url: https://www.rabbitmq.com/docs/streams#declaring
version: 4.4
fetched: 2026-12-14
quote: "To declare a stream, set the `x-queue-type` queue argument to `stream`"

### rmq-2 retention and segment arguments
claim: Retention is bounded by x-max-length-bytes and x-max-age; segment file size by x-stream-max-segment-size-bytes (default 500000000). Neither retention argument has a default.
url: https://www.rabbitmq.com/docs/streams#declaring
version: 4.4
fetched: 2026-12-14
quote: "Sets the maximum size of the stream in bytes." / "Sets the maximum age of the stream." / "This setting controls the size in bytes of these. Default: 500000000 bytes."
note: x-max-age value format ("7D" = a week, units Y, M, D, h, m, s) is given on the same page under Retention (WebFetch extract, not byte-verified).

### rmq-3 consuming needs QoS prefetch and acks
claim: Consuming a stream requires per-consumer QoS prefetch (basic.qos) and consumer acknowledgements; global QoS is rejected with a channel error.
url: https://www.rabbitmq.com/docs/streams#global-qos
version: 4.4
fetched: 2026-12-14
quote: "consumption requires QoS prefetch to be set. The acks works as a credit mechanism to advance the current offset of the consumer."
quote2: "Streams do not support global QoS prefetch"
note: The page says "basic.qos" nowhere; the Java samples call `channel.basicQos(100); // QoS must be specified`. Manual ack is shown as `// ack is required` in samples (WebFetch extract). The words "manual ack" are not on the page; "consumer acknowledgements" are.

### rmq-4 x-stream-offset consumer argument
claim: x-stream-offset (consumer argument on basic.consume) takes first, last, next, a numeric offset, a timestamp, or an interval string; unspecified means next.
url: https://www.rabbitmq.com/docs/streams#consuming
version: 4.4
fetched: 2026-12-14
quote: "`first` - start from the first available message in the log" / "`next` - same as not specifying any offset" / "Offset - a numerical value specifying an exact offset to attach to the log at."
quote2: "With AMQP 0.9.1, the timestamp used is POSIX time with an accuracy of one second, that is the number of seconds since 00:00:00 UTC, 1970-01-01."
note: `last` = "this starts reading from the last written "chunk" of messages". Timestamp is message arrival time, not application time.

### rmq-5 non-destructive reads
claim: Acks do not remove stream messages; the log is read repeatedly until retention expires it.
url: https://www.rabbitmq.com/docs/streams
version: 4.4
fetched: 2026-12-14
quote: "Streams model an append-only log of messages that can be repeatedly read until they expire."
quote2: "As streams never delete any messages, any consumer can start reading/consuming from any point in the log."

### rmq-6 publisher confirms on streams
claim: Streams support publisher confirms; a confirm is issued after replication to a quorum of replicas.
url: https://www.rabbitmq.com/docs/streams#data-safety
version: 4.4
fetched: 2026-12-14
quote: "publisher confirms are only issued once the data has been replicated to a quorum of stream replicas."

### rmq-7 Docker image tag
claim: The docs name a community-maintained Docker image; `rabbitmq:4-management` is the 4.x tag shown. The docs do not call it "official".
url: https://www.rabbitmq.com/docs/download
version: latest release 4.4.1
fetched: 2026-12-14
quote: "Experimenting with RabbitMQ on your workstation? Try the [community Docker image]" / "docker run -it --rm --name rabbitmq -p 5672:5672 -p 15672:15672 rabbitmq:4-management"
quote2: "Docker community-maintained [RabbitMQ Docker image]"

### rmq-8 UNSUPPORTED: delivered message carries its offset in an `x-stream-offset` header
UNSUPPORTED: pages checked: rabbitmq.com/docs/streams (raw markdown grep, every `x-stream-offset` hit is the consumer argument), /docs/consumers, /docs/confirms, /docs/consumer-prefetch, /docs/stream-core-plugin-comparison. None says a delivered message has an `x-stream-offset` header. Verify with a real run before the design relies on it, or read the offset from the stream protocol docs.

## R2 pika (version in pika/__init__.py on main: 1.5.1; docs at pika.github.io/pika/latest, readthedocs 301-redirects there)
Quotes from pika/adapters/blocking_connection.py on main (source of the docs), fetched 2026-12-14.

### pika-1 channel()
claim: BlockingConnection.channel() creates a BlockingChannel.
url: https://pika.github.io/pika/latest/modules/adapters/blocking/
version: pika 1.5.1 (main)
fetched: 2026-12-14
quote: "Create a new channel with the next available channel number or pass in a channel number to use."

### pika-2 confirm_delivery
claim: confirm_delivery() turns on publisher confirms; later basic_publish raises UnroutableError or NackError.
url: https://pika.github.io/pika/latest/modules/adapters/blocking/
version: pika 1.5.1 (main)
fetched: 2026-12-14
quote: "Turn on RabbitMQ-proprietary Confirm mode in the channel."
quote2: "raised when a message published in publisher-acknowledgements mode is Nack'ed by the broker."

### pika-3 basic_consume arguments, basic_qos, publish properties
claim: basic_consume(..., arguments=None) passes consumer arguments (use for x-stream-offset); basic_qos(prefetch_size=0, prefetch_count=0, global_qos=False); basic_publish takes properties: pika.spec.BasicProperties (headers go in BasicProperties.headers).
url: https://pika.github.io/pika/latest/modules/adapters/blocking/
version: pika 1.5.1 (main)
fetched: 2026-12-14
quote: ":param arguments: Custom key/value pair arguments for the consumer"
quote2: ":param properties: message properties"
note: header field: pika/spec.py on main, `class BasicProperties(amqp_object.Properties)` has `self.headers = headers` (source, not rendered docs page).

### pika-4 thread safety
claim: BlockingConnection is deprecated (removal in 2.0) and not thread-safe except add_callback_threadsafe.
url: https://pika.github.io/pika/latest/modules/adapters/blocking/
version: pika 1.5.1 (main)
fetched: 2026-12-14
quote: "NOTE: This is the only thread-safe method in `BlockingConnection`. All other manipulations of `BlockingConnection` must be performed from the connection's thread."
quote2: "BlockingConnection is deprecated and will be removed in Pika 2.0. Use Connection instead"
