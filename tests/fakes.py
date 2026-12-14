from collections import defaultdict

from wikistream import wire
from wikistream.rmq import Delivery, PublishNotConfirmed
from wikistream.schemas import RegistryUnavailable, UnknownSchemaId


class FakeStream:
    def __init__(self):
        self.logs = defaultdict(list)
        self.first = defaultdict(int)
        self.acked = []
        self.fail_publish = None

    def declare(self, stream, max_age, max_bytes):
        self.logs[stream]

    def publish_batch(self, stream, messages):
        if self.fail_publish is not None:
            error, self.fail_publish = self.fail_publish, None
            raise error
        self.logs[stream].extend((body, dict(headers)) for body, headers in messages)

    def tail_offset(self, stream):
        return len(self.logs[stream])

    def _at(self, stream, offset):
        body, headers = self.logs[stream][offset]
        return Delivery(offset, body, dict(headers), offset + 1)

    def read_range(self, stream, start, end):
        for offset in range(max(start, self.first[stream]), min(end, self.tail_offset(stream))):
            yield self._at(stream, offset)

    def consume(self, stream, offset, prefetch, idle_s):
        offset = max(offset, self.first[stream])
        while True:
            if offset < self.tail_offset(stream):
                yield self._at(stream, offset)
                offset += 1
            else:
                yield None

    def ack(self, tag):
        self.acked.append(tag)

    def close(self):
        pass


class FakeSchemaCache:
    def __init__(self, schemas):
        self.schemas = schemas
        self.down = False

    def by_id(self, schema_id):
        if self.down:
            raise RegistryUnavailable("fake registry down")
        if schema_id not in self.schemas:
            raise UnknownSchemaId(schema_id)
        return wire.parse(self.schemas[schema_id])

    def id_for(self, schema):
        for schema_id, known in self.schemas.items():
            if known == schema:
                return schema_id
        raise UnknownSchemaId("schema not under subject")


__all__ = ["FakeSchemaCache", "FakeStream", "PublishNotConfirmed"]
