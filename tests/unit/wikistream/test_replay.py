from wikistream.replay import FIXES, select
from wikistream.rmq import Delivery


def dlq(offset, key):
    return Delivery(offset, b"x", {"dlq_key": key}, offset + 1)


def test_select_keeps_untriaged_keys_once_in_offset_order_up_to_the_limit():
    rows = [
        dlq(0, "validator:r:3"),
        dlq(1, "validator:r:4"),
        dlq(2, "validator:r:3"),
        dlq(3, "validator:r:5"),
        dlq(4, "validator:r:6"),
    ]
    untriaged = {"validator:r:3", "validator:r:5", "validator:r:6"}
    assert [d.offset for d in select(rows, untriaged, 10)] == [0, 3, 4]
    assert [d.offset for d in select(rows, untriaged, 2)] == [0, 3]


def test_ts_ms_to_s_divides_millisecond_timestamps_and_leaves_seconds():
    fix = FIXES["ts_ms_to_s"]
    assert fix({"timestamp": 1_797_211_900_123})["timestamp"] == 1_797_211_900
    assert fix({"timestamp": 1_797_211_900})["timestamp"] == 1_797_211_900
