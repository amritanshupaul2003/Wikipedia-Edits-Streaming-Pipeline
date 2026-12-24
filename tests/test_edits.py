"""Runs real streaming queries over files, so watermarks and deduplication are exercised."""

import json
from datetime import date, datetime, timedelta, timezone

import pytest

pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402

from streaming.edits import count_edits, dead_letters, parse, valid_events  # noqa: E402

START = datetime(2025, 12, 24, tzinfo=timezone.utc)


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def event(event_id, second=0, wiki="enwiki", bot=False, kind="edit", domain="x.org", **extra):
    when = (START + timedelta(seconds=second)).isoformat().replace("+00:00", "Z")
    return json.dumps(
        {
            "meta": {"id": event_id, "dt": when, "domain": domain},
            "type": kind,
            "wiki": wiki,
            "bot": bot,
            "title": "T",
            "namespace": 0,
            "length": {"old": 10, "new": 25},
            **extra,
        }
    )


def messages(spark, values):
    rows = [(v, 0, i) for i, v in enumerate(values)]
    return parse(spark.createDataFrame(rows, "value string, partition int, offset long"))


def test_valid_event_is_typed(spark):
    row = valid_events(messages(spark, [event("a", 5, bot=True)])).first()
    assert (row.event_id, row.wiki, row.is_bot) == ("a", "enwiki", True)
    assert row.bytes_changed == 15
    assert row.event_date == date(2025, 12, 24)


def test_new_page_without_old_length(spark):
    row = valid_events(messages(spark, [event("a", length={"new": 30})])).first()
    assert row.bytes_changed == 30


@pytest.mark.parametrize(
    ("value", "reason"),
    [
        ("not json", "event_id"),
        ("[]", "event_id"),
        (event("a", wiki=None), "wiki"),
        (event("a", meta={"id": "a", "dt": "yesterday"}), "event_time"),
    ],
)
def test_malformed_messages_go_to_the_dead_letter_topic(spark, value, reason):
    parsed = messages(spark, [event("good"), value])
    assert valid_events(parsed).count() == 1
    (row,) = dead_letters(parsed).collect()
    letter = json.loads(row.value)
    assert letter["original"] == value
    assert letter["source_offset"] == 1
    assert reason in letter["error"]


def test_canary_events_are_ignored(spark):
    parsed = messages(spark, [event("a", domain="canary")])
    assert valid_events(parsed).count() == dead_letters(parsed).count() == 0


def test_counts_by_window_wiki_and_bot(spark, tmp_path):
    batches = [
        [
            event("1", 5),
            event("2", 59),
            event("3", 60),
            event("4", 5, bot=True),
            event("5", 5, wiki="dewiki", kind="new"),
            event("6", 5, kind="categorize"),
        ],
        [event("1", 5), event("7", 90)],  # a duplicate
        [event("8", 30)],  # late, but inside the watermark
        [event("9", 1200)],
        [event("10", 1201)],
        [event("11", 10)],  # too late: its window was already emitted
        [event("12", 2400)],
        [event("13", 2401)],
    ]
    source = tmp_path / "in"
    source.mkdir()
    stream = (
        spark.readStream.option("maxFilesPerTrigger", 1)
        .text(str(source))
        .selectExpr("value", "0 AS partition", "0L AS offset")
    )
    query = (
        count_edits(valid_events(parse(stream)))
        .writeStream.format("memory")
        .queryName("counts_test")
        .option("checkpointLocation", str(tmp_path / "checkpoint"))
        .start()
    )
    try:
        for i, batch in enumerate(batches):
            staged = tmp_path / f"{i}.txt"
            staged.write_text("\n".join(batch))
            staged.rename(source / staged.name)
            query.processAllAvailable()
    finally:
        query.stop()

    counts = {
        ((r.window_start - datetime(2025, 12, 24)).seconds, r.wiki, r.is_bot): r.edits
        for r in spark.table("counts_test").where("window_start < '2025-12-24 00:10'").collect()
    }
    assert counts == {
        (0, "enwiki", False): 3,
        (0, "enwiki", True): 1,
        (0, "dewiki", False): 1,
        (60, "enwiki", False): 2,
    }
