# Wikipedia Edits Streaming Pipeline

[![CI](https://github.com/amritanshupaul2003/Wikipedia-Edits-Streaming-Pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/amritanshupaul2003/Wikipedia-Edits-Streaming-Pipeline/actions/workflows/ci.yml)

Processes the live stream of changes to Wikipedia and its sister projects with Kafka and Spark: raw events go to Parquet, per-minute edit counts to PostgreSQL, and malformed messages to a dead-letter topic.

```mermaid
flowchart LR
    W[Wikimedia EventStreams] --> P[Python producer]
    P --> K[[Kafka: edits]]
    K --> S[Spark Structured Streaming<br/>parse and validate]
    S -->|valid events| L[(Parquet<br/>by date)]
    S -->|1-minute windows| PG[(PostgreSQL<br/>edit_counts)]
    S -->|malformed| D[[Kafka: edits-dead-letter]]
```

**Stack:** Kafka 4.3 (KRaft), Spark 4.3, PostgreSQL 17, Python, Docker Compose, GitHub Actions

## Results

Measured on a laptop over 10 minutes (24 Dec 2026, 11:11 to 11:21 UTC):

- **76 events per second** (45,864 events). This is what Wikimedia published, not the pipeline's limit.
- **No events lost or duplicated.** During that time I stopped the producer for 20 seconds, killed Spark and cut the producer's network for 50 seconds. Afterwards I replayed the same 10 minutes directly from Wikimedia: all 45,864 event IDs were in Kafka, and all 915 per-minute counts in PostgreSQL were identical.

Busiest of the 167 wikis in that window:

| Wiki | Edits | By bots |
|---|---|---|
| zhwiktionary | 21,604 | 100.0% |
| wikidatawiki | 4,704 | 22.2% |
| commonswiki | 3,721 | 82.4% |
| enwiki | 606 | 5.8% |
| kowikisource | 572 | 99.5% |

Traffic varies a lot: here, bots on the Chinese Wiktionary made more than half of all edits.

## Run it

You need Docker with about 4 GB of memory. No API key is required.

```bash
cp .env.example .env          # then change the password
docker compose up -d --build
docker compose logs -f producer spark
```

The first counts appear after about three minutes. Then:

```bash
# Busiest wikis, people and bots
docker compose exec postgres psql -U wiki -d wiki -c "
  SELECT wiki, sum(edits) AS edits,
         round(100.0 * sum(edits) FILTER (WHERE is_bot) / sum(edits), 1) AS bot_percent
  FROM edit_counts GROUP BY wiki ORDER BY edits DESC LIMIT 10"

# What is in the Parquet files
docker compose exec spark python3 -m streaming.lake_summary

# Send a broken message, then find it in the dead-letter topic
echo 'this is not json' | docker compose exec -T kafka \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic edits
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic edits-dead-letter --from-beginning --timeout-ms 20000
```

The Spark UI is at http://localhost:4041.

## Design decisions

- **Resumes where it stopped.** Each Kafka message carries Wikimedia's event ID in a header. After a disconnect or restart, the producer sends the newest one back as `Last-Event-ID`, and Wikimedia replays what was missed.
- **Bad messages are kept, not lost.** The dead-letter topic stores the original text, the reason and the source offset, so messages can be inspected or replayed.
- **Late and duplicate events.** A two-minute watermark sets how late an event may be. Duplicates are removed by event ID before counting.
- **Counts are final when written.** Append mode emits each window once, two to three minutes after it closes. Writes are upserts, so a batch repeated after a crash changes nothing.
- **Raw events are not deduplicated.** The Parquet files record what Kafka delivered, and `event_id` lets readers remove duplicates.
- **One checkpoint per output.** Each of the three queries recovers on its own.
- **Less personal data.** Usernames, IP addresses and edit comments are not written to Parquet or PostgreSQL. They exist only in Kafka, which deletes them after 24 hours (7 days for dead letters).

## Tests

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt
pytest

# Spark tests run inside the job's own image
docker build -t spark-tests -f streaming/Dockerfile .
docker run --rm -v "$PWD/tests:/app/tests:ro" spark-tests python3 -m pytest -p no:cacheprovider tests/test_edits.py
```

Data comes from [Wikimedia EventStreams](https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams). This project is not affiliated with the Wikimedia Foundation.
