"""Checkpoints must never move past records a plugin sink has not stored yet."""

from __future__ import annotations

import asyncio
import io
from typing import TYPE_CHECKING, Any

import pytest
from agora import DeliveryConfig, Pipeline
from agora.core.checkpoint import InMemoryCheckpointStore
from agora.core.dlq import DLQRecord
from agora.core.errors import ResumeOverwriteError
from agora.core.retry import RetryPolicy
from agora.core.sink import BaseSink
from agora.sources.file import CsvSource

from agora_plugins.bigquery import BigQuerySink, BigQueryStorageWriteSink
from agora_plugins.kafka import KafkaDLQSink, KafkaSink
from agora_plugins.postgres import PostgresSchemaAdapter, PostgresSink
from agora_plugins.postgres.sinks.postgres import (
    PostgresPoisonRecordClassification,
    PostgresSinkWriteError,
)
from agora_plugins.s3 import S3Sink

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path


class _S3Client:
    def __init__(self, *, failures: int = 0) -> None:
        self.failures = failures
        self.objects: dict[str, bytes] = {}

    def put_object(self, **kwargs: Any) -> None:
        if self.failures:
            self.failures -= 1
            raise RuntimeError("upload failed")
        self.objects[kwargs["Key"]] = kwargs["Body"]

    def lines(self) -> int:
        return sum(len(body.splitlines()) for body in self.objects.values())


class _Producer:
    """Kafka producer whose deliveries fail for the payloads in ``lost``."""

    def __init__(self, *, lost: frozenset[bytes] = frozenset()) -> None:
        self.lost = lost
        self.acked: list[bytes] = []

    async def send(self, topic: str, *, value: bytes, **_: Any) -> Any:
        async def _ack() -> None:
            if value in self.lost:
                raise ValueError(f"lost {value!r}")
            self.acked.append(value)

        return _ack()

    async def flush(self) -> None:
        return None

    async def stop(self) -> None:
        return None


class _CheckpointSpy(InMemoryCheckpointStore):
    """Remember how many records were stored whenever a checkpoint is saved."""

    def __init__(self, stored: Callable[[], int]) -> None:
        super().__init__()
        self._stored = stored
        self.saves: list[tuple[int, int]] = []

    async def save(self, key: str, checkpoint: Any) -> None:
        self.saves.append((checkpoint.value["row_number"], self._stored()))
        await super().save(key, checkpoint)


class _MemoryDLQ(BaseSink[DLQRecord]):
    sink_name = "memory_dlq"

    def __init__(self) -> None:
        self.records: list[DLQRecord] = []

    async def write(self, record: DLQRecord) -> None:
        self.records.append(record)


async def _no_op() -> None:
    return None


def _bigquery(**kwargs: Any) -> tuple[BigQuerySink[Any], Callable[[], int]]:
    sink = BigQuerySink[Any](table="p.d.t", client=object(), **kwargs)
    loaded: list[Any] = []

    class _LoadJobs:
        def submit_load_job(self, *, rows: list[Any], **_: Any) -> tuple[str, int]:
            loaded.extend(rows)
            return "job", len(rows)

    sink._load_job_runtime = _LoadJobs()  # type: ignore[assignment]
    return sink, lambda: len(loaded)


def _postgres(**kwargs: Any) -> tuple[PostgresSink[Any], Callable[[], int]]:
    sink = PostgresSink[Any]("postgresql://x.invalid/d", "t", lambda row: row, "id", **kwargs)
    stored: list[Any] = []

    async def _flush() -> None:
        stored.extend(sink._buffer)
        sink._buffer.clear()

    sink.flush = _flush  # type: ignore[method-assign]
    sink.open = _no_op  # type: ignore[method-assign]
    return sink, lambda: len(stored)


def _kafka(
    producer: _Producer | None = None, **kwargs: Any
) -> tuple[KafkaSink[Any], Callable[[], int]]:
    producer = producer or _Producer()
    sink = KafkaSink[Any](
        "t",
        "localhost:9092",
        serializer=lambda row: str(row["id"]).encode(),
        retry_policy=RetryPolicy[Any](max_attempts=1),
        **kwargs,
    )
    sink._producer = producer  # type: ignore[assignment]
    sink.open = _no_op  # type: ignore[method-assign]
    return sink, lambda: len(producer.acked)


def _s3(**kwargs: Any) -> tuple[S3Sink[Any], Callable[[], int]]:
    client = _S3Client()
    return S3Sink[Any](bucket="b", format="jsonl", client=client, **kwargs), client.lines


def _source(tmp_path: Path, count: int) -> CsvSource[Any]:
    path = tmp_path / "in.csv"
    if not path.exists():
        path.write_text("id\n" + "".join(f"{i}\n" for i in range(1, count + 1)))
    return CsvSource(path, row_mapper=lambda row: row)


@pytest.mark.parametrize("batch_size", [1, 3])
@pytest.mark.parametrize("make_sink", [_bigquery, _postgres, _kafka, _s3])
async def test_checkpoint_waits_until_records_are_stored(
    tmp_path: Path, make_sink: Any, batch_size: int
) -> None:
    sink, stored = make_sink()
    store = _CheckpointSpy(stored)

    await (
        Pipeline(_source(tmp_path, 5), id="p")
        .build(
            sink,
            config=DeliveryConfig(checkpoint=store, checkpoint_key="k", batch_size=batch_size),
        )
        .run()
    )

    assert store.saves == [(5, 5)]


@pytest.mark.parametrize("make_sink", [_bigquery, _postgres])
async def test_checkpoint_advances_with_every_sink_batch(tmp_path: Path, make_sink: Any) -> None:
    sink, stored = make_sink(batch_size=2)
    store = _CheckpointSpy(stored)

    await (
        Pipeline(_source(tmp_path, 5), id="p")
        .build(sink, config=DeliveryConfig(checkpoint=store, checkpoint_key="k"))
        .run()
    )

    assert store.saves == [(2, 2), (4, 4), (5, 5)]


async def test_checkpoint_is_not_saved_when_the_final_upload_fails(tmp_path: Path) -> None:
    client = _S3Client(failures=10)
    store = _CheckpointSpy(client.lines)

    with pytest.raises(Exception, match="upload failed"):
        await (
            Pipeline(_source(tmp_path, 5), id="p")
            .build(
                S3Sink[Any](bucket="b", format="jsonl", client=client),
                config=DeliveryConfig(checkpoint=store, checkpoint_key="k"),
            )
            .run()
        )

    assert store.saves == []


async def test_storage_write_sink_and_schema_adapter_report_buffered_records() -> None:
    storage_write = BigQueryStorageWriteSink[Any](table="p.d.t", client=object())
    assert not storage_write.has_pending_writes()
    await storage_write.write({"id": 1})
    assert storage_write.has_pending_writes()

    postgres, _ = _postgres()
    adapter = PostgresSchemaAdapter[Any](postgres)
    assert not adapter.has_pending_writes()
    await adapter.write({"id": 1})
    assert adapter.has_pending_writes()
    await adapter.flush()
    assert not adapter.has_pending_writes()


async def test_bigquery_truncate_refuses_to_resume_over_loaded_rows(tmp_path: Path) -> None:
    store = InMemoryCheckpointStore()

    def _build() -> tuple[Any, Callable[[], int]]:
        sink, loaded = _bigquery(write_disposition="truncate")
        config = DeliveryConfig(checkpoint=store, checkpoint_key="k")
        return Pipeline(_source(tmp_path, 6), id="p").build(sink, config=config), loaded

    first, loaded = _build()
    await first.run(max_records=4)
    assert loaded() == 4

    second, loaded = _build()
    with pytest.raises(ResumeOverwriteError, match=r"p\.d\.t"):
        await second.run()
    assert loaded() == 0


async def test_kafka_lost_earlier_delivery_holds_the_checkpoint(tmp_path: Path) -> None:
    """The write that notices a lost delivery is not the one that lost it."""
    sink, stored = _kafka(_Producer(lost=frozenset({b"1"})), max_pending_acks=2)
    store = _CheckpointSpy(stored)
    dlq = _MemoryDLQ()

    with pytest.raises(Exception, match="lost b'1'"):
        await (
            Pipeline(_source(tmp_path, 5), id="p")
            .build(sink, config=DeliveryConfig(checkpoint=store, checkpoint_key="k", dlq=dlq))
            .run()
        )

    # Record 2 was blamed, so only a replay can recover record 1.
    assert store.saves == []


async def test_kafka_failure_of_the_current_record_does_not_block_later_ones(
    tmp_path: Path,
) -> None:
    sink, stored = _kafka(_Producer(lost=frozenset({b"2"})), max_pending_acks=1)
    store = _CheckpointSpy(stored)
    dlq = _MemoryDLQ()

    await (
        Pipeline(_source(tmp_path, 3), id="p")
        .build(sink, config=DeliveryConfig(checkpoint=store, checkpoint_key="k", dlq=dlq))
        .run()
    )

    assert [record.original_record["id"] for record in dlq.records] == ["2"]
    assert store.saves == [(1, 1), (2, 1), (3, 2)]


async def test_kafka_interrupted_ack_still_counts_as_pending() -> None:
    sink, _ = _kafka(max_pending_acks=2)
    sink._pending_acks.append(asyncio.get_running_loop().create_future())

    task = asyncio.create_task(sink.write({"id": 2}))
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    with pytest.raises(RuntimeError, match="interrupted"):
        await sink.flush()


async def test_kafka_ack_window_empties_under_constant_load() -> None:
    sink, _ = _kafka(max_pending_acks=3)
    pending = []
    for index in range(12):
        await sink.write({"id": index})
        pending.append(sink.has_pending_writes())
    assert pending.count(False) == 2


async def test_kafka_dlq_sink_flush_confirms_the_record() -> None:
    sink = KafkaDLQSink(topic="dlq", bootstrap_servers="localhost:9092")
    producer = _Producer()
    sink._sink._producer = producer  # type: ignore[assignment]

    await sink.write(
        DLQRecord(
            pipeline_id="p", run_id="r", stage="s", error_type="E", error_message="m", record={}
        )
    )
    assert sink.has_pending_writes()
    assert producer.acked == []

    await sink.flush()
    assert not sink.has_pending_writes()
    assert len(producer.acked) == 1


async def test_postgres_keeps_rows_until_the_poison_sink_has_stored_them() -> None:
    class _FailingFlushDLQ(_MemoryDLQ):
        async def flush(self) -> None:
            raise RuntimeError("dlq flush failed")

    sink, _ = _postgres(poison_record_sink=_FailingFlushDLQ())
    await sink.write({"id": 1})
    error = sink._build_write_error(
        "bad row",
        classification=PostgresPoisonRecordClassification.CONSTRAINT_VIOLATION,
        reason="test",
        details={},
    )
    assert isinstance(error, PostgresSinkWriteError)

    with pytest.raises(RuntimeError, match="dlq flush failed"):
        await sink._route_failed_buffer_to_dlq(error)
    assert sink.has_pending_writes()


async def test_s3_parquet_retries_a_failed_upload_without_losing_records() -> None:
    pq = pytest.importorskip("pyarrow.parquet")
    client = _S3Client(failures=1)
    sink = S3Sink[Any](bucket="b", format="parquet", max_records_per_file=2, client=client)

    await sink.write({"id": 1})
    with pytest.raises(RuntimeError, match="upload failed"):
        await sink.write({"id": 2})
    assert sink.has_pending_writes()
    await sink.write({"id": 3})
    await sink.close()

    ids = [
        row["id"]
        for body in client.objects.values()
        for row in pq.read_table(io.BytesIO(body)).to_pylist()
    ]
    assert ids == [1, 2, 3]
    assert not sink.has_pending_writes()


@pytest.mark.parametrize("format", ["jsonl", "csv", "parquet"])
async def test_s3_file_with_only_rejected_records_is_not_uploaded(format: Any) -> None:
    def _map(record: dict[str, Any]) -> dict[str, Any]:
        if record["id"] == "bad":
            raise ValueError("bad record")
        return record

    client = _S3Client()
    sink = S3Sink[Any](
        bucket="b",
        format=format,
        row_mapper=_map,
        partition_path_fn=lambda record: record["part"],
        run_id="r",
        client=client,
    )

    with pytest.raises(ValueError, match="bad record"):
        await sink.write({"id": "bad", "part": "a"})
    assert not sink.has_pending_writes()
    await sink.write({"id": "good", "part": "b"})
    with pytest.raises(ValueError, match="bad record"):
        await sink.write({"id": "bad", "part": "a"})
    await sink.close()

    assert list(client.objects) == [f"run_id=r/b/part-00000.{format}"]
