"""
redis_score_writer.py — Standalone Redis ML Score Writer
=========================================================
Called at the end of notebook 04_ml_batch_scoring.py (and usable standalone)
to batch-write ML fraud scores from a Spark DataFrame partition to Redis.

Key format : fraud:mlscore:{ssn_hash}
Value format: JSON string  {"score": 0.9312, "model_version": "MortgageFraudDetector/v7",
                             "computed_at": "2026-04-12T14:30:00Z"}
TTL         : 900 seconds (15 minutes) — matches RedisFraudScoreCache TTL in the .NET API

Usage (from Databricks notebook):
    from redis_score_writer import RedisScoreWriter, RedisWriterConfig

    config = RedisScoreWriter.config_from_secret_scope(
        scope="mortgage-fraud",
        host_key="redis-host",
        port_key="redis-port",
        password_key="redis-password",
    )
    writer = RedisScoreWriter(config)
    writer.write_dataframe(scored_df, ssn_hash_col="ssn_hash",
                           score_col="ml_score", model_version="MortgageFraudDetector/v7")
"""

from __future__ import annotations

import json
import logging
import sys
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Iterator

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Configuration dataclass
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class RedisWriterConfig:
    """Immutable configuration for one Redis connection."""

    host: str
    port: int = 6380
    password: str = ""
    use_ssl: bool = True
    ttl_seconds: int = 900
    pipeline_batch_size: int = 500
    socket_connect_timeout: int = 5
    socket_timeout: int = 5
    key_prefix: str = "fraud:mlscore:"

    def __post_init__(self) -> None:
        if not self.host:
            raise ValueError("RedisWriterConfig: host must not be empty.")
        if not (1 <= self.port <= 65535):
            raise ValueError(f"RedisWriterConfig: port {self.port} is out of range 1–65535.")
        if self.ttl_seconds < 1:
            raise ValueError("RedisWriterConfig: ttl_seconds must be >= 1.")
        if self.pipeline_batch_size < 1:
            raise ValueError("RedisWriterConfig: pipeline_batch_size must be >= 1.")


# ---------------------------------------------------------------------------
# Score value object
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class FraudScoreEntry:
    """Represents one ML fraud score that will be written to Redis."""

    ssn_hash: str
    score: float
    model_version: str
    computed_at: str = field(
        default_factory=lambda: datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    )

    def redis_key(self, prefix: str = "fraud:mlscore:") -> str:
        return f"{prefix}{self.ssn_hash}"

    def redis_value(self) -> str:
        """Serialises the entry to a JSON string for storage in Redis."""
        return json.dumps(
            {
                "score":         round(float(self.score), 6),
                "model_version": self.model_version,
                "computed_at":   self.computed_at,
            },
            separators=(",", ":"),     # compact — no whitespace; reduces memory on Redis server
        )

    def validate(self) -> None:
        if not self.ssn_hash or not isinstance(self.ssn_hash, str):
            raise ValueError("FraudScoreEntry: ssn_hash must be a non-empty string.")
        if not (0.0 <= self.score <= 1.0):
            raise ValueError(
                f"FraudScoreEntry: score {self.score} is outside [0.0, 1.0]; "
                "clamp scores before writing to Redis."
            )


# ---------------------------------------------------------------------------
# Main writer class
# ---------------------------------------------------------------------------

class RedisScoreWriter:
    """
    Writes FraudScoreEntry objects to Redis using pipelined SETEX commands.

    Thread safety: NOT thread-safe — create one instance per Spark executor
    partition (use inside foreachPartition).

    Fail-open: individual connection errors are logged but do not raise,
    matching the .NET RedisFraudScoreCache fail-open pattern.
    """

    def __init__(self, config: RedisWriterConfig) -> None:
        self._config = config
        self._client = None   # Lazy connection — established on first write

    # ------------------------------------------------------------------
    # Factory helpers
    # ------------------------------------------------------------------

    @classmethod
    def config_from_secret_scope(
        cls,
        scope: str,
        host_key: str = "redis-host",
        port_key: str = "redis-port",
        password_key: str = "redis-password",
        ttl_seconds: int = 900,
        pipeline_batch_size: int = 500,
    ) -> RedisWriterConfig:
        """
        Builds a RedisWriterConfig by reading secrets from a Databricks
        secret scope.  Must be called on the driver node (not inside a UDF).
        """
        # Import inline to avoid ImportError on workers that don't have dbutils
        try:
            from pyspark.dbutils import DBUtils  # type: ignore[import]
            from pyspark.sql import SparkSession  # type: ignore[import]
            dbutils = DBUtils(SparkSession.getActiveSession())  # type: ignore[arg-type]
        except Exception:
            raise RuntimeError(
                "config_from_secret_scope must be called from the Databricks driver node "
                "where dbutils is available."
            )

        host     = dbutils.secrets.get(scope=scope, key=host_key)
        port_str = dbutils.secrets.get(scope=scope, key=port_key)
        password = dbutils.secrets.get(scope=scope, key=password_key)

        return RedisWriterConfig(
            host=host,
            port=int(port_str),
            password=password,
            use_ssl=(int(port_str) == 6380),
            ttl_seconds=ttl_seconds,
            pipeline_batch_size=pipeline_batch_size,
        )

    # ------------------------------------------------------------------
    # Connection management
    # ------------------------------------------------------------------

    def _connect(self) -> "redis.Redis":  # type: ignore[name-defined]  # noqa: F821
        """Lazily creates the Redis connection on first use."""
        import redis  # type: ignore[import]

        cfg = self._config
        self._client = redis.Redis(
            host=cfg.host,
            port=cfg.port,
            password=cfg.password if cfg.password else None,
            ssl=cfg.use_ssl,
            socket_connect_timeout=cfg.socket_connect_timeout,
            socket_timeout=cfg.socket_timeout,
            decode_responses=True,
        )
        # Verify connectivity eagerly so the error appears at partition start
        self._client.ping()
        return self._client

    def _get_client(self) -> "redis.Redis":  # type: ignore[name-defined]  # noqa: F821
        if self._client is None:
            self._client = self._connect()
        return self._client

    def close(self) -> None:
        """Closes the underlying Redis connection if open."""
        if self._client is not None:
            try:
                self._client.close()
            except Exception:
                pass
            finally:
                self._client = None

    # ------------------------------------------------------------------
    # Write methods
    # ------------------------------------------------------------------

    def write_batch(self, entries: list[FraudScoreEntry]) -> int:
        """
        Writes a list of FraudScoreEntry objects to Redis using pipelining.

        Returns the number of entries successfully written.
        Entries with validation errors are skipped and logged — they do NOT
        abort the batch.
        """
        if not entries:
            return 0

        try:
            client = self._get_client()
        except Exception as exc:
            logger.error("RedisScoreWriter: failed to connect to Redis — %s", exc)
            return 0  # fail-open

        cfg     = self._config
        written = 0

        # Split into pipeline batches of pipeline_batch_size
        for chunk in _chunked(entries, cfg.pipeline_batch_size):
            pipe = client.pipeline(transaction=False)
            chunk_count = 0

            for entry in chunk:
                try:
                    entry.validate()
                except ValueError as exc:
                    logger.warning("RedisScoreWriter: skipping invalid entry — %s", exc)
                    continue

                pipe.setex(
                    name=entry.redis_key(cfg.key_prefix),
                    time=cfg.ttl_seconds,
                    value=entry.redis_value(),
                )
                chunk_count += 1

            if chunk_count == 0:
                continue

            try:
                pipe.execute()
                written += chunk_count
            except Exception as exc:
                logger.error(
                    "RedisScoreWriter: pipeline execute failed for chunk of %d entries — %s",
                    chunk_count, exc,
                )
                # fail-open: continue with next chunk

        return written

    def write_dataframe(
        self,
        df,                         # pyspark.sql.DataFrame
        ssn_hash_col: str,
        score_col: str,
        model_version: str,
        computed_at_col: str | None = None,
    ) -> None:
        """
        Writes ML scores from a Spark DataFrame to Redis via foreachPartition.

        Each Spark partition opens its own Redis connection.
        The config is captured by value in the closure — no broadcast needed.

        Parameters
        ----------
        df              : Scored Spark DataFrame containing ssn_hash and ml_score columns.
        ssn_hash_col    : Name of the ssn_hash column.
        score_col       : Name of the ML score column (float, range [0, 1]).
        model_version   : MLflow model version string (e.g. MortgageFraudDetector/v7).
        computed_at_col : Optional column name for the score timestamp. Uses
                          current UTC time when None.
        """
        cfg = self._config  # serialisable config — captured in closure

        def _write_partition(partition_rows: Iterator) -> None:
            writer = RedisScoreWriter(cfg)
            try:
                entries: list[FraudScoreEntry] = []
                for row in partition_rows:
                    raw_score = row[score_col]
                    if raw_score is None:
                        continue

                    # Clamp to [0, 1] — defensive boundary guard on executor side
                    score = max(0.0, min(1.0, float(raw_score)))

                    computed_at = (
                        str(row[computed_at_col])
                        if computed_at_col and row[computed_at_col] is not None
                        else datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                    )

                    entries.append(
                        FraudScoreEntry(
                            ssn_hash=str(row[ssn_hash_col]),
                            score=score,
                            model_version=model_version,
                            computed_at=computed_at,
                        )
                    )

                    # Flush in pipeline_batch_size chunks to bound memory
                    if len(entries) >= cfg.pipeline_batch_size:
                        writer.write_batch(entries)
                        entries.clear()

                if entries:
                    writer.write_batch(entries)

            except Exception as exc:
                # fail-open: log but do not raise — API layer handles cache misses
                print(f"[WARN] RedisScoreWriter partition failed: {exc}", file=sys.stderr)
            finally:
                writer.close()

        df.foreachPartition(_write_partition)

    # ------------------------------------------------------------------
    # Verification helper (called on driver only)
    # ------------------------------------------------------------------

    def verify_sample(
        self,
        ssn_hashes: list[str],
        expected_model_version: str | None = None,
    ) -> dict[str, dict | None]:
        """
        Spot-checks a list of ssn_hash values in Redis.
        Returns a dict of ssn_hash → parsed value dict (or None if missing).
        Useful for post-job validation in the notebook.
        """
        if not ssn_hashes:
            return {}

        try:
            client = self._get_client()
        except Exception as exc:
            logger.error("RedisScoreWriter.verify_sample: cannot connect — %s", exc)
            return {h: None for h in ssn_hashes}

        cfg    = self._config
        result = {}

        keys = [f"{cfg.key_prefix}{h}" for h in ssn_hashes]
        values = client.mget(keys)

        for ssn_hash, raw_value in zip(ssn_hashes, values):
            if raw_value is None:
                result[ssn_hash] = None
                continue
            try:
                parsed = json.loads(raw_value)
                if expected_model_version and parsed.get("model_version") != expected_model_version:
                    logger.warning(
                        "verify_sample: ssn_hash %s has model_version=%s, expected %s",
                        ssn_hash, parsed.get("model_version"), expected_model_version,
                    )
                result[ssn_hash] = parsed
            except json.JSONDecodeError:
                result[ssn_hash] = {"_raw": raw_value}

        return result


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

def _chunked(lst: list, size: int) -> Iterator[list]:
    """Yields successive fixed-size sublists from lst."""
    for i in range(0, len(lst), size):
        yield lst[i : i + size]
