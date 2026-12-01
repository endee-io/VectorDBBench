"""Wrapper around the Milvus vector database over VectorDB"""

import logging
import os
import time
from collections.abc import Iterable
from contextlib import contextmanager
from typing import Any

import numpy as np
from pymilvus import DataType, MilvusClient, MilvusException

from vectordb_bench.backend.filter import Filter, FilterOp
from vectordb_bench.backend.payload import PayloadProfile

from ..api import VectorDB
from .config import MilvusIndexConfig

log = logging.getLogger(__name__)

MILVUS_LOAD_REQS_SIZE = 1.5 * 1024 * 1024
# Upstream merges everything into as few segments as possible (unlimited target). MILVUS_FORCE_MERGE_TARGET_MB (e.g. 1024 =
# Milvus' default segment maxSize) caps the merged segment size instead; at 10M an unlimited merge left 2 x 5M segments.
MILVUS_FORCE_MERGE_TARGET_SIZE_MB = int(os.environ.get("MILVUS_FORCE_MERGE_TARGET_MB") or ((1 << 63) - 1) // (1024**2))
# ported from upstream VectorDBBench #840: force merge is best-effort, retry until every segment is merged
MILVUS_FORCE_MERGE_MAX_ATTEMPTS = 10
# BFLOAT16 vectors are converted on the client with round-to-nearest-even, as in upstream VectorDBBench #883. Without it pymilvus sends float32
# and the Milvus server converts by truncation. MILVUS_BF16_SERVER_CONVERT=1 restores that server-side conversion.
MILVUS_BF16_SERVER_CONVERT = os.environ.get("MILVUS_BF16_SERVER_CONVERT") == "1"


def _float32_to_bf16_bytes(vector) -> bytes:
    """One float32 vector -> round-to-nearest-even BF16 bytes (same bit method as upstream #883; NaNs kept as NaN)."""
    bits = np.asarray(vector, dtype="<f4").view("<u4")
    bias = np.uint32(0x7FFF) + ((bits >> np.uint32(16)) & np.uint32(1))
    bf16 = ((bits + bias) >> np.uint32(16)).astype("<u2")
    nan = (bits & np.uint32(0x7FFFFFFF)) > np.uint32(0x7F800000)
    bf16[nan] = ((bits[nan] >> np.uint32(16)) | np.uint32(0x40)).astype("<u2")
    return bf16.tobytes()
MILVUS_FORCE_MERGE_RETRY_INTERVAL_SECONDS = 30


class Milvus(VectorDB):
    supported_filter_types: list[FilterOp] = [
        FilterOp.NonFilter,
        FilterOp.NumGE,
        FilterOp.StrEqual,
    ]

    def __init__(
        self,
        dim: int,
        db_config: dict,
        db_case_config: MilvusIndexConfig,
        collection_name: str = "VDBBench",
        drop_old: bool = False,
        name: str = "Milvus",
        with_scalar_labels: bool = False,
        **kwargs,
    ):
        """Initialize wrapper around the milvus vector database."""
        self.name = name
        self.db_config = db_config
        self.case_config = db_case_config
        self.collection_name = self.db_config.get("collection_name") or collection_name  # --collection-name
        self.batch_size = int(MILVUS_LOAD_REQS_SIZE / (dim * 4))
        self.with_scalar_labels = with_scalar_labels

        self._primary_field = "pk"
        self._scalar_id_field = "id"
        self._scalar_label_field = "label"
        self._scalar_payload_label_field = self._scalar_label_field
        self._multitenant_partition_key_field = self._scalar_label_field
        self.multitenant_tenant_labels: list[str] = kwargs.get("multitenant_tenant_labels", [])
        if self.multitenant_tenant_labels:
            self._multitenant_partition_key_field = "labels"
            if self.with_scalar_labels:
                self._scalar_payload_label_field = "scalar_label"
        self._vector_field = "vector"
        self._vector_index_name = "vector_idx"
        self._scalar_id_index_name = "id_sort_idx"
        self._scalar_labels_index_name = "labels_idx"

        client = MilvusClient(
            uri=self.db_config.get("uri"),
            user=self.db_config.get("user"),
            password=self.db_config.get("password"),
            token=self.db_config.get("token", ""),
            timeout=30,
        )

        if drop_old and client.has_collection(self.collection_name):
            log.info(f"{self.name} client drop_old collection: {self.collection_name}")
            client.drop_collection(self.collection_name)

        if not client.has_collection(self.collection_name):
            schema = MilvusClient.create_schema()
            schema.add_field(self._primary_field, DataType.INT64, is_primary=True)
            schema.add_field(self._scalar_id_field, DataType.INT64)
            vector_dtype = {
                "FLOAT32": DataType.FLOAT_VECTOR,
                "FLOAT16": DataType.FLOAT16_VECTOR,
                "BFLOAT16": DataType.BFLOAT16_VECTOR,
                "INT8": DataType.INT8_VECTOR,
            }[getattr(self.case_config, "vector_dtype", "FLOAT32")]
            schema.add_field(self._vector_field, vector_dtype, dim=dim)

            if self.multitenant_tenant_labels:
                schema.add_field(
                    self._multitenant_partition_key_field,
                    DataType.VARCHAR,
                    max_length=256,
                    is_partition_key=True,
                )

            if self.with_scalar_labels:
                is_partition_key = db_case_config.use_partition_key
                log.info(f"with_scalar_labels, add a new varchar field, as partition_key: {is_partition_key}")
                if not self.multitenant_tenant_labels or (
                    self._scalar_payload_label_field != self._multitenant_partition_key_field
                ):
                    schema.add_field(
                        self._scalar_payload_label_field,
                        DataType.VARCHAR,
                        max_length=256,
                        is_partition_key=is_partition_key and not self.multitenant_tenant_labels,
                    )

            log.info(f"{self.name} create collection: {self.collection_name}")

            index_params = self._build_index_params()
            client.create_collection(
                collection_name=self.collection_name,
                schema=schema,
                num_shards=self.db_config.get("num_shards", 1),
                consistency_level="Session",
            )
            client.create_index(self.collection_name, index_params)
            client.load_collection(
                self.collection_name,
                replica_number=self.db_config.get("replica_number", 1),
            )

        client.close()

    def _build_index_params(self):
        index_params = MilvusClient.prepare_index_params()
        vec_idx = self.case_config.index_param()
        index_params.add_index(
            field_name=self._vector_field,
            index_name=self._vector_index_name,
            index_type=vec_idx.get("index_type", ""),
            metric_type=vec_idx.get("metric_type", ""),
            params=vec_idx.get("params", {}),
        )
        index_params.add_index(
            field_name=self._scalar_id_field,
            index_name=self._scalar_id_index_name,
            index_type="STL_SORT",
        )
        if self.with_scalar_labels:
            index_params.add_index(
                field_name=self._scalar_payload_label_field,
                index_name=self._scalar_labels_index_name,
                index_type="BITMAP",
            )
        return index_params

    def supports_multitenant(self) -> bool:
        return True

    def validate_multitenant_schema(self) -> None:
        client = MilvusClient(
            uri=self.db_config.get("uri"),
            user=self.db_config.get("user"),
            password=self.db_config.get("password"),
            token=self.db_config.get("token", ""),
            timeout=30,
        )
        try:
            desc = client.describe_collection(self.collection_name)
            fields = desc.get("fields", []) if isinstance(desc, dict) else []
            fields_by_name = {self._field_property(field, "name"): field for field in fields}
            partition_key_field = self._find_multitenant_partition_key_field(fields_by_name)
            if partition_key_field is None:
                label_field = fields_by_name.get(self._scalar_label_field)
                if label_field is None:
                    msg = f"{self.name} multitenant collection {self.collection_name} is missing tenant label field"
                    raise ValueError(msg)
                msg = f"{self.name} multitenant collection {self.collection_name} label field is not a partition key"
                raise ValueError(msg)
            self._multitenant_partition_key_field = partition_key_field
            if "scalar_label" in fields_by_name:
                self._scalar_payload_label_field = "scalar_label"
        finally:
            client.close()

    def _find_multitenant_partition_key_field(self, fields_by_name: dict[str, dict | object]) -> str | None:
        for field_name in [self._scalar_label_field, "labels"]:
            field = fields_by_name.get(field_name)
            if field is not None and self._field_property(field, "is_partition_key", False):
                return field_name
        return None

    @staticmethod
    def _field_property(field: dict | object, name: str, default: Any = None):
        if isinstance(field, dict):
            if name in field:
                return field[name]
            params = field.get("params")
            if isinstance(params, dict) and name in params:
                return params[name]
            return default
        return getattr(field, name, default)

    @contextmanager
    def init(self):
        """
        Examples:
            >>> with self.init():
            >>>     self.insert_embeddings()
            >>>     self.search_embedding()
        """
        self.client: MilvusClient | None = None
        self.client = MilvusClient(
            uri=self.db_config.get("uri"),
            user=self.db_config.get("user"),
            password=self.db_config.get("password"),
            token=self.db_config.get("token", ""),
            timeout=60,
        )
        yield
        self.client.close()
        self.client = None

    def _wait_for_segments_sorted(self):
        # Milvus started with sort compaction off (dataCoord.sortCompaction.enable=false): segments never become sorted
        if os.environ.get("MILVUS_SKIP_SORT_WAIT") == "1":
            log.info(f"{self.name} MILVUS_SKIP_SORT_WAIT=1: not waiting for sorted segments (sort compaction off)")
            return
        while True:
            segments = self.client.list_persistent_segments(self.collection_name)
            unsorted = [s for s in segments if not s.is_sorted]
            if not unsorted:
                log.info(f"{self.name} all persistent segments are sorted.")
                break
            log.debug(f"{self.name} waiting for {len(unsorted)} segments to be sorted...")
            time.sleep(5)

    def _wait_for_index(self):
        while True:
            info = self.client.describe_index(self.collection_name, self._vector_index_name)
            if info.get("pending_index_rows", -1) == 0:
                break
            time.sleep(5)

    def _wait_for_compaction_ready(self):
        self._wait_for_segments_sorted()
        self._wait_for_index()

    def _wait_for_compaction(self, compaction_id: int):
        while True:
            state = self.client.get_compaction_state(compaction_id)
            if state == "Completed":
                break
            time.sleep(0.5)

    def _force_merge_source_segment_ids(self) -> set[int]:
        # isCompacting is not exposed by MilvusClient, so verify plan coverage
        # against every persistent data segment that force merge should consume.
        segments = self.client.list_persistent_segments(self.collection_name)
        return {
            segment.segment_id
            for segment in segments
            if segment.state_name == "Flushed" and segment.level_name not in {"L0", "L2"}
        }

    def _force_merge(self, max_attempts: int = MILVUS_FORCE_MERGE_MAX_ATTEMPTS):
        if max_attempts <= 0:
            message = "force merge max_attempts must be greater than zero"
            raise ValueError(message)

        for attempt in range(1, max_attempts + 1):
            self._wait_for_compaction_ready()
            expected_source_ids = self._force_merge_source_segment_ids()
            compaction_id = self.client.compact(self.collection_name, target_size=MILVUS_FORCE_MERGE_TARGET_SIZE_MB)
            if compaction_id <= 0:
                failure_detail = f"generated no plan for snapshot {sorted(expected_source_ids)}"
            else:
                self._wait_for_compaction(compaction_id)
                plans = self.client.get_compaction_plans(compaction_id)
                actual_source_ids = {source_id for plan in plans.plans for source_id in plan.sources}
                attempt_missing_source_ids = expected_source_ids - actual_source_ids
                if not attempt_missing_source_ids:
                    return

                failure_detail = f"missing segments: {sorted(attempt_missing_source_ids)}"

            if attempt == max_attempts:
                message = f"{self.name} force merge failed after {max_attempts} attempts; {failure_detail}"
                raise RuntimeError(message)

            log.info(f"{self.name} force merge attempt {attempt}/{max_attempts} {failure_detail}; retrying...")
            time.sleep(MILVUS_FORCE_MERGE_RETRY_INTERVAL_SECONDS)

    def _optimize(self):
        log.info(f"{self.name} optimizing before search")
        try:
            self.client.flush(self.collection_name)

            if self.case_config.is_gpu_index:
                log.debug("skip force merge compaction for gpu index type.")
            else:
                try:
                    self._wait_for_compaction_ready()
                    compaction_id = self.client.compact(self.collection_name)
                    if compaction_id > 0:
                        self._wait_for_compaction(compaction_id)
                    self._force_merge()
                    log.info(f"{self.name} force merge compaction completed.")
                except Exception as e:
                    log.warning(f"{self.name} compact or list segments error: {e}")
                    if getattr(getattr(e, "code", None), "name", None) == "PERMISSION_DENIED":
                        log.warning("Skip compact due to list segments or compact permission denied.")
                    else:
                        raise e from None

            # wait for index no matter what
            self._wait_for_index()
            self.client.refresh_load(self.collection_name)
        except Exception as e:
            log.warning(f"{self.name} optimize error: {e}")
            raise e from None

    def optimize(self, data_size: int | None = None):
        assert self.client, "Please call self.init() before"
        self._optimize()

    def need_normalize_cosine(self) -> bool:
        """Wheather this database need to normalize dataset to support COSINE"""
        if self.case_config.is_gpu_index:
            log.info("current gpu_index only supports IP / L2, cosine dataset need normalize.")
            return True
        if getattr(self.case_config, "cosine_via_ip", False):
            log.info("cosine_via_ip: vectors are L2-normalised by the client and searched with metric IP.")
            return True

        return False

    def _to_field_vector(self, v):
        """INT8_VECTOR fields need int8 numpy arrays, BFLOAT16 fields round-to-nearest-even bytes; every other field type takes the float list unchanged."""
        dtype = getattr(self.case_config, "vector_dtype", "FLOAT32")
        if dtype == "BFLOAT16" and not MILVUS_BF16_SERVER_CONVERT:
            return _float32_to_bf16_bytes(v)
        if dtype != "INT8":
            return v
        max_abs = getattr(self.case_config, "int8_max_abs", None)
        if not max_abs:
            msg = "vector_dtype INT8 needs int8_max_abs (largest |component| of the dataset), e.g. --int8-max-abs 5.5046"
            raise ValueError(msg)
        return np.clip(np.rint(np.asarray(v, dtype=np.float32) * (127.0 / max_abs)), -127, 127).astype(np.int8)

    def insert_embeddings(
        self,
        embeddings: Iterable[list[float]],
        metadata: list[int],
        labels_data: list[str] | None = None,
        tenant_labels_data: list[str] | None = None,
        **kwargs,
    ) -> tuple[int, Exception]:
        """Insert embeddings into Milvus. should call self.init() first"""
        assert self.client is not None
        assert len(embeddings) == len(metadata)
        insert_count = 0
        try:
            for batch_start_offset in range(0, len(embeddings), self.batch_size):
                batch_end_offset = min(batch_start_offset + self.batch_size, len(embeddings))
                batch_data = []
                for i in range(batch_start_offset, batch_end_offset):
                    row = {
                        self._primary_field: metadata[i],
                        self._scalar_id_field: metadata[i],
                        self._vector_field: self._to_field_vector(embeddings[i]),
                    }
                    if tenant_labels_data is not None:
                        row[self._multitenant_partition_key_field] = tenant_labels_data[i]
                    if self.with_scalar_labels:
                        row[self._scalar_payload_label_field] = labels_data[i]
                    batch_data.append(row)
                res = self.client.insert(self.collection_name, batch_data)
                insert_count += res["insert_count"]
        except MilvusException as e:
            log.info(f"Failed to insert data: {e}")
            return insert_count, e
        return insert_count, None

    def prepare_filter(self, filters: Filter):
        if filters.type == FilterOp.NonFilter:
            self.expr = ""
        elif filters.type == FilterOp.NumGE:
            self.expr = f"{self._scalar_id_field} >= {filters.int_value}"
        elif filters.type == FilterOp.StrEqual:
            self.expr = f"{self._scalar_payload_label_field} == '{filters.label_value}'"
        else:
            msg = f"Not support Filter for Milvus - {filters}"
            raise ValueError(msg)

    def supports_payload_profile(self, payload_profile: PayloadProfile) -> bool:
        return payload_profile in {
            PayloadProfile.IDS_ONLY,
            PayloadProfile.VECTOR,
            PayloadProfile.SCALAR_LABEL,
        }

    def poll_insert_readiness(self, expected_count: int) -> dict:
        assert self.client is not None
        self.client.flush(self.collection_name)
        stats = self.client.get_collection_stats(self.collection_name)
        count = int(stats.get("row_count", stats.get("num_entities", 0)))
        progress = self.client.describe_index(self.collection_name, self._vector_index_name)
        return {
            "fully_searchable": count >= expected_count,
            "fully_indexed": progress.get("pending_index_rows", -1) == 0,
            "additional_parameters": {},
        }

    def search_embedding(
        self,
        query: list[float],
        k: int = 100,
        timeout: int | None = None,
        payload_profile: PayloadProfile = PayloadProfile.IDS_ONLY,
        tenant: str | None = None,
    ) -> list[int]:
        """Perform a search on a query embedding and return results."""
        assert self.client is not None

        output_fields = None
        if payload_profile == PayloadProfile.VECTOR:
            output_fields = [self._vector_field]
        elif payload_profile == PayloadProfile.SCALAR_LABEL:
            output_fields = [getattr(self, "_scalar_payload_label_field", self._scalar_label_field)]

        expr = self.expr
        if tenant is not None:
            tenant_field = getattr(self, "_multitenant_partition_key_field", self._scalar_label_field)
            tenant_expr = f"{tenant_field} == '{tenant}'"
            expr = tenant_expr if not expr else f"({expr}) and ({tenant_expr})"

        search_kwargs = {
            "collection_name": self.collection_name,
            "data": [self._to_field_vector(query)],
            "anns_field": self._vector_field,
            "search_params": (
                {**self.case_config.search_param(), "hints": "iterative_filter"}
                if getattr(self.case_config, "iterative_filter", False) and expr
                else self.case_config.search_param()
            ),
            "limit": k,
            "filter": expr,
            "output_fields": output_fields,
        }
        res = self.client.search(**search_kwargs)

        return [result[self._primary_field] for result in res[0]]
