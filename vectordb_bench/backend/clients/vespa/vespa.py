import datetime
import logging
import io
import math
import os
import re
import xml.etree.ElementTree as ET
import zipfile
from collections.abc import Generator
from contextlib import contextmanager

import numpy as np
from vespa import application

from vectordb_bench.backend.filter import Filter, FilterOp

from ..api import VectorDB
from . import util
from .config import VespaHNSWConfig

log = logging.getLogger(__name__)


class Vespa(VectorDB):
    supported_filter_types: list[FilterOp] = [
        FilterOp.NonFilter,
        FilterOp.NumGE,
        FilterOp.StrEqual,
    ]

    def __init__(
        self,
        dim: int,
        db_config: dict[str, str],
        db_case_config: VespaHNSWConfig | None = None,
        collection_name: str = "VectorDBBenchCollection",
        drop_old: bool = False,
        with_scalar_labels: bool = False,
        **kwargs,
    ) -> None:
        self.dim = dim
        # label-filter cases: the schema gets a "label" string attribute (fast-search) and every document its label
        self.with_scalar_labels = with_scalar_labels
        self.filter_clause = ""
        self.db_config = db_config
        self.case_config = db_case_config or VespaHNSWConfig()
        # Vespa schema / document-type names must look like identifiers.
        if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", collection_name or ""):
            msg = f"invalid Vespa schema name {collection_name!r}: use letters, digits and underscores, starting with a letter"
            raise ValueError(msg)
        self.schema_name = collection_name
        # VectorDBBench's insert checkpoint (insert_checkpoint_<collection_name>.json) is keyed by this attribute; without it
        # every Vespa load shared "unknown_index" and a stale checkpoint made a fresh load skip vectors
        self.collection_name = collection_name
        # Pooled query session; opened per process in init(), see the note there.
        self.sync = None

        client = self.deploy_http()
        client.wait_for_application_up()

        if drop_old:
            try:
                client.delete_all_docs("vectordbbench_content", self.schema_name)
            except Exception:
                drop_old = False
                log.exception(f"Vespa client drop_old schema: {self.schema_name}")

    @contextmanager
    def init(self) -> Generator[None, None, None]:
        """create and destory connections to database.
        Why contextmanager:

            In multiprocessing search tasks, vectordbbench might init
            totally hundreds of thousands of connections with DB server.

            Too many connections may drain local FDs or server connection resources.
            If the DB client doesn't have `close()` method, just set the object to None.

        Examples:
            >>> with self.init():
            >>>     self.insert_embeddings()
        """
        self.client = application.Vespa(self.db_config["url"], port=self.db_config["port"])
        # Vespa.query() wraps every single call in its own short-lived VespaSync
        # ("Use one connection as this is a single query"), so searching through it
        # opens and closes a TCP connection per query. At benchmark rates that
        # exhausts the client's ephemeral ports -- the sockets pile up in TIME_WAIT
        # -- and the measurement becomes connection setup rather than Vespa. Hold
        # one pooled session open for the life of the process instead; feeding
        # already pools internally, so only search needs this.
        with self.client.syncio(connections=10) as sync:
            self.sync = sync
            yield
            self.sync = None
        self.client = None

    def prepare_filter(self, filters: Filter):
        """VectorDBBench filters: NumGE = id >= int_value (inclusive), StrEqual = label == label_value.
        Vespa evaluates the filter together with nearestNeighbor (pre-filtering via its global filter)."""
        if filters.type == FilterOp.NonFilter:
            self.filter_clause = ""
        elif filters.type == FilterOp.NumGE:
            self.filter_clause = f" and id >= {int(filters.int_value)}"
        elif filters.type == FilterOp.StrEqual:
            value = str(filters.label_value).replace("\\", "\\\\").replace('"', '\\"')
            self.filter_clause = f' and label contains "{value}"'
        else:
            msg = f"Not support Filter for Vespa - {filters}"
            raise ValueError(msg)

    def need_normalize_cosine(self) -> bool:
        """Wheather this database need to normalize dataset to support COSINE"""
        return False

    def _quantize_int8(self, vectors: list) -> list:
        """Map float vectors onto the int8 grid using the corpus-derived scale.

        Applied identically to documents and queries, since a cosine comparison
        is only meaningful when both sides live in the same space. Rounds rather
        than truncates, and clamps as a backstop so a component larger than the
        measured maximum saturates at +-127 instead of wrapping to the opposite
        sign.
        """
        scaled = np.asarray(vectors, dtype=np.float32) * self.case_config.int8_scale
        return np.clip(np.rint(scaled), -127, 127).astype(np.int8).tolist()

    def insert_embeddings(
        self,
        embeddings: list[list[float]],
        metadata: list[int],
        labels_data: list[str] | None = None,
        **kwargs,
    ) -> tuple[int, Exception | None]:
        """Insert the embeddings to the vector database. The default number of embeddings for
        each insert_embeddings is 5000.

        Args:
            embeddings(list[list[float]]): list of embedding to add to the vector database.
            metadatas(list[int]): metadata associated with the embeddings, for filtering.
            **kwargs(Any): vector database specific parameters.

        Returns:
            int: inserted data count
        """
        assert self.client is not None

        if self.case_config.quantization_type == "int8":
            embeddings = self._quantize_int8(embeddings)

        if self.with_scalar_labels and labels_data is not None:
            data = (
                {"id": str(i), "fields": {"id": i, "embedding": e, "label": lab}}
                for i, e, lab in zip(metadata, embeddings, labels_data, strict=True)
            )
        else:
            data = ({"id": str(i), "fields": {"id": i, "embedding": e}} for i, e in zip(metadata, embeddings, strict=True))
        # pyvespa drops rejected documents silently (e.g. 507 when Vespa blocks feeding at its disk/memory limit),
        # so collect the failures and fail the insert instead of reporting a complete load.
        failed: list[str] = []

        def _check(response, doc_id):
            if not response.is_successful():
                failed.append(f"{doc_id}: {response.status_code} {str(response.get_json())[:200]}")

        self.client.feed_iterable(data, self.schema_name, callback=_check)
        if failed:
            return len(embeddings) - len(failed), RuntimeError(f"Vespa rejected {len(failed)} documents, first: {failed[0]}")
        return len(embeddings), None

    def search_embedding(
        self,
        query: list[float],
        k: int = 100,
        **kwargs,
    ) -> list[int]:
        """Get k most similar embeddings to query vector (filter from prepare_filter()).

        Args:
            query(list[float]): query embedding to look up documents similar to.
            k(int): Number of most similar embeddings to return. Defaults to 100.

        Returns:
            list[int]: list of k most similar embeddings IDs to the query embedding.
        """
        assert self.sync is not None

        ef = self.case_config.ef
        extra_ef = max(0, ef - k)
        # Only the binary mode indexes a separate derived field; bfloat16 and int8
        # change the cell type of `embedding` itself.
        embedding_field = "embedding_binary" if self.case_config.quantization_type == "binary" else "embedding"

        yql = (
            f"select id from {self.schema_name} where "
            f"{{targetHits: {k}, hnsw.exploreAdditionalHits: {extra_ef}}}"
            f"nearestNeighbor({embedding_field}, query_embedding)"
        )

        yql += self.filter_clause

        if self.case_config.quantization_type == "binary":
            query_embedding = util.binarize_tensor(query)
        elif self.case_config.quantization_type == "int8":
            query_embedding = self._quantize_int8(query)
        else:
            query_embedding = query

        ranking = self.case_config.quantization_type

        # `hits` defaults to 10 in Vespa, which would cap recall whenever k > 10.
        # Goes through the pooled session from init(), not self.client.query().
        result = self.sync.query(
            {
                "yql": yql,
                "hits": k,
                "input.query(query_embedding)": query_embedding,
                "ranking": ranking,
                **self.case_config.query_tuning(),
                # VESPA_QUERY_TIMEOUT (e.g. "30s"): Vespa per-query timeout (unset = Vespa default); wide range filters at 10M
                # can need longer. It only stops slow queries from being cut off; it does not change the search itself.
                **({"timeout": os.environ["VESPA_QUERY_TIMEOUT"]} if os.environ.get("VESPA_QUERY_TIMEOUT") else {}),
            }
        )
        root = result.get_json()["root"]
        if "errors" in root:
            msg = f"Vespa query error: {root['errors']}"
            raise RuntimeError(msg)
        return [child["fields"]["id"] for child in root.get("children", [])]

    def optimize(self, data_size: int | None = None):
        """optimize will be called between insertion and search in performance cases.

        Should be blocked until the vectorDB is ready to be tested on
        heavy performance cases.

        Time(insert the dataset) + Time(optimize) will be recorded as "load_duration" metric
        Optimize's execution time is limited, the limited time is based on cases.
        """

    @property
    def application_package(self):
        if getattr(self, "_application_package", None) is None:
            self._application_package = self._create_application_package()
        return self._application_package

    def _create_application_package(self):
        from vespa.package import (
            HNSW,
            ApplicationPackage,
            Document,
            Field,
            QueryField,
            QueryProfile,
            RankProfile,
            Schema,
            Validation,
            ValidationID,
        )

        # binary keeps a float source field; the binarize/pack_bits pipeline below
        # derives the packed int8 field from it.
        tensor_type = {
            "none": "float",
            "binary": "float",
            "bfloat16": "bfloat16",
            "int8": "int8",
        }[self.case_config.quantization_type]

        # filter runs (label field on): fast-search gives the int filter (id >= v) a sorted dictionary instead of a scan
        # of every document, like the indexes the other DBs have on that field. The filter result is the same.
        filtering = self.with_scalar_labels or self.case_config.label_field
        fields = [
            Field(
                "id",
                "int",
                indexing=["summary", "attribute"],
                **({"attribute": ["fast-search"]} if filtering else {}),
            ),
            Field(
                "embedding",
                f"tensor<{tensor_type}>(x[{self.dim}])",
                indexing=["summary", "attribute", "index"],
                ann=HNSW(**self.case_config.index_param()),
            ),
        ]

        if self.with_scalar_labels or self.case_config.label_field:
            # exact-match label filter; fast-search builds a dictionary so the filter is not a full attribute scan
            fields.append(Field("label", "string", indexing=["summary", "attribute"], attribute=["fast-search"]))

        if self.case_config.quantization_type == "binary":
            fields.append(
                Field(
                    "embedding_binary",
                    f"tensor<int8>(x[{math.ceil(self.dim / 8)}])",
                    indexing=[
                        "input embedding",
                        # convert 32 bit float to 1 bit
                        "binarize",
                        # pack 8 bits into one int8
                        "pack_bits",
                        "summary",
                        "attribute",
                        "index",
                    ],
                    ann=HNSW(**{**self.case_config.index_param(), "distance_metric": "hamming"}),
                    is_document_field=False,
                )
            )

        tomorrow = datetime.date.today() + datetime.timedelta(days=1)

        return ApplicationPackage(
            "vectordbbench",
            [
                Schema(
                    self.schema_name,
                    Document(
                        fields,
                    ),
                    rank_profiles=[
                        RankProfile(
                            name="none",
                            first_phase="closeness(field, embedding)",
                            inherits="default",
                            inputs=[("query(query_embedding)", f"tensor<float>(x[{self.dim}])")],
                        ),
                        RankProfile(
                            name="binary",
                            # the packed field only exists in binary schemas; other schemas keep this (unused) profile valid
                            first_phase=(
                                "closeness(field, embedding_binary)"
                                if self.case_config.quantization_type == "binary"
                                else "closeness(field, embedding)"
                            ),
                            inherits="default",
                            inputs=[("query(query_embedding)", f"tensor<int8>(x[{math.ceil(self.dim / 8)}])")],
                        ),
                        RankProfile(
                            name="bfloat16",
                            first_phase="closeness(field, embedding)",
                            inherits="default",
                            inputs=[("query(query_embedding)", f"tensor<bfloat16>(x[{self.dim}])")],
                        ),
                        RankProfile(
                            name="int8",
                            first_phase="closeness(field, embedding)",
                            inherits="default",
                            inputs=[("query(query_embedding)", f"tensor<int8>(x[{self.dim}])")],
                        ),
                    ],
                )
            ],
            # Vespa caps `hits` at 400 by default, below the k used by some cases.
            query_profile=QueryProfile(fields=[QueryField(name="maxHits", value=10000)]),
            validations=[
                Validation(ValidationID.tensorTypeChange, until=tomorrow),
                Validation(ValidationID.fieldTypeChange, until=tomorrow),
            ],
        )

    _CONTENT_CLUSTER = "vectordbbench_content"
    _APP_PATH = "/application/v2/tenant/default/application/default/environment/prod/region/default/instance/default/content/"

    def _existing_benchmark_schemas(self) -> dict[str, str]:
        """Schemas of OTHER benchmark collections that are already deployed (name -> .sd text).

        A Vespa deployment replaces the whole application, so a new collection would otherwise drop the existing
        ones. Only document types of our own content cluster are carried over; any other application is left alone.
        Any problem here is non-fatal: we fall back to deploying just our own schema (the previous behaviour).
        """
        import requests

        base = f'{self.db_config["url"]}:{self.db_config.get("config_port", 19071)}' + self._APP_PATH
        found: dict[str, str] = {}
        try:
            r = requests.get(base + "services.xml", timeout=10)
            if r.status_code != 200:
                return found
            for content in ET.fromstring(r.text).iter("content"):
                if content.get("id") != self._CONTENT_CLUSTER:
                    continue
                for doc in content.iter("document"):
                    name = doc.get("type")
                    if not name or name == self.schema_name:
                        continue
                    sd = requests.get(f"{base}schemas/{name}.sd", timeout=10)
                    if sd.status_code == 200:
                        found[name] = sd.text
        except Exception:
            log.warning("Could not read the deployed Vespa application; deploying only schema %s", self.schema_name, exc_info=True)
            return {}
        return found

    @staticmethod
    def _with_resource_limits(package: io.BytesIO) -> io.BytesIO:
        """VESPA_DISK_LIMIT (e.g. 0.9): disk share at which Vespa blocks feeding (default 0.75-0.8). Only for large
        loads on a shared disk; it does not change indexing or search."""
        disk = os.environ.get("VESPA_DISK_LIMIT")
        if not disk:
            return package
        tuning = (f"        <tuning>\n            <resource-limits>\n                <disk>{float(disk)}</disk>\n"
                  f"            </resource-limits>\n        </tuning>\n    </content>")
        out = io.BytesIO()
        with zipfile.ZipFile(io.BytesIO(package.getvalue())) as zin, zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as zout:
            for item in zin.infolist():
                data = zin.read(item.filename)
                if item.filename == "services.xml":
                    data = data.decode().replace("    </content>", tuning, 1).encode()
                zout.writestr(item, data)
        out.seek(0)
        log.info(f"Vespa feed block disk limit set to {disk}")
        return out

    def _package_with_existing_schemas(self) -> io.BytesIO:
        """Our application package plus the schemas of other benchmark collections already on the server."""
        package = self._with_resource_limits(self.application_package.to_zip())
        others = self._existing_benchmark_schemas()
        if not others:
            return package
        log.info(f"Keeping existing Vespa schemas in the new deployment: {sorted(others)}")
        out = io.BytesIO()
        with zipfile.ZipFile(io.BytesIO(package.getvalue())) as zin, zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as zout:
            for item in zin.infolist():
                data = zin.read(item.filename)
                if item.filename == "services.xml":
                    extra = "".join(f'            <document type="{n}" mode="index"></document>\n' for n in others)
                    data = data.decode().replace("        </documents>", extra + "        </documents>", 1).encode()
                zout.writestr(item, data)
            for name, sd in others.items():
                zout.writestr(f"schemas/{name}.sd", sd)
        out.seek(0)
        return out

    def _wait_until_deployed(self, timeout_s: int = 600) -> None:
        """Block until the new deployment is live and this schema can be fed and queried.

        prepareandactivate returns as soon as the config is activated, but the content and container nodes pick it
        up asynchronously. On a server that is already running, feeding or querying a NEW schema in that window
        fails ("Could not resolve source ref"); pyvespa's feed reports such failures only to a callback, so documents
        would be lost silently. Wait for (1) all services to converge on the new config generation and (2) the
        schema to answer a query.
        """
        timeout_s = int(os.environ.get("VESPA_DEPLOY_TIMEOUT_S", timeout_s))  # restart with a large collection
        import time

        import requests

        conf = f'{self.db_config["url"]}:{self.db_config.get("config_port", 19071)}' + self._APP_PATH.replace("content/", "serviceconverge")
        query = f'{self.db_config["url"]}:{self.db_config["port"]}/search/'
        deadline = time.time() + timeout_s
        converged = queryable = False
        while time.time() < deadline:
            try:
                if not converged:
                    converged = bool(requests.get(conf, timeout=10).json().get("converged"))
                if converged:
                    r = requests.get(query, params={"yql": f"select id from {self.schema_name} where true", "hits": 0}, timeout=10)
                    queryable = r.status_code == 200 and "errors" not in r.json().get("root", {})
                    if queryable:
                        log.info(f"Vespa deployment converged and schema {self.schema_name} is queryable")
                        return
            except Exception as e:  # services restarting
                log.debug(f"waiting for Vespa deployment: {e}")
            time.sleep(2)
        msg = f"Vespa deployment did not become ready within {timeout_s}s (converged={converged}, queryable={queryable})"
        raise RuntimeError(msg)

    def deploy_http(self) -> application.Vespa:
        """
        Deploy a Vespa application package via HTTP REST API.

        Returns:
            application.Vespa: The deployed Vespa application instance
        """
        import requests

        url = f'{self.db_config["url"]}:{self.db_config.get("config_port", 19071)}/application/v2/tenant/default/prepareandactivate'
        package_data = self._package_with_existing_schemas()
        headers = {"Content-Type": "application/zip"}

        try:
            response = requests.post(url=url, data=package_data, headers=headers, timeout=10)

            response.raise_for_status()
            result = response.json()
            self._wait_until_deployed()
            return application.Vespa(
                url=self.db_config["url"],
                port=self.db_config["port"],
                deployment_message=result.get("message"),
                application_package=self.application_package,
            )

        except requests.exceptions.RequestException as e:
            error_msg = f"Failed to deploy Vespa application: {e!s}"
            if hasattr(e, "response") and e.response is not None:
                error_msg += f" - Response: {e.response.text}"
            raise RuntimeError(error_msg) from e
