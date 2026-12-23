import copy
import itertools
import json
import math
import os
import random
import re
import threading
import time
from collections import defaultdict
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor, as_completed
from concurrent.futures import TimeoutError as FuturesTimeoutError
from dataclasses import dataclass, field, replace
from enum import Enum
from typing import (
    Any,
    Callable,
    Literal,
    Optional,
    Protocol,
    Union,
    runtime_checkable,
)
from urllib.parse import urlparse

import numpy as np
import requests
import yaml
from celery import group
from requests_toolbelt.adapters import socket_options

from logger import logger
from perfrunner.helpers import local
from perfrunner.helpers.cbmonitor import timeit, with_stats
from perfrunner.helpers.metrics import estimate_lid, per_query_recall
from perfrunner.helpers.misc import (
    get_azure_storage_account_key,
    get_cloud_storage_bucket_stats,
    parse_duration_to_secs,
    pretty_dict,
    remove_nulls,
    run_aws_cli_command,
)
from perfrunner.helpers.rest import (
    ANALYTICS_PORT,
    ANALYTICS_PORT_SSL,
    FTS_PORT,
    FTS_PORT_SSL,
    QUERY_PORT,
    QUERY_PORT_SSL,
)
from perfrunner.helpers.server import ServerInfoManager
from perfrunner.helpers.worker import (
    ch2_load,
    custom_analytics_query_task,
    tpcds_initial_data_load_task,
)
from perfrunner.remote.api import cd, get, run, settings
from perfrunner.settings import (
    CH2,
    AnalyticsCBOSampleMethod,
    AnalyticsCBOSampleSize,
    AnalyticsExternalFileFormat,
    AnalyticsExternalTableFormat,
    CH2ConnectionSettings,
    ColumnarSettings,
    ColumnarVectorSettings,
    TestConfig,
)
from perfrunner.tests import PerfTest
from perfrunner.tests.rebalance import (
    CapellaRebalanceKVTest,
    CapellaRebalanceTest,
    DynamicServiceRebalanceTest,
    RebalanceTest,
)
from perfrunner.tests.xdcr import SrcTargetIterator
from perfrunner.workloads.analytics.bigfun.driver import bigfun
from perfrunner.workloads.analytics.bigfun.query_gen import Query
from perfrunner.workloads.analytics.custom.driver import (
    DEFAULT_REQUEST_TIMEOUT_SECS,
    compute_ratios,
    expand_query_configs,
    reduce_timings_to_kpis,
    split_query_conf,
    validate_ratios,
)
from perfrunner.workloads.analytics.tpcdsfun.driver import tpcds

QueryLatencyPair = tuple[Query, int]


class DatasetType(Enum):
    REMOTE = "remote"
    STANDALONE = "standalone"
    EXTERNAL = "external"
    ICEBERG = "iceberg"
    KAFKA = "kafka"

    def is_streaming(self) -> bool:
        return self in [DatasetType.REMOTE, DatasetType.KAFKA]

    def needs_ingest(self) -> bool:
        return self.is_streaming() or self is DatasetType.STANDALONE


def sqlpp_escape(
    identifiers: Union[str, list[str]], delimiter: Optional[str] = "."
) -> Union[str, tuple[str, ...]]:
    """Return identifier(s) escaped with backticks for use in SQL++ queries.

    If provided, `delimiter` characters are treated as bucket/scope/collection separators.
    """
    if str_identifier := isinstance(identifiers, str):
        identifiers = [identifiers]

    result = tuple(
        (delimiter or "").join(f"`{i.strip('`')}`" for i in identifier.split(delimiter or None))
        for identifier in identifiers
    )
    return result[0] if str_identifier else result


@runtime_checkable
class ClusterLinkOps(Protocol):
    """The cluster-side operations LinkManager needs to realize analytics links.

    This is the narrow, explicit contract for the operations that actually touch
    the cluster (REST calls, SQL++ statements, credentials).
    """

    def create_remote_link(self, link: "RemoteLink") -> None: ...

    def create_kafka_link(self, link: "KafkaLink") -> None: ...

    def create_external_link(self, link: "ExternalLink") -> None: ...

    def connect_link(self, link_name: str) -> None: ...

    def disconnect_link(self, link_name: str) -> None: ...


@dataclass(frozen=True)
class Link:
    """A first-class analytics link.

    A pure value object: it knows its identity, type and how to describe its own
    creation (via an injected ClusterLinkOps), but performs no cluster access
    itself.
    """

    name: str

    @property
    def dataset_type(self) -> DatasetType:
        raise NotImplementedError("Subclasses must implement this property")

    def is_streaming(self) -> bool:
        return self.dataset_type.is_streaming()

    def disconnect_after_create(self) -> bool:
        # Streaming links auto-connect on creation, so they are disconnected right
        # after so that ingest can connect them explicitly and in a controlled order.
        # Non-streaming (external) links have no connection lifecycle.
        return self.is_streaming()

    def create(self, ops: ClusterLinkOps) -> None:
        raise NotImplementedError("Subclasses must implement this method")


@dataclass(frozen=True)
class RemoteLink(Link):
    @property
    def dataset_type(self) -> DatasetType:
        return DatasetType.REMOTE

    def create(self, ops: ClusterLinkOps) -> None:
        # "Local" is the built-in link and must never be (re)created.
        if self.name != "Local":
            ops.create_remote_link(self)


@dataclass(frozen=True)
class KafkaLink(Link):
    link_source: str
    # Optional: source types added in future (i.e. non-MongoDB) won't have a Mongo URI.
    mongodb_uri: Optional[str] = None

    @property
    def dataset_type(self) -> DatasetType:
        return DatasetType.KAFKA

    def create(self, ops: ClusterLinkOps) -> None:
        ops.create_kafka_link(self)


@dataclass(frozen=True)
class ExternalLink(Link):
    # EXTERNAL, STANDALONE and ICEBERG datasets all use an external link.
    link_type: str
    # Optional: only the s3 link type requires a region (enforced in __post_init__).
    region: Optional[str] = None
    # Optional: only used by the azureblob link type.
    azure_storage_account: Optional[str] = None

    def __post_init__(self):
        if self.link_type == "s3":
            assert self.region, "s3 external link requires a region"
        if self.link_type == "azureblob":
            assert self.azure_storage_account, (
                "azureblob external link requires an Azure storage account"
            )

    @property
    def dataset_type(self) -> DatasetType:
        return DatasetType.EXTERNAL

    def create(self, ops: ClusterLinkOps) -> None:
        ops.create_external_link(self)


@dataclass(frozen=True)
class BaseDatasetDef:
    name: str

    def create_primary_idx_statement(self) -> str:
        return f"CREATE PRIMARY INDEX ON {sqlpp_escape(self.name)}"

    def drop_primary_idx_statement(self) -> str:
        return f"DROP INDEX {self.name}.primary_idx_{self.name}"

    def analyze_statement(
        self,
        sample_size: AnalyticsCBOSampleSize,
        sample_seed: int,
        sample_method: AnalyticsCBOSampleMethod,
    ) -> str:
        with_clause_options = {"sample-seed": sample_seed}
        if sample_size is not AnalyticsCBOSampleSize.DEFAULT:
            with_clause_options["sample"] = sample_size.value
        if sample_method is not AnalyticsCBOSampleMethod.DEFAULT:
            with_clause_options["sample-method"] = sample_method.value
        return (
            f"ANALYZE ANALYTICS COLLECTION {sqlpp_escape(self.name)} "
            f"WITH {json.dumps(with_clause_options)}"
        )

    def get_type(self) -> DatasetType:
        raise NotImplementedError("Subclasses must implement this method")

    def is_streaming(self) -> bool:
        return self.get_type().is_streaming()

    def needs_ingest(self) -> bool:
        return self.get_type().needs_ingest()

    def create_statement(self) -> str:
        raise NotImplementedError("Subclasses must implement this method")


@dataclass(frozen=True)
class RemoteDatasetDef(BaseDatasetDef):
    source_bucket: str
    source_scope: str
    source_collection: str
    link: RemoteLink
    storage_format: Optional[str] = None
    where_clause: Optional[str] = None
    transform_func: Optional[str] = None

    @property
    def link_name(self) -> str:
        return self.link.name

    def get_type(self) -> DatasetType:
        return DatasetType.REMOTE

    @property
    def fully_qualified_source(self) -> str:
        return f"{self.source_bucket}.{self.source_scope}.{self.source_collection}"

    @property
    def with_clause_options(self) -> dict[str, Any]:
        options = {}
        if self.storage_format:
            options["storage-format"] = {"format": self.storage_format}
        return options

    def create_statement(self) -> str:
        name, source, link_name = sqlpp_escape(
            [self.name, self.fully_qualified_source, self.link_name]
        )

        with_clause = ""
        if opts := self.with_clause_options:
            with_clause = f" WITH {json.dumps(opts)}"

        # these shouldn't both be defined, but if they are then 'where' takes precedence.
        where_clause = f" WHERE {self.where_clause}" if self.where_clause else ""
        transform_clause = (
            f" APPLY FUNCTION {sqlpp_escape(self.transform_func)}" if self.transform_func else ""
        )

        return f"CREATE DATASET {name}{with_clause} ON {source} AT {link_name}" + (
            where_clause or transform_clause
        )


@dataclass(frozen=True)
class KafkaDatasetDef(BaseDatasetDef):
    source_topics: list[str]
    link: KafkaLink
    primary_key_field_names: list[str]
    primary_key_field_types: list[str]
    storage_format: Optional[str] = None
    where_clause: Optional[str] = None
    transform_func: Optional[str] = None

    def __post_init__(self):
        assert len(self.primary_key_field_names) == len(self.primary_key_field_types)

    @property
    def link_name(self) -> str:
        return self.link.name

    def get_type(self) -> DatasetType:
        return DatasetType.KAFKA

    @property
    def with_clause_options(self) -> dict[str, Any]:
        options = {}
        if self.storage_format:
            options["storage-format"] = {"format": self.storage_format}
        return options

    def create_statement(self) -> str:
        name, link_name = sqlpp_escape([self.name, self.link_name])
        topics = sqlpp_escape(self.source_topics, delimiter=None)
        pk_names = sqlpp_escape(self.primary_key_field_names)
        pk_types = sqlpp_escape(self.primary_key_field_types)

        field_list = [f"{name}: {t}" for name, t in zip(pk_names, pk_types)]

        with_clause = ""
        if opts := self.with_clause_options:
            with_clause = f" WITH {json.dumps(opts)}"

        # these shouldn't both be defined, but if they are then 'where' takes precedence.
        where_clause = f" WHERE {self.where_clause}" if self.where_clause else ""
        transform_clause = (
            f" APPLY FUNCTION {sqlpp_escape(self.transform_func)}" if self.transform_func else ""
        )

        return (
            f"CREATE DATASET {name}{with_clause} PRIMARY KEY ({', '.join(field_list)}) ON "
            f"{', '.join(topics)} AT {link_name}{where_clause or transform_clause}"
        )


@dataclass(frozen=True)
class StandaloneDatasetDef(BaseDatasetDef):
    primary_key_field_names: list[str]
    primary_key_field_types: list[str]
    storage_format: Optional[str] = None
    obj_store_name: Optional[str] = None
    link: Optional[ExternalLink] = None
    object_store_path: Optional[str] = None
    # Derived datasets are created from a query once its sources have synced, not ingested
    query: Optional[str] = None
    expected_items: Optional[int] = None
    # Per-dataset include globs: datasets sharing one prefix differ only by filename.
    file_include: Optional[list[str]] = None

    def __post_init__(self):
        assert len(self.primary_key_field_names) == len(self.primary_key_field_types)

    @property
    def link_name(self) -> Optional[str]:
        return self.link.name if self.link else None

    @property
    def is_derived(self) -> bool:
        return self.query is not None

    def get_type(self) -> DatasetType:
        return DatasetType.STANDALONE

    def needs_ingest(self) -> bool:
        return not self.is_derived

    @property
    def with_clause_options(self) -> dict[str, Any]:
        options = {}
        if self.storage_format:
            options["storage-format"] = {"format": self.storage_format}
        return options

    def create_statement(self) -> str:
        name = sqlpp_escape(self.name)
        pk_names = sqlpp_escape(self.primary_key_field_names)
        pk_types = sqlpp_escape(self.primary_key_field_types)

        field_list = [f"{name}: {t}" for name, t in zip(pk_names, pk_types)]
        autogenerate_pk = (
            len(self.primary_key_field_types) == 1
            and self.primary_key_field_types[0].lower() == "uuid"
        )
        field_list_str = f"({', '.join(field_list)})" + (
            " AUTOGENERATED" if autogenerate_pk else ""
        )

        if self.is_derived:
            return f"CREATE COLLECTION {name} PRIMARY KEY {field_list_str} AS {self.query}"

        with_clause = ""
        if opts := self.with_clause_options:
            with_clause = f" WITH {json.dumps(opts)}"

        return f"CREATE DATASET {name} PRIMARY KEY {field_list_str}{with_clause}"

    def copy_into_statement(
        self,
        obj_store_name: Optional[str] = None,
        link_name: Optional[str] = None,
        path: Optional[str] = None,
        file_format: AnalyticsExternalFileFormat = AnalyticsExternalFileFormat.DEFAULT,
        include: Optional[list[str]] = None,
    ) -> str:
        obj_store_name = obj_store_name or self.obj_store_name
        link_name = link_name or self.link_name

        assert obj_store_name is not None, (
            "obj_store_name must be specified for COPY INTO statement"
        )
        assert link_name is not None, "link_name must be specified for COPY INTO statement"

        name, obj_store_name, link_name = sqlpp_escape([self.name, obj_store_name, link_name])

        with_clause_options = {}
        if file_format is not AnalyticsExternalFileFormat.DEFAULT:
            with_clause_options["format"] = file_format.value
        if include:
            with_clause_options["include"] = include

        with_clause = ""
        if opts := with_clause_options:
            with_clause = f" WITH {json.dumps(opts)}"

        return (
            f"COPY INTO {name} FROM {obj_store_name} AT {link_name} "
            f"PATH '{path or self.object_store_path or self.name}'{with_clause}"
        )


@dataclass(frozen=True)
class ExternalDatasetDef(BaseDatasetDef):
    obj_store_name: str
    link: ExternalLink
    path: Optional[str] = None
    file_format: AnalyticsExternalFileFormat = AnalyticsExternalFileFormat.DEFAULT
    table_format: AnalyticsExternalTableFormat = AnalyticsExternalTableFormat.DEFAULT
    include: list[str] = field(default_factory=list)

    @property
    def link_name(self) -> str:
        return self.link.name

    def get_type(self) -> DatasetType:
        return DatasetType.EXTERNAL

    @property
    def with_clause_options(self) -> dict[str, Any]:
        options = {}
        if self.file_format is not AnalyticsExternalFileFormat.DEFAULT:
            options["format"] = self.file_format.value
        if self.table_format is not AnalyticsExternalTableFormat.DEFAULT:
            options["table-format"] = self.table_format.value
        if self.include:
            options["include"] = self.include
        return options

    def create_statement(self) -> str:
        name, obj_store_name, link_name = sqlpp_escape(
            [self.name, self.obj_store_name, self.link_name]
        )

        with_clause = ""
        if opts := self.with_clause_options:
            with_clause = f" WITH {json.dumps(opts)}"

        return (
            f"CREATE EXTERNAL DATASET {name} ON {obj_store_name} AT {link_name} "
            f"USING '{self.path or self.name}'{with_clause}"
        )


@dataclass(frozen=True)
class IcebergCollectionDef(BaseDatasetDef):
    catalog: str
    link: ExternalLink
    namespace: str
    table_name: str
    options: dict[str, str] = field(default_factory=dict)

    @property
    def link_name(self) -> str:
        return self.link.name

    def get_type(self) -> DatasetType:
        return DatasetType.ICEBERG

    def create_statement(self) -> str:
        name, catalog, link_name = sqlpp_escape([self.name, self.catalog, self.link_name])
        with_options = {
            "table-format": "iceberg",
            "namespace": self.namespace,
            "tableName": self.table_name,
            **self.options,
        }
        return (
            f"CREATE EXTERNAL COLLECTION {name} ON {catalog} AT {link_name} "
            f"WITH {json.dumps(with_options)}"
        )


@dataclass(frozen=True)
class UDFDef:
    name: str
    args: tuple[str, ...]
    body: Optional[str] = None
    external: Optional[tuple[str, str]] = None

    @property
    def is_python(self) -> bool:
        return self.external is not None

    @property
    def signature(self) -> str:
        return f"{sqlpp_escape(self.name)}({', '.join(self.args)})"

    def create_statement(self, library_name: str) -> str:
        if not self.is_python:
            return f"CREATE FUNCTION {self.signature} {{ {self.body} }}"

        module, entry_point = self.external
        return (
            f'CREATE ANALYTICS FUNCTION {self.signature} AS "{module}", '
            f'"{entry_point}" AT {sqlpp_escape(library_name)}'
        )


@dataclass(frozen=True)
class UDFLibrary:
    name: str
    module_dir: str


def load_udf_config(conf_file: Optional[str]) -> tuple[Optional[UDFLibrary], list[UDFDef]]:
    if not conf_file:
        return None, []

    with open(conf_file, "r") as f:
        conf = yaml.safe_load(f)

    library = UDFLibrary(**conf["library"]) if conf.get("library") else None
    udfs = []
    for f in conf.get("functions", []):
        if ("body" in f) == ("external" in f):
            raise ValueError(f"UDF {f['name']} needs exactly one of body and external")
        udfs.append(
            UDFDef(
                name=f["name"],
                args=tuple(f["args"]),
                body=f.get("body"),
                external=tuple(f["external"]) if f.get("external") else None,
            )
        )

    if library is None and (python := [u.name for u in udfs if u.is_python]):
        raise ValueError(f"Python UDFs {python} in {conf_file} need a library section")
    return library, udfs


@dataclass(frozen=True)
class IndexDef:
    name: str
    collection: str
    elements: tuple[str]  # index fields or array index elements

    # "INCLUDE", "EXCLUDE" or None to omit.
    # Determines whether missing or null values are included in the index.
    unknown_modifier: Optional[str] = None

    def create_statement(self) -> str:
        name, collection = sqlpp_escape([self.name, self.collection])
        unknown = ""
        if self.unknown_modifier:
            unknown = f" {self.unknown_modifier} UNKNOWN KEY"
        return f"CREATE INDEX {name} ON {collection}({', '.join(self.elements)}){unknown}"


@dataclass
class VectorIndexDef:
    name: str
    collection: str
    vector_field: str
    dimension: int
    similarity: str
    train_list_fraction: float
    include_fields: tuple[str, ...] = ()
    quantization: Optional[str] = None
    num_clusters: Optional[int] = None
    # Unseeded, each build trains on a different sample and recall varies run to run.
    seed: Optional[int] = None
    cross_pollination_m: Optional[int] = None
    rng_factor: Optional[float] = None
    epsilon: Optional[float] = None

    def create_statement(self) -> str:
        name, collection = sqlpp_escape([self.name, self.collection])
        include = f" INCLUDE({', '.join(self.include_fields)})" if self.include_fields else ""

        with_opts = {"dimension": self.dimension, "similarity": self.similarity}
        # num_clusters replaces train_list_fraction; the WITH clause takes only one.
        if self.num_clusters is not None:
            with_opts["num_clusters"] = self.num_clusters
        else:
            with_opts["train_list_fraction"] = self.train_list_fraction
        if self.quantization:
            with_opts["quantization"] = self.quantization
        if self.seed is not None:
            with_opts["seed"] = self.seed
        if self.cross_pollination_m is not None:
            with_opts["cross_pollination_m"] = self.cross_pollination_m
        if self.rng_factor is not None:
            with_opts["rng_factor"] = self.rng_factor
        if self.epsilon is not None:
            with_opts["epsilon"] = self.epsilon

        return (
            f"CREATE INDEX {name} ON {collection}({self.vector_field} VECTOR){include} "
            f"TYPE VTREE WITH {json.dumps(with_opts)}"
        )

    def drop_statement(self) -> str:
        name, collection = sqlpp_escape([self.name, self.collection])
        return f"DROP INDEX {collection}.{name}"


class VectorIndexRejected(Exception):
    pass


class LinkSet:
    """A queryable, de-duplicated collection of analytics links.

    Built once from the configured datasets (datasets drive which links are
    needed), then queried.
    """

    def __init__(self, links: Iterable[Link] = ()):
        self._by_name: dict[str, Link] = {}
        for link in links:
            self.add(link)

    def add(self, link: Link) -> Link:
        """Register a link, returning the existing one if the name is taken."""
        existing = self._by_name.setdefault(link.name, link)
        assert existing == link, (
            f"Conflicting configuration for link {link.name!r}: {existing} != {link}"
        )
        return existing

    def get(self, name: str) -> Optional[Link]:
        return self._by_name.get(name)

    def all(self) -> list[Link]:
        return list(self._by_name.values())

    def streaming(self) -> list[Link]:
        return [link for link in self.all() if link.is_streaming()]


class LinkManager:
    """Owns the LinkSet, tracks link connection state, and realizes links.

    All cluster access is delegated to the injected ClusterLinkOps, so the
    manager depends on that narrow contract rather than on AnalyticsTest.
    """

    def __init__(self, ops: ClusterLinkOps, links: LinkSet):
        self._ops = ops
        self.links = links
        self._connected: set[str] = set()

    def create_all(self):
        """Create every link derived from the configured datasets."""
        for link in self.links.all():
            link.create(self._ops)
            if link.disconnect_after_create():
                self.disconnect(link.name)

    def ensure(self, link: Link, *, connect: bool = False):
        """Create a link if it isn't already known, optionally connecting it.

        Used for links that aren't derived from a dataset (e.g. a COPY TO
        target) or that may or may not already exist.
        """
        if self.links.get(link.name) is None:
            self.links.add(link)
            link.create(self._ops)
        if connect:
            self.connect(link.name)

    def connect(self, name: str):
        if name in self._connected:
            return
        self._ops.connect_link(name)
        self._connected.add(name)

    def disconnect(self, name: str):
        self._ops.disconnect_link(name)
        self._connected.discard(name)

    def connect_all(self, names: Iterable[str]):
        for name in names:
            self.connect(name)

    def disconnect_all(self, names: Iterable[str]):
        for name in names:
            self.disconnect(name)

    def connect_streaming(self):
        self.connect_all(link.name for link in self.links.streaming())

    def disconnect_streaming(self):
        self.disconnect_all(link.name for link in self.links.streaming())

    def is_connected(self, name: str) -> bool:
        return name in self._connected


class DatasetConfigParser:
    """Builds dataset definitions from a dataset config file and test settings.

    Pure with respect to the cluster: it depends only on configuration, so it can
    be constructed and unit-tested without a running test/cluster.
    """

    def __init__(self, test_config: TestConfig):
        self.test_config = test_config
        self.analytics_settings = test_config.analytics_settings
        self.ext_data_settings = test_config.analytics_external_data_settings

    def parse(
        self, dataset_conf_file: Optional[str] = None
    ) -> tuple[list[BaseDatasetDef], dict, LinkSet]:
        """Parse the config file, returning the dataset defs, raw config and links.

        The LinkSet is built as datasets are parsed, and each dataset holds a
        reference to its (de-duplicated) link in that set.
        """
        raw_config = {}
        if dataset_conf_file:
            with open(dataset_conf_file, "r") as f:
                raw_config = yaml.safe_load(f)

        family = raw_config.get("family")
        dataset_confs = raw_config.get("datasets", [])

        datasets: list[BaseDatasetDef] = []
        self.link_set = LinkSet()
        standalone_ds_overrides = {
            target: {"object_store_path": source}
            for source, target in self.test_config.columnar_settings.object_store_import_datasets
        }

        for dataset_conf in dataset_confs:
            repeats = dataset_conf.get("repeat", 1)
            for repeat in range(1, repeats + 1):
                ds_type = DatasetType(dataset_conf.get("type").lower())
                name = dataset_conf.get("name").format(repeat=repeat)

                if ds_type is DatasetType.REMOTE:
                    ds_def = self._create_remote_dataset_from_config(
                        name, dataset_conf, family, repeat
                    )
                elif ds_type is DatasetType.KAFKA:
                    ds_def = self._create_kafka_dataset_from_config(name, dataset_conf, repeat)
                elif ds_type is DatasetType.STANDALONE:
                    if standalone_ds_overrides:
                        if (override := standalone_ds_overrides.get(name)) is not None:
                            dataset_conf.update(override)
                        else:
                            continue
                    ds_def = self._create_standalone_dataset_from_config(name, dataset_conf)
                elif ds_type is DatasetType.EXTERNAL:
                    ds_def = self._create_external_dataset_from_config(name, dataset_conf)
                elif ds_type is DatasetType.ICEBERG:
                    ds_def = self._create_iceberg_dataset_from_config(name, dataset_conf)

                datasets.append(ds_def)

        datasets += self._derived_datasets(self.analytics_settings.derived_dataset_conf_file)
        return datasets, raw_config, self.link_set

    DERIVED_DATASET_KEYS = {
        "name",
        "query",
        "expected_items",
        "primary_key_field_names",
        "primary_key_field_types",
    }

    @classmethod
    def _derived_datasets(cls, conf_file: Optional[str]) -> list[StandaloneDatasetDef]:
        if not conf_file:
            return []

        with open(conf_file, "r") as f:
            confs = yaml.safe_load(f)

        datasets = []
        for conf in confs:
            if unknown := set(conf) - cls.DERIVED_DATASET_KEYS:
                raise ValueError(f"Unknown key(s) {sorted(unknown)} in derived dataset {conf}")
            datasets.append(
                StandaloneDatasetDef(
                    name=conf["name"],
                    primary_key_field_names=conf.get("primary_key_field_names", ["id"]),
                    primary_key_field_types=conf.get("primary_key_field_types", ["uuid"]),
                    query=conf["query"].strip(),
                    expected_items=conf.get("expected_items"),
                )
            )
        return datasets

    def _create_remote_dataset_from_config(
        self, name: str, config: dict, family: str, repeat: int
    ) -> RemoteDatasetDef:
        storage_format = config.get("storage_format", self.analytics_settings.storage_format)

        source = config["source"]
        source_bucket = source["bucket"]
        if family == "ch2":
            source_scope = self.test_config.ch2_settings.schema.value
            source_collection = name
        else:
            source_scope = source["scope"]
            source_collection = source["collection"]

        return RemoteDatasetDef(
            name=name,
            source_bucket=source_bucket,
            source_scope=source_scope,
            source_collection=source_collection.format(repeat=repeat),
            link=self.link_set.add(RemoteLink(self.analytics_settings.couchbase_link_name)),
            storage_format=storage_format,
            where_clause=config.get("where", "").format(repeat=repeat),
            transform_func=config.get("transform_func"),
        )

    def _create_kafka_dataset_from_config(
        self, name: str, config: dict, repeat: int
    ) -> KafkaDatasetDef:
        storage_format = config.get("storage_format", self.analytics_settings.storage_format)
        kafka_settings = self.test_config.columnar_kafka_links_settings

        return KafkaDatasetDef(
            name=name,
            source_topics=config.get(
                "source_topics", [f"{kafka_settings.remote_database_name}.{name}"]
            ),
            link=self.link_set.add(
                KafkaLink(
                    "kafka_link",
                    link_source=kafka_settings.link_source,
                    mongodb_uri=kafka_settings.mongodb_uri,
                )
            ),
            primary_key_field_names=config.get(
                "primary_key_field_names", [kafka_settings.primary_key_field]
            ),
            primary_key_field_types=config.get("primary_key_field_types", ["string"]),
            storage_format=storage_format,
            where_clause=config.get("where", "").format(repeat=repeat),
            transform_func=config.get("transform_func"),
        )

    def _external_link(self) -> ExternalLink:
        """Build (and register) the external link shared by external/standalone datasets."""
        return self.link_set.add(
            ExternalLink(
                self.ext_data_settings.external_link_name,
                link_type=self.ext_data_settings.link_type,
                region=self.ext_data_settings.region,
                azure_storage_account=self.ext_data_settings.azure_storage_account,
            )
        )

    def _create_standalone_dataset_from_config(
        self, name: str, config: dict
    ) -> StandaloneDatasetDef:
        storage_format = config.get("storage_format", self.analytics_settings.storage_format)

        return StandaloneDatasetDef(
            name=name,
            primary_key_field_names=config.get("primary_key_field_names", ["key"]),
            primary_key_field_types=config.get("primary_key_field_types", ["string"]),
            storage_format=storage_format,
            obj_store_name=self.ext_data_settings.obj_store_name,
            link=self._external_link(),
            object_store_path=config.get("object_store_path"),
            file_include=config.get("file_include"),
        )

    def _create_iceberg_dataset_from_config(self, name: str, config: dict) -> IcebergCollectionDef:
        return IcebergCollectionDef(
            name=name,
            catalog=self.ext_data_settings.catalog_name,
            link=self._external_link(),
            namespace=config["namespace"],
            table_name=config["table_name"],
            options=config.get("options", {}),
        )

    def _create_external_dataset_from_config(self, name: str, config: dict) -> ExternalDatasetDef:
        return ExternalDatasetDef(
            name=name,
            obj_store_name=self.ext_data_settings.obj_store_name,
            link=self._external_link(),
            path=config.get("path"),
            file_format=config.get("file_format", self.ext_data_settings.file_format),
            table_format=config.get("table_format", self.ext_data_settings.table_format),
            include=config.get("include", self.ext_data_settings.file_include or []),
        )


class DatasetCollection:
    """A passive, queryable collection of dataset definitions and its raw config.

    Holds no cluster/test reference: it is built by DatasetConfigParser and queried
    by AnalyticsTest, which owns all cluster orchestration.
    """

    def __init__(self, datasets: list[BaseDatasetDef], raw_config: dict):
        self.datasets = datasets
        self.raw_config = raw_config

    @property
    def family(self) -> Optional[str]:
        return self.raw_config.get("family")

    def of_type(self, *types: DatasetType) -> list[BaseDatasetDef]:
        return [d for d in self.datasets if d.get_type() in types]

    def has_type(self, dataset_type: DatasetType) -> bool:
        return any(d.get_type() is dataset_type for d in self.datasets)

    def needs_ingest(self) -> bool:
        return any(d.needs_ingest() for d in self.datasets)

    def derived(self) -> list[StandaloneDatasetDef]:
        return [d for d in self.datasets if isinstance(d, StandaloneDatasetDef) and d.is_derived]

    def extend(self, datasets: Iterable[BaseDatasetDef]):
        self.datasets.extend(datasets)

    def replace(self, datasets: list[BaseDatasetDef]):
        self.datasets = datasets


def _count_collection_docs_mongodb(uri: str, db: str, collections: list[str]) -> dict[str, int]:
    from pymongo import MongoClient

    client = MongoClient(uri)
    db = client[db]
    return {coll: db[coll].estimated_document_count() for coll in collections}


class AnalyticsTest(PerfTest):
    COLLECTORS = {"analytics": True, "ns_server_system": True}

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.target_iterator = SrcTargetIterator(self.cluster_spec, self.test_config)
        self.analytics_settings = self.test_config.analytics_settings
        self.ext_data_settings = self.test_config.analytics_external_data_settings
        self.couchbase_link_name = self.analytics_settings.couchbase_link_name
        self.storage_format = self.test_config.analytics_settings.storage_format
        self.rest_session = None
        self.have_already_restored_data = False

        self.index_configs = []
        if index_conf_file := self.analytics_settings.index_conf_file:
            with open(index_conf_file, "r") as f:
                self.index_configs = yaml.safe_load(f)

        analytics_node_version = (
            ServerInfoManager().get_server_info_by_master_node(self.analytics_cluster_master).build
        )
        if analytics_node_version != self.reporter.build:
            self.reporter.build = f"{analytics_node_version} : {self.reporter.build}"

        datasets, raw_config, links = DatasetConfigParser(self.test_config).parse(
            self.analytics_settings.dataset_conf_file
        )
        self.dataset_collection = DatasetCollection(datasets, raw_config)
        self.link_manager = LinkManager(self, links)

        self.udf_library, self.udfs = load_udf_config(self.analytics_settings.udf_conf_file)

        self.kafka_links_settings = self.test_config.columnar_kafka_links_settings
        self.target_docs_per_kafka_coll = {}
        if self.dataset_collection.has_type(DatasetType.KAFKA):
            self.target_docs_per_kafka_coll = self.get_kafka_source_db_coll_counts()

    def __exit__(self, *args):
        if (
            ServerInfoManager().get_server_info(-1).is_columnar
            and self.cluster_spec.cloud_infrastructure
        ):
            self.report_columnar_cloud_storage_stats()

        super().__exit__(*args)

    @property
    def is_capella_columnar(self) -> bool:
        return (
            self.cluster_spec.capella_infrastructure and self.cluster_spec.columnar_infrastructure
        )

    @property
    def data_node(self) -> str:
        return next(self.cluster_spec.masters)

    @property
    def analytics_cluster_master(self) -> str:
        # If we have several clusters, we assume the second cluster to be the analytics cluster
        if len(masters := list(self.cluster_spec.masters)) > 1:
            return masters[1]

        return self.master_node

    @property
    def analytics_nodes(self) -> list[str]:
        return self.rest.get_active_nodes_by_role(self.analytics_cluster_master, "cbas")

    @property
    def analytics_node(self) -> str:
        return self.analytics_nodes[0]

    @property
    def datasets(self) -> list[BaseDatasetDef]:
        return self.dataset_collection.datasets

    @property
    def indexes(self) -> list[IndexDef]:
        indexes = []
        ds_repeats = {
            d["name"]: d.get("repeat", 1)
            for d in self.dataset_collection.raw_config.get("datasets", [])
        }
        ds_names = {d.name for d in self.datasets}

        for idx in self.index_configs:
            idx_name = idx["name"]
            idx_ds = idx["dataset"]

            indexes.extend(
                IndexDef(
                    idx_name.format(repeat=r),
                    idx_ds.format(repeat=r),
                    tuple(idx["elements"]),
                    idx.get("unknown_modifier"),
                )
                for r in range(1, ds_repeats.get(idx_ds, 1) + 1)
                if idx_ds.format(repeat=r) in ds_names
            )

        return indexes

    def long_query_session(self) -> requests.Session:
        if self.rest_session is None:
            self.rest_session = requests.Session()
            url = urlparse(
                self.rest._get_api_url(
                    host=self.analytics_node,
                    path="analytics/service",
                    plain_port=ANALYTICS_PORT,
                    ssl_port=ANALYTICS_PORT_SSL,
                )
            )
            keep_alive = socket_options.TCPKeepAliveAdapter(idle=120, count=20, interval=30)
            self.rest_session.mount(f"{url.scheme}://{url.netloc}", keep_alive)

        return self.rest_session

    def exec_analytics_statement(
        self,
        host: str,
        statement: str,
        *,
        verbose: bool = False,
        with_retry: bool = True,
        params: Optional[dict] = None,
        request_timeout: Optional[float] = None,
    ) -> requests.Response:
        """Execute an analytics statement."""
        if verbose:
            logger.info(f"Running: {statement}")

        url = self.rest._get_api_url(
            host=host,
            path="analytics/service",
            plain_port=ANALYTICS_PORT,
            ssl_port=ANALYTICS_PORT_SSL,
        )

        post_func = self.rest.session_post if with_retry else self.rest._session_post
        data = {"statement": statement} | (params or {})
        timeout = {"timeout": request_timeout} if request_timeout else {}
        resp = post_func(self.long_query_session(), url=url, data=data, **timeout)

        if verbose:
            logger.info(f"Result: {resp}")

        return resp

    def restart_all_nodes(self):
        if self.capella_infra:
            return

        self.remote.stop_server()
        self.remote.drop_caches()
        self.remote.start_server()
        for bucket in self.test_config.buckets:
            self.monitor.monitor_warmup(self.memcached, self.data_node, bucket)
        self.monitor.monitor_analytics_node_active(self.analytics_node)

    def _run_statements(
        self,
        defs: list[Union[BaseDatasetDef, IndexDef]],
        get_statement: Callable[[Union[BaseDatasetDef, IndexDef]], str],
        *,
        verbose: bool = False,
    ):
        """Run analytics statements for each given dataset or index."""
        for def_ in defs:
            statement = get_statement(def_)
            self.exec_analytics_statement(self.analytics_node, statement, verbose=verbose)

    def create_analytics_indexes(self, *, verbose: bool = False):
        if not (indexes := self.indexes):
            logger.info("No analytics secondary indexes to create")
            return

        logger.info(f"Creating {len(indexes)} analytics secondary indexes")
        self._run_statements(indexes, lambda index: index.create_statement(), verbose=verbose)

    def create_primary_indexes(self, *, verbose: bool = False):
        logger.info("Creating primary indexes")
        self._run_statements(
            self.datasets, lambda dataset: dataset.create_primary_idx_statement(), verbose=verbose
        )

    def drop_primary_indexes(self, *, verbose: bool = False):
        logger.info("Dropping primary indexes")
        self._run_statements(
            self.datasets, lambda dataset: dataset.drop_primary_idx_statement(), verbose=verbose
        )

    @timeit
    def analyze_datasets(
        self,
        sample_size: AnalyticsCBOSampleSize,
        sample_seed: int,
        sample_method: AnalyticsCBOSampleMethod,
        *,
        verbose: bool = False,
    ):
        logger.info(
            f"Analyzing datasets for CBO using {sample_size.name.lower()} sample size, "
            f"sample seed {sample_seed}, sample method {sample_method.name.lower()}"
        )
        self._run_statements(
            self.datasets,
            lambda dataset: dataset.analyze_statement(sample_size, sample_seed, sample_method),
            verbose=verbose,
        )

    # --- Dataset orchestration: drives the parsed DatasetCollection against the cluster ---

    def create_datasets(self, *, verbose: bool = False):
        derived = self.dataset_collection.derived()
        datasets = [d for d in self.datasets if d not in derived]
        logger.info(f"Creating {len(datasets)} datasets")
        for dataset in datasets:
            statement = dataset.create_statement()
            self.exec_analytics_statement(self.analytics_node, statement, verbose=verbose)

    @timeit
    def create_derived_datasets(self):
        if not (derived := self.dataset_collection.derived()):
            return

        logger.info(f"Creating {len(derived)} derived datasets")
        for dataset in derived:
            t0 = time.time()
            resp = self.exec_analytics_statement(
                self.analytics_node, dataset.create_statement(), verbose=True
            )
            if not resp.ok:
                raise RuntimeError(f"Failed to create {dataset.name}: {resp.text[:500]}")

            items = self.get_dataset_items(dataset.name)
            logger.info(f"Created {dataset.name} with {items} items in {time.time() - t0:.1f}s")
            if dataset.expected_items is not None and items != dataset.expected_items:
                raise RuntimeError(
                    f"Derived dataset {dataset.name} holds {items} items, expected "
                    f"{dataset.expected_items}"
                )

    def create_udfs(self):
        if not self.udfs:
            return

        if any(udf.is_python for udf in self.udfs):
            self.start_python_sandbox()
            self.deploy_python_udf_library()

        logger.info(f"Creating {len(self.udfs)} UDFs")
        library_name = self.udf_library.name if self.udf_library else None
        for udf in self.udfs:
            resp = self.exec_analytics_statement(
                self.analytics_node, udf.create_statement(library_name), verbose=True
            )
            if not resp.ok:
                raise RuntimeError(f"Failed to create UDF {udf.name}: {resp.text[:500]}")

    PYTHON_UDF_DATAVERSE = "Default"

    def deploy_python_udf_library(self):
        library_path = local.build_python_udf_library(
            self.udf_library.module_dir, self.udf_library.name
        )
        self.remote.upload_analytics_python_library(
            host=self.analytics_node,
            local_path=library_path,
            dataverse=self.PYTHON_UDF_DATAVERSE,
            library_name=self.udf_library.name,
            credentials=self.cluster_spec.rest_credentials,
        )

    def start_python_sandbox(self):
        self.remote.set_udf_executor_autostart(True)
        for host in self.analytics_nodes:
            if not self.remote.wait_for_udf_socket(host):
                raise RuntimeError(
                    f"The Python UDF sandbox never bound a socket in "
                    f"{self.remote.UDF_SOCKET_DIR} on {host}. Check `journalctl -u "
                    f"{self.remote.udf_executor_unit(host)}.service` and `docker ps -a` on the "
                    "node."
                )

    def ingest_data(
        self, dataset_types: Optional[list[DatasetType]] = None
    ) -> dict[DatasetType, tuple[int, float]]:
        dispatcher = {
            DatasetType.REMOTE: self._ingest_remote_datasets,
            DatasetType.KAFKA: self._ingest_kafka_datasets,
            DatasetType.STANDALONE: self._ingest_standalone_datasets,
        }

        valid_ds_types = set(dataset_types or list(DatasetType)) & set(dispatcher.keys())

        grouped_datasets = {}
        for dataset in self.dataset_collection.of_type(*valid_ds_types):
            if dataset.needs_ingest():
                grouped_datasets.setdefault(dataset.get_type(), []).append(dataset)

        if not grouped_datasets:
            logger.warning("Tried to ingest data but no ingestible datasets found.")
            return {}

        assert len(grouped_datasets) == 1, "Ingesting multiple dataset types is not supported yet."

        ds_type, datasets = list(grouped_datasets.items())[0]
        timing_results = {ds_type: dispatcher[ds_type](datasets)}

        return timing_results

    @with_stats
    def sync(self):
        return self.ingest_data()

    @with_stats
    def resync(self):
        return self.ingest_data([DatasetType.REMOTE])

    def _ingest_remote_datasets(self, datasets: list[RemoteDatasetDef]) -> tuple[int, float]:
        self.link_manager.connect_all(ds.link_name for ds in datasets)

        t0 = time.time()
        if self.analytics_settings.ingest_during_load:
            self.load_kv_data()

        num_items = 0
        for bucket in self.test_config.buckets:
            num_items += self.monitor.monitor_data_synced(
                self.data_node, bucket, self.analytics_node
            )
        return num_items, time.time() - t0

    def _ingest_standalone_datasets(
        self, datasets: list[StandaloneDatasetDef]
    ) -> tuple[int, float]:
        return self.copy_data_from_object_store(datasets)

    def _ingest_kafka_datasets(self, datasets: list[KafkaDatasetDef]) -> tuple[int, float]:
        self.link_manager.connect_all(ds.link_name for ds in datasets)
        t0 = time.time()
        self.monitor.monitor_cbas_kafka_link_data_ingestion_status(
            self.analytics_node,
            self.target_docs_per_kafka_coll,
            timeout_mins=self.test_config.columnar_kafka_links_settings.ingestion_timeout_mins,
        )
        return sum(self.target_docs_per_kafka_coll.values()), time.time() - t0

    def log_ingestion_stats(self, ingestion_stats: dict[DatasetType, tuple[int, float]]):
        display_stats = {}
        for ds_type, (num_items, ingest_time) in ingestion_stats.items():
            if not ds_type.needs_ingest():
                continue

            display_stats[f"{ds_type.value} collections"] = {
                "Items ingested": num_items,
                "Ingest time (s)": round(ingest_time, 2),
                "Average ingest rate (items/s)": round(num_items / ingest_time, 2),
            }

        logger.info(f"Ingestion stats: {pretty_dict(display_stats)}")

    def initial_load_and_sync(
        self,
        *,
        create_indexes: bool = True,
        restart_after_kv_load: bool = False,
    ) -> dict[DatasetType, tuple[int, float]]:
        need_kv_load = self.dataset_collection.has_type(DatasetType.REMOTE)
        if need_kv_load and not self.analytics_settings.ingest_during_load:
            self.load_kv_data()
            self.wait_for_persistence()
            if restart_after_kv_load:
                self.restart_all_nodes()

        self.link_manager.create_all()
        # Before the datasets, so a broken Python sandbox fails the run before the data load
        self.create_udfs()
        self.create_datasets(verbose=len(self.datasets) <= 25)

        if create_indexes:
            self.create_analytics_indexes(verbose=len(self.indexes) <= 25)

        stats = {}
        if self.dataset_collection.needs_ingest():
            stats = self.sync()
            self.log_ingestion_stats(stats)

        self.create_derived_datasets()
        return stats

    def incremental_sync(self) -> dict[DatasetType, tuple[int, float]]:
        valid_datasets = self.dataset_collection.of_type(DatasetType.REMOTE)

        if not valid_datasets:
            return {}

        self.link_manager.disconnect_all(ds.link_name for ds in valid_datasets)
        self.load_kv_data()

        stats = self.resync()

        self.log_ingestion_stats(stats)
        return stats

    def _create_capella_remote_link(self, link_name: str):
        instance_id = self.rest.instance_ids[0]
        self.rest.create_capella_remote_link(
            instance_id, link_name, self.cluster_spec.capella_cluster_ids[0]
        )
        self.monitor.wait_for_columnar_remote_link_ready(instance_id, link_name, timeout_secs=1200)

    def create_remote_link(self, link: RemoteLink):
        if self.is_capella_columnar:
            self._create_capella_remote_link(link.name)
        else:
            self.rest.create_analytics_link(
                self.analytics_node, link.name, "couchbase", cb_data_node=self.data_node
            )

    def create_external_link(self, link: ExternalLink):
        link_type = link.link_type

        kwargs = {
            "analytics_node": self.analytics_node,
            "link_name": link.name,
            "link_type": link_type,
        }

        if link_type == "s3":
            access_key_id, secret_access_key = local.get_aws_credential(
                self.analytics_settings.aws_credential_path
            )
            kwargs |= {
                "s3_region": link.region,
                "s3_access_key_id": access_key_id,
                "s3_secret_access_key": secret_access_key,
            }
        elif link_type == "gcs":
            with open(os.getenv("GOOGLE_APPLICATION_CREDENTIALS"), "r") as f:
                kwargs["gcs_json_creds"] = json.load(f)
        elif link_type == "azureblob":
            storage_acc_name = (
                link.azure_storage_account or self.ext_data_settings.azure_storage_account
            )
            kwargs |= {
                "az_account_name": storage_acc_name,
                "az_account_key": get_azure_storage_account_key(storage_acc_name),
                "az_endpoint": f"https://{storage_acc_name}.blob.core.windows.net",
            }
        else:
            logger.interrupt(
                "Could not create external link. "
                f"Perfrunner doesn't support external link type: {link_type}"
            )

        self.rest.create_analytics_link(**kwargs)

    def create_kafka_link(self, link: KafkaLink):
        logger.info("Creating Kafka Link")
        statement = (
            f"CREATE LINK `{link.name}` TYPE KAFKA "
            f'WITH {{"sourceDetails": {json.dumps(self._kafka_source_details(link))}}}'
        )
        self.exec_analytics_statement(self.analytics_node, statement, verbose=True)

    def _kafka_source_details(self, link: KafkaLink) -> dict:
        source_details = {"source": link.link_source}

        if link.link_source == "MONGODB":
            source_details.update({"connectionFields": {"connectionUri": link.mongodb_uri}})
        else:
            logger.interrupt(f"Unsupported Kafka Link source type: {link.link_source}")

        return source_details

    def connect_link(self, link_name: str):
        logger.info(f"Connecting Link {link_name}")
        statement = f"CONNECT LINK {link_name}"
        self.exec_analytics_statement(self.analytics_node, statement)

    def disconnect_link(self, link_name: str):
        logger.info(f"Disconnecting Link {link_name}")
        statement = f"DISCONNECT LINK {link_name}"
        self.exec_analytics_statement(self.analytics_node, statement)

    def _restore_remote(self):
        if not self.have_already_restored_data:
            self.remote.extract_cb(worker_home=self.worker_manager.WORKER_HOME)
        self.remote.cbbackupmgr_version(worker_home=self.worker_manager.WORKER_HOME)

        archive = self.test_config.restore_settings.backup_storage

        if archive.startswith("s3://") and not self.have_already_restored_data:
            credential = local.read_aws_credential(
                self.test_config.backup_settings.aws_credential_path
            )
            self.remote.create_aws_credential(credential)

        self.remote.client_drop_caches()

        if (
            # cbbackupmgr validates every staging subdirectory, so clear it once per run.
            staging_dir := self.test_config.backup_settings.obj_staging_dir
        ) and not self.have_already_restored_data:
            self.remote.delete_existing_staging_dir(staging_dir)

        if self.test_config.restore_settings.use_csp_specific_archive:
            archive += f"/{self.cluster_spec.csp.lower()}"

        self.remote.restore(
            cluster_spec=self.cluster_spec,
            master_node=self.master_node,
            threads=self.test_config.restore_settings.threads,
            worker_home=self.worker_manager.WORKER_HOME,
            archive=archive,
            repo=self.test_config.restore_settings.backup_repo,
            obj_staging_dir=self.test_config.backup_settings.obj_staging_dir,
            obj_region=self.test_config.backup_settings.obj_region,
            obj_access_key_id=self.test_config.backup_settings.obj_access_key_id,
            use_tls=self.test_config.restore_settings.use_tls,
            map_data=self.test_config.restore_settings.map_data,
            encrypted=self.test_config.restore_settings.encrypted,
            passphrase=self.test_config.restore_settings.passphrase,
            filter_keys=self.test_config.restore_settings.filter_keys,
            include_data=self.test_config.restore_settings.include_data,
            env_vars=self.test_config.restore_settings.env_vars,
        )

    def restore_data(self):
        if (wm := getattr(self, "worker_manager", None)) and wm.is_remote:
            self._restore_remote()
        else:
            self.restore_local()

        restore_include_data = self.test_config.restore_settings.include_data
        if restore_include_data:
            filtered_datasets = [
                ds
                for ds in self.dataset_collection.of_type(DatasetType.REMOTE)
                if ds.fully_qualified_source in restore_include_data.split(",")
            ]
            self.dataset_collection.replace(filtered_datasets)

        self.have_already_restored_data = True

    def _create_ch2_conn_settings(self) -> CH2ConnectionSettings:
        query_port = QUERY_PORT
        cbas_port = ANALYTICS_PORT

        use_tls = self.test_config.cluster.enable_n2n_encryption or self.is_capella_columnar
        if use_tls:
            query_port = QUERY_PORT_SSL
            cbas_port = ANALYTICS_PORT_SSL

        query_urls = [f"{node}:{query_port}" for node in self.query_nodes]

        user, pwd = self.cluster_spec.rest_credentials
        analytics_user, analytics_pwd = None, None
        if self.is_capella_columnar:
            user, pwd = self.cluster_spec.capella_admin_credentials[0]
            if len(self.cluster_spec.capella_admin_credentials) > 1:
                analytics_user, analytics_pwd = self.cluster_spec.capella_admin_credentials[1]

        return CH2ConnectionSettings(
            userid=user,
            password=pwd,
            userid_analytics=analytics_user,
            password_analytics=analytics_pwd,
            analytics_url=f"{self.analytics_node}:{cbas_port}",
            query_url=query_urls[0] if query_urls else None,
            multi_query_url=",".join(query_urls),
            data_url=self.data_nodes[0],
            multi_data_url=",".join(self.data_nodes),
            use_tls=use_tls,
        )

    def _distributed_ch2_load(self):
        conn_settings = self._create_ch2_conn_settings()
        ch2_settings = self.test_config.ch2_settings
        load_tasks = ch2_settings.load_tasks

        total_warehouses = ch2_settings.warehouses
        min_warehouses_per_task = total_warehouses // load_tasks
        leftover = total_warehouses % load_tasks

        warehouses_per_task = [min_warehouses_per_task] * load_tasks
        for i in range(leftover):
            warehouses_per_task[i] += 1

        task_sigs = []
        workers = itertools.cycle(self.cluster_spec.workers)
        starting_warehouse = 1
        for i, warehouses in enumerate(warehouses_per_task):
            worker = next(workers)

            task_settings = copy.deepcopy(ch2_settings)
            task_settings.warehouses = warehouses
            task_settings.starting_warehouse = starting_warehouse

            sig = ch2_load.si(conn_settings, task_settings, "nestcollections", f"ch2_load_{i}").set(
                queue=worker
            )
            task_sigs.append(sig)

            starting_warehouse += warehouses

        async_result = group(task_sigs).apply_async()
        logger.info(f"Running CH2 load task group: {async_result}")
        async_result.get()
        logger.info("CH2 load task group finished")

    def load_ch2(self):
        logger.info("load CH2 docs")
        if (ch2_settings := self.test_config.ch2_settings).load_tasks > 1:
            self._distributed_ch2_load()
        elif self.worker_manager.is_remote:
            self.remote.ch2_load_task(
                self._create_ch2_conn_settings(),
                ch2_settings,
                worker_home=self.worker_manager.WORKER_HOME,
            )
        else:
            local.ch2_load_task(self._create_ch2_conn_settings(), ch2_settings)

    @with_stats
    def run_ch2(self, log_file: str = "", ch2_settings: Optional[CH2] = None):
        logger.info(f"Running {self.test_config.ch2_settings.workload}")
        log_file = log_file or self.test_config.ch2_settings.workload
        ch2_settings = ch2_settings or self.test_config.ch2_settings

        if self.worker_manager.is_remote:
            self.remote.ch2_run_task(
                self._create_ch2_conn_settings(),
                ch2_settings,
                self.worker_manager.WORKER_HOME,
                log_file=log_file,
            )
            self.remote.get_ch2_logfile(
                worker_home=self.worker_manager.WORKER_HOME, logfile=log_file
            )
        else:
            local.ch2_run_task(self._create_ch2_conn_settings(), ch2_settings, log_file=log_file)

    def init_ch2_repo(self):
        if getattr(self, (attr := "already_have_ch2_repo"), False):
            return

        if self.worker_manager.is_remote:
            self.remote.init_ch2(
                repo=self.test_config.ch2_settings.repo,
                branch=self.test_config.ch2_settings.branch,
                worker_home=self.worker_manager.WORKER_HOME,
                cherrypick=self.test_config.ch2_settings.cherrypick,
            )
        else:
            local.clone_git_repo(
                repo=self.test_config.ch2_settings.repo,
                branch=self.test_config.ch2_settings.branch,
                cherrypick=self.test_config.ch2_settings.cherrypick,
            )

        setattr(self, attr, True)

    def download_tpcds_couchbase_loader(self):
        if getattr(self, (attr := "already_have_tpcds_loader"), False):
            return

        if self.worker_manager.is_remote:
            self.remote.init_tpcds_couchbase_loader(
                repo=self.test_config.tpcds_loader_settings.repo,
                branch=self.test_config.tpcds_loader_settings.branch,
                worker_home=self.worker_manager.WORKER_HOME,
            )
        else:
            local.init_tpcds_couchbase_loader(
                repo=self.test_config.tpcds_loader_settings.repo,
                branch=self.test_config.tpcds_loader_settings.branch,
            )

        setattr(self, attr, True)

    def load_tpcds(self):
        PerfTest.load(self, task=tpcds_initial_data_load_task)

    def load_kv_data(self):
        family = self.dataset_collection.family

        if family == "bigfun":
            self.restore_data()
        elif family == "ch2":
            if self.test_config.ch2_settings.use_backup:
                self.restore_data()
            else:
                self.init_ch2_repo()
                self.load_ch2()
        elif family == "tpcds":
            self.download_tpcds_couchbase_loader()
            self.load_tpcds()

    def copy_data_from_object_store(
        self,
        datasets: list[StandaloneDatasetDef],
        include_override: Optional[dict] = None,
    ) -> tuple[int, float]:
        """Ingest data from cloud object store using COPY FROM.

        include_override maps dataset name -> include globs and wins over both
        the per-dataset file_include and the test-level one. Datasets absent
        from the mapping are skipped for this call. It has to be per-dataset
        because several collections can share one object-store prefix and be
        separated only by their include globs -- a single flat override would
        copy one collection's files into another.

        Returns the total number of items copied and the total time taken to copy the data.
        """
        logger.info("Ingesting data from cloud object store using COPY FROM")

        total_items_copied = 0
        total_copy_time = 0
        for dataset in datasets:
            if include_override is not None and dataset.name not in include_override:
                continue
            include = (
                include_override[dataset.name]
                if include_override is not None
                else dataset.file_include or self.ext_data_settings.file_include
            )
            statement = dataset.copy_into_statement(
                file_format=self.ext_data_settings.file_format,
                include=include,
            )
            t0 = time.time()
            self.exec_analytics_statement(self.analytics_node, statement, verbose=True)
            copy_time = time.time() - t0
            logger.info(f"Statement execution time: {copy_time}")
            items_copied = self.get_dataset_items(dataset.name)
            logger.info(f"Average ingestion rate (items/sec): {items_copied / copy_time:.2f}")
            total_items_copied += items_copied
            total_copy_time += copy_time

        return total_items_copied, total_copy_time

    def report_columnar_cloud_storage_stats(self):
        """Report cloud storage bucket stats for Columnar tests."""
        analytics_settings = self.rest.get_analytics_settings(self.analytics_node)
        if (bucket_name := analytics_settings.get("blobStorageBucket")) is None:
            logger.warning(
                "No cloud storage bucket found in analytics settings."
                "Cannot report cloud storage bucket stats."
            )
            return

        blob_storage_scheme = analytics_settings.get("blobStorageScheme")
        get_cloud_storage_bucket_stats(
            f"{blob_storage_scheme}://{bucket_name}",
            az_storage_acc=self.cluster_spec.azure_storage_account,
        )

    def get_dataset_items(self, dataset: str) -> int:
        statement = f"SELECT COUNT(*) from {sqlpp_escape(dataset)};"
        result = self.exec_analytics_statement(self.analytics_node, statement)
        num_items = result.json()["results"][0]["$1"]
        logger.info(f"Number of items in dataset {dataset}: {num_items}")
        return num_items

    def monitor_cbas_pending_ops(self):
        t0 = time.time()
        self.monitor.monitor_cbas_pending_ops(self.analytics_nodes)
        logger.info(f"Time spent waiting to finish pending ops (s): {time.time() - t0:.2f}")

    def report_ingestion_kpi(
        self,
        ingestion_stats: dict[DatasetType, tuple[int, float]],
        streaming_ingest_type: str = "initial",
    ):
        if not self.test_config.stats_settings.enabled:
            return

        for ds_type, (num_items, ingest_time) in ingestion_stats.items():
            if ds_type in [DatasetType.REMOTE, DatasetType.KAFKA]:
                ingest_rate, snapshots, metric_info = self.metrics.avg_ingestion_rate(
                    num_items, ingest_time, streaming_ingest_type
                )
                metric_info["category"] = "sync"
                if self.test_config.showfast.component != "analyticscloud":
                    metric_info["subCategory"] = streaming_ingest_type.title()
            elif ds_type is DatasetType.STANDALONE:
                ingest_rate, snapshots, metric_info = self.metrics.avg_ingestion_rate(
                    num_items,
                    ingest_time,
                    f"copy_from_{self.ext_data_settings.link_type.lower()}",
                )
                metric_info["category"] = "sync"
            else:
                continue

            self.reporter.post(ingest_rate, snapshots, metric_info)

    def report_analyze_kpi(self, analyze_time: float, extra_metric_id_suffix: str = ""):
        if not self.test_config.stats_settings.enabled:
            return

        self.reporter.post(
            *self.metrics.analyze_statement_latency(analyze_time, extra_metric_id_suffix)
        )

    def get_average_encoded_doc_size(self, dataset: str) -> float:
        logger.info(f"Getting average encoded document size in dataset {dataset}")
        limit = 1063 * 4  # sample size same as "high" sample size in Analytics CBO
        statement = (
            "SELECT AVG(sizes) FROM "
            f"(SELECT VALUE ENCODED_SIZE(x) FROM {sqlpp_escape(dataset)} x LIMIT {limit}) AS sizes;"
        )
        result = self.exec_analytics_statement(self.analytics_node, statement)
        avg_size = result.json()["results"][0]["$1"]
        logger.info(f"Average encoded document size in dataset {dataset} (bytes): {avg_size:.2f}")
        return avg_size

    def get_kafka_source_db_coll_counts(self) -> dict[str, int]:
        logger.info("Getting initial doc counts for Kafka source database collections.")

        coll_counts = {}
        if (source := self.kafka_links_settings.link_source) == "MONGODB":
            coll_counts = _count_collection_docs_mongodb(
                self.kafka_links_settings.mongodb_uri,
                self.kafka_links_settings.remote_database_name,
                [ds.name for ds in self.dataset_collection.of_type(DatasetType.KAFKA)],
            )
        else:
            logger.interrupt(f"Unsupported Kafka Link source type: {source}")

        logger.info(f"Docs per collection in Kafka source database: {pretty_dict(coll_counts)}")
        return coll_counts


class CustomQueryTest(AnalyticsTest):
    """Runs a yaml-defined list of analytics queries, in order, on one worker.

    The yaml at [analytics] custom_query_conf_file is a list of entries, or a mapping with that
    list under `queries` and an optional `ratios` list. The entries are expanded by
    perfrunner.workloads.analytics.custom.driver.expand_query_configs into the queries actually
    sent. See `KNOWN_QUERY_CONFIG_KEYS` in that module for the keys an entry supports.

    `[test_case]` options:
        passes (default 1): repeats the whole expanded query list that many times, so that
            entries representing different variants of the same thing can interleave (first
            pass: A, B, C; second pass: A, B, C; ...) instead of each variant running
            back-to-back. Entries with `once: true` (typically warmups and probes) are
            exempt and run in the first pass only. This does not work for a query set that
            interleaves DDL with queries that depend on it (e.g. creating and dropping an
            index partway through): passes would repeat the DDL too, so such a set should
            leave passes at 1 and use `repeat` on individual entries instead.
        request_timeout (default: see `DEFAULT_REQUEST_TIMEOUT_SECS`): seconds to wait for
            the response to each query before giving up on it. A query that times out is
            recorded as a failure and the run moves on to the next one.
        query_retries (default 0): how many times to send a query again after the server
            answers with an HTTP 5xx. Each retry is logged and reported in a warning, and only
            the attempt that is kept is timed. Errors below 500 are never retried.

    A top-level `ratios` list (name, title, numerator, denominator, optional chirality,
    default -1) is reported as the median of the numerator entry's samples over the
    denominator's. Both must name an entry without named_args, which is checked before the
    data load.
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.log_file_path = "custom_queries.log"
        if not (custom_query_conf_file := self.analytics_settings.custom_query_conf_file):
            raise ValueError("custom_query_conf_file must be set in the [analytics] test section")

        with open(custom_query_conf_file, "r") as f:
            custom_query_configs, self.ratios = split_query_conf(yaml.safe_load(f))

        # Expanded at construction time, not lazily in access(), so a yaml mistake (an unknown
        # key, a malformed named_args list) fails before the data load rather than after it.
        options = self.test_config.test_case.options
        self.queries = expand_query_configs(
            custom_query_configs, passes=int(options.get("passes", 1))
        )
        self.request_timeout = int(options.get("request_timeout", DEFAULT_REQUEST_TIMEOUT_SECS))
        validate_ratios(custom_query_configs, self.ratios)
        self.query_retries = int(options.get("query_retries", 0))
        if self.query_retries < 0:
            raise ValueError(f"query_retries must be 0 or more, got {self.query_retries}")

    def _download_query_log(self, host: str):
        if not self.worker_manager.is_remote:
            return

        # warn_only so a missing log or a failed transfer doesn't abort the run: this is called
        # from a finally block, where aborting would mask the error we're collecting logs for.
        with settings(host_string=host, warn_only=True):
            with cd(self.worker_manager.WORKER_HOME), cd("perfrunner"):
                if run(f"stat {self.log_file_path}", quiet=True).return_code:
                    logger.warning(f"Query log file {self.log_file_path} not found on host {host}")
                    return

                get(self.log_file_path, local_path=f"./{self.log_file_path}")

    @with_stats
    def access(self) -> dict:
        worker = self.worker_manager.next_worker()
        api_url = self.rest._get_api_url(
            host=self.analytics_node,
            path="analytics/service",
            plain_port=ANALYTICS_PORT,
            ssl_port=ANALYTICS_PORT_SSL,
        )
        api_auth = self.rest._set_auth(url=api_url)

        logger.info(
            f"Running {len(self.queries)} queries against {self.analytics_node} "
            f"from worker {worker}..."
        )
        async_result = custom_analytics_query_task.apply_async(
            args=(
                api_url,
                api_auth,
                self.queries,
                self.log_file_path,
                self.analytics_settings.custom_request_params,
                self.request_timeout,
                self.query_retries,
            ),
            queue=worker,
        )

        try:
            results = async_result.get()
        finally:
            self._download_query_log(worker)

        return results

    def _report_kpi(self, results: dict):
        for kpi in reduce_timings_to_kpis(results["timings"]):
            self.reporter.post(
                *self.metrics.custom_metric(
                    round(kpi.median, 2),
                    f"Median query latency (sec), {kpi.name}{kpi.args_label}, {{}}",
                    kpi.metric_id_suffix,
                    chirality=-1,
                )
            )

        for ratio, value in compute_ratios(results["timings"], self.ratios):
            logger.info(f"Latency ratio {ratio['name']}: {value:.3f}")
            self.reporter.post(
                *self.metrics.custom_metric(
                    round(value, 3),
                    f"{ratio['title']}, {{}}",
                    ratio["name"],
                    chirality=int(ratio.get("chirality", -1)),
                )
            )

    def run(self):
        self.initial_load_and_sync()
        if self.test_config.analytics_settings.use_cbo:
            self.analyze_datasets(
                self.test_config.analytics_settings.cbo_sample_size,
                self.test_config.analytics_settings.cbo_sample_seed,
                self.test_config.analytics_settings.cbo_sample_method,
                verbose=True,
            )
        results = self.access()
        logger.info(f"Query timings: {pretty_dict(results['timings'])}")
        if retries := results["retries"]:
            logger.warning(f"{len(retries)} queries were retried after a server error: {retries}")

        # A query set interleaves DDL with the queries it sets up, so a single failure invalidates
        # every timing measured after it. Fail loudly rather than reporting unusable numbers.
        if failures := results["failures"]:
            raise RuntimeError(
                f"{len(failures)} custom queries failed, so the timings above are not "
                f"trustworthy. See {self.log_file_path} for details. Failed: {failures}"
            )

        self.report_kpi(results)


class IcebergVariantTest(CustomQueryTest):
    """CustomQueryTest over Iceberg collections registered on one catalog."""

    def create_catalog_statement(self) -> str:
        settings = self.ext_data_settings
        catalog, link_name = sqlpp_escape([settings.catalog_name, settings.external_link_name])
        return (
            f"CREATE CATALOG {catalog} TYPE Iceberg SOURCE {settings.catalog_source} "
            f"AT {link_name} WITH {{}}"
        )

    def create_datasets(self, *, verbose: bool = False):
        self.exec_analytics_statement(
            self.analytics_node, self.create_catalog_statement(), verbose=verbose
        )
        super().create_datasets(verbose=verbose)


class DropDatasetTest(AnalyticsTest):
    def _report_kpi(self, num_items, time_elapsed):
        self.reporter.post(*self.metrics.avg_drop_rate(num_items, time_elapsed))

    @with_stats
    @timeit
    def drop_dataset(self, drop_dataset: str):
        for target in self.target_iterator:
            self.rest.delete_collection(
                host=target.node, bucket=target.bucket, scope="scope-1", collection=drop_dataset
            )
        self.monitor.monitor_dataset_drop(self.analytics_node, drop_dataset)

    def run(self):
        self.initial_load_and_sync()

        drop_dataset = self.analytics_settings.drop_dataset
        num_items = self.get_dataset_items(drop_dataset)

        drop_time = self.drop_dataset(drop_dataset)

        self.report_kpi(num_items, drop_time)


class BigFunTest(AnalyticsTest):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.QUERIES = self.analytics_settings.queries

    def _run_bigfun_queries(
        self, nodes: list, concurrency: int, num_requests: int
    ) -> list[QueryLatencyPair]:
        logger.info(f"analytics_{nodes=}")
        results = bigfun(
            self.rest,
            nodes=nodes,
            concurrency=concurrency,
            num_requests=num_requests,
            query_set=self.QUERIES,
            request_params=self.analytics_settings.bigfun_request_params,
        )

        return [(query, latency) for query, latency in results]

    def warmup(self, nodes: Optional[list] = None) -> list[QueryLatencyPair]:
        return self._run_bigfun_queries(
            nodes=nodes or self.analytics_nodes,
            concurrency=self.test_config.access_settings.analytics_warmup_workers,
            num_requests=self.test_config.access_settings.analytics_warmup_ops,
        )

    @with_stats
    def access(self, nodes: Optional[list] = None) -> list[QueryLatencyPair]:
        return self._run_bigfun_queries(
            nodes=nodes or self.analytics_nodes,
            concurrency=self.test_config.access_settings.workers,
            num_requests=int(self.test_config.access_settings.ops),
        )

    def _report_kpi(self, results: list[QueryLatencyPair]):
        for query, latency in results:
            self.reporter.post(*self.metrics.analytics_latency(query, latency))

    def run(self):
        random.seed(8095)
        sync_timings = self.initial_load_and_sync()
        self.report_ingestion_kpi(sync_timings)

        if (workers := self.test_config.access_settings.workers) < 1:
            logger.info(f"Number of analytics query workers = {workers}. Skipping query phases.")
            return

        if any(ds.get_type() != DatasetType.EXTERNAL for ds in self.datasets):
            logger.info("Running warmup phase")
            self.warmup()

        logger.info("Running access phase")
        results = self.access()

        if results:
            self.report_kpi(results)
        else:
            logger.warning("Query phase finished executing but returned no results.")


class IncrementalSyncTest(AnalyticsTest):
    def run(self):
        sync_timings = self.initial_load_and_sync()
        self.report_ingestion_kpi(sync_timings)

        if not self.test_config.analytics_settings.resync:
            return

        resync_timings = self.incremental_sync()
        self.report_ingestion_kpi(resync_timings, "incremental")


@dataclass(unsafe_hash=True)
class CopyToParameters:
    output_format: str
    max_objects_per_file: Optional[str] = None
    compression: Optional[str] = None
    gzip_compression_level: Optional[str] = None

    # Parquet specific options
    row_group_size: Optional[str] = None
    page_size: Optional[str] = None
    max_schemas: Optional[int] = None

    def __post_init__(self):
        if str(self.compression).lower() == "none":
            self.compression = None

        if self.compression not in ("gz", "gzip"):
            self.gzip_compression_level = None

        if self.output_format != "parquet":
            self.row_group_size = None
            self.page_size = None
            self.max_schemas = None
            if self.compression in ("snappy", "zstd"):
                self.compression = None

    def to_dict(self) -> dict:
        return remove_nulls(
            {
                "format": self.output_format,
                "max-objects-per-file": self.max_objects_per_file,
                "compression": self.compression,
                "gzipCompressionLevel": self.gzip_compression_level,
                "row-group-size": self.row_group_size,
                "page-size": self.page_size,
                "max-schemas": self.max_schemas,
            }
        )

    def gen_output_path_prefix(self) -> str:
        comp = (self.compression or "none") + (
            f"-{self.gzip_compression_level}" if self.gzip_compression_level else ""
        )
        return "/".join(
            filter(
                None,
                [
                    f"mopf-{self.max_objects_per_file}",
                    self.output_format,
                    f"compression-{comp}",
                    f"rgsize-{self.row_group_size}" if self.row_group_size else None,
                    f"psize-{self.page_size}" if self.page_size else None,
                    f"max-schemas-{self.max_schemas}" if self.max_schemas else None,
                ],
            )
        )


class ColumnarCopyToObjectStoreTest(AnalyticsTest):
    def gen_query_statement(
        self,
        query_config: dict,
        obj_store_name: str,
        params: CopyToParameters,
        repeat: int = 0,
        link_name: str = "external_link",
    ) -> str:
        query_template = (
            f"COPY {{}} TO `{obj_store_name}` AT `{link_name}` PATH ({{}}) {{}} {{}} {{}}"
        )

        query_id = query_config["id"]
        output_path_expr = f'"{params.gen_output_path_prefix()}/{query_id}-{repeat}"'
        if output_path_exps := query_config.get("output_path_exps"):
            output_path_expr += f", {', '.join(output_path_exps)}"

        partition_clause = ""
        if partition_exps := query_config.get("partition_exps"):
            partition_clause = f"PARTITION BY {', '.join(partition_exps)}"

        order_clause = ""
        if order_exps := query_config.get("order_exps"):
            order_clause = f"ORDER BY {', '.join(order_exps)}"

        over_clause = ""
        if partition_clause or order_clause:
            over_clause = f"OVER ({' '.join(filter(None, (partition_clause, order_clause)))})"

        schema_clause = ""
        if params.output_format == "csv" or (
            params.output_format == "parquet"
            and not self.test_config.columnar_copy_to_settings.parquet_schema_inference
        ):
            obj_type_def = json.dumps(query_config["obj_type_def"]).replace('"', "")
            schema_clause = f"TYPE ({obj_type_def})"

        with_clause = f"WITH {json.dumps(params.to_dict())}"

        return query_template.format(
            query_config["source_def"],
            output_path_expr,
            over_clause,
            schema_clause,
            with_clause,
        )

    def gen_all_queries(self, repeat: int = 0) -> dict[str, str]:
        query_statements = {}

        copy_to_settings = self.test_config.columnar_copy_to_settings

        with open(copy_to_settings.object_store_query_file, "r") as f:
            query_configs = yaml.safe_load(f)

        obj_store_name = self.cluster_spec.backup.split("://")[1]

        valid_param_combinations = {
            CopyToParameters(*p) for p in copy_to_settings.all_param_combinations
        }

        for params in valid_param_combinations:
            for conf in query_configs:
                query_id = f"{params.gen_output_path_prefix()}/{conf['id']}"
                query_statements[query_id] = self.gen_query_statement(
                    conf, obj_store_name, params, repeat, link_name=self.copy_to_link_name
                )

        return query_statements

    @with_stats
    def access(self) -> dict[str, list[float]]:
        obj_store_uri = self.cluster_spec.backup
        az_storage_acc = self.cluster_spec.azure_storage_account
        objects, size = get_cloud_storage_bucket_stats(
            obj_store_uri, aws_profile="default", az_storage_acc=az_storage_acc
        )
        query_times = defaultdict(list)

        for i in range(self.test_config.columnar_copy_to_settings.query_loops):
            for query_id, statement in self.gen_all_queries(repeat=i).items():
                t0 = time.time()
                resp = self.exec_analytics_statement(
                    self.analytics_node, statement, verbose=True, with_retry=False
                )
                latency = time.time() - t0

                if not resp.ok:
                    logger.error(f"Query failed: {resp.text}")
                    query_times[query_id].append(float("nan"))
                    continue

                query_times[query_id].append(latency)

                logger.info(resp.json())
                logger.info(f"client-side query response time (s): {latency}")

                new_objects, new_size = get_cloud_storage_bucket_stats(
                    obj_store_uri, aws_profile="default", az_storage_acc=az_storage_acc
                )
                if not (new_objects > objects and new_size > size):
                    logger.warning(
                        "Cloud storage bucket object count and data size have not "
                        "both increased. COPY TO statement has not written any data!"
                    )
                objects, size = new_objects, new_size

        return query_times

    def run(self):
        random.seed(8095)
        self.initial_load_and_sync()

        csp = self.cluster_spec.capella_backend or self.cluster_spec.cloud_provider
        self.copy_to_link_name = (
            "copy_to_azureblob_link"
            if csp == "azure"
            else self.ext_data_settings.external_link_name
        )
        if csp == "azure":
            self.link_manager.ensure(
                ExternalLink(
                    self.copy_to_link_name,
                    link_type="azureblob",
                    azure_storage_account=self.cluster_spec.azure_storage_account,
                )
            )
        query_times = self.access()
        logger.info(f"Raw query times (seconds): {pretty_dict(query_times)}")
        summarised_times = {
            query_id: {"mean": np.mean(latencies), "std": np.std(latencies)}
            for query_id, latencies in query_times.items()
        }
        logger.info(f"Summarised query times (seconds): {pretty_dict(summarised_times)}")


class ColumnarCopyToKVRemoteLinkTest(AnalyticsTest):
    @with_stats
    def access(self):
        with open(self.test_config.columnar_copy_to_settings.kv_query_file, "r") as f:
            queries = yaml.safe_load(f)

        query_template = f"COPY {{}} TO {{}} AT `{self.couchbase_link_name}` KEY {{}}"

        for query in queries:
            statement = query_template.format(
                query["source_def"], query["dest_coll_qualified_name"], query["key"]
            )

            t0 = time.time()
            resp = self.exec_analytics_statement(self.analytics_node, statement)
            latency = time.time() - t0

            logger.info(resp.json())
            logger.info(f"client-side query response time (s): {latency}")

    def run(self):
        self.initial_load_and_sync()

        # Ensure a connected remote link exists (initial_load_and_sync creates one only if
        # there are remote datasets).
        self.link_manager.ensure(RemoteLink(self.couchbase_link_name), connect=True)

        self.access()


class BigFunQueryFailoverTest(BigFunTest):
    def failover(self):
        logger.info("Starting node failover")
        clusters = self.cluster_spec.clusters
        initial_nodes = self.test_config.cluster.initial_nodes
        failed_nodes = self.test_config.rebalance_settings.failed_nodes
        active_analytics_nodes = self.analytics_nodes

        for (_, servers), initial_nodes in zip(clusters, initial_nodes):
            master = servers[0]

            failed = servers[initial_nodes - failed_nodes : initial_nodes]

            for node in failed:
                self.rest.fail_over(master, node)
                active_analytics_nodes.remove(node)

        logger.info("sleep for 120 seconds")
        time.sleep(120)
        t_start = self.remote.detect_hard_failover_start(self.master_node)
        t_end = self.remote.detect_failover_end(self.master_node)
        logger.info(f"failover starts at {t_start}")
        logger.info(f"failover ends at {t_end}")
        return active_analytics_nodes

    def run(self):
        random.seed(8095)
        self.initial_load_and_sync()

        self.link_manager.disconnect_streaming()
        self.monitor_cbas_pending_ops()
        active_analytics_nodes = self.failover()

        logger.info("Running warmup phase")
        self.warmup(nodes=active_analytics_nodes)

        logger.info("Running access phase")
        results = self.access(nodes=active_analytics_nodes)

        self.report_kpi(results)


class AnalyticsRebalanceTest(AnalyticsTest, RebalanceTest):
    ALL_HOSTNAMES = True

    def rebalance_cbas(self):
        services = "cbas"
        cluster_idx = self.cluster_spec.get_cluster_idx_by_node(self.analytics_node)
        if ServerInfoManager().get_server_info(cluster_idx).is_columnar:
            services = "kv,cbas"
        self.rebalance(services=services)

    def _report_kpi(self):
        self.reporter.post(*self.metrics.rebalance_time(rebalance_time=self.rebalance_time))

    def run(self):
        self.initial_load_and_sync()

        self.link_manager.disconnect_streaming()
        self.monitor_cbas_pending_ops()

        self.rebalance_cbas()

        if self.is_balanced():
            self.report_kpi()


class AnalyticsDynamicServiceRebalanceTest(AnalyticsRebalanceTest, DynamicServiceRebalanceTest):
    pass


class CapellaAnalyticsRebalanceTest(AnalyticsRebalanceTest, CapellaRebalanceKVTest):
    pass


class CapellaColumnarRebalanceTest(AnalyticsRebalanceTest, CapellaRebalanceTest):
    """Resize a Columnar instance through the control plane, not ns_server."""

    @property
    def columnar_clusters(self) -> list[tuple[int, str]]:
        # A remote-link spec also has a provisioned KV cluster, which is not resized.
        prov_cluster = self.cluster_spec.prov_cluster_in_columnar_test
        return [
            (i, name)
            for i, (name, _) in enumerate(self.cluster_spec.clusters)
            if name != prov_cluster
        ]

    @timeit
    def _rebalance(self, *args, **kwargs):
        initial_nodes = self.test_config.cluster.initial_nodes
        nodes_after = self.rebalance_settings.nodes_after

        for instance_id, (cluster_idx, _) in zip(self.rest.instance_ids, self.columnar_clusters):
            if initial_nodes[cluster_idx] == nodes_after[cluster_idx]:
                continue

            self.rest.scale_instance(instance_id, nodes_after[cluster_idx])
            self.monitor.wait_for_columnar_instance_scale(instance_id, nodes_after[cluster_idx])

    def update_cluster_configs(self):
        for instance_id, (_, cluster_name) in zip(self.rest.instance_ids, self.columnar_clusters):
            nodes = self.rest.get_instance_nodes(instance_id)
            logger.info(f"Cluster nodes for instance {instance_id}: {pretty_dict(nodes)}")
            self.cluster_spec.config.set("clusters", cluster_name, "\n" + "\n".join(nodes))

        self.cluster_spec.update_spec_file()

    def is_balanced(self) -> bool:
        # wait_for_columnar_instance_scale has already seen the target node count.
        return True


class ConnectTest(AnalyticsTest):
    def _report_kpi(self, avg_connect_time: int, avg_disconnect_time: int):
        self.reporter.post(*self.metrics.analytics_avg_connect_time(avg_connect_time))

        self.reporter.post(*self.metrics.analytics_avg_disconnect_time(avg_disconnect_time))

    @timeit
    def connect_analytics_link(self):
        super().connect_link(self.couchbase_link_name)

    @timeit
    def disconnect_analytics_link(self):
        super().disconnect_link(self.couchbase_link_name)

    @with_stats
    def connect_cycle(self, ops: int):
        total_connect_time = 0
        total_disconnect_time = 0
        for op in range(ops):
            disconnect_time = self.disconnect_analytics_link()
            logger.info(f"disconnect time: {disconnect_time}")
            connect_time = self.connect_analytics_link()
            logger.info(f"connect time: {connect_time}")
            total_connect_time += connect_time
            total_disconnect_time += disconnect_time
        return total_connect_time / ops, total_disconnect_time / ops

    def run(self):
        self.initial_load_and_sync()

        avg_connect_time, avg_disconnect_time = self.connect_cycle(
            int(self.test_config.access_settings.ops)
        )

        self.report_kpi(avg_connect_time, avg_disconnect_time)


class TPCDSQueryTest(AnalyticsTest):
    COUNT_QUERIES = "perfrunner/workloads/analytics/tpcdsfun/count_queries.yaml"
    QUERIES = "perfrunner/workloads/analytics/tpcdsfun/queries.yaml"

    @property
    def indexes(self) -> list[IndexDef]:
        return [
            IndexDef("c_customer_sk_idx", "customer", ("c_customer_sk:STRING",)),
            IndexDef("d_date_sk_idx", "date_dim", ("d_date_sk:STRING",)),
            IndexDef("d_date_idx", "date_dim", ("d_date:STRING",)),
            IndexDef("d_month_seq_idx", "date_dim", ("d_month_seq:BIGINT",)),
            IndexDef("d_year_idx", "date_dim", ("d_year:BIGINT",)),
            IndexDef("i_item_sk_idx", "item", ("i_item_sk:STRING",)),
            IndexDef("s_state_idx", "store", ("s_state:STRING",)),
            IndexDef("s_store_sk_idx", "store", ("s_store_sk:STRING",)),
            IndexDef("sr_returned_date_sk_idx", "store_returns", ("sr_returned_date_sk:STRING",)),
            IndexDef("ss_sold_date_sk_idx", "store_sales", ("ss_sold_date_sk:STRING",)),
        ]

    @with_stats
    def access(
        self, *args, **kwargs
    ) -> tuple[
        list[QueryLatencyPair],
        list[QueryLatencyPair],
        list[QueryLatencyPair],
        list[QueryLatencyPair],
    ]:
        logger.info("Running COUNT queries without primary key index")
        results = tpcds(
            self.rest,
            nodes=self.analytics_nodes,
            concurrency=self.test_config.access_settings.workers,
            num_requests=int(self.test_config.access_settings.ops),
            query_set=self.COUNT_QUERIES,
        )
        count_without_index_results = [(query, latency) for query, latency in results]

        self.create_primary_indexes()

        logger.info("Running COUNT queries with primary key index")
        results = tpcds(
            self.rest,
            nodes=self.analytics_nodes,
            concurrency=self.test_config.access_settings.workers,
            num_requests=int(self.test_config.access_settings.ops),
            query_set=self.COUNT_QUERIES,
        )
        count_with_index_results = [(query, latency) for query, latency in results]

        self.drop_primary_indexes()

        logger.info("Running queries without index")
        results = tpcds(
            self.rest,
            nodes=self.analytics_nodes,
            concurrency=self.test_config.access_settings.workers,
            num_requests=int(self.test_config.access_settings.ops),
            query_set=self.QUERIES,
        )
        without_index_results = [(query, latency) for query, latency in results]

        self.create_analytics_indexes()

        logger.info("Running queries with index")
        results = tpcds(
            self.rest,
            nodes=self.analytics_nodes,
            concurrency=self.test_config.access_settings.workers,
            num_requests=int(self.test_config.access_settings.ops),
            query_set=self.QUERIES,
        )
        with_index_results = [(query, latency) for query, latency in results]

        return (
            count_without_index_results,
            count_with_index_results,
            without_index_results,
            with_index_results,
        )

    def _report_kpi(self, results: list[QueryLatencyPair], with_index: bool):
        for query, latency in results:
            self.reporter.post(*self.metrics.analytics_volume_latency(query, latency, with_index))

    def run(self):
        self.initial_load_and_sync(create_indexes=False)
        self.compact_bucket()

        self.download_tpcds_couchbase_loader()
        count_results_no_index, count_results_with_index, results_no_index, results_with_index = (
            self.access()
        )

        self.report_kpi(count_results_no_index, with_index=False)
        self.report_kpi(count_results_with_index, with_index=True)
        self.report_kpi(results_no_index, with_index=False)
        self.report_kpi(results_with_index, with_index=True)


class CH2Test(AnalyticsTest):
    BUCKET = "bench"

    GSI_INDEXES = [
        ("cu_w_id_d_id_last", "customer", ("c_w_id", "c_d_id", "c_last")),
        ("di_id_w_id", "district", ("d_id", "d_w_id")),
        ("no_o_id_d_id_w_id", "neworder", ("no_o_id", "no_d_id", "no_w_id")),
        ("or_id_d_id_w_id_c_id", "orders", ("o_id", "o_d_id", "o_w_id", "o_c_id")),
        ("or_w_id_d_id_c_id", "orders", ("o_w_id", "o_d_id", "o_c_id")),
        ("wh_id", "warehouse", ("w_id",)),
    ]

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.schema = self.test_config.ch2_settings.schema

        if self.capella_infra:
            self.COLLECTORS.update({"iostat": False, "memory": False})

        if self.query_nodes:
            self.COLLECTORS.update({"n1ql_stats": True, "secondary_stats": True})

    @property
    def gsi_indexes(self) -> list[IndexDef]:
        return [
            IndexDef(name, f"{self.BUCKET}.{self.schema.value}.{coll}", fields)
            for name, coll, fields in self.GSI_INDEXES
        ]

    def _report_kpi(self, log_file: Optional[str] = None, extra_metric_id_suffix: str = ""):
        ch2_metrics = self.metrics.ch2_metrics(
            logfile=log_file or self.test_config.ch2_settings.workload,
            tclients=self.test_config.ch2_settings.tclients,
        )

        if self.test_config.ch2_settings.tclients:
            self.reporter.post(
                *self.metrics.ch2_tpm(
                    round(ch2_metrics.tpm, 2),
                    self.test_config.ch2_settings.tclients,
                    extra_metric_id_suffix,
                )
            )
            self.reporter.post(
                *self.metrics.ch2_response_time(
                    round(ch2_metrics.txn_response_time, 2),
                    self.test_config.ch2_settings.tclients,
                    extra_metric_id_suffix,
                )
            )

        if self.test_config.ch2_settings.aclients:
            self.reporter.post(
                *self.metrics.ch2_geo_mean_query_time(
                    ch2_metrics.geo_mean_cbas_query_time_secs,
                    self.test_config.ch2_settings.tclients,
                    extra_metric_id_suffix,
                )
            )
            self.reporter.post(
                *self.metrics.ch2_analytics_query_set_time(
                    ch2_metrics.average_cbas_query_set_time_secs,
                    self.test_config.ch2_settings.tclients,
                    extra_metric_id_suffix,
                )
            )
            self.reporter.post(
                *self.metrics.ch2_analytics_qph(
                    ch2_metrics.cbas_qph,
                    self.test_config.ch2_settings.tclients,
                    extra_metric_id_suffix,
                )
            )

    def create_gsi_indexes(self):
        logger.info("Creating GSI indexes")
        for index_def in self.gsi_indexes:
            statement = f"{index_def.create_statement()} USING GSI;"
            logger.info(f"Running: {statement}")
            res = self.rest.exec_n1ql_statement(self.query_nodes[0], statement)
            logger.info(f"Result: {res}")
            time.sleep(5)

    @with_stats
    def run_ch2(self, log_file: str = "", ch2_settings: Optional[CH2] = None):
        logger.info(f"Running {self.test_config.ch2_settings.workload}")
        log_file = log_file or self.test_config.ch2_settings.workload
        ch2_settings = ch2_settings or self.test_config.ch2_settings

        if self.worker_manager.is_remote:
            self.remote.ch2_run_task(
                self._create_ch2_conn_settings(),
                ch2_settings,
                self.worker_manager.WORKER_HOME,
                log_file=log_file,
            )
            self.remote.get_ch2_logfile(
                worker_home=self.worker_manager.WORKER_HOME, logfile=log_file
            )
        else:
            local.ch2_run_task(self._create_ch2_conn_settings(), ch2_settings, log_file=log_file)

    def setup(self):
        sync_timings = self.initial_load_and_sync(restart_after_kv_load=True)
        self.report_ingestion_kpi(sync_timings)

        if self.test_config.ch2_settings.create_gsi_index:
            self.create_gsi_indexes()

        if self.test_config.analytics_settings.use_cbo:
            analyze_time = self.analyze_datasets(
                self.test_config.analytics_settings.cbo_sample_size,
                self.test_config.analytics_settings.cbo_sample_seed,
                self.test_config.analytics_settings.cbo_sample_method,
                verbose=True,
            )
            self.report_analyze_kpi(analyze_time)

    def benchmark(self):
        self.init_ch2_repo()
        self.run_ch2()
        self.report_kpi()

    def run(self):
        self.setup()
        self.benchmark()


class AnalyzeTiming(Enum):
    """When CH2LSMSamplingStabilityTest runs ANALYZE relative to each mutation pass.

    AFTER_SETTLE: after the mutation DML returns and the analytics flush/merge/replicate
        queues have drained.
    AFTER_DML: as soon as the mutation DML returns.
    DURING_MUTATION: on each dataset while that dataset is being mutated, one dataset at a
        time.
    """

    AFTER_SETTLE = "after_settle"
    AFTER_DML = "after_dml"
    DURING_MUTATION = "during_mutation"


# Metric-id suffix and showfast-title prefixes per timing. The suffixes key stored results.
_ANALYZE_TIMING_LABELS = {
    AnalyzeTiming.AFTER_SETTLE: ("post_mutation", "POST-MUTATION"),
    AnalyzeTiming.AFTER_DML: ("no_wait_mutation", "NO-WAIT-MUTATION"),
    AnalyzeTiming.DURING_MUTATION: ("during_mutation", "DURING-MUTATION"),
}


def _select_pk_at_offset_statement(dataset: StandaloneDatasetDef, offset: int) -> str:
    """Return a statement selecting the primary key at a 0-indexed position in key order.

    Finding a batch boundary this way only scans to position `offset`, rather than
    transferring every key in the batch.
    """
    name, pk = sqlpp_escape((dataset.name, dataset.primary_key_field_names[0]))
    return f"SELECT VALUE d.{pk} FROM {name} d ORDER BY d.{pk} LIMIT 1 OFFSET {offset}"


def _delete_by_pk_range_statement(
    dataset: StandaloneDatasetDef, low_key: str, high_key: str
) -> str:
    """Return a statement deleting the rows whose primary key is in [low_key, high_key]."""
    name, pk = sqlpp_escape((dataset.name, dataset.primary_key_field_names[0]))
    return (
        f"DELETE FROM {name} d WHERE d.{pk} >= {json.dumps(low_key)} "
        f"AND d.{pk} <= {json.dumps(high_key)}"
    )


def _reupsert_by_pk_range_statement(
    dataset: StandaloneDatasetDef, low_key: str, high_key: str
) -> str:
    """Return a statement upserting the rows whose primary key is in [low_key, high_key].

    Each row is written back unchanged, so every record in the range gets a new version
    without needing any schema-specific field values.
    """
    name, pk = sqlpp_escape((dataset.name, dataset.primary_key_field_names[0]))
    return (
        f"UPSERT INTO {name} (SELECT VALUE d FROM {name} d WHERE d.{pk} >= "
        f"{json.dumps(low_key)} AND d.{pk} <= {json.dumps(high_key)})"
    )


class CH2LSMSamplingStabilityTest(CH2Test):
    """CH2 LSM Sampling stability: escalating mutation passes, then re-ANALYZE and re-run.

    The fresh-data run is the normal CH2Test.benchmark(): ANALYZE (in setup()) then the
    query mix. After it, for each cumulative mutation level, part of every dataset is
    deleted and part re-upserted, then ANALYZE and the same query mix run again.

    Mutation uses direct analytics DML rather than CH2's tclients workload: standalone
    datasets are populated once by `COPY INTO`, with no KV bucket kept in sync, so a
    KV-side workload would never reach the data being sampled.

    The test is meaningless without ANALYZE, so `[analytics] use_cbo` is always treated as
    true. Every dataset must be standalone with a single-field primary key.

    `[test_case]` options:
        mutation_percentages (default: see `DEFAULT_MUTATION_PERCENTAGES`): comma-separated,
            strictly increasing cumulative percentages of each dataset's original rows to
            touch. Half of each level's new rows are deleted and half re-upserted; see
            `parse_mutation_percentages` for the upper bound this puts on each level.
        analyze_timing (default: see `AnalyzeTiming.AFTER_SETTLE`): when ANALYZE runs at each
            level. See the `AnalyzeTiming` enum values for valid options.
    """

    DEFAULT_MUTATION_PERCENTAGES = "15,55"
    # Cap on rows touched by a single DELETE/UPSERT statement: one statement over tens of
    # millions of rows can stall the analytics service or fail with a transient 503.
    MUTATION_BATCH_SIZE = 5_000_000

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

        options = dict(self.test_config.test_case.options)
        self.mutation_percentages = self.parse_mutation_percentages(
            options.pop("mutation_percentages", self.DEFAULT_MUTATION_PERCENTAGES)
        )
        self.analyze_timing = AnalyzeTiming(
            options.pop("analyze_timing", AnalyzeTiming.AFTER_SETTLE.value).lower()
        )
        if options:
            raise ValueError(
                f"Unknown [test_case] options for {type(self).__name__}: {sorted(options)}"
            )

        standalone = self.dataset_collection.of_type(DatasetType.STANDALONE)
        if len(standalone) != len(self.datasets):
            raise ValueError(f"{type(self).__name__} can only mutate standalone datasets")
        if composite := [d.name for d in standalone if len(d.primary_key_field_names) != 1]:
            raise ValueError(
                f"{type(self).__name__} mutates by primary-key range, which needs a "
                f"single-field primary key. Composite keys: {composite}"
            )

        if not self.test_config.analytics_settings.use_cbo:
            logger.warning(f"{type(self).__name__} always runs ANALYZE; forcing use_cbo on")
            self.test_config.config["analytics"]["use_cbo"] = "true"

    @staticmethod
    def parse_mutation_percentages(raw: str) -> list[float]:
        """Parse `mutation_percentages`, rejecting levels the mutation scheme cannot reach.

        At each level the DELETEs run first, then the UPSERTs re-read rows at positions up
        to that level's cumulative target. Those positions must still exist once all
        deletes so far have shrunk the dataset, so each level must satisfy
        `level <= 100 - deleted`, where `deleted` is the percentage of the original rows
        deleted so far, this level included. A single level is capped at 66.7%.
        """
        levels = [float(p) for p in raw.split(",") if p.strip()]
        if not levels:
            raise ValueError("mutation_percentages must list at least one percentage")

        previous = deleted = 0.0
        for level in levels:
            if not previous < level <= 100:
                raise ValueError(
                    f"mutation_percentages must be strictly increasing values in (0, 100], "
                    f"got {raw!r}"
                )
            deleted += (level - previous) / 2
            if level > 100 - deleted:
                raise ValueError(
                    f"mutation_percentages level {level:g}% leaves only {100 - deleted:g}% "
                    f"of the original rows after its deletes, too few to re-upsert up to "
                    f"{level:g}% (got {raw!r})"
                )
            previous = level
        return levels

    def get_pk_at_offset(self, dataset: StandaloneDatasetDef, offset: int) -> str:
        statement = _select_pk_at_offset_statement(dataset, offset)
        results = self.exec_analytics_statement(self.analytics_node, statement).json()["results"]
        if not results:
            raise ValueError(f"Dataset {dataset.name} has no row at offset {offset}")
        return results[0]

    def _mutate_pk_range_in_batches(
        self,
        dataset: StandaloneDatasetDef,
        offset: int,
        count: int,
        statement_builder: Callable[[StandaloneDatasetDef, str, str], str],
    ) -> int:
        """Apply `statement_builder` to `count` rows from position `offset` in key order.

        Each batch covers exactly the rows at the current positions [offset, offset + batch),
        at most `MUTATION_BATCH_SIZE` of them, and the offset then advances by the batch
        size. After a DELETE batch the remaining rows shift down, so consecutive DELETE
        batches are separated by untouched rows rather than forming one contiguous range.
        Exactly `count` rows are mutated either way, and none of them twice. Returns the
        offset after the last batch.
        """
        remaining = count
        while remaining > 0:
            batch = min(remaining, self.MUTATION_BATCH_SIZE)
            low = self.get_pk_at_offset(dataset, offset)
            high = self.get_pk_at_offset(dataset, offset + batch - 1)
            self.exec_analytics_statement(
                self.analytics_node, statement_builder(dataset, low, high), verbose=True
            )
            offset += batch
            remaining -= batch
        return offset

    def _mutate_dataset(
        self,
        dataset: StandaloneDatasetDef,
        target_percentage: float,
        original_totals: dict[str, int],
        touched: dict[str, int],
    ):
        """Delete and re-upsert more of `dataset` to reach a cumulative target percentage.

        `original_totals` maps dataset names to their pre-mutation row counts. `touched`
        maps them to the rows touched by earlier levels and is updated in place.
        """
        original_total = original_totals[dataset.name]
        touched_so_far = touched.setdefault(dataset.name, 0)
        to_touch = round(original_total * target_percentage / 100) - touched_so_far
        if to_touch <= 0:
            return

        delete_count = to_touch // 2
        offset = self._mutate_pk_range_in_batches(
            dataset, touched_so_far, delete_count, _delete_by_pk_range_statement
        )
        self._mutate_pk_range_in_batches(
            dataset, offset, to_touch - delete_count, _reupsert_by_pk_range_statement
        )

        touched[dataset.name] = touched_so_far + to_touch
        logger.info(
            f"Mutated dataset {dataset.name}: {touched[dataset.name]}/{original_total} rows "
            f"touched ({100 * touched[dataset.name] / original_total:.1f}% cumulative, "
            f"target {target_percentage}%)"
        )

    def _analyze_dataset(self, dataset: StandaloneDatasetDef) -> float:
        """Run ANALYZE on one dataset and return how long it took."""
        settings = self.test_config.analytics_settings
        statement = dataset.analyze_statement(
            settings.cbo_sample_size, settings.cbo_sample_seed, settings.cbo_sample_method
        )
        t0 = time.time()
        self.exec_analytics_statement(self.analytics_node, statement, verbose=True)
        return time.time() - t0

    def _mutate_then_analyze(
        self, target_percentage: float, original_totals: dict[str, int], touched: dict[str, int]
    ) -> float:
        """Mutate every dataset, then ANALYZE them all. Returns the total ANALYZE time."""
        for dataset in self.datasets:
            self._mutate_dataset(dataset, target_percentage, original_totals, touched)
        if self.analyze_timing is AnalyzeTiming.AFTER_SETTLE:
            self.monitor_cbas_pending_ops()

        settings = self.test_config.analytics_settings
        return self.analyze_datasets(
            settings.cbo_sample_size,
            settings.cbo_sample_seed,
            settings.cbo_sample_method,
            verbose=True,
        )

    def _mutate_and_analyze_concurrently(
        self, target_percentage: float, original_totals: dict[str, int], touched: dict[str, int]
    ) -> float:
        """ANALYZE each dataset while it is being mutated, one dataset at a time.

        A dataset's mutation runs in a background thread while the main thread ANALYZEs
        that same dataset, and both finish before the next dataset starts. A mutation
        failure is re-raised once both have finished. Returns the total ANALYZE time.
        """
        analyze_time = 0.0
        for dataset in self.datasets:
            errors: list[BaseException] = []

            def mutate(dataset=dataset, errors=errors):
                # BaseException: failed requests abort via logger.interrupt() (SystemExit),
                # which a thread would otherwise drop without a trace.
                try:
                    self._mutate_dataset(dataset, target_percentage, original_totals, touched)
                except BaseException as e:
                    logger.error(f"Mutating {dataset.name} to {target_percentage}% failed: {e!r}")
                    errors.append(e)

            thread = threading.Thread(target=mutate)
            thread.start()
            try:
                analyze_time += self._analyze_dataset(dataset)
            finally:
                thread.join()
            if errors:
                raise errors[0]
        return analyze_time

    def benchmark(self):
        super().benchmark()

        # Counted once, before any mutation, so no full COUNT(*) scan overlaps a timed
        # ANALYZE later on.
        original_totals = {
            dataset.name: self.get_dataset_items(dataset.name) for dataset in self.datasets
        }
        touched: dict[str, int] = {}
        original_title = self.test_config.showfast.title
        suffix_prefix, title_prefix = _ANALYZE_TIMING_LABELS[self.analyze_timing]

        for target_percentage in self.mutation_percentages:
            suffix = f"{suffix_prefix}_{target_percentage:g}pct"

            # Set before ANALYZE so its KPI carries this level's title, not the last one's.
            self.test_config.config["showfast"]["title"] = (
                f"{original_title}, {title_prefix} {target_percentage:g}pct"
            )
            self.test_config.update_spec_file()

            logger.info(
                f"Mutating datasets to {target_percentage}% cumulative, "
                f"ANALYZE timing: {self.analyze_timing.value}"
            )
            if self.analyze_timing is AnalyzeTiming.DURING_MUTATION:
                analyze_time = self._mutate_and_analyze_concurrently(
                    target_percentage, original_totals, touched
                )
            else:
                analyze_time = self._mutate_then_analyze(
                    target_percentage, original_totals, touched
                )
            self.report_analyze_kpi(analyze_time, extra_metric_id_suffix=suffix)

            log_file = f"{self.test_config.ch2_settings.workload}_{suffix}"
            ch2_settings = self.test_config.ch2_settings
            ch2_settings.warmup_iterations = 0
            ch2_settings.iterations = 1
            self.run_ch2(log_file=log_file, ch2_settings=ch2_settings)

            self.report_kpi(log_file=log_file, extra_metric_id_suffix=suffix)


class TransformOnIngestTest(AnalyticsTest):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

        self.transform_config = {}
        if transform_def_file := self.test_config.columnar_settings.dataset_transform_def_file:
            with open(transform_def_file, "r") as f:
                self.transform_config = yaml.safe_load(f)

    def create_transform_udfs(self):
        logger.info("Creating transform UDFs")
        for transforms in self.transform_config.values():
            for transform in transforms:
                if transform.get("type") != "udf":
                    continue

                udf_body = transform.get("body", "")
                assert udf_body, f"UDF body for {transform['name']} is empty"
                udf_param = next(re.finditer(r"(?:from|FROM) \[(\w+)\]", udf_body)).group(1)
                statement = (
                    f"CREATE OR REPLACE TRANSFORM FUNCTION `{transform['name']}` ({udf_param}) {{ "
                    f"SELECT VALUE doc FROM ( {udf_body} ) AS doc LIMIT 1 }};"
                )
                self.exec_analytics_statement(self.analytics_node, statement, verbose=True)

    def add_transformed_datasets(self):
        streaming_datasets_by_name = {ds.name: ds for ds in self.datasets if ds.is_streaming()}
        transformed_datasets = []
        for ds_name, transforms in self.transform_config.items():
            for transform in transforms:
                t_type = transform["type"]
                transform_ds_name = f"{ds_name}_{t_type}_{transform['name']}"
                where_clause = transform["body"] if t_type == "where" else None
                transform_func = transform["name"] if t_type == "udf" else None
                if existing_ds := streaming_datasets_by_name.get(ds_name):
                    new_ds = replace(
                        existing_ds,
                        name=transform_ds_name,
                        where_clause=where_clause,
                        transform_func=transform_func,
                    )
                    transformed_datasets.append(new_ds)

        self.dataset_collection.extend(transformed_datasets)

    @with_stats
    def access(self) -> dict:
        results = {}
        for d in self.dataset_collection.of_type(DatasetType.REMOTE):
            self.exec_analytics_statement(self.analytics_node, d.create_statement(), verbose=True)

            bucket, scope, coll = d.fully_qualified_source.split(".")
            self.link_manager.connect(d.link_name)
            t0 = time.time()
            self.monitor.monitor_data_synced(
                data_node=self.data_node,
                bucket=bucket,
                analytics_node=self.analytics_node,
                scope=scope,
                coll=coll,
            )
            ingest_time = time.time() - t0
            self.link_manager.disconnect(d.link_name)

            ingested_items = self.get_dataset_items(d.name)
            avg_item_size = self.get_average_encoded_doc_size(d.name)
            items_per_sec = ingested_items / ingest_time if ingest_time > 0 else 0
            bytes_per_sec = items_per_sec * avg_item_size
            logger.info(f"Ingestion time for {d.name} (s): {ingest_time}")
            logger.info(f"Average items/sec: {items_per_sec:.2f}")
            logger.info(f"Average MB/sec: {bytes_per_sec / 1e6:.2f}")
            results[d.name] = {
                "time": ingest_time,
                "items": ingested_items,
                "avg_item_size": avg_item_size,
                "items_per_sec": items_per_sec,
                "bytes_per_sec": bytes_per_sec,
            }

            self.exec_analytics_statement(
                self.analytics_node, f"DROP DATASET {sqlpp_escape(d.name)} IF EXISTS", verbose=True
            )
            self.monitor.monitor_cbas_pending_ops(self.analytics_nodes)

        return results

    def run(self):
        self.create_transform_udfs()
        self.add_transformed_datasets()

        self.link_manager.create_all()
        self.load_kv_data()

        results = self.access()
        logger.info(f"Results: {pretty_dict(results)}")


class CapellaColumnarManualOnOffTest(PerfTest):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.instance_id = self.cluster_spec.controlplane_settings["columnar_ids"].split()[0]

    @property
    def on_off_settings(self) -> ColumnarSettings:
        return self.test_config.columnar_settings

    @timeit
    def turn_off(self):
        self.rest.turn_off_instance(self.instance_id)
        self.monitor.wait_for_columnar_instance_turn_off(
            self.instance_id,
            poll_interval_secs=self.on_off_settings.on_off_poll_interval,
            timeout_secs=self.on_off_settings.on_off_timeout,
        )

    def turn_on(self):
        self.rest.turn_on_instance(self.instance_id)
        t0 = time.time()
        self.monitor.wait_for_columnar_instance_turn_on(
            self.instance_id,
            poll_interval_secs=self.on_off_settings.on_off_poll_interval,
            timeout_secs=self.on_off_settings.on_off_timeout,
        )
        return time.time() - t0

    def run(self):
        on_duration = self.on_off_settings.on_duration
        off_duration = self.on_off_settings.off_duration

        turn_on_times, turn_off_times = [], []
        for i in range(max(cycles := self.on_off_settings.on_off_cycles, 1)):
            logger.info(f"Starting on/off cycle {i + 1}/{cycles}")

            logger.info(f"Waiting {on_duration} seconds before turning columnar instance off.")
            time.sleep(on_duration)

            turn_off_time = self.turn_off()
            logger.info(f"Time to turn columnar instance off (seconds): {turn_off_time:.2f}")
            turn_off_times.append(turn_off_time)

            logger.info(f"Waiting {off_duration} seconds before turning columnar instance on.")
            time.sleep(off_duration)

            turn_on_time = self.turn_on()
            logger.info(f"Time to turn columnar instance on (seconds): {turn_on_time:.2f}")
            turn_on_times.append(turn_on_time)

        for times, action in [(turn_off_times, "off"), (turn_on_times, "on")]:
            logger.info(f"All times (seconds) to turn columnar instance {action}: {times}")
            if times:
                logger.info(
                    f"Average time to turn columnar instance {action} (seconds): "
                    f"{sum(times) / len(times):.2f}"
                )


class CH2CapellaColumnarUnlimitedStorageTest(CH2Test, CapellaColumnarManualOnOffTest):
    def run(self):
        self.setup()

        if not self.test_config.columnar_settings.unlimited_storage_skip_baseline:
            super().benchmark()
        else:
            self.report_columnar_cloud_storage_stats()

        self.instance_id = self.cluster_spec.controlplane_settings["columnar_ids"].split()[0]

        turn_off_time = self.turn_off()
        logger.info(f"Time to turn columnar instance off (seconds): {turn_off_time:.2f}")
        turn_on_time = self.turn_on()
        logger.info(f"Time to turn columnar instance on (seconds): {turn_on_time:.2f}")

        self.cluster.wait_until_healthy()

        if self.test_config.columnar_settings.debug_sweep_threshold_enabled:
            # enable debug sweep threshold
            self.rest.set_analytics_config_settings(
                self.analytics_node,
                "service",
                {
                    "cloudStorageDebugModeEnabled": True,
                    "cloudStorageDebugSweepThresholdSize": (
                        self.test_config.columnar_settings.sweep_threshold_bytes
                    ),
                },
            )
            self.rest.restart_analytics_cluster(self.analytics_node)
            self.cluster.wait_until_healthy(polling_interval_secs=10, max_retries=120)

        new_sf_title = f"{self.test_config.showfast.title}, POST-RESUME"
        self.test_config.config["showfast"]["title"] = new_sf_title
        self.test_config.update_spec_file()

        if self.test_config.analytics_settings.use_cbo:
            analyze_time = self.analyze_datasets(
                self.test_config.analytics_settings.cbo_sample_size,
                self.test_config.analytics_settings.cbo_sample_seed,
                self.test_config.analytics_settings.cbo_sample_method,
                verbose=True,
            )
            self.report_analyze_kpi(analyze_time, extra_metric_id_suffix="post_resume")

        log_file = f"{self.test_config.ch2_settings.workload}_post_resume"
        ch2_settings = self.test_config.ch2_settings
        ch2_settings.warmup_iterations = 0
        ch2_settings.iterations = 1
        self.run_ch2(log_file=log_file, ch2_settings=ch2_settings)

        self.report_kpi(log_file=log_file, extra_metric_id_suffix="post_resume")


class InitialIngestOnlyTest(AnalyticsTest):
    def run(self):
        sync_timings = self.initial_load_and_sync()
        self.report_ingestion_kpi(sync_timings)


class StandaloneDatasetTruncateTest(AnalyticsTest):
    def ingest_dataset(self, dataset: StandaloneDatasetDef):
        _, ingest_time = self.copy_data_from_object_store([dataset])
        self.timings["ingest"][dataset.name].append(ingest_time)

    def empty_dataset(
        self,
        dataset: StandaloneDatasetDef,
        statements: list[str],
        op: Literal["truncate", "delete", "recreate"],
    ):
        t0 = time.time()
        for statement in statements:
            st0 = time.time()
            self.exec_analytics_statement(self.analytics_node, statement, verbose=True)
            logger.info(f"Statement execution time (s): {time.time() - st0:.2f}")
        empty_time = time.time() - t0
        self.timings[op][dataset.name].append(empty_time)

        num_items = self.get_dataset_items(dataset.name)
        if num_items != 0:
            logger.interrupt(
                f"Failed to empty dataset {dataset.name} ({op}): {num_items} items left."
            )

    def truncate_dataset(self, dataset: StandaloneDatasetDef):
        statement = f"TRUNCATE DATASET {sqlpp_escape(dataset.name)}"
        self.empty_dataset(dataset, [statement], "truncate")

    def delete_from_dataset(self, dataset: StandaloneDatasetDef):
        statement = f"DELETE FROM {sqlpp_escape(dataset.name)}"
        self.empty_dataset(dataset, [statement], "delete")

    def recreate_dataset(self, dataset: StandaloneDatasetDef):
        statements = [
            f"DROP DATASET {sqlpp_escape(dataset.name)}",
            dataset.create_statement(),
        ]
        self.empty_dataset(dataset, statements, "recreate")

    @with_stats
    def access(self, datasets: list[StandaloneDatasetDef]):
        for _ in range(3):
            for d in datasets:
                self.ingest_dataset(d)
                self.truncate_dataset(d)

                self.ingest_dataset(d)
                self.delete_from_dataset(d)

                self.ingest_dataset(d)
                self.recreate_dataset(d)

        logger.info(f"Raw timings: {pretty_dict(self.timings)}")

    def summarize_timings(self):
        summary_timings = {
            op: {
                dname: {"mean": np.mean(values), "std": np.std(values)}
                for dname, values in op_timings.items()
            }
            for op, op_timings in self.timings.items()
        }
        logger.info(f"Summarized timings: {pretty_dict(summary_timings)}")

    def run(self):
        self.link_manager.create_all()
        self.create_datasets(verbose=True)
        self.create_analytics_indexes()

        standalone_datasets = self.dataset_collection.of_type(DatasetType.STANDALONE)

        self.timings = {
            op: {d.name: [] for d in standalone_datasets}
            for op in ["ingest", "truncate", "delete", "recreate"]
        }

        self.access(standalone_datasets)
        self.summarize_timings()


class RemoteDatasetTruncateTest(StandaloneDatasetTruncateTest):
    def empty_dataset(
        self,
        dataset: RemoteDatasetDef,
        statements: list[str],
        op: Literal["truncate", "recreate"],
    ):
        t0 = time.time()
        for statement in statements:
            st0 = time.time()
            self.exec_analytics_statement(self.analytics_node, statement, verbose=True)
            logger.info(f"Statement execution time (s): {time.time() - st0:.2f}")
        empty_time = time.time() - t0
        self.timings[op][dataset.name].append(empty_time)

        self.monitor.monitor_data_synced(
            self.data_node,
            dataset.source_bucket,
            self.analytics_node,
            dataset.source_scope,
            dataset.source_collection,
        )
        self.timings["ingest"][dataset.name].append(time.time() - t0)

    def recreate_dataset(self, dataset: RemoteDatasetDef):
        statements = [
            f"DROP DATASET {sqlpp_escape(dataset.name)}",
            dataset.create_statement(),
        ]
        self.empty_dataset(dataset, statements, "recreate")

    @with_stats
    def access(self, datasets: list[RemoteDatasetDef]):
        for _ in range(3):
            for d in datasets:
                self.truncate_dataset(d)
                self.recreate_dataset(d)

        logger.info(f"Raw timings: {pretty_dict(self.timings)}")

    def run(self):
        self.initial_load_and_sync()

        remote_datasets = self.dataset_collection.of_type(DatasetType.REMOTE)

        self.timings = {
            op: {d.name: [] for d in remote_datasets} for op in ["ingest", "truncate", "recreate"]
        }

        self.access(remote_datasets)
        self.summarize_timings()


class CH3Test(CH2Test):
    GSI_INDEXES = [
        ("cu_w_id_d_id_last", "customer", ("c_w_id", "c_d_id", "c_last")),
        ("di_id_w_id", "district", ("d_id", "d_w_id")),
        ("no_o_id_d_id_w_id", "neworder", ("no_o_id", "no_d_id", "no_w_id")),
        ("or_id_d_id_w_id_c_id", "orders", ("o_id", "o_d_id", "o_w_id, o_c_id")),
        ("or_w_id_d_id_c_id", "orders", ("o_w_id", "o_d_id", "o_c_id")),
        ("wh_id", "warehouse", ("w_id",)),
    ]

    FTS_INDEXES = [
        "customerFTSI",
        "itemFTSI",
        "ordersFTSI",
        "mutiCollectionFTSI",
        "nonAnalyticFTSI",
        "ngramFTSI",
    ]

    @property
    def fts_node(self) -> str:
        return self.fts_nodes[0]

    def _report_kpi(self):
        ch3_metrics = self.metrics.ch3_metrics(
            logfile=self.test_config.ch2_settings.workload,
            tclients=self.test_config.ch2_settings.tclients,
        )

        self.reporter.post(
            *self.metrics.ch2_tpm(round(ch3_metrics.tpm, 2), self.test_config.ch2_settings.tclients)
        )

        self.reporter.post(
            *self.metrics.ch2_response_time(
                round(ch3_metrics.txn_response_time, 2), self.test_config.ch2_settings.tclients
            )
        )

        if self.test_config.ch2_settings.workload == "ch3_mixed":
            self.reporter.post(
                *self.metrics.ch2_analytics_query_set_time(
                    ch3_metrics.average_cbas_query_set_time_secs,
                    self.test_config.ch2_settings.tclients,
                )
            )

            self.reporter.post(
                *self.metrics.ch3_fts_query_time(
                    round(ch3_metrics.average_fts_query_set_time_ms / 1000, 2),
                    self.test_config.ch2_settings.tclients,
                )
            )

            self.reporter.post(
                *self.metrics.ch3_fts_client_time(
                    round(ch3_metrics.average_fts_client_time_ms / 1000, 2),
                    self.test_config.ch2_settings.tclients,
                )
            )

            self.reporter.post(
                *self.metrics.ch3_fts_qph(
                    ch3_metrics.fts_qph, self.test_config.ch2_settings.tclients
                )
            )

    @with_stats
    def run_ch3(self):
        if self.test_config.cluster.enable_n2n_encryption:
            query_port = QUERY_PORT_SSL
            fts_port = FTS_PORT_SSL
            cbas_port = ANALYTICS_PORT_SSL
        else:
            query_port = QUERY_PORT
            fts_port = FTS_PORT
            cbas_port = ANALYTICS_PORT

        query_urls = [f"{node}:{query_port}" for node in self.query_nodes]
        userid, password = self.cluster_spec.rest_credentials
        conn_settings = CH2ConnectionSettings(
            userid=userid,
            password=password,
            analytics_url=f"{self.analytics_nodes[0]}:{cbas_port}",
            query_url=query_urls[0],
            multi_query_url=",".join(query_urls),
            fts_url=f"{self.fts_nodes[0]}:{fts_port}",
        )

        logger.info(f"running {self.test_config.ch2_settings.workload}")
        local.ch2_run_task(
            conn_settings,
            self.test_config.ch2_settings,
            log_file=self.test_config.ch2_settings.workload,
        )

    def create_fts_indexes(self):
        local.ch3_create_fts_index(cluster_spec=self.cluster_spec, fts_node=self.fts_node)

    def wait_for_fts_index_persistence(self):
        hosts = self.fts_nodes
        bucket = self.test_config.buckets[0]

        if self.server_info.build_tuple < (7, 6, 3, 0):
            wait_func = self.monitor.monitor_fts_index_persistence
        else:
            wait_func = self.monitor.monitor_fts_index_persistence_and_merges

        for index_name in self.FTS_INDEXES:
            wait_func(hosts=hosts, index=index_name, bucket=bucket)

    def load_ch3(self):
        if self.test_config.cluster.enable_n2n_encryption:
            query_port = QUERY_PORT_SSL
        else:
            query_port = QUERY_PORT

        query_urls = [f"{node}:{query_port}" for node in self.query_nodes]
        userid, password = self.cluster_spec.rest_credentials
        conn_settings = CH2ConnectionSettings(
            userid=userid,
            password=password,
            data_url=self.data_nodes[0],
            multi_data_url=",".join(self.data_nodes),
            query_url=query_urls[0],
            multi_query_url=",".join(query_urls),
        )

        logger.info(f"running {self.test_config.ch2_settings.workload}")
        local.ch2_load_task(conn_settings, self.test_config.ch2_settings)

    def load_kv_data(self):
        if self.test_config.ch2_settings.use_backup:
            self.restore_local()
        else:
            self.load_ch3()

    def run(self):
        local.clone_git_repo(
            repo=self.test_config.ch2_settings.repo, branch=self.test_config.ch2_settings.branch
        )

        self.initial_load_and_sync(restart_after_kv_load=True)

        self.create_gsi_indexes()
        self.wait_for_indexing()
        self.create_fts_indexes()
        self.wait_for_fts_index_persistence()

        self.run_ch3()
        if self.test_config.ch2_settings.workload != "ch3_analytics":
            self.report_kpi()


class ScanTest(AnalyticsTest):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

        self.base_path = "file:///data2/backup/analytics/STEPS/"

    def import_tables(self):
        for table in ["R", "S", "T", "U", "V"]:
            import_file = f'{self.base_path}{table}.tbl'
            local.cbimport(
                master_node=self.master_node,
                cluster_spec=self.cluster_spec,
                bucket=table,
                data_type='csv',
                data_format='',
                import_file=import_file,
                scope_collection_exp='',
                generate_key='key::%rand%',
                threads=16,
                field_separator='"|"',
                infer_types=True
            )

        table_key_map = [
            ("region", "r_regionkey"), ("nation", "n_nationkey"), ("supplier", "s_suppkey"),
            ("customer", "c_custkey"), ("part", "p_partkey"),
            ("partsupp", "ps_partkey%:%ps_suppkey"),
            ("orders", "o_orderkey"), ("lineitem", "l_orderkey%:%l_linenumber")
        ]

        for mapping in table_key_map:
            import_file = f'{self.base_path}TPCH/{mapping[0]}.tbl'
            generate_key = f'key::%{mapping[1]}%'
            local.cbimport(
                master_node=self.master_node,
                cluster_spec=self.cluster_spec,
                bucket=mapping[0],
                data_type='csv',
                data_format='',
                import_file=import_file,
                scope_collection_exp='',
                generate_key=generate_key,
                threads=16,
                field_separator='"|"',
                infer_types=True
            )

    def create_and_analyze_datasets(self):
        for script in ["cr_datasets", "cr_indexesRSTUV", "analyze"]:
            script_file = f'{self.base_path.replace("file://", "")}{script}.sql'
            local.cbq(
                node=self.analytics_node,
                cluster_spec=self.cluster_spec,
                script=script_file
            )

    def _report_kpi(self, time_taken, sql_suite):
        self.reporter.post(
            *self.metrics.analytics_time_taken(time_taken, sql_suite)
        )

    @with_stats
    @timeit
    def all_operations(self, sql_suite):
        path = f"/data2/backup/analytics/SQL/{sql_suite}.sql"
        logger.info(f"Executing {sql_suite}.sql...")
        local.cbq(
            node=self.analytics_node,
            cluster_spec=self.cluster_spec,
            script=path
        )

    def sync(self):
        self.link_manager.disconnect(self.couchbase_link_name)
        self.create_and_analyze_datasets()
        self.link_manager.connect(self.couchbase_link_name)

        for bucket in self.test_config.buckets:
            self.monitor.monitor_data_synced(self.data_node, bucket, self.analytics_node)

    def run(self):
        self.restore_local()
        self.import_tables()
        self.sync()
        sql_suite = self.test_config.access_settings.sql_suite
        time_taken = self.all_operations(sql_suite)
        self.report_kpi(time_taken, sql_suite)


class ScanSweepTest(ScanTest):
    def run(self):
        self.restore_local()
        self.import_tables()
        self.sync()

        sweep = self.test_config.sweep_settings
        test_dir = os.path.dirname(self.test_config.fname)
        for i, test_name in enumerate(sweep.values):
            if i:
                time.sleep(sweep.cooldown)
            # Each value is a ScanTest config: post under its KPI id and ShowFast title.
            suite_config = TestConfig()
            suite_config.parse(os.path.join(test_dir, f"{test_name}.test"))
            self.test_config.name = suite_config.name
            self.test_config.config["showfast"] = suite_config.config["showfast"]
            sql_suite = suite_config.access_settings.sql_suite
            time_taken = self.all_operations(sql_suite)
            self.report_kpi(time_taken, sql_suite)


class ColumnarVectorSearchTest(AnalyticsTest):
    """VTREE build and ANN query KPIs (latency, QPS, Recall@k) on a staged vector dataset.

    The query set and exact ground truth are read from `ground_truth_s3_path`.
    """

    _metric_id_suffix: Optional[str] = None

    _top_k_override: Optional[int] = None

    PREDICATE_SELECTIVITY_TOLERANCE = 0.001
    FEASIBILITY_SAMPLE = 20
    WARMUP_QUERIES = 20
    FAIL_FAST_ERRORS = 10
    CLIENT_TIMEOUT_GRACE_S = 60
    GROUND_TRUTH_DIR = "./vector_ground_truth"
    MIN_RECALL_QUERIES = 100
    ITEMS_COLLECTION = "items"
    JOIN_KEY = "parent_asin"
    DEFAULT_SCENARIO = "unfiltered"
    # storageBuffercacheSize defaults to 1/6 of analytics_mem_quota.
    BUFFER_CACHE_QUOTA_SHARE = 0.167

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.vector_settings: ColumnarVectorSettings = self.test_config.columnar_vector_settings
        self.vector_collection = self.vector_settings.vector_collection
        self.vector_scope = self.vector_settings.vector_scope
        self.vector_index_name = f"ix_{self.vector_collection}_vtree"
        self._index_overrides: dict = {}
        self.filtered_predicates: dict[str, str] = {}
        self._lid: Optional[np.ndarray] = None
        self._lid_buckets: tuple[np.ndarray, list[str]] = (np.array([]), [])

    @staticmethod
    def predicate_to_sqlpp(spec: dict, field_prefix: str = "r") -> str:
        """Translate a predicates.json expression (eq, ne, le, ge, and) into SQL++.

        Must match the ground truth's semantics: `ne None` is IS KNOWN, `eq None` is IS UNKNOWN.
        """
        op = spec["op"]
        if op in ("and", "or"):
            clauses = [
                ColumnarVectorSearchTest.predicate_to_sqlpp(c, field_prefix)
                for c in spec["clauses"]
            ]
            return f" {op.upper()} ".join(f"({c})" for c in clauses)

        field = f"{field_prefix}.{spec['field']}"
        value = spec["value"]
        if value is None:
            return f"{field} IS {'KNOWN' if op == 'ne' else 'UNKNOWN'}"
        literal = json.dumps(value)
        sql_op = {"eq": "=", "ne": "!=", "le": "<=", "ge": ">="}.get(op)
        if sql_op is None:
            raise ValueError(f"unsupported predicate op for SQL++: {op}")
        return f"{field} {sql_op} {literal}"

    def load_filtered_predicates(self) -> dict[str, str]:
        path = f"{self.GROUND_TRUTH_DIR}/predicates.json"
        if not os.path.exists(path):
            logger.warning(
                f"{path} not found; skipping filtered scenarios. Stage predicates.json "
                f"alongside the ground truth to enable them."
            )
            return {}
        with open(path) as f:
            specs = json.load(f)
        predicates = {name: self.predicate_to_sqlpp(spec) for name, spec in specs.items()}
        logger.info(f"loaded {len(predicates)} filter predicates: {list(predicates)}")
        return predicates

    @property
    def vector_index(self) -> VectorIndexDef:
        vs = self.vector_settings
        opts = {"train_list_fraction": vs.train_list_fraction, "epsilon": vs.epsilon}
        opts.update(self._index_overrides)
        return VectorIndexDef(
            name=self.vector_index_name,
            collection=self.vector_collection,
            vector_field=vs.vector_field,
            dimension=vs.vector_dimension,
            similarity=vs.vector_similarity,
            include_fields=tuple(vs.include_fields),
            seed=vs.vector_index_seed,
            **opts,
        )

    BUILD_PROGRESS_INTERVAL_S = 300

    # CREATE INDEX blocks silently; logging storage growth tells a long build from a hang.
    def _log_build_progress(self, stop: threading.Event):
        t0 = time.time()
        last = self.get_columnar_storage_bytes()
        while not stop.wait(self.BUILD_PROGRESS_INTERVAL_S):
            try:
                now = self.get_columnar_storage_bytes()
                mins = (time.time() - t0) / 60
                if now is None or now < 0:
                    logger.info(f"VTREE build: {mins:.0f} min elapsed (storage size unavailable)")
                    continue
                delta = (now - last) / 1e9 if last and last > 0 else 0.0
                logger.info(
                    f"VTREE build: {mins:.0f} min elapsed, storage {now / 1e9:.1f} GB "
                    f"({delta:+.2f} GB in the last {self.BUILD_PROGRESS_INTERVAL_S // 60} min)"
                )
                last = now
            except Exception as e:
                logger.info(f"VTREE build: progress probe failed ({e})")

    @with_stats
    @timeit
    def create_vector_index(self):
        statement = self.vector_index.create_statement()
        logger.info(f"Creating VTREE index: {statement}")
        stop = threading.Event()
        monitor = threading.Thread(target=self._log_build_progress, args=(stop,), daemon=True)
        monitor.start()
        try:
            return self._create_vector_index_blocking(statement)
        finally:
            stop.set()

    def _drop_existing_index(self):
        statement = self.vector_index.drop_statement()
        logger.info(f"Dropping VTREE index before rebuild: {statement}")
        resp = self.exec_analytics_statement(
            self.analytics_node, statement, verbose=True, with_retry=False
        )
        if not resp.ok:
            logger.warning(
                f"DROP INDEX returned {resp.status_code}: {resp.text}. Continuing -- the "
                f"following CREATE INDEX will fail loudly if the old index is still present."
            )

    def _create_vector_index_blocking(self, statement: str):
        resp = self.exec_analytics_statement(
            self.analytics_node, statement, verbose=True, with_retry=False
        )
        if not resp.ok:
            raise VectorIndexRejected(
                f"CREATE INDEX ... TYPE VTREE failed ({resp.status_code}): {resp.text}"
            )

    def get_columnar_storage_bytes(self) -> Optional[int]:
        settings = self.rest.get_analytics_settings(self.analytics_node)
        if not (bucket := settings.get("blobStorageBucket")):
            logger.warning("No blobStorageBucket in analytics settings; skipping index size")
            return None
        scheme = settings.get("blobStorageScheme", "s3")
        # No per-index size stat exists, so index size is bucket growth across CREATE INDEX.
        _, size = get_cloud_storage_bucket_stats(
            f"{scheme}://{bucket}", az_storage_acc=self.cluster_spec.azure_storage_account
        )
        return size if size >= 0 else None

    IO_SETTLE_TIMEOUT_S = 3600
    STORAGE_SETTLE_POLL_S = 60
    STORAGE_SETTLE_READS = 3

    def get_settled_storage_bytes(self, label: str) -> Optional[int]:
        """Storage size once pending IO has drained and the bucket size stops changing.

        Bounded by IO_SETTLE_TIMEOUT_S; on timeout the last reading is returned.
        """
        t0 = time.time()
        settled = self.monitor.monitor_cbas_pending_ops(
            self.analytics_nodes, timeout=self.IO_SETTLE_TIMEOUT_S
        )
        sizes = [self.get_columnar_storage_bytes()]
        while sizes[-1] is not None:
            recent = sizes[-self.STORAGE_SETTLE_READS :]
            if len(recent) == self.STORAGE_SETTLE_READS and len(set(recent)) == 1:
                break
            if time.time() - t0 > self.IO_SETTLE_TIMEOUT_S:
                settled = False
                break
            time.sleep(self.STORAGE_SETTLE_POLL_S)
            sizes.append(self.get_columnar_storage_bytes())

        size = sizes[-1]
        if size is None:
            return None
        elapsed = time.time() - t0
        if settled:
            logger.info(
                f"Storage {label}: {size / 1e9:.2f} GB, settled after {elapsed:.0f}s "
                f"(no pending IO, {self.STORAGE_SETTLE_READS} identical reads)"
            )
        else:
            logger.warning(
                f"Storage {label}: {size / 1e9:.2f} GB, NOT settled after {elapsed:.0f}s. "
                f"Pending IO or a changing bucket may make this reading too high."
            )
        return size

    def report_index_size(
        self, storage_before: Optional[int], index_type: str = "VTREE"
    ) -> Optional[int]:
        storage_after = self.get_settled_storage_bytes("after index build")
        if storage_before is None or storage_after is None:
            logger.warning("Columnar storage size unavailable; skipping index size KPI")
            return None
        # Object-storage writes land asynchronously; a non-positive delta is not yet flushed.
        if (delta := storage_after - storage_before) <= 0:
            logger.warning(
                f"Columnar storage grew by {delta} bytes across the index build; "
                f"skipping index size KPI"
            )
            return None
        logger.info(f"{index_type} index size: {delta / 1e9:.2f} GB")
        self.reporter.post(
            *self.metrics.columnar_vector_index_size(
                delta, index_type, self._metric_id_suffix, self._kpi_suffix()
            )
        )
        return delta

    def ground_truth_files(self) -> list[str]:
        return ["query_emb.npy", "ground_truth_ids.npy"]

    def fetch_ground_truth_file(self, filename: str, required: bool = True) -> bool:
        s3_path = self.vector_settings.ground_truth_s3_path
        dest = os.path.join(self.GROUND_TRUTH_DIR, filename)
        if os.path.exists(dest):
            return True
        logger.info(f"Downloading {s3_path}{filename} to {dest}")
        if run_aws_cli_command(f"s3 cp {s3_path}{filename} {dest}") is None:
            if required:
                logger.interrupt(f"Failed to download {s3_path}{filename}")
            logger.warning(f"Optional file {s3_path}{filename} not available")
            return False
        return True

    def download_query_and_ground_truth_files(self):
        os.makedirs(self.GROUND_TRUTH_DIR, exist_ok=True)
        for filename in self.ground_truth_files():
            self.fetch_ground_truth_file(filename)

        self.fetch_ground_truth_file("ground_truth_scores.npy", required=False)

        if self.vector_settings.run_filtered_scenarios and self.fetch_ground_truth_file(
            "predicates.json", required=False
        ):
            self.filtered_predicates = self.load_filtered_predicates()
            for name in self.filtered_predicates:
                self.fetch_ground_truth_file(f"gt_{name}_ids.npy")
            self.fetch_ground_truth_file("selectivity.json", required=False)

    def assert_predicate_selectivity(self):
        """Interrupt if a predicate selects a different row count than its ground-truth mask.

        A mismatch would score filtered recall against the wrong truth set.
        """
        path = f"{self.GROUND_TRUTH_DIR}/selectivity.json"
        if not os.path.exists(path):
            logger.warning(
                f"{path} not found -- filter predicates cannot be validated against the "
                f"masks their ground truth was built from. Filtered recall from this run "
                f"is UNVERIFIED. Stage selectivity.json to enable the check."
            )
            return

        with open(path) as f:
            expected = json.load(f)["predicates"]

        for name, where_clause in self.filtered_predicates.items():
            if name not in expected:
                logger.warning(f"selectivity.json has no entry for '{name}'; not validated")
                continue
            statement = (
                f"SELECT VALUE COUNT(1) FROM {self.vector_collection} r WHERE {where_clause}"
            )
            resp = self.exec_analytics_statement(self.analytics_node, statement)
            actual = int(resp.json()["results"][0])
            want = expected[name]["count"]
            if want:
                drift = abs(actual - want) / want
            else:
                drift = 0.0 if actual == 0 else math.inf
            logger.info(
                f"Predicate '{name}': {actual} rows vs {want} in the mask "
                f"({drift * 100:.3f}% drift) -- {where_clause}"
            )
            if drift > self.PREDICATE_SELECTIVITY_TOLERANCE:
                logger.interrupt(
                    f"Predicate '{name}' selects {actual} rows but its ground truth was built "
                    f"from a mask of {want} ({drift * 100:.2f}% drift, tolerance "
                    f"{self.PREDICATE_SELECTIVITY_TOLERANCE * 100:.2f}%). Recall would be "
                    f"measured against the wrong truth set. SQL++ was: {where_clause}"
                )

    def _build_ann_query(
        self,
        query_vector: np.ndarray,
        min_probe_fraction: float,
        where_clause: Optional[str],
        structure: str = "simple",
        k_multiplier: Optional[int] = None,
    ) -> str:
        vs = self.vector_settings
        vec_literal = json.dumps([round(float(x), 6) for x in query_vector])
        where = f"WHERE {where_clause} " if where_clause else ""
        ann = (
            f"ann_distance(r.{vs.vector_field}, {vec_literal}, "
            f'"{vs.vector_similarity}", {min_probe_fraction}, '
            f"{vs.k_multiplier if k_multiplier is None else k_multiplier})"
        )

        top_k = self._top_k_override or vs.top_k_results
        if structure == "simple":
            return (
                f"SELECT VALUE r.doc_id FROM {self.vector_collection} r {where}"
                f"ORDER BY {ann} LIMIT {top_k}"
            )

        nn = (
            f"WITH nn AS (SELECT r.doc_id AS doc_id, r.{self.JOIN_KEY} AS {self.JOIN_KEY}, "
            f"r.rating AS rating FROM {self.vector_collection} r {where}"
            f"ORDER BY {ann} LIMIT {top_k})"
        )
        doc_ids = "(SELECT VALUE n.doc_id FROM nn n) AS doc_ids"

        if structure == "medium":
            return (
                f"{nn} SELECT {doc_ids}, "
                f"(SELECT n.rating AS rating, COUNT(*) AS cnt FROM nn n "
                f"GROUP BY n.rating) AS by_rating"
            )
        if structure == "complex":
            return (
                f"{nn} SELECT {doc_ids}, "
                f"(SELECT i.main_category AS category, COUNT(*) AS cnt, "
                f"AVG(i.price) AS avg_price "
                f"FROM nn n JOIN {self.ITEMS_COLLECTION} i "
                # Without indexnl the optimiser hash-joins against a full scan of items.
                f"ON n.{self.JOIN_KEY} /*+ indexnl */ = i.{self.JOIN_KEY} "
                f"GROUP BY i.main_category) AS by_category"
            )
        raise ValueError(f"unknown query structure: {structure}")

    @staticmethod
    def _extract_doc_ids(results: list, structure: str) -> list:
        if structure == "simple":
            return results
        if not results:
            return []
        return results[0].get("doc_ids", []) or []

    @staticmethod
    def _server_elapsed_ms(payload: dict) -> Optional[float]:
        raw = (payload.get("metrics") or {}).get("elapsedTime")
        if not isinstance(raw, str) or math.isnan(secs := parse_duration_to_secs(raw)):
            return None
        return secs * 1000

    def capture_query_plan(self, statement: str, label: str, host: Optional[str] = None):
        if not self.vector_settings.capture_query_plans:
            return
        safe = re.sub(r"[^A-Za-z0-9_.-]+", "_", label).strip("_")
        # .log so the job's artifact glob archives it.
        path = f"query_plan_{safe}.log"
        try:
            resp = self.exec_analytics_statement(
                host or self.analytics_node,
                f"EXPLAIN {statement}",
                params={"timeout": self.vector_settings.query_timeout},
            )
            resp.raise_for_status()
            plan = resp.json()
            with open(path, "w") as f:
                json.dump({"label": label, "statement": statement, "plan": plan}, f, indent=2)
        except Exception as e:
            logger.warning(f"Could not capture query plan for '{label}': {e}")
            return
        logger.info(
            f"Query plan for '{label}' (also written to {path}):\n{json.dumps(plan, indent=2)}"
        )

    @staticmethod
    def _cache_stats(payload: dict) -> tuple[Optional[int], Optional[float]]:
        metrics = payload.get("metrics") or {}
        reads = metrics.get("bufferCachePageReadCount")
        ratio = metrics.get("bufferCacheHitRatio")
        if isinstance(ratio, str):
            try:
                ratio = float(ratio.rstrip("%"))
            except ValueError:
                ratio = None
        return (int(reads) if isinstance(reads, (int, float)) else None, ratio)

    def _run_single_query(
        self, statement: str, host: Optional[str] = None
    ) -> tuple[list, float, Optional[float], Optional[int], Optional[float]]:
        t0 = time.time()
        resp = self.exec_analytics_statement(
            host or self.analytics_node,
            statement,
            params={"timeout": self.vector_settings.query_timeout},
            with_retry=False,
            request_timeout=self.vector_settings.query_timeout_s + self.CLIENT_TIMEOUT_GRACE_S,
        )
        client_ms = (time.time() - t0) * 1000
        if not resp.ok:
            try:
                errors = resp.json().get("errors") or []
            except ValueError:
                errors = []
            detail = "; ".join(f"{e.get('code')} {e.get('msg')}" for e in errors) or resp.text[:300]
            raise RuntimeError(f"HTTP {resp.status_code}: {detail}")
        payload = resp.json()
        reads, ratio = self._cache_stats(payload)
        return (
            payload.get("results", []),
            client_ms,
            self._server_elapsed_ms(payload),
            reads,
            ratio,
        )

    def run_ann_queries(
        self,
        query_emb: np.ndarray,
        min_probe_fraction: float,
        concurrency: int,
        where_clause: Optional[str] = None,
        structure: str = "simple",
        k_multiplier: Optional[int] = None,
        plan_label: str = "",
    ) -> tuple[list, list, list, list, float]:
        """Run the query set within scenario_budget_s and return what completed.

        On expiry, unstarted queries are cancelled; running ones finish under the client timeout.
        """
        # A list is one predicate per query, each scored against its own ground truth.
        if isinstance(where_clause, (list, tuple, np.ndarray)):
            where_clauses = list(where_clause)
            if len(where_clauses) != len(query_emb):
                logger.interrupt(
                    f"{len(where_clauses)} per-query predicates for {len(query_emb)} "
                    f"queries -- they must align, or recall is computed against "
                    f"mismatched ground truth."
                )
        else:
            where_clauses = [where_clause] * len(query_emb)

        statements = [
            self._build_ann_query(vec, min_probe_fraction, wc, structure, k_multiplier)
            for vec, wc in zip(query_emb, where_clauses)
        ]
        result_ids_list = [[] for _ in statements]
        client_ms = [0.0] * len(statements)
        server_ms = [0.0] * len(statements)
        completed = []
        budget = self.vector_settings.scenario_budget_s

        # One node admits ~16 requests (analyticsHttpThreadCount), so spread over all nodes.
        query_nodes = self.analytics_nodes or [self.analytics_node]
        logger.info(
            f"Distributing {len(statements)} queries over {len(query_nodes)} analytics "
            f"node(s) at concurrency {concurrency}: {', '.join(query_nodes)}"
        )

        if plan_label and statements:
            self.capture_query_plan(statements[0], plan_label, query_nodes[0])

        page_reads: list[int] = []
        hit_ratios: list[float] = []

        t0 = time.time()
        failures = 0
        pool = ThreadPoolExecutor(max_workers=concurrency)
        try:
            futures = {
                pool.submit(self._run_single_query, s, query_nodes[i % len(query_nodes)]): i
                for i, s in enumerate(statements)
            }
            try:
                for future in as_completed(futures, timeout=budget):
                    i = futures[future]
                    try:
                        results, client_ms[i], srv, reads, ratio = future.result()
                        if reads is not None:
                            page_reads.append(reads)
                        if ratio is not None:
                            hit_ratios.append(ratio)
                        result_ids_list[i] = self._extract_doc_ids(results, structure)
                        server_ms[i] = srv if srv is not None else client_ms[i]
                        completed.append(i)
                    except Exception as e:
                        failures += 1
                        logger.error(f"ANN query {i} failed: {e}")
                        if not completed and failures >= self.FAIL_FAST_ERRORS:
                            logger.error(
                                f"The first {failures} queries of this scenario all failed; "
                                f"abandoning it rather than running the remaining "
                                f"{len(statements) - failures}. Last error: {e}"
                            )
                            break
                    if len(completed) == self.FEASIBILITY_SAMPLE:
                        rate = len(completed) / max(time.time() - t0, 1e-9)
                        projected = len(statements) / rate
                        if projected > budget:
                            logger.warning(
                                f"At {rate:.2f} queries/s this scenario needs "
                                f"{projected / 3600:.1f} h to reach {len(statements)} queries, "
                                f"but the budget is {budget}s -- it will stop early with roughly "
                                f"{int(rate * budget)} queries. Lower num_queries or raise "
                                f"scenario_budget_s if the full set is required."
                            )
            except FuturesTimeoutError:
                cancelled = sum(1 for f in futures if f.cancel())
                logger.warning(
                    f"Scenario budget of {budget}s expired after {len(completed)} of "
                    f"{len(statements)} queries ({cancelled} cancelled). Reporting over the "
                    f"completed queries only -- raise scenario_budget_s or lower num_queries "
                    f"if this shape needs the full set."
                )
        finally:
            pool.shutdown(wait=True, cancel_futures=True)

        wall_time = time.time() - t0
        if page_reads:
            logger.info(
                f"Buffer cache over {len(page_reads)} queries: "
                f"{sum(page_reads):,} page reads total, "
                f"{sum(page_reads) / len(page_reads):,.0f} mean per query"
                + (
                    f", hit ratio {sum(hit_ratios) / len(hit_ratios):.2f}% mean"
                    if hit_ratios
                    else ""
                )
            )
        completed.sort()
        return (
            [result_ids_list[i] for i in completed],
            [client_ms[i] for i in completed],
            [server_ms[i] for i in completed],
            completed,
            wall_time,
        )

    def load_lid_estimates(self) -> Optional[np.ndarray]:
        path = f"{self.GROUND_TRUTH_DIR}/ground_truth_scores.npy"
        if not os.path.exists(path):
            logger.warning(f"{path} not present -- per-LID-bucket recall will be skipped")
            return None

        # Estimated over the whole file so bucket edges do not depend on num_queries.
        scores = np.load(path).astype(np.float64)
        if scores.ndim != 2 or scores.shape[1] < 3:
            logger.warning(f"unexpected ground_truth_scores shape {scores.shape}; skipping LID")
            return None

        first, last = np.nanmedian(scores[:, 0]), np.nanmedian(scores[:, -1])
        if first > last:
            logger.info(
                f"ground_truth_scores looks like similarity (median {first:.4f} -> {last:.4f} "
                f"across neighbours); converting to cosine distance as 1 - s"
            )
            scores = 1.0 - scores
        else:
            logger.info(
                f"ground_truth_scores looks like distance (median {first:.4f} -> {last:.4f})"
            )

        lid = estimate_lid(scores)
        good = np.isfinite(lid)
        if not good.any():
            logger.warning("no usable LID estimates (degenerate neighbour distances); skipping")
            return None
        logger.info(
            f"LID over {int(good.sum())} queries: min {np.nanmin(lid):.2f}, "
            f"median {np.nanmedian(lid):.2f}, max {np.nanmax(lid):.2f}"
        )
        return lid

    def report_recall_by_lid_bucket(
        self,
        recalls: np.ndarray,
        completed: list,
        min_probe_fraction: float,
        title: str,
        id_parts: tuple,
    ):
        if self._lid is None:
            return
        top_k = self._top_k_override or self.vector_settings.top_k_results
        idx, names = self._lid_buckets
        idx = idx[completed]
        for i, name in enumerate(names):
            sel = (idx == i) & np.isfinite(recalls)
            if not sel.any():
                logger.warning(f"LID bucket {name}: no completed queries in scenario {title}")
                continue
            value = float(recalls[sel].mean())
            logger.info(
                f"Recall@{top_k} for {title}, {name}: {value:.3f} over {int(sel.sum())} queries"
            )
            self.reporter.post(
                *self.metrics.n1ql_vector_recall_and_accuracy(
                    top_k,
                    min_probe_fraction,
                    value,
                    "Recall",
                    f"{title}_{name}",
                    metric_id_suffix=self._kpi_suffix(*id_parts, f"lid{i}"),
                )
            )

    # Equal-count buckets, so every bucket has enough queries for a recall mean.
    def lid_bucket_labels(self, lid: np.ndarray) -> tuple[np.ndarray, list[str]]:
        n = self.vector_settings.lid_buckets
        good = np.isfinite(lid)
        edges = np.nanquantile(lid[good], np.linspace(0, 1, n + 1))
        edges[0], edges[-1] = -np.inf, np.inf
        idx = np.full(lid.shape, -1, dtype=int)
        idx[good] = np.clip(np.searchsorted(edges[1:-1], lid[good], side="right"), 0, n - 1)
        bounds = ["min"] + [f"{e:.1f}" for e in edges[1:-1]] + ["max"]
        names = [f"lid{i}_{bounds[i]}-{bounds[i + 1]}" for i in range(n)]
        for i, name in enumerate(names):
            logger.info(f"LID bucket {name}: {int((idx == i).sum())} queries")
        return idx, names

    # The default scenario and each sweep's first value stay out of the ID, so existing IDs hold.
    def _kpi_suffix(self, *parts: Optional[str]) -> Optional[str]:
        suffix = "_".join(p for p in (self._metric_id_suffix, *parts) if p)
        return suffix.replace(".", "").replace("=", "").replace(",", "_") or None

    def _report_scenario_recall(
        self,
        result_ids_list: list,
        ground_truth_ids: np.ndarray,
        completed: list,
        min_probe_fraction: float,
        title: str,
        id_parts: tuple,
    ):
        if len(completed) < self.MIN_RECALL_QUERIES:
            logger.warning(
                f"Scenario '{title}' completed only {len(completed)} of {len(ground_truth_ids)} "
                f"queries (< {self.MIN_RECALL_QUERIES}); not reporting recall from a sample "
                f"biased toward fast queries. Lower num_queries or raise scenario_budget_s."
            )
            return
        top_k = self._top_k_override or self.vector_settings.top_k_results
        gt_depth = ground_truth_ids.shape[1] if ground_truth_ids.ndim == 2 else 0
        if gt_depth and top_k > gt_depth:
            logger.info(
                f"{title}: k={top_k} exceeds the ground truth's depth of {gt_depth}; "
                f"SUPPRESSING Recall@{top_k}. Latency and QPS are unaffected."
            )
            return

        recalls = per_query_recall(result_ids_list, ground_truth_ids[completed], top_k)
        recall = float(np.nanmean(recalls)) if np.isfinite(recalls).any() else 0.0
        self.report_recall_by_lid_bucket(recalls, completed, min_probe_fraction, title, id_parts)
        self.reporter.post(
            *self.metrics.n1ql_vector_recall_and_accuracy(
                top_k,
                min_probe_fraction,
                recall,
                "Recall",
                title,
                metric_id_suffix=self._kpi_suffix(*id_parts),
            )
        )

    @with_stats
    def query_scenario(self, *args, **kwargs):
        return self.run_ann_queries(*args, **kwargs)

    def warm_up(
        self,
        query_emb: np.ndarray,
        min_probe_fraction: float,
        where_clause: Optional[str],
        structure: str,
        k_multiplier: Optional[int],
    ):
        n = min(self.WARMUP_QUERIES, len(query_emb))
        if isinstance(where_clause, (list, tuple, np.ndarray)):
            where_clause = where_clause[:n]
        t0 = time.time()
        _, _, _, completed, _ = self.run_ann_queries(
            query_emb[:n], min_probe_fraction, 1, where_clause, structure, k_multiplier
        )
        logger.info(f"Warm-up: {len(completed)} of {n} untimed queries in {time.time() - t0:.1f}s")

    def _run_scenario(
        self,
        query_emb: np.ndarray,
        ground_truth_ids: np.ndarray,
        min_probe_fraction: float,
        where_clause: Optional[str],
        label: str,
        structure: str = "simple",
        k_multiplier: Optional[int] = None,
    ):
        if len(query_emb) != len(ground_truth_ids):
            logger.interrupt(
                f"Scenario '{label}': {len(query_emb)} query vectors but {len(ground_truth_ids)} "
                f"ground truth rows. Both are indexed by query position and must match."
            )
        vs = self.vector_settings
        title = f"{self._metric_id_suffix}_{label}" if self._metric_id_suffix else label
        scenario = None if label == self.DEFAULT_SCENARIO else label
        probe_tag = (
            f"probe{min_probe_fraction}"
            if min_probe_fraction != vs.min_probe_fractions[0]
            else None
        )
        kpi_title = (
            f"{title}_probe{min_probe_fraction}" if len(vs.min_probe_fractions) > 1 else title
        )
        run_queries = self.query_scenario if vs.query_phase_stats else self.run_ann_queries
        self.warm_up(query_emb, min_probe_fraction, where_clause, structure, k_multiplier)
        for concurrency in vs.query_concurrencies:
            logger.info(
                f"Running ANN queries: {title}, min_probe_fraction={min_probe_fraction}, "
                f"concurrency={concurrency}"
            )
            result_ids_list, client_ms, server_ms, completed, wall_time = run_queries(
                query_emb,
                min_probe_fraction,
                concurrency,
                where_clause,
                structure,
                k_multiplier,
                plan_label=f"{title}_probe{min_probe_fraction}"
                if concurrency == vs.query_concurrencies[0]
                else "",
            )
            if not completed:
                logger.warning(f"Scenario '{title}' c={concurrency} completed no queries")
                continue
            n = len(completed)
            logger.info(
                f"Scenario '{title}' c={concurrency}: {n} queries in {wall_time:.1f}s "
                f"({n / wall_time:.2f} QPS); latency mean client "
                f"{sum(client_ms) / n:.0f} ms vs server {sum(server_ms) / n:.0f} ms"
            )

            # Every concurrency runs the same queries, so recall is reported for the first only.
            if concurrency == vs.query_concurrencies[0]:
                self._report_scenario_recall(
                    result_ids_list,
                    ground_truth_ids,
                    completed,
                    min_probe_fraction,
                    f"{title}_c{concurrency}",
                    (scenario,),
                )

            if concurrency == 1:
                p99_ms = float(np.percentile(server_ms, 99))
                logger.info(
                    f"P99 latency {p99_ms:.0f} ms server-side "
                    f"({float(np.percentile(client_ms, 99)):.0f} ms as measured client-side)"
                )
                self.reporter.post(
                    *self.metrics.columnar_vector_query_latency(
                        99, p99_ms, concurrency, kpi_title, self._kpi_suffix(scenario, probe_tag)
                    )
                )
            else:
                qps = n / wall_time if wall_time > 0 else 0.0
                self.reporter.post(
                    *self.metrics.columnar_vector_qps(
                        qps, concurrency, kpi_title, self._kpi_suffix(scenario, probe_tag)
                    )
                )

    def _copy_phase(self, reviews_include: list, with_items: bool) -> tuple[int, float]:
        datasets = self.dataset_collection.of_type(DatasetType.STANDALONE)
        override = {}
        for dataset in datasets:
            if dataset.name == self.vector_collection:
                override[dataset.name] = reviews_include
            elif with_items:
                override[dataset.name] = dataset.file_include or self.ext_data_settings.file_include
        return self.copy_data_from_object_store(datasets, include_override=override)

    # COPY INTO matching no files still returns 200; fail here, not at CREATE INDEX.
    def assert_datasets_not_empty(self):
        for dataset in self.dataset_collection.of_type(DatasetType.STANDALONE):
            count = self.get_dataset_items(dataset.name)
            if count == 0:
                include = dataset.file_include or self.ext_data_settings.file_include
                logger.interrupt(
                    f"Collection '{dataset.name}' ingested 0 items -- COPY INTO matched no "
                    f"objects. PATH='{dataset.object_store_path}' include={include}. "
                    f"Check the path and include globs against the actual object keys."
                )
            logger.info(f"Collection '{dataset.name}' contains {count} items")

    def get_buffer_cache_bytes(self) -> Optional[int]:
        try:
            config = self.rest.get_analytics_config(self.analytics_node, "node")
        except Exception as e:
            logger.warning(f"Could not read analytics node config: {e}")
            return None
        if (size := config.get("storageBuffercacheSize")) is None:
            logger.warning(
                "storageBuffercacheSize absent from the analytics node config; "
                f"available keys: {sorted(config)[:20]}"
            )
            return None
        return int(size)

    # Heuristic: train_list_fraction of the rows, one float32 vector each.
    def training_bytes_per_doc(self) -> float:
        vs = self.vector_settings
        return vs.train_list_fraction * vs.vector_dimension * 4

    def buffer_cache_advice(self, doc_count: int, cache_bytes: int) -> str:
        vs = self.vector_settings
        need_mib = int(
            doc_count * self.training_bytes_per_doc() / self.BUFFER_CACHE_QUOTA_SHARE / (1 << 20)
        )
        max_tlf = cache_bytes / (doc_count * vs.vector_dimension * 4)
        return (
            f"Raise analytics_mem_quota (currently "
            f"{self.test_config.cluster.analytics_mem_quota} MiB) to >= {need_mib} MiB, or lower "
            f"train_list_fraction to <= {max_tlf:.4f}."
        )

    def assert_buffer_cache_fits_training_sample(self, doc_count: int):
        """Interrupt before ANALYZE if the VTREE training sample cannot fit in the buffer cache.

        Otherwise CREATE INDEX fails with an opaque code 25000 once the slow ANALYZE is done.
        """
        if (cache := self.get_buffer_cache_bytes()) is None:
            logger.warning("Skipping the buffer-cache preflight -- size unknown")
            return

        vs = self.vector_settings
        sample = doc_count * self.training_bytes_per_doc()
        gib = 1 << 30
        nodes = len(self.analytics_nodes)
        aggregate = cache * nodes
        logger.info(
            f"Buffer cache {cache / gib:.2f} GiB per node x {nodes} node(s) = "
            f"{aggregate / gib:.2f} GiB; VTREE training sample for {doc_count} docs at "
            f"train_list_fraction={vs.train_list_fraction} is ~{sample / gib:.2f} GiB "
            f"({sample / cache:.2f}x one node's cache). One node's cache supports up to "
            f"~{int(cache / self.training_bytes_per_doc())} docs."
        )
        if cache < sample <= aggregate:
            logger.warning(
                f"VTREE training sample (~{sample / gib:.2f} GiB) exceeds one node's buffer "
                f"cache ({cache / gib:.2f} GiB) but fits the {nodes}-node aggregate "
                f"({aggregate / gib:.2f} GiB); CREATE INDEX fails with code 25000 if the "
                f"trainer does not distribute its sample."
            )
        if sample > aggregate:
            logger.interrupt(
                f"VTREE training sample (~{sample / gib:.2f} GiB) exceeds the analytics "
                f"buffer cache ({cache / gib:.2f} GiB). "
                f"{self.buffer_cache_advice(doc_count, cache)} Or set storageBuffercacheSize "
                f"explicitly in [analytics]."
            )

    # VTREE creation fails (code 24001) until the collection is analyzed, whatever use_cbo.
    def prepare_vector_index_build(self):
        self.assert_buffer_cache_fits_training_sample(
            self.get_dataset_items(self.vector_collection)
        )
        self.analyze_datasets(
            self.test_config.analytics_settings.cbo_sample_size,
            self.test_config.analytics_settings.cbo_sample_seed,
            self.test_config.analytics_settings.cbo_sample_method,
            verbose=True,
        )

    def build_vector_index(self) -> tuple[float, Optional[int]]:
        storage_before = self.get_settled_storage_bytes("before index build")
        build_time = self.create_vector_index()
        self.reporter.post(
            *self.metrics.columnar_vector_index_build_time(
                build_time, self._metric_id_suffix, self._kpi_suffix()
            )
        )
        return build_time, self.report_index_size(storage_before)

    def setup_build_after_full_ingest(self):
        ingestion_stats = self.initial_load_and_sync(create_indexes=False)
        self.report_ingestion_kpi(ingestion_stats)

        self.assert_datasets_not_empty()
        self.prepare_vector_index_build()
        self.build_vector_index()

    def setup_build_after_seed(self):
        vs = self.vector_settings
        self.link_manager.create_all()
        self.create_datasets(verbose=len(self.datasets) <= 25)

        logger.info(f"Seed phase: COPY with include={vs.seed_file_include}")
        seed_items, seed_time = self._copy_phase(vs.seed_file_include, with_items=True)
        logger.info(f"Seed phase ingested {seed_items} items in {seed_time:.1f}s")
        reviews_after_seed = self.get_dataset_items(self.vector_collection)

        self.assert_datasets_not_empty()
        self.prepare_vector_index_build()
        self.build_vector_index()

        logger.info(f"Remainder phase: COPY with include={vs.remainder_file_include}")
        _, rem_time = self._copy_phase(vs.remainder_file_include, with_items=False)
        rem_items = self.get_dataset_items(self.vector_collection) - reviews_after_seed
        logger.info(
            f"Remainder phase ingested {rem_items} items in {rem_time:.1f}s "
            f"with the VTREE maintained incrementally"
        )
        self.report_ingestion_kpi({DatasetType.STANDALONE: (rem_items, rem_time)})

    # The base dispatch knows only bigfun/ch2/tpcds and would skip this family silently.
    def load_kv_data(self):
        rs = self.test_config.restore_settings
        if not rs.backup_repo or not str(rs.backup_storage).startswith("s3://"):
            logger.interrupt(
                f"Remote-link datasets need the corpus restored into KV, but no S3 backup "
                f"archive is configured (backup_storage={rs.backup_storage!r}, "
                f"backup_repo={rs.backup_repo!r}). Add [restore] to the analytics test config."
            )
        logger.info(f"Restoring {rs.backup_repo} from {rs.backup_storage} into KV before linking")
        self.restore_data()

    # Disk queues only: the base DCP and replica polls can block, and these buckets have no
    # replicas.
    def wait_for_persistence(self):
        for target in self.target_iterator:
            self.monitor.monitor_disk_queues(target.node, target.bucket)

    def log_buffer_cache_capacity(self):
        if (cache := self.get_buffer_cache_bytes()) is None:
            return
        vs = self.vector_settings
        max_docs = int(cache / self.training_bytes_per_doc())
        logger.info(
            f"Analytics buffer cache is {cache / (1 << 30):.2f} GiB "
            f"(analytics_mem_quota={self.test_config.cluster.analytics_mem_quota} MiB). "
            f"At train_list_fraction={vs.train_list_fraction} and "
            f"dimension={vs.vector_dimension} this supports a VTREE build over up to "
            f"~{max_docs} docs."
        )

        nodes = len(self.analytics_nodes)
        if vs.expected_doc_count and vs.expected_doc_count > max_docs * nodes:
            logger.interrupt(
                f"This run declares expected_doc_count={vs.expected_doc_count}, but the "
                f"buffer cache only supports ~{max_docs} docs at "
                f"train_list_fraction={vs.train_list_fraction}. "
                f"{self.buffer_cache_advice(vs.expected_doc_count, cache * nodes)}"
            )

    def setup(self):
        self.log_buffer_cache_capacity()
        if self.vector_settings.seed_file_include:
            self.setup_build_after_seed()
        else:
            self.setup_build_after_full_ingest()

    def benchmark(self):
        self.download_query_and_ground_truth_files()
        if self.filtered_predicates:
            self.assert_predicate_selectivity()
        self._lid = self.load_lid_estimates()
        if self._lid is not None:
            self._lid_buckets = self.lid_bucket_labels(self._lid)
        local_dir = self.GROUND_TRUTH_DIR
        vs = self.vector_settings
        num_queries = vs.num_queries

        query_emb = np.load(f"{local_dir}/query_emb.npy")[:num_queries]
        ground_truth_ids = np.load(f"{local_dir}/ground_truth_ids.npy")[:num_queries]

        k_mults = vs.k_multipliers or [vs.k_multiplier]
        # Sweep tags join the label only when swept, so single-value metric ids stay stable.
        if len(k_mults) > 1:
            logger.info(f"Sweeping k_multiplier over {k_mults} on one index build")

        top_ks = vs.top_k_values or [vs.top_k_results]
        if len(top_ks) > 1:
            gt_depth = ground_truth_ids.shape[1] if ground_truth_ids.ndim == 2 else 0
            unscorable = [k for k in top_ks if gt_depth and k > gt_depth]
            logger.info(
                f"Sweeping top_k (query size) over {top_ks} on one index build. "
                f"Ground truth is {gt_depth} deep"
                + (
                    f"; recall will be SUPPRESSED for k in {unscorable} and only "
                    f"elapsed time reported there."
                    if unscorable
                    else " -- recall is scorable at every k in the sweep."
                )
            )

        for min_probe_fraction in vs.min_probe_fractions:
            for top_k in top_ks:
                self._top_k_override = top_k if len(top_ks) > 1 else None
                topk_tag = f"_topk{top_k}" if len(top_ks) > 1 else ""
                for k_mult in k_mults:
                    k_tag = f"_k{k_mult}" if len(k_mults) > 1 else ""
                    k_tag = f"{topk_tag}{k_tag}"
                    for structure in vs.query_structures:
                        label = (
                            self.DEFAULT_SCENARIO
                            if structure == "simple"
                            else f"{self.DEFAULT_SCENARIO}_{structure}"
                        )
                        self._run_scenario(
                            query_emb,
                            ground_truth_ids,
                            min_probe_fraction,
                            None,
                            f"{label}{k_tag}",
                            structure,
                            k_mult,
                        )

                    # Filtered scenarios keep the simple shape and may use a smaller, slower query
                    # set.
                    fq = vs.filtered_num_queries or num_queries
                    for name, where_clause in self.filtered_predicates.items():
                        filtered_gt = np.load(f"{local_dir}/gt_{name}_ids.npy")[:fq]
                        self._run_scenario(
                            query_emb[:fq],
                            filtered_gt,
                            min_probe_fraction,
                            where_clause,
                            f"{name}{k_tag}",
                            "simple",
                            k_mult,
                        )

    def run(self):
        self.setup()
        if self.vector_settings.run_query_phase:
            self.benchmark()
        else:
            logger.info(
                "run_query_phase is off -- skipping the ANN query workload. "
                "This run reports ingest/build KPIs only."
            )


class ColumnarVectorIndexParamSweepTest(ColumnarVectorSearchTest):
    def index_variants(self) -> list[tuple[str, dict]]:
        return self.vector_settings.index_param_variants or [("baseline", {})]

    def run(self):
        vs = self.vector_settings
        variants = self.index_variants()
        logger.info(
            f"VTREE index sweep over {[label for label, _ in variants]}: one ingest, "
            f"{len(variants)} index build(s)"
        )

        self.log_buffer_cache_capacity()
        ingestion_stats = self.initial_load_and_sync(create_indexes=False)
        self.report_ingestion_kpi(ingestion_stats)
        self.assert_datasets_not_empty()
        self.prepare_vector_index_build()

        summary = []
        for i, (label, overrides) in enumerate(variants):
            self._index_overrides = overrides
            self._metric_id_suffix = label
            logger.info(
                f"=== variant {label} ({i + 1}/{len(variants)}) -- WITH overrides "
                f"{overrides or '(none: product defaults)'} ==="
            )

            if i:
                self._drop_existing_index()

            try:
                build_time, index_bytes = self.build_vector_index()
            except VectorIndexRejected as e:
                logger.warning(
                    f"{e} -- skipping variant {label}. Check the server's analytics_error.log "
                    f"for the compilation error."
                )
                continue
            summary.append((label, build_time, index_bytes))

            if vs.run_query_phase:
                self.benchmark()

        if not summary:
            logger.interrupt(
                "No variant built successfully. The corpus is ingested and the cluster is "
                "intact, so re-run with corrected variants."
            )

        raw_mb = vs.vector_dimension * 4 * self.get_dataset_items(self.vector_collection) / 1e6
        width = max(len(label) for label, _, _ in summary)
        logger.info(f"Index sweep summary (raw float32 vectors = {raw_mb:.0f} MB):")
        for label, build_time, index_bytes in summary:
            size_mb = "unavailable" if index_bytes is None else f"{index_bytes / 1e6:.0f} MB"
            ratio = (
                "" if index_bytes is None else f" ({100 * index_bytes / 1e6 / raw_mb:.0f}% of raw)"
            )
            logger.info(f"  {label:<{width}} build {build_time:>9.1f}s  index {size_mb}{ratio}")


class ColumnarVectorQuantizationSweepTest(ColumnarVectorIndexParamSweepTest):
    DEFAULT_LABEL = "default"

    def index_variants(self) -> list[tuple[str, dict]]:
        variants = self.vector_settings.quantizations or [self.DEFAULT_LABEL]
        allowed = {self.DEFAULT_LABEL, "sq4", "sq8"}
        if bad := [v for v in variants if v.lower() not in allowed]:
            logger.interrupt(
                f"unsupported quantization value(s) {bad}. The engine accepts SQ4 and SQ8 "
                f"(ASX1258), or '{self.DEFAULT_LABEL}' to omit the option entirely -- there "
                f"is no unquantized mode."
            )
        labelled, seen = [], {}
        for variant in variants:
            label = variant.lower()
            seen[label] = seen.get(label, 0) + 1
            overrides = {} if label == self.DEFAULT_LABEL else {"quantization": variant}
            labelled.append((label if seen[label] == 1 else f"{label}_rep{seen[label]}", overrides))
        return labelled


class ColumnarVectorCaselawFilteredTest(ColumnarVectorSearchTest):
    WHERE_FILE = "where_{regime}.json"
    GT_IDS_FILE = "gt_{regime}_ids.npy"
    GT_COUNTS_FILE = "gt_{regime}_counts.npy"

    def ground_truth_files(self) -> list[str]:
        files = []
        for regime in self.vector_settings.caselaw_regimes:
            files += [
                f"query_emb_{regime}.npy",
                self.GT_IDS_FILE.format(regime=regime),
                self.GT_COUNTS_FILE.format(regime=regime),
                self.WHERE_FILE.format(regime=regime),
            ]
        return files

    def _load_ragged_gt(self, local_dir: str, regime: str, limit: int) -> np.ndarray:
        ids = np.load(f"{local_dir}/{self.GT_IDS_FILE.format(regime=regime)}")[:limit]
        counts = np.load(f"{local_dir}/{self.GT_COUNTS_FILE.format(regime=regime)}")[:limit]
        # Object array: np.array() on equal-length rows would silently become 2-D.
        gt = np.empty(len(counts), dtype=object)
        for i, c in enumerate(counts):
            gt[i] = ids[i][: int(c)]
        empty = int((counts == 0).sum())
        logger.info(
            f"regime {regime}: {len(gt)} queries, |truth| min {int(counts.min())} / "
            f"median {int(np.median(counts))} / max {int(counts.max())}"
            + (f"; {empty} non-satisfiable queries will be excluded from recall" if empty else "")
        )
        return gt

    def benchmark(self):
        vs = self.vector_settings
        if not vs.caselaw_regimes:
            logger.interrupt(
                "caselaw_regimes is empty. Set it to the dataset's own match-rate regimes "
                "(low, medium, high) -- this test exists to report filtered recall per regime."
            )

        self.download_query_and_ground_truth_files()
        local_dir = self.GROUND_TRUTH_DIR
        n = vs.filtered_num_queries or vs.num_queries

        for regime in vs.caselaw_regimes:
            where_path = f"{local_dir}/{self.WHERE_FILE.format(regime=regime)}"
            if not os.path.exists(where_path):
                logger.interrupt(
                    f"{where_path} not found. It is produced by the Caselaw staging step from "
                    f"query_filters.jsonl and holds one SQL++ WHERE clause per query."
                )
            with open(where_path) as f:
                where_clauses = json.load(f)[:n]

            query_emb = np.load(f"{local_dir}/query_emb_{regime}.npy")[:n]
            gt = self._load_ragged_gt(local_dir, regime, n)

            if not (len(query_emb) == len(gt) == len(where_clauses)):
                logger.interrupt(
                    f"regime {regime} is misaligned: {len(query_emb)} vectors, {len(gt)} "
                    f"truth rows, {len(where_clauses)} predicates. All three are indexed by "
                    f"query position and must match."
                )

            for min_probe_fraction in vs.min_probe_fractions:
                for k_mult in vs.k_multipliers or [vs.k_multiplier]:
                    label = f"caselaw_{regime}"
                    if vs.k_multipliers and len(vs.k_multipliers) > 1:
                        label = f"{label}_k{k_mult}"
                    self._run_scenario(
                        query_emb,
                        gt,
                        min_probe_fraction,
                        where_clauses,
                        label,
                        "simple",
                        k_mult,
                    )


# Stages the corpus into KV and backs it up for the remote-link tests; no KPI.
class ColumnarVectorKVStagingTest(ColumnarVectorSearchTest):
    def stage_and_back_up(self):
        vs = self.vector_settings
        if not vs.staging_s3_uri:
            logger.interrupt(
                "staging_s3_uri is not set, so there is nothing to stage. Point it at the "
                "object-store prefix holding the gzipped JSON-Lines shards, e.g. "
                "s3://cbperf-iceberg-binance/vector-search-amazon/100M/reviews/"
            )

        self.remote.extract_cb(worker_home=self.worker_manager.WORKER_HOME)
        credential = local.read_aws_credential(self.test_config.backup_settings.aws_credential_path)
        self.remote.create_aws_credential(credential)

        self.remote.stage_json_shards_into_kv(
            cluster_spec=self.cluster_spec,
            worker_home=self.worker_manager.WORKER_HOME,
            master_node=self.data_node,
            s3_uri=vs.staging_s3_uri,
            bucket=next(iter(self.target_iterator)).bucket,
            scope=self.vector_scope,
            collection=self.vector_collection,
        )

        self.wait_for_persistence()

        bs = self.test_config.backup_settings
        self.remote.delete_existing_staging_dir(bs.obj_staging_dir)
        self.remote.cbbackupmgr_config(
            self.cluster_spec,
            self.worker_manager.WORKER_HOME,
            bs.obj_staging_dir,
            bs.obj_region,
            bs.obj_access_key_id,
        )
        self.remote.cbbackupmgr_backup(
            master_node=self.data_node,
            cluster_spec=self.cluster_spec,
            threads=bs.threads,
            compression=bs.compression,
            storage_type=bs.storage_type,
            sink_type=bs.sink_type,
            shards=bs.shards,
            worker_home=self.worker_manager.WORKER_HOME,
            obj_staging_dir=bs.obj_staging_dir,
            obj_region=bs.obj_region,
            obj_access_key_id=bs.obj_access_key_id,
        )

    def run(self):
        self.stage_and_back_up()
        logger.info(
            f"Staged {self.vector_settings.staging_s3_uri} into KV and backed it up to "
            f"{self.cluster_spec.backup}. Point remote-link tests at that archive via "
            f"[restore]."
        )


class ColumnarVectorIncrementalSyncTest(ColumnarVectorSearchTest):
    @with_stats
    def resync_mutations(self, expected_mutations: int) -> tuple[int, float]:
        remote = self.dataset_collection.of_type(DatasetType.REMOTE)
        self.link_manager.connect_all(ds.link_name for ds in remote)
        peak, final, completed, elapsed = self.monitor.monitor_mutations_drained(
            self.analytics_node, expected_mutations, self.vector_settings.drain_timeout_s
        )

        # On an incomplete drain count only what drained, or a truncated pass overstates the rate.
        drained = expected_mutations if completed else max(peak - final, 0)
        if not completed:
            logger.warning(
                f"pass did not fully drain: reporting {drained:,} drained in {elapsed:.0f}s "
                f"instead of the {expected_mutations:,} issued. This is a LOWER BOUND on "
                f"the drain rate and the pass is not comparable with a completed one."
            )
        if drained < expected_mutations * 0.01:
            logger.warning(
                f"only {drained:,} of {expected_mutations:,} mutations drained in "
                f"{elapsed:.0f}s -- too little to derive a rate from. Reporting nothing "
                f"for this pass; raise drain_timeout_s or lower [access] items."
            )
            return 0, elapsed

        if peak and peak < expected_mutations * 0.5:
            logger.warning(
                f"peak backlog {peak:,} is well under the {expected_mutations:,} mutations "
                f"issued -- the link appears to have drained during the mutation phase, so "
                f"this pass measures only the remaining tail and the rate is optimistic."
            )
        return drained, elapsed

    @with_stats
    def create_secondary_indexes(self) -> float:
        t0 = time.time()
        self.create_analytics_indexes(verbose=True)
        return time.time() - t0

    def secondary_index_type(self) -> str:
        if any("UNNEST" in e.upper() for idx in self.indexes for e in idx.elements):
            return "ARRAY"
        return "BTREE"

    # mutate_vector swaps embeddings between docs, so vectors move between VTREE clusters.
    def mutate_source_embeddings(self, pass_num: int):
        ws = self.test_config.access_settings
        if ws.modify_doc_loader != "mutate_vector":
            logger.interrupt(
                f"[access] modify_doc_loader is {ws.modify_doc_loader!r}, but this test needs "
                f"'mutate_vector', which moves embeddings between VTREE clusters."
            )
        logger.info(f"Mutation pass {pass_num}: permuting embeddings over {ws.items} documents")
        self.access()

    def run(self):
        vs = self.vector_settings
        self.log_buffer_cache_capacity()

        ingestion_stats = self.initial_load_and_sync(create_indexes=False)
        self.report_ingestion_kpi(ingestion_stats)
        self.assert_datasets_not_empty()

        # Fail before the index build if this build cannot report a mutation backlog.
        if self.monitor.get_seqno_lag(self.analytics_node) is None:
            logger.interrupt(
                "No seqnoLag in analytics/status/ingestion/v2, so mutation drains cannot be "
                "timed."
            )
        logger.info("seqnoLag is available -- mutation drains can be timed")

        if vs.create_index:
            self.prepare_vector_index_build()
            self.build_vector_index()
        elif self.indexes:
            logger.info(
                f"create_index is off but {len(self.indexes)} secondary index(es) are "
                f"configured -- maintaining them instead of a VTREE."
            )
            storage_before = self.get_settled_storage_bytes("before index build")
            build_time = self.create_secondary_indexes()
            logger.info(f"Secondary index build took {build_time:.1f}s")
            self.report_index_size(storage_before, index_type=self.secondary_index_type())
        else:
            logger.info("create_index is off and no secondary index is configured -- control run.")

        remote_datasets = self.dataset_collection.of_type(DatasetType.REMOTE)
        for pass_num in range(1, vs.mutation_passes + 1):
            self.link_manager.disconnect_all(ds.link_name for ds in remote_datasets)
            self.mutate_source_embeddings(pass_num)
            self.wait_for_persistence()
            mutations, elapsed = self.resync_mutations(self.test_config.access_settings.items)
            if not mutations:
                logger.warning(f"pass {pass_num} produced no usable drain measurement; skipping")
                continue
            resync_stats = {DatasetType.REMOTE: (mutations, elapsed)}
            self.log_ingestion_stats(resync_stats)
            self.report_ingestion_kpi(resync_stats, f"incremental_pass{pass_num}")

        self.get_settled_storage_bytes("after final mutation pass")
