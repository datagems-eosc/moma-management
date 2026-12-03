"""
Storage testing for Dataset repository implementations.
Basically, we need to kow if manipulating the dataset in neo4j works
"""

import copy
from datetime import date
from pathlib import Path
from typing import AsyncGenerator
from uuid import uuid4

import pytest
import pytest_asyncio
from neo4j import AsyncGraphDatabase
from pydantic import ValidationError
from testcontainers.neo4j import Neo4jContainer

from moma_management.domain.dataset import Dataset
from moma_management.domain.filters import (
    DatasetFilter,
    DatasetProperty,
    DatasetSortField,
    MimeType,
    NodeLabel,
    SortDirection,
)
from moma_management.domain.generated.edges.edge_schema import Edge
from moma_management.domain.generated.nodes.dataset.dataset_schema import Status
from moma_management.domain.generated.nodes.node_schema import Node
from moma_management.repository.dataset import Neo4jDatasetRepository
from moma_management.repository.neo4j_pgson_mixin import _DATE_PROPS, _to_iso_date
from tests.utils import (
    BLUE_FILE_NODE_ID,
    DS_ALPHA_FILE_ID,
    DS_ALPHA_ID,
    DS_BETA_FILE_ID,
    DS_BETA_ID,
    DS_CSV_ONLY_ID,
    DS_DATE_A_ID,
    DS_DATE_B_ID,
    DS_DATE_C_ID,
    DS_FORBIDDEN_TEST_ID,
    DS_GAMMA_ID,
    DS_JSON_FILE_ID,
    DS_JSON_ID,
    DS_MIXED_ID,
    DS_PDF_ONLY_ID,
    ORANGE_NODE_BASE,
)

# ---------------------------------------------------------------------------
# Local fixture override
# ---------------------------------------------------------------------------
# test_round_trip, test_deletion, and test_prevent_ap_or_ml_traversal all
# create and/or delete nodes. They need isolated containers so that:
#  1. Deletions in one test don't affect another test's data.
#  2. Many parameterised variants don't all start containers simultaneously
#     (which causes Docker timeout failures when running with xdist).
# The conftest module-scoped dataset_repository is intentionally overridden
# here with a function-scoped one. test_dataset_service.py still uses the
# module-scoped conftest fixture unchanged.


@pytest_asyncio.fixture(scope="function")
async def dataset_repository(neo4j_container: Neo4jContainer) -> AsyncGenerator[Neo4jDatasetRepository, None]:
    """Function-scoped repository providing full test isolation for mutation tests."""
    uri = neo4j_container.get_connection_url()
    auth = (neo4j_container.username, neo4j_container.password)
    driver = AsyncGraphDatabase.driver(uri, auth=auth)
    async with driver.session() as session:
        yield Neo4jDatasetRepository(session)
    await driver.close()


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


async def _list(repo: Neo4jDatasetRepository, **kwargs) -> dict:
    """Shorthand: build a DatasetFilter from keyword overrides and call list()."""
    return await repo.list(DatasetFilter(**kwargs))


def _with_normalised_dates(dataset: Dataset) -> Dataset:
    """
    Return a copy of *dataset* with every ``datePublished`` / ``archivedAt``
    property on every node normalised to ISO-8601 (YYYY-MM-DD).

    Storage applies the same normalisation via ``_sanitize_properties``, so
    ``stored == _with_normalised_dates(original)`` is the correct round-trip
    invariant when the ingested profile may contain non-ISO date strings.
    """
    cloned = copy.deepcopy(dataset)
    for node in cloned.nodes:
        if node.properties:
            for key in _DATE_PROPS:
                if key in node.properties:
                    node.properties[key] = _to_iso_date(node.properties[key])
    return cloned

# ---------------------------------------------------------------------------
# Round-trip / deletion (existing tests, unchanged)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_round_trip(
    dataset_file: Path,
    dataset_repository: Neo4jDatasetRepository,
):
    """
    Store / Retrieve round-trip test for a single dataset JSON file.

    Dates are normalised to ISO-8601 on write, so the comparison target is
    the normalised form of the original rather than the raw file content.
    """
    original = Dataset.model_validate_json(dataset_file.read_text())
    await dataset_repository.create(original)

    stored = await dataset_repository.get(original.root_id)
    expected = _with_normalised_dates(original)

    assert len(stored.nodes) > 0 and len(stored.edges) > 0, (
        f"get() did not return a PG-JSON structure for {dataset_file.name!r}"
    )

    assert len(stored.nodes) == len(expected.nodes), (
        f"Node count mismatch for {dataset_file.name!r}:\n"
        f"  expected: {len(expected.nodes)}\n"
        f"  got     : {len(stored.nodes)}"
    )
    assert len(stored.edges) == len(expected.edges), (
        f"Edge count mismatch for {dataset_file.name!r}:\n"
        f"  expected: {len(expected.edges)}\n"
        f"  got     : {len(stored.edges)}"
    )

    assert stored == expected, (
        f"Round-trip mismatch for {dataset_file.name!r}"
    )


@pytest.mark.asyncio
async def test_json_encoded_properties_round_trip(
    dataset_repository: Neo4jDatasetRepository,
):
    """
    Lists holding dicts or nulls are stored as ``__json__:`` strings, since
    Neo4j arrays cannot hold either. get() and list() must decode them back,
    or the API returns a string where its schema expects an array (HTTP 500).
    """
    examples = [{"value": "-3", "row": 4}, {"value": None, "row": 9}]
    sample = ["FR", None, "DE"]
    rs, col, dq, dqe = (str(uuid4()) for _ in range(4))
    original = Dataset(
        nodes=[
            Node(id=DS_ALPHA_ID, labels=["sc:Dataset"], properties={}),
            Node(id=rs, labels=["cr:RecordSet"], properties={}),
            Node(id=col, labels=["Column"], properties={"sample": sample}),
            Node(id=dq, labels=["DataQuality"],
                 properties={"type": "dg:DataQuality", "summary": "1 issue"}),
            Node(id=dqe, labels=["DataQualityError"],
                 properties={"examples": examples}),
        ],
        edges=[
            Edge(**{"from": DS_ALPHA_ID, "to": rs, "labels": ["recordSet"]}),
            Edge(**{"from": rs, "to": col, "labels": ["field"]}),
            Edge(**{"from": rs, "to": dq, "labels": ["HAS_DATA_QUALITY"]}),
            Edge(**{"from": dq, "to": dqe, "labels": ["HAS_ERROR"]}),
        ],
    )
    await dataset_repository.create(original)

    stored = await dataset_repository.get(DS_ALPHA_ID)
    props = {str(n.id): n.properties for n in stored.nodes}
    assert props[dqe]["examples"] == examples
    assert props[col]["sample"] == sample

    listed = await _list(dataset_repository)
    props = {str(n.id): n.properties for n in listed["datasets"][0].nodes}
    assert props[dqe]["examples"] == examples
    assert props[col]["sample"] == sample


@pytest.mark.asyncio
async def test_deletion(
    dataset_file: Path,
    dataset_repository: Neo4jDatasetRepository,
):
    """
    Store / Retrieve round-trip test for a single dataset JSON file.
    """
    original = Dataset.model_validate_json(dataset_file.read_text())
    await dataset_repository.create(original)

    stored = await dataset_repository.get(original.root_id)

    assert len(stored.nodes) > 0 and len(stored.edges) > 0, (
        f"get() did not return a PG-JSON structure for {dataset_file.name!r}"
    )

    number_deleted = await dataset_repository.delete(original.root_id)
    assert number_deleted == 1, (
        f"Expected to delete exactly 1 dataset for {dataset_file.name!r}, "
        f"but delete() reported {number_deleted} deleted"
    )

    deleted = await dataset_repository.get(original.root_id)
    assert deleted is None, (
        f"Dataset with id {original.root_id!r} was not deleted properly, "
        f"expected None but got {deleted!r}"
    )


# NOTE: The listing test are autogenerated and are subject to change as the listing functionality evolves.
# ---------------------------------------------------------------------------
# list() – all filter/sort/pagination tests share ONE Neo4j container via
# the class-scoped populated_repository fixture.
#
# Seed data (from conftest.populated_repository):
#   ds-alpha  datePublished=2024-01-15  status=ready   cr__FileObject + CSV
#   ds-beta   datePublished=2024-06-01  status=staged  cr__FileObject + CSV
#   ds-gamma  datePublished=2025-03-01  status=ready   cr__FileObject (no CSV)
# ---------------------------------------------------------------------------


class TestListMethod:
    # -- no filter -----------------------------------------------------------

    @pytest.mark.asyncio
    async def test_returns_all_datasets(self, populated_repository):
        result = await _list(populated_repository)
        assert "datasets" in result
        assert result["total"] == 3
        assert len(result["datasets"]) == 3

    @pytest.mark.asyncio
    async def test_response_shape(self, populated_repository):
        result = await _list(populated_repository)
        for ds in result["datasets"]:
            assert hasattr(ds, "nodes")
            assert hasattr(ds, "edges")
            assert any("sc:Dataset" in n.labels for n in ds.nodes)

    @pytest.mark.asyncio
    async def test_includes_connected_nodes(self, populated_repository):
        result = await _list(populated_repository)
        for ds in result["datasets"]:
            assert len(ds.nodes) > 1, "Expected root + connected file node"

    @pytest.mark.asyncio
    async def test_includes_edges(self, populated_repository):
        result = await _list(populated_repository)
        for ds in result["datasets"]:
            assert ds.edges and len(ds.edges) > 0

    # -- filter by nodeId ----------------------------------------------------

    @pytest.mark.asyncio
    async def test_single_id(self, populated_repository):
        result = await _list(populated_repository, nodeIds=[DS_ALPHA_ID])
        assert result["total"] == 1
        ids = [
            str(n.id) for ds in result["datasets"]
            for n in ds.nodes if "sc:Dataset" in n.labels
        ]
        assert ids == [DS_ALPHA_ID]

    @pytest.mark.asyncio
    async def test_multiple_ids(self, populated_repository):
        result = await _list(populated_repository, nodeIds=[
            DS_ALPHA_ID, DS_GAMMA_ID])
        assert result["total"] == 2

    @pytest.mark.asyncio
    async def test_unknown_id_returns_empty(self, populated_repository):
        result = await _list(populated_repository, nodeIds=["no-such-id"])
        assert result["total"] == 0
        assert result["datasets"] == []

    @pytest.mark.asyncio
    async def test_filter_by_nodeid_excludes_other_datasets(self, populated_repository):
        """Verify that filtering by nodeId returns only the correct dataset and excludes others."""
        result = await _list(populated_repository, nodeIds=[DS_BETA_ID])

        # Verify only one dataset is returned
        assert result["total"] == 1
        assert len(result["datasets"]) == 1

        # Extract all dataset node IDs from the result
        returned_ids = {
            str(n.id) for ds in result["datasets"]
            for n in ds.nodes if "sc:Dataset" in n.labels
        }

        # Verify that only ds-beta is returned
        assert returned_ids == {DS_BETA_ID}

        # Explicitly verify that other datasets are NOT in the results
        assert DS_ALPHA_ID not in returned_ids
        assert DS_GAMMA_ID not in returned_ids

    @pytest.mark.asyncio
    async def test_filter_by_subgraph_child_node_id(self, populated_repository):
        """Filtering by a child node ID (not the root sc:Dataset) must return the parent dataset.

        Each seeded dataset has a connected file node whose ID follows the pattern
        ``<dataset-id>-file``.  Passing that child ID via nodeIds must resolve the
        owning dataset, confirming that the filter inspects ALL nodes in the
        subgraph and not only the dataset root node.
        """
        # DS_ALPHA_FILE_ID is the cr:FileObject connected to DS_ALPHA_ID
        result = await _list(populated_repository, nodeIds=[DS_ALPHA_FILE_ID])

        assert result["total"] == 1, (
            "Expected the parent dataset to be returned when filtering by a child node ID"
        )
        returned_dataset_ids = {
            str(n.id) for ds in result["datasets"]
            for n in ds.nodes if "sc:Dataset" in n.labels
        }
        assert returned_dataset_ids == {DS_ALPHA_ID}

    # -- filter by status ----------------------------------------------------

    @pytest.mark.asyncio
    async def test_ready_status(self, populated_repository):
        result = await _list(populated_repository, status=Status.ready)
        assert result["total"] == 2
        for ds in result["datasets"]:
            root = next(n for n in ds.nodes if "sc:Dataset" in n.labels)
            assert root.properties.get("status") == "ready"

    @pytest.mark.asyncio
    async def test_staged_status(self, populated_repository):
        result = await _list(populated_repository, status=Status.staged)
        assert result["total"] == 1

    @pytest.mark.asyncio
    async def test_nonexistent_status_returns_empty(self, populated_repository):
        result = await _list(populated_repository, status=Status.loaded)
        assert result["total"] == 0
        assert result["datasets"] == []

    # -- filter by date range ------------------------------------------------

    @pytest.mark.asyncio
    async def test_from_date_excludes_older(self, populated_repository):
        result = await _list(populated_repository,
                             publishedFrom=date(2024, 6, 1))
        assert result["total"] == 2  # ds-beta and ds-gamma

    @pytest.mark.asyncio
    async def test_to_date_excludes_newer(self, populated_repository):
        result = await _list(populated_repository,
                             publishedTo=date(2024, 12, 31))
        assert result["total"] == 2  # ds-alpha and ds-beta

    @pytest.mark.asyncio
    async def test_exact_date_range(self, populated_repository):
        result = await _list(
            populated_repository,
            publishedFrom=date(2024, 6, 1),
            publishedTo=date(2024, 6, 1),
        )
        assert result["total"] == 1

    @pytest.mark.asyncio
    async def test_range_with_no_match(self, populated_repository):
        result = await _list(
            populated_repository,
            publishedFrom=date(2020, 1, 1),
            publishedTo=date(2020, 12, 31),
        )
        assert result["total"] == 0

    @pytest.mark.asyncio
    async def test_combined_date_and_status(self, populated_repository):
        result = await _list(
            populated_repository,
            publishedFrom=date(2024, 1, 1),
            publishedTo=date(2024, 12, 31),
            status=Status.ready,
        )
        assert result["total"] == 1  # only ds-alpha

    # -- filter by type / mimeType -------------------------------------------

    @pytest.mark.asyncio
    async def test_fileobject_type_filter(self, populated_repository):
        result = await _list(populated_repository, types=[NodeLabel.FILE_OBJECT])
        assert result["total"] == 3  # all datasets have a cr:FileObject node

    @pytest.mark.asyncio
    async def test_csv_label_filter(self, populated_repository):
        result = await _list(populated_repository, types=[NodeLabel.CSV])
        assert result["total"] == 2  # ds-alpha and ds-beta only

    @pytest.mark.asyncio
    async def test_no_type_filter_returns_all(self, populated_repository):
        result = await _list(populated_repository, types=[])
        assert result["total"] == 3

    @pytest.mark.asyncio
    async def test_mimetype_csv_maps_to_csv_label(self, populated_repository):
        result = await _list(populated_repository, mimeTypes=[MimeType.CSV])
        # MimeType.CSV filters by encodingFormat="text/csv" on connected file nodes
        assert result["total"] == 2

    # -- sorting -------------------------------------------------------------

    @pytest.mark.asyncio
    async def test_order_asc_by_id(self, populated_repository):
        result = await _list(populated_repository, orderBy=[
            "id"], direction=SortDirection.ASC)
        root_ids = [
            n.id for ds in result["datasets"]
            for n in ds.nodes if "sc:Dataset" in n.labels
        ]
        assert root_ids == sorted(root_ids)

    @pytest.mark.asyncio
    async def test_order_desc_by_id(self, populated_repository):
        result = await _list(populated_repository, orderBy=[
            "id"], direction=SortDirection.DESC)
        root_ids = [
            n.id for ds in result["datasets"]
            for n in ds.nodes if "sc:Dataset" in n.labels
        ]
        assert root_ids == sorted(root_ids, reverse=True)

    # -- pagination ----------------------------------------------------------

    @pytest.mark.asyncio
    async def test_page_size_limits_results(self, populated_repository):
        result = await _list(populated_repository, pageSize=2)
        assert len(result["datasets"]) == 2
        assert result["total"] == 3
        assert result["pageSize"] == 2
        assert result["page"] == 1

    @pytest.mark.asyncio
    async def test_page_two_skips_first_page(self, populated_repository):
        result = await _list(populated_repository, page=2,
                             pageSize=2, orderBy=["id"])
        assert len(result["datasets"]) == 1
        assert result["page"] == 2

    @pytest.mark.asyncio
    async def test_page_beyond_total_returns_empty(self, populated_repository):
        result = await _list(populated_repository, page=10, pageSize=25)
        assert len(result["datasets"]) == 0

    @pytest.mark.asyncio
    async def test_paginate_all_with_page_size_one(self, populated_repository):
        page1 = await _list(populated_repository, page=1, pageSize=1, orderBy=["id"])
        page2 = await _list(populated_repository, page=2, pageSize=1, orderBy=["id"])
        page3 = await _list(populated_repository, page=3, pageSize=1, orderBy=["id"])

        assert len(page1["datasets"]) == 1
        assert len(page2["datasets"]) == 1
        assert len(page3["datasets"]) == 1

        def root_id(page):
            return next(
                n.id for ds in page["datasets"]
                for n in ds.nodes if "sc:Dataset" in n.labels
            )

        assert len({root_id(page1), root_id(page2), root_id(page3)}) == 3

    @pytest.mark.asyncio
    async def test_pagination_totals_consistent(self, populated_repository):
        page1 = await _list(populated_repository, page=1, pageSize=2, orderBy=["id"])
        page2 = await _list(populated_repository, page=2, pageSize=2, orderBy=["id"])
        assert page1["total"] == page2["total"] == 3

    # -- filter by mimeType --------------------------------------------------
    # Seed data reminder:
    #   ds-alpha  cr:FileObject + CSV  →  matches text/csv
    #   ds-beta   cr:FileObject + CSV  →  matches text/csv
    #   ds-gamma  cr:FileObject only   →  no mimeType match

    @pytest.mark.asyncio
    async def test_mime_type_csv_returns_matching_datasets(self, populated_repository):
        result = await _list(populated_repository, mimeTypes=[MimeType.CSV])
        assert result["total"] == 2
        ids = {
            str(n.id) for ds in result["datasets"]
            for n in ds.nodes if "sc:Dataset" in n.labels
        }
        assert ids == {DS_ALPHA_ID, DS_BETA_ID}

    @pytest.mark.asyncio
    async def test_mime_type_unknown_returns_empty(self, populated_repository):
        result = await _list(populated_repository, mimeTypes=[MimeType.PDF])
        assert result["total"] == 0
        assert result["datasets"] == []

    @pytest.mark.asyncio
    async def test_multiple_mime_types_returns_union(self, populated_repository):
        # MimeType.CSV matches ds-alpha and ds-beta; MimeType.PDF matches none.
        # The union should still be just the two CSV datasets.
        result = await _list(populated_repository, mimeTypes=[
            MimeType.CSV, MimeType.PDF])
        assert result["total"] == 2

    @pytest.mark.asyncio
    async def test_mime_type_no_filter_returns_all(self, populated_repository):
        # An empty mimeTypes list must not restrict results.
        result = await _list(populated_repository, mimeTypes=[])
        assert result["total"] == 3


    # -- properties ----------------------------------------------------------

    @pytest.mark.asyncio
    async def test_scalar_properties_skip_subgraph_fetch(self, populated_repository, monkeypatch):
        full = await _list(populated_repository,
                           orderBy=[DatasetSortField.DATE_PUBLISHED],
                           direction=SortDirection.DESC)

        async def _fail(ids):
            raise AssertionError("subgraphs must not be fetched")
        monkeypatch.setattr(populated_repository, "_get_batch", _fail)

        result = await _list(populated_repository,
                             properties=[DatasetProperty("status")],
                             orderBy=[DatasetSortField.DATE_PUBLISHED],
                             direction=SortDirection.DESC)

        assert result["total"] == 3
        assert len(result["datasets"]) == 3
        for light, ds in zip(result["datasets"], full["datasets"]):
            root = next(n for n in ds.nodes if "sc:Dataset" in n.labels)
            assert light.edges is None
            assert len(light.nodes) == 1
            assert light.nodes[0].id == root.id
            assert light.nodes[0].labels == root.labels
            assert light.nodes[0].properties == {
                "status": root.properties["status"]}

    @pytest.mark.asyncio
    async def test_subgraph_property_still_returns_connected_nodes(self, populated_repository):
        result = await _list(populated_repository,
                             properties=[DatasetProperty("status"),
                                         DatasetProperty("distribution")])
        for ds in result["datasets"]:
            assert len(ds.nodes) == 2
            assert len(ds.edges) == 1


# ---------------------------------------------------------------------------
# Metadata search: like / license / uploadedBy / fieldsOfScience / size
# --------------
# ds-alpha  name="Climate Observations"  headline="Daily weather stations"
#           keywords=[meteorology, temperature]  license=CC-BY-4.0
#           uploadedBy=user-1  size=50 MB
#           fieldOfScience=[Earth sciences]  datePublished=2024-01-15
#           description mentions "Europe"
# ds-beta   name="Genome Atlas"  headline="Human genomics reference"
#           keywords=[biology, dna]  license=MIT  uploadedBy=user-2
#           size=200 MB
#           fieldOfScience=[Biological sciences, Health sciences]
#           datePublished=2024-06-01
#           description mentions "climate" and "C++"
# ds-gamma  name="Ocean Climatology"  (no headline, keywords, license,
#           uploadedBy, fieldOfScience nor size)  datePublished=2025-03-01
#           description mentions "climates"
# ---------------------------------------------------------------------------

@pytest_asyncio.fixture(scope="class")
async def search_repository(
    neo4j_container_class: Neo4jContainer,
) -> AsyncGenerator[Neo4jDatasetRepository, None]:
    from moma_management.domain.generated.nodes.node_schema import Node

    def _make_dataset(ds_id: str, **properties) -> Dataset:
        return Dataset(
            nodes=[Node(id=ds_id, labels=["sc:Dataset"],
                        properties=properties)],
            edges=[],
        )

    uri = neo4j_container_class.get_connection_url()
    auth = (neo4j_container_class.username, neo4j_container_class.password)
    driver = AsyncGraphDatabase.driver(uri, auth=auth)
    async with driver.session() as session:
        # Not create_with_indexes(): its once-per-process guard would skip
        # index creation on this fresh container.
        for stmt in Neo4jDatasetRepository._INDEX_STATEMENTS:
            await session.run(stmt)
        repo = Neo4jDatasetRepository(session)
        for ds in [
            _make_dataset(
                DS_ALPHA_ID,
                name="Climate Observations",
                headline="Daily weather stations",
                description="Surface measurements collected across Europe.",
                keywords=["meteorology", "temperature"],
                license="CC-BY-4.0",
                uploadedBy="user-1",
                size=50_000_000,
                fieldOfScience=["Earth sciences"],
                datePublished="2024-01-15",
                status="ready",
            ),
            _make_dataset(
                DS_BETA_ID,
                name="Genome Atlas",
                headline="Human genomics reference",
                description="Unrelated to climate. Processed with a C++ pipeline (2024).",
                keywords=["biology", "dna"],
                license="MIT",
                uploadedBy="user-2",
                size=200_000_000,
                fieldOfScience=["Biological sciences", "Health sciences"],
                datePublished="2024-06-01",
                status="ready",
            ),
            _make_dataset(
                DS_GAMMA_ID,
                name="Ocean Climatology",
                description="Long-term record of regional climates.",
                datePublished="2025-03-01",
                status="ready",
            ),
        ]:
            await repo.create(ds)
        await session.run("CALL db.awaitIndexes()")
        yield repo
    await driver.close()


@pytest.mark.parametrize("like, expected", [
    ("climate", "(climate OR climate*^0.1)"),
    ("Climate DATA", "(climate OR climate*^0.1) AND (data OR data*^0.1)"),
    ("geno*", "geno*"),
    ("*ology gen?me", "*ology AND gen?me"),
    ("C++ (2024)", "(c OR c*^0.1) AND (2024 OR 2024*^0.1)"),
    ("name:x~2 OR y", "(name OR name*^0.1) AND (x OR x*^0.1) AND (2 OR 2*^0.1) "
                      "AND (or OR or*^0.1) AND (y OR y*^0.1)"),
    ("été", "(été OR été*^0.1)"),
    ("* ?? data", "(data OR data*^0.1)"),
    ("", None),
    ("  ", None),
    ("*", None),
    ("+-&&", None),
    (None, None),
])
def test_build_like_query(like, expected):
    assert Neo4jDatasetRepository.build_like_query(like) == expected


class TestMetadataSearch:

    def _ids(self, result: dict) -> list[str]:
        return [
            str(next(n for n in ds.nodes if "sc:Dataset" in n.labels).id)
            for ds in result["datasets"]
        ]

    # -- like ----------------------------------------------------------------

    @pytest.mark.asyncio
    async def test_like_matches_name(self, search_repository):
        result = await _list(search_repository, like="genome")
        assert self._ids(result) == [DS_BETA_ID]
        assert result["total"] == 1

    @pytest.mark.asyncio
    async def test_like_matches_headline(self, search_repository):
        result = await _list(search_repository, like="weather")
        assert self._ids(result) == [DS_ALPHA_ID]

    @pytest.mark.asyncio
    async def test_like_matches_keywords(self, search_repository):
        result = await _list(search_repository, like="dna")
        assert self._ids(result) == [DS_BETA_ID]

    @pytest.mark.asyncio
    async def test_like_matches_description(self, search_repository):
        result = await _list(search_repository, like="europe")
        assert self._ids(result) == [DS_ALPHA_ID]

    @pytest.mark.asyncio
    async def test_like_is_case_insensitive(self, search_repository):
        result = await _list(search_repository, like="GENOME")
        assert self._ids(result) == [DS_BETA_ID]

    @pytest.mark.asyncio
    async def test_like_matches_word_prefix(self, search_repository):
        # "Climate" (alpha, beta) and "Climatology" (gamma)
        result = await _list(search_repository, like="clim")
        assert result["total"] == 3

    @pytest.mark.asyncio
    async def test_like_requires_all_words(self, search_repository):
        result = await _list(search_repository, like="climate observations")
        assert self._ids(result) == [DS_ALPHA_ID]

    @pytest.mark.asyncio
    async def test_like_trailing_wildcard(self, search_repository):
        result = await _list(search_repository, like="geno*")
        assert self._ids(result) == [DS_BETA_ID]

    @pytest.mark.asyncio
    async def test_like_leading_wildcard(self, search_repository):
        result = await _list(search_repository, like="*ology")
        assert set(self._ids(result)) == {
            DS_ALPHA_ID, DS_BETA_ID, DS_GAMMA_ID}
        result = await _list(search_repository, like="*atology")
        assert self._ids(result) == [DS_GAMMA_ID]

    @pytest.mark.asyncio
    async def test_like_single_character_wildcard(self, search_repository):
        result = await _list(search_repository, like="gen?me")
        assert self._ids(result) == [DS_BETA_ID]

    @pytest.mark.asyncio
    async def test_like_without_match_returns_empty(self, search_repository):
        result = await _list(search_repository, like="astronomy")
        assert result["total"] == 0
        assert result["datasets"] == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("like", ["C++ pipeline", "(2024)", 'pipeline"', "genome~ atlas:"])
    async def test_like_special_characters_are_literal(self, search_repository, like):
        result = await _list(search_repository, like=like)
        assert self._ids(result) == [DS_BETA_ID]

    @pytest.mark.asyncio
    async def test_like_operators_are_plain_words(self, search_repository):
        # Would match alpha and gamma if NOT were read as a negation.
        result = await _list(search_repository, like="NOT genome")
        assert result["total"] == 0

    @pytest.mark.asyncio
    @pytest.mark.parametrize("like", ["", "   ", "*", "+-"])
    async def test_like_without_words_is_ignored(self, search_repository, like):
        result = await _list(search_repository, like=like)
        assert result["total"] == 3

    @pytest.mark.asyncio
    async def test_like_orders_exact_word_before_prefix(self, search_repository):
        # gamma only matches through the "climates" prefix
        result = await _list(search_repository, like="climate")
        assert result["total"] == 3
        assert self._ids(result)[-1] == DS_GAMMA_ID

    @pytest.mark.asyncio
    async def test_like_explicit_order_wins(self, search_repository):
        result = await _list(
            search_repository, like="clim",
            orderBy=[DatasetSortField.DATE_PUBLISHED],
            direction=SortDirection.DESC,
        )
        assert self._ids(result) == [DS_GAMMA_ID, DS_BETA_ID, DS_ALPHA_ID]

    @pytest.mark.asyncio
    async def test_like_combined_with_date(self, search_repository):
        result = await _list(search_repository, like="clim",
                             publishedFrom=date(2024, 6, 1))
        assert set(self._ids(result)) == {DS_BETA_ID, DS_GAMMA_ID}

    @pytest.mark.asyncio
    async def test_like_combined_with_node_ids(self, search_repository):
        result = await _list(search_repository, like="clim",
                             nodeIds=[DS_GAMMA_ID])
        assert self._ids(result) == [DS_GAMMA_ID]

    @pytest.mark.asyncio
    async def test_like_pagination(self, search_repository):
        seen = []
        for page in (1, 2, 3):
            result = await _list(search_repository, like="clim",
                                 page=page, pageSize=1)
            assert result["total"] == 3
            seen += self._ids(result)
        assert set(seen) == {DS_ALPHA_ID, DS_BETA_ID, DS_GAMMA_ID}

    # -- license -------------------------------------------------------------

    @pytest.mark.asyncio
    async def test_license_substring_case_insensitive(self, search_repository):
        result = await _list(search_repository, license="cc-by")
        assert self._ids(result) == [DS_ALPHA_ID]

    @pytest.mark.asyncio
    async def test_license_without_match(self, search_repository):
        result = await _list(search_repository, license="apache")
        assert result["total"] == 0

    # -- uploadedBy ----------------------------------------------------------

    @pytest.mark.asyncio
    async def test_uploaded_by_exact_match(self, search_repository):
        result = await _list(search_repository, uploadedBy="user-1")
        assert self._ids(result) == [DS_ALPHA_ID]

    @pytest.mark.asyncio
    async def test_uploaded_by_is_not_a_substring_match(self, search_repository):
        result = await _list(search_repository, uploadedBy="user")
        assert result["total"] == 0

    @pytest.mark.asyncio
    async def test_uploaded_by_unknown_user(self, search_repository):
        result = await _list(search_repository, uploadedBy="user-3")
        assert result["total"] == 0

    @pytest.mark.asyncio
    async def test_uploaded_by_combined_with_another_filter(self, search_repository):
        result = await _list(search_repository, uploadedBy="user-2", license="cc-by")
        assert result["total"] == 0

    # -- fieldsOfScience -----------------------------------------------------

    @pytest.mark.asyncio
    async def test_field_of_science_single(self, search_repository):
        result = await _list(search_repository,
                             fieldsOfScience=["health sciences"])
        assert self._ids(result) == [DS_BETA_ID]

    @pytest.mark.asyncio
    async def test_field_of_science_any_of(self, search_repository):
        result = await _list(search_repository,
                             fieldsOfScience=["Earth sciences", "Health sciences"])
        assert set(self._ids(result)) == {DS_ALPHA_ID, DS_BETA_ID}

    @pytest.mark.asyncio
    async def test_field_of_science_is_not_a_substring_match(self, search_repository):
        result = await _list(search_repository, fieldsOfScience=["sciences"])
        assert result["total"] == 0

    # -- size ----------------------------------------------------------------

    @pytest.mark.asyncio
    @pytest.mark.parametrize("bounds, expected", [
        ({"maxSizeBytes": 100_000_000}, {DS_ALPHA_ID}),
        ({"minSizeBytes": 100_000_000}, {DS_BETA_ID}),
        # Bounds are inclusive.
        ({"minSizeBytes": 50_000_000, "maxSizeBytes": 50_000_000}, {DS_ALPHA_ID}),
    ])
    async def test_size_bounds(self, search_repository, bounds, expected):
        """ds-gamma has no size, so no size bound ever returns it."""
        result = await _list(search_repository, **bounds)
        assert set(self._ids(result)) == expected

    @pytest.mark.asyncio
    @pytest.mark.parametrize("direction, expected", [
        (SortDirection.ASC, [DS_ALPHA_ID, DS_BETA_ID, DS_GAMMA_ID]),
        (SortDirection.DESC, [DS_BETA_ID, DS_ALPHA_ID, DS_GAMMA_ID]),
    ])
    async def test_order_by_size_puts_datasets_without_size_last(
            self, search_repository, direction, expected):
        result = await _list(search_repository,
                             orderBy=[DatasetSortField.SIZE], direction=direction)
        assert self._ids(result) == expected

    @pytest.mark.asyncio
    async def test_all_metadata_filters_combined(self, search_repository):
        result = await _list(search_repository, like="clim", license="mit",
                             fieldsOfScience=["Biological sciences"])
        assert self._ids(result) == [DS_BETA_ID]


# ---------------------------------------------------------------------------
# Date normalisation and sort-by-date
#
# All tests in this class share a single Neo4j container via
# mixed_date_repository, which seeds four datasets with datePublished values
# written in three different input formats.
#
# Expected normalised ISO-8601 storage (chronological ASC order):
#   ds-date-a  "15-01-2023" (DD-MM-YYYY)  → 2023-01-15
#   ds-date-b  "2024-01-15" (ISO)          → 2024-01-15
#   ds-date-c  "01/06/2024" (DD/MM/YYYY)  → 2024-06-01
#   ds-date-d  "2025-03-01" (ISO)          → 2025-03-01
# ---------------------------------------------------------------------------

class TestOrderByDate:

    def _root(self, ds) -> object:
        return next(n for n in ds.nodes if "sc:Dataset" in n.labels)

    def _dates(self, result: dict) -> list[str]:
        return [self._root(ds).properties["datePublished"] for ds in result["datasets"]]

    @pytest.mark.asyncio
    async def test_dates_are_normalised_to_iso(self, mixed_date_repository):
        """All datePublished values must be stored as YYYY-MM-DD regardless of input format."""
        result = await _list(mixed_date_repository)
        for ds in result["datasets"]:
            date_val = self._root(ds).properties.get("datePublished", "")
            assert len(date_val) == 10 and date_val[4] == "-" and date_val[7] == "-", (
                f"datePublished {date_val!r} is not in YYYY-MM-DD format "
                f"for dataset {self._root(ds).id!r}"
            )

    @pytest.mark.asyncio
    async def test_dd_mm_yyyy_normalised_correctly(self, mixed_date_repository):
        """DD-MM-YYYY input '15-01-2023' must be stored as '2023-01-15'."""
        result = await _list(mixed_date_repository, nodeIds=[DS_DATE_A_ID])
        stored_date = self._root(
            result["datasets"][0]).properties["datePublished"]
        assert stored_date == "2023-01-15"

    @pytest.mark.asyncio
    async def test_dd_slash_mm_yyyy_normalised_correctly(self, mixed_date_repository):
        """DD/MM/YYYY input '01/06/2024' must be stored as '2024-06-01'."""
        result = await _list(mixed_date_repository, nodeIds=[DS_DATE_C_ID])
        stored_date = self._root(
            result["datasets"][0]).properties["datePublished"]
        assert stored_date == "2024-06-01"

    @pytest.mark.asyncio
    async def test_sort_asc_by_date_returns_chronological_order(self, mixed_date_repository):
        """Sorting ASC by datePublished must return datasets oldest-first."""
        result = await _list(
            mixed_date_repository,
            orderBy=[DatasetSortField.DATE_PUBLISHED],
            direction=SortDirection.ASC,
        )
        dates = self._dates(result)
        assert dates == sorted(dates), (
            f"ASC sort by datePublished not chronological: {dates}"
        )
        assert dates[0] == "2023-01-15", f"Oldest dataset should be first, got {dates[0]}"

    @pytest.mark.asyncio
    async def test_sort_desc_by_date_returns_reverse_chronological_order(self, mixed_date_repository):
        """Sorting DESC by datePublished must return datasets newest-first."""
        result = await _list(
            mixed_date_repository,
            orderBy=[DatasetSortField.DATE_PUBLISHED],
            direction=SortDirection.DESC,
        )
        dates = self._dates(result)
        assert dates == sorted(dates, reverse=True), (
            f"DESC sort by datePublished not reverse-chronological: {dates}"
        )
        assert dates[0] == "2025-03-01", f"Newest dataset should be first, got {dates[0]}"

    @pytest.mark.asyncio
    async def test_sort_order_matches_expected_sequence(self, mixed_date_repository):
        """Full ASC sequence must be exactly [2023-01-15, 2024-01-15, 2024-06-01, 2025-03-01]."""
        result = await _list(
            mixed_date_repository,
            orderBy=[DatasetSortField.DATE_PUBLISHED],
            direction=SortDirection.ASC,
        )
        assert self._dates(result) == [
            "2023-01-15", "2024-01-15", "2024-06-01", "2025-03-01"]

    @pytest.mark.asyncio
    async def test_date_range_filter_works_with_mixed_input_formats(self, mixed_date_repository):
        """publishedFrom/publishedTo must correctly bound datasets after normalisation."""
        # Only ds-date-b (2024-01-15) and ds-date-c (2024-06-01) fall in 2024
        result = await _list(
            mixed_date_repository,
            publishedFrom=date(2024, 1, 1),
            publishedTo=date(2024, 12, 31),
        )
        assert result["total"] == 2
        ids = {str(self._root(ds).id) for ds in result["datasets"]}
        assert ids == {DS_DATE_B_ID, DS_DATE_C_ID}


# ---------------------------------------------------------------------------
# mimeType filter: full subgraph must be returned
#
# Requirement: filtering by mimeType selects datasets that CONTAIN at least
# one FileObject of the given type, but the response must include ALL connected
# nodes for those datasets — not only the nodes matching the filter type.
#
# Seed (mixed_types_repository):
#   ds-mixed    cr:FileObject+CSV  +  cr:FileObject+PDFSet
#   ds-csv-only cr:FileObject+CSV
#   ds-pdf-only cr:FileObject+PDFSet
# ---------------------------------------------------------------------------

class TestMimeTypeFullSubgraph:

    def _file_labels(self, ds) -> set[frozenset]:
        """Return the set of label-sets for every cr:FileObject node in ds."""
        return {
            frozenset(n.labels)
            for n in ds.nodes
            if "cr:FileObject" in n.labels
        }

    def _root_id(self, ds) -> str:
        return str(next(n.id for n in ds.nodes if "sc:Dataset" in n.labels))

    # -- selection correctness -----------------------------------------------

    @pytest.mark.asyncio
    async def test_csv_filter_selects_csv_and_mixed_datasets(self, mixed_types_repository):
        result = await _list(mixed_types_repository, mimeTypes=[MimeType.CSV])
        assert result["total"] == 2
        ids = {self._root_id(ds) for ds in result["datasets"]}
        assert ids == {DS_MIXED_ID, DS_CSV_ONLY_ID}

    @pytest.mark.asyncio
    async def test_pdf_filter_selects_pdf_and_mixed_datasets(self, mixed_types_repository):
        result = await _list(mixed_types_repository, mimeTypes=[MimeType.PDF])
        assert result["total"] == 2
        ids = {self._root_id(ds) for ds in result["datasets"]}
        assert ids == {DS_MIXED_ID, DS_PDF_ONLY_ID}

    # -- full subgraph correctness -------------------------------------------

    @pytest.mark.asyncio
    async def test_csv_filter_returns_all_file_nodes_of_mixed_dataset(
        self, mixed_types_repository
    ):
        """
        A dataset that has both a CSV and a PDF file must return BOTH file nodes
        when the query filters by text/csv — not only the CSV node.
        """
        result = await _list(mixed_types_repository, mimeTypes=[MimeType.CSV])
        mixed = next(
            ds for ds in result["datasets"] if self._root_id(ds) == DS_MIXED_ID
        )
        label_sets = self._file_labels(mixed)
        assert frozenset(["cr:FileObject", "CSV", "Data"]) in label_sets, (
            "CSV file node missing from ds-mixed when filtered by text/csv"
        )
        assert frozenset(["cr:FileObject", "PDFSet", "Data"]) in label_sets, (
            "PDF file node incorrectly stripped from ds-mixed when filtered by text/csv"
        )

    @pytest.mark.asyncio
    async def test_pdf_filter_returns_all_file_nodes_of_mixed_dataset(
        self, mixed_types_repository
    ):
        """
        A dataset that has both a CSV and a PDF file must return BOTH file nodes
        when the query filters by application/pdf.
        """
        result = await _list(mixed_types_repository, mimeTypes=[MimeType.PDF])
        mixed = next(
            ds for ds in result["datasets"] if self._root_id(ds) == DS_MIXED_ID
        )
        label_sets = self._file_labels(mixed)
        assert frozenset(["cr:FileObject", "PDFSet", "Data"]) in label_sets, (
            "PDF file node missing from ds-mixed when filtered by application/pdf"
        )
        assert frozenset(["cr:FileObject", "CSV", "Data"]) in label_sets, (
            "CSV file node incorrectly stripped from ds-mixed when filtered by application/pdf"
        )

    @pytest.mark.asyncio
    async def test_no_filter_returns_all_nodes_of_all_datasets(self, mixed_types_repository):
        """Baseline: unfiltered list returns full subgraphs for all datasets."""
        result = await _list(mixed_types_repository)
        assert result["total"] == 3
        mixed = next(
            ds for ds in result["datasets"] if self._root_id(ds) == DS_MIXED_ID
        )
        assert len(self._file_labels(mixed)) == 2, (
            "ds-mixed should have 2 file nodes when no filter is applied"
        )


# ---------------------------------------------------------------------------
# mimeType filter: encodingFormat property on cr:FileObject (no type label)
#
# Requirement: mimeTypes filter must find datasets whose file nodes store the
# MIME type in the ``encodingFormat`` property even when no specific type label
# (e.g. "JSON") is present — as is the case for newer-ingested datasets.
#
# Seed:
#   ds-json  cr:FileObject only (no "JSON" label), encodingFormat="application/json"
# ---------------------------------------------------------------------------

class TestEncodingFormatFilter:

    @pytest_asyncio.fixture(scope="class")
    async def encoding_format_repository(
        self,
        neo4j_container_class: Neo4jContainer,
    ) -> AsyncGenerator[Neo4jDatasetRepository, None]:
        """
        Repository seeded with a single dataset whose file node has
        encodingFormat="application/json" but NO "JSON" node label.
        """
        from moma_management.domain.dataset import Dataset
        from moma_management.domain.generated.edges.edge_schema import Edge
        from moma_management.domain.generated.nodes.node_schema import Node

        uri = neo4j_container_class.get_connection_url()
        auth = (neo4j_container_class.username, neo4j_container_class.password)
        driver = AsyncGraphDatabase.driver(uri, auth=auth)
        async with driver.session() as session:
            repo = Neo4jDatasetRepository(session)
            ds = Dataset(
                nodes=[
                    Node(
                        id=DS_JSON_ID,
                        labels=["sc:Dataset"],
                        properties={"datePublished": "2025-01-01",
                                    "status": "ready"},
                    ),
                    Node(
                        id=DS_JSON_FILE_ID,
                        # Only cr:FileObject — no "JSON" label
                        labels=["cr:FileObject", "Data"],
                        properties={"name": "data.json", "encodingFormat": "application/json"},
                    ),
                ],
                edges=[
                    Edge(**{"from": DS_JSON_ID, "to": DS_JSON_FILE_ID, "labels": ["distribution"]})],
            )
            await repo.create(ds)
            yield repo
        await driver.close()

    @pytest.mark.asyncio
    async def test_encoding_format_matched_without_type_label(
        self, encoding_format_repository
    ):
        """
        A cr:FileObject node with encodingFormat="application/json" but no
        "JSON" label must be returned when filtering by mimeTypes=application/json.
        """
        result = await _list(
            encoding_format_repository, mimeTypes=[MimeType.JSON]
        )
        assert result["total"] == 1
        root_ids = {
            str(n.id)
            for ds in result["datasets"]
            for n in ds.nodes
            if "sc:Dataset" in n.labels
        }
        assert root_ids == {DS_JSON_ID}

    @pytest.mark.asyncio
    async def test_different_mime_type_does_not_match(
        self, encoding_format_repository
    ):
        """
        Filtering by a MIME type not present in any encodingFormat must return
        no datasets (no cross-contamination).
        """
        result = await _list(
            encoding_format_repository, mimeTypes=[MimeType.PDF]
        )
        assert result["total"] == 0

    @pytest.mark.asyncio
    async def test_no_mime_filter_returns_all(self, encoding_format_repository):
        """Empty mimeTypes list must not restrict results."""
        result = await _list(encoding_format_repository, mimeTypes=[])
        assert result["total"] == 1


@pytest.mark.asyncio
async def test_prevent_ap_or_ml_traversal(
    dataset_repository: Neo4jDatasetRepository,
):
    """
    The dataset repository can't interact with non-Dataset nodes
    """
    from moma_management.domain.generated.edges.edge_schema import Edge
    from moma_management.domain.generated.nodes.node_schema import Node

    ds_id = DS_FORBIDDEN_TEST_ID
    blue_id = BLUE_FILE_NODE_ID

    # One node per forbidden edge type — simulating orange/green nodes
    orange_nodes = {
        # start at 3 to avoid collision with root (1) and blue (2)
        edge_type: ORANGE_NODE_BASE.format(index=idx + 3)
        for idx, edge_type in enumerate(Neo4jDatasetRepository.FORBIDDEN_EDGES)
    }

    dataset = Dataset.model_construct(
        nodes=[
            Node(id=ds_id, labels=["sc:Dataset"],
                 properties={"status": "ready"}),
            Node(id=blue_id, labels=["cr:FileObject", "Data"], properties={}),
            *[
                Node(id=node_id, labels=["Operator"], properties={})
                for node_id in orange_nodes.values()
            ],
        ],
        edges=[
            # Normal edge — must be traversed
            Edge(**{"from": ds_id, "to": blue_id, "labels": ["distribution"]}),
            # Forbidden edges — must NOT be traversed
            *[
                Edge(**{"from": ds_id, "to": node_id, "labels": [edge_type]})
                for edge_type, node_id in orange_nodes.items()
            ],
        ],
    )

    await dataset_repository.create(dataset)
    result = await dataset_repository.get(ds_id)

    assert result is not None
    returned_ids = {str(n.id) for n in result.nodes}

    # The blue node must be present
    assert blue_id in returned_ids, "Blue node reachable via normal edge must be returned"

    # No orange/green node may appear in the result
    for edge_type, node_id in orange_nodes.items():
        assert node_id not in returned_ids, (
            f"Node connected via forbidden edge '{edge_type}' must not be returned"
        )
