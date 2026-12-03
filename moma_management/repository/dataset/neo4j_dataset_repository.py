import re
import time
from logging import getLogger
from typing import List, Optional

from neo4j import AsyncManagedTransaction, AsyncSession
from pydantic import ValidationError as PydanticValidationError

from moma_management.domain.dataset import Dataset
from moma_management.domain.exceptions import RepositoryError
from moma_management.domain.filters import DatasetFilter, DatasetSortField
from moma_management.domain.generated.moma_schema import MoMaGraphModel
from moma_management.repository.neo4j_pgson_mixin import Neo4jPgJsonMixin

logger = getLogger(__name__)


class Neo4jDatasetRepository(Neo4jPgJsonMixin):
    """Neo4j-backed implementation of DatasetRepository."""

    # These edges links datasets to models, APs, or DatasetRelationships so must
    # be excluded when maniulating datasets in isolation
    FORBIDDEN_EDGES: list[str] = ["fitted_on", "input",
                                  "output", "perform_inference", "trained_on",
                                  "VIRTUAL_BELONGS_TO", "HAS_TARGET"]

    _FULLTEXT_INDEX_NAME = "dataset_fulltext"

    _INDEX_STATEMENTS: list[str] = [
        "CREATE CONSTRAINT dataset_id_unique IF NOT EXISTS "
        "FOR (n:`sc:Dataset`) REQUIRE n.id IS UNIQUE",
        "CREATE INDEX dataset_id IF NOT EXISTS "
        "FOR (n:`sc:Dataset`) ON (n.id)",
        "CREATE INDEX dataset_date_published IF NOT EXISTS "
        "FOR (n:`sc:Dataset`) ON (n.datePublished)",
        "CREATE INDEX dataset_status IF NOT EXISTS "
        "FOR (n:`sc:Dataset`) ON (n.status)",
        f"CREATE FULLTEXT INDEX {_FULLTEXT_INDEX_NAME} IF NOT EXISTS "
        "FOR (n:`sc:Dataset`) ON EACH [n.name, n.headline, n.keywords, n.description]",
    ]
    _indexes_ensured: bool = False

    def __init__(self, session: AsyncSession):
        self._session = session

    @classmethod
    async def create_with_indexes(cls, session: AsyncSession) -> "Neo4jDatasetRepository":
        repo = cls(session)
        if not cls._indexes_ensured:
            for stmt in cls._INDEX_STATEMENTS:
                await session.run(stmt)
            cls._indexes_ensured = True
            logger.info("Neo4jDatasetRepository indexes ensured")

            # Backfill VIRTUAL_BELONGS_TO for existing datasets.
            # Uses MERGE so it is idempotent and safe to re-run.
            backfill_edges = [
                "fitted_on", "input", "output",
                "perform_inference", "trained_on", "HAS_TARGET",
            ]
            await session.run(
                """//cypher
                MATCH (d:`sc:Dataset`)
                OPTIONAL MATCH path=(d)-[*1..4]-(m)
                WHERE NONE(r IN relationships(path) WHERE type(r) IN $forbiddenEdges)
                  AND m <> d
                WITH d, collect(DISTINCT m) AS children
                UNWIND children AS child
                MERGE (child)-[:VIRTUAL_BELONGS_TO]->(d)
                """,
                forbiddenEdges=backfill_edges,
            )
            logger.info(
                "Neo4jDatasetRepository VIRTUAL_BELONGS_TO backfill done")

            # Warm-up: touch Dataset nodes so Neo4j loads them into page cache.
            # This avoids the cold-cache penalty on the first real query.
            await session.run(
                "MATCH (n:`sc:Dataset`) RETURN count(n) AS c"
            )
            logger.info("Neo4jDatasetRepository page-cache warm-up done")
        return repo

    async def _create_dataset_with_virtual_edges(
        self, tx: AsyncManagedTransaction, dataset: Dataset
    ) -> None:
        """Write the full PG-JSON graph and add VIRTUAL_BELONGS_TO edges."""
        await self.create_pgson(tx, dataset)

        root_id = dataset.root_id
        child_ids = [str(n.id) for n in dataset.nodes if str(n.id) != root_id]
        if child_ids:
            await tx.run(
                """//cypher
                UNWIND $childIds AS childId
                MATCH (child {id: childId})
                MATCH (root:`sc:Dataset` {id: $rootId})
                MERGE (child)-[:VIRTUAL_BELONGS_TO]->(root)
                """,
                childIds=child_ids,
                rootId=root_id,
            )

    async def create(self, dataset: Dataset) -> str:
        """Store a full PG-JSON graph (nodes + edges)."""
        try:
            await self._session.execute_write(
                self._create_dataset_with_virtual_edges, dataset
            )
            return "success"
        except Exception as e:
            logger.error("Neo4j upload failed: %s", e)
            return f"Error: {str(e)}"

    async def delete(self, id: str) -> int:
        """
        Delete a dataset and its full connected subgraph by id.
        """
        query = """//cypher
            MATCH (d:`sc:Dataset` {id: $datasetId})
            OPTIONAL MATCH path=(d)-[*1..10]-(m)
            WHERE NONE(r IN relationships(path) WHERE type(r) IN $forbiddenEdges)
            WITH d, collect(DISTINCT m) AS related
            FOREACH (n IN related | DETACH DELETE n)
            DETACH DELETE d
            RETURN 1 AS deletedRows
        """
        result = await self._session.run(
            query, datasetId=id, forbiddenEdges=self.FORBIDDEN_EDGES)
        record = await result.single()
        return record["deletedRows"] if record else 0

    async def has_referencing_aps(self, dataset_id: str) -> bool:
        """Return True if at least one AP references a node in this dataset."""
        query = """//cypher
            MATCH (d:`sc:Dataset` {id: $datasetId})
            MATCH path=(d)-[*1..4]-(data)
            WHERE NONE(r IN relationships(path) WHERE type(r) IN $forbiddenEdges)
            WITH collect(DISTINCT data) AS data_nodes
            UNWIND data_nodes AS dn
            MATCH (dn)-[:input]->(:Operator)
            RETURN true AS referenced
            LIMIT 1
        """
        result = await self._session.run(
            query, datasetId=dataset_id, forbiddenEdges=self.FORBIDDEN_EDGES
        )
        record = await result.single()
        return record is not None

    async def get(self, id: str) -> Optional[Dataset]:
        """Fetch a single dataset and its full subgraph by root node id."""
        query = """//cypher
        MATCH (n:`sc:Dataset` {id: $datasetId})

        // Hop 1
        OPTIONAL MATCH (n)-[r1]-(h1)
        WHERE NOT type(r1) IN $forbiddenEdges
        WITH n, collect(DISTINCT h1) AS h1n

        // Hop 2
        UNWIND CASE WHEN size(h1n) > 0 THEN h1n ELSE [null] END AS h1
        OPTIONAL MATCH (h1)-[r2]-(h2)
        WHERE NOT type(r2) IN $forbiddenEdges
          AND NOT h2 IN h1n AND h2 <> n
        WITH n, h1n, collect(DISTINCT h2) AS h2n

        // Hop 3
        UNWIND CASE WHEN size(h2n) > 0 THEN h2n ELSE [null] END AS h2
        OPTIONAL MATCH (h2)-[r3]-(h3)
        WHERE NOT type(r3) IN $forbiddenEdges
          AND NOT h3 IN h1n AND NOT h3 IN h2n AND h3 <> n
        WITH n, h1n, h2n, collect(DISTINCT h3) AS h3n

        // Hop 4
        UNWIND CASE WHEN size(h3n) > 0 THEN h3n ELSE [null] END AS h3
        OPTIONAL MATCH (h3)-[r4]-(h4)
        WHERE NOT type(r4) IN $forbiddenEdges
          AND NOT h4 IN h1n AND NOT h4 IN h2n AND NOT h4 IN h3n AND h4 <> n
        WITH n, h1n, h2n, h3n, collect(DISTINCT h4) AS h4n

        WITH n, [n] + h1n + h2n + h3n + h4n AS allNodes

        // Collect edges as lightweight maps instead of full Relationship objects
        UNWIND allNodes AS a
        OPTIONAL MATCH (a)-[r]->(b)
        WHERE b IN allNodes AND NOT type(r) IN $forbiddenEdges
        WITH allNodes,
             collect(DISTINCT {from: startNode(r).id, to: endNode(r).id, type: type(r), props: properties(r)}) AS edgeMaps

        // Project nodes as lightweight maps instead of full Node objects
        RETURN [x IN allNodes | {id: x.id, labels: labels(x), props: properties(x)}] AS node_maps,
               [e IN edgeMaps WHERE e.from IS NOT NULL] AS edge_maps
        """
        try:
            result = await self._session.run(
                query,
                datasetId=id,
                forbiddenEdges=self.FORBIDDEN_EDGES,
            )
            record = await result.single()
            if not record:
                return None
            graph = self._build_dataset_from_maps(
                record["node_maps"],
                record["edge_maps"],
            )
            # NOTE: Skipping validation here since if the datasets are in the DB, they should be well-formed.
            return Dataset.model_construct(nodes=graph.nodes, edges=graph.edges)
        except Exception as e:
            logger.error("Neo4j get failed: %s", e)
            return None

    async def _get_batch(self, ids: List[str]) -> List[Dataset]:
        """Fetch full subgraphs for multiple dataset IDs in a single query.

        Uses VIRTUAL_BELONGS_TO edges (maintained on every write) to collect
        child nodes without a per-dataset 4-hop traversal, then gathers edges
        in one pass.  Result order matches the input *ids* order.
        """
        query = """//cypher
        UNWIND $datasetIds AS datasetId
        MATCH (n:`sc:Dataset` {id: datasetId})
        OPTIONAL MATCH (child)-[:VIRTUAL_BELONGS_TO]->(n)
        WITH n, [n] + collect(DISTINCT child) AS allNodes

        UNWIND allNodes AS a
        OPTIONAL MATCH (a)-[r]->(b)
        WHERE b IN allNodes AND NOT type(r) IN $forbiddenEdges
        WITH n, allNodes,
             collect(DISTINCT {from: startNode(r).id, to: endNode(r).id,
                                type: type(r), props: properties(r)}) AS edgeMaps

        RETURN n.id AS datasetId,
               [x IN allNodes | {id: x.id, labels: labels(x), props: properties(x)}] AS node_maps,
               [e IN edgeMaps WHERE e.from IS NOT NULL] AS edge_maps
        """
        result = await self._session.run(
            query, datasetIds=ids, forbiddenEdges=self.FORBIDDEN_EDGES
        )
        by_id: dict[str, Dataset] = {}
        async for record in result:
            try:
                graph = self._build_dataset_from_maps(
                    record["node_maps"], record["edge_maps"]
                )
                by_id[record["datasetId"]] = Dataset.model_construct(
                    nodes=graph.nodes, edges=graph.edges
                )
            except Exception as e:
                logger.error("Neo4j _get_batch error for %s: %s",
                             record["datasetId"], e)

        # Preserve the sort order from the ID query
        return [by_id[id_] for id_ in ids if id_ in by_id]

    async def list(self, criteria: DatasetFilter) -> List[Dataset]:
        try:
            t0 = time.monotonic()

            skip = (criteria.page - 1) * criteria.pageSize
            limit = criteria.pageSize
            order = criteria.direction.value.upper()

            def _order_expr(field: DatasetSortField) -> str:
                if field.value == "datePublished":
                    return f"n.`datePublished` {order}"
                if field.value == "size":
                    # Neo4j sorts a missing value first in DESC: "largest first"
                    # would open on every dataset without a size.
                    return f"n.`size` IS NULL, n.`size` {order}"
                return f"n.`{field.value}` {order}"

            like_query = Neo4jDatasetRepository.build_like_query(criteria.like)

            if criteria.orderBy:
                # The id breaks ties: rows with equal sort values have no
                # defined order, so SKIP/LIMIT pages could overlap.
                order_clause = ", ".join(
                    [_order_expr(k) for k in criteria.orderBy] + ["n.id ASC"])
            elif like_query:
                order_clause = "score DESC, n.id ASC"
            else:
                order_clause = "n.id ASC"

            # A free-text search starts from the full-text index instead of
            # scanning every dataset.
            if like_query:
                source = (
                    f"CALL db.index.fulltext.queryNodes('{self._FULLTEXT_INDEX_NAME}', $like) "
                    "YIELD node AS {alias}, score"
                )
            else:
                source = "MATCH ({alias}:`sc:Dataset`)"

            node_labels = [t.value for t in criteria.types]
            mime_type_values = [mt.value for mt in criteria.mimeTypes]

            filter_where = """(
                $nodeIds = []
                OR {alias}.id IN $nodeIds
                OR EXISTS {{ MATCH (c)-[:VIRTUAL_BELONGS_TO]->({alias}) WHERE c.id IN $nodeIds }}
            )
            AND ($publishedDateFrom IS NULL OR {alias}.datePublished >= $publishedDateFrom)
            AND ($publishedDateTo IS NULL OR {alias}.datePublished <= $publishedDateTo)
            AND ($status IS NULL OR {alias}.status = $status)
            AND ($license IS NULL OR toLower({alias}.license) CONTAINS $license)
            AND ($uploadedBy IS NULL OR {alias}.uploadedBy = $uploadedBy)
            AND ($minSizeBytes IS NULL OR {alias}.size >= $minSizeBytes)
            AND ($maxSizeBytes IS NULL OR {alias}.size <= $maxSizeBytes)
            AND (
                $fieldsOfScience = []
                OR ANY(f IN {alias}.fieldOfScience WHERE toLower(f) IN $fieldsOfScience)
            )
            AND (
                ($nodeLabels = [] AND $mimeTypeValues = [])
                OR EXISTS {{
                    MATCH path=({alias})-[*1..4]-(x)
                    WHERE NONE(r IN relationships(path) WHERE type(r) IN $forbiddenEdges)
                    AND (ANY(t IN $nodeLabels WHERE t IN labels(x)) OR x.encodingFormat IN $mimeTypeValues)
                }}
            )"""

            base_params = dict(
                nodeIds=criteria.nodeIds or [],
                publishedDateFrom=criteria.publishedFrom.isoformat(
                ) if criteria.publishedFrom else None,
                publishedDateTo=criteria.publishedTo.isoformat() if criteria.publishedTo else None,
                status=criteria.status.value if criteria.status is not None else None,
                like=like_query,
                license=(criteria.license or "").strip().lower() or None,
                uploadedBy=criteria.uploadedBy,
                minSizeBytes=criteria.minSizeBytes,
                maxSizeBytes=criteria.maxSizeBytes,
                fieldsOfScience=[f.lower() for f in criteria.fieldsOfScience],
                nodeLabels=node_labels,
                mimeTypeValues=mime_type_values,
                forbiddenEdges=self.FORBIDDEN_EDGES,
            )

            # ---------------- COUNT query ----------------
            count_query = f"""//cypher
            {source.format(alias="m")}
            WHERE {filter_where.format(alias="m")}
            RETURN count(DISTINCT m) AS total
            """

            t1 = time.monotonic()

            count_result = await self._session.run(count_query, **base_params)
            count_record = await count_result.single()
            total: int = count_record["total"] if count_record else 0

            if total == 0 or skip >= total:
                return {
                    "datasets": [],
                    "page": criteria.page,
                    "pageSize": criteria.pageSize,
                    "total": total,
                }

            # ---------------- PAGINATED IDs query ----------------
            ids_query = f"""//cypher
            {source.format(alias="n")}
            WHERE {filter_where.format(alias="n")}
            WITH n{", score" if like_query else ""}
            ORDER BY {order_clause}
            SKIP $skip LIMIT $limit
            RETURN {{id: n.id, labels: labels(n), props: properties(n)}} AS root
            """

            ids_result = await self._session.run(
                ids_query, **base_params, skip=skip, limit=limit
            )
            roots = [record["root"] async for record in ids_result]

            t2 = time.monotonic()

            # ---------------- FETCH SUBGRAPHS (SINGLE BATCH QUERY) ----------------
            # Skipped when only root-node properties are asked for: the
            # subgraphs would be dropped by the property filtering below.
            prop_values = {p.value for p in criteria.properties}
            include_subgraph = bool(
                prop_values & {"distribution", "recordSet"})
            if include_subgraph or not prop_values:
                datasets = await self._get_batch([r["id"] for r in roots])
            else:
                datasets = [self._build_dataset_from_maps([r], []) for r in roots]

            t3 = time.monotonic()

            logger.info(
                "Dataset list: filter+ids=%.3fs  subgraphs=%.3fs  total=%d",
                t2 - t1, t3 - t2, len(datasets),
            )

            # ---------------- PROPERTY FILTERING ----------------
            if criteria.properties:
                scalar_props = prop_values - {"distribution", "recordSet"}

                filtered = []
                for ds in datasets:
                    nodes = []
                    for n in ds.nodes:
                        if "sc:Dataset" in n.labels:
                            filtered_props = {
                                k: v for k, v in n.properties.items()
                                if k in scalar_props
                            }
                            nodes.append(n.model_copy(
                                update={"properties": filtered_props}))
                        elif include_subgraph:
                            nodes.append(n)
                    edges = ds.edges if include_subgraph else None
                    filtered.append(MoMaGraphModel(nodes=nodes, edges=edges))
                datasets = filtered

            return {
                "datasets": datasets,
                "page": criteria.page,
                "pageSize": criteria.pageSize,
                "total": total,
            }

        except Exception as e:
            logger.error("Neo4j retrieve failed: %s", e)
            return {"error": str(e)}

    async def update(self, pg_json: Dataset) -> dict:
        """Update properties of existing nodes."""
        try:
            batch = [
                {
                    "id": node.id,
                    "properties": self._sanitize_properties(node.properties)
                }
                for node in pg_json.nodes
            ]

            cypher_query = """
                    UNWIND $batch AS row
                    MATCH (n { id: row.id })
                    SET n += row.properties
                    RETURN count(n) AS updated
                    """
            result = await self._session.run(cypher_query, {"batch": batch})
            record = await result.single()
            return {
                "status": "success",
                "updated": record["updated"]
            }
        except Exception as e:
            logger.error("Neo4j update failed: %s", e)
            return {"error": str(e), "updated": "0"}

    @staticmethod
    def build_like_query(like: str | None) -> str | None:
        """
        Turn a free-text search into a Lucene query for the dataset full-text index.

        Every word must match. A word without wildcard matches as a prefix, exact
        matches being ranked first. Returns ``None`` when there is nothing to
        search for.
        """
        terms = []
        # For every word in the search string, in lower case for case-insensitive matching.
        for word in re.findall(r"[\w*?]+", (like or "").lower()):

            # NOTE : Edge case: if the term is only wildcards, skip it.
            # Matching * is basically match all so it is not useful and can lead to very slow queries.
            if not word.strip("*?"):
                continue

            # If the term contains wildcards, use it as-is, Lucene can handle this.
            if "*" in word or "?" in word:
                terms.append(word)
            # Default behavior: match exact words first, then prefix matches with a low score.
            else:
                terms.append(f"({word} OR {word}*^0.1)")

        return " AND ".join(terms) or None
