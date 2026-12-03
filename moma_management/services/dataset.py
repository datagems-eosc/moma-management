import logging
from pathlib import Path
from typing import Any, Dict, List

from pydantic import ValidationError as PydanticValidationError
from yaml import safe_load

from moma_management.domain.dataset import Dataset
from moma_management.domain.exceptions import (
    ConflictError,
    ConversionError,
    NotFoundError,
    ValidationError,
)
from moma_management.domain.filters import DatasetFilter, DatasetProperty
from moma_management.domain.mapping_engine import croissant_to_pgjson
from moma_management.domain.validation.schema_error import SchemaError
from moma_management.repository.dataset.dataset_repository import DatasetRepository
from moma_management.repository.dataset_relationship.dataset_relationship_repository import (
    DatasetRelationshipRepository,
)

logger = logging.getLogger(__name__)


class DatasetService:

    _repo: DatasetRepository
    _mapping_file: Path

    def __init__(
        self,
        repo: DatasetRepository,
        mapping_file: Path,
        relationship_repo: DatasetRelationshipRepository,
    ):
        self._repo = repo
        assert mapping_file.exists(
        ), f"Mapping file not found at {mapping_file}"
        self._mapping_file = mapping_file
        self._relationship_repo = relationship_repo

    async def create(self, candidate: Dataset) -> Dataset:
        """
        Create a new dataset from a validated Dataset object.
        """
        await self._repo.create(candidate)
        return candidate

    def convert(self, candidate: Dict[str, Any]) -> Dataset:
        """
        Convert a Croissant-format JSON body to PG-JSON according to the MoMa graph schema.
        Does not persist the result to Neo4j.

        Raises:
            ConversionError: if the Croissant profile cannot be mapped to PG-JSON.
            ValidationError: if the resulting PG-JSON does not conform to the MoMa schema.
        """
        try:
            mapping = safe_load(self._mapping_file.open("r"))
            dataset = croissant_to_pgjson(candidate, mapping)
        except Exception as e:
            # The raw exception text stays in the logs: error bodies leave the platform.
            logger.exception("Croissant conversion failed")
            raise ConversionError(
                "The Croissant profile could not be converted.") from e

        return self._parse(dataset)

    def _parse(self, pg_json: Dict[str, Any]) -> Dataset:
        """Parse and validate a raw PG-JSON dict into a :class:`Dataset`.

        Used internally by :meth:`convert` and :meth:`ingest`.

        Raises:
            ValidationError: if *pg_json* does not conform to the MoMa Dataset schema.
        """
        try:
            return Dataset.model_validate(pg_json)
        except PydanticValidationError as e:
            raise ValidationError(
                f"PG-JSON failed schema validation: {e}") from e

    def validate(self, candidate: dict) -> list[SchemaError]:
        """Validate a raw PG-JSON dict as a Dataset.

        Returns a list of AJV-style :class:`SchemaError` objects (empty when
        the candidate is valid).
        """
        try:
            Dataset.model_validate(candidate)
            return []
        except PydanticValidationError as e:
            return [
                SchemaError(
                    keyword=err["type"],
                    instancePath="/" + "/".join(str(x)
                                                for x in (err.get("loc") or [])),
                    schemaPath="#",
                    params={},
                    message=err["msg"],
                )
                for err in e.errors()
            ]

    async def ingest(self, candidate: Dict[str, Any]) -> Dataset:
        """
        Ingest a dataset profile into the MoMa repository.
        Accepts a Croissant-format JSON body, converts it to PG-JSON according to
        the MoMa graph schema, and persists the result to Neo4j.

        Raises:
            ConversionError: if the Croissant profile cannot be converted.
            ValidationError: if the converted PG-JSON fails schema validation.
        """
        dataset = self.convert(candidate)
        await self._repo.create(dataset)
        return dataset

    async def get(self, dataset_id: str) -> Dataset:
        """
        Retrieve the full dataset subgraph (nodes + edges) by dataset ID.

        Raises:
            NotFoundError: if no dataset with *dataset_id* exists.
        """
        result = await self._repo.get(dataset_id)
        if result is None:
            raise NotFoundError(f"Dataset '{dataset_id}' not found.")
        return result

    async def list(self, filters: DatasetFilter) -> List[Dataset]:
        """
        List datasets with optional filtering, sorting, and pagination criteria.
        """
        return await self._repo.list(filters)

    async def dataset_ids_of(self, node_ids: List[str]) -> List[str]:
        """Ids of the stored datasets that are, or contain, any of *node_ids*."""
        ids: List[str] = []
        page_size = 100  # the largest page the filter allows
        page = 1
        while True:
            result = await self._repo.list(DatasetFilter(
                nodeIds=node_ids, properties=[DatasetProperty.ID],
                page=page, pageSize=page_size))
            ids += [str(n.id) for d in result.get("datasets", [])
                    for n in d.nodes if "sc:Dataset" in n.labels]
            if page * page_size >= result.get("total", 0):
                return ids
            page += 1

    async def delete(self, id: str) -> int:
        """
        Delete a dataset and its connected subgraph by dataset ID.

        Any DatasetRelationship targeting this dataset is deleted first
        (relationships are weak references — see DatasetRelationshipService).

        Raises:
            NotFoundError: if no dataset with *id* exists.
            ConflictError: if at least one AnalyticalPattern references this dataset.
        """
        if await self._repo.has_referencing_aps(id):
            raise ConflictError(
                f"Dataset '{id}' cannot be deleted: it is referenced by at "
                f"least one AnalyticalPattern."
            )
        await self._relationship_repo.delete_referencing(id)
        rows = await self._repo.delete(id)
        if rows == 0:
            raise NotFoundError(f"Dataset '{id}' not found.")
        return rows
