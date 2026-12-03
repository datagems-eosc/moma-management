from typing import Any, Dict, Never

from fastapi import Depends

from moma_management.di import get_dataset_service
from moma_management.domain.dataset import Dataset
from moma_management.middlewares.auth import require_dataset_write
from moma_management.services.dataset import DatasetService


def _converted(
    input_data: Dict[str, Any],
    svc: DatasetService = Depends(get_dataset_service),
) -> Dataset:
    return svc.convert(input_data)


async def ingest_profile(
    # Auth first: FastAPI resolves dependencies in order, and conversion is costly.
    _auth: Never = Depends(require_dataset_write(_converted)),
    dataset: Dataset = Depends(_converted),
    svc: DatasetService = Depends(get_dataset_service),
) -> Dataset:
    """
    Ingest entire profiling (basic, light, heavy) or only the basic part into the MoMa repository.
    Accepts a Croissant-format JSON body, converts it to PG-JSON according to
    the MoMa graph schema, and persists the result to Neo4j.

    **Required permission:** for a new dataset, realm role `dg_admin`,
    `dg_dataset-uploader` or `dg_system`. For an existing dataset (e.g. adding
    a light or heavy profile), `dg_ds-edit` on it, or realm role `dg_admin`,
    `dg_dataset-curator` or `dg_system`.
    """
    return await svc.create(dataset)
