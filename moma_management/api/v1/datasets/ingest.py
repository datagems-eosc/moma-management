from typing import Any, Dict

from fastapi import Depends

from moma_management.di import get_authorization_service, get_dataset_service
from moma_management.domain.dataset import Dataset
from moma_management.middlewares.auth import Caller, get_caller, require_dataset_write
from moma_management.services.authorization import DatagemsAuthorizationService
from moma_management.services.dataset import DatasetService


async def ingest_profile(
    input_data: Dict[str, Any],
    # get_caller runs before the body: no conversion for an unauthenticated caller.
    caller: Caller = Depends(get_caller),
    authz: DatagemsAuthorizationService | None = Depends(get_authorization_service),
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
    dataset = svc.convert(input_data)
    await require_dataset_write(caller, authz, svc, dataset)
    return await svc.create(dataset)
