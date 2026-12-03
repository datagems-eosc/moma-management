from fastapi import Depends

from moma_management.di import get_authorization_service, get_dataset_service
from moma_management.domain.dataset import Dataset
from moma_management.middlewares.auth import Caller, get_caller, require_dataset_write
from moma_management.services.authorization import DatagemsAuthorizationService
from moma_management.services.dataset import DatasetService


async def create_dataset(
    candidate: Dataset,
    caller: Caller = Depends(get_caller),
    authz: DatagemsAuthorizationService | None = Depends(get_authorization_service),
    svc: DatasetService = Depends(get_dataset_service),
) -> None:
    """
    Create a new dataset in the MoMa graph repository.

    **Required permission:** realm role `dg_admin`, `dg_dataset-uploader` or
    `dg_system`. If the payload reuses node ids of existing datasets (which
    updates them), `dg_ds-edit` on each of those datasets, or realm role
    `dg_admin`, `dg_dataset-curator` or `dg_system`.
    """
    await require_dataset_write(caller, authz, svc, candidate)
    return await svc.create(candidate)
