from typing import Never

from fastapi import Depends

from moma_management.di import get_dataset_service
from moma_management.domain.dataset import Dataset
from moma_management.middlewares.auth import require_dataset_write
from moma_management.services.dataset import DatasetService


def _body(candidate: Dataset) -> Dataset:
    return candidate


async def create_dataset(
    _auth: Never = Depends(require_dataset_write(_body)),
    candidate: Dataset = Depends(_body),
    svc: DatasetService = Depends(get_dataset_service),
) -> None:
    """
    Create a new dataset in the MoMa graph repository.

    **Required permission:** realm role `dg_admin`, `dg_dataset-uploader` or
    `dg_system`. If the payload reuses node ids of existing datasets (which
    updates them), `dg_ds-edit` on each of those datasets, or realm role
    `dg_admin`, `dg_dataset-curator` or `dg_system`.
    """
    return await svc.create(candidate)
