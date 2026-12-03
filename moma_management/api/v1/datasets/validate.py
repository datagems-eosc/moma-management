from typing import Any, Dict, List, Never

from fastapi import Depends
from pydantic import BaseModel

from moma_management.di import get_dataset_service
from moma_management.domain.validation.schema_error import SchemaError
from moma_management.errors import invalid_graph_response
from moma_management.middlewares.auth import require_authentication
from moma_management.services.dataset import DatasetService


class ValidationPayload(BaseModel):
    valid: bool
    errors: List[SchemaError]


async def validate_dataset(
    input_data: Dict[str, Any],
    svc: DatasetService = Depends(get_dataset_service),
    _auth: Never = Depends(require_authentication()),
) -> ValidationPayload:
    """
    Validate a PG-JSON dataset against the MoMa graph schema without persisting it.

    Returns a ``ValidationPayload`` with ``valid=true`` and an empty ``errors``
    list when the payload conforms to the MoMa Dataset schema, or ``valid=false``
    with AJV-style errors otherwise.

    Requires authentication only (nothing is stored).
    """
    errors = svc.validate(input_data)
    if errors:
        return invalid_graph_response(errors)
    return ValidationPayload(valid=True, errors=[])
