from typing import Any, Dict, List, Never

from fastapi import Depends
from pydantic import BaseModel

from moma_management.di import get_ap_service
from moma_management.domain.validation.schema_error import SchemaError
from moma_management.errors import invalid_graph_response
from moma_management.middlewares.auth import require_authentication
from moma_management.services.analytical_pattern import AnalyticalPatternService


class ValidationPayload(BaseModel):
    valid: bool
    errors: List[SchemaError]


async def validate_ap(
    candidate: Dict[str, Any],
    svc: AnalyticalPatternService = Depends(get_ap_service),
    _auth: Never = Depends(require_authentication()),
) -> ValidationPayload:
    """
    Validate a raw PG-JSON payload as an AnalyticalPattern without persisting it.

    Returns a ``ValidationPayload`` with ``valid=true`` and an empty ``errors``
    list when the payload conforms to the MoMa AP schema, or ``valid=false``
    with AJV-style errors otherwise.

    Requires authentication only (nothing is stored).
    """
    errors = svc.validate(candidate)
    if errors:
        return invalid_graph_response(errors)
    return ValidationPayload(valid=True, errors=[])
