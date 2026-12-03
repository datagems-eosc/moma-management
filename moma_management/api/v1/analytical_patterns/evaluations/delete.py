from typing import Never

from fastapi import Depends

from moma_management.di import get_ap_service, get_node_service
from moma_management.domain.exceptions import NotFoundError
from moma_management.middlewares.auth import IdType, require_permission
from moma_management.services.analytical_pattern import AnalyticalPatternService
from moma_management.services.authorization import DatasetRole
from moma_management.services.node import NodeService


async def delete_evaluation(
    id: str,
    evaluation_id: str,
    ap_svc: AnalyticalPatternService = Depends(get_ap_service),
    node_svc: NodeService = Depends(get_node_service),
    _auth: Never = Depends(require_permission(
        DatasetRole.BROWSE, id_type=IdType.AP, param_name="id",
        admin_only_if_no_inputs=True)),
) -> None:
    """Delete an Evaluation of an AnalyticalPattern.

    Returns 404 when the Evaluation does not exist or belongs to another AP.

    **Required permission:** ``dg_ds-browse`` on an input dataset of the AP,
    or realm role ``dg_admin`` / ``dg_dataset-curator`` / ``dg_system``
    (realm role only when the AP has no ``input`` edges).
    """
    ap = await ap_svc.get(id, include_evaluations=True)
    if not any(str(n.id) == evaluation_id and "Evaluation" in n.labels for n in ap.nodes):
        raise NotFoundError(
            f"Evaluation '{evaluation_id}' not found on AnalyticalPattern '{id}'.")
    await node_svc.delete(evaluation_id)
