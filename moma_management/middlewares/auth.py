"""Authentication and authorization, as FastAPI dependencies.

Three steps, each written once:

1. ``get_caller``: who is calling. Checks the bearer token and reads the
   caller's realm roles from it (``realm_access.roles``; the gateway's
   ``GLOBAL_*`` roles are the same list).
2. ``DatasetService.dataset_ids_of``: which stored datasets a resource touches.
3. ``require_grant``: may the caller act on those datasets. Admin, curator
   and system pass; anyone else needs the ``dg_ds-*`` grant from the gateway.

The ``*_access`` dependencies below only wire these steps to a kind of
resource. Leaving ``OIDC_ISSUER`` unset turns all checks off; leaving
``PERMISSIONS_GATEWAY_URL`` unset turns off everything but the token check.
"""
import logging
from contextlib import contextmanager
from dataclasses import dataclass

import requests
import structlog
from fastapi import Depends
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from jose import JWTError

from moma_management.di import (
    get_ap_service,
    get_authentication_service,
    get_authorization_service,
    get_dataset_relationship_service,
    get_dataset_service,
)
from moma_management.domain.analytical_pattern import AnalyticalPattern
from moma_management.domain.dataset import Dataset
from moma_management.domain.exceptions import NotFoundError
from moma_management.domain.generated.edges.edge_schema import EdgeLabel
from moma_management.errors import ApiError, upstream_causes
from moma_management.services.analytical_pattern import AnalyticalPatternService
from moma_management.services.authentication import Authentication
from moma_management.services.authorization import (
    DatagemsAuthorizationService,
    DatasetRole,
    GatewayError,
    UserError,
)
from moma_management.services.dataset import DatasetService
from moma_management.services.dataset_relationship import DatasetRelationshipService

logger = logging.getLogger(__name__)

bearer_scheme = HTTPBearer(auto_error=False)

# Realm roles. Privileged callers pass every dataset check.
PRIVILEGED = frozenset({"dg_admin", "dg_dataset-curator", "dg_system"})
CREATORS = frozenset({"dg_admin", "dg_dataset-uploader", "dg_system"})
PLATFORM_ROLES = PRIVILEGED | CREATORS | {"dg_user"}


@dataclass(frozen=True)
class Caller:
    """The authenticated caller. ``token`` is None when authentication is off."""
    token: str | None
    roles: frozenset[str]

    @property
    def privileged(self) -> bool:
        return bool(self.roles & PRIVILEGED)


# async: a plain def runs in a worker thread, and the log context it binds
# (UserId, ClientId) would not reach the rest of the request.
async def get_caller(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
    authentication: Authentication | None = Depends(get_authentication_service),
) -> Caller:
    """Check the bearer token: 401 if missing or invalid, 403 without a DataGEMS role."""
    if authentication is None:
        return Caller(token=None, roles=PLATFORM_ROLES)
    if credentials is None:
        raise ApiError(401, "UNAUTHENTICATED", "Not authenticated")
    try:
        claims = authentication.validate(credentials.credentials)
    except JWTError as exc:
        logger.warning("JWT validation failed: %s", exc)
        raise ApiError(401, "INVALID_TOKEN", "Invalid or expired token")
    except requests.RequestException:
        # The signing keys could not be fetched: not the caller's fault.
        logger.exception("Identity provider unreachable")
        raise ApiError(502, "IDENTITY_PROVIDER_UNAVAILABLE",
                       "The token could not be checked: the identity provider is unreachable.",
                       "system")
    except Exception:
        logger.exception("Unexpected error during token validation")
        raise ApiError(401, "INVALID_TOKEN", "Token validation failed")

    structlog.contextvars.bind_contextvars(
        UserId=claims.get("sub", ""), ClientId=claims.get("azp", ""))
    roles = frozenset((claims.get("realm_access") or {}).get("roles") or [])
    if not roles & PLATFORM_ROLES:
        raise ApiError(403, "NO_PLATFORM_ROLE", "Forbidden: no DataGEMS role")
    return Caller(token=credentials.credentials, roles=roles)


@contextmanager
def _gateway_errors():
    """Turn permissions-gateway failures into HTTP errors."""
    try:
        yield
    except UserError as exc:
        logger.warning("Authorization failed: %s %s", exc.status_code, exc.text)
        raise ApiError(
            424, "PERMISSION_GATEWAY_FAILED",
            "The permission check failed: the platform gateway returned an error.",
            "system", causes=upstream_causes(exc.status_code, exc.text, "dg-app-api"))
    except GatewayError:
        raise ApiError(
            502, "PERMISSION_GATEWAY_UNAVAILABLE",
            "The permission check failed: the platform gateway is unreachable.", "system")


def _checks_off(caller: Caller, authz: DatagemsAuthorizationService | None) -> bool:
    return caller.token is None or authz is None


_FORBIDDEN = "Forbidden: insufficient permissions on the dataset(s) involved."


async def require_grant(
    caller: Caller,
    authz: DatagemsAuthorizationService,
    level: DatasetRole,
    dataset_ids: list[str],
    *,
    every: bool = True,
) -> None:
    """403 unless the caller is privileged or holds *level* on every (or, with
    ``every=False``, any) dataset. No dataset means only privileged callers pass."""
    if caller.privileged:
        return
    if not dataset_ids:
        raise ApiError(403, "FORBIDDEN", _FORBIDDEN)
    with _gateway_errors():
        grants = [await authz.has_dataset_grant(caller.token, level, ds_id)
                  for ds_id in dataset_ids]
    if not (all if every else any)(grants):
        raise ApiError(403, "FORBIDDEN", _FORBIDDEN)


# ---------------------------------------------------------------------------
# Dependencies used by the endpoints
# ---------------------------------------------------------------------------

def require_privileged(
    caller: Caller = Depends(get_caller),
    authz: DatagemsAuthorizationService | None = Depends(get_authorization_service),
) -> None:
    """Only admin, curator and system."""
    if not _checks_off(caller, authz) and not caller.privileged:
        raise ApiError(403, "FORBIDDEN", "Forbidden: admin role required.")


async def browseable_dataset_ids(
    caller: Caller = Depends(get_caller),
    authz: DatagemsAuthorizationService | None = Depends(get_authorization_service),
) -> list[str] | None:
    """Datasets the caller may browse, for filtering lists. None means all of them."""
    if _checks_off(caller, authz) or caller.privileged:
        return None
    with _gateway_errors():
        return await authz.get_browseable_dataset_ids(caller.token)


def dataset_access(level: DatasetRole):
    """*level* on the dataset ``{id}``."""
    async def check(
        id: str,
        caller: Caller = Depends(get_caller),
        authz: DatagemsAuthorizationService | None = Depends(get_authorization_service),
    ) -> None:
        if not _checks_off(caller, authz):
            await require_grant(caller, authz, level, [id])
    return check


def node_access(level: DatasetRole):
    """*level* on a dataset holding the node ``{id}``; 404 if no dataset holds it."""
    async def check(
        id: str,
        caller: Caller = Depends(get_caller),
        authz: DatagemsAuthorizationService | None = Depends(get_authorization_service),
        datasets: DatasetService = Depends(get_dataset_service),
    ) -> None:
        if _checks_off(caller, authz):
            return
        dataset_ids = await datasets.dataset_ids_of([id])
        if not dataset_ids:
            raise NotFoundError(f"Node '{id}' not found.")
        await require_grant(caller, authz, level, dataset_ids, every=False)
    return check


def relationship_access(level: DatasetRole):
    """*level* on both datasets the relationship ``{id}`` links."""
    async def check(
        id: str,
        caller: Caller = Depends(get_caller),
        authz: DatagemsAuthorizationService | None = Depends(get_authorization_service),
        relationships: DatasetRelationshipService = Depends(get_dataset_relationship_service),
    ) -> None:
        if not _checks_off(caller, authz):
            relationship = await relationships.get(id)  # 404 if missing
            await require_grant(caller, authz, level, list(relationship.target_dataset_ids))
    return check


def _input_node_ids(ap: AnalyticalPattern) -> list[str]:
    return [str(e.to) for e in (ap.edges or []) if EdgeLabel.input in e.labels]


def ap_access(level: DatasetRole, *, every: bool = False, open_without_inputs: bool = True):
    """*level* on the datasets of the AP ``{id}``'s inputs.

    An AP without inputs has no dataset to check: it is open to every caller
    when *open_without_inputs*, otherwise only to privileged callers.
    """
    async def check(
        id: str,
        caller: Caller = Depends(get_caller),
        authz: DatagemsAuthorizationService | None = Depends(get_authorization_service),
        aps: AnalyticalPatternService = Depends(get_ap_service),
        datasets: DatasetService = Depends(get_dataset_service),
    ) -> None:
        if _checks_off(caller, authz):
            return
        inputs = _input_node_ids(await aps.get(id))  # 404 if missing
        if not inputs:
            if not open_without_inputs:
                await require_grant(caller, authz, level, [])
            return
        dataset_ids = await datasets.dataset_ids_of(inputs)
        if not dataset_ids:
            raise NotFoundError(f"AnalyticalPattern '{id}' not found.")
        await require_grant(caller, authz, level, dataset_ids, every=every)
    return check


async def ap_create_access(
    candidate: AnalyticalPattern,
    caller: Caller = Depends(get_caller),
    authz: DatagemsAuthorizationService | None = Depends(get_authorization_service),
    datasets: DatasetService = Depends(get_dataset_service),
) -> None:
    """Browse on every dataset the new AP's inputs come from."""
    inputs = _input_node_ids(candidate)
    if _checks_off(caller, authz) or not inputs:
        return
    dataset_ids = await datasets.dataset_ids_of(inputs)
    if not dataset_ids:
        raise NotFoundError("Referenced input dataset(s) not found.")
    await require_grant(caller, authz, DatasetRole.BROWSE, dataset_ids)


def dataset_write_access(get_dataset):
    """May the caller store the dataset given by the *get_dataset* dependency.

    Storing upserts nodes by id, so a payload can overwrite stored datasets:
    those need ``dg_ds-edit``. A payload touching no stored dataset is a new
    dataset: admin, uploader or system.
    """
    async def check(
        # Before get_dataset: authenticate before converting the payload.
        caller: Caller = Depends(get_caller),
        dataset: Dataset = Depends(get_dataset),
        authz: DatagemsAuthorizationService | None = Depends(get_authorization_service),
        datasets: DatasetService = Depends(get_dataset_service),
    ) -> None:
        if _checks_off(caller, authz):
            return
        stored = await datasets.dataset_ids_of([str(n.id) for n in dataset.nodes])
        if stored:
            await require_grant(caller, authz, DatasetRole.EDIT, stored)
        elif not caller.roles & CREATORS:
            raise ApiError(403, "FORBIDDEN", "Forbidden: uploader role required.")
    return check
