import logging
from contextlib import contextmanager
from enum import Enum
from typing import AsyncGenerator, List, Optional

import requests
import structlog
from fastapi import Depends, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from jose import JWTError

from moma_management.domain.analytical_pattern import AnalyticalPattern
from moma_management.domain.dataset import Dataset
from moma_management.domain.filters import DatasetFilter, DatasetProperty
from moma_management.domain.generated.edges.edge_schema import EdgeLabel
from moma_management.errors import ApiError, upstream_causes
from moma_management.services.analytical_pattern import AnalyticalPatternService
from moma_management.services.authentication import Authentication
from moma_management.services.authorization import (
    DatagemsAuthorizationService,
    DatasetRole,
    GatewayError,
    RealmRole,
    UserError,
)
from moma_management.services.dataset import DatasetService
from moma_management.services.dataset_relationship import DatasetRelationshipService

logger = logging.getLogger(__name__)

bearer_scheme = HTTPBearer(auto_error=False)

# Keycloak realm roles (token claim ``realm_access.roles``) that let a caller
# use the platform at all. The gateway exposes the same roles with a GLOBAL_ prefix.
PLATFORM_ROLES = {r.value.removeprefix("GLOBAL_") for r in RealmRole}


def _authenticate(
    credentials: HTTPAuthorizationCredentials | None,
    authentication: Authentication,
) -> tuple[str, dict]:
    """Validate bearer credentials and return (raw_token, JWT claims).

    Raises 401 on an invalid token, 403 when the token carries no DataGEMS realm role.
    """
    if credentials is None:
        raise ApiError(401, "UNAUTHENTICATED", "Not authenticated")
    token = credentials.credentials
    try:
        claims = authentication.validate(token)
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
        UserId=claims.get("sub", ""),
        ClientId=claims.get("azp", ""),
    )
    if not PLATFORM_ROLES.intersection(claims.get("realm_access", {}).get("roles", [])):
        raise ApiError(403, "NO_PLATFORM_ROLE", "Forbidden: no DataGEMS role")
    return token, claims


def _exchange(authentication: Authentication, token: str) -> str:
    """Exchange *token* for a dg-app-api scoped token. Raises 502 on failure."""
    try:
        return authentication.exchange_token(token)
    except Exception:
        logger.exception("Token exchange failed")
        raise ApiError(502, "TOKEN_EXCHANGE_FAILED", "Token exchange failed", "system")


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


def require_authentication():
    """Validate the caller's bearer token without enforcing any RBAC role.

    Returns the JWT claims dict when authentication is enabled, ``None`` when
    it is disabled (``OIDC_ISSUER`` not set).
    """
    from moma_management.di import get_authentication_service

    async def _check(
        credentials: HTTPAuthorizationCredentials | None = Depends(
            bearer_scheme),
        authentication: Optional[Authentication] = Depends(
            get_authentication_service),
    ) -> dict | None:
        if authentication is None:
            return None
        _, user = _authenticate(credentials, authentication)
        return user

    return _check


class IdType(str, Enum):
    """Describes what kind of resource the ``id`` path parameter refers to."""
    Dataset = "Dataset"
    Node = "Node"
    AP = "AP"
    Relationship = "Relationship"


def require_permission(
    action: DatasetRole,
    *,
    id_type: IdType = IdType.Dataset,
    require_all: bool = False,
    param_name: str = "id",
    admin_only_if_no_inputs: bool = False,
):
    """Validate the caller's token and enforce *action*.

    ``id_type=IdType.Dataset`` (default): the ``id`` path parameter is a
    dataset ID and is passed directly to the permissions gateway.  A missing ID
    is only acceptable for ``DatasetRole.CREATE``.

    ``id_type=IdType.Node``: the ``id`` path parameter is a node ID.  The
    parent dataset(s) are resolved first via a subgraph lookup, and the caller
    must hold *action* on at least one of them.  404 (rather than 403) is
    returned on denial to avoid leaking whether the node lives in an
    inaccessible dataset.

    ``id_type=IdType.AP``: the ``id`` path parameter is an AnalyticalPattern
    root node ID.  The parent dataset(s) are resolved via the AP's ``input``
    edges, and the caller must hold *action* on at least one of them.

    ``id_type=IdType.Relationship``: the ``id`` path parameter is a
    DatasetRelationship root node ID.  The two datasets it links are
    resolved via its ``HAS_TARGET`` edges.

    ``require_all``: when ``True``, the caller must hold *action* on **all**
    resolved datasets, not just one.

    ``admin_only_if_no_inputs``: an AP without ``input`` edges has no dataset
    to check, so anyone may access it by default. When ``True`` (for writes),
    only admin/curator/system may.
    """
    from moma_management.di import (
        get_ap_service,
        get_authorization_service,
        get_dataset_relationship_service,
        get_dataset_service,
    )

    async def _check(
        request: Request,
        credentials: HTTPAuthorizationCredentials | None = Depends(
            bearer_scheme),
        user: dict | None = Depends(require_authentication()),
        authorization: Optional[DatagemsAuthorizationService] = Depends(
            get_authorization_service
        ),
        dataset_svc: DatasetService = Depends(get_dataset_service),
        ap_svc: AnalyticalPatternService = Depends(get_ap_service),
        relationship_svc: DatasetRelationshipService = Depends(
            get_dataset_relationship_service),
    ) -> dict | None:

        # Auth disabled -> Skip
        if user is None:
            return None

        # Safe: require_authentication() already validated credentials, so
        # credentials is non-None here.
        token = credentials.credentials

        # Authorization disabled -> Skip grants
        if authorization is None:
            return user

        # Now, we have to know if the user can perform the requested action.
        # A permission can be either asked for datasets or nodes within datasets
        path_id = request.path_params.get(param_name)
        dataset_ids = []
        match id_type:
            # For nodes, we needs to check the dataset they belongs to
            case IdType.Node:
                result = await dataset_svc.list(DatasetFilter(
                    nodeIds=[path_id], properties=[DatasetProperty.ID]))
                dataset_ids = [
                    n.id
                    for d in result.get("datasets", [])
                    for n in d.nodes
                    if "sc:Dataset" in n.labels
                ]
                if not dataset_ids:
                    raise ApiError(404, "NOT_FOUND", f"Node '{path_id}' not found.")

            # For dataset, we can retrieve the ID from the request path.
            # The only exception is for dataset creation
            case IdType.Dataset:
                if not path_id and action != DatasetRole.CREATE:
                    raise ValueError("Dataset ID not found in path parameters")
                dataset_ids = [path_id] if path_id else []

            # For APs, resolve parent datasets via the AP's input edges.
            # Returns 404 to prevent enumeration of inaccessible APs.
            case IdType.AP:
                # NotFoundError -> 404 via app handler
                ap_result = await ap_svc.get(path_id)
                input_node_ids = [
                    str(e.to)
                    for e in (ap_result.edges or [])
                    if EdgeLabel.input in e.labels
                ]
                if not input_node_ids:
                    # No dataset to check. Reads are open; for writes,
                    # dataset_ids stays empty so only the realm roles below pass.
                    if not admin_only_if_no_inputs:
                        return user
                else:
                    result = await dataset_svc.list(DatasetFilter(
                        nodeIds=input_node_ids, properties=[DatasetProperty.ID]))
                    dataset_ids = [
                        str(n.id)
                        for d in result.get("datasets", [])
                        for n in d.nodes
                        if "sc:Dataset" in n.labels
                    ]
                    if not dataset_ids:
                        raise ApiError(404, "NOT_FOUND", f"AnalyticalPattern '{path_id}' not found.")

            # For Relationships, resolve the two linked datasets via the
            # relationship's HAS_TARGET edges. NotFoundError -> 404 via app handler.
            case IdType.Relationship:
                relationship_result = await relationship_svc.get(path_id)
                dataset_ids = list(relationship_result.target_dataset_ids)

            case _:
                raise ValueError("Wrong auth type")

        # Now, we query the authorization gateway to make sure the user has the correct permission
        # on the requested datasets

        # NOTE: This is kept but commented out in case we have to do the token exchange again
        # gw_token = _exchange(authentication, token)
        with _gateway_errors():
            # Short-circuit: if user holds admin/curator/system realm role,
            # they have permission on all datasets — skip per-dataset checks.
            if await authorization.has_realm_roles(
                token, [RealmRole.ADMIN, RealmRole.CURATOR, RealmRole.SYSTEM]
            ):
                return user

            # NOTE: This consider that having acess to ONE dataset is enough to access the node, even if it belongs to other datasets.
            # For now I don't know if it's possible to have a node belonging to multiple datasets, but if it is the case,
            # we might want to enforce permissions on ALL parent datasets instead of just one, at least for non-idempotent actions
            #
            # Realm roles were already checked above, so call has_dataset_grant
            # directly to avoid a redundant HTTP round-trip.

            # No dataset resolved => nothing to grant on. Guard explicitly:
            # all([]) is True, which would otherwise grant access.
            if not dataset_ids:
                raise ApiError(403, "FORBIDDEN", "Forbidden: insufficient permissions or not a dataset id")

            check = all if require_all else any
            results = [await authorization.has_dataset_grant(token, action, ds_id)
                       for ds_id in dataset_ids]
            allowed = check(results)

        if not allowed:
            raise ApiError(403, "FORBIDDEN", "Forbidden: insufficient permissions or not a dataset id")

        return user

    return _check


def require_browse_for_ap_creation():
    """Check that the caller can BROWSE each dataset referenced by the new AP's input edges.

    This differs from ``require_permission`` in that the dataset IDs are
    derived from the request *body* (the AP's ``input`` edges) rather than
    a path parameter.
    """
    from moma_management.di import (
        get_authentication_service,
        get_authorization_service,
        get_dataset_service,
    )

    async def _check(
        candidate: AnalyticalPattern,
        credentials: HTTPAuthorizationCredentials | None = Depends(
            bearer_scheme),
        authentication: Optional[Authentication] = Depends(
            get_authentication_service),
        authorization: Optional[DatagemsAuthorizationService] = Depends(
            get_authorization_service
        ),
        dataset_svc: DatasetService = Depends(get_dataset_service),
    ) -> dict | None:
        if authentication is None:
            return None

        token, user = _authenticate(credentials, authentication)

        if authorization is None:
            return user

        input_node_ids = [
            str(e.to)
            for e in (candidate.edges or [])
            if EdgeLabel.input in e.labels
        ]
        if not input_node_ids:
            # No input references → no dataset constraint, grant access
            return user

        result = await dataset_svc.list(DatasetFilter(
            nodeIds=input_node_ids, properties=[DatasetProperty.ID]))
        dataset_ids = [
            str(n.id)
            for d in result.get("datasets", [])
            for n in d.nodes
            if "sc:Dataset" in n.labels
        ]
        if not dataset_ids:
            raise ApiError(404, "NOT_FOUND", "Referenced input dataset(s) not found.")

        with _gateway_errors():
            if await authorization.has_realm_roles(
                token, [RealmRole.ADMIN, RealmRole.CURATOR, RealmRole.SYSTEM]
            ):
                return user

            # Realm roles already checked above — use has_dataset_grant
            # directly to avoid a redundant HTTP round-trip.
            results = [await authorization.has_dataset_grant(
                token, DatasetRole.BROWSE, ds_id)
                for ds_id in dataset_ids]
            allowed = all(results)

        if not allowed:
            raise ApiError(403, "FORBIDDEN", "Forbidden: cannot browse referenced dataset.")
        return user

    return _check


def require_dataset_write(get_dataset):
    """Check the caller may store the dataset returned by the *get_dataset* dependency.

    Storing upserts nodes by id, so a payload can overwrite existing datasets.
    A payload touching no existing dataset needs ``CREATE`` (admin, uploader or
    system). Otherwise the caller needs ``dg_ds-edit`` on every dataset it
    touches, or the admin, curator or system role.
    """
    from moma_management.di import get_authorization_service, get_dataset_service

    async def _check(
        # Authenticate before resolving (e.g. converting) the payload.
        user: dict | None = Depends(require_authentication()),
        dataset: Dataset = Depends(get_dataset),
        credentials: HTTPAuthorizationCredentials | None = Depends(
            bearer_scheme),
        authorization: Optional[DatagemsAuthorizationService] = Depends(
            get_authorization_service
        ),
        dataset_svc: DatasetService = Depends(get_dataset_service),
    ) -> dict | None:
        if user is None or authorization is None:
            return user
        token = credentials.credentials

        result = await dataset_svc.list(DatasetFilter(
            nodeIds=[str(n.id) for n in dataset.nodes],
            properties=[DatasetProperty.ID], pageSize=100))
        existing = [
            str(n.id)
            for d in result.get("datasets", [])
            for n in d.nodes
            if "sc:Dataset" in n.labels
        ]
        with _gateway_errors():
            if not existing:
                allowed = await authorization.has_dataset_permission(
                    token, DatasetRole.CREATE, dataset.root_id)
            elif await authorization.has_realm_roles(
                token, [RealmRole.ADMIN, RealmRole.CURATOR, RealmRole.SYSTEM]
            ):
                allowed = True
            else:
                # Past one page we cannot check every dataset: refuse.
                allowed = result.get("total", 0) <= len(existing) and all([
                    await authorization.has_dataset_grant(token, DatasetRole.EDIT, ds_id)
                    for ds_id in existing])

        if not allowed:
            raise ApiError(403, "FORBIDDEN", "Forbidden: cannot create or edit this dataset.")
        return user

    return _check


def require_admin():
    """Validate the caller's token and enforce admin-level realm roles.

    Grants access to users with ``ADMIN``, ``CURATOR``, or ``SYSTEM``
    realm roles.  Returns the JWT claims dict when authorised, ``None``
    when authentication is disabled.

    Raises:
        HTTPException 401: missing or invalid token.
        HTTPException 403: authenticated but lacks admin realm role.
    """
    from moma_management.di import get_authentication_service, get_authorization_service

    async def _check(
        credentials: HTTPAuthorizationCredentials | None = Depends(
            bearer_scheme),
        authentication: Optional[Authentication] = Depends(
            get_authentication_service),
        authorization: Optional[DatagemsAuthorizationService] = Depends(
            get_authorization_service
        ),
    ) -> dict | None:
        if authentication is None:
            return None

        token, user = _authenticate(credentials, authentication)

        if authorization is None:
            return user

        with _gateway_errors():
            if not await authorization.has_realm_roles(
                token, [RealmRole.ADMIN, RealmRole.CURATOR, RealmRole.SYSTEM]
            ):
                raise ApiError(403, "FORBIDDEN", "Forbidden: admin role required.")

        return user

    return _check


def get_allowed_datasets_ids() -> AsyncGenerator[List[str]]:
    """Authenticate the caller and return the dataset IDs they are allowed to browse.

    Returns ``None`` when authentication is disabled (no filtering applied).
    Returns an empty list when authentication is enabled but the gateway reports
    no accessible datasets, effectively returning an empty listing.
    """
    from moma_management.di import get_authentication_service, get_authorization_service

    async def _check(
        credentials: HTTPAuthorizationCredentials = Depends(bearer_scheme),
        authentication: Optional[Authentication] = Depends(
            get_authentication_service),
        authorization: Optional[DatagemsAuthorizationService] = Depends(
            get_authorization_service
        ),
    ) -> list[str] | None:

        if authentication is None:
            return None  # Auth disabled – return everything
        token, _ = _authenticate(credentials, authentication)

        # gateway_token = _exchange(authentication, token)
        if authorization is None:
            return None  # Authz disabled – RBAC disabled

        with _gateway_errors():
            return await authorization.get_browseable_dataset_ids(token)

    return _check
