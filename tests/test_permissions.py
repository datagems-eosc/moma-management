"""
This are unit tests for the reqire_permission function that has many branches.
This assumes remote services are functional, so we mock them to test the logic of the permission check itself.
"""
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi import HTTPException
from fastapi.security import HTTPAuthorizationCredentials

from moma_management.domain.exceptions import NotFoundError
from moma_management.middlewares.auth import (
    IdType,
    require_admin,
    require_authentication,
    require_dataset_write,
    require_permission,
)
from moma_management.services.authorization import DatasetRole, GatewayError


def _make_request(path_id: str | None = "ds-123"):
    request = MagicMock()
    request.path_params = {"id": path_id} if path_id else {}
    return request


def _make_credentials(token: str = "tok"):
    return HTTPAuthorizationCredentials(scheme="Bearer", credentials=token)


_USER = {"sub": "user1", "realm_access": {"roles": ["dg_user"]}}


# ---------------------------------------------------------------------------
# require_authentication
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_require_authentication_disabled_returns_none():
    check = require_authentication()
    result = await check(
        credentials=_make_credentials(),
        authentication=None,
    )
    assert result is None


@pytest.mark.asyncio
async def test_require_authentication_valid_token_returns_user():
    auth_svc = MagicMock()
    auth_svc.validate.return_value = _USER

    check = require_authentication()
    result = await check(
        credentials=_make_credentials(),
        authentication=auth_svc,
    )
    assert result == _USER


@pytest.mark.asyncio
async def test_require_authentication_without_datagems_role_raises_403():
    auth_svc = MagicMock()
    auth_svc.validate.return_value = {
        "sub": "user1", "realm_access": {"roles": ["offline_access"]}}

    check = require_authentication()
    with pytest.raises(HTTPException) as exc_info:
        await check(credentials=_make_credentials(), authentication=auth_svc)
    assert exc_info.value.status_code == 403


@pytest.mark.asyncio
async def test_require_authentication_invalid_token_raises_401():
    from jose import JWTError
    auth_svc = MagicMock()
    auth_svc.validate.side_effect = JWTError("bad token")

    check = require_authentication()
    with pytest.raises(HTTPException) as exc_info:
        await check(
            credentials=_make_credentials(),
            authentication=auth_svc,
        )
    assert exc_info.value.status_code == 401


# ---------------------------------------------------------------------------
# require_permission
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_auth_disabled_returns_none():
    check = require_permission(DatasetRole.BROWSE)
    result = await check(
        request=_make_request(),
        credentials=_make_credentials(),
        user=None,            # auth disabled
        authorization=None,
        dataset_svc=MagicMock(),
    )
    assert result is None


@pytest.mark.asyncio
async def test_authz_disabled_returns_user():
    check = require_permission(DatasetRole.BROWSE)
    result = await check(
        request=_make_request(),
        credentials=_make_credentials(),
        user={"sub": "user1"},
        authorization=None,   # authz disabled
        dataset_svc=MagicMock(),
    )
    assert result == {"sub": "user1"}


@pytest.mark.asyncio
async def test_permission_granted():
    authz_svc = MagicMock()
    authz_svc.has_realm_roles = AsyncMock(return_value=False)
    authz_svc.has_dataset_grant = AsyncMock(return_value=True)

    check = require_permission(DatasetRole.BROWSE)
    result = await check(
        request=_make_request("ds-123"),
        credentials=_make_credentials(),
        user={"sub": "user1"},
        authorization=authz_svc,
        dataset_svc=MagicMock(),
    )
    assert result == {"sub": "user1"}
    authz_svc.has_dataset_grant.assert_called_once_with(
        "tok", DatasetRole.BROWSE, "ds-123")


@pytest.mark.asyncio
async def test_permission_denied_raises_403():
    authz_svc = MagicMock()
    authz_svc.has_realm_roles = AsyncMock(return_value=False)
    authz_svc.has_dataset_grant = AsyncMock(return_value=False)

    check = require_permission(DatasetRole.BROWSE)
    with pytest.raises(HTTPException) as exc_info:
        await check(
            request=_make_request("ds-123"),
            credentials=_make_credentials(),
            user={"sub": "user1"},
            authorization=authz_svc,
            dataset_svc=MagicMock(),
        )
    assert exc_info.value.status_code == 403


@pytest.mark.asyncio
async def test_gateway_error_raises_502():
    authz_svc = MagicMock()
    authz_svc.has_realm_roles = AsyncMock(return_value=False)
    authz_svc.has_dataset_grant = AsyncMock(side_effect=GatewayError("down"))

    check = require_permission(DatasetRole.BROWSE)
    with pytest.raises(HTTPException) as exc_info:
        await check(
            request=_make_request("ds-123"),
            credentials=_make_credentials(),
            user={"sub": "user1"},
            authorization=authz_svc,
            dataset_svc=MagicMock(),
        )
    assert exc_info.value.status_code == 502


@pytest.mark.asyncio
async def test_node_not_found_raises_404():
    authz_svc = MagicMock()
    dataset_svc = AsyncMock()
    dataset_svc.list.return_value = {
        "datasets": []}  # node has no parent datasets

    check = require_permission(DatasetRole.BROWSE, id_type=IdType.Node)
    with pytest.raises(HTTPException) as exc_info:
        await check(
            request=_make_request("node-xyz"),
            credentials=_make_credentials(),
            user={"sub": "user1"},
            authorization=authz_svc,
            dataset_svc=dataset_svc,
        )
    assert exc_info.value.status_code == 404


# ---------------------------------------------------------------------------
# require_permission — IdType.Relationship
# ---------------------------------------------------------------------------

def _make_relationship_result(*ds_ids: str):
    result = MagicMock()
    result.target_dataset_ids = ds_ids
    return result


@pytest.mark.asyncio
async def test_relationship_not_found_raises_404():
    """A missing relationship (NotFoundError from the service) must surface as 404."""
    authz_svc = MagicMock()
    relationship_svc = AsyncMock()
    relationship_svc.get.side_effect = NotFoundError("not found")

    check = require_permission(
        DatasetRole.BROWSE, id_type=IdType.Relationship, require_all=True)
    with pytest.raises(NotFoundError):
        await check(
            request=_make_request("rel-xyz"),
            credentials=_make_credentials(),
            user={"sub": "user1"},
            authorization=authz_svc,
            dataset_svc=MagicMock(),
            relationship_svc=relationship_svc,
        )


@pytest.mark.asyncio
async def test_relationship_permission_granted_when_all_datasets_allowed():
    """require_all=True must grant access when the caller can BROWSE both linked datasets."""
    authz_svc = MagicMock()
    authz_svc.has_realm_roles = AsyncMock(return_value=False)
    authz_svc.has_dataset_grant = AsyncMock(return_value=True)

    relationship_svc = AsyncMock()
    relationship_svc.get.return_value = _make_relationship_result("ds-a", "ds-b")

    check = require_permission(
        DatasetRole.BROWSE, id_type=IdType.Relationship, require_all=True)
    result = await check(
        request=_make_request("rel-xyz"),
        credentials=_make_credentials(),
        user={"sub": "user1"},
        authorization=authz_svc,
        dataset_svc=MagicMock(),
        relationship_svc=relationship_svc,
    )
    assert result == {"sub": "user1"}
    assert authz_svc.has_dataset_grant.await_count == 2


@pytest.mark.asyncio
async def test_relationship_permission_denied_when_one_dataset_lacks_grant():
    """require_all=True must deny access when the caller lacks BROWSE on either dataset."""
    authz_svc = MagicMock()
    authz_svc.has_realm_roles = AsyncMock(return_value=False)
    # Grant on the first dataset only
    authz_svc.has_dataset_grant = AsyncMock(side_effect=[True, False])

    relationship_svc = AsyncMock()
    relationship_svc.get.return_value = _make_relationship_result("ds-a", "ds-b")

    check = require_permission(
        DatasetRole.BROWSE, id_type=IdType.Relationship, require_all=True)
    with pytest.raises(HTTPException) as exc_info:
        await check(
            request=_make_request("rel-xyz"),
            credentials=_make_credentials(),
            user={"sub": "user1"},
            authorization=authz_svc,
            dataset_svc=MagicMock(),
            relationship_svc=relationship_svc,
        )
    assert exc_info.value.status_code == 403


@pytest.mark.asyncio
async def test_relationship_with_no_targets_is_denied():
    """A relationship resolving to zero datasets must deny, not grant.

    ``all([])`` is ``True``, so an empty dataset list would otherwise sail
    through the require_all check without a single grant being examined.
    """
    authz_svc = MagicMock()
    authz_svc.has_realm_roles = AsyncMock(return_value=False)
    authz_svc.has_dataset_grant = AsyncMock(return_value=False)

    relationship_svc = AsyncMock()
    relationship_svc.get.return_value = _make_relationship_result()

    check = require_permission(
        DatasetRole.BROWSE, id_type=IdType.Relationship, require_all=True)
    with pytest.raises(HTTPException) as exc_info:
        await check(
            request=_make_request("rel-xyz"),
            credentials=_make_credentials(),
            user={"sub": "user1"},
            authorization=authz_svc,
            dataset_svc=MagicMock(),
            relationship_svc=relationship_svc,
        )
    assert exc_info.value.status_code == 403
    authz_svc.has_dataset_grant.assert_not_awaited()


# ---------------------------------------------------------------------------
# require_admin
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_require_admin_disabled_returns_none():
    check = require_admin()
    result = await check(
        credentials=_make_credentials(),
        authentication=None,
        authorization=MagicMock(),
    )
    assert result is None


@pytest.mark.asyncio
async def test_require_admin_authz_disabled_returns_user():
    auth_svc = MagicMock()
    auth_svc.validate.return_value = _USER

    check = require_admin()
    result = await check(
        credentials=_make_credentials(),
        authentication=auth_svc,
        authorization=None,
    )
    assert result == _USER


@pytest.mark.asyncio
async def test_require_admin_granted_for_admin_role():
    auth_svc = MagicMock()
    auth_svc.validate.return_value = _USER
    authz_svc = MagicMock()
    authz_svc.has_realm_roles = AsyncMock(return_value=True)

    check = require_admin()
    result = await check(
        credentials=_make_credentials(),
        authentication=auth_svc,
        authorization=authz_svc,
    )
    assert result == _USER


@pytest.mark.asyncio
async def test_require_admin_denied_raises_403_for_non_admin():
    auth_svc = MagicMock()
    auth_svc.validate.return_value = _USER
    authz_svc = MagicMock()
    authz_svc.has_realm_roles = AsyncMock(return_value=False)

    check = require_admin()
    with pytest.raises(HTTPException) as exc_info:
        await check(
            credentials=_make_credentials(),
            authentication=auth_svc,
            authorization=authz_svc,
        )
    assert exc_info.value.status_code == 403


# ---------------------------------------------------------------------------
# require_permission — IdType.AP without input edges
# ---------------------------------------------------------------------------

def _inputless_ap_svc():
    ap_svc = AsyncMock()
    ap_svc.get.return_value = MagicMock(edges=[])
    return ap_svc


@pytest.mark.asyncio
async def test_inputless_ap_read_is_open():
    authz_svc = MagicMock()
    authz_svc.has_realm_roles = AsyncMock(return_value=False)

    check = require_permission(DatasetRole.BROWSE, id_type=IdType.AP)
    result = await check(
        request=_make_request("ap-1"),
        credentials=_make_credentials(),
        user=_USER,
        authorization=authz_svc,
        dataset_svc=MagicMock(),
        ap_svc=_inputless_ap_svc(),
    )
    assert result == _USER


@pytest.mark.asyncio
@pytest.mark.parametrize("is_admin", [True, False])
async def test_inputless_ap_write_needs_realm_role(is_admin: bool):
    authz_svc = MagicMock()
    authz_svc.has_realm_roles = AsyncMock(return_value=is_admin)
    authz_svc.has_dataset_grant = AsyncMock(return_value=True)

    check = require_permission(
        DatasetRole.BROWSE, id_type=IdType.AP, admin_only_if_no_inputs=True)
    kwargs = {
        "request": _make_request("ap-1"),
        "credentials": _make_credentials(),
        "user": _USER,
        "authorization": authz_svc,
        "dataset_svc": MagicMock(),
        "ap_svc": _inputless_ap_svc(),
    }
    if is_admin:
        assert await check(**kwargs) == _USER
    else:
        with pytest.raises(HTTPException) as exc_info:
            await check(**kwargs)
        assert exc_info.value.status_code == 403
        authz_svc.has_dataset_grant.assert_not_awaited()


# ---------------------------------------------------------------------------
# require_dataset_write
# ---------------------------------------------------------------------------

def _dataset_svc_finding(*ds_ids: str):
    """Dataset service whose list() reports *ds_ids* as already stored."""
    dataset_svc = AsyncMock()
    dataset_svc.list.return_value = {
        "datasets": [MagicMock(nodes=[MagicMock(id=i, labels=["sc:Dataset"])]) for i in ds_ids],
        "total": len(ds_ids),
    }
    return dataset_svc


def _payload():
    return MagicMock(nodes=[MagicMock(id="ds-new")], root_id="ds-new")


async def _write_check(authz_svc, dataset_svc):
    check = require_dataset_write(lambda: None)
    return await check(
        dataset=_payload(),
        credentials=_make_credentials(),
        user=_USER,
        authorization=authz_svc,
        dataset_svc=dataset_svc,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("can_create", [True, False])
async def test_dataset_write_new_dataset_needs_create(can_create: bool):
    authz_svc = MagicMock()
    authz_svc.has_dataset_permission = AsyncMock(return_value=can_create)

    if can_create:
        assert await _write_check(authz_svc, _dataset_svc_finding()) == _USER
    else:
        with pytest.raises(HTTPException) as exc_info:
            await _write_check(authz_svc, _dataset_svc_finding())
        assert exc_info.value.status_code == 403
    authz_svc.has_dataset_permission.assert_awaited_once_with(
        "tok", DatasetRole.CREATE, "ds-new")


@pytest.mark.asyncio
async def test_dataset_write_existing_dataset_without_edit_is_denied():
    """An uploader must not overwrite an existing dataset by reusing its ids."""
    authz_svc = MagicMock()
    authz_svc.has_realm_roles = AsyncMock(return_value=False)
    authz_svc.has_dataset_permission = AsyncMock(return_value=True)
    authz_svc.has_dataset_grant = AsyncMock(side_effect=[True, False])

    with pytest.raises(HTTPException) as exc_info:
        await _write_check(authz_svc, _dataset_svc_finding("ds-a", "ds-b"))
    assert exc_info.value.status_code == 403
    authz_svc.has_dataset_permission.assert_not_awaited()


@pytest.mark.asyncio
async def test_dataset_write_existing_dataset_with_edit_is_allowed():
    authz_svc = MagicMock()
    authz_svc.has_realm_roles = AsyncMock(return_value=False)
    authz_svc.has_dataset_grant = AsyncMock(return_value=True)

    assert await _write_check(authz_svc, _dataset_svc_finding("ds-a")) == _USER
    authz_svc.has_dataset_grant.assert_awaited_once_with(
        "tok", DatasetRole.EDIT, "ds-a")


@pytest.mark.asyncio
async def test_dataset_write_existing_dataset_allowed_for_curator():
    authz_svc = MagicMock()
    authz_svc.has_realm_roles = AsyncMock(return_value=True)
    authz_svc.has_dataset_grant = AsyncMock(return_value=False)

    assert await _write_check(authz_svc, _dataset_svc_finding("ds-a")) == _USER


@pytest.mark.asyncio
async def test_dataset_write_touching_more_than_one_page_is_denied():
    """Datasets past the first page cannot be checked, so the write is refused."""
    authz_svc = MagicMock()
    authz_svc.has_realm_roles = AsyncMock(return_value=False)
    authz_svc.has_dataset_grant = AsyncMock(return_value=True)
    dataset_svc = _dataset_svc_finding("ds-a")
    dataset_svc.list.return_value["total"] = 101

    with pytest.raises(HTTPException) as exc_info:
        await _write_check(authz_svc, dataset_svc)
    assert exc_info.value.status_code == 403


def test_ingest_without_token_is_rejected_before_conversion():
    """Conversion is costly: an anonymous caller must get 401 before it runs."""
    from fastapi.testclient import TestClient

    from moma_management.di import get_authentication_service, get_dataset_service
    from moma_management.main import app

    dataset_svc = MagicMock()
    app.dependency_overrides[get_authentication_service] = lambda: MagicMock()
    app.dependency_overrides[get_dataset_service] = lambda: dataset_svc
    try:
        response = TestClient(app).post("/api/v1/datasets/croissant", json={})
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 401
    dataset_svc.convert.assert_not_called()
