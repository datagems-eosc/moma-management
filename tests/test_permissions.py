"""Unit tests for moma_management/middlewares/auth.py.

The gateway and the services are mocked: these tests cover the decision logic.
"""
from unittest.mock import AsyncMock, MagicMock
from uuid import NAMESPACE_URL, uuid5

import pytest
from fastapi.security import HTTPAuthorizationCredentials
from jose import JWTError

from moma_management.domain.analytical_pattern import AnalyticalPattern
from moma_management.domain.exceptions import NotFoundError
from moma_management.errors import ApiError
from moma_management.middlewares.auth import (
    Caller,
    ap_access,
    ap_create_access,
    browseable_dataset_ids,
    dataset_access,
    get_caller,
    node_access,
    relationship_access,
    require_dataset_write,
    require_grant,
    require_privileged,
)
from moma_management.services.authorization import DatasetRole, GatewayError, UserError

USER = Caller(token="tok", roles=frozenset({"dg_user"}))
UPLOADER = Caller(token="tok", roles=frozenset({"dg_user", "dg_dataset-uploader"}))
CURATOR = Caller(token="tok", roles=frozenset({"dg_dataset-curator"}))
AUTH_OFF = Caller(token=None, roles=frozenset({"dg_admin"}))


def _authz(*grants: bool):
    """Gateway mock answering the grant checks with *grants*, in order."""
    authz = MagicMock()
    authz.has_dataset_grant = AsyncMock(side_effect=list(grants))
    return authz


def _datasets(*ids: str):
    """DatasetService mock whose dataset_ids_of returns *ids*."""
    svc = MagicMock()
    svc.dataset_ids_of = AsyncMock(return_value=list(ids))
    return svc


def _ap(*input_ids: str):
    aps = MagicMock()
    aps.get = AsyncMock(return_value=MagicMock(input_data_ids=list(input_ids)))
    return aps


async def _status(coro) -> int:
    with pytest.raises(ApiError) as exc_info:
        await coro
    return exc_info.value.status_code


# ---------------------------------------------------------------------------
# get_caller
# ---------------------------------------------------------------------------

def _validating(claims=None, error=None):
    auth = MagicMock()
    auth.validate.side_effect = error
    auth.validate.return_value = claims
    return auth


CREDENTIALS = HTTPAuthorizationCredentials(scheme="Bearer", credentials="tok")


@pytest.mark.asyncio
async def test_caller_when_authentication_is_off_may_do_everything():
    caller = await get_caller(credentials=None, authentication=None)
    assert caller.token is None and caller.privileged


@pytest.mark.asyncio
async def test_caller_reads_the_realm_roles_from_the_token():
    claims = {"sub": "u", "realm_access": {"roles": ["dg_user", "offline_access"]}}
    caller = await get_caller(credentials=CREDENTIALS, authentication=_validating(claims))
    assert caller.token == "tok"
    assert caller.roles == {"dg_user", "offline_access"}
    assert not caller.privileged


@pytest.mark.asyncio
@pytest.mark.parametrize("credentials, auth, status", [
    (None, _validating({}), 401),
    (CREDENTIALS, _validating(error=JWTError("bad")), 401),
    (CREDENTIALS, _validating({"realm_access": {"roles": ["offline_access"]}}), 403),
    (CREDENTIALS, _validating({"sub": "u"}), 403),
])
async def test_caller_rejected(credentials, auth, status):
    assert await _status(get_caller(credentials=credentials, authentication=auth)) == status


# ---------------------------------------------------------------------------
# require_grant
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_privileged_caller_needs_no_grant():
    authz = _authz()
    await require_grant(CURATOR, authz, DatasetRole.EDIT, [])
    authz.has_dataset_grant.assert_not_awaited()


@pytest.mark.asyncio
async def test_no_dataset_means_privileged_only():
    """all([]) is True: an empty list must not grant access."""
    assert await _status(require_grant(USER, _authz(), DatasetRole.BROWSE, [])) == 403


@pytest.mark.asyncio
@pytest.mark.parametrize("every, grants, allowed", [
    (True, (True, True), True),
    (True, (True, False), False),
    (False, (False, True), True),
    (False, (False, False), False),
])
async def test_grant_on_every_or_any_dataset(every, grants, allowed):
    check = require_grant(USER, _authz(*grants), DatasetRole.BROWSE, ["a", "b"], every=every)
    if allowed:
        await check
    else:
        assert await _status(check) == 403


@pytest.mark.asyncio
@pytest.mark.parametrize("failure, status", [
    (UserError(500, "boom"), 424),
    (GatewayError("down"), 502),
])
async def test_gateway_failure(failure, status):
    authz = MagicMock()
    authz.has_dataset_grant = AsyncMock(side_effect=failure)
    assert await _status(require_grant(USER, authz, DatasetRole.BROWSE, ["a"])) == status


# ---------------------------------------------------------------------------
# Resource dependencies
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize("caller, authz", [(AUTH_OFF, _authz()), (USER, None)])
async def test_checks_off(caller, authz):
    """No token check, or no gateway configured: nothing is checked."""
    await dataset_access(DatasetRole.DELETE)(id="ds", caller=caller, authz=authz)
    await node_access(DatasetRole.EDIT)(id="n", caller=caller, authz=authz, datasets=_datasets())
    require_privileged(caller=caller, authz=authz)
    assert await browseable_dataset_ids(caller=caller, authz=authz) is None


@pytest.mark.asyncio
async def test_dataset_access_checks_the_path_dataset():
    authz = _authz(True)
    await dataset_access(DatasetRole.DELETE)(id="ds", caller=USER, authz=authz)
    authz.has_dataset_grant.assert_awaited_once_with("tok", DatasetRole.DELETE, "ds")


@pytest.mark.asyncio
async def test_node_outside_any_dataset_is_not_found():
    with pytest.raises(NotFoundError):
        await node_access(DatasetRole.BROWSE)(
            id="n", caller=USER, authz=_authz(), datasets=_datasets())


@pytest.mark.asyncio
async def test_node_access_needs_a_grant_on_any_parent_dataset():
    await node_access(DatasetRole.EDIT)(
        id="n", caller=USER, authz=_authz(False, True), datasets=_datasets("a", "b"))


@pytest.mark.asyncio
async def test_relationship_access_needs_both_datasets():
    relationships = MagicMock()
    relationships.get = AsyncMock(return_value=MagicMock(target_dataset_ids=("a", "b")))
    check = relationship_access(DatasetRole.BROWSE)(
        id="r", caller=USER, authz=_authz(True, False), relationships=relationships)
    assert await _status(check) == 403


@pytest.mark.asyncio
@pytest.mark.parametrize("open_without_inputs, caller, allowed", [
    (True, USER, True),
    (False, USER, False),
    (False, CURATOR, True),
])
async def test_ap_without_inputs(open_without_inputs, caller, allowed):
    check = ap_access(DatasetRole.BROWSE, open_without_inputs=open_without_inputs)(
        id="ap", caller=caller, authz=_authz(), aps=_ap(), datasets=_datasets())
    if allowed:
        await check
    else:
        assert await _status(check) == 403


@pytest.mark.asyncio
async def test_ap_access_checks_its_input_datasets():
    datasets = _datasets("a", "b")
    check = ap_access(DatasetRole.BROWSE, every=True)(
        id="ap", caller=USER, authz=_authz(True, False), aps=_ap("n1", "n2"), datasets=datasets)
    assert await _status(check) == 403
    datasets.dataset_ids_of.assert_awaited_once_with(["n1", "n2"])


@pytest.mark.asyncio
async def test_ap_whose_inputs_left_their_datasets_is_not_found():
    with pytest.raises(NotFoundError):
        await ap_access(DatasetRole.BROWSE)(
            id="ap", caller=USER, authz=_authz(), aps=_ap("n1"), datasets=_datasets())


@pytest.mark.asyncio
async def test_ap_creation_needs_browse_on_every_input_dataset():
    candidate = MagicMock(input_data_ids=["n1"])
    check = ap_create_access(candidate=candidate, caller=USER,
                             authz=_authz(False), datasets=_datasets("a"))
    assert await _status(check) == 403


ROOT, NLQ, SQL, QUERY, TABLE = (str(uuid5(NAMESPACE_URL, n)) for n in ("root", "nlq", "sql", "query", "table"))


def _text2sql_ap(reads_table: bool = False) -> AnalyticalPattern:
    """NLQ -> ResultType -> SQL, as the DMM's text2sql pattern, optionally with the NLQ
    operator reading TABLE from a dataset."""
    nodes = [
        {"id": ROOT, "labels": ["Analytical_Pattern"], "properties": {"name": "t2s"}},
        {"id": NLQ, "labels": ["Operator"], "properties": {"name": "nlq"}},
        {"id": SQL, "labels": ["Operator"], "properties": {"name": "sql"}},
        {"id": QUERY, "labels": ["ResultType", "string"], "properties": {"name": "query"}},
    ]
    edges = [
        {"from": ROOT, "to": NLQ, "labels": ["consist_of"]},
        {"from": ROOT, "to": SQL, "labels": ["consist_of"]},
        {"from": NLQ, "to": QUERY, "labels": ["output"]},
        {"from": QUERY, "to": SQL, "labels": ["input"]},
    ]
    if reads_table:
        nodes.append({"id": TABLE, "labels": ["Data"], "properties": {"name": "t"}})
        edges.append({"from": TABLE, "to": NLQ, "labels": ["input"]})
    return AnalyticalPattern.model_validate({"nodes": nodes, "edges": edges})


def test_input_data_ids_are_the_data_an_ap_reads():
    """The source of an input edge is the data; a ResultType passed between two
    operators belongs to no dataset."""
    assert _text2sql_ap().input_data_ids == []
    assert _text2sql_ap(reads_table=True).input_data_ids == [TABLE]


@pytest.mark.asyncio
async def test_ap_creation_checks_the_datasets_of_its_data_not_its_operators():
    datasets = _datasets("a")
    await ap_create_access(candidate=_text2sql_ap(reads_table=True), caller=USER,
                           authz=_authz(True), datasets=datasets)
    datasets.dataset_ids_of.assert_awaited_once_with([TABLE])


@pytest.mark.asyncio
async def test_ap_chaining_operators_only_is_created_without_dataset_check():
    datasets = _datasets()
    await ap_create_access(candidate=_text2sql_ap(), caller=USER,
                           authz=_authz(False), datasets=datasets)
    datasets.dataset_ids_of.assert_not_awaited()


@pytest.mark.asyncio
async def test_require_privileged():
    require_privileged(caller=CURATOR, authz=_authz())
    with pytest.raises(ApiError) as exc_info:
        require_privileged(caller=UPLOADER, authz=_authz())
    assert exc_info.value.status_code == 403


@pytest.mark.asyncio
async def test_browseable_dataset_ids():
    authz = MagicMock()
    authz.get_browseable_dataset_ids = AsyncMock(return_value=["a"])
    assert await browseable_dataset_ids(caller=CURATOR, authz=authz) is None
    assert await browseable_dataset_ids(caller=USER, authz=authz) == ["a"]


# ---------------------------------------------------------------------------
# require_dataset_write
# ---------------------------------------------------------------------------

async def _write(caller, authz, stored: tuple[str, ...]):
    payload = MagicMock(nodes=[MagicMock(id="new-root")])
    return await require_dataset_write(caller, authz, _datasets(*stored), payload)


@pytest.mark.asyncio
@pytest.mark.parametrize("caller, allowed", [(UPLOADER, True), (USER, False), (CURATOR, False)])
async def test_new_dataset_needs_an_uploader_role(caller, allowed):
    if allowed:
        await _write(caller, _authz(), ())
    else:
        assert await _status(_write(caller, _authz(), ())) == 403


@pytest.mark.asyncio
async def test_uploader_cannot_overwrite_a_stored_dataset_without_edit():
    authz = _authz(True, False)
    assert await _status(_write(UPLOADER, authz, ("a", "b"))) == 403
    authz.has_dataset_grant.assert_awaited_with("tok", DatasetRole.EDIT, "b")


@pytest.mark.asyncio
async def test_stored_dataset_with_edit_or_as_curator():
    await _write(USER, _authz(True), ("a",))
    await _write(CURATOR, _authz(), ("a",))


# ---------------------------------------------------------------------------
# DatasetService.dataset_ids_of
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_dataset_ids_of_reads_every_page():
    from moma_management.services.dataset import DatasetService

    def page(*ids):
        return {"datasets": [MagicMock(nodes=[MagicMock(id=i, labels=["sc:Dataset"])]) for i in ids],
                "total": 150}
    repo = MagicMock()
    repo.list = AsyncMock(side_effect=[page(*[f"d{i}" for i in range(100)]),
                                       page(*[f"d{i}" for i in range(100, 150)])])
    ids = await DatasetService(repo, MagicMock(), MagicMock()).dataset_ids_of(["n"])
    assert len(ids) == 150
    assert repo.list.await_count == 2


# ---------------------------------------------------------------------------
# Wiring
# ---------------------------------------------------------------------------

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


def test_caller_identity_reaches_the_request_logs():
    """UserId and ClientId bound by get_caller must be in the endpoint's log context."""
    import structlog
    from fastapi.testclient import TestClient

    from moma_management.di import get_authentication_service, get_ml_model_service
    from moma_management.main import app

    seen = {}

    async def get(_id):
        seen.update(structlog.contextvars.get_contextvars())
        return {"id": _id, "labels": ["ML_Model"], "properties": {}}

    auth = _validating({"sub": "user-1", "azp": "client-1",
                        "realm_access": {"roles": ["dg_user"]}})
    app.dependency_overrides[get_authentication_service] = lambda: auth
    app.dependency_overrides[get_ml_model_service] = lambda: MagicMock(get=get)
    try:
        TestClient(app).get("/api/v1/ml-models/m1", headers={"Authorization": "Bearer t"})
    finally:
        app.dependency_overrides.clear()

    assert seen.get("UserId") == "user-1"
    assert seen.get("ClientId") == "client-1"
