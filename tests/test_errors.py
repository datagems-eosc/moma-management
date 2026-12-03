"""Every 4XX/5XX response uses the DataGEMS error format (datagems-eosc/moma-management#35)."""
import json
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi.testclient import TestClient

from moma_management.di import (
    get_ap_service,
    get_authentication_service,
    get_authorization_service,
    get_dataset_service,
    get_ml_model_service,
)
from moma_management.domain.exceptions import NotFoundError
from moma_management.errors import upstream_causes
from moma_management.main import app
from moma_management.services.authorization import GatewayError, UserError

CORRELATION = {"x-tracking-correlation": "corr-1"}


@pytest.fixture
def client():
    """App with auth disabled and no database: each test overrides the services it needs."""
    app.dependency_overrides[get_authentication_service] = lambda: None
    app.dependency_overrides[get_authorization_service] = lambda: None
    yield TestClient(app, raise_server_exceptions=False)
    app.dependency_overrides.clear()


def _override(dep, svc):
    app.dependency_overrides[dep] = lambda: svc


def _assert_error(response, status, code, visibility):
    body = response.json()
    assert response.status_code == status
    assert body["source"] == "moma-management"
    assert body["code"] == code
    assert body["visibility"] == visibility
    assert body["message"]
    assert body["correlationId"] == "corr-1"
    return body


def test_unknown_route(client):
    _assert_error(client.get("/api/v1/nope", headers=CORRELATION),
                  404, "ROUTE_NOT_FOUND", "system")


def test_request_validation_error_lists_fields(client):
    _override(get_dataset_service, MagicMock())
    body = _assert_error(
        client.post("/api/v1/datasets/", json={"nodes": "x"}, headers=CORRELATION),
        422, "VALIDATION_ERROR", "user")
    assert body["context"]["errors"][0]["field"].startswith("body")
    assert isinstance(body["detail"], list)  # FastAPI's former body, kept for old clients


def test_not_found(client):
    svc = AsyncMock()
    svc.get.side_effect = NotFoundError("ML_Model 'm1' not found.")
    _override(get_ml_model_service, svc)
    body = _assert_error(client.get("/api/v1/ml-models/m1", headers=CORRELATION),
                         404, "NOT_FOUND", "user")
    assert body["detail"] == body["message"] == "ML_Model 'm1' not found."


def test_unexpected_error_hides_internals(client):
    svc = AsyncMock()
    svc.get.side_effect = RuntimeError("bolt://neo4j-internal:7687 refused")
    _override(get_ml_model_service, svc)
    response = client.get("/api/v1/ml-models/m1", headers=CORRELATION)
    _assert_error(response, 500, "INTERNAL_ERROR", "system")
    assert "neo4j-internal" not in response.text


def test_validate_endpoint_keeps_its_fields(client):
    svc = MagicMock()
    svc.validate.return_value = [MagicMock(instancePath="/nodes/0", message="bad")]
    _override(get_ap_service, svc)
    response = client.post("/api/v1/aps/validate", json={}, headers=CORRELATION)
    body = _assert_error(response, 422, "VALIDATION_ERROR", "user")
    assert body["valid"] is False
    assert body["context"]["errors"] == [{"field": "/nodes/0", "message": "bad"}]


@pytest.mark.parametrize("failure, status, code", [
    (UserError(503, "{}"), 424, "PERMISSION_GATEWAY_FAILED"),
    (GatewayError("down"), 502, "PERMISSION_GATEWAY_UNAVAILABLE"),
])
def test_gateway_failure(client, failure, status, code):
    authz = MagicMock()
    authz.get_browseable_dataset_ids = AsyncMock(side_effect=failure)
    auth = MagicMock()
    auth.validate.return_value = {"sub": "u", "realm_access": {"roles": ["dg_user"]}}
    _override(get_authentication_service, auth)
    _override(get_authorization_service, authz)
    _override(get_dataset_service, MagicMock())
    response = client.get("/api/v1/datasets/", headers={"Authorization": "Bearer t", **CORRELATION})
    _assert_error(response, status, code, "system")


def test_upstream_error_object_is_forwarded_with_its_causes():
    origin = {"source": "c", "code": "C", "visibility": "user", "message": "m"}
    error = {"source": "dg-app-api", "code": 104, "visibility": "system",
             "message": "failed", "causes": [origin]}
    assert upstream_causes(424, json.dumps(error), "dg-app-api") == [
        {"statusCode": 424, "source": "dg-app-api", "code": 104,
         "visibility": "system", "message": "failed"},
        origin,
    ]


def test_unknown_upstream_body_is_not_copied():
    [cause] = upstream_causes(500, "Traceback ... at 10.0.0.3", "dg-app-api")
    assert cause["code"] == "UPSTREAM_ERROR"
    assert "10.0.0.3" not in json.dumps(cause)


def test_identity_provider_outage_is_not_a_bad_token(client):
    import requests
    auth = MagicMock()
    auth.validate.side_effect = requests.ConnectionError("keycloak down")
    _override(get_authentication_service, auth)
    _override(get_ml_model_service, AsyncMock())
    response = client.get("/api/v1/ml-models/m1",
                          headers={"Authorization": "Bearer t", **CORRELATION})
    _assert_error(response, 502, "IDENTITY_PROVIDER_UNAVAILABLE", "system")


@pytest.mark.asyncio
async def test_failed_neo4j_write_is_raised_not_returned():
    """A swallowed write error made POST /datasets answer 200 with nothing stored."""
    from neo4j.exceptions import ServiceUnavailable

    from moma_management.repository.dataset.neo4j_dataset_repository import (
        Neo4jDatasetRepository,
    )
    session = MagicMock()
    session.execute_write = AsyncMock(side_effect=ServiceUnavailable("down"))
    with pytest.raises(ServiceUnavailable):
        await Neo4jDatasetRepository(session).create(MagicMock())


def test_health_reports_the_version(client):
    body = client.get("/api/v1/health").json()
    assert body == {"status": "healthy", "version": "dev"}
