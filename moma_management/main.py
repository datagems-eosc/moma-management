import logging
import os
from os import getenv
from pathlib import Path
from tomllib import loads as loads_toml

import uvicorn
from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from moma_management.api.v1.routes import router
from moma_management.di import container_lifespan
from moma_management.domain.exceptions import (
    ConflictError,
    ConversionError,
    MomaError,
    NotFoundError,
    RepositoryError,
    ValidationError,
)
from moma_management.errors import ApiError, error_response
from moma_management.logger import configure_logging
from moma_management.middlewares.correlation_id_passtrough import (
    correlation_id_passtrough,
)
from moma_management.middlewares.profiling import profile_request

configure_logging()
logger = logging.getLogger(__name__)

pyproject = loads_toml(Path("pyproject.toml").read_text())
project_version = pyproject["project"]["version"]
ROOT_PATH = getenv("ROOT_PATH", "")

_HTTP_CODES = {404: "ROUTE_NOT_FOUND", 405: "METHOD_NOT_ALLOWED"}


app = FastAPI(
    title="MoMa API",
    description="""
## MoMa Management API

REST API for ingesting, querying, and managing **MoMa** (Model of Models and Artifacts) graph datasets.
""",
    lifespan=container_lifespan,
    version=project_version,
    root_path=ROOT_PATH,
    openapi_tags=[
        {
            "name": "datasets",
            "description": "Ingest, retrieve, convert, validate, and delete dataset profiles.",
        },
        {
            "name": "nodes",
            "description": "Retrieve and update individual graph nodes within a dataset subgraph.",
        },
        {
            "name": "health",
            "description": "Service liveness probe.",
        },
    ],
)


@app.get("/")
async def root():
    return {"message": "MoMa API is up and running"}


app.include_router(router, prefix="/api/v1")


# Every error response uses the DataGEMS error format (moma_management/errors.py).
# Unhandled exceptions are turned into a 500 by the correlation id middleware.

@app.exception_handler(ApiError)
async def api_error_handler(request: Request, exc: ApiError) -> JSONResponse:
    return error_response(exc.status_code, exc.code, exc.message, exc.visibility,
                          exc.context, exc.causes, headers=exc.headers)


@app.exception_handler(StarletteHTTPException)
async def http_error_handler(request: Request, exc: StarletteHTTPException) -> JSONResponse:
    # Raised by the framework itself: unknown route, wrong method, ...
    code = _HTTP_CODES.get(exc.status_code, f"HTTP_{exc.status_code}")
    return error_response(exc.status_code, code, str(exc.detail), "system",
                          headers=exc.headers)


@app.exception_handler(RequestValidationError)
async def request_validation_handler(request: Request, exc: RequestValidationError) -> JSONResponse:
    errors = [
        {"field": ".".join(str(part) for part in e["loc"]), "message": e["msg"]}
        for e in exc.errors()
    ]
    return error_response(422, "VALIDATION_ERROR", "The request is not valid.", "user",
                          {"errors": errors}, detail=jsonable_encoder(exc.errors()))


@app.exception_handler(NotFoundError)
async def not_found_handler(request: Request, exc: NotFoundError) -> JSONResponse:
    return error_response(404, "NOT_FOUND", exc.message, "user")


@app.exception_handler(ConflictError)
async def conflict_error_handler(request: Request, exc: ConflictError) -> JSONResponse:
    return error_response(409, "CONFLICT", exc.message, "user")


@app.exception_handler(ConversionError)
async def conversion_error_handler(request: Request, exc: ConversionError) -> JSONResponse:
    return error_response(422, "CONVERSION_ERROR", exc.message, "user")


@app.exception_handler(ValidationError)
async def validation_error_handler(request: Request, exc: ValidationError) -> JSONResponse:
    return error_response(422, "VALIDATION_ERROR", exc.message, "user")


@app.exception_handler(RepositoryError)
async def repository_error_handler(request: Request, exc: RepositoryError) -> JSONResponse:
    logger.exception("Repository data integrity error")
    return error_response(500, "STORED_DATA_INVALID", "Internal data error: the stored resource is invalid.", "system")


@app.exception_handler(MomaError)
async def moma_error_handler(request: Request, exc: MomaError) -> JSONResponse:
    logger.exception("Unexpected domain error")
    return error_response(500, "INTERNAL_ERROR", "An unexpected error occurred.", "system")


########################
# Middleware setup
########################

app.middleware("http")(correlation_id_passtrough)

# The profiling middleware changes the response to be an HTML page with the
# profiling results, so we only add it if explicitly enabled.
PROFILING = os.getenv("PROFILING", "false").lower() == "true"
if PROFILING:
    app.middleware("http")(profile_request)


if __name__ == "__main__":
    uvicorn.run(
        "moma_management.main:app",
        host="0.0.0.0",
        port=int(os.getenv("APP_PORT", "5000")),
        workers=int(os.getenv("APP_CONCURRENCY", "1")),
        loop="uvloop",
        http="httptools",
        log_level=os.getenv("LOG_LEVEL", "info"),
        access_log=False,
        timeout_keep_alive=5,
        limit_concurrency=1000,
        backlog=2048,
    )
