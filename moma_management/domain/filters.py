from datetime import date
from enum import Enum
from typing import List, Optional

from pydantic import BaseModel, Field

from moma_management.domain.generated.nodes.dataset.dataset_schema import (
    Dataset,
    Status,
)
from moma_management.domain.generated.nodes.dataset.dataset_schema import (
    Dataset as DatasetPgProperties,
)


class MimeType(str, Enum):
    """Supported MIME types for dataset file objects."""
    EXCEL = "application/vnd.ms-excel"
    JUPYTER = "application/x-ipynb+json"
    JSON = "application/json"
    JSONL = "application/jsonl"
    PDF = "application/pdf"
    PPTX = "application/vnd.openxmlformats-officedocument.presentationml.presentation"
    XML = "application/xml"
    JPEG = "image/jpeg"
    PNG = "image/png"
    GIF = "image/gif"
    WEBP = "image/webp"
    BMP = "image/bmp"
    TIFF = "image/tiff"
    CSV = "text/csv"
    SQL = "text/sql"
    HTML = "text/html"
    MARKDOWN = "text/markdown"
    TXT = "text/plain"
    # TODO: add video MIME types when VideoSet ingestion is supported (VideoSet schema exists)
    SHEET = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    DOCUMENT = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"


class DatasetSortField(str, Enum):
    """Dataset node properties that are available as sort keys."""
    ID = "id"
    NAME = "name"
    DATE_PUBLISHED = "datePublished"
    VERSION = "version"
    STATUS = "status"
    HEADLINE = "headline"
    UPLOADED_BY = "uploadedBy"
    SIZE = "size"


class SortDirection(str, Enum):
    """Sort order for dataset list queries."""
    ASC = "asc"
    DESC = "desc"


class NodeLabel(str, Enum):
    """Node labels available for filtering datasets by their connected file nodes."""
    FILE_OBJECT = "cr:FileObject"
    FILE_SET = "cr:FileSet"
    FIELD = "cr:Field"
    TEXT_SET = "TextSet"
    IMAGE_SET = "ImageSet"
    CSV = "CSV"
    TABLE = "Table"
    RELATIONAL_DB = "RelationalDatabase"
    PDF = "PDFSet"
    JSON_SET = "JSONSet"
    JSON = "JSON"
    XML_SET = "XMLSet"
    XML = "XML"
    TEXT = "Text"
    IMAGE = "Image"
    VIDEO_SET = "VideoSet"
    COLUMN = "Column"


# DatasetProperty is built from DatasetPgProperties.model_fields so it always
# stays in sync with the schema. Aliases are used as values (e.g. "datePublished")
# so they map directly to Neo4j property keys. ID covers the PG-JSON envelope
# field. The two special traversal entries trigger connected-node expansion.
_SCALAR_PROPS = {
    python_name.upper(): (field_info.alias or python_name)
    for python_name, field_info in DatasetPgProperties.model_fields.items()
}
DatasetProperty = Enum(
    "DatasetProperty",
    {"ID": "id", **_SCALAR_PROPS, "DISTRIBUTION": "distribution",
        "RECORD_SET": "recordSet"},
    type=str,
)
DatasetProperty.__doc__ = (
    "Selectable dataset node properties. "
    "DISTRIBUTION and RECORD_SET trigger traversal of connected nodes "
    "rather than returning a scalar property."
)


class DatasetFilter(BaseModel):
    """Filtering, sorting, and pagination criteria for dataset list queries."""

    nodeIds:    List[str] = Field(default_factory=list)
    properties: List[DatasetProperty] = Field(  # pyright: ignore[reportInvalidTypeForm]
        default_factory=list,
        description="Properties to include. Empty list returns all. "
                    "'distribution' and 'recordSet' include connected nodes.",
    )
    types:      List[NodeLabel] = Field(default_factory=list)
    mimeTypes:  List[MimeType] = Field(default_factory=list)
    orderBy:    List[DatasetSortField] = Field(default_factory=list)
    direction:  SortDirection = Field(default=SortDirection.ASC)
    publishedFrom: Optional[date] = None
    publishedTo:   Optional[date] = None
    status:        Optional[Status] = None
    like:    Optional[str] = None
    license: Optional[str] = None
    uploadedBy: Optional[str] = None
    fieldsOfScience: List[str] = Field(default_factory=list)
    minSizeBytes: Optional[int] = None
    maxSizeBytes: Optional[int] = None
    page:     int = Field(default=1,  ge=1)
    pageSize: int = Field(default=10, ge=1, le=100)


class APSearchParams(BaseModel):
    """Semantic-search parameters for AnalyticalPattern list queries."""

    q: str
    top_k: int = Field(default=10, ge=1, le=100,
                       description="Maximum number of results.")
    threshold: float = Field(default=0.0, ge=0.0, le=1.0,
                             description="Minimum similarity score.")


class AnalyticalPatternFilter(BaseModel):
    """Filtering, pagination and enrichment criteria for AnalyticalPattern list queries."""

    search: Optional[APSearchParams] = None
    page: int = Field(default=1, ge=1)
    pageSize: int = Field(default=25, ge=1, le=100)
    include_evaluations: bool = Field(
        default=False,
        description="When True, each AP result includes its associated evaluations.",
    )
