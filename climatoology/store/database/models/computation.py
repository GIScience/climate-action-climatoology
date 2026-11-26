from datetime import datetime
from typing import List, Optional
from uuid import UUID

import shapely
from pydantic_extra_types.language_code import LanguageAlpha2
from sqlalchemy import JSON, Computed, ForeignKey, String, UniqueConstraint, asc
from sqlalchemy.orm import Mapped, mapped_column, relationship

from climatoology.store.database.models import DbGeometry, DbUtcDateTime, DbUuidAsString
from climatoology.store.database.models.artifact import ArtifactTable
from climatoology.store.database.models.base import CLIMATOOLOGY_SCHEMA_NAME, ClimatoologyTableBase
from climatoology.store.database.models.plugin_info import PluginInfoTable

COMPUTATION_DEDUPLICATION_CONSTRAINT = 'computation_deduplication_constraint'


class ComputationTable(ClimatoologyTableBase):
    __tablename__ = 'computation'
    __table_args__ = (
        UniqueConstraint(
            'plugin_key',
            'deduplication_key',
            'cache_epoch',
            name=COMPUTATION_DEDUPLICATION_CONSTRAINT,
        ),
        {'schema': CLIMATOOLOGY_SCHEMA_NAME},
    )

    correlation_uuid: Mapped[UUID] = mapped_column(DbUuidAsString, primary_key=True)
    deduplication_key: Mapped[UUID] = mapped_column(
        # using an md5 hash creates the possibility for cash collisions but raw columns will exceed the cache entry size
        Computed('md5(requested_params::text||st_astext(aoi_geom)||language::text)::uuid', persisted=True),
    )
    language: Mapped[LanguageAlpha2] = mapped_column(String(2))
    cache_epoch: Mapped[Optional[int]]
    cached_until: Mapped[datetime] = mapped_column(DbUtcDateTime)
    valid_until: Mapped[datetime] = mapped_column(DbUtcDateTime, index=True)
    params: Mapped[Optional[dict]] = mapped_column(JSON)
    requested_params: Mapped[dict] = mapped_column(JSON)
    aoi_geom: Mapped[shapely.MultiPolygon] = mapped_column(DbGeometry('MultiPolygon', srid=4326))
    aoi_centroid: Mapped[shapely.Point] = mapped_column(
        DbGeometry('Point', srid=4326), Computed('ST_PointOnSurface(aoi_geom)', persisted=True)
    )
    artifacts: Mapped[List[ArtifactTable]] = relationship(order_by=asc(ArtifactTable.rank))
    plugin_key: Mapped[str] = mapped_column(ForeignKey(f'{CLIMATOOLOGY_SCHEMA_NAME}.plugin_info.key'), index=True)
    plugin: Mapped[PluginInfoTable] = relationship()
    message: Mapped[Optional[str]]
    artifact_errors: Mapped[dict[str, str]] = mapped_column(JSON)


class ComputationLookupTable(ClimatoologyTableBase):
    __tablename__ = 'computation_lookup'
    __table_args__ = {'schema': CLIMATOOLOGY_SCHEMA_NAME}

    user_correlation_uuid: Mapped[UUID] = mapped_column(primary_key=True)
    request_ts: Mapped[datetime] = mapped_column(DbUtcDateTime)
    aoi_name: Mapped[str]
    aoi_id: Mapped[str]
    aoi_properties: Mapped[Optional[dict]] = mapped_column(JSON)
    is_demo: Mapped[bool] = mapped_column(index=True)
    computation_id: Mapped[UUID] = mapped_column(
        DbUuidAsString, ForeignKey(f'{CLIMATOOLOGY_SCHEMA_NAME}.computation.correlation_uuid')
    )
    computation: Mapped[ComputationTable] = relationship()
