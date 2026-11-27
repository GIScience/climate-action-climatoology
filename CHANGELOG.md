# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project mostly adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased](https://gitlab.heigit.org/climate-action/climatoology/-/compare/7.6.0...main)

### Changed

- the db column `computation.valid_until` is now named `cached_until` and represents the end of the cache epoch
  ([#339](https://gitlab.heigit.org/climate-action/climatoology/-/work_items/339))

### Fixed

- the version comparison while registering a plugins to the platform if other versions are already present
  ([#345](https://gitlab.heigit.org/climate-action/climatoology/-/work_items/345))

### Added

- a db column `computation.valid_until` (see _Changed_) that reflects the validity of the result with respect to the
  computation request time and the shelf life given by the plugin
  ([#339](https://gitlab.heigit.org/climate-action/climatoology/-/work_items/339))

## [7.6.1](https://gitlab.heigit.org/climate-action/climatoology/-/releases/7.6.1) - 2026-11-10

### Fixed

- make climatoology compatible with the latest versions of celery and sqlalchemy

## [7.6.0](https://gitlab.heigit.org/climate-action/climatoology/-/releases/7.6.0) - 2026-11-06

### Changed

- allow legends of vector artefacts to exclude labels that exist in the data
  ([#331](https://gitlab.heigit.org/climate-action/climatoology/-/work_items/331))

### Deprecated

- all previous concerns have been deprecated and the list of available concerns overhauled (see `Added`).
  Please migrate ([#338](https://gitlab.heigit.org/climate-action/climatoology/-/work_items/338))

### Added

- the list of plugin concerns has been consolidated to three values only
  ([#338](https://gitlab.heigit.org/climate-action/climatoology/-/work_items/338))

### Fixed

- the alembic config discovery script now prints the paths and returns nothing (i.e. successful) instead of returning
  the path which lead to being interpreted as failure (because !=0)

## [7.5.0](https://gitlab.heigit.org/climate-action/climatoology/-/releases/7.5.0) - 2026-11-03

### Added

- naturalness utility queries now automatically split up work units if they are estimated to exceed the available quota
  ([naturalness-utility#47](https://gitlab.heigit.org/climate-action/utilities/naturalness-utility/-/work_items/47))

### Changed

- all internal timestamps are now aware (and still UTC)
  ([#315](https://gitlab.heigit.org/climate-action/climatoology/-/work_items/315))
- **breaking** pandas >=3.0.0 is now required (previously >=2.0.0 was allowed)
  ([#335](https://gitlab.heigit.org/climate-action/climatoology/-/work_items/335))
- all printing to stdout and stderr is removed and logging is improved
  ([#336](https://gitlab.heigit.org/climate-action/climatoology/-/work_items/336))
- raster utilities don't use (previously unused) multithreading any more, to gather raster data from the REST utility
- logging format overhauled ([#14](https://gitlab.heigit.org/climate-action/plugins/plugin-blueprint/-/work_items/14))
- trace-like logs from rasterio (i.e. printing the written Colormap) are now filtered by default but can be re-enabled
  using the `log_trace_level_logs` base setting
  ([#242](https://gitlab.heigit.org/climate-action/climatoology/-/work_items/242))

## [7.4.3](https://gitlab.heigit.org/climate-action/climatoology/-/releases/7.4.3) - 2026-10-13

### Fixed

- the user agent for the S3 can now be set and has a reasonable default, also in the test-fixtures, to prevent warnings
  ([#332](https://gitlab.heigit.org/climate-action/climatoology/-/work_items/332))

## [7.4.2](https://gitlab.heigit.org/climate-action/climatoology/-/releases/7.4.2) - 2026-10-07

### Changed

- vector artifacts now store GeoPackage instead of GeoJSON files for download
  ([#251](https://gitlab.heigit.org/climate-action/climatoology/-/work_items/251))

### Fixed

- S3 presigned URLs now set a response-`ContentDisposion`-headere to the browser to influence download behaviour
  ([#282](https://gitlab.heigit.org/climate-action/climatoology/-/work_items/282))

## [7.4.1](https://gitlab.heigit.org/climate-action/climatoology/-/releases/7.4.1) - 2026-09-07

### Fixed

- The `RasterInfo` pydantic model now uses a serialisable object as example after the previous implementation broke
  during a dependency update

## [7.4.0](https://gitlab.heigit.org/climate-action/climatoology/-/releases/7.4.0) - 2026-08-20

### Fixed

- AOI constraints now set `constraint_type` as an attribute (instead of using a cached property) to simplify the correct
  matching of constraint types when creating pydantic objects from a dict. Also use a discriminator to help pydantic
  choose which constraint type to construct from individual dict entries.
  Closes ([#316](https://gitlab.heigit.org/climate-action/api-gateway/-/work_items/316))

### Changed

- `CoveredByGeomConstraint` now includes a `description`, which should provide some information to help the user know
  broadly where the geometry constraint
  is ([#317](https://gitlab.heigit.org/climate-action/climatoology/-/work_items/317))

## [7.3.1](https://gitlab.heigit.org/climate-action/climatoology/-/releases/7.3.1) - 2026-08-05

### Fixed

- Presigned URLs generated in the object store now correctly set the `Expires` parameters in total seconds, so the
  returned URL is valid ([#68](https://gitlab.heigit.org/climate-action/api-gateway/-/work_items/68))
- Database migrations to make the new column `aoi_constraints` in the table `plugin_info` nullable and added better
  test to avoid non-breaking migrations ([#281](https://gitlab.heigit.org/climate-action/climatoology/-/work_items/281))
- Typo in the settings so you can provide `S3_SECURE` in the settings
- moved `connection_to_string` function from `test.fixtures.database` to `test.utils` to prevent a pytest warning on
  rewriting already imported modules

## [7.3.0](https://gitlab.heigit.org/climate-action/climatoology/-/releases/7.3.0) - 2026-07-29

### Added

- `PluginBaseInfo` and its subclasses, and `PluginInfoTable` now have a field `aoi_constraints` which is used to define
  constraints for valid AOIs ([#166](https://gitlab.heigit.org/climate-action/climatoology/-/work_items/166))
- exposing test fixtures to users of the
  library ([#294](https://gitlab.heigit.org/climate-action/climatoology/-/work_items/294))
- the centroid of the AOIs to the compuation table
- the `playground` schema that is ignored by migration to have a place fro POCs and experiments
- values outside the provided bounds in the utilities' `compute_raster` methods are now
  masked ([#280](https://gitlab.heigit.org/climate-action/climatoology/-/work_items/280)).
  The masked array can be retireved via `read(...,masked=True)`.
  Note that [#105](https://gitlab.heigit.org/climate-action/utilities/lulc-utility/-/work_items/105) in the LULC Utility
  still exists so you may need to set a good fill value.
- the possibility to supply the `raw_data` to the chart artifact creator.
  This should be strongly considered if the raw data is not available via a table or other artifact.

### Changed

- `climatoology.base.computation.AoiProperties` was moved to `climatoology.base.aoi.AoiProperties`, but can still be
  imported from its original location
- improved the migration tracking of views
- replaced Minio client with boto3 ([#274](https://gitlab.heigit.org/climate-action/climatoology/-/work_items/274)).
  Note: secure connections are now the default for S3
  Note2: make sure to switch from the `MINIO_` to the `S3_` domain for your plugins environment variables.
  While currently both are supported, we may remove `MINIO_` support in a future release.
- internal info: the ComputationInfo no longer contains the computation
  status ([#257](https://gitlab.heigit.org/climate-action/climatoology/-/work_items/257))
- Charts (`modality=CHART_PLOTLY`) now always contain the plotly chart JSON in the attachments under `diplay_filename`.
  The `filename` (or download_file) of the artifact can either be the plotly chart JSON or a CSV.

## [7.2.0](https://gitlab.heigit.org/climate-action/climatoology/-/releases/7.2.0) - 2026-06-17

### Fixed

- a problem (for some libraries) in the created PMTiles that contained invalid JSON metadata by only writing known
  columns to the output ([#304](https://gitlab.heigit.org/climate-action/climatoology/-/work_items/304))

### Added

- Documentation on the options in `CABaseSettings`
  in [docs/ca_base_settings.md](docs/ca_base_settings.md)
  ([#303](https://gitlab.heigit.org/climate-action/climatoology/-/work_items/303)).
- a planned state for plugins that will only register the plugin in the infrastructure and then shut
  down ([#305](https://gitlab.heigit.org/climate-action/climatoology/-/work_items/305)).

## [7.1.4](https://gitlab.heigit.org/climate-action/climatoology/-/releases/7.1.4) - 2026-04-28

### Fix

- Remove "Demo" suffix from default demo AOI name when calling generate_plugin_info

## [7.1.3](https://gitlab.heigit.org/climate-action/climatoology/-/releases/7.1.3) - 2026-04-17

### Fix

- Nullable input parameters are now also front-end compatible, if they have constraints

## [7.1.2](https://gitlab.heigit.org/climate-action/climatoology/-/releases/7.1.2) - 2026-04-16

### Changed

- the Operators' `compute` method stub now enforces keyword arguments and a catch-all parameter to add flexibility of
  adding new parameters in the future

### Fix

- The plugin input parameters are now forwarded to the platform in a front-end friendly manner to allow nullable
  parameters (yet, they must be optional)

### Added

- possibility to translate Enum values ([#292](https://gitlab.heigit.org/climate-action/climatoology/-/work_items/292))
- language parameter to the Operator `compute` method to inform plugins of the language a computation was requested in

## [7.1.1](https://gitlab.heigit.org/climate-action/climatoology/-/releases/7.1.1) - 2026-03-31

### Fix

- add indices to migration that have been added to celery tables in latest celery
  version [5.6.3](https://github.com/celery/celery/releases/tag/v5.6.3)

## [7.1.0](https://gitlab.heigit.org/climate-action/climatoology/-/releases/7.1.0) - 2026-03-31

### Fix

- Chart artifacts created with `create_chart_artifact` now correctly assign multiple
  colors ([#288](https://gitlab.heigit.org/climate-action/climatoology/-/issues/288))

### Added

- Plugin info text and computations can now make use of [GNU gettext](https://www.gnu.org/software/gettext/)
  via [pybabel](https://babel.pocoo.org/en/latest/cmdline.html) and the new functions `tr` and `N_` to translate their
  results.
  A special function `translate_dataframe` is provided as a convenience helper.
  See the plugin showcase for an example of how to use this
  functionality ([#123](https://gitlab.heigit.org/climate-action/climatoology/-/issues/123))
- `run_standalone_computation` function to run plugins locally without the
  infrastructure ([#77](https://gitlab.heigit.org/climate-action/climatoology/-/issues/77))

## [7.0.4](https://gitlab.heigit.org/climate-action/climatoology/-/releases/7.0.4) - 2026-03-11

### Fix

- Bring back read-support for old `CHART`-modality artifacts until the web-app also removes support for
  it ([#279](https://gitlab.heigit.org/climate-action/climatoology/-/issues/279))

### Changed

- For vector artifacts with discrete legends, the labels in the legend must at least include all the labels in the
  data ([#278](https://gitlab.heigit.org/climate-action/climatoology/-/issues/278))
- Remove "Demo" from the name of the default demo AOI (see [7.1.4](#714---2026-04-28) for fix in generate_plugin_info)

## [7.0.3](https://gitlab.heigit.org/climate-action/climatoology/-/releases/7.0.3) - 2026-02-12

### Fix

- Pie chart creation now correctly reads `x` data as categories and `y` data as
  values ([#267](https://gitlab.heigit.org/climate-action/climatoology/-/issues/267))
- Correctly update the `aoi` parameter of utility work units when adjusting the bounds to meet the `max_unit_size`
  limits ([#266](https://gitlab.heigit.org/climate-action/climatoology/-/issues/266))
- `compute_vector` method of the Naturalness Utility now uses the raster endpoint and does zonal statistics locally, to
  avoid requesting invalid dimensions from SentinelHub when the vector features are smaller than the resolution
  ([#261](https://gitlab.heigit.org/climate-action/climatoology/-/issues/261))
- `generate_bounds` now transforms all four corners of the bounding box to generate valid bounds for the given
  resolution, avoiding reprojection issues which trimmed some parts of the original
  extent ([#263](https://gitlab.heigit.org/climate-action/climatoology/-/issues/263))
- Revert `jsonb` types in the database to `json` to retain input order of
  keys ([#245](https://gitlab.heigit.org/climate-action/climatoology/-/issues/245))
- Enriched info correctly reads from the methodology
  file ([#269](https://gitlab.heigit.org/climate-action/climatoology/-/issues/269))

### Changed

- Assign colormap before writing the mosaic to avoid GDAL
  warning ([#268](https://gitlab.heigit.org/climate-action/climatoology/-/issues/268))
- Round bounding box before requesting LULC and Naturalness utilities

## [7.0.2](https://gitlab.heigit.org/climate-action/climatoology/-/releases/7.0.2) - 2025-12-22

### Fix

- Migrations that led to old computations failing the new validation requirements
- Migration downgrades so that the downgraded state meets the later upgrade requirements for author-info-link uniqueness
  and missing timestamps for revoked computations

## [7.0.1](https://gitlab.heigit.org/climate-action/climatoology/-/releases/7.0.1) - 2025-12-18

### Fix

- an issue with upgrading the database if computations related to different plugin versions were present. In that case,
  the plugin info will be duplicated with the respective changed version set but the library version will be 0.0.1 to
  mark the respective (potentially erroneous) plugin info

## [7.0.0](https://gitlab.heigit.org/climate-action/climatoology/-/releases/7.0.0) - 2025-12-17

This changelog is complete in relation to V6.4.4.
I.e. it contains all changes introduced in RC1 as well as all incremental changes since RC1 (if they manifest a change
with respect to v6.4.4).
Add the end of this changelog-section you will find the incremental changes since RC3.
The changelog contains subsections for changes that affect a dedicated domain, where possible:

- `Plugin` concerns plugin developers
- `API` concerns api-gateway and front-end developers
- `Library` concerns climatoology developers

### Changed

- the project now requires python >=3.13.5 <3.14.0

#### Plugin

- `_Info` object is renamed to `PluginInfo` and `_Artifact` object is renamed back to
  `Artifact` ([#223](https://gitlab.heigit.org/climate-action/climatoology/-/issues/223))
- moved all Artifact creation methods to a dedicated module
  `artifact_creators` ([#245](https://gitlab.heigit.org/climate-action/climatoology/-/issues/245))
- renamed functions `create_geojson_artifact` and `create_geotiff_artifact` to `create_vector_artifact` and
  `create_raster_artifact` respectively ([#239](https://gitlab.heigit.org/climate-action/climatoology/-/issues/239))
- the `Artifact` creation helper methods now bundle their common input variables into a common `ArtifactMetadata`
  object ([#240](https://gitlab.heigit.org/climate-action/climatoology/-/issues/240))
- `climatoology.base.info` module is renamed to
  `climatoology.base.plugin_info` ([#223](https://gitlab.heigit.org/climate-action/climatoology/-/issues/223))
- renamed
    - `LULC` utility module to `lulc`
    - `Naturalness` utility module to `naturalness`


- `create_geojson_artifact` now requires a GeoDataFrame as input data and includes extra data columns in the artifact
  result ([#205](https://gitlab.heigit.org/climate-action/climatoology/-/issues/205))
- `create_geojson_artifact` and `create_geotiff_artifact` now accept `legend: Legend` instead
  of `legend_data: Union[ContinuousLegendData, Dict[str, Color]]` to enable users to provide a custom
  title ([#217](https://gitlab.heigit.org/climate-action/climatoology/-/issues/217))


- de-deprecated basic chart artifact creation and use plotly for it (`create_chart_artifact`)
  ([#164](https://gitlab.heigit.org/climate-action/climatoology/-/issues/164))
- `teaser` and `demo_config` are now required for the plugin info
- `generate_plugin_info` now accepts a `DemoConfig` object and includes `name` so a descriptive demo name can be
  used ([#218](https://gitlab.heigit.org/climate-action/climatoology/-/issues/218))
- the plugin info now takes in a library that can be subsetted for the info-sources (general sources of the plugin) but
  will also be reused for the artifact sources (see
  [Added](#Added)) ([#224](https://gitlab.heigit.org/climate-action/climatoology/-/issues/224))
- LULC and Naturalness utility now accept polygonal geometries instead of bboxes. This allows them to limit their
  requests and save resources ([#200](https://gitlab.heigit.org/climate-action/climatoology/-/issues/200))


- artifact filenames are now limited to ASCII characters. To sanitise filenames (previously done in the library) you can
  use `filename.encode(encoding='ascii', errors='ignore').decode()`
- All utilities now require a `base_url` instead of its parts (`host`, `port`, `path`) separately. Easy transition can
  be achieved by doing:
  `base_url=f'https://{host}:{port}{path}'`. In addition, the path should be WITHOUT trailing `/` as of HeiGIT
  convention.

#### API

- allowed PNG icons and made PNG the default for
  icons
  ([#114](https://gitlab.heigit.org/climate-action/climatoology/-/issues/114), [#179](https://gitlab.heigit.org/climate-action/climatoology/-/issues/179))
- the `_Artifact.store_id` field was removed in favour of the `_Artifact.filename` which in turn replaces
  `_Artifact.file_path`.
- The `timestamp` attribute of a computation is no longer stored in the database, in favour of directly using
  `computation_lookup.request_ts` and `celery_taskmeta.date_done` as appropriate. Accordingly, `ComputationInfo` now
  returns `request_ts` (the timestamp when the computation was requested) instead of
  `timestamp` ([#176](https://gitlab.heigit.org/climate-action/climatoology/-/issues/176))
- renamed `ArtifactModality.MAP_LAYER_GEOJSON` and`ArtifactModality.MAP_LAYER_GEOTIFF` to
  `ArtifactModality.VECTOR_MAP_LAYER` and `ArtifactModality.RASTER_MAP_LAYER`
  respectively ([#239](https://gitlab.heigit.org/climate-action/climatoology/-/issues/239))
- Accept arbitrary kwargs in plugin `compute` tasks to accept future optional
  arguments ([#203](https://gitlab.heigit.org/climate-action/climatoology/-/issues/203))

#### Library

- moved `ClimatoologyUserError` and `InputValidationError` to the `climatoology.base.exception`
  module ([#243](https://gitlab.heigit.org/climate-action/climatoology/-/issues/243))
- moved and renamed ([#243](https://gitlab.heigit.org/climate-action/climatoology/-/issues/243)):
    - `climatoology.utility.exception.VersionMismatchException` -> `climatoology.app.exception.VersionMismatchError`
    - `climatoology.utility.exception.InfoNotReceivedException` -> `climatoology.store.exception.InfoNotReceivedError`
- renamed `PlatformUtilityException` -> `PlatformUtilityError`
- queues are created explicitly using the plugin id, enabling multiple workers to be online and to consume from the same
  queue ([#189](https://gitlab.heigit.org/climate-action/climatoology/-/issues/189))
- worker names now include the hostname (instead of `@_`), enabling multiple workers to be online yet still
  differentiated from each other
- moved from [psycopg2 to psycopg3](https://www.psycopg.org) as db
  engine ([#222](https://gitlab.heigit.org/climate-action/climatoology/-/issues/222))
- `Info` models (pydantic and DB) where augmented with adapters to accept `semver.Version` natively
- rename plugin info object `plugin_id` to `id`
- renamed `adjust_bounds` to `generate_bounds` and accept a GeoSeries as input instead of a bounding box,
  which enables ([#200](https://gitlab.heigit.org/climate-action/climatoology/-/issues/200))
    - If the resulting bounds would have a dimension of 0, instead extend the bounds to the east/north to ensure valid
      bounds are returned.
    - Filter the returned bounds to drop any bounds that do not intersect the input geometry space.
- the different stages of the `_Artifact` are now more visible through different class names that also present the
  enrichment cycle through inheritance.
- moved columns `aoi_name`, `aoi_id` and `status` from computation
  table to lookup ([#197](https://gitlab.heigit.org/climate-action/climatoology/-/issues/197))
- the demo status of a computation-request is now marked in clearly in the lookup
  table ([#258](https://gitlab.heigit.org/climate-action/climatoology/-/issues/258))
- Renamed `PluginBaseInfo` to
  `ComputationPluginInfo` ([#225](https://gitlab.heigit.org/climate-action/climatoology/-/issues/225))
- `ComputationState`-Enum moved from `climatoology.base.event` to `climatoology.base.computation`

### Removed

#### API

- the `platform` module, which is now implemented in
  the [API Gateway](https://gitlab.heigit.org/climate-action/api-gateway)
  ([#184](https://gitlab.heigit.org/climate-action/climatoology/-/issues/184))
- `deduplicate_computations` from `CABaseSettings`, which is now available within `SenderSettings` in
  the [API Gateway](https://gitlab.heigit.org/climate-action/api-gateway)
- `MinioStorage.list_all()` function, which is replaced
  by `BackendDatabase.list_artifacts()` ([#208](https://gitlab.heigit.org/climate-action/climatoology/-/issues/208))
- the deprecated `get_info_via_task` function, which is incompatible with the (changed) custom queue configuration

#### Library

- strict checks on extra attributes in `PluginInfo` and `ComputationInfo`, which improves compatibility between plugins
  and gateway running on different versions ([#203](https://gitlab.heigit.org/climate-action/climatoology/-/issues/203))

### Fixed

#### Plugin

- the geotiff creation by correctly writing the nodata value of masked arrays

#### API

- vector layer files now contain a unique 'index'
  attribute ([#236](https://gitlab.heigit.org/climate-action/climatoology/-/issues/236))
- plugin authors order is now preserved ([#204](https://gitlab.heigit.org/climate-action/climatoology/-/issues/204))
- artifacts now have a rank attribute to assert their order is
  preserved ([#204](https://gitlab.heigit.org/climate-action/climatoology/-/issues/204))

#### Library

- the database being in an inconsistent state in the brief moments between a task finishing on the worker and the
  subsequent `on_success` or `on_failure` callbacks. This
  caused [#201](https://gitlab.heigit.org/climate-action/climatoology/-/issues/201) but also random
  test-failures.
- elements are uploaded to the object store with a more precise content
  type ([#165](https://gitlab.heigit.org/climate-action/utilities/lulc-utility/-/issues/165))

### Added

- the functionality to automatically up- and downgrade the
  database including celery tables ([#170](https://gitlab.heigit.org/climate-action/climatoology/-/issues/170))

#### Plugin

- `PluginInfo` now accepts a `demo_aoi` and `demo_input_parameters` to configure the Demo including a `name` so a
  descriptive demo name can be used ([#218](https://gitlab.heigit.org/climate-action/climatoology/-/issues/218))
- a custom logger that injects the celery task name and task id before log
  messages. Replace `logging.getLogger(__name__)` with `get_climatoology_logger(__name__)` in your
  plugin ([#153](https://gitlab.heigit.org/climate-action/climatoology/-/issues/153))
- `Info` now has the repository attribute that is automatically read from the pyproject.toml
- sources given in the plugin info are now checked for completeness and compatibility with the
  front-end ([#118](https://gitlab.heigit.org/climate-action/climatoology/-/issues/118))
- Artifacts can now have dedicated sources that are read from the central library defined during plugin info
  generation ([#202](https://gitlab.heigit.org/climate-action/climatoology/-/issues/202))
- Users can provide a custom title in the `Legend`
  object ([#217](https://gitlab.heigit.org/climate-action/climatoology/-/issues/217))
- Users can create legend data from a colormap using the `legend_data_from_colormap`
  function ([#217](https://gitlab.heigit.org/climate-action/climatoology/-/issues/217))

#### API

- retain all AOI properties that are sent with the compute
  request ([#213](https://gitlab.heigit.org/climate-action/climatoology/-/issues/213))
- a dead letter queue to store expired
  messages ([#48](https://gitlab.heigit.org/climate-action/climatoology/-/issues/48))
- `BackendDatabase` now has `list_artifacts()` to return a list of the artifacts for a
  computation ([#208](https://gitlab.heigit.org/climate-action/climatoology/-/issues/208))
- the functionality to write dedicated raster and vector files for the front-end optimised for
  display ([#216](https://gitlab.heigit.org/climate-action/climatoology/-/issues/216),
  [#102](https://gitlab.heigit.org/climate-action/climatoology/-/issues/102))
- the `info` table in the database now stores info for different plugin
  versions ([#168](https://gitlab.heigit.org/climate-action/climatoology/-/issues/168))

#### Library

- a script to locate the alembic migrations for the api gateway
- Created `PluginInfoEnriched` and `PluginInfoFinal` classes to more strictly define the stages of info with their
  required fields and correct typing ([#225](https://gitlab.heigit.org/climate-action/climatoology/-/issues/225))
    - Created `AssetsFinal` to enable correct asset typing for each plugin info stage
- CI triggers for canary builds in downstream projects
- a set of overVIEWs in the database for monitoring and
  reporting ([#187](https://gitlab.heigit.org/climate-action/climatoology/-/issues/187),
  [#215](https://gitlab.heigit.org/climate-action/climatoology/-/issues/215))

### Changes since RC3

#### Changed

- the demo status of a computation-request is now marked in clearly in the lookup
  table ([#258](https://gitlab.heigit.org/climate-action/climatoology/-/issues/258))

#### Fix

- a problem where computations with artifacts, where some had a description and others didn't,
  failed ([#260](https://gitlab.heigit.org/climate-action/climatoology/-/issues/260)).

#### Added

- a script to locate the alembic migrations for the api gateway

## [7.0.0rc3](https://gitlab.heigit.org/climate-action/climatoology/-/compare/7.0.0rc3...main)

### Fix

- utility requests now send bounding boxes (as expected by the utilities) instead of geometries, which was sent in
  versions `7.0.0-rc1` and `7.0.0-rc2`
- fix the database `list_artifact` endpoint not being able to handle unknown
  computations ([#259](https://gitlab.heigit.org/climate-action/climatoology/-/issues/259))
- `ArtifactMetadata` not creating unique
  filenames ([#256](https://gitlab.heigit.org/climate-action/climatoology/-/issues/256))
- usage view potential division by zero on the first plugin day

## [7.0.0rc2](https://gitlab.heigit.org/climate-action/climatoology/-/compare/7.0.0rc2...main)

### Changed

- Renamed `PluginBaseInfo` to
  `ComputationPluginInfo` ([#225](https://gitlab.heigit.org/climate-action/climatoology/-/issues/225))
- Removed `compose_demo_config` in favour of providing a `demo_aoi` and `demo_input_parameters` separately to the
  `PluginInfo` object
- `ComputationState`-Enum moved from `climatoology.base.event` to `climatoology.base.computation`
- All utilities now require a `base_url` instead of its parts (`host`, `port`, `path`) separately. Easy transition can
  be achieved by doing:
  `base_url=f'https://{host}:{port}{path}'`. In addition, the path should be WITHOUT trailing `/` as of HeiGIT
  convention.

### Added

- retain all AOI properties that are sent with the compute
  request ([#213](https://gitlab.heigit.org/climate-action/climatoology/-/issues/213))
- Created `PluginInfoEnriched` and `PluginInfoFinal` classes to more strictly define the stages of info with their
  required fields and correct typing ([#225](https://gitlab.heigit.org/climate-action/climatoology/-/issues/225))
    - Created `AssetsFinal` to enable correct asset typing for each plugin info stage

### Fix

- vector layer files now contain a unique 'index'
  attribute ([#236](https://gitlab.heigit.org/climate-action/climatoology/-/issues/236))
- repository url was read from a deprecated
  location ([#255](https://gitlab.heigit.org/climate-action/climatoology/-/issues/255))

### Removed

- strict checks on extra attributes in `PluginInfo` and `ComputationInfo`, which improves compatibility between plugins
  and gateway running on different versions ([#203](https://gitlab.heigit.org/climate-action/climatoology/-/issues/203))

## [7.0.0rc1](https://gitlab.heigit.org/climate-action/climatoology/-/releases/7.0.0rc1) - 2025-11-28

This release candidate contains most of the breaking changes for v7.
V7 will contain the full changelog with respect to V6.4.4.
The changelog contains subsections for changes that affect a dedicated domain.

### Changed

- the project now requires python >=3.13.5 <3.14.0

#### Plugin

- `_Info` object is renamed to `PluginInfo` and `_Artifact` object is renamed back to
  `Artifact` ([#223](https://gitlab.heigit.org/climate-action/climatoology/-/issues/223))
- moved all Artifact creation methods to a dedicated module
  `artifact_creators` ([#245](https://gitlab.heigit.org/climate-action/climatoology/-/issues/245))
- renamed functions `create_geojson_artifact` and `create_geotiff_artifact` to `create_vector_artifact` and
  `create_raster_artifact` respectively ([#239](https://gitlab.heigit.org/climate-action/climatoology/-/issues/239))
- the `Artifact` creation helper methods now bundle their common input variables into a common `ArtifactMetadata`
  object ([#240](https://gitlab.heigit.org/climate-action/climatoology/-/issues/240))
-
    - `climatoology.base.info` module is renamed to
      `climatoology.base.plugin_info` ([#223](https://gitlab.heigit.org/climate-action/climatoology/-/issues/223))
- renamed
    - `LULC` utility module to `lulc`
    - `Naturalness` utility module to `naturalness`

- `create_geojson_artifact` now requires a GeoDataFrame as input data and includes extra data columns in the artifact
  result ([#205](https://gitlab.heigit.org/climate-action/climatoology/-/issues/205))
- `create_geojson_artifact` and `create_geotiff_artifact` now accept `legend: Legend` instead
  of `legend_data: Union[ContinuousLegendData, Dict[str, Color]]` to enable users to provide a custom
  title ([#217](https://gitlab.heigit.org/climate-action/climatoology/-/issues/217))

- de-deprecated basic chart artifact creation and use plotly for it (`create_chart_artifact`)
  ([#164](https://gitlab.heigit.org/climate-action/climatoology/-/issues/164))
- `teaser` and `demo_config` are now required for the plugin info
- `generate_plugin_info` now accepts a `DemoConfig` object and includes `name` so a descriptive demo name can be
  used ([#218](https://gitlab.heigit.org/climate-action/climatoology/-/issues/218))
- the plugin info now takes in a library that can be subsetted for the info-sources (general sources of the plugin) but
  will also be reused for the artifact sources (see
  [Added](#Added)) ([#224](https://gitlab.heigit.org/climate-action/climatoology/-/issues/224))
- LULC and Naturalness utility now accept polygonal geometries instead of bboxes. This allows them to limit their
  requests and save resources ([#200](https://gitlab.heigit.org/climate-action/climatoology/-/issues/200))

#### API

- allowed PNG icons and made PNG the default for
  icons
  ([#114](https://gitlab.heigit.org/climate-action/climatoology/-/issues/114), [#179](https://gitlab.heigit.org/climate-action/climatoology/-/issues/179))
- the `_Artifact.store_id` field was removed in favour of the `_Artifact.filename` which in turn replaces
  `_Artifact.file_path`.
- The `timestamp` attribute of a computation is no longer stored in the database, in favour of directly using
  `computation_lookup.request_ts` and `celery_taskmeta.date_done` as appropriate. Accordingly, `ComputationInfo` now
  returns `request_ts` (the timestamp when the computation was requested) instead of
  `timestamp` ([#176](https://gitlab.heigit.org/climate-action/climatoology/-/issues/176))
- renamed `ArtifactModality.MAP_LAYER_GEOJSON` and`ArtifactModality.MAP_LAYER_GEOTIFF` to
  `ArtifactModality.VECTOR_MAP_LAYER` and `ArtifactModality.RASTER_MAP_LAYER`
  respectively ([#239](https://gitlab.heigit.org/climate-action/climatoology/-/issues/239))
- Accept arbitrary kwargs in plugin `compute` tasks to accept future optional
  arguments ([#203](https://gitlab.heigit.org/climate-action/climatoology/-/issues/203))

#### Library

- moved `ClimatoologyUserError` and `InputValidationError` to the `climatoology.base.exception`
  module ([#243](https://gitlab.heigit.org/climate-action/climatoology/-/issues/243))
- moved and renamed ([#243](https://gitlab.heigit.org/climate-action/climatoology/-/issues/243)):
    - `climatoology.utility.exception.VersionMismatchException` -> `climatoology.app.exception.VersionMismatchError`
    - `climatoology.utility.exception.InfoNotReceivedException` -> `climatoology.store.exception.InfoNotReceivedError`
- renamed `PlatformUtilityException` -> `PlatformUtilityError`
- queues are created explicitly using the plugin id, enabling multiple workers to be online and to consume from the same
  queue ([#189](https://gitlab.heigit.org/climate-action/climatoology/-/issues/189))
- worker names now include the hostname (instead of `@_`), enabling multiple workers to be online yet still
  differentiated from each other
- moved from [psycopg2 to psycopg3](https://www.psycopg.org) as db
  engine ([#222](https://gitlab.heigit.org/climate-action/climatoology/-/issues/222))
- `Info` models (pydantic and DB) where augmented with adapters to accept `semver.Version` natively
- rename plugin info object `plugin_id` to `id`
- renamed `adjust_bounds` to `generate_bounds` and accept a GeoSeries as input instead of a bounding box,
  which enables ([#200](https://gitlab.heigit.org/climate-action/climatoology/-/issues/200))
    - If the resulting bounds would have a dimension of 0, instead extend the bounds to the east/north to ensure valid
      bounds are returned.
    - Filter the returned bounds to drop any bounds that do not intersect the input geometry space.
- the different stages of the `_Artifact` are now more visible through different class names that also present the
  enrichment cycle through inheritance.
- moved columns `aoi_name`, `aoi_id` and `status` from computation
  table to lookup ([#197](https://gitlab.heigit.org/climate-action/climatoology/-/issues/197))

### Fix

#### Plugin

- the geotiff creation by correctly writing the nodata value of masked arrays

#### API

- plugin authors order is now preserved ([#204](https://gitlab.heigit.org/climate-action/climatoology/-/issues/204))
- artifacts now have a rank attribute to assert their order is
  preserved ([#204](https://gitlab.heigit.org/climate-action/climatoology/-/issues/204))

#### Library

- the database being in an inconsistent state in the brief moments between a task finishing on the worker and the
  subsequent `on_success` or `on_failure` callbacks. This
  caused [#201](https://gitlab.heigit.org/climate-action/climatoology/-/issues/201) but also random
  test-failures.
- elements are uploaded to the object store with a more precise content
  type ([#165](https://gitlab.heigit.org/climate-action/utilities/lulc-utility/-/issues/165))

### Removed

#### API

- the `platform` module, which is now implemented in
  the [API Gateway](https://gitlab.heigit.org/climate-action/api-gateway)
  ([#184](https://gitlab.heigit.org/climate-action/climatoology/-/issues/184))
- `deduplicate_computations` from `CABaseSettings`, which is now available within `SenderSettings` in
  the [API Gateway](https://gitlab.heigit.org/climate-action/api-gateway)
- `MinioStorage.list_all()` function, which is replaced
  by `BackendDatabase.list_artifacts()` ([#208](https://gitlab.heigit.org/climate-action/climatoology/-/issues/208))
- the deprecated `get_info_via_task` function, which is incompatible with the (changed) custom queue configuration

### Added

- the functionality to automatically up- and downgrade the
  database including celery tables ([#170](https://gitlab.heigit.org/climate-action/climatoology/-/issues/170))

#### Plugin

- a custom logger that injects the celery task name and task id before log
  messages ([#153](https://gitlab.heigit.org/climate-action/climatoology/-/issues/153))
- `Info` now has the repository attribute that is automatically read from the pyproject.toml
- sources given in the plugin info are now checked for completeness and compatibility with the
  front-end ([#118](https://gitlab.heigit.org/climate-action/climatoology/-/issues/118))
- Artifacts can now have dedicated sources that are read from the central library defined during plugin info
  generation ([#202](https://gitlab.heigit.org/climate-action/climatoology/-/issues/202))
- Users can provide a custom title in the `Legend`
  object ([#217](https://gitlab.heigit.org/climate-action/climatoology/-/issues/217))
- Users can create legend data from a colormap using the `legend_data_from_colormap`
  function ([#217](https://gitlab.heigit.org/climate-action/climatoology/-/issues/217))

#### API

- a dead letter queue to store expired
  messages ([#48](https://gitlab.heigit.org/climate-action/climatoology/-/issues/48))
- `BackendDatabase` now has `list_artifacts()` to return a list of the artifacts for a
  computation ([#208](https://gitlab.heigit.org/climate-action/climatoology/-/issues/208))
- the functionality to write dedicated raster and vector files for the front-end optimised for
  display ([#216](https://gitlab.heigit.org/climate-action/climatoology/-/issues/216),
  [#102](https://gitlab.heigit.org/climate-action/climatoology/-/issues/102))
- the `info` table in the database now stores info for different plugin
  versions ([#168](https://gitlab.heigit.org/climate-action/climatoology/-/issues/168))

#### Library

- CI triggers for canary builds in downstream projects
- a set of overVIEWs in the database for monitoring and
  reporting ([#187](https://gitlab.heigit.org/climate-action/climatoology/-/issues/187),
  [#215](https://gitlab.heigit.org/climate-action/climatoology/-/issues/215))

## [6.4.4](https://gitlab.heigit.org/climate-action/climatoology/-/releases/6.4.4) - 2025-10-08

### Changed

- make `resolution` a required input to `adjust_bounds` to ensure appropriate bounds will always be
  created ([#230](https://gitlab.heigit.org/climate-action/climatoology/-/issues/230))

### Fixed

- implementation of `adjust_bounds` to avoid recursion and instead pre-calculate the number of splits, and also to
  raise an error if the dimensions of the provided bounds are
  invalid ([#230](https://gitlab.heigit.org/climate-action/climatoology/-/issues/230))

## [6.4.3](https://gitlab.heigit.org/climate-action/climatoology/-/releases/6.4.3) - 2025-06-13

### Fixed

- add a `max_area_size` threshold to the utility for splitting bounds, to enable more refined control over processing
  limitations, as required
  by ([LULC Utility #83](https://gitlab.heigit.org/climate-action/utilities/lulc-utility/-/issues/83))

## [6.4.2](https://gitlab.heigit.org/climate-action/climatoology/-/releases/6.4.2) - 2025-06-04

### Changed

- deprecate computation state field in `ComputationInfo` and computation db
  table ([#190](https://gitlab.heigit.org/climate-action/climatoology/-/issues/190))
- switched to pytest-minio-mock to improve testability of minio
- `read_computation` is now returning the request timestamp instead of the computation
  timestamp ([#176](https://gitlab.heigit.org/climate-action/climatoology/-/issues/176)). The latter is disclosed in the
  computation message.

### Fixed

- make the AOI name and ID a request specific attribute instead of a computation attribute to allow user-defined names
  for the same AOI ([#183](https://gitlab.heigit.org/climate-action/climatoology/-/issues/183))
- make sure the icon and info are always overwritten and represent the platform
  state ([#178](https://gitlab.heigit.org/climate-action/climatoology/-/issues/178)).
- use a `NullPool` connection with our database engine to avoid intermittent database connection
  failures ([#181](https://gitlab.heigit.org/climate-action/climatoology/-/issues/181))

### Added

- store extended result information in the celery table of the backend database
- coverage reporting on tests included in CI ([194](https://gitlab.heigit.org/climate-action/climatoology/-/issues/194))

## [6.4.1](https://gitlab.heigit.org/climate-action/climatoology/-/releases/6.4.1) - 2025-05-13

### Added

- the platform now has the ability to set a Q-time for tasks as well as a time limit that overwrites the
  time limit set in the worker configuration.

## [6.4.0](https://gitlab.heigit.org/climate-action/climatoology/-/releases/6.4.0) - 2025-05-09

### Added

- computations are now stored and deduplicated for a given 'shelf life' (period of time) in the backend database in a
  searchable manner ([#154](https://gitlab.heigit.org/climate-action/climatoology/-/issues/154),
  [#110](https://gitlab.heigit.org/climate-action/climatoology/-/issues/110),
  [#157](https://gitlab.heigit.org/climate-action/climatoology/-/issues/157))
- a teaser sentence for plugins can now be specified to be displayed on hover in the
  front-end ([#162](https://gitlab.heigit.org/climate-action/climatoology/-/issues/162)).
- a user agent (application name) to the backend database connection
- a plugin state to transparently show the development state of a plugin to the
  end-user ([#163](https://gitlab.heigit.org/climate-action/climatoology/-/issues/163)).

### Changed

- allow all characters for plugin names. Yet, any non-alphabetical characters are removed from the id meaning that two
  plugins cannot have e.g. only a number in difference in the mane (e.g. plugin1 and
  plugin2) ([#169](https://gitlab.heigit.org/climate-action/climatoology/-/issues/169)).

## [6.3.1](https://gitlab.heigit.org/climate-action/climatoology/-/releases/6.3.1) - 2025-04-28

### Fixed

- the plugin initialisation now uses the correct backend-db connection string

## [6.3.0](https://gitlab.heigit.org/climate-action/climatoology/-/releases/6.3.1) - 2025-04-28

### Changed

- the plugin info is now stored in the backend database on plugin start. The `PluginInfoTask` was removed in favour of
  getting the info from the backend
  database ([#132](https://gitlab.heigit.org/climate-action/climatoology/-/issues/132))
- the per-artifact metadata files are removed as they were duplicating the content of the central metadata
  file ([#108](https://gitlab.heigit.org/climate-action/climatoology/-/issues/108)).

### Added

- the unit of measurement for the x and y-axis of the Chart2dPlot data can now be
  specified ([#94](https://gitlab.heigit.org/climate-action/climatoology/-/issues/94)).

## [6.2.0](https://gitlab.heigit.org/climate-action/climatoology/-/releases/6.2.0) - 2025-03-31

### Changed

- Removed `plugin_version` from `get_icon_url()` and storing under 'latest'
  instead ([#155](https://gitlab.heigit.org/climate-action/climatoology/-/issues/155))
- Validate input parameters in a standalone function and save full set of parameters in computation
  info ([#141](https://gitlab.heigit.org/climate-action/climatoology/-/issues/141))
- Customise error messages from input
  validation ([#128](https://gitlab.heigit.org/climate-action/climatoology/-/issues/128))
- Renamed `ComputeCommandStatus` to `ComputationState` and updated the options to use the celery state naming
- Added `resolution` to `NaturalnessWorkUnit` and as an input to `NaturalnessUtility.compute_vector`
- Edited the default `end_date` for `utility.api.TimeRange` objects to be the last calendar year

### Fixed

- Include ID field in geojson artifacts ([#140](https://gitlab.heigit.org/climate-action/climatoology/-/issues/140))
- GeoTiffs are now created with overviews ([#129](https://gitlab.heigit.org/climate-action/climatoology/-/issues/129))

### Added

- The info creation method now has two additional inputs to specify the demo parameters and demo AOI. This enables the
  platform to provide an indefinitely cached demo computation that can be provided for a quick demonstration of the
  plugins' capabilities ([#29](https://gitlab.heigit.org/climate-action/climatoology/-/issues/29)).
- A new artifact creation method for charts that accepts plotly figures as input and stores them into a json file that
  can be read by the front-end to be
  rendered ([#124](https://gitlab.heigit.org/climate-action/climatoology/-/issues/124))
- A new 'safe' artifact creation context manager which can be used to catch errors safely while generating artifacts,
  capturing the error messages in the computation info and as
  warnings ([#150](https://gitlab.heigit.org/climate-action/climatoology/-/issues/150))
- A `ClimatoologyUserError` class that plugins can use to relay failure messages to the end
  user ([#158](https://gitlab.heigit.org/climate-action/climatoology/-/issues/158))
- Record `'STARTED'` state at the start of computation tasks
- Added `expires` as an input to `get_icon_url()` to make this configurable by the API Gateway

## [6.1.2](https://gitlab.heigit.org/climate-action/climatoology/-/releases/6.1.2) - 2025-02-06

### Fixed

- Removed the trailing slash in the naturalness utility
  URLS ([#151](https://gitlab.heigit.org/climate-action/climatoology/-/issues/151))

## [6.1.1](https://gitlab.heigit.org/climate-action/climatoology/-/releases/6.1.1) - 2025-02-06

### Fixed

- Reduce the max raster size for the naturalness utility to handle SentinelHub errors
- Batch the inputs properly in Naturalness compute_vector in case multiple API requests are required
- Set the return index dtype from Naturalness compute_vector to match the input index dtype
  (Closes [#145](https://gitlab.heigit.org/climate-action/climatoology/-/issues/145))

## [6.1.0](https://gitlab.heigit.org/climate-action/climatoology/-/releases/6.1.0) - 2025-01-29

### Changed

- Operator compute tasks must return at least one artifact result

### Added

- Add naturalness utility ([#139](https://gitlab.heigit.org/climate-action/climatoology/-/issues/139))
- Updated list of acceptable colormaps for continuous
  legend ([#144](https://gitlab.heigit.org/climate-action/climatoology/-/issues/144))

## [6.0.2](https://gitlab.heigit.org/climate-action/climatoology/-/releases/6.0.2) - 2024-11-29

### Changed

- send a complete Feature over the event bus instead of separating the geometry and the properties

### Fixed

- the typing of the metadata aoi is corrected
- flush metadata content before uploading to object store

## [6.0.1](https://gitlab.heigit.org/climate-action/climatoology/-/releases/6.0.1) - 2024-11-28

### Changed

- the metadata file now only provides simplified information about the plugin, i.e. the id and the version

### Fixed

- added the aoi parameter to the metadata file written and served to and from the object
  store ([136](https://gitlab.heigit.org/climate-action/climatoology/-/issues/136))

## [6.0.0](https://gitlab.heigit.org/climate-action/climatoology/-/releases/6.0.0) - 2024-11-27

### Removed

- `RdYlGn` and `seismic` color palettes from the acceptable colormaps. The minimum and maximum colours of the palette
  were too similar.

### Changed

- the library now relies on [Celery](https://docs.celeryq.dev) for task management and
  execution ([#106](https://gitlab.heigit.org/climate-action/climatoology/-/issues/106)).
  The change was mostly API-neutral for now.
  This completely replaces the former `broker` module.
  Plugin developers can now make use of the simplified `start_plugin` method in the [
  `plugin`](climatoology/app/plugin.py) module.
  In addition, the settings for the execution were separated from the settings for the operator into a `CABaseSettings`
  that by default reads in the `.env.base` file for environment variables.


- made the `Info` object private (`_Info`) and introduced a generator method `generate_plugin_info`.
  This should be used instead of instantiating `_Info` directly
  (see [#31](https://gitlab.heigit.org/climate-action/climatoology/-/issues/31))
- operators now get two additional input variables `aoi` and `aoi_properties`.
  They replace the soft contract that was in place until now, to have these properties in the input model.
  They are now no longer allowed to be part of the input
  model
  ([#107](https://gitlab.heigit.org/climate-action/climatoology/-/issues/107),[#125](https://gitlab.heigit.org/climate-action/climatoology/-/issues/125))
- the base class for operators is now called `BaseOperator` (formerly `Operator`).
  This allows plugin devs to generically call their Operator
  `Operator` ([#71](https://gitlab.heigit.org/climate-action/climatoology/-/issues/71))
- plugin icons are now stored as static assets in the object store.
  This prevents handing around binary data as string in the `_Info`
  object ([#33](https://gitlab.heigit.org/climate-action/climatoology/-/issues/33)).
  The change also paves the way for [#29](https://gitlab.heigit.org/climate-action/climatoology/-/issues/29)


- require `purpose` and `methodology` for the plugin-info to be provided as markdown files
- write compact (geo)json instead of bloated, indented one (it's not meant to be
  human-readable)
  ([#102](https://gitlab.heigit.org/climate-action/climatoology/-/issues/102), [#76](https://gitlab.heigit.org/climate-action/climatoology/-/issues/76))
- updated and cleaned all dependencies.
  This includes breaking updates such as geopandas to v1.0.1.
  In case you use ohsome-py, make sure to update it to v0.4.0 for compatibility.

### Added

- create_geotiff_artifact can now handle masked
  arrays ([#67](https://gitlab.heigit.org/climate-action/climatoology/-/issues/67))
- `coolwarm` to acceptable colormaps
- artifacts can now be associated with 0...n tags for semantic
  grouping ([#58](https://gitlab.heigit.org/climate-action/climatoology/-/issues/58))
- introduced `Colormap` type for raster color map

### Fixed

- the geotiff artifact is now a proper Cloud Optimised Geotiff (COG)
  ([#104](https://gitlab.heigit.org/climate-action/climatoology/-/issues/104))
- error message on version mismatch when registering a new plugin.
  It now states the offending plugin library version instead of the APIs library version.
- timestamps used for reporting are now UTC ([#89](https://gitlab.heigit.org/climate-action/climatoology/-/issues/89))

## [5.2.0](https://gitlab.heigit.org/climate-action/climatoology/-/releases/5.2.0) - 2024-09-17

### Added

- function to generated pre-signed urls for artifacts in the `ObjectStore`
- option to specify the target file name, where an artifact file is fetched to via the `ObjectStore`

## [5.1.0](https://gitlab.heigit.org/climate-action/climatoology/-/releases/5.1.0) - 2024-09-09

### Fixed

- rasterio/gdal issue where the written geo-tiffs were no longer readable by the
  front-end ([#103](https://gitlab.heigit.org/climate-action/climatoology/-/issues/103))

### Added

- bikeability concern

## [5.0.0](https://gitlab.heigit.org/climate-action/climatoology/-/releases/5.0.0) - 2024-07-04

### Changed

- upgraded LULC utility to the latest response type (`LabelResponse`) for the label description endpoint (
  `get_class_legend`)

### Added

- new LULC utility fusion modes `only_corine` and `harmonized_corine`

## [4.0.1](https://gitlab.heigit.org/climate-action/climatoology/-/releases/4.0.1) - 2024-07-03

### Fixed

- artifact upload failures due to the limitations of the object store metadata when artifact filenames contained
  non-ASCII characters
- a failure of plugins to acknowledge a compute request if the compute run took more than 3 minutes by increasing the
  heartbeat timeout to 30min ([#100](https://gitlab.heigit.org/climate-action/climatoology/-/issues/100))

## [4.0.0](https://gitlab.heigit.org/climate-action/climatoology/-/releases/4.0.0) - 2024-05-21

### Changed

- `_Artifact` metadata is now written to and read from separate files in the object store circumventing the limitations
  of the object-stores metadata functionality ([#46](https://gitlab.heigit.org/climate-action/climatoology/-/issues/46))
- `Chart2dData` no longer normalises pie-chart y-values to sum to
  1 ([#73](https://gitlab.heigit.org/climate-action/climatoology/-/issues/73))

### Fixed

- Prevent compute request messages from being acknowledged twice towards the broker during computation, causing an
  error ([#69](https://gitlab.heigit.org/climate-action/climatoology/-/issues/69))

### Added

- GNU LGPLv3 License
- Computation metadata is now stored in a separate file together with the `_Artifact` files in the object store to make
  each object store computation directory information-complete
- `primary` boolean attribute to the `_Artifact` to distinguish between the main outputs of a plugin and additional
  information ([#81](https://gitlab.heigit.org/climate-action/climatoology/-/issues/81)).
- map legend information can now be stored alongside the
  geodata ([#55](https://gitlab.heigit.org/climate-action/climatoology/-/issues/55))

## [3.1.0](https://gitlab.heigit.org/climate-action/climatoology/-/releases/3.1.0) - 2024-02-27

### Fixed

- an issue where `Chart2dData` could not be created with exactly 3 or 4 data and color items

### Added

- the class description endpoint to the `LulcUtility`
- `MOBILITY_PEDESTRIAN` concern for the walkability plugin
- [ruff](https://docs.astral.sh/ruff/) formatting pre-commit
  hook ([#60](https://gitlab.heigit.org/climate-action/climatoology/-/issues/60))

---

## [3.0.3](https://gitlab.heigit.org/climate-action/climatoology/-/releases/3.0.3) - 2024-02-01

### Fixed

- an issue where the trailing `/` in the health-call on an HTTP-API (e.g. `LulcUtility`) would cause a redirect into
  no-mans-land in certain configurations

## [3.0.2](https://gitlab.heigit.org/climate-action/climatoology/-/releases/3.0.2) - 2024-01-31

### Fixed

- `Info` class containing the library version as `semver.Version` could not be serialised to JSON

## [3.0.1](https://gitlab.heigit.org/climate-action/climatoology/-/releases/3.0.1) - 2024-01-30

### Changed

- `RasterInfo` dataclass now accepts a `Tuple[R, G, B, A]` for the colormap to be directly usable with rasterio

## [3.0.0](https://gitlab.heigit.org/climate-action/climatoology/-/releases/3.0.0) - 2024-01-29

### Changed

- Versions no longer have a leading letter 'v'
- Renamed `LulcUtilityUtility` class
  to `LulcUtility` ([#8](https://gitlab.heigit.org/climate-action/climatoology/-/issues/8))
    - Renamed `root_url` variable to `path`
- Renamed `LULCWorkUnit` class to `LulcWorkUnit`
- The geojson convenience method now ignores any given index on the data as it does not contain relevant information
  that should be made available to the
  front-end ([#57](https://gitlab.heigit.org/climate-action/climatoology/-/issues/57))
- The input for the geotiff creation method is now a pydantic `RasterInfo` that holds all the related
  elements ([#64](https://gitlab.heigit.org/climate-action/climatoology/-/issues/64))

### Removed

- The code and dependencies related to the API-Gateway. It was not relevant for the function of the library and
  CA-plugin development. It now resides
  in [its own repository](https://gitlab.heigit.org/climate-action/api-gateway).
- The `Artifact`-Class is now 'hidden' and was renamed to `_Artifact`. This should prevent plugin developers from
  instantiating it directly and encourage the usage of the provided convenience
  methods. ([#12](https://gitlab.heigit.org/climate-action/climatoology/-/issues/12))

### Fixed

- a bug that prevented the usage of the convenience method for raster data with 2d
  arrays ([#56](https://gitlab.heigit.org/climate-action/climatoology/-/issues/56))
- an issue where any `ValidationError` raised by plugins was reported as being caused by wrong input. We now raise
  separate errors for issues that happen during input parsing and those that happen during
  computation ([#65](https://gitlab.heigit.org/climate-action/climatoology/-/issues/65))

### Added

- a health-check call to the API on `LulcUtility`
  initialisation ([plugin-blueprint#13](https://gitlab.heigit.org/climate-action/plugin-blueprint/-/issues/13))
- a CHANGELOG
- author information to the
  plugin `Info` ([#61](https://gitlab.heigit.org/climate-action/climatoology/-/issues/61))

---

## [v2.6.4](https://gitlab.heigit.org/climate-action/climatoology/-/releases/v2.6.4)

### Fixed

- use the pydantic BaseModel as base class for the LULC work unit and correctly serialise it

## [v2.6.3](https://gitlab.heigit.org/climate-action/climatoology/-/releases/v2.6.3)

### Changed

- use json instead of bytes for broker interaction
- return a JSON object for the correlation ID in the API gateway

### Fixed

- API gateway websocket resource leak
- broken connection to the API gateway on broker channel failure (#50)

### Added

- LULC Utility fusion mode to wrapper

## [v2.6.2](https://gitlab.heigit.org/climate-action/climatoology/-/releases/v2.6.2)

### Changed

- make Artifact description optional

### Fixed

- remove deprecated pydantic `Color` class in favour of `Color` class from the new external
  library: [Color](https://github.com/pydantic/pydantic-extra-types/blob/main/pydantic_extra_types/color.py)

## [v2.6.1](https://gitlab.heigit.org/climate-action/climatoology/-/releases/v2.6.1)

### Changed

- pie-chart values are now automatically scaled [0..1]
- compute tasks are always acknowledged

## [v2.6](https://gitlab.heigit.org/climate-action/climatoology/-/releases/v2.6)

### Removed

- the user input parameters from the `Artifact`'s metadata

### Fixed

- multiple bugs related to the handling of colors of artifacts (#40, #44, #45)
- a bug where some fields would stay empty in the artifact metadata and would prevent the uploading to the filestore

### Added

- a plugin ID derived from the plugin name but sanitised (#42, #35)

## [v2.5](https://gitlab.heigit.org/climate-action/climatoology/-/releases/v2.5)

### Added

- helper functions for `Artifact` creation

## [v2.4](https://gitlab.heigit.org/climate-action/climatoology/-/releases/v2.4)

### Changed

- documentation on how to set up the plugin and infrastructure
- The citations of plugins are now parsed as a `List[dict]` instead of a `dict`. The key: ID is already present in the
  single objects.
- updated LULC Utility wrapper to latest version of LULC Utility API

### Added

- _mitigation_, _adaption_ and _waste_ as new plugin concerns
- CI/CD

## [v2.3](https://gitlab.heigit.org/climate-action/climatoology/-/releases/v2.3)

### Changed

- we now use brokers asynchronously

### Added

- check if the library version in plugins matches the version used in the api gateway

## [v2.2] - Never happened

## [v2.1](https://gitlab.heigit.org/climate-action/climatoology/-/releases/v2.1)

### Fixed

- docker build
- plugin info method not working as expected

### Added

- an ephemeral computation location

## [v2.0](https://gitlab.heigit.org/climate-action/climatoology/-/releases/v2.0)

### Added

- API gateway functionality

---

## [v1.0](https://gitlab.heigit.org/climate-action/climatoology/-/releases/v1.0)

### Added

- first version of a plugin-based infrastructure
    - storage metadata annotation
    - plugin announcement method
- user input validation
- LULC utility wrapper