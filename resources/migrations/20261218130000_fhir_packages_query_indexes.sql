-- fhir_packages_query_indexes
-- Indexes for the hottest read queries (see pg_stat_statements, 2026-12).
-- On large databases build these by hand first with CREATE INDEX CONCURRENTLY
-- and record this migration in public._migrations: run at app start, a long
-- build outlives the liveness probe. VACUUM is left out for the same reason.
--$up
-- Other Versions tab: where url = ? order by version, package_name desc, id
CREATE INDEX CONCURRENTLY IF NOT EXISTS canonical_url_versions_idx
ON fhir_packages.canonical (url, version, package_name DESC, id)
INCLUDE (package_version)
--$
-- Canonicals tab of a package version: order by "resourceType", _filename, id limit ? offset ?
CREATE INDEX CONCURRENTLY IF NOT EXISTS canonical_package_type_files_idx
ON fhir_packages.canonical (package_name, package_version, "resourceType", _filename, id)
INCLUDE (url, version)
--$
CREATE INDEX CONCURRENTLY IF NOT EXISTS package_dependency_source_idx
ON fhir_packages.package_dependency (source_name, source_version)
--$
-- Dependant tab groups by source_name
CREATE INDEX CONCURRENTLY IF NOT EXISTS package_dependency_destination_idx
ON fhir_packages.package_dependency (destination_name, destination_version, source_name)
INCLUDE (source_version)
--$
CREATE INDEX CONCURRENTLY IF NOT EXISTS package_name_version_idx
ON fhir_packages.package (name, version)
--$
CREATE INDEX CONCURRENTLY IF NOT EXISTS import_lsn_idx
ON fhir_packages.import (lsn)
--$
CREATE INDEX CONCURRENTLY IF NOT EXISTS import_unloaded_lsn_idx
ON fhir_packages.import (lsn) WHERE NOT resources_loaded
--$
-- Keep the visibility map fresh so the covering indexes stay index-only
ALTER TABLE fhir_packages.canonical SET (
  autovacuum_vacuum_insert_scale_factor = 0.005,
  autovacuum_vacuum_scale_factor = 0.005,
  autovacuum_analyze_scale_factor = 0.01)
--$
-- Created by hand in production, replaced by canonical_url_versions_idx
DROP INDEX CONCURRENTLY IF EXISTS fhir_packages.canonical_url_version_package_name
--$down
-- Rollback is manual on purpose: the migration runner executes this section
-- whenever any up statement fails, and dropping these indexes on a failed
-- start would undo indexes built by hand.
