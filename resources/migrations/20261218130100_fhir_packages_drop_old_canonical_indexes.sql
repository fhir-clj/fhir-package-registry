-- fhir_packages_drop_old_canonical_indexes
-- Their prefixes are covered by canonical_url_versions_idx (url) and
-- canonical_package_type_files_idx (package_name, package_version).
--$up
DROP INDEX CONCURRENTLY IF EXISTS fhir_packages.canonical_exact_url_idx
--$
DROP INDEX CONCURRENTLY IF EXISTS fhir_packages.canonical_package_idx
--$down
-- Rollback is manual on purpose: the migration runner executes this section
-- whenever any up statement fails.
