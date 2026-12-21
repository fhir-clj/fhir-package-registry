-- fhir_packages_canonical_search_concept_words
-- The words of the concept displays of a code system or value set, kept on its document:
-- a query finds them through one index on canonical_search instead of reading canonical_concept.
-- In production build the indexes by hand first with CREATE INDEX CONCURRENTLY and record this
-- migration in public._migrations: a build that waits for the refresh job outlives the liveness probe.
--$up
alter table fhir_packages.canonical_search add column if not exists concept_words tsvector
--$
create index concurrently if not exists canonical_search_concept_words_idx
on fhir_packages.canonical_search using gin (concept_words)
--$
-- documents whose concepts were read before concept_words existed
create index concurrently if not exists canonical_search_concept_words_pending_idx
on fhir_packages.canonical_search (id)
where "resourceType" in ('CodeSystem', 'ValueSet') and concept_words is null
--$down
-- Rollback is manual on purpose: the migration runner executes this section
-- whenever any up statement fails, and dropping these indexes on a failed
-- start would undo indexes built by hand.
