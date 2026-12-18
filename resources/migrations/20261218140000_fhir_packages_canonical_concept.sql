-- fhir_packages_canonical_concept
--$up
alter table fhir_packages.canonical_search add column id bigint generated always as identity
--$
alter table fhir_packages.canonical_search add column concepts_of text
--$
create unique index canonical_search_id_idx on fhir_packages.canonical_search (id)
--$
create index canonical_search_concepts_pending_idx on fhir_packages.canonical_search (id)
  where "resourceType" in ('CodeSystem', 'ValueSet') and concepts_of is distinct from canonical_id
--$
create table fhir_packages.canonical_concept (
  doc_id bigint not null references fhir_packages.canonical_search (id) on delete cascade,
  system text,
  code text not null,
  display text
)
--$
create index canonical_concept_doc_idx on fhir_packages.canonical_concept (doc_id)
--$
create index canonical_concept_code_idx on fhir_packages.canonical_concept (lower(code))
--$
create index canonical_concept_display_idx on fhir_packages.canonical_concept using gin (to_tsvector('english', display))
--$down
drop table if exists fhir_packages.canonical_concept
--$
drop index if exists fhir_packages.canonical_search_concepts_pending_idx
--$
drop index if exists fhir_packages.canonical_search_id_idx
--$
alter table fhir_packages.canonical_search drop column if exists concepts_of
--$
alter table fhir_packages.canonical_search drop column if exists id
