-- fhir_packages_canonical_search
--$up
create table fhir_packages.canonical_ref (
  src_package text not null,
  src_version text not null,
  dst_url text not null,
  primary key (src_package, src_version, dst_url)
)
--$
create index canonical_ref_dst_idx on fhir_packages.canonical_ref (dst_url)
--$
create table fhir_packages.canonical_ref_package (
  package_name text not null,
  package_version text not null,
  primary key (package_name, package_version)
)
--$
create table fhir_packages.canonical_search (
  url text primary key,
  canonical_id text not null,
  "resourceType" text,
  name text,
  title text,
  description text,
  version text,
  package_name text,
  package_version text,
  copies integer not null default 1,
  packages integer not null default 1,
  core boolean not null default false,
  base_definition boolean not null default false,
  pkg_dependents integer not null default 0,
  in_pkgs integer not null default 0,
  authority real not null default 1,
  tsv tsvector
)
--$
create index canonical_search_tsv_idx on fhir_packages.canonical_search using gin (tsv)
--$
create index canonical_search_url_trgm_idx on fhir_packages.canonical_search using gin (url gin_trgm_ops)
--$
create index canonical_search_browse_idx on fhir_packages.canonical_search (authority desc, url)
--$
create table fhir_packages.canonical_search_meta (
  id text primary key,
  value text
)
--$
create table fhir_packages.canonical_search_dirty (
  url text primary key
)
--$down
drop table if exists fhir_packages.canonical_search_dirty
--$
drop table if exists fhir_packages.canonical_search_meta
--$
drop table if exists fhir_packages.canonical_search
--$
drop table if exists fhir_packages.canonical_ref_package
--$
drop table if exists fhir_packages.canonical_ref
--$
