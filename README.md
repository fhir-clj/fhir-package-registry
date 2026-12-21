# FHIR Package registry implementation

**[get-ig.org](https://get-ig.org)** is an npm-compatible FHIR package registry with search over
every canonical resource, built and maintained by [Health Samurai](https://www.health-samurai.io/),
the team behind the [Aidbox](https://www.health-samurai.io/fhir-server) FHIR server.

This is a FHIR Package Registry implementation, which is extremely scalable and fast.
And by serving most of the API from GCP bucket, it is able to handle a large number of requests.

It is heavily based on GCP bucket, delegating most of the serving API 
to the bucket for performance reasons.

Bucket has the following layout:

* `-/` - contains package archives in format `<package_name>-<version>.tgz`,
  this is a "source of truth" for packages.
* `pkgs/<package_name>` - contains project files in JSON format,
  this is a "view" on top of the packages.
* `rs/<package_name>-<version>.ndjson.gz` - contains canonical resources from packages 
   in NDJSON format.
* `pkgs.ndjson.gz` - contains all packages in NDJSON format.
* `feed.ndjson.gz` - contains the last 1000 loaded packages, each package has an `lsn` field
   which is incremented on each package load. If you want to consume a change stream,
   remember the last lsn from `feed.ndjson.gz` and read from `pkgs.ndjson.gz` starting from that lsn.
 
## Architecture

There are two main components:

* storage - which manage packages in GCP bucket and all the metadata
* server -  which serve the search and UI from metadata indexed in PostgreSQL database

### Storage

Storage has a several jobs:

* sync packages from FHIR packages2 registry into `-/` directory
* indexing job, which update `pkgs/`, `rs/` directories and `pkgs.ndjson.gz` with `feed.ndjson.gz`
* job which consumes `feed.ndjson.gz` and update PostgreSQL database

### Server

Provides lookup API for packages and UI pages for each package and its versions.
As well canonicals lookup and some analytics pages.

#### Search canonicals

`GET /-/v1/canonicals/search` returns canonical resources as JSON, one result per canonical URL,
best first. Results are ordered by how well the name, title and description match the words of
the query, multiplied by how much other packages depend on the resource. Code systems and value
sets are also found by what they hold: a query that is a code (`8480-6`) or words of a concept
display (`myocardial infarction`).

| Parameter | |
|---|---|
| `q` | words from the name, title or description, part of the URL, a code, or words of a concept display. Without it the most depended-on resources are listed |
| `resource-type` | e.g. `ValueSet` |
| `limit` | results a page: 20 by default, 100 at most |
| `page` | starts at 1 |

```
curl -s 'https://<registry-host>/-/v1/canonicals/search?q=blood+pressure&limit=1' | jq
```

```json
{
  "query": "blood pressure",
  "total": 361,
  "page": 1,
  "limit": 1,
  "results": [
    {
      "url": "http://hl7.org/fhir/us/core/StructureDefinition/us-core-blood-pressure",
      "resourceType": "StructureDefinition",
      "name": "USCoreBloodPressureProfile",
      "title": "US Core Blood Pressure Profile",
      "description": "US Core Blood Pressure Profile inherits from the US Core Vital Signs Profile. …",
      "version": "9.0.0",
      "package": { "name": "hl7.fhir.us.core", "version": "9.0.0" },
      "packages": 3,
      "copies": 35,
      "score": 17.48,
      "id": "71d868b6-7d6d-482d-a517-54f839cc627a",
      "links": {
        "resource": "/canonicals/71d868b6-7d6d-482d-a517-54f839cc627a?_format=json",
        "copies": "/canonicals?url=http%3A%2F%2Fhl7.org%2Ffhir%2Fus%2Fcore%2FStructureDefinition%2Fus-core-blood-pressure&_format=json"
      }
    }
  ]
}
```

A result found through its concepts says which ones matched:

```json
"concepts": {
  "matched": 1,
  "examples": [
    { "system": "http://loinc.org", "code": "8480-6", "display": "Systolic blood pressure" }
  ]
}
```

`matched` is how many concepts of the resource matched, counted up to 100, `examples` the first three of them.
Concepts are read from the copy named in `package`, not from every version of the resource.

`package` is the copy that represents the URL; `packages` and `copies` say in how many packages
and package versions the URL is published. `score` is what the results are ordered by; it is only
comparable within one response. `id` changes when the package is re-imported, so keep the `url`,
not the `id`. `links.resource` is the full resource, `links.copies` every copy of it. To look up a known URL or version use `/canonicals?url=…&version=…&_format=json`.
While the search index is being built for the first time the endpoint answers `503`.

## Usage

Get all packages:

```
curl -s https://fs.get-ig.org/pkgs.ndjson.gz | gunzip | jq
```

Get package json for all versions:
```
curl -s https://fs.get-ig.org/pkgs/<package_name> |  jq
```

Working with npm:

```
npm info    --registry https://fs.get-ig.org/pkgs hl7.fhir.us.core
npm install --registry https://fs.get-ig.org/pkgs hl7.fhir.us.core
npm install --registry https://fs.get-ig.org/pkgs hl7.fhir.us.core@8.0.0-ballot

# or
export NPM_CONFIG_REGISTRY=https://fs.get-ig.org/pkgs

npm info    hl7.fhir.us.core
npm install hl7.fhir.us.core
npm install hl7.fhir.us.core@8.0.0-ballot
```

Get canonical resources for a package version:
```
curl -s https://fs.get-ig.org/rs/<package_name>-<version>.ndjson.gz | gunzip | jq
```

Get feed - last 1000 loaded packages:

```
curl -s https://fs.get-ig.org/feed.ndjson.gz | gunzip | jq
```

## TODO

* handle search (probably using load balancer) - test with `npm search`
* support upload new package
* support upload from simplifier
