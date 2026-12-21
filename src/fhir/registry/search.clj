(ns fhir.registry.search
  "Ranked search over canonicals.

  fhir_packages.canonical holds one row per resource per package version (about two
  million rows for 170k distinct URLs). fhir_packages.canonical_search holds one row
  per canonical URL: the text of its best copy and two authority numbers taken from
  the dependency graphs. A query picks candidates by words or by URL substring and
  orders them by text relevance × authority.

  fhir_packages.canonical_concept holds the codes and displays of the copy that represents
  each CodeSystem and ValueSet, one row per concept, and canonical_search.concept_words the
  words of their displays. A query that is a code, or words of a display, also finds the
  resources that hold such a concept. The words are on the document, so that finding them reads
  one index: the concepts themselves are read only for the resources on the page.

  The table is only ever changed by `refresh!`, called from the canonicals sync job.
  A newly loaded package touches only the URLs it holds or points at; once a day
  everything is recomputed. Every change is one transaction, so a search running at
  the same time sees either the previous state or the next one, and never waits."
  (:require [pg]
            [system]
            [clojure.string :as str]))

;; ── Tuning ──────────────────────────────────────────────────────────────────

(def docs-version
  "Bump when the document or authority formula changes: the next refresh rebuilds the table."
  "1")

(def core-package-pattern
  "FHIR base packages only: not hl7.fhir.r4.id.core, hl7.fhir.r4.corexml or hl7.fhir.core."
  "^hl7\\.fhir\\.r[0-9]+b?\\.core$")

(def base-definition-boost
  "Extra weight for the definitions of resources and data types in a base package."
  3)

(def text-weights
  "ts_rank weights for {D, C, B, A}: description, description, URL tail, name and title.
  A word that only the description mentions must not let a heavily referenced resource
  outrank one that carries the word in its title."
  "{0.05, 0.05, 0.4, 1.0}")

(def url-match-score
  "Text score given to a candidate whose URL contains the query."
  0.1)

(def code-match-score
  "Text score given to a resource that holds a concept whose code is the query."
  0.3)

(def display-match-score
  "Text score given to a resource that holds a concept whose display has every word of the query.
  The resource contains the concept, it is not about it: worth about as much as a URL match."
  0.1)

(def concept-hit-limit
  "At most this many concepts whose code is the query are looked at per query."
  20000)

(def concept-count-limit
  "Matching concepts are counted for the resources on the page only, and only up to this many:
  a resource on the page may hold hundreds of thousands of concepts."
  100)

(def max-concept-words
  "At most this many distinct words of concept displays are kept per resource. The largest
  value set holds about 40 thousand; a tsvector cannot exceed one megabyte."
  50000)

(def concept-examples
  "How many matching concepts a result shows."
  3)

(def min-url-match-length
  "A shorter query is not looked for inside URLs: one or two letters occur in most of them."
  3)

(def package-decay
  "Each further result from the same package is worth this much of the previous one…"
  0.85)

(def package-decay-floor
  "…but never less than this, so a package the query is about still fills the page."
  0.4)

;; ── References between canonicals ───────────────────────────────────────────

(def ref-paths
  "Where a resource points at another canonical, by resource type (jsonpath, lax)."
  {"StructureDefinition" ["$.baseDefinition"
                          "$.differential.element[*].binding.valueSet"
                          "$.differential.element[*].type[*].profile[*]"
                          "$.differential.element[*].type[*].targetProfile[*]"]
   "ValueSet"            ["$.compose.include[*].system"
                          "$.compose.include[*].valueSet[*]"]})

(def ^:private extract-refs-sql
  (str "
insert into fhir_packages.canonical_ref (src_package, src_version, dst_url)
select distinct c.package_name, c.package_version, split_part(t.dst #>> '{}', '|', 1)
from fhir_packages.canonical c
cross join lateral ("
       (->> (for [[rt paths] ref-paths, path paths]
              (str "select * from jsonb_path_query(c.resource, 'lax " path "') where c.\"resourceType\" = '" rt "'"))
            (str/join "\n  union all "))
       ") t(dst)
where c.package_name = ? and c.package_version = ?
  and c.\"resourceType\" in (" (->> (keys ref-paths) (map #(str "'" % "'")) (str/join ", ")) ")
  and jsonb_typeof(t.dst) = 'string'
  and split_part(t.dst #>> '{}', '|', 1) <> ''
  and split_part(t.dst #>> '{}', '|', 1) is distinct from c.url
on conflict do nothing"))

(def ^:private dirty "fhir_packages.canonical_search_dirty")

(defn extract-refs!
  "Replaces the outgoing references of one package version and marks it as done.
  Every URL the package holds or points at, before or after, is queued for the next document update."
  [context package-name package-version]
  (pg/with-transaction context
    (let [queue-refs (str "insert into " dirty " (url) select dst_url from fhir_packages.canonical_ref
                           where src_package = ? and src_version = ? on conflict do nothing")]
      (pg/execute! context {:sql [queue-refs package-name package-version]})
      (pg/execute! context {:sql ["delete from fhir_packages.canonical_ref where src_package = ? and src_version = ?" package-name package-version]})
      (pg/execute! context {:sql [extract-refs-sql package-name package-version]})
      (pg/execute! context {:sql [queue-refs package-name package-version]})
      (pg/execute! context {:sql [(str "insert into " dirty " (url) select distinct url from fhir_packages.canonical
                                        where package_name = ? and package_version = ? and url is not null and url <> ''
                                        on conflict do nothing")
                                  package-name package-version]})
      (pg/execute! context {:sql ["insert into fhir_packages.canonical_ref_package (package_name, package_version) values (?, ?) on conflict do nothing" package-name package-version]}))))

(defn package-loaded!
  "Call after the canonicals of a package version were (re)loaded. Its references are extracted
  again on the next refresh, and the documents this version represented are queued: their copy
  got a new id, or is gone."
  [context package-name package-version]
  (pg/execute! context {:sql ["delete from fhir_packages.canonical_ref_package where package_name = ? and package_version = ?" package-name package-version]})
  (pg/execute! context {:sql [(str "insert into " dirty " (url) select url from fhir_packages.canonical_search
                                    where package_name = ? and package_version = ? on conflict do nothing")
                              package-name package-version]}))

(defn pending-packages
  "Package versions that have canonicals but whose references are not extracted yet."
  [context]
  (pg/execute! context {:sql "
select c.package_name, c.package_version
from (select distinct package_name, package_version from fhir_packages.canonical
      where package_name is not null and package_version is not null) c
where not exists (select 1 from fhir_packages.canonical_ref_package p
                  where p.package_name = c.package_name and p.package_version = c.package_version)
order by 1, 2"}))

;; ── Documents ───────────────────────────────────────────────────────────────

(def ^:private doc-columns
  ["canonical_id" "\"resourceType\"" "name" "title" "description" "version" "package_name" "package_version"
   "copies" "packages" "core" "base_definition" "pkg_dependents" "in_pkgs" "authority" "tsv"])

(def ^:private split-camel "'([a-z0-9])([A-Z])', '\\1 \\2', 'g'")

(defn- docs-sql
  "The statement that writes documents: for every URL, or only for the queued ones."
  [scope]
  (str "
with dep as (
  select destination_name as name, count(distinct source_name) as n
  from fhir_packages.package_dependency
  where source_name <> destination_name
  group by 1),
top as (select coalesce(max(n), 0) as n from dep),
-- every copy of every URL, with what decides which copy represents it
cp as (
  select c.id, c.url, c.\"resourceType\", c.kind, c.package_name, c.package_version,
         coalesce(d.n, 0) as dependents,
         coalesce(c.package_name ~ '" core-package-pattern "', false) as core,
         coalesce(c.package_version !~ '-', false) as is_release,
         (regexp_match(c.package_version, '^([0-9]+)[.]([0-9]+)[.]([0-9]+)'))::numeric[] as semver
  from fhir_packages.canonical c
  left join dep d on d.name = c.package_name
  where c.url is not null and c.url <> ''" (when (= :queued scope) (str " and c.url in (select url from " dirty ")")) "),
agg as (
  select url, count(*) as copies, count(distinct package_name) as packages,
         max(dependents) as pkg_dependents, bool_or(core) as core
  from cp group by url),
-- the copy shown for a URL: base package first, then a release, then the most depended-on package, then the newest
best as (
  select distinct on (url) *
  from cp
  order by url, core desc, is_release desc, dependents desc, semver desc nulls last, package_version desc, id),
-- packages that point at a URL without holding a copy of it themselves
refs as (
  select r.dst_url as url, count(distinct r.src_package) as in_pkgs
  from fhir_packages.canonical_ref r
  where " (when (= :queued scope) (str "r.dst_url in (select url from " dirty ") and ")) "
        not exists (select 1 from cp c where c.url = r.dst_url and c.package_name = r.src_package)
  group by 1),
doc as (
  select b.url, b.id as canonical_id, b.\"resourceType\", k.name, k.title, k.description, k.version,
         b.package_name, b.package_version, a.copies, a.packages, a.core,
         case when a.core and b.\"resourceType\" = 'StructureDefinition'
                   and b.kind in ('resource', 'complex-type', 'primitive-type')
              then coalesce(k.resource->>'derivation' = 'specialization', false)
              else false end as base_definition,
         a.pkg_dependents, coalesce(r.in_pkgs, 0) as in_pkgs, top.n as top_dependents,
         setweight(to_tsvector('english', coalesce(k.name, '') || ' ' || regexp_replace(coalesce(k.name, ''), " split-camel ")), 'A')
         || setweight(to_tsvector('english', coalesce(k.title, '')), 'A')
         || setweight(to_tsvector('english', regexp_replace(regexp_replace(regexp_replace(b.url, '^.*/', ''), " split-camel "), '[^A-Za-z0-9]+', ' ', 'g')), 'B')
         || setweight(to_tsvector('english', left(coalesce(k.description, ''), 20000)), 'C') as tsv
  from best b
  join agg a on a.url = b.url
  join fhir_packages.canonical k on k.id = b.id
  left join refs r on r.url = b.url
  cross join top)
insert into fhir_packages.canonical_search as s (url, " (str/join ", " doc-columns) ")
select url, canonical_id, \"resourceType\", name, title, description, version, package_name, package_version,
       copies, packages, core, base_definition, pkg_dependents, in_pkgs,
       ((1 + ln(1 + in_pkgs))
        * (1 + ln(1 + case when core then greatest(top_dependents, pkg_dependents) else pkg_dependents end))
        * case when base_definition then " base-definition-boost " else 1 end)::real,
       tsv
from doc
on conflict (url) do update set " (->> doc-columns (map #(str % " = excluded." %)) (str/join ", ")) "
where (" (->> doc-columns (map #(str "s." %)) (str/join ", ")) ")
      is distinct from (" (->> doc-columns (map #(str "excluded." %)) (str/join ", ")) ")"))

(def ^:private full-docs-sql (docs-sql :all))
(def ^:private queued-docs-sql (docs-sql :queued))

(defn- set-meta! [context id value]
  (pg/execute! context {:sql ["
insert into fhir_packages.canonical_search_meta (id, value) values (?, ?)
on conflict (id) do update set value = excluded.value" id (str value)]}))

(defn- get-meta [context id]
  (:value (first (pg/execute! context {:sql ["select value from fhir_packages.canonical_search_meta where id = ?" id]}))))

(defn rebuild-docs!
  "Recomputes every document from canonical, canonical_ref and package_dependency.
  One transaction: readers keep seeing the previous rows until it commits. Rows that did not change are not rewritten."
  [context]
  (pg/with-transaction context
    (pg/execute! context {:sql full-docs-sql})
    (pg/execute! context {:sql "
delete from fhir_packages.canonical_search s
where not exists (select 1 from fhir_packages.canonical c where c.url = s.url)"})
    (pg/execute! context {:sql (str "delete from " dirty)})
    (set-meta! context "docs-version" docs-version)
    (set-meta! context "rebuilt-at" (System/currentTimeMillis))))

(defn update-queued-docs!
  "Recomputes only the queued documents, removes those whose URL no longer exists, and empties the queue."
  [context]
  (pg/with-transaction context
    (pg/execute! context {:sql queued-docs-sql})
    (pg/execute! context {:sql (str "
delete from fhir_packages.canonical_search s
using " dirty " d
where d.url = s.url
  and not exists (select 1 from fhir_packages.canonical c where c.url = s.url)")})
    (pg/execute! context {:sql (str "delete from " dirty)})))

(defn built-version [context]
  (get-meta context "docs-version"))

(defn ready?
  "True once the search table has been filled at least once."
  [context]
  (boolean (seq (pg/execute! context {:sql "select 1 as one from fhir_packages.canonical_search limit 1"}))))

;; ── Concepts ────────────────────────────────────────────────────────────────

(def max-code-length 200)
(def max-display-length 500)
(def concept-batch-size 500)

(defn- concept-words-sql
  "Selects (doc_id, words) from `concepts`, a query of (doc_id, display): the distinct words of
  the displays of each resource. Words, not text: a resource with a hundred thousand concepts
  repeats the same few thousand words."
  [concepts]
  (str "
  select t.doc_id, array_to_tsvector((array_agg(distinct w.lexeme))[1:" max-concept-words "]) as words
  from (" concepts ") t(doc_id, display)
  cross join lateral unnest(tsvector_to_array(to_tsvector('english', t.display))) as w(lexeme)
  group by t.doc_id"))

(def ^:private sync-concepts-sql
  "Takes a batch of CodeSystem and ValueSet documents whose concepts were not read from their
  current copy, and replaces their concepts and the words of their displays. One statement,
  so one snapshot: the delete does not see what the insert adds."
  (str "
with batch as (
  select s.id, s.url, s.canonical_id, s.\"resourceType\" as rt
  from fhir_packages.canonical_search s
  where s.\"resourceType\" in ('CodeSystem', 'ValueSet') and s.concepts_of is distinct from s.canonical_id
  order by s.id
  limit ?
  -- two runs at once take different documents instead of reading the same ones twice
  for update of s skip locked),
-- the system of a code system's own concepts, worked out once per resource: an expression over
-- k.resource inside the lateral below would unpack the whole resource again for every concept
src as materialized (
  select b.id, b.rt, k.id as canonical_id,
         coalesce(nullif(split_part(k.resource->>'supplements', '|', 1), ''), b.url) as own_system
  from batch b
  join fhir_packages.canonical k on k.id = b.canonical_id),
del as (
  delete from fhir_packages.canonical_concept c using batch b where c.doc_id = b.id returning 1),
ins as (
  insert into fhir_packages.canonical_concept (doc_id, system, code, display)
  select distinct on (b.id, t.system, t.code) b.id, t.system, t.code, left(t.display, " max-display-length ")
  from src b
  join fhir_packages.canonical k on k.id = b.canonical_id
  cross join lateral (
    -- CodeSystem.concept at any depth; a supplement describes the codes of another system
    select b.own_system as system, c->>'code' as code, c->>'display' as display
    from jsonb_path_query(k.resource, 'strict $.**.concept[*]', '{}', true) c
    where b.rt = 'CodeSystem'
    union all
    select inc->>'system', c->>'code', c->>'display'
    from jsonb_path_query(k.resource, 'lax $.compose.include[*]') inc,
         jsonb_path_query(inc, 'lax $.concept[*]') c
    where b.rt = 'ValueSet'
    union all
    select c->>'system', c->>'code', c->>'display'
    from jsonb_path_query(k.resource, 'strict $.expansion.**.contains[*]', '{}', true) c
    where b.rt = 'ValueSet'
  ) t
  where t.code is not null and t.code <> '' and length(t.code) <= " max-code-length "
  order by b.id, t.system, t.code, (t.display is null), t.display
  returning doc_id, display),
words as (" (concept-words-sql "select doc_id, display from ins") "),
upd as (
  update fhir_packages.canonical_search s
  set concepts_of = b.canonical_id, concept_words = coalesce(w.words, ''::tsvector)
  from batch b left join words w on w.doc_id = b.id
  where s.id = b.id
  returning 1)
select (select count(*) from upd) as docs, (select count(*) from ins) as concepts"))

(defn sync-concepts!
  "Reads the concepts of every CodeSystem and ValueSet document whose copy changed since they were
  last read. Works in batches, each its own transaction: search keeps answering, and a restart
  continues where it stopped. Nothing to do costs one lookup in a partial index.
  Returns {:docs n :concepts n}."
  [context]
  (loop [docs 0 concepts 0]
    (let [r (first (pg/execute! context {:sql [sync-concepts-sql concept-batch-size]}))]
      (if (pos? (:docs r))
        (recur (+ docs (:docs r)) (+ concepts (:concepts r)))
        {:docs docs :concepts concepts}))))

(def ^:private fill-concept-words-sql
  "Takes a batch of documents whose concepts were read before their words were kept, and
  works the words out from the concepts already stored."
  (str "
with batch as (
  select s.id
  from fhir_packages.canonical_search s
  where s.\"resourceType\" in ('CodeSystem', 'ValueSet') and s.concept_words is null
    and s.concepts_of is not distinct from s.canonical_id
  order by s.id
  limit ?
  for update of s skip locked),
words as (" (concept-words-sql "select c.doc_id, c.display from fhir_packages.canonical_concept c join batch b on b.id = c.doc_id") "),
upd as (
  update fhir_packages.canonical_search s set concept_words = coalesce(w.words, ''::tsvector)
  from batch b left join words w on w.doc_id = b.id
  where s.id = b.id
  returning 1)
select count(*) as docs from upd"))

(defn fill-concept-words!
  "Gives the words of their displays to the documents whose concepts were read before the words
  were kept. Batches, each its own transaction, as in `sync-concepts!`. Returns the number of documents."
  [context]
  (loop [docs 0]
    (let [n (:docs (first (pg/execute! context {:sql [fill-concept-words-sql concept-batch-size]})))]
      (if (pos? n) (recur (+ docs n)) docs))))

;; ── Keeping it current ──────────────────────────────────────────────────────

(def full-rebuild-every-ms
  "A package that gains a dependent changes the weight of everything it holds. That is not
  worth chasing per package: the periodic full rebuild picks it up."
  (* 24 60 60 1000))

(defn- full-rebuild-due? [context]
  (or (not= docs-version (built-version context))
      (let [at (some-> (get-meta context "rebuilt-at") parse-long)]
        (or (nil? at) (> (- (System/currentTimeMillis) at) full-rebuild-every-ms)))))

(defn refresh!
  "Extracts the references of package versions loaded since the last run and brings the documents
  up to date: only the affected ones, or all of them when a full rebuild is due.
  Then reads the concepts of the code systems and value sets whose document changed.
  Returns {:packages n :rebuilt :full | :queued | false :concept-docs n}. Cheap when there is nothing to do."
  [context]
  (let [quiet   (system/ctx-set-log-level context :error)
        pending (pending-packages quiet)]
    (doseq [{:keys [package_name package_version]} pending]
      (extract-refs! quiet package_name package_version))
    (let [queued?  (seq (pg/execute! quiet {:sql (str "select 1 as one from " dirty " limit 1")}))
          rebuilt  (cond (full-rebuild-due? quiet) :full
                         queued?                   :queued
                         :else                     false)]
      (when rebuilt
        (system/info context ::refresh (str (count pending) " package versions loaded, " (name rebuilt) " document update")))
      (case rebuilt
        :full   (rebuild-docs! quiet)
        :queued (update-queued-docs! quiet)
        nil)
      (let [synced (sync-concepts! quiet)
            filled (fill-concept-words! quiet)]
        (when (pos? (:docs synced))
          (system/info context ::concepts (str (:concepts synced) " concepts read from " (:docs synced) " resources")))
        (when (pos? filled)
          (system/info context ::concept-words (str "concept words worked out for " filled " resources")))
        {:packages (count pending) :rebuilt rebuilt :concept-docs (:docs synced)}))))

;; ── Query ───────────────────────────────────────────────────────────────────

(defn like-pattern
  "\"us core\" -> \"%us%core%\"; LIKE wildcards in the query are taken literally."
  [q]
  (str "%" (-> (str/trim q)
               (str/replace #"([\\%_])" "\\\\$1")
               (str/replace #"\s+" "%"))
       "%"))

(def ^:private result-columns
  "s.url, s.canonical_id as id, s.\"resourceType\", s.name, s.title, s.description, s.version, s.package_name, s.package_version, s.packages, s.copies, s.authority")

(def ^:private concept-json "jsonb_build_object('system', c.system, 'code', c.code, 'display', c.display)")

(def ^:private search-sql
  (str "
with q as (select plainto_tsquery('english', ?) as words, lower(?) as code, ?::text as pattern),
-- resources that hold a concept whose code is the query
code_hit as (
  select array(select distinct c.doc_id
               from (select c.doc_id from fhir_packages.canonical_concept c, q
                     where lower(c.code) = q.code
                     limit " concept-hit-limit ") c) as ids),
-- by words of the name, title, URL and description, or of a concept display; by URL substring; by code.
-- Only what the ranking needs: the rest is read for the resources on the page.
cand as (
  select s.id as doc_id, s.url, s.package_name, s.authority,
         case when s.tsv @@ q.words then ts_rank_cd('" text-weights "', s.tsv, q.words, 1) else 0 end as text_rank,
         coalesce(s.url ilike q.pattern, false) as url_hit,
         s.id = any((select ids from code_hit)::bigint[]) as code_hit,
         coalesce(s.concept_words @@ q.words, false) as display_hit
  from fhir_packages.canonical_search s, q
  where (s.tsv @@ q.words or s.concept_words @@ q.words or s.url ilike q.pattern
         or s.id = any((select ids from code_hit)::bigint[]))
    and (?::text is null or s.\"resourceType\" = ?)),
scored as (
  select *, (text_rank
             + case when url_hit then " url-match-score " else 0 end
             + case when code_hit then " code-match-score " when display_hit then " display-match-score " else 0 end)
            * authority as score
  from cand),
ranked as (
  select *, row_number() over (partition by package_name order by score desc, url) as package_rank
  from scored),
page as (
  select *, count(*) over () as total,
         score * greatest(" package-decay-floor ", power(" package-decay ", package_rank - 1)) as rank_score
  from ranked
  order by rank_score desc, url
  limit ? offset ?)
select " result-columns ",
       p.doc_id, p.text_rank, p.url_hit, p.code_hit, p.display_hit, p.score, p.package_rank, p.total, p.rank_score,
       coalesce(m.concept_hits, 0) as concept_hits, to_jsonb(m.concepts) as concepts
from page p
join fhir_packages.canonical_search s on s.id = p.doc_id
cross join q
-- the concepts that matched are read for the resources on this page only
left join lateral (
  select least(count(*), " concept-count-limit ") as concept_hits,
         (array_agg(x.concept order by x.by_code desc))[1:" concept-examples "] as concepts
  from ((select true as by_code, " concept-json " as concept
         from fhir_packages.canonical_concept c
         where p.code_hit and c.doc_id = p.doc_id and lower(c.code) = q.code
         limit " concept-count-limit ")
        union all
        (select false, " concept-json "
         from fhir_packages.canonical_concept c
         where p.display_hit and c.doc_id = p.doc_id
           and to_tsvector('english', c.display) @@ q.words and lower(c.code) <> q.code
         limit " concept-count-limit ")) x
  having count(*) > 0) m on true
order by p.rank_score desc, p.url"))

(def ^:private browse-sql
  (str "
select " result-columns ", s.authority as rank_score,
       (select count(*) from fhir_packages.canonical_search c where (?::text is null or c.\"resourceType\" = ?)) as total
from fhir_packages.canonical_search s
where (?::text is null or s.\"resourceType\" = ?)
order by s.authority desc, s.url
limit ? offset ?"))

(defn search
  "One page of distinct canonical URLs, best first. Without a query: the most authoritative ones.
  Each row carries :total, the number of URLs that match, and :rank_score, the number it is ordered by.
  A row found through its concepts also carries :concept_hits, how many of them matched, counted up to
  `concept-count-limit`, and :concepts, a few of those."
  [context {:keys [q resource-type limit offset] :or {limit 100 offset 0}}]
  (let [rt (when-not (str/blank? resource-type) resource-type)]
    (if (str/blank? q)
      (pg/execute! context {:sql [browse-sql rt rt rt rt limit offset]})
      (let [q       (str/trim q)
            pattern (when (>= (count q) min-url-match-length) (like-pattern q))]
        (pg/execute! context {:sql [search-sql q q pattern rt rt limit offset]})))))
