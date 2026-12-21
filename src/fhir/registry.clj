(ns fhir.registry
  (:require
   [system]
   [http]
   [pg]
   [pg.repo]
   [pg.docker :as pgd]
   [cheshire.core]
   [uui]
   [uui.heroicons :as ico]
   [fhir.registry.ui :as ui]
   [fhir.registry.response]
   [clojure.java.io :as io]
   [clojure.string :as str]
   [clojure.set]
   [ring.middleware.multipart-params :as multipart]
   [ring.middleware.content-type]
   [ring.util.response]
   [clojure.walk]
   [fhir.registry.gcs :as gcs]
   [fhir.registry.legacy]
   [org.httpkit.client]
   [fhir.registry.semver :as semver]
   [fhir.registry.ndjson :as ndjson]
   [fhir.registry.index]
   [fhir.schema.translate]
   [fhir.registry.database]
   [fhir.registry.search :as search]
   [nrepl.server :as nrepl])
  (:import
   [java.util Base64])
  (:gen-class))

(system/defmanifest
  {:description "FHIR Registry"
   :deps ["pg" "pg.repo" "http"]
   :config {:history {:type "boolean"}}})

(def current-ns *ns*)

(defn html? [request]
  (str/includes? (get-in request [:headers "accept"] "") "http"))

(defn json? [request]
  (or (str/includes? (get-in request [:headers "accept"] "") "json")
      (= "json" (get-in request [:query-params :_format]))))

(def page-size 100)

(defn parse-int [s default]
  (if (and s (not (str/blank? s)))
    (try (Integer/parseInt s) (catch Exception _ default))
    default))

(defn current-page [request]
  (max 1 (parse-int (get-in request [:query-params :page]) 1)))

(defn like-pattern
  "\"us core\" -> \"%us%core%\"; nil for a blank query."
  [q]
  (when-not (str/blank? q)
    (str "%" (str/replace (str/trim q) #"\s+" "%") "%")))

;; ── View helpers ────────────────────────────────────────────────────────────

(def resource-icons
  {"StructureDefinition" ico/document-check
   "ValueSet"            ico/tag
   "CodeSystem"          ico/queue-list
   "Questionnaire"       ico/pencil-square
   "ConceptMap"          ico/arrows-right-left
   "OperationDefinition" ico/code-bracket-square
   "SearchParameter"     ico/document-magnifying-glass
   "MessageDefinition"   ico/document-arrow-up
   "ImplementationGuide" ico/folder-open
   "CapabilityStatement" ico/globe-alt})

(defn resource-type
  "Resource type with its icon — the same glyph everywhere a canonical is listed."
  [can]
  [:span {:class "inline-flex items-center gap-2 whitespace-nowrap text-fg-secondary"}
   ((get resource-icons (:resourceType can) ico/document) "size-4 shrink-0 text-text-tertiary" :outline)
   (:resourceType can)])

(def fhir-releases
  [["1.0" "DSTU2"] ["3.0" "STU3"] ["4.0" "R4"] ["4.1" "R4B"] ["4.3" "R4B"] ["4.5" "R5"] ["5.0" "R5"] ["6.0" "R6"]])

(defn fhir-release [version]
  (some (fn [[prefix label]] (when (str/starts-with? (str version) prefix) label)) fhir-releases))

(defn fhir-badges [versions]
  (for [v (distinct (filter identity versions))]
    (ui/badge :info "FHIR " (or (fhir-release v) v)
              (when (fhir-release v) [:span {:class "font-normal opacity-70"} v]))))

(defn format-count [n]
  (when n (String/format java.util.Locale/US "%,d" (object-array [(long n)]))))

(defn format-date
  "Package dates arrive as \"20251211211530\"; show the day."
  [s]
  (when-let [[_ y m d] (and s (re-find #"^(\d{4})-?(\d{2})-?(\d{2})" (str s)))]
    (str y "-" m "-" d)))

(defn version-pill [v]
  [:span {:class "font-mono text-[13px] text-fg-secondary"} v])

(defn package-ref
  "Link to a package version, rendered as name@version."
  [pkg-name version]
  [:a {:href (str "/" pkg-name "/" version)
       :title (str pkg-name "@" version)
       :class "font-mono text-[13px] text-text-link hover:text-text-link_hover hover:underline"}
   pkg-name [:span {:class "opacity-60"} "@"] version])

(defonce stats-cache (atom nil))

(defn registry-stats
  "Totals for the index header. Counting two million canonicals is not free, so the result is kept for five minutes."
  [context]
  (let [{:keys [at value]} @stats-cache
        now (System/currentTimeMillis)]
    (if (and value (< (- now at) 300000))
      value
      (let [value (first (pg/execute! context {:sql "
select (select count(distinct name) from fhir_packages.package) as packages,
       (select count(*) from fhir_packages.package) as versions,
       (select count(*) from fhir_packages.canonical) as canonicals"}))]
        (reset! stats-cache {:at now :value value})
        value))))

;; ── Packages ────────────────────────────────────────────────────────────────

(defn search-packages [context request]
  (let [q (:search (:query-params request))]
    (pg/execute! context {:dsql {:select [:pg/list
                                          :name
                                          [:pg/sql "array_agg(distinct author) as authors"]
                                          [:pg/sql "array_agg(version) as versions"]
                                          [:pg/sql "array_agg(distinct \"fhirVersions\"[1]) as \"fhirVersions\""]
                                          ]
                                 :from :fhir_packages.package
                                 :where (when (and q (not (str/blank? q)))
                                          [:ilike :name [:pg/param (str "%" (str/replace q #"\s+" "%") "%")]])
                                 :group-by 1
                                 :limit 100}})))

(defn list-packages
  "One page of packages for the HTML index: {:rows … :total … :page …}."
  [context request]
  (let [pattern (like-pattern (get-in request [:query-params :search]))
        page    (current-page request)
        where   (when pattern "where name ilike ? ")
        rows    (pg/execute! context {:sql (vec (concat
                                                 [(str "
select name,
       max(title) as title,
       array_agg(distinct author) as authors,
       array_agg(version) as versions,
       array_agg(distinct \"fhirVersions\"[1]) as \"fhirVersions\"
from fhir_packages.package " where "
group by 1 order by 1 limit ? offset ?")]
                                                 (when pattern [pattern])
                                                 [page-size (* (dec page) page-size)]))})
        total   (:total (first (pg/execute! context {:sql (vec (concat
                                                                [(str "select count(distinct name) as total from fhir_packages.package " where)]
                                                                (when pattern [pattern])))})))]
    {:rows rows :total total :page page}))

(defn packages-results [request {:keys [rows total page]}]
  (let [q (get-in request [:query-params :search])]
    [:div#search-results {:class "mt-4"}
     (ui/table
      {:columns [{:label "Package"} {:label "Latest" :class "w-44" :hide-below :sm}
                 {:label "FHIR" :class "w-56" :hide-below :md}
                 {:label "Author" :class "w-64" :hide-below :xl}
                 {:label "Versions" :class "w-28" :align :right :hide-below :md}]
       :min-width "min-w-0"
       :empty (ui/empty-state
               {:title (if (str/blank? q) "No packages yet" (str "No packages match “" q "”"))
                :description (if (str/blank? q)
                               "Packages appear here once the registry has synced its feed."
                               "Search matches package names. Try fewer words, or a prefix such as “hl7 fhir us”.")
                :action (when-not (str/blank? q) (ui/button :secondary {:href "/"} "Clear search"))})}
      (for [pkg rows]
        (ui/tr
         (ui/td {:wrap? true}
                [:div {:class "min-w-0"}
                 [:a {:href (str "/" (:name pkg))
                      :title (:name pkg)
                      :class "block truncate font-mono text-[13px] font-medium text-text-primary hover:text-primary hover:underline"}
                  (:name pkg)]
                 (when-not (str/blank? (:title pkg))
                   [:div {:class "typo-ui-caption mt-0.5 truncate text-text-secondary" :title (:title pkg)} (:title pkg)])
                 ;; the Latest column is hidden on phones; its value moves under the name
                 [:div {:class "typo-ui-caption mt-0.5 truncate font-mono text-text-tertiary sm:hidden"}
                  "latest " (semver/latest (:versions pkg))]])
         (ui/td (version-pill (semver/latest (:versions pkg))))
         (ui/td {:wrap? true} [:div {:class "flex flex-wrap gap-1"} (fhir-badges (:fhirVersions pkg))])
         (let [author (first (filter identity (:authors pkg)))]
           (ui/td {:muted? true} [:span {:title author} author]))
         (ui/td {:align :right :muted? true} (count (:versions pkg))))))
     (ui/pager {:path "/" :params {:search q} :page page :per-page page-size
                :shown (count rows) :total (format-count total) :noun "packages"
                :has-next? (< (* page page-size) (or total 0))})]))

(defn packages-view [context request]
  (let [result (list-packages context request)]
    (if (= "search-results" (ui/hx-target request))
      (ui/fragment (packages-results request result))
      (let [stats (registry-stats context)]
        (ui/page
         request {:title "Packages"}
         (ui/page-header
          {:title "Packages"
           :subtitle "FHIR implementation guides and core packages, served over an npm-compatible API."})
         [:div {:class "-mt-2 mb-6"}
          (ui/stats
           (ui/stat "packages" (format-count (:packages stats)))
           (ui/stat "versions" (format-count (:versions stats)))
           (ui/stat "canonical resources" (format-count (:canonicals stats))))]
         (ui/search-form request {:action "/" :placeholder "Search packages by name — e.g. hl7 fhir us core" :autofocus true})
         (packages-results request result))))))

(defn ^{:http {:path "/"}}
  index
  [context request]
  (if (not (json? request))
    (packages-view context request)
    {:body (search-packages context request)
     :headers {"content-type" "application/json"}
     :status 200}))

(defn fix-for-npm [p]
  (-> p
      (dissoc :descriptions :versions :canonicals :maintainers :authors)
      (assoc :version (semver/latest (:versions p))
             :keywords (or (:keywords p) [])
             :description (last (:descriptions p))
             :versions  (reverse (sort semver/semver-comparator (:versions p)))
             :maintainers (->> (last (:maintainers p))
                               (mapv (fn [x]
                                       (if-let [nm (:name x)]
                                         (dissoc (assoc x :username nm) :name)
                                         (assoc x :username "unknown")))))
             :publisher {:username (last (:authors p))})))

(defn npm-search-packages [context request]
  (let [q (:text (:query-params request))]
  (->>
   (pg/execute! context {:dsql {:select [:pg/list :name
                                         [:pg/sql "json_agg(distinct resource->'maintainers') as maintainers"]
                                         [:pg/sql "array_agg(distinct author) as authors"]
                                         [:pg/sql "array_agg(distinct canonical) as canonicals"]
                                         [:pg/sql "array_agg(distinct description) as descriptions"]
                                         [:pg/sql "array_agg(distinct version) as versions"]]
                                :from :fhir_packages.package
                                :where (when (and q (not (str/blank? q)))
                                         [:ilike :name [:pg/param (str "%" (str/replace q #"\s+" "%") "%")]])
                                :group-by [:pg/list 1]
                                :limit 100}})
   (mapv fix-for-npm))))

(comment
  (npm-search-packages context {:query-params {:text "us core"}})

  (pg/execute! context {:sql "select * from fhir_packages.package limit 10"})

  )



(defn ^{:http {:path "/-/v1/search"}}
  npm-search
  [context {{text :text} :query-params :as request}]
  (let [pkgs (npm-search-packages context request)
        resp-data {:objects (->> pkgs (mapv (fn [p] {:package p })))
                   :total 100}]
    {:status 200
     :headers {"content-type" "application/json"}
     :body (cheshire.core/generate-string resp-data {:pretty true})}))

(defn remove-nils [m]
  (clojure.walk/postwalk
   (fn [x]
     (if (map? x)
       (into {} (filter (fn [[_ v]] (some? v)) x))
       x))
   m))

(defn format-package [{v :version :as package}]
  (assoc (remove-nils package)
         :_id (str (:name package) "@" (:version package))
         :dist {:tarball (str "https://fs.get-ig.org/-/"
                              (fhir.registry.index/tgz-filename (:name package) (:version package)))}))

(defn build-package-json [versions]
  (when (seq versions)
    (let [sorted-versions (sort semver/semver-comparator (keys versions))
          latest-version (last sorted-versions)
          latest (get versions latest-version)]
      (assoc latest
             :_versions (reverse sorted-versions)
             :versions versions
             :dist-tags {:latest latest-version}))))

(defn get-package [context package-name]
  (let [versions (->> (pg.repo/select context {:table "fhir_packages.package" :match {:name package-name}})
                      (reduce (fn [acc {v :version :as package}]
                                (assoc acc v (format-package package)))
                              {}))]
    (build-package-json versions)))


(comment

  (get-package context "hl7.fhir.us.core")
  (get-package context "hl7.fhir.r4.core")

  )

(def registry-url "https://fs.get-ig.org")

(defn tarball-url [pkg-name version]
  (str registry-url "/-/" (fhir.registry.index/tgz-filename pkg-name version)))

(defn resources-command [pkg-name version]
  (format "curl -s %s/rs/%s.ndjson.gz | gunzip | jq '{url, resourceType, version, id}'"
          registry-url (fhir.registry.index/tgz-stem pkg-name version)))

(def package-json-keys
  [:name :version :title :description :author :license :type :canonical :url :homepage
   :fhirVersions :dependencies :date :dist])

(defn external-link [href]
  (when-not (str/blank? href)
    [:a {:href href :target "_blank" :rel "noopener" :hx-boost "false"
         :class "break-all text-text-link hover:text-text-link_hover hover:underline"}
     href]))

(defn package-details
  "Sidebar facts shared by the package and package-version pages."
  [package & extra]
  (ui/card
   {:title "Details"}
   (apply ui/description-list
          (concat
           extra
           ["FHIR"      (when-let [vs (seq (filter identity (:fhirVersions package)))] (str/join ", " vs))
            "Published" (format-date (:date package))
            "Author"    (:author package)
            "License"   (:license package)
            "Type"      (:type package)
            "Canonical" (external-link (:canonical package))
            "Homepage"  (external-link (or (:homepage package) (:url package)))]))))

(defn package-description [package]
  (if (str/blank? (:description package))
    [:p {:class "text-sm text-text-tertiary"} "This package has no description."]
    [:p {:class "typo-body14 max-w-3xl whitespace-pre-line text-fg-secondary"} (:description package)]))

(defn ^{:http {:path "/:package"}}
  package
  [context {{package-name :package} :route-params :as request}]
  (let [package  (get-package context package-name)
        latest-v (get-in package [:dist-tags :latest])]
    (cond
      (and (nil? package) (json? request))
      {:status 404}

      (nil? package)
      (ui/not-found request (str "Package “" package-name "”")
                    "Check the spelling, or search the registry for a similar name.")

      (json? request)
      {:body package :status 200}

      :else
      (ui/page
       request {:title (:name package)}
       (ui/breadcrumbs ["/" "Packages"] [nil (:name package)])
       (ui/page-header
        {:title (:name package)
         :mono? true
         :subtitle (:title package)
         :badges (cons (ui/badge :gray "latest " [:span {:class "font-mono"} latest-v]) (fhir-badges (:fhirVersions package)))
         :actions [(ui/button :secondary {:href (str "/" (:name package) "/" latest-v)}
                              "Open " latest-v (ico/arrow-right "size-4" :sm))]})
       [:div {:class "grid grid-cols-1 gap-8 lg:grid-cols-3"}
        [:div {:class "min-w-0 space-y-6 lg:col-span-2"}
         (package-description package)
         (ui/command "Install" (str "npm install --registry " registry-url "/pkgs " (:name package)))
         (ui/command "Fetch canonical resources" (resources-command (:name package) latest-v))
         (ui/json-block package {:title "npm metadata" :first-keys (into package-json-keys [:dist-tags :_versions :versions])})]
        [:div {:class "space-y-6"}
         (package-details package "Latest" (version-pill latest-v))
         (ui/card
          {:title (str "Versions · " (count (:_versions package)))}
          [:ul {:class "max-h-[32rem] divide-y divide-border-secondary overflow-y-auto"}
           (for [v (:_versions package)
                 :let [pkg (get-in package [:versions v])]]
             [:li
              [:a {:href (str "/" (:name pkg) "/" (:version pkg))
                   :class "flex items-center justify-between gap-3 px-4 py-2 transition-colors hover:bg-bg-secondary"}
               [:span {:class "flex min-w-0 items-center gap-2"}
                [:span {:class "truncate font-mono text-[13px] font-medium text-text-primary"} (:version pkg)]
                (when (= latest-v v) (ui/badge :gray "latest"))]
               [:span {:class "typo-ui-caption shrink-0 tabular-nums text-text-tertiary"} (format-date (:date pkg))]]])])]]))))

;; ── Package version ─────────────────────────────────────────────────────────

;; TODO: uui rpc guard with meta on function
;; TODO: dsql escape :cammelCase
;; TODO: bug with - in package name :(
(defn list-package-canonicals
  "One page of a package's canonicals, plus one extra row to know whether there is a next page."
  [context request package]
  (let [pattern (like-pattern (get-in request [:query-params :search]))
        page    (current-page request)]
    (pg/execute! context {:sql (vec (concat
                                     [(str "
select id, url, version, _filename, \"resourceType\"
from fhir_packages.canonical
where package_name = ? and package_version = ? "
                                           (when pattern "and url || '|' || coalesce(version,package_version) ilike ? ")
                                           "order by \"resourceType\", _filename, id limit ? offset ?")
                                      (:name package) (:version package)]
                                     (when pattern [pattern])
                                     [(inc page-size) (* (dec page) page-size)]))})))

(defn package-canonicals [context request package]
  (let [q       (get-in request [:query-params :search])
        page    (current-page request)
        found   (list-package-canonicals context request package)
        rows    (take page-size found)
        path    (str "/" (:name package) "/" (:version package))]
    [:div#search-results {:class "mt-4"}
     (ui/table
      {:columns [{:label "Type" :class "w-56" :hide-below :sm} {:label "Canonical"}
                 {:label "File" :class "w-80" :hide-below :lg}]
       :min-width "min-w-0"
       :empty (ui/empty-state
               (if (str/blank? q)
                 {:title "No canonical resources"
                  :description "Either this package ships none, or its resources have not been indexed yet."}
                 {:title (str "No canonicals match “" q "”")
                  :description "Search matches the canonical URL and version."
                  :action (ui/button :secondary {:href (ui/url path {:tab "Canonicals"})} "Clear search")}))}
      (for [c rows]
        (ui/tr
         (ui/td (resource-type c))
         (ui/td [:a {:href (str "/canonicals/" (:id c)) :title (:url c)
                     :class "text-text-link hover:text-text-link_hover hover:underline"}
                 (:url c)
                 (when (:version c) [:span {:class "text-text-tertiary"} "|" (:version c)])])
         (ui/td {:muted? true :class "font-mono text-[13px]"} [:span {:title (:_filename c)} (:_filename c)]))))
     (ui/pager {:path path :params {:tab "Canonicals" :search q} :page page :per-page page-size
                :shown (count rows) :noun "canonicals" :has-next? (> (count found) page-size)})]))

(defn package-dependant [context package]
  (pg/execute!
   context
   {:sql ["
select source_name, array_agg(source_version) as versions
from fhir_packages.package_dependency
where destination_name = ? and destination_version =?
group by 1
order by 1
 " (:name package) (:version package)]}))

(def dependant-versions-shown 6)

(defn page-of
  "Slice of an in-memory result for the current page."
  [request rows]
  (->> rows (drop (* (dec (current-page request)) page-size)) (take page-size)))

(defn package-dependant-view [context request package]
  (let [dependant (package-dependant context package)
        rows      (page-of request dependant)]
    [:div
     (ui/table
      {:columns [{:label "Package" :class "w-96"} {:label "Versions that depend on this"}]
       :min-width "min-w-0"
       :stack-below-sm? true
       :empty (ui/empty-state
               {:icon (ico/cube "size-5" :outline)
                :title "Nothing depends on this version"
                :description "No package in the registry lists this exact version as a dependency."})}
      (for [d rows
            :let [versions (reverse (sort semver/semver-comparator (:versions d)))]]
        (ui/tr
         (ui/td {:class "max-sm:pb-1"}
                [:a {:href (str "/" (:source_name d)) :title (:source_name d)
                     :class "font-mono text-[13px] font-medium text-text-primary hover:text-primary hover:underline"}
                 (:source_name d)])
         (ui/td {:wrap? true :class "max-sm:pt-0"}
                [:div {:class "flex flex-wrap items-center gap-x-3 gap-y-1"}
                 (for [v (take dependant-versions-shown versions)]
                   [:a {:href (str "/" (:source_name d) "/" v)
                        :class "font-mono text-[13px] text-text-link hover:text-text-link_hover hover:underline"}
                    v])
                 (when (> (count versions) dependant-versions-shown)
                   [:a {:href (str "/" (:source_name d)) :class "typo-ui-caption text-text-secondary hover:text-text-primary"}
                    "+" (- (count versions) dependant-versions-shown) " more"])]))))
     (ui/pager {:path (str "/" (:name package) "/" (:version package)) :params {:tab "Dependant"}
                :page (current-page request) :per-page page-size
                :shown (count rows) :total (format-count (count dependant)) :noun "packages"
                :has-next? (> (count dependant) (* (current-page request) page-size))})]))

(defn package-deps [context package]
  (pg/execute! context {:sql [" select * from fhir_packages.package_dependency where source_name = ? and source_version =?" (:name package) (:version package)]}))

(defn package-default-view [context request package]
  (let [deps (sort-by :destination_name (package-deps context package))]
    [:div {:class "grid grid-cols-1 gap-8 lg:grid-cols-3"}
     [:div {:class "min-w-0 space-y-6 lg:col-span-2"}
      (package-description package)
      (ui/command "Install" (str "npm install --registry " registry-url "/pkgs " (:name package) "@" (:version package)))
      (ui/command "Fetch canonical resources" (resources-command (:name package) (:version package)))
      (ui/json-block package {:title "package.json" :first-keys package-json-keys})]
     [:div {:class "space-y-6"}
      (package-details package "Version" (version-pill (:version package)))
      (ui/card
       {:title (str "Dependencies · " (count deps))}
       (if (empty? deps)
         [:p {:class "px-4 py-3 text-sm text-text-secondary"} "This package declares no dependencies."]
         [:ul {:class "divide-y divide-border-secondary"}
          (for [d deps]
            [:li
             [:a {:href (str "/" (:destination_name d) "/" (:destination_version d))
                  :class "flex items-center justify-between gap-3 px-4 py-2 transition-colors hover:bg-bg-secondary"}
              [:span {:class "truncate font-mono text-[13px] font-medium text-text-primary"} (:destination_name d)]
              [:span {:class "shrink-0 font-mono text-[13px] text-text-secondary"} (:destination_version d)]]])]))]]))

(defn package-canonicals-view [context request package]
  [:div
   (ui/search-form request {:action (str "/" (:name package) "/" (:version package))
                            :hidden {:tab "Canonicals"}
                            :placeholder "Filter by canonical URL or version"})
   (package-canonicals context request package)])

(defn package-header [context request package]
  (list
   (ui/breadcrumbs ["/" "Packages"] [(str "/" (:name package)) (:name package)] [nil (:version package)])
   (ui/page-header
    {:title (:name package)
     :mono? true
     :subtitle (:title package)
     :badges (cons (ui/badge :gray [:span {:class "font-mono"} (:version package)])
                   (fhir-badges (:fhirVersions package)))
     :actions [(ui/button :secondary {:href (tarball-url (:name package) (:version package)) :hx-boost "false"}
                          (ico/arrow-down-tray "size-4" :sm) "Download .tgz")]})))

(defn package-counts [context package]
  (first (pg/execute! context {:sql ["
select (select count(*) from fhir_packages.canonical where package_name = ? and package_version = ?) as canonicals,
       (select count(distinct source_name) from fhir_packages.package_dependency where destination_name = ? and destination_version = ?) as dependants"
                                     (:name package) (:version package) (:name package) (:version package)]})))

(defn ^{:http {:path "/:package/:version"}}
  package-version
  [context {{package :package version :version} :route-params :as request}]
  (if-let [package   (pg.repo/read context {:table "fhir_packages.package" :match {:name package :version version}})]
    (let [package (format-package package)]
      (cond
        (json? request)
        {:body package :status 200}

        (= "search-results" (ui/hx-target request))
        (ui/fragment (package-canonicals context request package))

        :else
        (let [counts (package-counts context package)
              tabs   (ui/tabs request
                              [{:key "Package"    :label "Overview"   :view #(package-default-view context request package)}
                               {:key "Canonicals" :label "Canonicals" :count (format-count (:canonicals counts))
                                :view #(package-canonicals-view context request package)}
                               {:key "Dependant"  :label "Dependents" :count (format-count (:dependants counts))
                                :view #(package-dependant-view context request package)}])]
          (if (= "tab" (ui/hx-target request))
            (ui/fragment tabs)
            (ui/page request {:title (str (:name package) "@" (:version package))}
                     (package-header context request package)
                     tabs)))))
    (if (json? request)
      {:status 404}
      (ui/not-found request (str "Version “" version "” of " package)
                    (list "See the versions that exist for " (ui/link (str "/" package) package) ".")))))

(defn get-broken-deps [context]
  (pg/execute! context {:sql "
select d.* from fhir_packages.package_dependency d
left join fhir_packages.package p on p.name = d.destination_name and p.version = d.destination_version
where p.id is null
order by d.source_name, d.source_version
limit 1000
"}))

(def package-name-ext-url    "https://get-ig.org/package-name")
(def package-version-ext-url "https://get-ig.org/package-version")

(defn add-package-meta
  "Move :package_name, :package_version, :_filename out of the flat record
   into FHIR-conformant meta.extension entries."
  [resource]
  (let [pkg-name (:package_name resource)
        pkg-ver  (:package_version resource)
        ext (cond-> (vec (get-in resource [:meta :extension]))
              pkg-name (conj {:url package-name-ext-url    :valueString pkg-name})
              pkg-ver  (conj {:url package-version-ext-url :valueString pkg-ver}))]
    (cond-> (dissoc resource :package_name :package_version :_filename)
      (seq ext) (assoc-in [:meta :extension] ext))))

(defn canonicals-where [request]
  (let [{q :search url :url version :version r-type :resource-type
         pkg-name :package-name pkg-version :package-version} (:query-params request)
        clauses (cond-> {}
                  (and q (not (str/blank? q)))
                  (assoc :search [:ilike [:pg/sql "url || '|' || coalesce(version,package_version)"]
                                  [:pg/param (str "%" (str/replace q #"\s+" "%") "%")]])
                  (and url (not (str/blank? url)))
                  (assoc :url [:= :url [:pg/param url]])
                  (and version (not (str/blank? version)))
                  (assoc :version [:= :version [:pg/param version]])
                  (and r-type (not (str/blank? r-type)))
                  (assoc :resource-type [:= [:pg/sql "\"resourceType\""] [:pg/param r-type]])
                  (and pkg-name (not (str/blank? pkg-name)))
                  (assoc :package-name [:= :package_name [:pg/param pkg-name]])
                  (and pkg-version (not (str/blank? pkg-version)))
                  (assoc :package-version [:= :package_version [:pg/param pkg-version]]))]
    (when (seq clauses) clauses)))

(defn canonicals-paging [request]
  (let [limit (-> (parse-int (:limit (:query-params request)) 300) (max 1) (min 1000))
        page  (-> (parse-int (:page (:query-params request)) 1) (max 1))]
    {:limit limit :page page :offset (* (dec page) limit)}))

(defn search-canonicals [context request]
  (let [{:keys [limit offset]} (canonicals-paging request)]
    (pg/execute! context {:dsql {:select [:pg/list :id :url :version :package_name :package_version :_filename [:pg/sql "\"resourceType\""]]
                                 :from :fhir_packages.canonical
                                 ;; :order-by [:pg/list :url :version]
                                 :where (canonicals-where request)
                                 :limit limit
                                 :offset offset}})))

(defn search-canonicals-full [context request]
  (let [{:keys [limit offset]} (canonicals-paging request)]
    (->> (pg/execute! context {:dsql {:select :*
                                      :from :fhir_packages.canonical
                                      :where (canonicals-where request)
                                      :limit limit
                                      :offset offset}})
         (mapv pg.repo/process-resource))))

(defn count-canonicals [context request]
  (-> (pg/execute! context {:dsql {:select [:pg/list [:pg/sql "count(*) as total"]]
                                   :from :fhir_packages.canonical
                                   :where (canonicals-where request)}})
      first :total))



(defn list-canonicals
  "One page for the HTML list, plus one extra row to know whether there is a next page."
  [context request]
  (pg/execute! context {:dsql {:select [:pg/list :id :url :version :package_name :package_version :_filename [:pg/sql "\"resourceType\""]]
                               :from :fhir_packages.canonical
                               :where (canonicals-where request)
                               :limit (inc page-size)
                               :offset (* (dec (current-page request)) page-size)}}))

(def resource-type-options
  (into [["" "All resource types"]]
        (map (fn [t] [t t]))
        ["StructureDefinition" "ValueSet" "CodeSystem" "SearchParameter" "ConceptMap" "NamingSystem"
         "StructureMap" "OperationDefinition" "CapabilityStatement" "ImplementationGuide" "Questionnaire"
         "MessageDefinition" "Library" "Measure" "PlanDefinition" "ActivityDefinition"]))

(defn find-canonicals
  "One page for the HTML list: {:rows … :has-next? … :ranked? … :total …}.

  Ranked search (one row per canonical URL, best first) answers when it can. The plain
  URL-substring search over every copy stays as the fallback: for queries only it understands,
  such as “us-core-patient 8.0”, for the exact filters, and while the search table is still empty."
  [context request]
  (let [{q :search r-type :resource-type :as params} (:query-params request)
        page    (current-page request)
        exact?  (some #(not (str/blank? (get params %))) [:url :version :package-name :package-version])
        opts    {:q q :resource-type r-type}
        ranked  (when (and (not exact?) (search/ready? context))
                  (search/search context (assoc opts :limit page-size :offset (* (dec page) page-size))))
        total   (:total (first ranked))]
    (cond
      (seq ranked)
      {:rows ranked :ranked? true :total total :has-next? (> total (* page page-size))}

      ;; past the last page of a ranked result: an empty page, not the fallback
      (and ranked (> page 1) (seq (search/search context (assoc opts :limit 1))))
      {:rows [] :ranked? true :has-next? false}

      :else
      (let [found (list-canonicals context request)]
        {:rows (take page-size found) :has-next? (> (count found) page-size)}))))

(defn canonical-row
  "A row of the plain search: one copy of a resource, shown by its URL and version."
  [can]
  (ui/tr
   (ui/td (resource-type can))
   (ui/td [:a {:href (str "/canonicals/" (:id can)) :title (:url can)
               :class "text-text-link hover:text-text-link_hover hover:underline"}
           (:url can)
           [:span {:class "text-text-tertiary"} "|" (or (:version can) (:package_version can))]]
          ;; the Package column is hidden below md; the package moves under the URL
          [:div {:class "mt-0.5 truncate md:hidden"} (package-ref (:package_name can) (:package_version can))])
   (ui/td (package-ref (:package_name can) (:package_version can)))))

(defn concept-label [{:keys [code display]}]
  (if (str/blank? display) code (str code " — " display)))

(defn matched-concepts
  "The line that says which concepts of a resource the query matched."
  [can]
  (when-let [concepts (seq (:concepts can))]
    (let [hits    (:concept_hits can)
          ;; counting stops at the limit: 100 means 100 or more
          capped? (>= hits search/concept-count-limit)
          more    (- hits (count concepts))]
      [:div {:class "typo-ui-caption mt-0.5 truncate text-text-secondary"
             :title (str/join "\n" (map concept-label concepts))}
       "Concepts: "
       (interpose ", " (map (fn [c] [:span {:class "font-mono"} (concept-label c)]) concepts))
       (when (pos? more) (str " and " (format-count more) (when capped? "+") " more"))])))

(defn ranked-canonical-row
  "A row of the ranked search: one canonical URL, shown by its title, with the copy that represents it."
  [can]
  (let [label (first (remove str/blank? [(:title can) (:name can)]))
        href  (str "/canonicals/" (:id can))
        more  (cond (> (:packages can) 1) (str "and " (dec (:packages can)) " more " (if (= 2 (:packages can)) "package" "packages"))
                    (> (:copies can) 1)   (str (:copies can) " versions"))]
    (ui/tr
     (ui/td (resource-type can))
     (ui/td {:wrap? true}
            [:div {:class "min-w-0"}
             [:a {:href href :title (or label (:url can))
                  :class "block truncate font-medium text-text-link hover:text-text-link_hover hover:underline"}
              (or label (:url can))]
             (when label
               [:div {:class "typo-ui-caption mt-0.5 truncate font-mono text-text-tertiary" :title (:url can)} (:url can)])
             (matched-concepts can)
             ;; the Package column is hidden below md; the package moves under the URL
             [:div {:class "mt-0.5 truncate md:hidden"}
              (package-ref (:package_name can) (:package_version can))
              (when more [:span {:class "typo-ui-caption ml-2 text-text-secondary"} more])]])
     (ui/td {:wrap? true}
            [:div {:class "min-w-0"}
             [:div {:class "truncate"} (package-ref (:package_name can) (:package_version can))]
             (when more
               [:div {:class "typo-ui-caption mt-0.5 truncate text-text-secondary"} more])]))))

(defn canonicals-results [request {:keys [rows ranked? total has-next?]}]
  (let [{q :search r-type :resource-type} (:query-params request)
        filtered? (some #(not (str/blank? %)) [q r-type])]
    [:div#search-results {:class "mt-4"}
     (ui/table
      {:columns [{:label "Type" :class "w-56" :hide-below :lg} {:label "Canonical"}
                 {:label "Package" :class "w-80" :hide-below :md}]
       :min-width "min-w-0"
       :empty (ui/empty-state
               (if filtered?
                 {:title "No canonicals match these filters"
                  :description "Search matches the name, title, description and canonical URL. Try fewer words, or part of the URL such as “us-core-patient”."
                  :action (ui/button :secondary {:href "/canonicals"} "Clear filters")}
                 {:title "No canonical resources yet"
                  :description "Resources appear here once packages have been indexed."}))}
      (map (if ranked? ranked-canonical-row canonical-row) rows))
     (ui/pager {:path "/canonicals" :params {:search q :resource-type r-type}
                :page (current-page request) :per-page page-size
                :shown (count rows) :total (when total (format-count total))
                :noun "canonicals" :has-next? has-next?})]))

(defn ^{:http {:path "/canonicals"}}
  canonicals
  [context request]
  (cond
    (json? request)
    {:status 200
     :headers {"content-type" "application/json"}
     :body {:total (count-canonicals context request)
            :canonicals (mapv add-package-meta (search-canonicals-full context request))}}

    (= "search-results" (ui/hx-target request))
    (ui/fragment (canonicals-results request (find-canonicals context request)))

    :else
    (ui/page
     request {:title "Canonicals"}
     (ui/page-header
      {:title "Canonicals"
       :subtitle "Every conformance resource in the registry — profiles, value sets, code systems and more — searchable by name, description, canonical URL, or by the codes and displays inside code systems and value sets."})
     (ui/search-form request {:action "/canonicals"
                              :placeholder "Search by name, URL or code — e.g. blood pressure, us-core-patient, 8480-6"
                              :autofocus true
                              :filters [(ui/select {:name "resource-type"
                                                    :label "Resource type"
                                                    :options resource-type-options
                                                    :value (get-in request [:query-params :resource-type])})]})
     (canonicals-results request (find-canonicals context request)))))


(defn canonical-search-result
  "A row of the ranked search as the JSON API returns it. Keys keep this order; nil values are left out."
  [row]
  (->> [[:url          (:url row)]
        [:resourceType (:resourceType row)]
        [:name         (:name row)]
        [:title        (:title row)]
        [:description  (:description row)]
        [:version      (:version row)]
        ;; the copy that represents the URL; `packages` and `copies` say how many others there are
        [:package      (array-map :name (:package_name row) :version (:package_version row))]
        [:packages     (:packages row)]
        [:copies       (:copies row)]
        ;; set when the query matched codes or displays inside the resource
        [:concepts     (when (seq (:concepts row))
                         (array-map :matched  (:concept_hits row)
                                    :examples (mapv (fn [c] (->> [[:system (:system c)] [:code (:code c)] [:display (:display c)]]
                                                                 (remove (comp nil? second))
                                                                 (mapcat identity)
                                                                 (apply array-map)))
                                                    (:concepts row))))]
        [:score        (some-> (:rank_score row) double)]
        [:id           (:id row)]
        [:links        (array-map :resource (ui/url (str "/canonicals/" (:id row)) {:_format "json"})
                                  :copies   (ui/url "/canonicals" {:url (:url row) :_format "json"}))]]
       (remove (comp nil? second))
       (mapcat identity)
       (apply array-map)))

(def search-api-default-limit 20)
(def search-api-max-limit 100)

(defn ^{:http {:path "/-/v1/canonicals/search"}}
  canonicals-search
  "Ranked search over canonicals, JSON only: one result per canonical URL, best first.

  q              words from the name, title or description, part of the URL, a code, or words
                 of a concept display (also: text, search).
                 Without it the most authoritative resources are listed.
  resource-type  e.g. ValueSet
  limit, page    20 results a page unless told otherwise, 100 at most

  Looking up a known URL or version is what /canonicals?url=…&version=… is for."
  [context request]
  (let [params (:query-params request)
        q      (first (remove str/blank? (map params [:q :text :search])))
        r-type (:resource-type params)
        limit  (-> (parse-int (:limit params) search-api-default-limit) (max 1) (min search-api-max-limit))
        page   (current-page request)
        json   (fn [status body]
                 {:status status
                  :headers {"content-type" "application/json"}
                  :body (cheshire.core/generate-string body)})]
    (if-not (search/ready? context)
      (json 503 {:error "The search index is being built. Try again in a few minutes."})
      (let [rows  (search/search context {:q q :resource-type r-type :limit limit :offset (* (dec page) limit)})
            ;; a page past the end has no rows to carry the total
            total (or (:total (first rows))
                      (if (> page 1)
                        (or (:total (first (search/search context {:q q :resource-type r-type :limit 1}))) 0)
                        0))]
        (json 200 (cond-> (array-map)
                    q                           (assoc :query q)
                    (not (str/blank? r-type))   (assoc :resourceType r-type)
                    true                        (assoc :total total :page page :limit limit
                                                       :results (mapv canonical-search-result rows))))))))

(defn canonical-versions [context canonical]
  (pg/execute! context {:sql ["select id, url, version, package_name, package_version from fhir_packages.canonical where url = ? order by version, package_name desc, id limit 100" (:url canonical)]}))

(defn other-canonical-versions [context canonical]
  (let [versions (->> (canonical-versions context canonical)
                      (sort-by #(or (:version %) (:package_version %) "") semver/semver-comparator)
                      (reverse))]
    [:form {:action "/canonicals/compare" :method "get"
            ;; the button stays off until there are two versions to compare
            :onchange "this.querySelector('[type=submit]').disabled = this.querySelectorAll('input[name=canonicals]:checked').length < 2"}
     [:div {:class "mb-4 flex flex-wrap items-center justify-between gap-3"}
      (if (= 1 (count versions))
        [:p {:class "text-sm text-text-secondary"}
         "No other package publishes this canonical URL, so there is nothing to compare it with."]
        [:p {:class "text-sm text-text-secondary"}
         "The same canonical URL published in " [:span {:class "font-medium text-text-primary"} (count versions)]
         " package versions. Select two or more to compare them field by field."])
      (when (> (count versions) 1)
        (ui/button :primary {:type "submit" :disabled true :title "Select at least two versions"}
                   (ico/arrows-right-left "size-4" :sm) "Compare selected"))]
     (ui/table
      {:columns [{:label nil :class "w-12"} {:label "Version" :class "sm:w-72"} {:label "Package" :hide-below :sm}]
       :min-width "min-w-0"}
      (for [v versions
            :let [input-id (str "cmp-" (:id v))
                  current? (= (:id canonical) (:id v))]]
        (ui/tr
         (ui/td {:wrap? true} [:input {:id input-id :name "canonicals" :type "checkbox" :value (:id v) :checked current?
                         :class "size-4 cursor-pointer rounded border-border-primary accent-primary"}])
         (ui/td {:wrap? true} [:label {:for input-id :class "flex cursor-pointer items-center gap-2"}
                 [:a {:href (str "/canonicals/" (:id v))
                      :class "font-mono text-[13px] font-medium text-text-primary hover:text-primary hover:underline"}
                  (or (:version v) "—")]
                 (when current? (ui/badge :gray "viewing"))]
                [:div {:class "mt-0.5 truncate sm:hidden"} (package-ref (:package_name v) (:package_version v))])
         (ui/td (package-ref (:package_name v) (:package_version v))))))]))

(comment

  (other-canonical-versions context {:url "http://hl7.org/fhir/us/core/StructureDefinition/us-core-patient"})

  )

(def canonical-json-keys
  [:resourceType :id :url :version :name :title :status :kind :type :abstract :baseDefinition :derivation
   :date :publisher :description :fhirVersion])

(defn status-badge [status]
  (when-not (str/blank? status)
    (ui/badge (case status "active" :success "draft" :warning "retired" :error :gray) status)))

;; The page turns a resource into highlighted HTML in memory, and that takes many
;; times the size of its JSON. A 32 MB ValueSet used up the whole heap and got the
;; production pod killed. The limit is picked for a 512 MB heap: four concurrent
;; renders of 0.5 MB of JSON fit with room to spare, of 2 MB they do not. The server
;; does not cap concurrency, so this lowers the risk and does not remove it.
(def max-rendered-resource-bytes (* 512 1024))

;; FHIR Schema is built from the differential of a StructureDefinition and stays small
;; when the snapshot is large, so that tab only pays for reading the resource.
;; Checked with a 4.5 MB StructureDefinition, four requests at once, on a 512 MB heap.
(def max-translated-resource-bytes (* 5 1024 1024))

(defn canonical-size
  "Size in bytes of the JSON stored for a canonical; nil when there is no such canonical.
  Asked before the resource is read, so that a huge one never reaches the heap."
  [context id]
  (-> (pg/execute! context {:sql ["select coalesce(octet_length(resource::text), 0) as size from fhir_packages.canonical where id = ?" id]})
      first
      :size))

(defn canonical-summary
  "A canonical without its body: the columns the page shows around the resource."
  [context id]
  (first (pg/execute! context {:sql ["select id, \"resourceType\", url, version, name, title, status, package_name, package_version, _filename from fhir_packages.canonical where id = ?" id]})))

(defn format-size [bytes]
  (if (< bytes (* 1024 1024))
    (String/format java.util.Locale/US "%.0f KB" (object-array [(/ bytes 1024.0)]))
    (String/format java.util.Locale/US "%.1f MB" (object-array [(/ bytes 1024.0 1024.0)]))))

(defn resource-too-large
  "Shown in place of a resource that is over `limit` bytes, too large to render.
  The JSON is offered through a form, not a link: crawlers follow every link on
  the page, and each such request loads the whole resource."
  [canonical size limit]
  (ui/alert
   :info "This resource is too large to show on the page"
   [:p "Its JSON is about " (format-size size) ". Resources over "
    (format-size limit) " are not rendered here."]
   [:form {:action (str "/canonicals/" (:id canonical)) :method "get" :hx-boost "false" :class "mt-3"}
    [:input {:type "hidden" :name "_format" :value "json"}]
    (ui/button :secondary {:type "submit"} (ico/document-arrow-down "size-4" :sm) "Open as JSON")]))

(defn- truncate-words
  "The first n characters of s, cut at a word boundary, with an ellipsis when shortened."
  [s n]
  (let [s (str/trim (str/replace (str s) #"\s+" " "))]
    (if (<= (count s) n)
      s
      (let [cut (subs s 0 n)
            at  (str/last-index-of cut " ")]
        (str (str/trimr (if (and at (pos? at)) (subs cut 0 at) cut)) "…")))))

(defn canonical-seo
  "Title and meta description of a canonical page.
  Thousands of resources share a bare name (Extension, Patient…), so the title adds the
  resource type and the package; the description is one clause from the resource and one
  sentence of attribution, kept near the 160 characters search engines show."
  [{:keys [name url resourceType package_name package_version description title]}]
  (let [label (or name url)
        pkg   (str/trim (str package_name " " package_version))
        about (truncate-words (or (not-empty description) (not-empty title) "") 60)]
    {:title       (str/join " · " (remove str/blank? [label resourceType pkg]))
     :description (str (str/join " " (remove str/blank? [resourceType label]))
                       (when-not (str/blank? pkg) (str ", " pkg))
                       (when-not (str/blank? about) (str ": " about))
                       (if (str/ends-with? about "…") " " ". ")
                       "FHIR Package Registry by Health Samurai, makers of Aidbox.")}))

(defn ^{:http {:path "/canonicals/:id"}}
  show-canonical
  [context {{id :id} :route-params :as request}]
  (let [size       (when-not (json? request) (canonical-size context id))
        too-large? (boolean (and size (> size max-rendered-resource-bytes)))
        canonical  (if too-large?
                     (canonical-summary context id)
                     (pg.repo/read context {:table :fhir_packages.canonical :match {:id id}}))]
    (cond
      (and (nil? canonical) (json? request))
      {:status 404}

      (nil? canonical)
      (ui/not-found request "This canonical resource"
                    (list "It may belong to a package version that was re-indexed. "
                          (ui/link "/canonicals" "Search all canonicals") " to find it again."))

      (json? request)
      {:status 200
       :headers {"content-type" "application/json"}
       :body (add-package-meta canonical)}

      :else
      (let [resource  (dissoc canonical :package_name :package_version :_filename)
            notice    (fn [limit] #(resource-too-large canonical size limit))
            schema    (fn [structure-definition]
                        (ui/yaml-block (fhir.schema.translate/translate structure-definition)
                                       {:title "FHIR Schema" :first-keys [:url :name :type :kind :derivation :base :version]}))
            tabs-view (ui/tabs request
                               [{:key "JSON" :label "JSON"
                                 :view (if too-large?
                                         (notice max-rendered-resource-bytes)
                                         #(ui/json-block resource {:title (or (:_filename canonical) "JSON") :first-keys canonical-json-keys}))}
                                {:key "FHIR Schema" :label "FHIR Schema"
                                 :view (cond
                                         (not too-large?)
                                         #(schema canonical)

                                         (not= "StructureDefinition" (:resourceType canonical))
                                         (notice max-rendered-resource-bytes)

                                         (> size max-translated-resource-bytes)
                                         (notice max-translated-resource-bytes)

                                         ;; only this tab reads a large resource, and only when it is opened
                                         :else
                                         #(schema (pg.repo/read context {:table :fhir_packages.canonical :match {:id id}})))}
                                {:key "Other Versions" :label "Other versions"
                                 :view #(other-canonical-versions context canonical)}])]
        (if (= "tab" (ui/hx-target request))
          (ui/fragment tabs-view)
          (ui/page
           request (canonical-seo canonical)
           (ui/breadcrumbs
            ["/" "Packages"]
            [(str "/" (:package_name canonical)) (:package_name canonical)]
            [(str "/" (:package_name canonical) "/" (:package_version canonical) "?tab=Canonicals") (:package_version canonical)]
            [nil (or (:name canonical) (:id canonical))])
           (ui/page-header
            {:title (or (:title canonical) (:name canonical) (:url canonical))
             :badges [(ui/badge :gray (resource-type canonical))
                      (when (:version canonical) (ui/badge :gray [:span {:class "font-mono"} (:version canonical)]))
                      (status-badge (:status canonical))]})
           [:div {:class "-mt-2 mb-6 space-y-4"}
            (let [url-id (str "url-" (gensym))]
              [:div {:class "flex max-w-full items-center gap-1"}
               [:code {:id url-id :class "typo-code min-w-0 truncate text-fg-secondary"} (:url canonical)]
               (ui/copy-button url-id)])
            (ui/stats
             [:div {:class "flex items-baseline gap-2"}
              [:dt {:class "text-sm text-text-secondary"} "Package"]
              [:dd (package-ref (:package_name canonical) (:package_version canonical))]]
             (when (:_filename canonical)
               [:div {:class "flex items-baseline gap-2"}
                [:dt {:class "text-sm text-text-secondary"} "File"]
                [:dd {:class "font-mono text-[13px] text-fg-secondary"} (:_filename canonical)]]))]
           tabs-view))))))


(defn all-keys [xs]
  (reduce (fn [acc m] (into acc (keys m))) #{} xs))

(defn keypathify [acc path m]
  (reduce (fn [acc [k v]]

            (if (map? v)
              (keypathify acc (conj path k) v)
              (if (or (contains? #{:index :short :description} k) (= false v) (nil? v))
                acc
                (assoc acc (conj path k) v)))
            ) acc m))

;;here

(defn versioned-vals
  "The values of path `k` across the compared resources: [[value [label …]] …], one entry per
  distinct value. Entries and labels follow the order of `canonicals`, so every row of the
  table lists the versions in the same order. A resource without the path has the value nil."
  [canonicals k]
  (let [groups (group-by #(get-in % [:keypath k]) canonicals)]
    (->> (map #(get-in % [:keypath k]) canonicals)
         (distinct)
         (mapv (fn [v] [v (mapv :label (get groups v))])))))

(defn compare-order
  "Oldest first: by resource version, then by package version. Versions that are not
  semver still sort, as text."
  [canonicals]
  (let [by-version (fn [a b]
                     (try (semver/semver-comparator a b)
                          (catch Exception _ (compare a b))))]
    (sort (fn [a b]
            (let [c (by-version (or (:version a) "") (or (:version b) ""))]
              (if (zero? c)
                (let [c (by-version (str (:package_version a)) (str (:package_version b)))]
                  (if (zero? c) (compare (str (:package_name a)) (str (:package_name b))) c))
                c)))
          canonicals)))

(defn compare-labels
  "The shortest label that tells the compared resources apart: the resource version when each
  has its own; the package version when they share one and come from one package; else the
  package and its version. Each label is shown in full in the page's legend."
  [canonicals]
  (let [distinct-by? (fn [f] (let [vs (map f canonicals)]
                               (and (every? some? vs) (apply distinct? vs))))
        pkg-ref      (fn [c] (str (:package_name c) "@" (:package_version c)))
        label        (cond
                       (empty? canonicals)    identity
                       (distinct-by? :version) :version
                       (and (apply = (map :package_name canonicals))
                            (distinct-by? :package_version))
                       :package_version
                       (distinct-by? pkg-ref) pkg-ref
                       :else                  #(str (or (:version %) "—") " · " (pkg-ref %)))]
    (mapv #(assoc % :label (label %)) canonicals)))

(defn compare-value
  "A value of the compare table as text: strings as they are, anything else as JSON."
  [v]
  (if (string? v) v (cheshire.core/generate-string v)))

(defn compare-legend
  "Which resource each label stands for, with links to them."
  [canonicals]
  (ui/card
   {:title (str "Compared · " (count canonicals))}
   [:ul {:class "divide-y divide-border-secondary"}
    (for [c canonicals]
      [:li {:class "flex flex-wrap items-center gap-x-3 gap-y-1 px-4 py-2"}
       [:a {:href (str "/canonicals/" (:id c)) :title (str "Open " (:label c))
            :class "flex min-w-0 max-w-full hover:opacity-80 [&>span]:max-w-full"}
        (ui/badge :gray [:span {:class "truncate font-mono"} (:label c)])]
       [:span {:class "min-w-0 truncate"} (package-ref (:package_name c) (:package_version c))]
       [:span {:class "text-sm text-text-tertiary"}
        (if (:version c)
          (list "resource version " [:span {:class "font-mono text-[13px] text-fg-secondary"} (:version c)])
          "no resource version")]])]))

(defn compare-values-cell
  "Each distinct value of a path with the labels of the versions that have it. The label
  column is as wide as the longest label of the page (at most 40% of the cell), so values
  start at the same place in every row and never run under the labels."
  [groups same? total label-width]
  [:div {:class "grid gap-x-4 gap-y-2 font-mono text-[12px]"
         :style (str "grid-template-columns: minmax(0, min(" label-width "ch, 45%)) minmax(0, 1fr)")}
   (if same?
     (list
      [:div {:class "min-w-0"} (ui/badge :gray (if (= 2 total) "Both" (str "All " total)))]
      (let [[v] (first groups)]
        [:div {:class "min-w-0 font-mono text-[13px] text-text-primary [overflow-wrap:anywhere]"} (compare-value v)]))
     (for [[v labels] groups]
       (list
        [:div {:class "flex min-w-0 flex-wrap items-start gap-1"}
         (for [label labels]
           [:span {:class "flex min-w-0 max-w-full [&>span]:max-w-full" :title label}
            (ui/badge :warning [:span {:class "truncate"} label])])]
        (if (nil? v)
          [:div {:class "min-w-0 font-sans text-sm text-text-tertiary"} "not set"]
          [:div {:class "min-w-0 font-mono text-[13px] text-text-primary [overflow-wrap:anywhere]"} (compare-value v)]))))])

(defn ^{:http {:path "/canonicals/compare"}}
  canonicals-compare
  [context request]
  (let [ids (:canonicals (:query-params request))
        canonical-ids (cond (nil? ids) [] (string? ids) [ids] :else (vec (distinct ids)))
        canonicals (when (seq canonical-ids)
                     (pg.repo/select context {:table :fhir_packages.canonical :where [:in :id [:pg/params-list canonical-ids]]}))
        canonicals (->> canonicals
                        (compare-order)
                        (compare-labels)
                        (mapv (fn [c]
                                (-> (select-keys c [:id :url :version :package_name :package_version :label])
                                    (assoc :keypath (keypathify {} [] (dissoc (fhir.schema.translate/translate c)
                                                                              :version :package_version :package_name)))))))
        total (count canonicals)
        paths (->> canonicals (map :keypath) (all-keys) (sort-by #(str/join "." (map name %))))
        rows  (for [k paths
                    :let [groups (versioned-vals canonicals k)]]
                {:path k
                 :groups groups
                 :same? (and (= 1 (count groups)) (some? (ffirst groups)))})
        differing (count (remove :same? rows))
        ;; in ch of the 12px mono the badges use, plus their padding and border
        label-width (+ 3 (reduce max (count (if (= 2 total) "Both" (str "All " total)))
                                 ;; version labels only show up in rows that differ
                                 (when (pos? differing) (map (comp count :label) canonicals))))
        url   (:url (first canonicals))]
    (ui/page
     request {:title "Compare canonicals"}
     (ui/breadcrumbs ["/canonicals" "Canonicals"] [nil "Compare"])
     (if (< total 2)
       (ui/alert :warning "Select at least two versions to compare"
                 "Open a canonical resource, go to “Other versions” and tick the versions you want side by side.")
       (list
        (ui/page-header {:title (str "Compare " total " versions")})
        [:div {:class "-mt-4 mb-6 space-y-4"}
         (let [url-id (str "url-" (gensym))]
           [:div {:class "flex max-w-full items-center gap-1"}
            [:code {:id url-id :class "typo-code min-w-0 truncate text-fg-secondary" :title url} url]
            (ui/copy-button url-id)])
         (compare-legend canonicals)
         [:div {:class "flex flex-wrap items-center justify-between gap-x-4 gap-y-2"}
          (if (zero? differing)
            (ui/badge :success "Identical")
            (ui/badge :warning (str differing (if (= 1 differing) " field differs" " fields differ"))
                      [:span {:class "font-normal opacity-70"} (str "of " (count rows))]))
          [:label {:class "flex cursor-pointer items-center gap-2 text-sm text-fg-secondary"}
           [:input {:type "checkbox" :checked (pos? differing) :disabled (zero? differing)
                    :class "size-4 cursor-pointer rounded border-border-primary accent-primary disabled:cursor-not-allowed"
                    :onchange "document.getElementById('compare').classList.toggle('only-diff', this.checked)"}]
           "Only show differences"]]]
        (when (zero? differing)
          [:div {:class "mb-4"}
           (ui/alert :info "No differences"
                     (str "These " total " versions translate to the same FHIR Schema, field for field. All fields are listed below."))])
        [:div#compare {:class (when (pos? differing) "only-diff")}
         (ui/table
          {:columns [{:label "Path" :class "w-1/3"} {:label "Value by version"}]
           :min-width "min-w-0"
           :stack-below-sm? true}
          (for [{k :path :keys [groups same?]} rows]
            [:tr (cond-> {:class "align-top"} same? (assoc :data-same "true"))
             (ui/td {:wrap? true :class "align-top max-sm:pb-1"}
                    ;; <wbr> after each dot: long paths wrap between segments, not mid-word
                    [:span {:class "font-mono text-[13px] [overflow-wrap:anywhere]"}
                     (for [segment (butlast k)]
                       (list [:span {:class "text-text-secondary"} (name segment) "."] [:wbr]))
                     [:span {:class "font-medium text-text-primary"} (name (last k))]])
             (ui/td {:wrap? true :class "align-top max-sm:pt-1"}
                    (compare-values-cell groups same? total label-width))]))
         [:p {:class "mt-4 hidden text-sm text-text-secondary [.only-diff_&]:block"}
          "Fields that are identical in every version are hidden."]])))))


(def import-log-size 200)

(defn format-relative-time
  [^java.time.Instant instant]
  (let [now (java.time.Instant/now)
        duration (java.time.Duration/between instant now)
        minutes-ago (.toMinutes duration)
        hours-ago (.toHours duration)
        days-ago (.toDays duration)]
    (cond
      (< minutes-ago 1) "just now"
      (< minutes-ago 60) (format "%d %s ago" minutes-ago (if (= 1 minutes-ago) "minute" "minutes"))
      (< hours-ago 24) (format "%d %s ago" hours-ago (if (= 1 hours-ago) "hour" "hours"))
      (< days-ago 3) (format "%d %s ago" days-ago (if (= 1 days-ago) "day" "days"))
      :else (first (str/split (str instant) #"T")))))

(defn ^{:http {:path "/timeline"}}
  timeline
  [context request]
  (let [packages (pg/execute! context {:sql ["select * from fhir_packages.import order by lsn desc limit ?" import-log-size]})]
    (ui/page
     request {:title "Timeline"}
     (ui/page-header
      {:title "Timeline"
       :subtitle (str "The " import-log-size " most recent package imports. A package is searchable as soon as it is imported; its canonical resources follow once they are indexed.")})
     (ui/table
      {:columns [{:label "LSN" :class "w-24" :hide-below :sm} {:label "Package"}
                 {:label "Resources" :class "w-36" :hide-below :sm}
                 {:label "Imported" :class "w-44" :align :right :hide-below :sm}]
       :min-width "min-w-0"
       :empty (ui/empty-state {:icon (ico/clock "size-5" :outline)
                               :title "Nothing imported yet"
                               :description "Imports show up here as the registry syncs its package feed."})}
      (for [pkg packages
            :let [at (some-> (:created_at pkg) (.toInstant))]]
        (ui/tr
         (ui/td {:muted? true :class "font-mono text-[13px] tabular-nums"} (:lsn pkg))
         (ui/td (package-ref (:name pkg) (:version pkg))
                ;; the Resources and Imported columns are hidden below sm; both move under the package
                [:div {:class "typo-ui-caption mt-1 flex items-center gap-2 text-text-secondary sm:hidden"}
                 (if (:resources_loaded pkg) (ui/badge :success "Indexed") (ui/badge :warning "Pending"))
                 (when at (format-relative-time at))])
         (ui/td {:wrap? true} (if (:resources_loaded pkg)
                  (ui/badge :success (ico/check "size-3" :xs) "Indexed")
                  (ui/badge :warning "Pending")))
         (ui/td {:align :right :muted? true}
                (when at [:time {:datetime (str at) :title (str at)} (format-relative-time at)]))))))))


(defn ^{:http {:path "/healthz"}}
  healthcheck
  [_context _request]
  {:status 200
   :body "OK"})

;; Rules for crawlers. Tabs are plain links (?tab=...), so without these rules
;; a crawler fetches every page once per tab; SEO link crawlers bring no visitors.
;; Versioned static files (see ui/asset-url). The URL changes with the content,
;; so a matching version is cached by browsers for a year without revalidation.
;; An old version (a page rendered before a deploy) gets the current file, uncached.
(defn ^{:http {:path "/assets/:version/:path*"}}
  assets
  [_context {{version :version path :path*} :route-params :as request}]
  (if-let [response (ring.util.response/resource-response (str/join "/" path) {:root "public"})]
    (let [response (ring.middleware.content-type/content-type-response response request)
          text? (re-find #"^(text/|application/javascript)" (str (get-in response [:headers "Content-Type"])))]
      (cond-> (ring.util.response/header
               response "Cache-Control"
               (if (= version (ui/asset-version))
                 "public, max-age=31536000, immutable"
                 "no-cache"))
        text? (ring.util.response/charset "utf-8")))
    {:status 404}))

(def robots-txt
  (str/join
   "\n"
   ["User-agent: *"
    "Disallow: /*?tab="
    "Disallow: /canonicals/compare"
    "Disallow: /*_format="
    "Crawl-delay: 1"
    ""
    "User-agent: MJ12bot"
    "User-agent: AhrefsBot"
    "User-agent: DotBot"
    "User-agent: SERankingBacklinksBot"
    "User-agent: SemrushBot"
    "Disallow: /"
    ""]))

(defn ^{:http {:path "/robots.txt"}}
  robots
  [_context _request]
  {:status 200
   :headers {"content-type" "text/plain; charset=utf-8"}
   :body robots-txt})

(defn- about-link [href text]
  [:a {:href href :target "_blank" :rel "noopener" :hx-boost "false"
       :class "font-medium text-text-primary underline decoration-border-primary underline-offset-2 hover:decoration-text-primary"}
   text])

(defn ^{:http {:path "/about"}}
  about
  "What the registry is and who runs it. Linked from the footer of every page."
  [_context request]
  (let [p (fn [& content] (into [:p {:class "text-sm leading-6 text-text-secondary"}] content))]
    (ui/page
     request {:title "About"
              :description "get-ig.org is an npm-compatible FHIR package registry built and maintained by Health Samurai, the team behind the Aidbox FHIR server."}
     (ui/page-header {:title "About get-ig.org"})
     [:div {:class "max-w-3xl space-y-8"}
      [:section {:class "space-y-4"}
       (p "get-ig.org is an npm-compatible registry of FHIR packages. It mirrors the packages published to the HL7 FHIR package registry ("
          (about-link "https://packages2.fhir.org/" "packages2.fhir.org")
          "), including the HL7 core specifications, US Core and national and international implementation guides, and indexes the canonical resources inside them: StructureDefinition profiles and extensions, ValueSet and CodeSystem resources, SearchParameter, CapabilityStatement and OperationDefinition resources.")
       (p "Use it to find a profile by name, a value set by the codes it holds, or a code by its display text, to compare versions of a canonical across package releases, and to install packages with the npm client:")
       [:pre {:class "overflow-x-auto rounded-md border border-border-secondary bg-bg-secondary px-4 py-3 font-mono text-[13px] text-text-primary"}
        "npm --registry https://fs.get-ig.org/pkgs install hl7.fhir.us.core"]
       (p "A JSON search API for scripts and AI agents is documented in the "
          (about-link (str ui/repo-url "#search-canonicals") "repository README") ".")]
      [:section {:class "space-y-4"}
       (ui/section-title "Who builds it")
       (p "get-ig.org is built and maintained by " (about-link ui/health-samurai-url "Health Samurai")
          ", a US healthcare interoperability company building health IT software since 2004 and working with FHIR since 2012. Its flagship product is "
          (about-link ui/aidbox-url "Aidbox")
          ", a FHIR server and platform used in production by healthcare developers worldwide, alongside FHIR-native products for terminology, forms, master data management and payer interoperability. This registry is the default package registry of Aidbox's Artifact Registry, and its source code is public under the "
          (about-link "https://github.com/fhir-clj" "fhir-clj") " organization on GitHub.")
       (p "Questions and issues: " (about-link (str ui/repo-url "/issues") "GitHub issues")
          " or " (about-link "mailto:hello@health-samurai.io" "hello@health-samurai.io") ".")]])))


(defn ^{:http {:path "/problems"}}
  problems
  [context request]
  (let [broken-deps (get-broken-deps context)]
    (ui/page
     request {:title "Problems"}
     (ui/page-header
      {:title "Problems"
       :subtitle "Dependencies that point at a package version the registry does not have. Installing the package on the left will fail to resolve the one on the right."
       :badges [(if (empty? broken-deps)
                  (ui/badge :success "All dependencies resolve")
                  (ui/badge :error (format-count (count broken-deps)) (when (= 1000 (count broken-deps)) "+") " broken"))]})
     (ui/table
      {:columns [{:label "Package"} {:label nil :class "w-12" :hide-below :sm} {:label "Missing dependency"}]
       :min-width "min-w-0"
       :stack-below-sm? true
       :empty (ui/empty-state {:icon (ico/check-circle "size-5" :outline)
                               :title "No broken dependencies"
                               :description "Every dependency declared by a package resolves to a version in the registry."})}
      (for [dep (page-of request broken-deps)]
        (ui/tr
         (ui/td {:class "max-sm:pb-0"} (package-ref (:source_name dep) (:source_version dep)))
         (ui/td {:wrap? true} (ico/arrow-right "size-4 text-text-tertiary" :sm))
         (ui/td {:class "max-sm:pt-0.5"}
                [:span {:class "mr-1.5 text-text-tertiary sm:hidden" :aria-hidden "true"} "→"]
                [:span {:class "font-mono text-[13px] text-text-error-secondary"}
                 (:destination_name dep) [:span {:class "opacity-60"} "@"] (:destination_version dep)]))))
     (ui/pager {:path "/problems" :page (current-page request) :per-page page-size
                :shown (count (page-of request broken-deps))
                :total (str (format-count (count broken-deps)) (when (= 1000 (count broken-deps)) "+"))
                :noun "broken dependencies"
                :has-next? (> (count broken-deps) (* (current-page request) page-size))}))))

(defn decode-base64-to-file
  "Decodes a base64 string and writes it to a file.
   Returns {:success true, :file path} on success or
   {:success false, :error message} on failure."
  [base64-string output-file-path]
  (try
    (let [decoder (Base64/getDecoder)
          decoded-bytes (.decode decoder base64-string)]
      (with-open [out (io/output-stream output-file-path)]
        (.write out decoded-bytes))
      {:success true, :file output-file-path})
    (catch Exception e
      (println (.getMessage e)))))


;; https://github.com/HealthIntersections/fhirserver/blob/master/server/package_spider.pas
;; https://fhir.github.io/ig-registry/package-feeds.json
;; https://github.com/HealthIntersections/fhirserver/blob/master/server/package_spider.pas

(defn ^{:http {:path "/:package" :method :put}}
  publish-package
  [context {{pkg :package} :route-params :as request}]
  (let [package (cheshire.core/parse-stream (io/reader (:body request)) keyword)
        package-file (str "packages/" (:name package) ".json")
        prev-package (when (.exists (io/file package-file))
                       (cheshire.core/parse-string (slurp package-file) keyword))
        package-resource (update (dissoc package :_attachments) :versions merge (:versions prev-package))]
    (spit package-file (cheshire.core/generate-string package-resource {:pretty true}))
    (pg.repo/upsert context {:table "fhir_packages.package" :resource package-resource})
    (let [package-version (first (vals (:versions package)))
          package-version (assoc package-version :id (str (:name package-version) "@" (:version package-version)))]
      (pg.repo/upsert context {:table "fhir_packages.package_version" :resource package-version})
      (doseq [[dep-name v] (:dependencies package-version)]
        (pg.repo/upsert context {:table "fhir_packages.package_dependency"
                                 :resource {:id (java.util.UUID/randomUUID)
                                            :source_id (:id package-version)
                                            :source_name (:name package-version)
                                            :source_version (:version package-version)
                                            :destination_name (name dep-name)
                                            :destination_version v}})))
    (doseq [[k v] (:_attachments package)]
      (let [out-file (str "packages/" (:name package) "/" (name k))]
        (io/make-parents out-file)
        (decode-base64-to-file (:data v) out-file))))
  {:status 200})


;; https://marmelab.com/blog/2022/12/22/how-to-implement-web-login-in-a-private-npm-registry.html
(defn ^{:http {:path "/-/v1/login" :method :post}}
  login
  [context request]
  (println :login (slurp (:body request)))
  {:status 200
   :body {:loginUrl "http://localhost:3333/login"
          :doneUrl  "http://localhost:3333/login/done"}})

(defn ^{:http {:path "/login/done" :method :get}}
  login-done
  [context request]
  {:status 200
   :body {:token "token"}})

(defn ^{:http {:path "/-/user/:login" :method :put}}
  adduser
  [context request]
  {:status 200
   :body {}})

(system/defstart
  [context config]
  (pg/migrate-prepare context)
  (pg/migrate-up context)
  (http/register-ns-endpoints context current-ns)
  (http/register-response-hook context {:fn #'fhir.registry.response/hook})
  {})

(comment
  (http/collect-endpoints-from-ns current-ns)

  )

(def default-config
  {:services ["pg" "pg.repo" "http" "uui" "fhir.registry" "fhir.registry.gcs"
              "fhir.registry.index"
              "fhir.registry.database"]
   :http {:port (Integer/parseInt (or (System/getenv "PORT") "3333"))
          :max-body 108388608}})


;; TODO: add envs to system
(defn -main [& _args]
  (when-let [nrepl-port (System/getenv "NREPL_PORT")]
    (let [nrepl-host (or (System/getenv "NREPL_HOST") "0.0.0.0")]
      (nrepl/start-server :bind nrepl-host :port (Integer/parseInt nrepl-port))))
  (def pg-config {:database (or (System/getenv "PGDATABASE") "registry")
                  :user (or (System/getenv "PGUSER") "registry")
                  :port (Integer/parseInt (or (System/getenv "PGPORT") "5432"))
                  :host (System/getenv "PGHOST")
                  :password (System/getenv "PGPASSWORD")})
  (def context (system/start-system (assoc default-config
                                           :pg pg-config
                                           :fhir.registry.gcs {:service-account (System/getenv "GCS_SERVICE_ACCOUNT")}))))

(def sync-missed-canonicals fhir.registry.database/sync-missed-canonicals)
(def hard-update-resources fhir.registry.index/hard-update-resources)

(defn start-dev []
  (def pg-config (pgd/ensure-pg "fhir-registry"))
  (def context (system/start-system (assoc default-config :pg pg-config :fhir.registry.gcs {:service-account "./sa.json"}))))

(defn stop-dev []
  (system/stop-system context))

(comment
  (require '[system.dev :as dev])
  (dev/update-libs)

  ;; (def context (system/start-system {:pg pg-config :services ["pg"]}))

  ;; (pgd/delete-pg "fhir-registry")

  (start-dev)

  (stop-dev)

  (pg/execute! context {:sql "select count(*) from fhir_packages.canonical"})

  (start-dev)

  ;; (pg/generate-migration "fhir_packages_logs")

  (pg/migrate-up context "fhir_packages_logs")
  (pg/migrate-down context "fhir_packages_logs")

  (pg/execute! context {:sql "select * from fhir_packages.package limit 10"})

  (pg/execute! context {:sql "select lower(author) as author, count(*) from fhir_packages.package group by 1 order by 2 desc limit 50"})
  (pg/execute! context {:sql "select \"fhirVersions\", count(*) from fhir_packages.package group by 1 order by 2 desc limit 50"})
  (pg/execute! context {:sql "select lower(type) as author, count(*) from fhir_packages.package group by 1 order by 2 desc limit 50"})

  (sync-missed-canonicals context 10)

  )
