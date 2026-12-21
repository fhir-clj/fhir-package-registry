(ns fhir.registry-test
  (:require [clojure.test :refer [deftest is testing use-fixtures]]
            [clojure.string :as str]
            [fhir.registry :as registry]
            [fhir.registry.ui :as ui]
            [fhir.registry.response :as response]
            [hiccup2.core :as h]
            [pg]
            [pg.repo]
            [pg.docker :as pgd]
            [system]))

(def ^:dynamic *context* nil)

(defn with-system [t]
  (let [pg-config (pgd/ensure-pg "fhir-registry")
        ctx (system/start-system {:services ["pg" "pg.repo"] :pg pg-config})]
    (pg/migrate-prepare ctx)
    (pg/migrate-up ctx)
    (try
      (binding [*context* ctx]
        (t))
      (finally
        (system/stop-system ctx)))))

(use-fixtures :once with-system)

(def test-id "00000000-0000-0000-0000-000000000001")

(def test-resource
  {:id              test-id
   :url             "http://test.example.com/StructureDefinition/TestPatient"
   :version         "1.0.0"
   :package_name    "test.pkg"
   :package_version "9.9.9"
   :_filename       "StructureDefinition-TestPatient.json"
   :resourceType    "StructureDefinition"
   :name            "TestPatient"
   :status          "active"
   :kind            "resource"
   :description     "Test fixture resource"})

(defn insert-fixture! []
  (pg/execute! *context* {:sql ["delete from fhir_packages.canonical where id = ?" test-id]})
  (pg.repo/upsert *context* {:table "fhir_packages.canonical" :resource test-resource}))

(defn delete-fixture! []
  (pg/execute! *context* {:sql ["delete from fhir_packages.canonical where id = ?" test-id]}))

(defn extension-by-url [body url]
  (->> (get-in body [:meta :extension])
       (filter #(= url (:url %)))
       first))

(def test-ids ["test-c-001" "test-c-002" "test-c-003"])

(def test-resources
  [{:id "test-c-001"
    :url "http://test.example.com/StructureDefinition/PatientA"
    :version "1.0.0"
    :package_name "test.pkg.a" :package_version "1.0.0"
    :_filename "PatientA.json"
    :resourceType "StructureDefinition" :name "PatientA"}
   {:id "test-c-002"
    :url "http://test.example.com/StructureDefinition/PatientA"
    :version "2.0.0"
    :package_name "test.pkg.b" :package_version "2.0.0"
    :_filename "PatientA.json"
    :resourceType "StructureDefinition" :name "PatientA"}
   {:id "test-c-003"
    :url "http://test.example.com/CodeSystem/MyCS"
    :version "1.0.0"
    :package_name "test.pkg.a" :package_version "1.0.0"
    :_filename "MyCS.json"
    :resourceType "CodeSystem" :name "MyCS"}])

(defn insert-fixtures! []
  (pg/execute! *context* {:sql (into ["delete from fhir_packages.canonical where id in (?,?,?)"] test-ids)})
  (doseq [r test-resources]
    (pg.repo/upsert *context* {:table "fhir_packages.canonical" :resource r})))

(defn delete-fixtures! []
  (pg/execute! *context* {:sql (into ["delete from fhir_packages.canonical where id in (?,?,?)"] test-ids)}))

(defn json-request [params]
  {:headers {"accept" "application/json"}
   :query-params params})

(deftest canonicals-list-json-test
  (try
    (insert-fixtures!)

    (testing "filter by package-name returns wrapper {total, canonicals}"
      (let [resp (registry/canonicals *context* (json-request {:package-name "test.pkg.a"}))
            body (:body resp)]
        (is (= 200 (:status resp)))
        (is (= "application/json" (get-in resp [:headers "content-type"])))
        (is (= 2 (:total body)))
        (is (= 2 (count (:canonicals body))))))

    (testing "filter by url returns both versions"
      (let [body (:body (registry/canonicals
                         *context*
                         (json-request {:url "http://test.example.com/StructureDefinition/PatientA"})))]
        (is (= 2 (:total body)))
        (is (= #{"1.0.0" "2.0.0"} (set (map :version (:canonicals body)))))))

    (testing "filter by url + version returns one"
      (let [body (:body (registry/canonicals
                         *context*
                         (json-request {:url "http://test.example.com/StructureDefinition/PatientA"
                                        :version "2.0.0"})))]
        (is (= 1 (:total body)))
        (is (= "2.0.0" (:version (first (:canonicals body)))))))

    (testing "filter by resource-type combined with package-name"
      (let [body (:body (registry/canonicals
                         *context*
                         (json-request {:package-name "test.pkg.a"
                                        :resource-type "CodeSystem"})))]
        (is (= 1 (:total body)))
        (is (= "CodeSystem" (:resourceType (first (:canonicals body)))))))

    (testing "filter by package-version"
      (let [body (:body (registry/canonicals
                         *context*
                         (json-request {:package-name "test.pkg.b"
                                        :package-version "2.0.0"})))]
        (is (= 1 (:total body)))))

    (testing "each item has meta.extension with package coords"
      (let [body (:body (registry/canonicals
                         *context*
                         (json-request {:url "http://test.example.com/CodeSystem/MyCS"})))
            item (first (:canonicals body))
            exts (get-in item [:meta :extension])]
        (is (some #(and (= "https://get-ig.org/package-name" (:url %))
                        (= "test.pkg.a" (:valueString %))) exts))
        (is (some #(and (= "https://get-ig.org/package-version" (:url %))
                        (= "1.0.0" (:valueString %))) exts))))

    (testing "service columns are stripped from items"
      (let [body (:body (registry/canonicals
                         *context*
                         (json-request {:package-name "test.pkg.a"})))]
        (doseq [item (:canonicals body)]
          (is (not (contains? item :package_name)))
          (is (not (contains? item :package_version)))
          (is (not (contains? item :_filename))))))

    (testing "pagination: limit + page"
      (let [page1 (:body (registry/canonicals
                          *context*
                          (json-request {:package-name "test.pkg.a"
                                         :limit "1" :page "1"})))
            page2 (:body (registry/canonicals
                          *context*
                          (json-request {:package-name "test.pkg.a"
                                         :limit "1" :page "2"})))]
        (is (= 2 (:total page1)))
        (is (= 1 (count (:canonicals page1))))
        (is (= 1 (count (:canonicals page2))))
        (is (not= (:id (first (:canonicals page1)))
                  (:id (first (:canonicals page2))))
            "page=1 and page=2 must return different items")))

    (testing "?_format=json works without Accept header"
      (let [resp (registry/canonicals
                  *context*
                  {:query-params {:_format "json" :package-name "test.pkg.a"}})]
        (is (= 200 (:status resp)))
        (is (= 2 (:total (:body resp))))))

    (testing "HTML is returned by default"
      (let [resp (registry/canonicals *context* {:query-params {:package-name "test.pkg.a"}})]
        (is (= 200 (:status resp)))
        (is (re-find #"text/html" (get-in resp [:headers "content-type"])))))

    (finally
      (delete-fixtures!))))

(deftest show-canonical-json-test
  (try
    (insert-fixture!)

    (testing "JSON via Accept header"
      (let [resp (registry/show-canonical
                  *context*
                  {:route-params {:id test-id}
                   :headers {"accept" "application/json"}})]
        (is (= 200 (:status resp)))
        (is (= "application/json" (get-in resp [:headers "content-type"])))
        (let [body (:body resp)]
          (is (= "http://test.example.com/StructureDefinition/TestPatient" (:url body)))
          (is (= "1.0.0" (:version body)))
          (is (= "StructureDefinition" (:resourceType body)))
          (is (= "TestPatient" (:name body)))
          (is (= "active" (:status body)))
          (is (= test-id (:id body))
              "DB UUID preserved as id"))))

    (testing "JSON via ?_format=json"
      (let [resp (registry/show-canonical
                  *context*
                  {:route-params {:id test-id}
                   :query-params {:_format "json"}})]
        (is (= 200 (:status resp)))
        (is (map? (:body resp)))))

    (testing "Service columns are stripped"
      (let [body (:body (registry/show-canonical
                         *context*
                         {:route-params {:id test-id}
                          :headers {"accept" "application/json"}}))]
        (is (not (contains? body :package_name)))
        (is (not (contains? body :package_version)))
        (is (not (contains? body :_filename)))))

    (testing "meta.extension contains package coords"
      (let [body (:body (registry/show-canonical
                         *context*
                         {:route-params {:id test-id}
                          :headers {"accept" "application/json"}}))
            name-ext    (extension-by-url body "https://get-ig.org/package-name")
            version-ext (extension-by-url body "https://get-ig.org/package-version")]
        (is (some? name-ext))
        (is (= "test.pkg" (:valueString name-ext)))
        (is (some? version-ext))
        (is (= "9.9.9" (:valueString version-ext)))))

    (testing "404 when not found"
      (let [resp (registry/show-canonical
                  *context*
                  {:route-params {:id "00000000-0000-0000-0000-deadbeef0000"}
                   :headers {"accept" "application/json"}})]
        (is (= 404 (:status resp)))))

    (finally
      (delete-fixture!))))

(def large-id "00000000-0000-0000-0000-000000000002")

(defn html-of [resp]
  (is (= 200 (:status resp)))
  (is (str/includes? (get-in resp [:headers "content-type"]) "text/html"))
  (:body resp))

(deftest show-canonical-large-resource-test
  (let [concepts (vec (for [i (range 12000)]
                        {:code (format "C%06d" i) :display (str "Concept number " i)}))
        large    (assoc test-resource
                        :id large-id
                        :resourceType "CodeSystem"
                        :url "http://test.example.com/CodeSystem/Large"
                        :name "LargeCodeSystem"
                        :concept concepts)
        delete!  #(pg/execute! *context* {:sql ["delete from fhir_packages.canonical where id in (?, ?)" test-id large-id]})]
    (try
      (delete!)
      (pg.repo/upsert *context* {:table "fhir_packages.canonical" :resource test-resource})
      (pg.repo/upsert *context* {:table "fhir_packages.canonical" :resource large})

      (testing "the fixture is over the limit and the small one is under it"
        (is (> (registry/canonical-size *context* large-id) registry/max-rendered-resource-bytes))
        (is (< (registry/canonical-size *context* test-id) registry/max-rendered-resource-bytes))
        (is (nil? (registry/canonical-size *context* "00000000-0000-0000-0000-deadbeef0000"))))

      (testing "a small resource is rendered in the page"
        (let [html (html-of (registry/show-canonical *context* {:route-params {:id test-id}}))]
          (is (str/includes? html "Test fixture resource"))
          (is (not (str/includes? html "too large to show")))))

      (testing "a large resource is replaced by a notice with its size"
        (let [resp (registry/show-canonical *context* {:route-params {:id large-id}})
              html (html-of resp)]
          (is (str/includes? html "too large to show"))
          (is (re-find #"Its JSON is about \d+ KB\. Resources over 512 KB" html))
          (is (not (str/includes? html "C011999")) "the body of the resource is not in the page")
          (is (< (count html) 100000))
          (testing "and the page still says what the resource is"
            (is (str/includes? html "LargeCodeSystem"))
            (is (str/includes? html "http://test.example.com/CodeSystem/Large"))
            (is (str/includes? html "test.pkg")))
          (testing "and offers the JSON through a form, not a link"
            (is (re-find #"<form[^>]*action=\"/canonicals/00000000-0000-0000-0000-000000000002\"" html))
            (is (str/includes? html "name=\"_format\""))
            (is (not (str/includes? html "_format=json"))))))

      (testing "no tab of a large resource reads it whole"
        (let [read pg.repo/read]
          (with-redefs [pg.repo/read (fn [ctx opts]
                                       (if (= large-id (get-in opts [:match :id]))
                                         (throw (ex-info "the large resource was read whole" opts))
                                         (read ctx opts)))]
            (doseq [tab [nil "JSON" "FHIR Schema"]]
              (let [html (html-of (registry/show-canonical *context* {:route-params {:id large-id}
                                                                     :query-params {:tab tab}}))]
                (is (str/includes? html "too large to show") (str "tab " tab))))
            (let [html (html-of (registry/show-canonical *context* {:route-params {:id large-id}
                                                                   :query-params {:tab "Other Versions"}}))]
              ;; the only copy of its URL: the tab says so instead of offering a comparison
              (is (str/includes? html "nothing to compare it with"))
              (is (not (str/includes? html "too large to show")))))))

      (testing "the JSON API still returns a large resource whole"
        (let [resp (registry/show-canonical *context* {:route-params {:id large-id}
                                                       :query-params {:_format "json"}})]
          (is (= 200 (:status resp)))
          (is (= 12000 (count (get-in resp [:body :concept]))))))

      (testing "an unknown id is still a 404 page"
        (is (= 404 (:status (registry/show-canonical *context* {:route-params {:id "00000000-0000-0000-0000-deadbeef0000"}})))))

      (finally
        (delete!)))))

(deftest show-canonical-large-structure-definition-test
  (let [element  (fn [i] {:id (str "Patient.extension:e" i) :path "Patient.extension"
                          :short (str "Snapshot element " i " " (apply str (repeat 200 "x")))})
        large-sd (assoc test-resource
                        :id large-id
                        :url "http://test.example.com/StructureDefinition/LargePatient"
                        :name "LargePatient"
                        :type "Patient"
                        :derivation "constraint"
                        :baseDefinition "http://hl7.org/fhir/StructureDefinition/Patient"
                        :snapshot {:element (mapv element (range 2500))}
                        :differential {:element [{:id "Patient" :path "Patient"}
                                                 {:id "Patient.birthDate" :path "Patient.birthDate" :min 1}]})
        delete!  #(pg/execute! *context* {:sql ["delete from fhir_packages.canonical where id = ?" large-id]})
        tab      (fn [tab] (html-of (registry/show-canonical *context* {:route-params {:id large-id}
                                                                       :query-params {:tab tab}})))]
    (try
      (delete!)
      (pg.repo/upsert *context* {:table "fhir_packages.canonical" :resource large-sd})
      (let [size (registry/canonical-size *context* large-id)]
        (is (< registry/max-rendered-resource-bytes size registry/max-translated-resource-bytes)))

      (testing "its JSON is replaced by the notice"
        (is (str/includes? (tab "JSON") "too large to show")))

      (testing "its FHIR Schema is still shown: it is built from the small differential"
        (let [html (tab "FHIR Schema")]
          (is (not (str/includes? html "too large to show")))
          (is (str/includes? html "birthDate"))
          (is (not (str/includes? html "Snapshot element")))
          (is (< (count html) 100000))))

      (testing "over the limit of that tab the notice names that limit"
        (with-redefs [registry/max-translated-resource-bytes registry/max-rendered-resource-bytes]
          (is (str/includes? (tab "FHIR Schema") "too large to show"))))

      (finally
        (delete!)))))

(deftest show-canonical-long-string-test
  ;; The JSON highlighter used to overflow the stack on a string value of about 5000 characters.
  (let [long-text (apply str (repeat 20000 "long text "))
        delete!   #(pg/execute! *context* {:sql ["delete from fhir_packages.canonical where id = ?" large-id]})]
    (try
      (delete!)
      (pg.repo/upsert *context* {:table "fhir_packages.canonical"
                                 :resource (assoc test-resource :id large-id :description long-text)})
      (let [html (html-of (registry/show-canonical *context* {:route-params {:id large-id}}))]
        (is (str/includes? html long-text)))
      (finally
        (delete!)))))

(deftest robots-txt-test
  (let [resp (registry/robots *context* {})
        body (:body resp)
        [common seo] (str/split body #"\n\n")]
    (is (= 200 (:status resp)))
    (is (re-find #"text/plain" (get-in resp [:headers "content-type"])))

    (testing "all crawlers: tabs and the compare page are closed, requests are paced"
      (is (re-find #"(?m)^User-agent: \*$" common))
      (is (re-find #"(?m)^Disallow: /\*\?tab=$" common))
      (is (re-find #"(?m)^Disallow: /canonicals/compare$" common))
      (is (re-find #"(?m)^Disallow: /\*_format=$" common))
      (is (re-find #"(?m)^Crawl-delay: 1$" common)))

    (testing "resource and package pages stay open for all crawlers"
      (is (not (re-find #"(?m)^Disallow: /$" common)))
      (is (not (re-find #"(?m)^Disallow: /canonicals/?$" common))))

    (testing "SEO link crawlers are closed completely"
      (doseq [bot ["MJ12bot" "AhrefsBot" "DotBot" "SERankingBacklinksBot" "SemrushBot"]]
        (is (re-find (re-pattern (str "(?m)^User-agent: " bot "$")) seo)))
      (is (re-find #"(?m)^Disallow: /$" seo)))))

(defn hiccup-strings
  "All strings in a hiccup tree, in document order."
  [node]
  (cond
    (string? node) [node]
    (map? node) []
    (or (vector? node) (seq? node)) (mapcat hiccup-strings node)
    :else []))

(def order-pkg "test.pkg.order")
(def order-url "http://test.example.com/StructureDefinition/Ordered")

(defn delete-order-fixtures! []
  (pg/execute! *context* {:sql ["delete from fhir_packages.canonical where package_name = ? or url = ?" order-pkg order-url]}))

(deftest package-canonicals-order-test
  (try
    (delete-order-fixtures!)
    ;; 120 resources inserted in reverse file order, more than the tab's limit of 100
    (doseq [i (reverse (range 120))]
      (pg.repo/upsert *context* {:table "fhir_packages.canonical"
                                 :resource {:id (format "test-order-%03d" i)
                                            :url (format "http://test.example.com/ValueSet/vs-%03d" i)
                                            :version "1.0.0"
                                            :package_name order-pkg :package_version "1.0.0"
                                            :_filename (format "ValueSet-%03d.json" i)
                                            :resourceType "ValueSet"}}))
    (testing "the tab lists the first 100 files by name, not any 100"
      (let [view (registry/package-canonicals *context* {:query-params {}} {:name order-pkg :version "1.0.0"})
            files (filter #(re-matches #"ValueSet-\d+\.json" %) (hiccup-strings view))]
        (is (= (map #(format "ValueSet-%03d.json" %) (range 100)) files))))
    (testing "search inside the package keeps the order"
      (let [view (registry/package-canonicals *context* {:query-params {:search "vs-11"}} {:name order-pkg :version "1.0.0"})
            files (filter #(re-matches #"ValueSet-\d+\.json" %) (hiccup-strings view))]
        (is (= (map #(format "ValueSet-%03d.json" %) (range 110 120)) files))))
    (finally
      (delete-order-fixtures!))))

(deftest other-canonical-versions-order-test
  (try
    (delete-order-fixtures!)
    (doseq [[id version pkg] [["test-ov-1" "2.0.0" "test.pkg.a"]
                              ["test-ov-2" "1.0.0" "test.pkg.a"]
                              ["test-ov-3" "1.0.0" "test.pkg.b"]]]
      (pg.repo/upsert *context* {:table "fhir_packages.canonical"
                                 :resource {:id id :url order-url :version version
                                            :package_name pkg :package_version version
                                            :_filename "Ordered.json" :resourceType "StructureDefinition"}}))
    (testing "SQL returns versions ascending, then package name descending, as the index stores them"
      (is (= ["test-ov-3" "test-ov-2" "test-ov-1"]
             (map :id (registry/canonical-versions *context* {:url order-url})))))
    (finally
      (delete-order-fixtures!))))

(defn asset-request [version & path]
  {:uri (str "/assets/" version "/" (str/join "/" path))
   :route-params {:version version :path* (vec path)}})

(deftest assets-test
  (let [v (ui/asset-version)]
    (testing "the current version is cached for a year without revalidation"
      (let [resp (registry/assets *context* (asset-request v "app.build.css"))]
        (is (= 200 (:status resp)))
        (is (= "public, max-age=31536000, immutable" (get-in resp [:headers "Cache-Control"])))
        (is (re-find #"^text/css; charset=utf-8" (get-in resp [:headers "Content-Type"])))))

    (testing "fonts are served under the same version"
      (let [resp (registry/assets *context* (asset-request v "fonts" "inter-latin.woff2"))]
        (is (= 200 (:status resp)))
        (is (= "font/woff2" (get-in resp [:headers "Content-Type"])))
        (is (re-find #"immutable" (get-in resp [:headers "Cache-Control"])))))

    (testing "an old version gets the current file, not cached"
      (let [resp (registry/assets *context* (asset-request "000000000000" "app.js"))]
        (is (= 200 (:status resp)))
        (is (= "no-cache" (get-in resp [:headers "Cache-Control"])))))

    (testing "missing files and paths outside public are not found"
      (is (= 404 (:status (registry/assets *context* (asset-request v "nope.js")))))
      (is (= 404 (:status (registry/assets *context* (asset-request v ".." "migrations" "20250319221414_fhir_packages.sql"))))))

    (testing "the version follows the content"
      (is (re-matches #"[0-9a-f]{12}" v))
      (is (= (str "/assets/" v "/app.js") (ui/asset-url "app.js"))))

    (testing "the stylesheet loads fonts relative to itself"
      (let [css (slurp (clojure.java.io/resource "public/app.build.css"))]
        (is (not (str/includes? css "/static/fonts/")))
        (is (str/includes? css "url(fonts/inter-latin.woff2)"))))))

(defn gunzip [^bytes bs]
  (with-open [in (java.util.zip.GZIPInputStream. (java.io.ByteArrayInputStream. bs))]
    (slurp in :encoding "UTF-8")))

(def big-html (apply str "<p>Канон</p>" (repeat 300 "<li>hl7.fhir.r4.core</li>")))

(deftest response-gzip-test
  (let [html {:status 200 :headers {"content-type" "text/html; charset=utf-8"} :body big-html}
        req {:request-method :get :headers {"accept-encoding" "gzip, deflate, br"}}]
    (testing "large text bodies are compressed for clients that accept gzip"
      (let [resp (response/hook nil req html nil)]
        (is (= "gzip" (response/get-header resp "content-encoding")))
        (is (= "Accept-Encoding" (response/get-header resp "vary")))
        (is (= big-html (gunzip (:body resp))))
        (is (< (count (:body resp)) (/ (count big-html) 10)))))

    (testing "JSON is compressed too, whatever case its headers use"
      (let [resp (response/hook nil req {:status 200 :headers {"Content-Type" "application/json"} :body big-html} nil)]
        (is (= "gzip" (response/get-header resp "content-encoding")))))

    (testing "nothing is compressed for clients that do not accept gzip"
      (doseq [ae [nil "identity" "br" "gzip;q=0" "gzip; q=0.0, br"]]
        (let [resp (response/hook nil (assoc-in req [:headers "accept-encoding"] ae) html nil)]
          (is (= big-html (:body resp)) (str ae))
          (is (nil? (response/get-header resp "content-encoding")) (str ae))
          (is (= "Accept-Encoding" (response/get-header resp "vary")) (str ae)))))

    (testing "small bodies, streams and compressed bodies are left alone"
      (is (string? (:body (response/hook nil req (assoc html :body "<p>small</p>") nil))))
      (let [stream (java.io.ByteArrayInputStream. (.getBytes big-html))]
        (is (identical? stream (:body (response/hook nil req (assoc html :body stream) nil)))))
      (is (string? (:body (response/hook nil req (assoc-in html [:headers "content-encoding"] "br") nil))))
      (is (string? (:body (response/hook nil req {:status 200 :headers {"content-type" "application/gzip"} :body big-html} nil)))))))

(deftest response-htmx-cache-test
  (let [html {:status 200 :headers {"content-type" "text/html; charset=utf-8"} :body "<p>page</p>"}
        htmx {:request-method :get :headers {"hx-request" "true"}}]
    (testing "an htmx GET of a page may be kept by the browser for a minute"
      (let [resp (response/hook nil htmx html nil)]
        (is (= "private, max-age=60" (response/get-header resp "cache-control")))
        (is (= "Accept, HX-Request, HX-Target, Accept-Encoding" (response/get-header resp "vary")))))

    (testing "full page loads, errors, JSON and other methods are not cached"
      (doseq [[what req resp] [["full page" {:request-method :get :headers {}} html]
                               ["error" htmx (assoc html :status 500)]
                               ["json" htmx {:status 200 :headers {"content-type" "application/json"} :body "{}"}]
                               ["post" (assoc htmx :request-method :post) html]]]
        (is (nil? (response/get-header (response/hook nil req resp nil) "cache-control")) what)))

    (testing "a cache header set by the endpoint wins"
      (is (= "no-store" (response/get-header
                         (response/hook nil htmx (assoc-in html [:headers "Cache-Control"] "no-store") nil)
                         "cache-control"))))))

(deftest compare-labels-test
  (let [c (fn [version pkg pkg-version] {:version version :package_name pkg :package_version pkg-version})]
    (testing "each resource has its own version: the version"
      (is (= ["1.0.0" "2.0.0"] (map :label (registry/compare-labels [(c "1.0.0" "p" "1") (c "2.0.0" "p" "2")])))))
    (testing "one version, one package: the package version, not a long package@version label"
      (is (= ["0.9.0-alpha" "0.9.0-alpha-0.9.11"]
             (map :label (registry/compare-labels [(c "1.0.0" "accdr.fhir.ig.pkg" "0.9.0-alpha")
                                                   (c "1.0.0" "accdr.fhir.ig.pkg" "0.9.0-alpha-0.9.11")])))))
    (testing "no version at all: the package version"
      (is (= ["1.0.0" "1.0.1"] (map :label (registry/compare-labels [(c nil "p" "1.0.0") (c nil "p" "1.0.1")])))))
    (testing "one version in several packages: package@version"
      (is (= ["a@1.0.0" "b@1.0.0"] (map :label (registry/compare-labels [(c "1" "a" "1.0.0") (c "1" "b" "1.0.0")])))))))

(deftest compare-order-test
  (is (= [[nil "0.1"] ["1.3" "1.3.1"] ["1.4.0" "1.4.0"]]
         (->> [{:version "1.4.0" :package_version "1.4.0"} {:version nil :package_version "0.1"} {:version "1.3" :package_version "1.3.1"}]
              (registry/compare-order)
              (map (juxt :version :package_version)))))
  (testing "versions that are not semver still sort"
    (is (= 3 (count (registry/compare-order [{:version "draft"} {:version "1.0"} {:version "2.0.0"}]))))))

(deftest versioned-vals-test
  (let [cs [{:label "1" :keypath {[:a] "x"}}
            {:label "2" :keypath {}}
            {:label "3" :keypath {[:a] "x"}}
            {:label "4" :keypath {[:a] "y"}}]]
    (testing "values in the order of the resources, labels in that order too, missing as nil"
      (is (= [["x" ["1" "3"]] [nil ["2"]] ["y" ["4"]]] (registry/versioned-vals cs [:a]))))))

(def compare-ids ["test-cmp-1" "test-cmp-2" "test-cmp-3"])

(defn delete-compare-fixtures! []
  (pg/execute! *context* {:sql (into ["delete from fhir_packages.canonical where id in (?,?,?)"] compare-ids)}))

(deftest canonicals-compare-page-test
  (try
    (delete-compare-fixtures!)
    (doseq [[id pkg-version status] [["test-cmp-1" "0.10.0" "draft"]
                                     ["test-cmp-2" "0.9.0" "active"]
                                     ["test-cmp-3" "0.9.1" "active"]]]
      (pg.repo/upsert *context* {:table "fhir_packages.canonical"
                                 :resource {:id id :url "http://test.example.com/CodeSystem/cmp" :version "1.0.0"
                                            :package_name "test.pkg.compare" :package_version pkg-version
                                            :_filename "CodeSystem-cmp.json" :resourceType "CodeSystem"
                                            :name "Cmp" :status status}}))
    (let [request {:query-params {:canonicals compare-ids}}
          body    (:body (registry/canonicals-compare *context* request))]
      (testing "the page renders, labelled by package version"
        (is (str/includes? body "Compare 3 versions"))
        (is (str/includes? body ">0.10.0<"))
        (is (not (str/includes? body "1.0.0 · test.pkg.compare@"))))
      (testing "the label column no longer has a fixed width that values run under"
        (is (not (str/includes? body "w-44")))
        (is (str/includes? body "grid-template-columns: minmax(0, min(")))
      (testing "versions are listed oldest first"
        (let [i (fn [s] (str/index-of body (str "/canonicals/" s "\"")))]
          (is (< (i "test-cmp-2") (i "test-cmp-3") (i "test-cmp-1")))))
      (testing "the summary says whether anything differs"
        (is (re-find #"Identical|\d+ fields? differ" body))))
    (testing "fewer than two resources: a hint instead of a table"
      (is (str/includes? (:body (registry/canonicals-compare *context* {:query-params {:canonicals "test-cmp-1"}}))
                         "Select at least two versions")))
    (finally
      (delete-compare-fixtures!))))

(deftest pager-text-test
  (let [text (fn [opts] (-> (str (h/html (ui/pager (merge {:path "/" :per-page 100} opts))))
                            (str/replace #"<[^>]+>" "")))]
    (is (= "1 package" (text {:page 1 :shown 1 :total "1" :noun "packages"})))
    (is (= "37 packages" (text {:page 1 :shown 37 :total "37" :noun "packages"})))
    (is (= "3 broken dependencies" (text {:page 1 :shown 3 :noun "broken dependencies"})))
    (is (= "1 broken dependency" (text {:page 1 :shown 1 :noun "broken dependencies"})))
    (is (str/starts-with? (text {:page 2 :shown 100 :total "1,234" :noun "packages" :has-next? true})
                          "Showing 101–200 of 1,234 packages"))))

(deftest table-hide-below-test
  (let [t (ui/table {:columns [{:label "A"} {:label "B" :hide-below :md}]}
                    [(ui/tr (ui/td "a") (ui/td "b"))])
        cells (filter #(and (vector? %) (#{:th :td} (first %))) (tree-seq coll? seq t))]
    (testing "a hidden column hides its header and its cells"
      (is (= [false true false true]
             (map #(boolean (some-> % second :class (str/includes? "hidden md:table-cell"))) cells))))))

(deftest canonical-seo-test
  (testing "title names the resource, its type and its package; description stays short and ends with the publisher"
    (let [{:keys [title description]} (registry/canonical-seo test-resource)]
      (is (= "TestPatient · StructureDefinition · test.pkg 9.9.9" title))
      (is (= "StructureDefinition TestPatient, test.pkg 9.9.9: Test fixture resource. FHIR Package Registry by Health Samurai, makers of Aidbox." description))))

  (testing "a long resource description is cut at a word boundary"
    (let [{:keys [description]} (registry/canonical-seo (assoc test-resource :description (str/join " " (repeat 30 "word"))))]
      (is (str/includes? description "word word… FHIR Package Registry"))
      (is (< (count description) 200))))

  (testing "a resource with no name or description still gets a title"
    (let [{:keys [title description]} (registry/canonical-seo {:url "http://x/ValueSet/v" :resourceType "ValueSet" :package_name "p" :package_version "1"})]
      (is (= "http://x/ValueSet/v · ValueSet · p 1" title))
      (is (= "ValueSet http://x/ValueSet/v, p 1. FHIR Package Registry by Health Samurai, makers of Aidbox." description)))))

(deftest site-identity-test
  (try
    (insert-fixture!)
    (let [resp (registry/show-canonical *context* {:route-params {:id test-id}
                                                   :uri (str "/canonicals/" test-id "?tab=JSON")
                                                   :headers {}})
          body (:body resp)]
      (is (= 200 (:status resp)))

      (testing "the canonical page carries its own title and description"
        (is (str/includes? body "<title>TestPatient · StructureDefinition · test.pkg 9.9.9 · FHIR Package Registry</title>"))
        (is (re-find #"<meta content=\"StructureDefinition TestPatient, test.pkg 9.9.9: Test fixture resource\. FHIR Package Registry by Health Samurai, makers of Aidbox\.\" name=\"description\"" body))
        (is (re-find #"property=\"og:title\"" body)))

      (testing "one indexed address per page: the canonical link drops the query string"
        (is (str/includes? body (str "<link href=\"https://get-ig.org/canonicals/" test-id "\" rel=\"canonical\"")))
        (is (not (str/includes? body (str "https://get-ig.org/canonicals/" test-id "?tab")))))

      (testing "every page names Health Samurai visibly and as the JSON-LD publisher"
        (is (str/includes? body "Built and maintained by <a"))
        (is (str/includes? body "https://www.health-samurai.io/"))
        (is (str/includes? body "<script type=\"application/ld+json\">"))
        (is (str/includes? body "\"@type\":\"Organization\""))
        (is (str/includes? body "\"name\":\"Health Samurai\""))
        (is (str/includes? body "href=\"/about\""))))
    (finally
      (delete-fixture!))))

(deftest about-test
  (let [resp (registry/about *context* {:uri "/about" :headers {}})
        body (:body resp)]
    (is (= 200 (:status resp)))
    (is (str/includes? body "<title>About · FHIR Package Registry</title>"))
    (is (str/includes? body "Health Samurai"))
    (is (str/includes? body "Aidbox"))
    (is (str/includes? body "since 2004"))
    (is (str/includes? body "npm --registry https://fs.get-ig.org/pkgs install hl7.fhir.us.core"))
    (testing "About is in the main menu and marked as the current section"
      (is (re-find #"<a aria-current=\"page\" class=\"[^\"]*\" href=\"/about\">About</a>" body))
      (is (not (re-find #"<a aria-current=\"page\" class=\"[^\"]*\" href=\"/\">" body))))))
