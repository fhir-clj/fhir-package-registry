(ns fhir.registry-test
  (:require [clojure.test :refer [deftest is testing use-fixtures]]
            [clojure.string :as str]
            [fhir.registry :as registry]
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
      (is (re-find #"(?m)^Crawl-delay: 1$" common)))

    (testing "resource and package pages stay open for all crawlers"
      (is (not (re-find #"(?m)^Disallow: /$" common)))
      (is (not (re-find #"(?m)^Disallow: /canonicals/?$" common))))

    (testing "SEO link crawlers are closed completely"
      (doseq [bot ["MJ12bot" "AhrefsBot" "DotBot" "SERankingBacklinksBot" "SemrushBot"]]
        (is (re-find (re-pattern (str "(?m)^User-agent: " bot "$")) seo)))
      (is (re-find #"(?m)^Disallow: /$" seo)))))
