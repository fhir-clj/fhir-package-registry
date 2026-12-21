(ns fhir.registry.search-test
  (:require [cheshire.core :as json]
            [clojure.test :refer [deftest is testing use-fixtures]]
            [fhir.registry :as registry]
            [fhir.registry.search :as search]
            [pg]
            [pg.repo]
            [pg.docker :as pgd]
            [system]))

(def ^:dynamic *context* nil)

(def base "http://zzqx.test/")
(defn url [& parts] (apply str base parts))

;; A base package (its name matches search/core-package-pattern), an implementation guide that
;; two other packages depend on, and those two packages.
(def core-pkg "hl7.fhir.r99.core")

(def dependencies
  [["test.zzqx.a" "1.0.0" core-pkg]
   ["test.zzqx.b" "1.0.0" "test.zzqx.a"]
   ["test.zzqx.c" "1.0.0" "test.zzqx.a"]])

(defn profile [id package version]
  {:id id :resourceType "StructureDefinition" :kind "resource"
   :url (url "StructureDefinition/zzqx-widget-profile") :version version
   :name "ZzqxWidgetProfile" :title "Zzqx Widget Profile"
   :package_name package :package_version version
   :derivation "constraint"
   :baseDefinition (url "StructureDefinition/ZzqxWidget")
   :differential {:element [{:path "ZzqxWidget.color"
                             :binding {:valueSet (str (url "ValueSet/zzqx-colors") "|2.0.0")}}]}})

(def canonicals
  [{:id "zzqx-01" :resourceType "StructureDefinition" :kind "resource" :derivation "specialization"
    :url (url "StructureDefinition/ZzqxWidget") :version "9.0.0"
    :name "ZzqxWidget" :title "Zzqx Widget"
    :package_name core-pkg :package_version "9.0.0"}
   (profile "zzqx-02" "test.zzqx.a" "1.0.0")
   (profile "zzqx-03" "test.zzqx.a" "2.0.0")
   (profile "zzqx-04" "test.zzqx.a" "3.0.0-ballot")
   {:id "zzqx-05" :resourceType "ValueSet"
    :url (url "ValueSet/zzqx-colors") :version "2.0.0"
    :name "ZzqxColors" :title "Zzqx Colors" :description "Colors a zzqx widget can have"
    :package_name "test.zzqx.a" :package_version "2.0.0"
    :compose {:include [{:system (url "CodeSystem/zzqx-color-codes")
                         :concept [{:code "ZQ-RED"}]}]}
    :expansion {:contains [{:system (url "CodeSystem/zzqx-color-codes") :code "ZQ-BLUE" :display "Azure quibble"
                            :contains [{:system (url "CodeSystem/zzqx-color-codes") :code "ZQ-TEAL" :display "Teal quibble"}]}]}}
   {:id "zzqx-06" :resourceType "CodeSystem"
    :url (url "CodeSystem/zzqx-color-codes") :version "1.0.0"
    :name "ZzqxColorCodes"
    :package_name "test.zzqx.b" :package_version "1.0.0"
    :concept [{:code "ZQ-RED" :display "Crimson quibble"
               :concept [{:code "ZQ-DARKRED" :display "Dark crimson quibble"}]}
              {:code "ZQ-BLUE" :display "Azure quibble"}]}
   {:id "zzqx-07" :resourceType "StructureDefinition" :kind "resource" :derivation "constraint"
    :url (url "StructureDefinition/zzqx-gadget") :version "1.0.0"
    :name "ZzqxGadget" :title "Zzqx Gadget"
    :package_name "test.zzqx.b" :package_version "1.0.0"
    :baseDefinition (url "StructureDefinition/ZzqxWidget")}
   {:id "zzqx-08" :resourceType "ValueSet"
    :url (url "ValueSet/2.16.840.1.999") :version "1.0.0"
    :title "Zzqx Widget Sizes"
    :package_name "test.zzqx.c" :package_version "1.0.0"}])

(defn delete-fixtures! []
  (doseq [sql ["delete from fhir_packages.canonical where url like 'http://zzqx.test/%'"
               "delete from fhir_packages.package_dependency where source_name like 'test.zzqx.%'"
               "delete from fhir_packages.canonical_ref where src_package like 'test.zzqx.%' or src_package = 'hl7.fhir.r99.core'"
               "delete from fhir_packages.canonical_ref_package where package_name like 'test.zzqx.%' or package_name = 'hl7.fhir.r99.core'"
               "delete from fhir_packages.canonical_search where url like 'http://zzqx.test/%'"
               "delete from fhir_packages.canonical_search_dirty where url like 'http://zzqx.test/%'"]]
    (pg/execute! *context* {:sql sql})))

(defn insert-fixtures! []
  (delete-fixtures!)
  (doseq [[source version destination] dependencies]
    (pg.repo/upsert *context* {:table "fhir_packages.package_dependency"
                               :resource {:id (str source "@" version "-" destination)
                                          :source_name source :source_version version
                                          :destination_name destination :destination_version "1.0.0"}}))
  (doseq [c canonicals]
    (pg.repo/upsert *context* {:table "fhir_packages.canonical" :resource c})))

(defn with-system [t]
  (let [ctx (system/start-system {:services ["pg" "pg.repo"] :pg (pgd/ensure-pg "fhir-registry")})
        ctx (system/ctx-set-log-level ctx :error)]
    (pg/migrate-prepare ctx)
    (pg/migrate-up ctx)
    (try
      (binding [*context* ctx]
        (insert-fixtures!)
        (search/refresh! ctx)
        (try (t) (finally (delete-fixtures!))))
      (finally
        (system/stop-system ctx)))))

(use-fixtures :once with-system)

(defn doc [u]
  (first (pg/execute! *context* {:sql ["select * from fhir_packages.canonical_search where url = ?" u]})))

(defn refresh
  "What a refresh did to the documents."
  []
  (select-keys (search/refresh! *context*) [:packages :rebuilt]))

(defn concepts-of [u]
  (pg/execute! *context* {:sql ["
select c.system, c.code, c.display
from fhir_packages.canonical_concept c
join fhir_packages.canonical_search s on s.id = c.doc_id
where s.url = ? order by c.code" u]}))

(defn found [q & [opts]]
  (mapv :url (search/search *context* (merge {:q q} opts))))

(deftest documents-test
  (testing "one document per URL, however many copies there are"
    (let [d (doc (url "StructureDefinition/zzqx-widget-profile"))]
      (is (= 3 (:copies d)))
      (is (= 1 (:packages d)))
      (testing "a release represents the URL, not the newer ballot"
        (is (= "2.0.0" (:package_version d)))
        (is (= "zzqx-03" (:canonical_id d))))))

  (testing "references from other packages are counted, references inside a package are not"
    (is (= 2 (:in_pkgs (doc (url "StructureDefinition/ZzqxWidget")))) "the profile in a and the gadget in b")
    (is (= 1 (:in_pkgs (doc (url "CodeSystem/zzqx-color-codes")))) "the value set in a")
    (is (= 0 (:in_pkgs (doc (url "ValueSet/zzqx-colors")))) "only the profile of the same package"))

  (testing "a version suffix on a reference is dropped"
    (is (seq (pg/execute! *context* {:sql ["select 1 as one from fhir_packages.canonical_ref where src_package = 'test.zzqx.a' and dst_url = ?"
                                           (url "ValueSet/zzqx-colors")]}))))

  (testing "dependents of the package"
    (is (= 2 (:pkg_dependents (doc (url "ValueSet/zzqx-colors")))))
    (is (= 0 (:pkg_dependents (doc (url "CodeSystem/zzqx-color-codes"))))))

  (testing "base packages and base definitions"
    (let [d (doc (url "StructureDefinition/ZzqxWidget"))]
      (is (:core d))
      (is (:base_definition d)))
    (is (not (:core (doc (url "StructureDefinition/zzqx-widget-profile")))))
    (is (not (:base_definition (doc (url "StructureDefinition/zzqx-widget-profile")))))))

(deftest search-test
  (testing "words are matched in name and title, each URL once, the base definition first"
    (let [urls (found "zzqx widget")]
      (is (= (url "StructureDefinition/ZzqxWidget") (first urls)))
      (is (= (count urls) (count (distinct urls))))
      (is (some #{(url "StructureDefinition/zzqx-widget-profile")} urls))))

  (testing "word order does not matter"
    (is (= (set (found "zzqx widget")) (set (found "widget zzqx")))))

  (testing "a resource with a meaningless URL is found by its title"
    (is (= [(url "ValueSet/2.16.840.1.999")] (found "zzqx widget sizes"))))

  (testing "words are matched in the description"
    (is (some #{(url "ValueSet/zzqx-colors")} (found "colors zzqx widget can have"))))

  (testing "a camel-case name is split into words"
    (is (= [(url "CodeSystem/zzqx-color-codes")] (found "zzqx color codes"))))

  (testing "part of a URL still works"
    (is (= [(url "CodeSystem/zzqx-color-codes")] (found "zzqx-color-co"))))

  (testing "LIKE wildcards in the query are literal"
    (is (= "%a\\%b\\_c%d%" (search/like-pattern " a%b_c  d "))))

  (testing "resource type filter"
    (is (= #{"ValueSet"}
           (set (map :resourceType (search/search *context* {:q "zzqx" :resource-type "ValueSet"}))))))

  (testing "every row carries the total"
    (let [rows (search/search *context* {:q "zzqx" :limit 2})]
      (is (= 2 (count rows)))
      (is (= 6 (:total (first rows))))))

  (testing "without a query the most authoritative resources come first"
    (let [rows (search/search *context* {:limit 5})]
      (is (= 5 (count rows)))
      (is (apply >= (map :authority rows))))))

(deftest refresh-test
  (testing "nothing to do after a refresh"
    (is (= {:packages 0 :rebuilt false} (refresh))))

  (testing "a reloaded package is picked up: URLs that disappeared with it are removed, new ones appear"
    (let [sizes (last canonicals)]
      (try
        (pg/execute! *context* {:sql ["delete from fhir_packages.canonical where id = ?" (:id sizes)]})
        (search/package-loaded! *context* (:package_name sizes) (:package_version sizes))
        (is (= {:packages 0 :rebuilt :queued} (refresh)))
        (is (nil? (doc (:url sizes))))
        (finally
          (pg.repo/upsert *context* {:table "fhir_packages.canonical" :resource sizes})
          (search/package-loaded! *context* (:package_name sizes) (:package_version sizes))
          (is (= {:packages 1 :rebuilt :queued} (refresh)))
          (is (some? (doc (:url sizes)))))))))

(deftest full-rebuild-test
  (testing "a full rebuild gives the same documents as the per-package updates did"
    (let [docs   (fn [] (pg/execute! *context* {:sql "select * from fhir_packages.canonical_search where url like 'http://zzqx.test/%' order by url"}))
          before (docs)]
      (search/rebuild-docs! *context*)
      (is (= 6 (count before)))
      (is (= before (docs)))))

  (testing "a new formula version makes the next refresh a full one"
    (with-redefs [search/docs-version "test-next"]
      (is (= {:packages 0 :rebuilt :full} (refresh)))
      (is (= "test-next" (search/built-version *context*))))
    (is (= {:packages 0 :rebuilt :full} (refresh)))
    (is (= {:packages 0 :rebuilt false} (refresh)))))

(deftest html-list-test
  (let [page (fn [params] (registry/find-canonicals *context* {:query-params params}))]
    (testing "a word query is answered by the ranked search"
      (let [{:keys [rows ranked? total]} (page {:search "zzqx widget profile"})]
        (is ranked?)
        (is (= 1 total))
        (is (= "zzqx-03" (:id (first rows))))))

    (testing "a query with a version falls back to the search over every copy"
      (let [{:keys [rows ranked?]} (page {:search "zzqx-widget-profile 1.0.0"})]
        (is (not ranked?))
        (is (= ["zzqx-02"] (mapv :id rows)))))

    (testing "exact filters use the search over every copy"
      (let [{:keys [rows ranked?]} (page {:package-name "test.zzqx.a" :package-version "2.0.0"})]
        (is (not ranked?))
        (is (= #{"zzqx-03" "zzqx-05"} (set (map :id rows))))))

    (testing "a page past the end of a ranked result is empty"
      (let [{:keys [rows ranked?]} (page {:search "zzqx widget" :page "5"})]
        (is ranked?)
        (is (empty? rows))))))

(deftest json-api-test
  (let [api (fn [params]
              (let [resp (registry/canonicals-search *context* {:query-params params})]
                (assoc resp :json (json/parse-string (:body resp) keyword))))]
    (testing "a query returns ranked results as JSON"
      (let [{:keys [status headers json]} (api {:q "zzqx widget profile"})
            hit (first (:results json))]
        (is (= 200 status))
        (is (= "application/json" (get headers "content-type")))
        (is (= {:query "zzqx widget profile" :total 1 :page 1 :limit 20} (dissoc json :results)))
        (is (= {:url          (url "StructureDefinition/zzqx-widget-profile")
                :resourceType "StructureDefinition"
                :name         "ZzqxWidgetProfile"
                :title        "Zzqx Widget Profile"
                :version      "2.0.0"
                :package      {:name "test.zzqx.a" :version "2.0.0"}
                :packages     1
                :copies       3
                :id           "zzqx-03"
                :links        {:resource "/canonicals/zzqx-03?_format=json"
                               :copies   "/canonicals?url=http%3A%2F%2Fzzqx.test%2FStructureDefinition%2Fzzqx-widget-profile&_format=json"}}
               (dissoc hit :score)))
        (is (pos? (:score hit)))))

    (testing "results come best first, and the score says so"
      (let [results (:results (:json (api {:q "zzqx widget"})))]
        (is (= (url "StructureDefinition/ZzqxWidget") (:url (first results))))
        (is (apply >= (map :score results)))))

    (testing "text and search are accepted as the query too"
      (is (= 1 (:total (:json (api {:text "zzqx widget profile"})))))
      (is (= 1 (:total (:json (api {:search "zzqx widget profile"}))))))

    (testing "resource type, limit and page"
      (let [page1 (:json (api {:q "zzqx" :limit "2"}))
            page2 (:json (api {:q "zzqx" :limit "2" :page "2"}))
            past  (:json (api {:q "zzqx" :limit "2" :page "9"}))]
        (is (= [6 6 6] (map :total [page1 page2 past])))
        (is (= [2 2 0] (map (comp count :results) [page1 page2 past])))
        (is (empty? (filter (set (map :url (:results page1))) (map :url (:results page2))))))
      (is (= #{"ValueSet"} (set (map :resourceType (:results (:json (api {:q "zzqx" :resource-type "ValueSet"})))))))
      (is (= 100 (:limit (:json (api {:q "zzqx" :limit "5000"}))))))

    (testing "nothing found is an empty list, not an error"
      (let [{:keys [status json]} (api {:q "zzqx nosuchword"})]
        (is (= 200 status))
        (is (= 0 (:total json)))
        (is (= [] (:results json)))))

    (testing "without a query the most authoritative resources are listed"
      (let [json (:json (api {:limit "3"}))]
        (is (= 3 (count (:results json))))
        (is (not (contains? json :query)))))))

(deftest concepts-test
  (let [system  (url "CodeSystem/zzqx-color-codes")
        colors  (url "ValueSet/zzqx-colors")]
    (testing "a code system gives its concepts at every depth"
      (is (= [{:system system :code "ZQ-BLUE" :display "Azure quibble"}
              {:system system :code "ZQ-DARKRED" :display "Dark crimson quibble"}
              {:system system :code "ZQ-RED" :display "Crimson quibble"}]
             (concepts-of system))))

    (testing "a value set gives what it lists and what its expansion holds"
      (is (= [{:system system :code "ZQ-BLUE" :display "Azure quibble"}
              {:system system :code "ZQ-RED" :display nil}
              {:system system :code "ZQ-TEAL" :display "Teal quibble"}]
             (concepts-of colors))))

    (testing "a code finds the resources that hold it, whatever its case"
      (is (= #{system colors} (set (found "zq-red"))))
      (is (= [colors] (found "ZQ-TEAL")))
      (let [hit (first (search/search *context* {:q "ZQ-TEAL"}))]
        (is (:code_hit hit))
        (is (= 1 (:concept_hits hit)))
        (is (= [{:system system :code "ZQ-TEAL" :display "Teal quibble"}] (:concepts hit)))))

    (testing "words of a display find them too"
      (is (= [system] (found "crimson quibble")))
      (is (= 2 (:concept_hits (first (search/search *context* {:q "crimson quibble"})))))
      (is (= #{system colors} (set (found "azure quibbles")))))

    (testing "words from different concepts find the resource, which then shows no concept"
      (let [hit (first (search/search *context* {:q "teal azure quibble"}))]
        (is (= colors (:url hit)))
        (is (:display_hit hit))
        (is (= 0 (:concept_hits hit)))))

    (testing "concepts read before their words were kept get them from the stored concepts"
      (pg/execute! *context* {:sql ["update fhir_packages.canonical_search set concept_words = null where url = ?" system]})
      (is (= [] (found "crimson quibble")) "the words, not the concepts, find the resource")
      (is (= 1 (search/fill-concept-words! *context*)))
      (is (= [system] (found "crimson quibble")))
      (is (= 0 (search/fill-concept-words! *context*))))

    (testing "a resource found by its name carries no concepts"
      (let [hit (first (search/search *context* {:q "zzqx colors"}))]
        (is (= colors (:url hit)))
        (is (= 0 (:concept_hits hit)))
        (is (nil? (:concepts hit)))))

    (testing "the resource type filter applies to concept matches"
      (is (= [system] (found "zq-red" {:resource-type "CodeSystem"}))))

    (testing "nothing is read twice"
      (is (= {:docs 0 :concepts 0} (search/sync-concepts! *context*))))

    (testing "a reloaded copy is read again, and concepts that are gone leave the search"
      (let [cs (first (filter #(= "zzqx-06" (:id %)) canonicals))]
        (try
          (pg.repo/upsert *context* {:table "fhir_packages.canonical"
                                     :resource (assoc cs :id "zzqx-06b" :concept [{:code "ZQ-GREEN" :display "Verdant quibble"}])})
          (pg/execute! *context* {:sql ["delete from fhir_packages.canonical where id = 'zzqx-06'"]})
          (search/package-loaded! *context* "test.zzqx.b" "1.0.0")
          (is (= 1 (:concept-docs (search/refresh! *context*))))
          (is (= ["ZQ-GREEN"] (map :code (concepts-of system))))
          (is (= [colors] (found "zq-red")))
          (is (= [system] (found "verdant quibble")))
          (finally
            (pg/execute! *context* {:sql ["delete from fhir_packages.canonical where id = 'zzqx-06b'"]})
            (pg.repo/upsert *context* {:table "fhir_packages.canonical" :resource cs})
            (search/package-loaded! *context* "test.zzqx.b" "1.0.0")
            (search/refresh! *context*)))
        (is (= 3 (count (concepts-of system))))))

    (testing "the JSON API shows which concepts matched"
      (let [resp (registry/canonicals-search *context* {:query-params {:q "ZQ-TEAL"}})
            hit  (first (:results (json/parse-string (:body resp) keyword)))]
        (is (= colors (:url hit)))
        (is (= {:matched 1 :examples [{:system system :code "ZQ-TEAL" :display "Teal quibble"}]}
               (:concepts hit)))))))
