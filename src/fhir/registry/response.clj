(ns fhir.registry.response
  "Response hook run on every endpoint's response.

  - gzip: text and JSON bodies are compressed here at level 6. The ingress
    compresses at level 1, which leaves a page of the canonical list at ~14 KB:
    just over what TCP sends in its first round trip, so the tail arrives one
    round trip (~125 ms from Europe) later. At level 6 it is ~11 KB. The ingress
    passes a response that is already compressed through untouched.
  - htmx responses may be kept by the browser for a minute. Links preload their
    page on hover (see app.js); the click then takes the preloaded response from
    the browser cache instead of asking the server again."
  (:require [clojure.string :as str])
  (:import [java.io ByteArrayOutputStream]
           [java.nio.charset StandardCharsets]
           [java.util.zip GZIPOutputStream]))

(def min-gzip-bytes 1024)

(def htmx-max-age-seconds 60)

(defn- header-key [headers name]
  (some (fn [k] (when (= (str/lower-case (clojure.core/name k)) name) k)) (keys headers)))

(defn get-header [response name]
  (when-let [k (header-key (:headers response) name)]
    (get-in response [:headers k])))

(defn- set-header [response name value]
  (let [k (or (header-key (:headers response) name) name)]
    (assoc-in response [:headers k] value)))

(defn- remove-header [response name]
  (if-let [k (header-key (:headers response) name)]
    (update response :headers dissoc k)
    response))

(defn- add-vary [response & names]
  (let [current (some-> (get-header response "vary") (str/split #"\s*,\s*"))
        known (set (map str/lower-case current))
        added (remove #(known (str/lower-case %)) names)]
    (if (seq added)
      (set-header response "vary" (str/join ", " (concat (remove str/blank? current) added)))
      response)))

(defn- compressible? [response]
  (and (string? (:body response))
       (re-find #"^(text/|application/(json|javascript|x-ndjson))"
                (str (get-header response "content-type")))
       (nil? (get-header response "content-encoding"))))

(defn accepts-gzip? [request]
  (let [accept (str/lower-case (str (get-in request [:headers "accept-encoding"])))]
    (and (re-find #"(^|[\s,])(gzip|\*)($|[\s,;])" accept)
         (not (re-find #"(^|[\s,])gzip\s*;\s*q=0(\.0*)?($|[\s,])" accept)))))

(defn gzip-bytes ^bytes [^String s]
  (let [out (ByteArrayOutputStream.)]
    ;; GZIPOutputStream's default is zlib's default level, 6
    (with-open [gz (GZIPOutputStream. out)]
      (.write gz (.getBytes s StandardCharsets/UTF_8)))
    (.toByteArray out)))

(defn gzip [request response]
  (if-not (compressible? response)
    response
    (let [response (add-vary response "Accept-Encoding")]
      (if (and (accepts-gzip? request)
               (>= (count (:body response)) min-gzip-bytes))
        (-> response
            (update :body gzip-bytes)
            (remove-header "content-length")
            (set-header "content-encoding" "gzip"))
        response))))

(defn htmx-cache
  "A successful htmx GET of a page may be kept for a minute. Full page loads are
  not cached, and Vary keeps the browser from answering one kind of request with
  the response to another: the server picks a whole page or a fragment by
  HX-Target, and HTML or JSON by Accept."
  [request response]
  (if (and (= :get (:request-method request))
           (= "true" (get-in request [:headers "hx-request"]))
           (= 200 (:status response 200))
           (str/starts-with? (str (get-header response "content-type")) "text/html")
           (nil? (get-header response "cache-control")))
    (-> response
        (set-header "cache-control" (str "private, max-age=" htmx-max-age-seconds))
        (add-vary "Accept" "HX-Request" "HX-Target"))
    response))

(defn hook [_context request response _opts]
  (if (map? response)
    (->> response (htmx-cache request) (gzip request))
    response))
