(ns fhir.registry.ui
  "Design-system components for the registry UI.

  Every view is built from these functions; none of them should be re-implemented
  inline. They emit hiccup styled with the semantic tokens declared in
  resources/public/app.css (ported from the Health Samurai site design system).

  Conventions:
    - colors: semantic tokens only (text-text-secondary, bg-bg-secondary, border-border-secondary)
    - type:   .typo-* classes
    - states: every interactive element has hover + focus-visible; every region
              that loads over htmx has a visible busy state (see app.js)"
  (:require
   [cheshire.core :as json]
   [clj-yaml.core :as yaml]
   [clojure.java.io :as io]
   [clojure.string :as str]
   [hiccup2.core :as h]
   [ring.util.codec :as codec]
   [uui.heroicons :as ico]))

(def app-name "FHIR Package Registry")

(def repo-url "https://github.com/fhir-clj/fhir-package-registry")

(defn cls
  "Joins class fragments, skipping nils: (cls \"a\" (when x \"b\"))."
  [& parts]
  (str/join " " (remove str/blank? (flatten parts))))

;; ── Static assets ───────────────────────────────────────────────────────────

(def asset-files
  "Files under resources/public that pages load from /assets/<version>/. The
  version is a hash of their content, so browsers may cache these URLs forever.
  The stylesheet refers to the fonts by relative URL, so they share its version."
  ["app.build.css" "app.js" "htmx.min.js" "htmx-ext-preload.min.js"
   "fonts/inter-latin.woff2" "fonts/inter-latin-ext.woff2" "fonts/inter-cyrillic.woff2"
   "fonts/jetbrains-mono-latin.woff2" "fonts/jetbrains-mono-latin-ext.woff2"
   "fonts/jetbrains-mono-cyrillic.woff2"])

(defn- content-hash [urls]
  (let [md (java.security.MessageDigest/getInstance "SHA-256")]
    (doseq [^java.net.URL url urls]
      (with-open [in (io/input-stream url)]
        (.update md (.readAllBytes in))))
    (subs (format "%064x" (BigInteger. 1 (.digest md))) 0 12)))

(def ^:private version-cache (atom nil))

(defn asset-version
  "Hash of the asset files. In the jar they never change, so it is computed once;
  from source files (development) it is recomputed when a file's mtime changes."
  []
  (let [urls  (keep #(io/resource (str "public/" %)) asset-files)
        stamp (when (some #(= "file" (.getProtocol ^java.net.URL %)) urls)
                (mapv #(.lastModified (io/file %)) urls))
        {cached-stamp :stamp v :version} @version-cache]
    (if (and v (= stamp cached-stamp))
      v
      (:version (reset! version-cache {:stamp stamp :version (content-hash urls)})))))

(defn asset-url [path]
  (str "/assets/" (asset-version) "/" path))

;; ── Responses ───────────────────────────────────────────────────────────────

(defn hx-target
  "Id of the element htmx is about to replace, nil for a full page load or boosted navigation."
  [request]
  (get-in request [:headers "hx-target"]))

(defn html-response
  ([body] (html-response 200 body))
  ([status body]
   {:status status
    :headers {"content-type" "text/html; charset=utf-8"}
    :body (str (h/html body))}))

(defn fragment
  "Response for an htmx partial swap."
  ([body] (fragment 200 body))
  ([status body] (html-response status body)))

(defn url
  "Path plus query string; nil and blank params are dropped."
  [path params]
  (let [params (into {} (remove (fn [[_ v]] (or (nil? v) (and (string? v) (str/blank? v))))) params)]
    (if (seq params)
      (str path "?" (codec/form-encode params))
      path)))

;; ── Primitives ──────────────────────────────────────────────────────────────

(defn spinner
  "Indeterminate progress. Used inside inputs and buttons while a request is in flight."
  [& [class]]
  [:svg {:class (cls "animate-spin" (or class "size-4 text-text-tertiary"))
         :xmlns "http://www.w3.org/2000/svg" :fill "none" :viewBox "0 0 24 24" :aria-hidden "true"}
   [:circle {:class "opacity-25" :cx "12" :cy "12" :r "10" :stroke "currentColor" :stroke-width "4"}]
   [:path {:class "opacity-75" :fill "currentColor"
           :d "M4 12a8 8 0 0 1 8-8V0C5.373 0 0 5.373 0 12h4Zm2 5.291A7.962 7.962 0 0 1 4 12H0c0 3.042 1.135 5.824 3 7.938l3-2.647Z"}]])

(def ^:private badge-variants
  {:gray    "bg-bg-secondary text-text-secondary border-border-secondary"
   :success "bg-bg-success-primary text-text-success-secondary border-border-success-secondary"
   :warning "bg-bg-warning-primary text-text-warning-secondary border-border-warning-secondary"
   :error   "bg-bg-error-primary text-text-error-secondary border-border-error-secondary"
   :info    "bg-bg-info-primary text-text-info-secondary border-border-info-secondary"})

(defn badge
  "Small status / metadata pill. variant: :gray :success :warning :error :info
  Brand red is reserved for navigation and primary actions, so it never reads as an error."
  [variant & content]
  (into [:span {:class (cls "typo-ui-label inline-flex items-center gap-1 whitespace-nowrap rounded-md border px-1.5 py-0.5"
                            (get badge-variants variant (:gray badge-variants)))}]
        content))

(def ^:private button-variants
  {:primary   "bg-primary text-white shadow-xs hover:bg-primary-dark"
   :secondary "bg-bg-primary text-text-primary shadow-xs ring-1 ring-inset ring-border-primary hover:bg-bg-secondary"
   :ghost     "text-fg-secondary hover:bg-bg-tertiary hover:text-text-primary"})

(defn button-class [variant]
  (cls "inline-flex cursor-pointer items-center justify-center gap-x-1.5 rounded-md px-2.5 py-1.5 text-sm font-semibold transition-colors disabled:cursor-not-allowed disabled:opacity-50"
       (get button-variants variant (:secondary button-variants))))

(defn button
  "attrs with :href renders a link, otherwise a <button>. variant: :primary :secondary :ghost"
  [variant attrs & content]
  (into [(if (:href attrs) :a :button)
         (merge (when-not (:href attrs) {:type "button"})
                attrs
                {:class (cls (button-class variant) (:class attrs))})]
        content))

(defn link
  "Reference link (blue). For the primary entity of a row use `entity-link`."
  [href & content]
  (into [:a {:href href :class "text-text-link hover:text-text-link_hover hover:underline"}] content))

(defn entity-link
  "The main thing a row is about: dark and medium weight, brand on hover."
  [href & content]
  (into [:a {:href href :class "font-medium text-text-primary hover:text-primary hover:underline"}] content))

(defn mono [& content]
  (into [:span {:class "font-mono text-[13px]"}] content))

;; ── Page chrome ─────────────────────────────────────────────────────────────

(def ^:private nav-items
  [[:packages   "/"           "Packages"]
   [:canonicals "/canonicals" "Canonicals"]
   [:timeline   "/timeline"   "Timeline"]
   [:problems   "/problems"   "Problems"]
   [:about      "/about"      "About"]])

(defn- active-section [request]
  (let [uri (or (:uri request) "/")]
    (cond
      (str/starts-with? uri "/canonicals") :canonicals
      (str/starts-with? uri "/timeline")   :timeline
      (str/starts-with? uri "/problems")   :problems
      (= uri "/about")                     :about
      :else                                :packages)))

(def ^:private logo-mark
  [:span {:class "flex size-7 items-center justify-center rounded-md bg-primary text-white"}
   (ico/fire "size-4.5")])

(def ^:private github-icon
  [:svg {:class "size-5" :viewBox "0 0 24 24" :fill "currentColor" :aria-hidden "true"}
   [:path {:fill-rule "evenodd" :clip-rule "evenodd"
           :d "M12 2C6.477 2 2 6.484 2 12.017c0 4.425 2.865 8.18 6.839 9.504.5.092.682-.217.682-.483 0-.237-.008-.868-.013-1.703-2.782.605-3.369-1.343-3.369-1.343-.454-1.158-1.11-1.466-1.11-1.466-.908-.62.069-.608.069-.608 1.003.07 1.531 1.032 1.531 1.032.892 1.53 2.341 1.088 2.91.832.092-.647.35-1.088.636-1.338-2.22-.253-4.555-1.113-4.555-4.951 0-1.093.39-1.988 1.029-2.688-.103-.253-.446-1.272.098-2.65 0 0 .84-.27 2.75 1.026A9.564 9.564 0 0 1 12 6.844a9.59 9.59 0 0 1 2.504.337c1.909-1.296 2.747-1.027 2.747-1.027.546 1.379.202 2.398.1 2.651.64.7 1.028 1.595 1.028 2.688 0 3.848-2.339 4.695-4.566 4.943.359.309.678.92.678 1.855 0 1.338-.012 2.419-.012 2.747 0 .268.18.58.688.482A10.02 10.02 0 0 0 22 12.017C22 6.484 17.522 2 12 2Z"}]])

(defn- header [request]
  (let [active (active-section request)]
    [:header {:class "sticky top-0 z-40 border-b border-border-secondary bg-bg-primary/95 backdrop-blur"}
     [:div {:class "mx-auto flex h-14 max-w-7xl items-center gap-4 px-4 sm:gap-8 sm:px-6 lg:px-8"}
      [:a {:href "/" :class "flex shrink-0 items-center gap-2.5" :aria-label (str app-name " — home")}
       logo-mark
       [:span {:class "typo-ui-title hidden text-text-primary sm:block"} app-name]]
      [:nav {:class "flex h-full min-w-0 flex-1 items-stretch gap-4 overflow-x-auto sm:gap-6" :aria-label "Main"}
       (for [[id href label] nav-items]
         [:a (cond-> {:href href
                      :class (cls "flex shrink-0 items-center border-b-2 text-sm font-medium transition-colors"
                                  (if (= id active)
                                    "border-primary text-text-primary"
                                    "border-transparent text-text-secondary hover:border-border-primary hover:text-text-primary"))}
               (= id active) (assoc :aria-current "page"))
          label])]
      [:a {:href repo-url :target "_blank" :rel "noopener"
           :hx-boost "false"
           :class "hidden shrink-0 text-text-tertiary transition-colors hover:text-text-primary sm:block"
           :aria-label "Source on GitHub"}
       github-icon]]]))

;; ── Site identity (SEO) ─────────────────────────────────────────────────────
;; Who runs the registry. Crawlers index the canonical pages, so the attribution
;; is rendered in the shared shell: visible in the footer, in <head> as the
;; description / Open Graph tags, and as JSON-LD that names the publisher.

(def site-url "https://get-ig.org")

(def default-description
  "npm-compatible FHIR package registry with search over every profile, extension, value set and code system. By Health Samurai, makers of the Aidbox FHIR server.")

(def health-samurai-url "https://www.health-samurai.io/")
(def aidbox-url "https://www.health-samurai.io/fhir-server")

(defn- external-link [href text]
  [:a {:href href :target "_blank" :rel "noopener" :hx-boost "false" :class "hover:text-text-primary"} text])

(def ^:private json-ld
  (json/generate-string
   {"@context" "https://schema.org"
    "@graph"
    [{"@type"       "Organization"
      "@id"         (str health-samurai-url "#organization")
      "name"        "Health Samurai"
      "url"         health-samurai-url
      "logo"        "https://www.health-samurai.io/assets/images/favicons/apple-touch-icon.png"
      "sameAs"      ["https://github.com/HealthSamurai"
                     "https://www.linkedin.com/company/health-samurai/"]
      "description" "Health Samurai builds Aidbox, a FHIR server and platform for healthcare developers, and other FHIR-native products for healthcare interoperability."}
     {"@type"       "WebSite"
      "@id"         (str site-url "/#website")
      "url"         (str site-url "/")
      "name"        (str "get-ig.org · " app-name)
      "description" "npm-compatible registry of FHIR packages and implementation guides with search over every canonical resource."
      "publisher"   {"@id" (str health-samurai-url "#organization")}
      "potentialAction" {"@type"       "SearchAction"
                         "target"      (str site-url "/canonicals?search={search_term_string}")
                         "query-input" "required name=search_term_string"}}
     {"@type"               "SoftwareApplication"
      "name"                app-name
      "applicationCategory" "DeveloperApplication"
      "operatingSystem"     "Any"
      "url"                 (str site-url "/")
      "codeRepository"      repo-url
      "author"              {"@id" (str health-samurai-url "#organization")}
      "offers"              {"@type" "Offer" "price" "0" "priceCurrency" "USD"}}]}))

(defn- page-url
  "Absolute URL of the request without its query string: one indexed address per page
  (?tab= and _format= variants are closed in robots.txt as well)."
  [request]
  (str site-url (first (str/split (or (:uri request) "/") #"\?" 2))))

(defn- footer []
  [:footer {:class "mt-16 border-t border-border-secondary"}
   [:div {:class "typo-ui-caption mx-auto flex max-w-7xl flex-wrap items-center gap-x-6 gap-y-2 px-4 py-6 text-text-secondary sm:px-6 lg:px-8"}
    [:span "npm-compatible registry for FHIR packages"]
    [:code {:class "font-mono text-text-tertiary"} "npm --registry https://fs.get-ig.org/pkgs"]
    [:div {:class "flex-1"}]
    (external-link repo-url "GitHub")
    [:p {:class "basis-full text-text-tertiary"}
     "Built and maintained by " (external-link health-samurai-url "Health Samurai")
     ", the team behind " (external-link aidbox-url "Aidbox")
     ", a FHIR server and platform for healthcare developers. Source code on "
     (external-link repo-url "GitHub") ". "
     [:a {:href "/about" :class "hover:text-text-primary"} "About this registry"] "."]]])

(def ^:private favicon
  (str "data:image/svg+xml,"
       (codec/url-encode
        (str "<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 32 32'>"
             "<rect width='32' height='32' rx='7' fill='#ea4a35'/>"
             "<path fill='#fff' transform='translate(6 6) scale(.833)' fill-rule='evenodd' d='M12.963 2.286a.75.75 0 0 0-1.071-.136 9.742 9.742 0 0 0-3.539 6.176 7.547 7.547 0 0 1-1.705-1.715.75.75 0 0 0-1.152-.082A9 9 0 1 0 15.68 4.534a7.46 7.46 0 0 1-2.717-2.248ZM15.75 14.25a3.75 3.75 0 1 1-7.313-1.172c.628.465 1.35.81 2.133 1a5.99 5.99 0 0 1 1.925-3.546 3.75 3.75 0 0 1 3.255 3.718Z'/>"
             "</svg>"))))

(defn- document [request title description content]
  (let [full-title  (if title (str title " · " app-name) app-name)
        description (or description default-description)
        url         (page-url request)]
    [:html {:lang "en"}
     [:head
      [:meta {:charset "utf-8"}]
      [:meta {:name "viewport" :content "width=device-width, initial-scale=1"}]
      [:title full-title]
      [:meta {:name "description" :content description}]
      [:link {:rel "canonical" :href url}]
      [:meta {:property "og:site_name" :content (str "get-ig.org · " app-name " by Health Samurai")}]
      [:meta {:property "og:type" :content "website"}]
      [:meta {:property "og:title" :content full-title}]
      [:meta {:property "og:description" :content description}]
      [:meta {:property "og:url" :content url}]
      [:meta {:name "twitter:card" :content "summary"}]
      [:script {:type "application/ld+json"} (h/raw json-ld)]
      [:link {:rel "icon" :href favicon}]
      [:link {:rel "preload" :href (asset-url "fonts/inter-latin.woff2") :as "font" :type "font/woff2" :crossorigin "anonymous"}]
      [:link {:rel "stylesheet" :href (asset-url "app.build.css")}]
      [:script {:src (asset-url "htmx.min.js")}]
      [:script {:src (asset-url "htmx-ext-preload.min.js")}]
      [:script {:src (asset-url "app.js")}]]
     [:body {:hx-boost "true" :hx-ext "preload"}
      [:a {:href "#main"
           :class "sr-only focus:not-sr-only focus:absolute focus:left-4 focus:top-2 focus:z-50 focus:rounded-md focus:bg-bg-primary focus:px-3 focus:py-2 focus:shadow-dropdown"}
       "Skip to content"]
      [:div#progress {:role "progressbar" :aria-label "Loading" :aria-hidden "true"} [:div]]
      (header request)
      [:main#main {:class "mx-auto min-h-[60vh] max-w-7xl px-4 py-8 sm:px-6 lg:px-8"} content]
      (footer)
      [:div#toasts {:class "pointer-events-none fixed bottom-4 right-4 z-50 flex flex-col gap-2" :aria-live "polite"}]]]))

(defn page
  "Full page response. opts: {:title \"…\" :description \"…\" :status 200}
  :description is the meta / Open Graph description; the site default when omitted."
  [request {:keys [title description status]} & content]
  {:status (or status 200)
   :headers {"content-type" "text/html; charset=utf-8"}
   :body (str "<!DOCTYPE html>\n" (h/html (document request title description content)))})

(defn breadcrumbs
  "(breadcrumbs [\"/\" \"Packages\"] [\"/hl7.fhir.us.core\" \"hl7.fhir.us.core\"] [nil \"8.0.0\"])
  The last crumb is the current page and is not a link."
  [& crumbs]
  [:nav {:aria-label "Breadcrumb" :class "mb-4"}
   (into [:ol {:role "list" :class "flex min-w-0 flex-wrap items-center gap-x-1.5 gap-y-1 text-sm"}]
         (map-indexed
          (fn [idx [href label]]
            (let [last? (= idx (dec (count crumbs)))]
              [:li {:class "flex min-w-0 items-center gap-1.5"}
               (when (pos? idx) (ico/chevron-right "size-4 shrink-0 text-text-tertiary" :sm))
               (if (or last? (nil? href))
                 [:span {:class "truncate font-medium text-text-primary" :aria-current "page" :title label} label]
                 [:a {:href href :title label :class "truncate font-medium text-text-secondary hover:text-text-primary"} label])]))
          crumbs))])

(defn page-header
  "Title block of a page.
  opts: {:title … :subtitle … :badges [..] :actions [..] :mono? true}"
  [{:keys [title subtitle badges actions mono?]}]
  [:div {:class "mb-6 flex flex-col gap-x-6 gap-y-3 sm:flex-row sm:items-start sm:justify-between"}
   [:div {:class "min-w-0 flex-1"}
    [:div {:class "flex flex-wrap items-center gap-x-3 gap-y-2"}
     ;; JetBrains Mono ships 400–500 only: medium avoids a synthesised bold.
     [:h1 {:class (cls "typo-page-title min-w-0 max-w-full [overflow-wrap:anywhere] text-text-primary" (when mono? "font-mono font-medium tracking-[-0.5px]"))} title]
     (seq badges)]
    (when subtitle
      [:p {:class "typo-body14 mt-2 max-w-3xl text-text-secondary"} subtitle])]
   (when (seq actions)
     (into [:div {:class "flex shrink-0 items-center gap-2"}] actions))])

(defn section-title [& content]
  (into [:h2 {:class "typo-ui-title mb-3 text-text-primary"}] content))

(defn card
  "Bordered surface. opts: {:title … :actions … :class …}"
  [{:keys [title actions class]} & content]
  [:section {:class (cls "overflow-hidden rounded-xl border border-border-secondary bg-bg-primary" class)}
   (when (or title actions)
     [:div {:class "flex items-center justify-between gap-4 border-b border-border-secondary bg-bg-secondary px-4 py-2.5"}
      [:h2 {:class "typo-eyebrow text-text-secondary"} title]
      actions])
   content])

(defn stat
  "A single figure with its label, for the row of totals at the top of a page."
  [label value]
  [:div {:class "flex items-baseline gap-2"}
   [:dd {:class "text-sm font-semibold tabular-nums text-text-primary"} value]
   [:dt {:class "text-sm text-text-secondary"} label]])

(defn stats [& items]
  (into [:dl {:class "flex flex-wrap gap-x-6 gap-y-1"}] items))

(defn description-list
  "Label / value pairs in a sidebar. Rows with a nil value are skipped."
  [& pairs]
  (into [:dl {:class "divide-y divide-border-secondary"}]
        (for [[label value] (partition 2 pairs)
              :when (and value (not (and (string? value) (str/blank? value))))]
          [:div {:class "flex items-start justify-between gap-4 px-4 py-2.5"}
           [:dt {:class "shrink-0 text-sm text-text-secondary"} label]
           [:dd {:class "min-w-0 break-words text-right text-sm text-text-primary"} value]])))

;; ── Feedback ────────────────────────────────────────────────────────────────

(defn empty-state
  "Shown instead of an empty list. Always says why it is empty and what to do next."
  [{:keys [icon title description action]}]
  [:div {:class "px-6 py-14 text-center"}
   [:div {:class "mx-auto flex size-10 items-center justify-center rounded-full bg-bg-tertiary text-text-tertiary"}
    (or icon (ico/magnifying-glass "size-5" :outline))]
   [:div {:class "mt-3 text-sm font-semibold text-text-primary"} title]
   (when description [:p {:class "mx-auto mt-1 max-w-md text-sm text-text-secondary"} description])
   (when action [:div {:class "mt-5"} action])])

(defn alert
  "Inline message. variant: :error :warning :info"
  [variant title & content]
  (let [[box dot] (case variant
                    :error   ["border-border-error-secondary bg-bg-error-primary" "bg-dot-error"]
                    :warning ["border-border-warning-secondary bg-bg-warning-primary" "bg-dot-warning"]
                    ["border-border-info-secondary bg-bg-info-primary" "bg-text-link"])]
    [:div {:class (cls "flex items-start gap-3 rounded-md border p-4" box) :role "alert"}
     [:span {:class (cls "mt-1.5 size-2 shrink-0 rounded-full" dot)}]
     [:div {:class "min-w-0"}
      [:div {:class "text-sm font-semibold text-text-primary"} title]
      (when (seq content) (into [:div {:class "mt-1 text-sm text-fg-secondary"}] content))]]))

(defn not-found
  "404 page. `what` names the missing thing: \"Package hl7.foo\"."
  [request what & [hint]]
  (page request {:title "Not found" :status 404}
        (empty-state
         {:icon (ico/face-frown "size-5" :outline)
          :title (str what " was not found")
          :description (or hint "It may have been removed, or the link is mistyped.")
          :action (button :secondary {:href "/"} "Browse packages")})))

;; ── Tabs ────────────────────────────────────────────────────────────────────

(defn tabs
  "Tabbed region that swaps itself over htmx (?tab=<key>) and still works as plain links.
  Each tab: {:key \"Canonicals\" :label \"Canonicals\" :count 12 :view (fn [] hiccup)}
  The first tab is the default."
  [request tab-defs]
  (let [current (or (some #(when (= (:key %) (get-in request [:query-params :tab])) %) tab-defs)
                    (first tab-defs))]
    [:div#tab
     [:div {:class "border-b border-border-secondary"}
      [:nav {:class "-mb-px flex gap-4 overflow-x-auto sm:gap-6" :aria-label "Tabs"}
       (for [{:keys [key label count]} tab-defs
             :let [active? (= key (:key current))]]
         [:a (cond-> {:href (str "?tab=" (codec/url-encode key))
                      :hx-target "#tab"
                      :hx-swap "outerHTML show:none"
                      :class (cls "flex items-center gap-2 whitespace-nowrap border-b-2 px-1 py-3 text-sm font-medium transition-colors"
                                  (if active?
                                    "border-primary text-primary"
                                    "border-transparent text-text-secondary hover:border-border-primary hover:text-fg-secondary"))}
               active? (assoc :aria-current "page"))
          (or label key)
          (when count
            [:span {:class (cls "typo-ui-label rounded-full px-2 py-0.5 tabular-nums"
                                (if active? "bg-bg-brand-primary text-primary" "bg-bg-tertiary text-text-secondary"))}
             count])])]]
     [:div {:class "pt-6"} ((:view current))]]))

;; ── Search & tables ─────────────────────────────────────────────────────────

(defn search-form
  "Live search: re-fetches the results 300ms after typing stops (debounce), never has
  more than one request in flight, and keeps the URL in sync.
  A spinner replaces the magnifier while the request is in flight.
  opts: {:action \"/canonicals\" :placeholder … :hidden {:tab \"Canonicals\"} :filters [hiccup…]}"
  [request {:keys [action placeholder hidden filters autofocus]}]
  [:form {:action action
          :method "get"
          :role "search"
          :hx-get action
          :hx-target "#search-results"
          :hx-swap "outerHTML show:none"
          :hx-push-url "true"
          :hx-trigger "input delay:300ms, submit"
          ;; One request in flight at a time; while it runs only the newest query waits.
          ;; (Aborting instead would feel snappier, but the server still runs every
          ;; aborted query — and canonical search scans two million rows.)
          :hx-sync "this:queue last"
          :class "flex flex-wrap items-center gap-3"}
   (for [[k v] hidden] [:input {:type "hidden" :name (name k) :value v}])
   [:div {:class "relative min-w-64 flex-1"}
    [:span {:class "hide-on-request pointer-events-none absolute left-3 top-1/2 -translate-y-1/2 transition-opacity"}
     (ico/magnifying-glass "size-4 text-text-tertiary" :sm)]
    [:span {:class "htmx-indicator pointer-events-none absolute left-3 top-1/2 -translate-y-1/2" :role "status" :aria-label "Searching"}
     (spinner "size-4 text-primary")]
    [:input {:type "search"
             :name "search"
             :value (get-in request [:query-params :search])
             :placeholder (or placeholder "Search…")
             :autocomplete "off"
             :spellcheck "false"
             :autofocus (boolean autofocus)
             :aria-label (or placeholder "Search")
             :class "peer block w-full rounded-md bg-bg-primary py-2 pl-9 pr-12 text-sm text-text-primary outline-1 -outline-offset-1 outline-border-primary placeholder:text-text-tertiary focus:outline-2 focus:-outline-offset-2 focus:outline-fg-secondary"}]
    [:kbd {:class "typo-ui-label pointer-events-none absolute right-3 top-1/2 hidden -translate-y-1/2 rounded border border-border-secondary bg-bg-secondary px-1.5 font-mono text-text-tertiary sm:peer-placeholder-shown:block"}
     "/"]]
   (seq filters)])

(defn select
  "Filter dropdown for use inside `search-form`. options: [[value label] …]"
  [{:keys [name label options value]}]
  [:select {:name name
            :aria-label label
            :class "rounded-md bg-bg-primary py-2 pl-3 pr-8 text-sm text-text-primary outline-1 -outline-offset-1 outline-border-primary focus:outline-2 focus:-outline-offset-2 focus:outline-fg-secondary"}
   (for [[v l] options]
     [:option {:value v :selected (= (str v) (str value))} l])])

(def ^:private hide-below-classes
  {:sm "hidden sm:table-cell"
   :md "hidden md:table-cell"
   :lg "hidden lg:table-cell"
   :xl "hidden xl:table-cell"})

(defn- hide-cells
  "Adds the hiding classes of `hidden` (one entry per column, nil to keep) to the cells of a row."
  [hidden row]
  (if (and (vector? row) (= :tr (first row)) (map? (second row)))
    (let [[tag attrs & cells] row]
      (into [tag attrs]
            (map-indexed (fn [i cell]
                           (let [hide (get hidden i)]
                             (if (and hide (vector? cell) (map? (second cell)))
                               (update-in cell [1 :class] cls hide)
                               cell)))
                         cells)))
    row))

(defn table
  "Data table inside a bordered card.

  The layout is fixed: columns keep the width they declare and long values truncate
  instead of pushing the last column out of view. Columns without a width share what is left.
  Below `min-width` the table scrolls sideways inside its card.

  opts:    {:columns [{:label \"Package\" :class \"w-40\" :align :right :hide-below :md} …]
                                                         (nil label = icon column)
            :min-width \"min-w-[720px]\"
            :stack-below-sm? true   on phones each row becomes a block, its cells one under another
            :empty hiccup shown when there are no rows}
  rows:    seq of rows built with `tr` / `td`

  A column with :hide-below (:sm :md :lg :xl) is left out on narrower screens, header and
  cells alike, so that the columns that identify a row keep their room on a phone."
  [{:keys [columns empty min-width stack-below-sm?]} rows]
  (let [hidden (mapv #(get hide-below-classes (:hide-below %)) columns)
        rows   (if (some some? hidden) (map #(hide-cells hidden %) rows) rows)]
    [:div {:class "overflow-hidden rounded-xl border border-border-secondary"}
     [:div {:class "overflow-x-auto"}
      [:table {:class (cls "w-full table-fixed" (or min-width "min-w-[720px]")
                           (when stack-below-sm?
                             "max-sm:block max-sm:[&_thead]:hidden max-sm:[&_tbody]:block max-sm:[&_tr]:block max-sm:[&_td:not(.hidden)]:block max-sm:[&_td]:w-full"))}
       [:thead {:class "border-b border-border-secondary bg-bg-secondary"}
        [:tr
         (for [[{:keys [label class align]} hide] (map vector columns hidden)]
           [:th {:scope "col"
                 :class (cls "typo-eyebrow truncate px-4 py-2.5 text-text-secondary"
                             (if (= :right align) "text-right" "text-left")
                             class hide)}
            (or label [:span {:class "sr-only"} "Icon"])])]]
       (when (seq rows)
         (into [:tbody {:class "divide-y divide-border-secondary bg-bg-primary"}] rows))]]
     (when (empty? rows) empty)]))

(defn tr [& cells]
  (into [:tr {:class "transition-colors hover:bg-bg-secondary"}] cells))

(defn td
  "Table cell. First arg may be an opts map: {:class … :align :right :muted? true :wrap? true}
  Cells are a single truncated line by default (the full value belongs in a title attribute);
  pass :wrap? true for cells whose content should flow onto several lines."
  [& content]
  (let [[opts content] (if (map? (first content)) [(first content) (rest content)] [nil content])]
    [:td {:class (cls "px-4 py-2.5 align-middle text-sm"
                      (when (= :right (:align opts)) "text-right tabular-nums")
                      (if (:muted? opts) "text-text-secondary" "text-text-primary")
                      (:class opts))}
     (if (:wrap? opts)
       (seq content)
       (into [:div {:class "truncate"}] content))]))

(defn singular
  "English singular of a plural noun phrase: the last word loses its plural ending."
  [noun]
  (cond
    (str/ends-with? noun "ies") (str (subs noun 0 (- (count noun) 3)) "y")
    (str/ends-with? noun "s")   (subs noun 0 (dec (count noun)))
    :else                       noun))

(defn pager
  "Previous / next navigation under a table.
  opts: {:path \"/canonicals\" :params {…} :page 2 :has-next? true :shown 100 :total 1234 :noun \"canonicals\"}
  :total is optional — without it only the visible range is described.
  :noun is plural; for exactly one item its singular is used (packages → package,
  broken dependencies → broken dependency)."
  [{:keys [path params page has-next? shown total per-page noun]}]
  (let [page  (or page 1)
        from  (inc (* (dec page) (or per-page 0)))
        to    (+ (dec from) (or shown 0))
        one?  (if total (= "1" (str total)) (= 1 shown))
        noun  (when noun (if one? (singular noun) noun))
        num   (fn [x] [:span {:class "font-medium tabular-nums text-text-primary"} x])
        step  (fn [enabled? target label icon-left icon-right]
                (if enabled?
                  [:a {:href (url path (assoc params :page (when (> target 1) target)))
                       :class (button-class :secondary)}
                   icon-left label icon-right]
                  [:span {:class "inline-flex cursor-not-allowed items-center gap-x-1.5 rounded-md px-2.5 py-1.5 text-sm font-semibold text-text-disabled ring-1 ring-inset ring-border-secondary"
                          :aria-disabled "true"}
                   icon-left label icon-right]))]
    [:div {:class "mt-4 flex flex-wrap items-center justify-between gap-3"}
     [:p {:class "text-sm text-text-secondary"}
      (cond
        (not (pos? (or shown 0))) nil
        ;; everything fits on one page: “3 packages”, not “Showing 1–3 of 3 packages”
        (and (= 1 page) (not has-next?)) (list (num (or total shown)) (when noun (str " " noun)))
        :else (list "Showing " (num (list from "–" to))
                    (when total (list " of " (num total)))
                    (when noun (str " " noun))))]
     (when (or (> page 1) has-next?)
       [:nav {:class "flex items-center gap-2" :aria-label "Pagination"}
        (step (> page 1) (dec page) "Previous" (ico/chevron-left "size-4" :sm) nil)
        (step has-next? (inc page) "Next" nil (ico/chevron-right "size-4" :sm))])]))

;; ── Code ────────────────────────────────────────────────────────────────────

(defn copy-button
  "Copies the text of the element with id `source-id`. Flips to a check mark for 2s."
  [source-id]
  [:button {:type "button"
            :onclick (format "copyCode('%s', this)" source-id)
            :aria-label "Copy to clipboard"
            :title "Copy"
            :class "group shrink-0 cursor-pointer rounded-md p-1.5 text-text-tertiary transition-colors hover:bg-bg-tertiary hover:text-text-primary"}
   [:span {:class "block group-data-[copied]:hidden"} (ico/clipboard-document "size-4" :outline)]
   [:span {:class "hidden text-text-success-secondary group-data-[copied]:block"} (ico/check "size-4")]])

(defn command
  "One-line shell command with a label and a copy button."
  [label cmd]
  (let [id (str "cmd-" (gensym))]
    [:div
     [:div {:class "typo-eyebrow mb-1.5 text-text-secondary"} label]
     [:div {:class "flex items-center gap-2 rounded-md border border-border-secondary bg-code-bg py-1 pl-3 pr-1"}
      [:span {:class "typo-code select-none text-text-tertiary" :aria-hidden "true"} "$"]
      [:code {:id id :class "typo-code min-w-0 flex-1 overflow-x-auto whitespace-nowrap py-1 text-text-primary"} cmd]
      (copy-button id)]]))

(defn- ordered
  "Puts the keys people look for first; the rest follow alphabetically."
  [m priority]
  (if (map? m)
    (let [head (filter #(contains? m %) priority)
          tail (sort-by name (remove (set head) (keys m)))]
      (apply array-map (mapcat (fn [k] [k (get m k)]) (concat head tail))))
    m))

(def ^:private json-printer
  (json/create-pretty-printer
   (assoc json/default-pretty-print-options
          :indent-arrays? true
          :object-field-value-separator ": ")))

(def ^:private json-token
  #"(\"(?:[^\"\\]|\\.)*+\")(\s*:)?|(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)|\b(true|false|null)\b|([{}\[\],])")

(defn- highlight-json
  "Tokenises pretty-printed JSON into hiccup. Unlike a regex replace over the whole
  document, punctuation inside string values is left alone."
  [^String s]
  (let [m (re-matcher json-token s)]
    (loop [pos 0 out (transient [])]
      (if (.find m)
        (let [start (.start m)
              out (cond-> out (> start pos) (conj! (subs s pos start)))
              out (cond
                    (and (.group m 1) (.group m 2))
                    (-> out (conj! [:span.k (.group m 1)]) (conj! [:span.p (.group m 2)]))
                    (.group m 1) (conj! out [:span.s (.group m 1)])
                    (.group m 3) (conj! out [:span.n (.group m 3)])
                    (.group m 4) (conj! out [:span.l (.group m 4)])
                    :else        (conj! out [:span.p (.group m 5)]))]
          (recur (.end m) out))
        (persistent! (cond-> out (< pos (count s)) (conj! (subs s pos))))))))

(defn- highlight-yaml [^String s]
  (->> (str/split-lines s)
       (map (fn [line]
              (if-let [[_ indent k rest] (re-matches #"(\s*(?:- )*)([^\s:#\"'][^:]*|\"[^\"]*\"|'[^']*'):(\s.*|)" line)]
                (list [:span.p indent] [:span.k k] [:span.p ":"] rest "\n")
                (str line "\n"))))))

(defn- code-panel
  "Titled, copyable block of highlighted source."
  [{:keys [title class]} content]
  (let [id (str "code-" (gensym))]
    [:div {:class (cls "overflow-hidden rounded-xl border border-border-secondary" class)}
     [:div {:class "flex items-center justify-between border-b border-border-secondary bg-bg-secondary py-1 pl-4 pr-1.5"}
      [:span {:class "typo-eyebrow text-text-secondary"} title]
      (copy-button id)]
     [:pre {:class "code max-h-[75vh] overflow-auto bg-bg-primary p-4" :tabindex "0"}
      (into [:code {:id id}] content)]]))

(defn json-block
  "opts: {:title \"package.json\" :first-keys [:name :version]}"
  [data & [{:keys [title first-keys class]}]]
  (code-panel {:title (or title "JSON") :class class}
              (highlight-json (json/generate-string (ordered data first-keys) {:pretty json-printer}))))

(defn yaml-block
  [data & [{:keys [title first-keys class]}]]
  (code-panel {:title (or title "YAML") :class class}
              (highlight-yaml (yaml/generate-string (ordered data first-keys)
                                                    :dumper-options {:flow-style :block}))))
