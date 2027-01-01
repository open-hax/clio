(ns clio.shape.canonical
  (:require [clio.shape.edn :as edn]
            [clojure.string :as str]))

(declare canonical-form)

(def ^:private max-safe-integer 9007199254740991)
(def ^:private two52 4503599627370496)
(def ^:private two53 9007199254740992)

(defn- canonical-map
  [value]
  [:map
   (->> value
        (map (fn [[k v]] [(canonical-form k) (canonical-form v)]))
        (sort-by (comp pr-str first))
        vec)])

(defn- canonical-set
  [value]
  [:set
   (->> value
        (map canonical-form)
        (sort-by pr-str)
        vec)])

(defn- finite?
  "True only for numbers strictly between the portable infinity sentinels.
   Ordered comparison rejects NaN without relying on host-specific NaN
   equality behavior."
  [value]
  (and (< ##-Inf value)
       (< value ##Inf)))

(defn- non-portable!
  [value]
  (throw
   (ex-info
    "Only cross-runtime-safe integers and finite IEEE-754 real numbers are portable; encode JVM-only exact numeric values as explicit strings"
    {:clio/error :clio.canonical/non-portable-number
     :value value})))

(defn- integer-digits
  "Decimal digits of an integer-valued number, computed arithmetically
   (quot/mod, one digit at a time) so host printing never decides the form:
   JVM str of an integer-valued Double carries a trailing .0 and switches to
   exponent notation (1e20 -> \"1.0E20\"), JavaScript's does neither. Used
   wherever an integer-valued floating number must produce the same string
   its ClojureScript twin (for which integer? already holds) produces via
   str."
  [n]
  (let [negative? (neg? n)
        magnitude (if negative? (- n) n)]
    (str
     (when negative? "-")
     (if (zero? magnitude)
       "0"
       (loop [n magnitude digits '()]
         (if (zero? n)
           (apply str digits)
           (recur (quot n 10) (conj digits (str (int (mod n 10)))))))))))

(defn- integer-valued?
  "Whether a non-integer-typed number carries a zero fractional part, i.e.
   denotes an integer on both runtimes. ClojureScript folds this into
   integer? itself; the JVM needs the arithmetic check so a Double read from
   the same EDN text hashes identically to its ClojureScript twin."
  [value]
  (zero? (mod value 1)))

(defn- jvm-only-exact-real?
  "Ratios and BigDecimals carry exact semantics that JavaScript numbers do
   not have. Even values such as 1/2 can be represented by a double, but
   preserving that one case would make canonical identity depend on a lossy
   type erasure rule. Treat the JVM-only exact-real families as outside the
   shared numeric domain instead."
  [_value]
  #?(:clj (or (ratio? _value) (decimal? _value))
     :cljs false))

(defn- real-decomposition
  "Sign, mantissa, and binary exponent of a finite nonzero double, as
   value = sign x mantissa x 2^exponent with mantissa an integer in
   [2^52, 2^53). Halving and doubling are exact in IEEE 754 arithmetic, so
   the normalization loop loses no precision and both runtimes compute the
   same triple for the same value without any host printing involved."
  [d]
  (let [negative? (< d 0)
        m (if negative? (- d) d)]
    (loop [m m e 0]
      (cond
        (>= m two53) (recur (/ m 2) (inc e))
        (< m two52) (recur (* m 2) (dec e))
        :else {:sign (if negative? -1 1) :mantissa m :exponent e}))))

(defn- canonical-real
  "Encode a finite shared real number by its exact IEEE-754 decomposition
   rather than its decimal string, because decimal rendering is host-decided.
   JVM-only exact numeric types are rejected before this point. A defensive
   post-coercion finite check prevents any future numeric type from feeding
   infinity into the normalization loop. -0.0 canonicalizes to +0.0 because
   (= -0.0 0.0) holds on both runtimes and zero has no decomposition."
  [value]
  (let [d (double value)]
    (when-not (finite? d)
      (non-portable! value))
    (if (zero? d)
      [:number :real 1 "0" 0]
      (let [{:keys [sign mantissa exponent]} (real-decomposition d)]
        [:number :real sign (integer-digits mantissa) exponent]))))

(defn- canonical-number
  [value]
  (cond
    (and (integer? value)
         (<= (- max-safe-integer) value max-safe-integer))
    [:number :safe-integer (str value)]

    ;; An integer? beyond the safe range is exact-integer data a double
    ;; coercion would silently corrupt (JVM BigInteger 2^53+1; on
    ;; ClojureScript an integer-valued double like 1e20, which the JVM reads
    ;; as a Double and rejects a few clauses down — both runtimes refuse).
    (integer? value)
    (non-portable! value)

    ;; NaN/Infinity have no portable form and stay rejected.
    (not (finite? value))
    (non-portable! value)

    ;; Ratios and BigDecimals are JVM-only exact-real types. JavaScript has no
    ;; corresponding value category, so erasing them to a double would permit
    ;; distinct exact values to collapse onto one canonical identity.
    (jvm-only-exact-real? value)
    (non-portable! value)

    ;; A floating number with a zero fractional part denotes an integer;
    ;; ClojureScript's integer? already routed its twin to the safe-integer
    ;; branch, so this must encode identically. JVM Double 1e20 lands here
    ;; beyond the safe range and is refused, matching ClojureScript above.
    (integer-valued? value)
    (if (<= (- max-safe-integer) value max-safe-integer)
      [:number :safe-integer (integer-digits value)]
      (non-portable! value))

    ;; A committed event payload may legitimately contain :double data. Plain
    ;; finite floating-point values are the real-number representation shared
    ;; by ClojureScript and the JVM side of this kernel.
    :else
    (canonical-real value)))

(defn- canonical-uuid
  [value]
  (let [text (str/lower-case (str value))]
    (when-not (re-matches #"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}" text)
      (throw (ex-info "UUID must contain exactly 128 readable bits"
                      {:clio/error :clio.canonical/invalid-uuid})))
    [:uuid text]))

(defn- canonical-instant
  [value]
  (let [millis (inst-ms value)
        text (pr-str value)]
    ;; EDN readers share four-digit Gregorian years, not Date's entire numeric
    ;; range. Before 1582-10-15 the JVM printer's hybrid calendar disagrees with
    ;; JavaScript's proleptic Gregorian calendar; year 10000 is not readable EDN.
    (when-not (and (finite? millis) (<= -12219292800000 millis 253402300799999))
      (throw (ex-info "Instant is outside the portable Gregorian EDN range (1582-10-15 through 9999)"
                      {:clio/error :clio.canonical/invalid-instant})))
    ;; Inst is extensible on the JVM. java.time.Instant and arbitrary protocol
    ;; implementations print as #object, which cannot be persisted in this EDN
    ;; ledger. Admit the standard #inst representation, not every Inst object.
    (when-not (str/starts-with? text "#inst \"")
      (throw (ex-info "Instant must have the standard EDN tagged representation"
                      {:clio/error :clio.canonical/unsupported-value})))
    ;; Inst is extensible. The standard tag alone does not prove a custom
    ;; printer preserved the value. Validate the exact bytes admission writes.
    (when-not (try (= millis (inst-ms (edn/read-one text)))
                  (catch #?(:clj Exception :cljs :default) _ false))
      (throw (ex-info "Instant does not round trip through tagged EDN"
                      {:clio/error :clio.canonical/invalid-instant})))
    ;; The canonical preimage is millisecond-precise. java.sql.Timestamp prints
    ;; nine fractional digits, so a sub-millisecond value would persist a
    ;; distinction that the hash erases. Refuse it rather than truncate silently.
    #?(:clj (when (and (instance? java.sql.Timestamp value)
                       (not (zero? (mod (.getNanos ^java.sql.Timestamp value) 1000000))))
              (throw (ex-info "Instant precision exceeds the canonical millisecond"
                              {:clio/error :clio.canonical/invalid-instant}))))
    [:inst (canonical-number millis)]))

(defn- code-unit-between?
  "Compare one UTF-16 code unit without a host-specific character representation."
  [lower value upper]
  (and (not (pos? (compare lower value)))
       (not (pos? (compare value upper)))))

(defn- invalid-unicode!
  [offset]
  (throw (ex-info "Canonical strings and identifiers must contain only Unicode scalars; unpaired UTF-16 surrogates are not portable"
                  {:clio/error :clio.canonical/invalid-unicode :offset offset})))

(def ^:private surrogate
  "Finds a surrogate that might stand alone. JavaScript matches code units, so
   also those of a valid pair, which `scalar-string!` then looks at; the JVM
   matches code points, so only those without the other half."
  #"[\uD800-\uDFFF]")

(defn- scalar-string!
  "Retain valid UTF-16 exactly and reject unpaired surrogates before UTF-8 hashing.
   Node replaces malformed units with U+FFFD while JVM encoders use '?'. Comparing
   one-unit substrings keeps this linear scan identical on every supported host."
  [value]
  (let [length (if (re-find surrogate value) (count value) 0)]
    (loop [offset 0]
      (when (< offset length)
        (let [unit (subs value offset (inc offset))]
          (cond
            (code-unit-between? "\uD800" unit "\uDBFF")
            (if (and (< (inc offset) length)
                     (code-unit-between? "\uDC00" (subs value (inc offset) (+ offset 2)) "\uDFFF"))
              (recur (+ offset 2))
              (invalid-unicode! offset))

            (code-unit-between? "\uDC00" unit "\uDFFF")
            (invalid-unicode! offset)

            :else (recur (inc offset)))))))
  value)

(defn- plain-word? [text] (re-matches #"[a-zA-Z][a-zA-Z0-9_-]*" text))

(defn- plain-keyword?
  "Spelled so that no reader could take it for anything else."
  [value]
  (and (keyword? value)
       (plain-word? (name value))
       (let [prefix (namespace value)]
         (or (nil? prefix)
             (plain-word? prefix)
             ;; word by word: one pattern for all would recurse for each on the JVM
             (every? plain-word? (str/split prefix #"\." -1))))))

(defn- canonical-identifier
  [tag value]
  (when-let [identifier-namespace (namespace value)] (scalar-string! identifier-namespace))
  (scalar-string! (name value))
  (when-not
   (or
    (plain-keyword? value)
    (try
     (let [reread (edn/read-one (pr-str value))]
       (and ((if (= tag :keyword) keyword? symbol?) reread)
            (= (namespace value) (namespace reread))
            (= (name value) (name reread))))
     (catch #?(:clj Exception :cljs :default) _ false)))
    (throw (ex-info "Identifier does not round trip through persisted EDN"
                    {:clio/error :clio.canonical/invalid-identifier})))
  [tag (namespace value) (name value)])

(defn canonical-form
  "Convert supported Clojure data into a deterministically ordered semantic
   form suitable for cross-runtime hashing. Equal sequential collections share
   one representation. Numbers are encoded so the same shared value hashes
   identically on both runtimes: safe integers by their digits, finite shared
   reals by exact IEEE-754 decomposition; unsafe integers, JVM-only exact-real
   types, and NaN/Infinity are rejected rather than assigned ambiguous
   cross-runtime identities. Strings and identifier components preserve Unicode
   scalar sequences exactly; unpaired UTF-16 surrogates are rejected before a
   host UTF-8 encoder can substitute a different value."
  [value]
  (cond
    (nil? value) [:nil]
    (boolean? value) [:boolean value]
    (string? value) [:string (scalar-string! value)]
    (keyword? value) (canonical-identifier :keyword value)
    (symbol? value) (canonical-identifier :symbol value)
    (uuid? value) (canonical-uuid value)
    (inst? value) (canonical-instant value)
    (number? value) (canonical-number value)
    (map? value) (canonical-map value)
    (set? value) (canonical-set value)
    (sequential? value) [:sequential (mapv canonical-form value)]
    :else
    (throw
     (ex-info "Unsupported value in canonical EDN"
              {:clio/error :clio.canonical/unsupported-value
               :value value
               :value-type (str (type value))}))))

(defn check-portable!
  "Returns a value that has a canonical form, and throws what `canonical-form`
   would for any other. Only its scalars can lack one, so nothing has to be put in
   order."
  [value]
  (cond
    (inst? value) (canonical-form value)
    (map? value) (run! (fn [[k v]] (check-portable! k) (check-portable! v)) value)
    (or (set? value) (sequential? value)) (run! check-portable! value)
    :else (canonical-form value))
  value)

(defn canonical-edn
  [value]
  (pr-str (canonical-form value)))
