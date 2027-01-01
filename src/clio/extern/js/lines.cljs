(ns clio.extern.js.lines
  "Reads what `pr-str` writes of an event, several times as quickly as
  `clio.shape.edn/read-one`, and keeps keywords and short strings that are equal as one
  object. Only knows maps, sets, vectors, strings, whole numbers, keywords, booleans and
  nil, and leaves a line with anything else, or anything wrong, to `read-one`.

  For compiled ClojureScript: it uses what is internal to its collections."
  (:require [clio.shape.edn :as edn]))

(def ^:private unfamiliar #js {})

(def ^:private remembered
  "More texts than this are forgotten and collected anew, as ids never end."
  100000)

(defn- give-up! [] (throw unfamiliar))

(defn- keyword-of [^js/Map seen text]
  (or (.get seen text)
      (let [k (if (re-matches #":[a-zA-Z][\w?!*+.-]*(/[a-zA-Z][\w?!*+.-]*)?" text) (keyword (subs text 1)) (give-up!))]
        (when (> (.-size seen) remembered) (.clear seen))
        (.set seen text k)
        k)))

(defn- blank? [c] (or (== c 32) (== c 44)))

(defn- word-end
  "Where the keyword, number or name that starts at `i` ends."
  [^string s i]
  (loop [i i]
    (let [c (.charCodeAt s i)]
      ;; the end, or one of  space , \" ( ) [ ] { }
      (if (or (js/isNaN c) (blank? c) (== c 34) (== c 40) (== c 41) (== c 91) (== c 93) (== c 123) (== c 125))
        i
        (recur (inc i))))))

(defn- string-end
  "The position of the closing quote, for what starts at `i`."
  [^string s i]
  (let [end (.indexOf s "\"" i)]
    (when (neg? end) (give-up!))
    ;; escaped when an odd number of backslashes comes before it
    (if (odd? (loop [n 0] (if (== 92 (.charCodeAt s (- end n 1))) (recur (inc n)) n)))
      (recur s (inc end))
      end)))

(defn- copy
  "The same text, not as a part of the line it was cut from."
  [text]
  (js/JSON.parse (js/JSON.stringify text)))

(declare value!)

(defn- values!
  "All up to the closing character, as an array."
  [^js at ^string s close]
  (let [found #js []]
    (loop []
      (let [c (.charCodeAt s (.-i at))]
        (cond
          (== c close) (do (set! (.-i at) (inc (.-i at))) found)
          (blank? c)   (do (set! (.-i at) (inc (.-i at))) (recur))
          :else        (do (.push found (value! at s)) (recur)))))))

(defn- distinct-or-give-up [n coll] (if (== n (count coll)) coll (give-up!)))

(defn- value! [^js at ^string s]
  (let [i (.-i at) c (.charCodeAt s i)]
    (cond
      (== c 58) ; :
      (let [end (word-end s i)]
        (set! (.-i at) end)
        (keyword-of (.-keywords at) (.substring s i end)))

      (== c 34) ; "
      (let [end  (string-end s (inc i))
            text (.substring s i (inc end))
            ^js/Map seen (.-strings at)]
        (set! (.-i at) (inc end))
        (or (.get seen text)
            ;; the same escapes as in JSON, which also copies it, or it would hold on to its line
            (let [_ (when (.includes text "\\/") (give-up!)) ; an escape in JSON only
                  v (js/JSON.parse text)]
              (when (< (- end i) 200)
                (when (> (.-size seen) remembered) (.clear seen))
                (.set seen (copy text) v))
              v)))

      (== c 123) ; {
      (let [_   (set! (.-i at) (inc i))
            kvs (values! at s 125)
            n   (/ (.-length kvs) 2)]
        (distinct-or-give-up n (if (<= n 8)
                                 (.createAsIfByAssoc PersistentArrayMap kvs)
                                 (.fromArray PersistentHashMap kvs true))))

      (== c 91) ; [
      (do (set! (.-i at) (inc i)) (vec (values! at s 93)))

      (and (== c 35) (== 123 (.charCodeAt s (inc i)))) ; #{
      (do (set! (.-i at) (+ i 2))
          (let [vs (values! at s 125)] (distinct-or-give-up (.-length vs) (set vs))))

      :else
      (let [end (word-end s i) text (.substring s i end)]
        (set! (.-i at) end)
        (case text
          "nil" nil
          "true" true
          "false" false
          (if (re-matches #"-?(0|[1-9]\d{0,14})" text) (js/Number text) (give-up!)))))))

(defn reader
  "A function that reads one line. What it has seen it keeps, to use again."
  []
  (let [keywords (js/Map.) strings (js/Map.)]
    (fn [line]
      (try
        (let [at #js {:i 0 :keywords keywords :strings strings}
              v  (value! at line)]
          (if (== (.-i at) (.-length line)) v (give-up!)))
        (catch :default _ (edn/read-one line))))))
