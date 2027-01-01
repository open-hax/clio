(ns clio.extern.js.lines-test
  (:require [cljs.test :refer [deftest is]]
            [clio.extern.js.lines :as lines]
            [clio.shape.edn :as edn]))

(defn- scalar []
  (rand-nth [nil true false 0 -7 1798783200000 0.5 -1.25e-9 "" "a\\" "\\\"" "é€😀\n\t\u0001" "[:not :read]"
             :a :a.b/c-d? :x/* (str (rand-int 1000)) (keyword "k" (str "n" (rand-int 50)))
             #uuid "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee" #inst "2026-09-11T00:00:00.000Z"]))

(defn- value [depth]
  (if (zero? depth)
    (scalar)
    (let [n (rand-int (if (= 1 (rand-int 10)) 20 5)) more #(value (dec depth))]
      (case (rand-int 5)
        0 (into {} (repeatedly n (fn [] [(scalar) (more)])))
        1 (into #{} (repeatedly n more))
        2 (vec (repeatedly n more))
        3 (apply list (repeatedly n more))
        (scalar)))))

(deftest reads-what-the-ordinary-reader-reads
  (let [read-line (lines/reader)]
    (dotimes [_ 1500]
      (let [line (pr-str (value 4)) expected (edn/read-one line) actual (read-line line)]
        (when-not (and (= expected actual) (= (hash expected) (hash actual)))
          (is (= [expected (hash expected)] [actual (hash actual)]) line))))
    (doseq [line ["" " " "{:a}" "{:a 1 :a 2}" ":a/b/" "{:a \"b}" "{:a \"\\q\"}" "\"a\\/b\"" "\"a\\\\/b\"" "#{1 1}" "[1 2" "1 2" "{:a 1}}" "\"open" "#(inc %)" "@x" ":" "012x" "[1 2] 3"]]
      (let [outcome (fn [f] (try [:value (f line)] (catch :default _ :refused)))]
        (is (= (outcome edn/read-one) (outcome read-line)) line)))))

(deftest equal-ids-and-keywords-are-one-object
  (let [read-line (lines/reader)
        [a b] (map read-line ["{:k :file/path :id \"file:/a b\"}" "{:id \"file:/a b\" :k :file/path}"])]
    (is (identical? (:k a) (:k b)))
    (is (= a b))))
