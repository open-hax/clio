(ns clio.infra.journal-test
  (:require #?(:clj [clojure.test :refer [deftest is testing]]
               :cljs [cljs.test :refer [deftest is testing]])
            #?(:clj [clio.extern.jvm.fs :as fs]
               :cljs [clio.extern.js.fs :as fs])
            #?(:clj [clio.extern.jvm.runtime :as host]
               :cljs [clio.extern.js.runtime :as host])
            [clio.infra.journal :as journal]
            [clio.infra.ledger :as ledger]
            [clio.infra.schema-store :as store]
            [clio.law.schema :as schema-law]
            [clojure.string :as str]))

(def catalog
  {:counter/added
   (schema-law/event-schema :counter/added
                            [:map {:closed true} [:amount :int] [:note {:optional true} :string]])})

(defn added [amount]
  {:event/type :counter/added :event/actor "test" :event/subject "counter:a"
   :event/data {:amount amount}})

(defn error-of [f]
  (try (f) nil (catch #?(:clj Throwable :cljs :default) cause (ex-data cause))))
(defn code-of [f] (:clio/error (error-of f)))

(defn with-journal
  "Calls `f` with the directory of a new journal."
  [f]
  (let [base (str "/tmp/clio-journal-" (host/random-uuid)) directory (str base "/log")]
    (try
      (journal/create! directory "counter:a")
      (f directory)
      (finally (fs/remove-tree! base)))))

(defn with-open-journal [options f]
  (with-journal
    (fn [directory]
      (let [log (journal/open! directory catalog options)]
        (try (f log) (finally (journal/close! log)))))))

(defn amounts [events] (mapv #(get-in % [:event/data :amount]) events))
(defn files [directory]
  (->> (fs/list-files directory) (filter #(str/starts-with? % "generation-"))
       (mapcat (fn [g] (map #(str directory "/" g "/" %) (fs/list-files (str directory "/" g))))) sort vec))
(defn segments [directory] (filterv #(str/ends-with? % ".edn") (files directory)))

(deftest events-of-a-batch-follow-each-other
  (with-open-journal
    {}
    (fn [log]
      (is (= {:seq 0 :id nil} (journal/position log)))
      (let [[a b] (journal/append! log [(added 1) (added 2)])
            [c] (journal/append! log [(assoc (added 3) :event/at "2020-01-01T00:00:00.000Z"
                                             :event/causes [(:event/id a)])])]
        (is (= [1 2 3] (map :event/seq [a b c])))
        (is (= [[] [(:event/id a)] [(:event/id b) (:event/id a)]] (map :event/causes [a b c])))
        (is (= "2020-01-01T00:00:00.000Z" (:event/at c)))
        (is (= {:seq 3 :id (:event/id c)} (journal/position log)))
        (is (= [a b c] (journal/events log)))
        (is (= b (journal/event-at log 2)))
        (is (nil? (journal/event-at log 4)))
        (is (= [] (journal/append! log [])))))))

(deftest a-refused-batch-leaves-nothing
  (with-open-journal
    {}
    (fn [log]
      (journal/append! log [(added 1)])
      (is (= :clio.schema/invalid-event (code-of #(journal/append! log [(added 2) (added "three")]))))
      (is (= :clio.schema/unknown-schema
             (code-of #(journal/append! log [(assoc (added 2) :event/type :counter/unknown)]))))
      (is (= :clio.journal/conflict (code-of #(journal/append! log [(added 2)] {:expected/seq 0}))))
      (is (= [1] (amounts (journal/events log))) "and the journal still works")
      (is (= 1 (count (journal/append! log [(added 2)] {:expected/seq 1})))))))

(deftest any-range-is-read-across-segments
  (with-open-journal
    {:journal/segment-bytes 20000}
    (fn [log]
      (doseq [batch (partition-all 37 (range 1 401))] (journal/append! log (map added batch)))
      (is (< 3 (count (segments (:journal/directory log)))))
      (is (= (range 1 401) (amounts (journal/events log))))
      (doseq [[from to] [[1 1] [1 64] [64 65] [65 65] [100 300] [37 38] [399 400] [400 900] [200 199]]]
        (is (= (range from (inc (min to 400))) (amounts (journal/events log {:from from :to to})))
            (str from " to " to)))
      (is (every? #(= % (:event/seq (journal/event-at log %))) (range 1 401 13)))
      (testing "and no further than wanted"
        (is (= 5050 (journal/reduce-events
                     log (fn [sum {:event/keys [seq data]}]
                           (if (= seq 101) (reduced sum) (+ sum (:amount data)))) 0)))))))

(deftest a-journal-goes-on-after-reopening
  (with-journal
    (fn [directory]
      (let [options {:journal/segment-bytes 20000}
            write (fn [numbers]
                    (let [log (journal/open! directory catalog options)]
                      (journal/append! log (map added numbers))
                      (journal/close! log)))]
        (write (range 1 101))
        (write (range 101 201))
        (testing "without its seals, which can be derived again"
          (doseq [file (files directory) :when (str/ends-with? file ".seal")] (fs/delete-if-exists! file))
          (write [201]))
        (testing "and with one that makes no sense"
          (fs/write-text! (str (first (segments directory)) ".seal") "{:seal/bytes")
          (write [202]))
        (let [log (journal/open! directory catalog options)]
          (is (= (range 1 203) (amounts (journal/events log))))
          (is (= 202 (journal/event-count log)))
          (journal/close! log)
          (is (nil? (journal/close! log)) "closing twice is harmless")
          (is (= :clio.journal/closed (code-of #(journal/events log)))))))))

(deftest one-writer-at-a-time
  (with-journal
    (fn [directory]
      (let [log (journal/open! directory catalog)]
        (is (= :clio.journal/in-use (code-of #(journal/open! directory catalog))))
        (is (= 1 (count (journal/append! log [(added 1)]))) "the refusal left the lock alone")
        (journal/close! log)
        (journal/close! (journal/open! directory catalog)))
      (is (= :clio.journal/already-exists (code-of #(journal/create! directory "counter:a"))))
      (is (= :clio.journal/missing (code-of #(journal/open! (str directory "-no") catalog)))))))

(deftest reading-beside-the-writer
  (with-journal
    (fn [directory]
      (let [log (journal/open! directory catalog {:journal/segment-bytes 20000})]
        (try
          (is (= {:seq 0 :id nil} (journal/position (journal/open-reader directory))))
          (doseq [batch (partition-all 50 (range 1 201))] (journal/append! log (mapv added batch)))
          (let [reader (journal/open-reader directory)]
            (is (= (journal/position log) (journal/position reader)))
            (is (= (journal/events log) (journal/events reader)))
            (let [sizes (journal/segment-sizes directory)]
              (is (= (count (segments directory)) (count sizes)))
              (is (= 1 (:from (first sizes))))
              (is (= (reduce + (map fs/file-size (segments directory))) (reduce + (map :bytes sizes)))))
            (journal/append! log [(added 201)])
            (is (= {:seq 200} (select-keys (journal/position reader) [:seq])))
            (testing "holds what there was"
              (is (= (range 1 201) (amounts (journal/events reader))))
              (is (nil? (journal/event-at reader 201))))
            (testing "can't write"
              (doseq [f [#(journal/append! reader [(added 1)]) #(journal/append-exact! reader [])
                         #(journal/seal! reader) #(journal/compact! reader {:through 10 :keep? (constantly false) :reason "test"})]]
                (is (= :clio.journal/read-only (code-of f)))))
            (let [before (files directory)]
              (journal/close! (journal/open-reader directory))
              (journal/close! reader)
              (is (= before (files directory)) "and leaves no files"))
            (is (= :clio.journal/closed (code-of #(journal/events reader))))
            (is (= 1 (count (journal/append! log [(added 202)]))) "nor takes the lock away"))
          (testing "a record that is being written"
            (let [path (last (segments directory)) text (fs/read-text path)]
              (fs/write-text! path (str text "{:event/id"))
              (is (= 202 (:seq (journal/position (journal/open-reader directory)))))
              (is (= (str text "{:event/id") (fs/read-text path)))
              (fs/write-text! path text)))
          (testing "after a compaction"
            (journal/compact! log {:through 100 :keep? (constantly false) :reason "test"})
            (let [reader (journal/open-reader directory)]
              (is (= (journal/checkpoint log) (journal/checkpoint reader)))
              (is (= (range 101 203) (amounts (journal/events reader))))))
          (finally (journal/close! log)))))))

(deftest damage-is-refused
  (with-journal
    (fn [directory]
      (let [log (journal/open! directory catalog)]
        (journal/append! log (map added (range 1 11)))
        (journal/close! log))
      (let [[file] (segments directory)
            text (fs/read-text file)
            lines (str/split-lines text)
            reopen #(code-of (fn [] (journal/close! (journal/open! directory catalog))))
            unseal! #(fs/delete-if-exists! (str file ".seal"))]
        (testing "where it was verified before"
          (fs/write-text! file (str/replace text ":amount 5" ":amount 6"))
          (is (= :clio.journal/altered-history (reopen)))
          (fs/write-text! file (subs text 0 100))
          (is (= :clio.journal/altered-history (reopen))))
        (testing "and where it was not"
          (unseal!)
          (fs/write-text! file (str (str/join "\n" (concat (take 4 lines) (drop 5 lines))) "\n"))
          (is (= :clio.journal/stream-gap (reopen)))
          (fs/write-text! file (str (str/join "\n" (concat (take 4 lines) ["{:a"] (drop 4 lines))) "\n"))
          (is (= :clio.journal/invalid-edn (reopen)))
          (fs/write-text! file (str/replace text ":amount 5" ":amount \"5\""))
          (is (= :clio.schema/invalid-event (reopen))))
        (testing "a write cut short is moved only when asked"
          (fs/write-text! file (str text "{:event/id \"half"))
          (is (= :clio.journal/torn-tail (reopen)))
          (let [log (journal/open! directory catalog {:journal/torn-tail :set-aside})]
            (is (= (range 1 11) (amounts (journal/events log))))
            (journal/append! log [(added 11)])
            (journal/close! log))
          (journal/close! (journal/open! directory catalog))
          (is (= ["{:event/id \"half"]
                 (map fs/read-text (filter #(str/includes? % ".torn-") (files directory))))))))))

(deftest text-outside-ascii-keeps-its-place
  (with-open-journal
    {}
    (fn [log]
      (let [notes (mapv #(apply str (repeat % "é€😀\n\"")) (range 200))]
        (journal/append! log (map #(assoc-in (added 0) [:event/data :note] %) notes))
        (is (= notes (map #(get-in % [:event/data :note]) (journal/events log))))
        (is (= (nth notes 150) (get-in (journal/event-at log 151) [:event/data :note])))))))

(deftest subscribers-hear-of-durable-events
  (with-open-journal
    {}
    (fn [log]
      (let [heard (atom []) stop (journal/subscribe! log #(swap! heard into (amounts %)))]
        (journal/append! log [(added 1) (added 2)])
        (code-of #(journal/append! log [(added "no")]))
        (let [stop-failing (journal/subscribe! log (fn [_] (throw (ex-info "no" {}))))]
          (is (= {:clio/error :clio.journal/subscriber-failed :subscriber/failures 1}
                 (dissoc (error-of #(journal/append! log [(added 3)])) :journal/appended)))
          (stop-failing))
        (stop)
        (journal/append! log [(added 4)])
        (is (= [1 2 3] @heard))
        (is (= [1 2 3 4] (amounts (journal/events log))))))))

(deftest exact-events-can-be-sent-again
  (with-open-journal
    {}
    (fn [log]
      (with-open-journal
        {}
        (fn [copy]
          (let [events (journal/append! log (map added (range 1 6)))]
            (is (= (take 3 events) (journal/append-exact! copy (take 3 events))))
            (is (= (drop 3 events) (journal/append-exact! copy events)) "only what was missing")
            (is (= events (journal/events copy)))
            (is (= :clio.ledger/id-collision
                   (code-of #(journal/append-exact! copy [(assoc-in (nth events 2) [:event/data :amount] 9)]))))
            (let [[other] (journal/append! log [(added 6)])]
              (journal/append! copy [(added 7)])
              (is (= :clio.ledger/concurrent-stream-write
                     (code-of #(journal/append-exact! copy [other])))))
            (let [more (journal/append! log [(added 7) (added 8)])]
              (is (= :clio.journal/stream-gap (code-of #(journal/append-exact! copy (rest more)))))
              (is (= :clio.journal/predecessor-not-causal
                     (code-of #(journal/append-exact! copy (take 1 more))))))))))))

(deftest an-uncertain-write-stops-the-writer
  (with-journal
    (fn [directory]
      (let [log (journal/open! directory catalog)
            _ (journal/append! log [(added 1)])
            {:clio/keys [append-recovery]}
            (with-redefs [fs/append-locked-text! (fn [_ _] (throw (ex-info "disk" {})))]
              (error-of #(journal/append! log [(added 2) (added 3)])))]
        (is (= [2 3] (amounts (:events append-recovery))))
        (is (= :clio.journal/uncertain (code-of #(journal/append! log [(added 4)]))))
        (journal/close! log)
        (let [log (journal/open! directory catalog)]
          (journal/append-exact! log (:events append-recovery))
          (is (= [1 2 3] (amounts (journal/events log))))
          (journal/close! log))))))

(deftest something-else-writing-is-noticed
  (with-open-journal
    {}
    (fn [log]
      (journal/append! log [(added 1)])
      (let [[file] (segments (:journal/directory log))]
        (fs/write-text! file (str (fs/read-text file) "\n"))
        (is (= :clio.journal/foreign-write (code-of #(journal/append! log [(added 2)]))))))))

(deftest compaction-is-recorded-and-the-rest-stays-complete
  (doseq [through [1 30 64 150 199 200]]
    (testing (str "through " through)
      (with-journal
        (fn [directory]
          (let [options {:journal/segment-bytes 20000}
                log (journal/open! directory catalog options)
                _ (doseq [batch (partition-all 23 (range 1 201))] (journal/append! log (map added batch)))
                before (journal/events log)
                keep? #(zero? (mod (:event/seq %) 7))
                left (filterv #(or (> (:event/seq %) through) (keep? %)) before)
                checkpoint (journal/compact! log {:through through :keep? keep? :reason "old"})
                position (journal/position log)]
            (is (= {:checkpoint/through through
                    :checkpoint/event-id (:event/id (nth before (dec through)))
                    :checkpoint/foreign []
                    :checkpoint/dropped (- 200 (count left))
                    :checkpoint/reason "old"}
                   (dissoc checkpoint :checkpoint/at)))
            (is (= left (journal/events log)) "what stays is as it was")
            (is (= 200 (:seq position)))
            (is (nil? (journal/compact! log {:through through :keep? keep? :reason "old"}))
                "nothing more to drop")
            (let [[event] (journal/append! log [(added 201)])
                  left (conj left event)]
              (is (= [201 [(:id position)]] ((juxt :event/seq :event/causes) event)))
              (journal/close! log)
              (testing "also once opened again, with and without seals"
                (dotimes [_ 2]
                  (let [log (journal/open! directory catalog options)]
                    (is (= left (journal/events log)))
                    (is (= checkpoint (journal/checkpoint log)))
                    (doseq [seq [1 7 through (inc through) 201]]
                      (is (= (first (filter #(= seq (:event/seq %)) left)) (journal/event-at log seq))))
                    (journal/close! log))
                  (run! fs/delete-if-exists! (filter #(str/ends-with? % ".seal") (files directory)))))
              (testing "and in canonical replay, which knows of the checkpoint"
                (is (= left (:canonical/events (journal/canonicalize-journals [directory])))))
              (testing "a later compaction goes on from it"
                (let [log (journal/open! directory catalog options)]
                  (when (> through 1)
                    (is (= :clio.journal/invalid-checkpoint
                           (code-of #(journal/compact! log {:through 1 :keep? keep? :reason "x"})))))
                  (is (= 200
                         (:checkpoint/dropped
                          (journal/compact! log {:through 201 :keep? #(= 7 (:event/seq %))
                                                 :reason "x"}))))
                  (is (= [7] (map :event/seq (journal/events log))))
                  (is (= 201 (:seq (journal/position log))))
                  (journal/close! log))))))))))

(deftest an-interrupted-compaction-changes-nothing
  (with-journal
    (fn [directory]
      (let [log (journal/open! directory catalog)]
        (journal/append! log (map added (range 1 11)))
        (fs/ensure-dir! (str directory "/generation-2"))
        (fs/write-text! (str directory "/generation-2/000000000000001.edn") "unfinished")
        (journal/close! log)
        (let [log (journal/open! directory catalog)]
          (is (= (range 1 11) (amounts (journal/events log))))
          (is (= 1 (count (segments directory))))
          (is (= 10 (:checkpoint/dropped (journal/compact! log {:through 10 :keep? (constantly false)
                                                                :reason "all"}))))
          (is (= [] (journal/events log)))
          (is (= 11 (:event/seq (first (journal/append! log [(added 11)])))))
          (journal/close! log))))))

(deftest a-projection-goes-on-where-it-was
  (with-open-journal
    {}
    (fn [log]
      (let [sum #(+ %1 (get-in %2 [:event/data :amount]))
            start (assoc journal/unprojected :projection/state 0)]
        (is (= start (journal/advance log start sum)))
        (journal/append! log (map added [1 2 3]))
        (let [saved (journal/advance log start sum)]
          (is (= [3 6] ((juxt :projection/seq :projection/state) saved)))
          (is (= saved (journal/advance log saved sum)))
          (journal/append! log (map added [4 5]))
          (is (= 15 (:projection/state (journal/advance log saved sum))))
          (is (= :clio.journal/unknown-position
                 (code-of #(journal/advance log (assoc saved :projection/event-id "other") sum))))
          (journal/compact! log {:through 3 :keep? (constantly false) :reason "old"})
          (is (= 15 (:projection/state (journal/advance log saved sum))) "from exactly the checkpoint")
          (journal/compact! log {:through 4 :keep? (constantly false) :reason "old"})
          (is (= :clio.journal/unknown-position (code-of #(journal/advance log saved sum)))
              "but not from before it, as it would miss what was dropped"))))))

(deftest journals-and-ledgers-are-one-history
  (with-journal
    (fn [directory]
      (let [log (journal/open! directory catalog)
            events (journal/append! log (map added (range 1 4)))]
        (is (= events (:canonical/events (journal/canonicalize-journals [directory])))
            "while it is open for writing")
        (is (= events (ledger/read-ledger (first (segments directory)))))
        (journal/close! log)))))

(deftest a-reader-holds-to-what-it-saw
  (with-open-journal
    {}
    (fn [log]
      (journal/append! log [(added 1)])
      (let [reader (journal/open-reader (:journal/directory log))]
        (journal/append! log [(added 2)])
        (is (= [1] (amounts (journal/events reader {:from 1 :to 2}))) "also in a file that went on")
        (journal/compact! log {:through 1 :keep? (constantly false) :reason "old"})
        (is (= :clio.journal/compacted (code-of #(journal/events reader))))
        (is (= [2] (amounts (journal/events (journal/open-reader (:journal/directory log))))))))))

(deftest a-projection-never-misses-what-a-compaction-drops
  (with-open-journal
    {}
    (fn [log]
      (journal/append! log (map added [1 2 3]))
      (let [saved {:projection/seq 1 :projection/event-id (:event/id (journal/event-at log 1))
                   :projection/state 1}
            read-lines fs/read-lines
            compacted (atom false)]
        ;; right after the position was found to be good
        (is (= :clio.journal/compacted
               (with-redefs [fs/read-lines
                             (fn [path offset size]
                               (let [lines (read-lines path offset size)]
                                 (when (compare-and-set! compacted false true)
                                   (journal/compact! log {:through 2 :keep? (constantly false) :reason "old"}))
                                 lines))]
                 (code-of #(journal/advance log saved (fn [sum event] (+ sum (get-in event [:event/data :amount]))))))))))))

(deftest subscribers-hear-in-order-also-of-what-they-append
  (with-open-journal
    {}
    (fn [log]
      (let [heard (atom [])]
        (doseq [name [:a :b]]
          (journal/subscribe! log (fn [events]
                                    (swap! heard conj [name (amounts events)])
                                    (when (= [[name [1]]] (filter #(= name (first %)) @heard))
                                      (journal/append! log [(added (if (= name :a) 2 3))])))))
        (journal/append! log [(added 1)])
        (doseq [name [:a :b]]
          (is (= [[1] [2] [3]] (map second (filter #(= name (first %)) @heard)))))
        (let [stop (journal/subscribe! log (fn [events]
                                             (when (= [4] (amounts events)) (journal/append! log [(added 5)]))
                                             (throw (ex-info "no" {}))))
              error (error-of #(journal/append! log [(added 4)]))]
          (is (= [[4] 2] [(amounts (:journal/appended error)) (:subscriber/failures error)]))
          (stop))
        (journal/append! log [(added 6)])
        (is (= [:b [6]] (last (sort-by (comp first second) @heard))) "and goes on after a failure")))))

(deftest an-id-is-for-one-event
  (with-open-journal
    {}
    (fn [log]
      (with-open-journal
        {}
        (fn [copy]
          (let [[a b c d] (journal/append! log (map added [1 2 3 4]))
                again (assoc c :event/id (:event/id a))]
            (is (= :clio.ledger/id-collision (code-of #(journal/append-exact! copy [a b again]))))
            (is (= [] (journal/events copy)))
            (journal/append-exact! copy [a b])
            (is (= :clio.ledger/id-collision (code-of #(journal/append-exact! copy [again]))))
            (is (= [c] (journal/append-exact! copy [c])))
            (is (= :clio.ledger/id-collision
                   (code-of #(journal/append-exact! copy [(assoc d :event/id (:event/id b))]))))
            (is (= [d] (journal/append-exact! copy [a d])))
            (journal/append! copy [(added 5)])
            (let [last-one (journal/event-at copy 5)]
              (is (= :clio.ledger/id-collision
                     (code-of #(journal/append-exact! copy [(assoc last-one :event/seq 6 :event/id (:event/id a)
                                                                   :event/causes [(:event/id last-one)])])))))
            (is (= [1 2 3 4 5] (amounts (journal/events copy))))))))))

(deftest opening-flushes-what-may-not-be-on-disk
  (with-journal
    (fn [directory]
      (let [sync-locked! fs/sync-locked! flushed (atom [])
            log (journal/open! directory catalog)]
        (journal/append! log [(added 1)])
        (journal/close! log)
        (with-redefs [fs/sync-locked! (fn [_] (throw (ex-info "disk" {:clio/error :disk})))]
          (is (= :disk (code-of #(journal/open! directory catalog)))))
        (with-redefs [fs/sync-locked! (fn [lock] (swap! flushed conj (:lock/path lock)) (sync-locked! lock))]
          (journal/close! (journal/open! directory catalog)))
        (is (= (segments directory) @flushed))))))

(deftest a-compaction-that-may-have-happened-stops-the-writer
  (with-journal
    (fn [directory]
      (let [log (journal/open! directory catalog) write! store/write-edn-atomically!]
        (journal/append! log (map added [1 2]))
        (with-redefs [store/write-edn-atomically!
                      (fn [path value]
                        (write! path value)
                        (when (str/ends-with? path "head.edn") (throw (ex-info "disk" {:clio/error :disk}))))]
          (is (= :disk (code-of #(journal/compact! log {:through 2 :keep? (constantly false) :reason "old"})))))
        (is (= :clio.journal/uncertain (code-of #(journal/append! log [(added 3)]))))
        (journal/close! log)
        (let [log (journal/open! directory catalog)]
          (is (= 2 (:checkpoint/through (journal/checkpoint log))))
          (journal/append! log [(added 3)])
          (is (= [3] (amounts (journal/events log))))
          (journal/close! log))))))

(deftest compaction-keeps-the-order-between-streams
  (let [base (str "/tmp/clio-journal-" (host/random-uuid)) a (str base "/a") b (str base "/b")
        append (fn [log amount & causes] (first (journal/append! log [(assoc (added amount) :event/causes causes)])))
        order #(amounts (:canonical/events (journal/canonicalize-journals %)))]
    (try
      (journal/create! a "a")
      (journal/create! b "b")
      (let [log-a (journal/open! a catalog) log-b (journal/open! b catalog)
            a1 (append log-a 1)
            b1 (append log-b 2 (:event/id a1))
            ;; names an event of its own stream too, which is none of the others' business
            a2 (append log-a 3)
            _  (append log-a 4 (:event/id b1) (:event/id a1))
            _  (append log-a 5)]
        (is (= [1 2 3 4 5] (sort (order [a b]))))
        (let [checkpoint (journal/compact! log-a {:through 4 :keep? #(= 1 (:event/seq %)) :reason "old"})]
          ;; a2 is 2, what names b1 is 3, then there is 4
          (is (= [[3 [(:event/id b1)]]] (:checkpoint/foreign checkpoint)))
          (is (some? a2)))
        (append log-a 6)
        (is (= [1 2 6] (order [a b])) "6 came after 2, though what said so is gone")
        (is (= :clio.canonicalize/missing-parent (code-of #(order [a]))) "so 2 has to be there")
        (testing "after another compaction too"
          (append log-a 7)
          (journal/compact! log-a {:through 5 :keep? #(= 1 (:event/seq %)) :reason "old"})
          (is (= [1 2 7] (order [b a])))
          (is (= :clio.canonicalize/missing-parent (code-of #(order [a])))))
        (testing "and when what named it is still there"
          (let [b2 (append log-b 8) a7 (append log-a 9 (:event/id b2))]
            (journal/compact! log-a {:through 7 :keep? #(contains? #{1 7} (:event/seq %)) :reason "old"})
            (is (= (:event/id a7) (:event/id (journal/event-at log-a 7))))
            (is (= [1 2 8 9] (order [a b])))))
        (journal/close! log-a)
        (journal/close! log-b))
      (finally (fs/remove-tree! base)))))
