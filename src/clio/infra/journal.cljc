(ns clio.infra.journal
  "One stream kept by one long-lived writer: appended in batches, read from any
   revision without loading the rest, and compacted under a checkpoint.

   A journal is a directory:

     head.edn               stream, current generation and checkpoint
     writer.lock            locked for as long as a writer has the journal open
     schemas/               every catalog revision its events refer to
     generation-N/          segments, each an ordinary Clio ledger of one EDN
                            event per line, named by the first revision in it
     generation-N/*.seal    what was verified of a segment; disposable

   An ordinary ledger is read and validated as a whole on every append. Here that
   happens once, when the journal is opened, and not at all for what a seal shows
   to be the bytes that were verified before. Memory holds one offset per
   `index-every` events and never the events themselves."
  (:require [clio.domain.canonicalize :as canonicalize]
            [clio.domain.schema :as schema]
            #?(:clj [clio.extern.jvm.fs :as fs]
               :cljs [clio.extern.js.fs :as fs])
            #?(:clj [clio.extern.jvm.runtime :as host]
               :cljs [clio.extern.js.runtime :as host])
            [clio.infra.ledger :as ledger]
            [clio.infra.runtime :as runtime]
            [clio.infra.schema-store :as store]
            [clio.law.journal :as law]
            [clio.shape.edn :as edn]
            [clojure.string :as str]))

(def ^:private index-every 64)
(def ^:private chunk-bytes 1048576)
(def ^:private default-segment-bytes 67108864)

(defn- fail!
  [type message data]
  (throw (ex-info message (assoc data :clio/error type))))

;; --- files --------------------------------------------------------------------

(defn- head-path [directory] (str directory "/head.edn"))
(defn- lock-path [directory] (str directory "/writer.lock"))
(defn- schema-path [directory] (str directory "/schemas"))
(defn- generation-path [directory generation] (str directory "/generation-" generation))

(defn- segment-path [directory generation from]
  (str (generation-path directory generation) "/"
       (str/join (repeat (- 15 (count (str from))) "0")) from ".edn"))

(defn- seal-path [segment-path] (str segment-path ".seal"))

(defn- segment-paths
  [directory generation]
  (let [folder (generation-path directory generation)]
    (->> (fs/list-files folder)
         (filter #(re-matches #"\d{15}\.edn" %))
         sort
         (mapv #(str folder "/" %)))))

(defn- read-head
  [directory]
  (when-not (fs/exists? (head-path directory))
    (fail! :clio.journal/missing "Journal does not exist" {:journal/directory directory}))
  (let [head (edn/read-one (fs/read-text (head-path directory)))]
    (when-not (law/head? head)
      (fail! :clio.journal/invalid-head "Journal head is not valid"
             {:journal/directory directory :journal/head head}))
    head))

(defn- line-events
  "[line event] of each line of a text that ends with a newline."
  [read-line path text]
  (map (fn [line]
         [line (try
                 (read-line line)
                 (catch #?(:clj Exception :cljs :default) cause
                   (fail! :clio.journal/invalid-edn
                          "Journal line must contain exactly one readable EDN form"
                          {:path path :line line :cause (str cause)})))])
       (str/split (subs text 0 (dec (count text))) #"\n" -1)))

;; --- segments -----------------------------------------------------------------

(defn- new-segment
  "`before` is the position the segment continues from."
  [path before]
  {:path path :before before :from nil :to nil :last-id nil :count 0 :bytes 0 :index []})

(defn- extend-segment
  [segment event size]
  (let [{:event/keys [seq id]} event]
    (-> segment
        (cond-> (nil? (:from segment)) (assoc :from seq)
                (zero? (mod (:count segment) index-every))
                (update :index conj [seq (:bytes segment)]))
        (assoc :to seq :last-id id)
        (update :count inc)
        (update :bytes + size))))

(defn- segment-end
  [{:keys [before to last-id]}]
  (if to {:seq to :id last-id} before))

(defn- line-size [line] (inc (fs/utf8-size line)))

(defn- ->seal
  [{:keys [path before from to last-id bytes index] n :count}]
  {:seal/bytes bytes
   :seal/sha256 (fs/sha256-prefix path bytes)
   :seal/from from
   :seal/to to
   :seal/count n
   :seal/before before
   :seal/last-id last-id
   :seal/index index})

(defn- seal-segment!
  "Record what is verified of a segment, so that opening need not do it again."
  [{:keys [path bytes seal] :as segment}]
  (if (= bytes (:seal/bytes seal))
    segment
    (let [seal (->seal segment)]
      (store/write-edn-atomically! (seal-path path) seal)
      (assoc segment :seal seal))))

(defn- read-seal
  "The seal beside a segment, unless it can't be made sense of."
  [path]
  (let [path (seal-path path)]
    (when (fs/exists? path)
      (let [seal (try (edn/read-one (fs/read-text path))
                      (catch #?(:clj Exception :cljs :default) _ nil))]
        (when (law/seal? seal) seal)))))

(defn- sealed-segment
  "The part of a segment its seal vouches for, or nil without a usable seal. Bytes
   that are no longer those that were verified are damage, not a missing seal."
  [path checkpoint before]
  (when-let [{:seal/keys [bytes sha256 from to index last-id] :as seal} (read-seal path)]
    (when (or (= before (:seal/before seal))
              (= (law/end checkpoint before) (:seal/before seal)))
      (when-not (= sha256 (fs/sha256-prefix path bytes))
        (fail! :clio.journal/altered-history
               "Journal segment differs from what was verified earlier"
               {:path path :seal/bytes bytes}))
      {:path path :before (:seal/before seal) :from from :to to :last-id last-id
       :count (:seal/count seal) :bytes bytes :index index :seal seal})))

(defn- scan-segment
  "Validate the rest of a segment, from where `segment` ends."
  [{:keys [stream checkpoint check! read-line]} {:keys [path] :as segment}]
  (loop [segment segment]
    (if-let [{:lines/keys [text]} (fs/read-lines path (:bytes segment) chunk-bytes)]
      (recur
       (reduce
        (fn [segment [line event]]
          (check! event)
          (when-let [broken (law/continuation stream checkpoint (segment-end segment) event)]
            (fail! (:journal/problem broken) "Journal history is broken"
                   (assoc broken :path path)))
          (extend-segment segment event (line-size line)))
        segment
        (line-events read-line path text)))
      segment)))

(defn- settle-tail!
  "A file that goes on after its last complete line holds a write that was cut
   short. It was never acknowledged, yet removing it is for the caller to choose."
  [{:keys [path bytes]} last? torn-tail]
  (let [size (fs/file-size path)]
    (when (> size bytes)
      (cond
        ;; for a reader, a writer may be at it right now
        (and last? (= :leave torn-tail)) nil
        (and last? (= :set-aside torn-tail))
        (fs/set-aside-tail! path bytes (str path ".torn-" (host/random-uuid)))
        :else
        (fail! :clio.journal/torn-tail
               "Journal segment ends with an incomplete record"
               {:path path :complete/bytes bytes :actual/bytes size})))))

(defn- load-segments
  [{:keys [checkpoint] :as context} paths torn-tail]
  (let [final (peek paths)]
    (reduce
     (fn [segments path]
       (let [before (if-let [segment (peek segments)] (segment-end segment) law/origin)
             segment (scan-segment context (or (sealed-segment path checkpoint before)
                                               (new-segment path before)))]
         (settle-tail! segment (= path final) torn-tail)
         (conj segments segment)))
     []
     paths)))

;; --- opening ------------------------------------------------------------------

(defn segment-sizes
  "How large a journal is without opening it: {:from :bytes} of each segment, in
   order, where `:from` is the revision its name gives. Nothing is verified."
  [directory]
  (mapv (fn [path]
          {:from (parse-long (str/replace (re-find #"\d{15}(?=\.edn$)" path) #"^0+(?=\d)" ""))
           :bytes (fs/file-size path)})
        (segment-paths directory (:journal/generation (read-head directory)))))

(defn- exclusively
  "One change at a time. JavaScript has no other kind."
  [journal f]
  #?(:clj (let [guard (:journal/guard journal)]
            #_{:clj-kondo/ignore [:locking-suspicious-lock]}
            (locking guard (f)))
     :cljs ((fn [_] (f)) journal)))

(defn create!
  "Bring an empty journal for `stream` into being. Like a ledger, a journal is never
   created by opening it."
  [directory stream]
  (when (fs/exists? (head-path directory))
    (fail! :clio.journal/already-exists "Journal already exists"
           {:journal/directory directory}))
  (let [head {:journal/format 1
              :journal/stream stream
              :journal/generation 1
              :journal/checkpoint nil}
        segment (segment-path directory 1 1)]
    (when-not (law/head? head)
      (fail! :clio.journal/invalid-head "A journal needs the name of its stream"
             {:journal/head head}))
    (fs/ensure-dir! (generation-path directory 1))
    ;; an earlier attempt may have got this far
    (when-not (fs/exists? (lock-path directory)) (fs/create-exclusive! (lock-path directory)))
    (when-not (fs/exists? segment) (fs/create-exclusive! segment))
    ;; last: without it there is no journal
    (store/write-edn-atomically! (head-path directory) head))
  directory)

(defn- remove-other-generations!
  "What an interrupted compaction left: either its own unfinished work, or the
   generation that it had replaced."
  [directory generation]
  (doseq [file (fs/list-files directory)
          :when (and (re-matches #"generation-\d+" file)
                     (not= file (str "generation-" generation)))]
    (fs/remove-tree! (str directory "/" file))))

(defn open!
  "Claim a journal for writing and verify it. At most one writer has a journal
   open; another is refused with :clio.journal/in-use. Close it with `close!`.

   Options:
     :journal/segment-bytes  size from which a new segment is started
     :journal/torn-tail      :refuse (default), or :set-aside to move a final
                             incomplete record to a file of its own
     :journal/line-reader    function of no arguments that returns a function
                             from a line to its value, when EDN has to be read
                             faster than by `clio.shape.edn/read-one`"
  ([directory catalog] (open! directory catalog {}))
  ([directory catalog {:journal/keys [segment-bytes torn-tail line-reader]
                       :or {segment-bytes default-segment-bytes
                            torn-tail :refuse
                            line-reader (constantly edn/read-one)}}]
   (read-head directory)
   (let [lock (or (fs/try-writer-lock! (lock-path directory))
                  (fail! :clio.journal/in-use "Journal is open in another writer"
                         {:journal/directory directory}))]
     (try
       (let [{:journal/keys [stream generation checkpoint] :as head} (read-head directory)
             runtime (runtime/open (schema-path directory) catalog)
             read-line (line-reader)
             check! (schema/event-checker (:schema/revisions runtime))
             segments (load-segments {:stream stream :checkpoint checkpoint
                                      :check! check! :read-line read-line}
                                     (segment-paths directory generation)
                                     torn-tail)]
         (when (empty? segments)
           (fail! :clio.journal/missing-segments "Journal has no segments"
                  {:journal/directory directory :journal/generation generation}))
         (remove-other-generations! directory generation)
         {:journal/directory directory
          :journal/stream stream
          :journal/runtime runtime
          :journal/lock lock
          :journal/check! check!
          :journal/read-line read-line
          :journal/segment-bytes segment-bytes
          :journal/guard #?(:clj (Object.) :cljs nil)
          :journal/state (atom {:status :open :head head :segments segments})
          :journal/subscribers (atom {})})
       (catch #?(:clj Throwable :cljs :default) cause
         (fs/release-lock! lock)
         (throw cause))))))

(defn open-reader
  "A journal to read from, whether or not a writer has it open, also in another
   process. It holds what was complete when it was opened and never more: open
   another to see what came later. A record still being written is left out, and
   nothing on disk is changed. Verified like `open!` does, also with
   :journal/line-reader. What would write is refused with :clio.journal/read-only.

   A compaction removes the files it reads from. Reading then fails, and another
   has to be opened."
  ([directory] (open-reader directory {}))
  ([directory {:journal/keys [line-reader] :or {line-reader (constantly edn/read-one)} :as options}]
   (let [{:journal/keys [stream generation checkpoint] :as head} (read-head directory)
         read-line (line-reader)
         segments (try
                    (load-segments {:stream stream :checkpoint checkpoint :read-line read-line
                                    :check! (schema/event-checker
                                             (store/load-revisions (schema-path directory)))}
                                   (segment-paths directory generation)
                                   :leave)
                    (catch #?(:clj Exception :cljs :default) cause
                      ;; compacted meanwhile
                      (if (= head (read-head directory)) (throw cause) nil)))]
     (cond
       (nil? segments) (open-reader directory options)
       (empty? segments) (fail! :clio.journal/missing-segments "Journal has no segments"
                                {:journal/directory directory :journal/generation generation})
       :else {:journal/directory directory
              :journal/stream stream
              :journal/read-line read-line
              :journal/guard #?(:clj (Object.) :cljs nil)
              :journal/state (atom {:status :open :head head :segments segments})
              :journal/subscribers (atom {})}))))

(defn- writable!
  [{:journal/keys [lock directory]}]
  (when-not lock
    (fail! :clio.journal/read-only "Journal was opened for reading" {:journal/directory directory})))

(defn- state
  [{:journal/keys [state directory]}]
  (let [{:keys [status cause] :as state} @state]
    (case status
      :open state
      :closed (fail! :clio.journal/closed "Journal is closed" {:journal/directory directory})
      :uncertain (throw (ex-info "An earlier write failed; open the journal again to see what it holds"
                                 {:clio/error :clio.journal/uncertain
                                  :journal/directory directory}
                                 cause)))))

(defn checkpoint
  "The record of what was compacted, or nil if the journal is complete."
  [journal]
  (get-in (state journal) [:head :journal/checkpoint]))

(defn position
  "`{:seq :id}` of the latest event; `:seq` is 0 before the first."
  [journal]
  (let [{:keys [head segments]} (state journal)]
    (law/end (:journal/checkpoint head) (segment-end (peek segments)))))

(defn event-count
  "How many events the journal still has."
  [journal]
  (transduce (map :count) + 0 (:segments (state journal))))

(defn seal!
  "Record that everything up to now is verified, so that after a crash only what
   came later has to be. `close!` does this too."
  [journal]
  (writable! journal)
  (exclusively
   journal
   (fn []
     (let [{:keys [segments]} (state journal)]
       (swap! (:journal/state journal) assoc :segments
              (conj (pop segments) (seal-segment! (peek segments))))
       nil))))

(defn close!
  "Seal the journal and let another writer have it. Closing twice is harmless."
  [journal]
  (exclusively
   journal
   (fn []
     (let [{:keys [status]} @(:journal/state journal)]
       (when-not (= :closed status)
         (try
           (when (and (= :open status) (:journal/lock journal)) (seal! journal))
           (finally
             (swap! (:journal/state journal) assoc :status :closed)
             (some-> (:journal/lock journal) fs/release-lock!))))
       nil))))

;; --- reading ------------------------------------------------------------------

(defn- block
  "The last [seq offset] of an index that is not after `from`."
  [index from]
  (loop [low 0 high (dec (count index))]
    (if (< low high)
      (let [middle (quot (+ low high 1) 2)]
        (if (<= (first (nth index middle)) from)
          (recur middle high)
          (recur low (dec middle))))
      (nth index low))))

(defn- reduce-segment
  "Folds `f` of state, event and line; `reduced` when `f` is."
  [read-line through f init {:keys [path index bytes]} from to size]
  (let [[start offset] (block index from)
        ;; where nothing is missing, lines can be counted instead of read
        skipped (if (> start through) (max 0 (- from start)) 0)]
    (loop [result init offset offset skipped skipped]
      (if (>= offset bytes)
        result
        (let [{:lines/keys [text end]} (fs/read-lines path offset size)
              lines (str/split (subs text 0 (dec (count text))) #"\n" -1)
              result (reduce
                      (fn [result line]
                        (let [event (read-line line) seq (:event/seq event)]
                          (cond
                            (< seq from) result
                            (> seq to) (reduced (reduced result))
                            :else (let [result (f result event line)]
                                    (if (reduced? result) (reduced result) result)))))
                      result
                      (drop skipped lines))]
          (if (reduced? result)
            result
            (recur result end (max 0 (- skipped (count lines))))))))))

(defn- reduce-lines
  [{:journal/keys [read-line]} {:keys [head segments]} f init from to size]
  (let [through (get-in head [:journal/checkpoint :checkpoint/through] 0)]
    (unreduced
     (reduce
      (fn [result segment]
        (if (and (:from segment) (<= from (:to segment)) (<= (:from segment) to))
          ;; a reduced value stops the fold over segments as well
          (reduce-segment read-line through f result segment from to size)
          result))
      init
      segments))))

(defn reduce-events
  "Fold `f` over the events from revision `:from` up to and including `:to`, both
   optional, reading a part at a time. Stops early at a `reduced` value. Revisions
   dropped by compaction are passed over."
  ([journal f init] (reduce-events journal f init {}))
  ([journal f init {:keys [from to]}]
   (let [state (state journal)]
     (reduce-lines journal state (fn [result event _] (f result event)) init
                   (or from 1)
                   (or to (:seq (segment-end (peek (:segments state)))))
                   chunk-bytes))))

(defn events
  "Those events as a vector."
  ([journal] (events journal {}))
  ([journal range] (reduce-events journal conj [] range)))

(defn event-at
  "The event at a revision, or nil if there is none or it was compacted."
  [journal seq]
  (reduce-lines journal (state journal) (fn [_ event _] (reduced event)) nil seq seq 32768))

;; --- projections --------------------------------------------------------------

(def unprojected
  "Where a projection is before its first event."
  {:projection/seq 0 :projection/event-id nil})

(defn known-position?
  "Whether a projection saved at `:projection/seq` and `:projection/event-id` can go
   on from there: that event is in the journal and nothing after it was dropped."
  [journal {seq :projection/seq id :projection/event-id}]
  (let [{:checkpoint/keys [through event-id]} (checkpoint journal)]
    (cond
      (= seq 0) (nil? through)
      (= seq through) (= id event-id)
      (and through (< seq through)) false
      :else (= id (:event/id (event-at journal seq))))))

(defn advance
  "Bring a projection up to date. `projection` has :projection/state and the position
   that is from, `unprojected` at first; `apply-event` folds one event into a state.
   Refused when the projection is from a history this journal no longer has: then it
   has to be built again, from `unprojected`."
  [journal projection apply-event]
  (let [{from :projection/seq} projection]
    (when-not (or (= 0 from) (known-position? journal projection))
      (fail! :clio.journal/unknown-position
             "Projection cannot go on from its position; build it again"
             (select-keys projection [:projection/seq :projection/event-id])))
    (let [{:keys [seq id]} (position journal)]
      {:projection/seq seq
       :projection/event-id id
       :projection/state (reduce-events journal apply-event (:projection/state projection)
                                        {:from (inc from) :to seq})})))

;; --- appending ----------------------------------------------------------------

(defn subscribe!
  "Call `f` with each batch of events once it is durable, in order. Returns a
   function that ends the subscription."
  [journal f]
  (let [id (host/random-uuid)]
    (swap! (:journal/subscribers journal) assoc id f)
    (fn [] (swap! (:journal/subscribers journal) dissoc id) nil)))

(defn- tell-subscribers!
  "Each of them, even if one fails. The events are in the journal by now, so that
   is not a failed append, and is reported as something else."
  [journal events]
  (let [failures (into []
                       (keep (fn [f]
                               (try (f events) nil
                                    (catch #?(:clj Exception :cljs :default) cause cause))))
                       (vals @(:journal/subscribers journal)))]
    (when (seq failures)
      (throw (ex-info "A subscriber failed on events that were appended"
                      {:clio/error :clio.journal/subscriber-failed
                       :journal/appended events
                       :subscriber/failures (count failures)}
                      (first failures))))))

(defn- make-event
  [journal position {:event/keys [type causes at] :as facts}]
  (-> facts
      (select-keys [:event/type :event/actor :event/subject :event/data])
      (assoc :event/id (host/random-uuid)
             :event/schema (schema/schema-ref (:schema/current (:journal/runtime journal)) type)
             :event/stream (:journal/stream journal)
             :event/seq (inc (:seq position))
             :event/causes (into (if (:id position) [(:id position)] [])
                                 (remove #{(:id position)})
                                 causes)
             :event/at (or at (host/now-iso)))))

(defn- start-segment!
  "Seal the last segment and go on in a new one."
  [journal {:keys [head segments] :as state}]
  (let [position (law/end (:journal/checkpoint head) (segment-end (peek segments)))
        path (segment-path (:journal/directory journal) (:journal/generation head)
                           (inc (:seq position)))]
    (fs/create-exclusive! path)
    (assoc state :segments (conj (pop segments)
                                 (seal-segment! (peek segments))
                                 (new-segment path position)))))

(defn- write!
  "Append events that were admitted, as one durable write."
  [journal events]
  (let [state (state journal)
        full? (let [{:keys [bytes] n :count} (peek (:segments state))]
                (and (pos? n) (>= bytes (:journal/segment-bytes journal))))
        {:keys [segments] :as state} (if full? (start-segment! journal state) state)
        segment (peek segments)
        lines (mapv pr-str events)
        lock (fs/acquire-lock! (:path segment))]
    (try
      (when-not (= (:bytes segment) (fs/file-size (:path segment)))
        (fail! :clio.journal/foreign-write
               "Something else has written to the journal"
               {:path (:path segment)}))
      (fs/append-locked-text! lock (str (str/join "\n" lines) "\n"))
      (finally (fs/release-lock! lock)))
    (reset! (:journal/state journal)
            (assoc state :segments
                   (conj (pop segments)
                         (reduce (fn [segment [event line]]
                                   (extend-segment segment event (line-size line)))
                                 segment
                                 (map vector events lines)))))))

(defn- commit!
  "All of these events or, when refused, none. A failure of the write itself can
   leave any number of them: the journal then has to be opened again, and
   `append-exact!` completes what is in the exception's :clio/append-recovery."
  [journal events]
  (when (seq events)
    (try
      (write! journal events)
      (catch #?(:clj Exception :cljs :default) cause
        (swap! (:journal/state journal) assoc :status :uncertain :cause cause)
        (throw (ex-info (ex-message cause)
                        (assoc (ex-data cause) :clio/append-recovery
                               {:journal/directory (:journal/directory journal)
                                :events events})
                        cause))))
    (tell-subscribers! journal events))
  events)

(defn append!
  "Append a batch. Each entry has :event/type (a schema id of the catalog),
   :event/actor, :event/subject and :event/data, and may have :event/causes beside
   the previous event, and :event/at for something recorded later than it happened.
   Returns the complete events. All are validated before any is written, with one
   flush for the whole batch.

   With `:expected/seq` the batch is refused with :clio.journal/conflict unless
   that is the latest revision: nothing came in since the caller looked."
  ([journal entries] (append! journal entries {}))
  ([journal entries {expected :expected/seq}]
   (writable! journal)
   (exclusively
    journal
    (fn []
      (let [start (position journal)]
        (when (and expected (not= expected (:seq start)))
          (fail! :clio.journal/conflict "Journal has moved on"
                 {:expected/seq expected :actual/seq (:seq start)}))
        (commit! journal
                 (first
                  (reduce (fn [[events position] entry]
                            (let [event (make-event journal position entry)]
                              ((:journal/check! journal) event)
                              [(conj events event) (law/after event)]))
                          [[] start]
                          entries))))))))

(defn append-exact!
  "Append complete events as they are: to retry a failed append, or to copy a
   journal. Those already present are passed over, and refused if they differ.
   Returns the events that were added."
  [journal candidates]
  (writable! journal)
  (exclusively
   journal
   (fn []
     (let [latest (:seq (position journal))
           [old new] (split-with #(<= (:event/seq % 0) latest) candidates)]
       (doseq [event old
               :let [present (event-at journal (:event/seq event))]]
         (when-not (= present event)
           (fail! (if (= (:event/id present) (:event/id event))
                    :clio.ledger/id-collision
                    :clio.ledger/concurrent-stream-write)
                  "Journal already contains a different event at this stream revision"
                  {:old present :new event})))
       (reduce (fn [before event]
                 ((:journal/check! journal) event)
                 (when-let [broken (law/continuation (:journal/stream journal)
                                                     (checkpoint journal) before event)]
                   (fail! (:journal/problem broken) "Event does not continue the journal" broken))
                 (law/after event))
               (position journal)
               new)
       (commit! journal (vec new))))))

;; --- compacting ---------------------------------------------------------------

(defn- write-retained!
  "The events that stay of `segments`, in new segments. Lines are copied as they
   are. Returns {:segments :dropped :at-through}."
  [journal state segments checkpoint keep? generation]
  (let [through (:checkpoint/through checkpoint)
        directory (:journal/directory journal)
        flush! (fn [{:keys [segment lines] :as result}]
                 (if segment
                   (do (fs/write-text! (:path segment) (str (str/join "\n" lines) "\n"))
                       (-> result
                           (update :segments conj (seal-segment! segment))
                           (assoc :segment nil :lines [])))
                   result))
        add (fn [{:keys [segment segments] :as result} event line]
              (let [before (if-let [segment (or segment (peek segments))]
                             (segment-end segment) law/origin)
                    before (if (> (:event/seq event) through) (law/end checkpoint before) before)
                    segment (or segment
                                (new-segment (segment-path directory generation (:event/seq event))
                                             before))
                    result (-> result
                               (assoc :segment (extend-segment segment event (line-size line)))
                               (update :lines conj line))]
                (if (>= (get-in result [:segment :bytes]) (:journal/segment-bytes journal))
                  (flush! result)
                  result)))]
    (flush!
     (reduce-lines journal (assoc state :segments segments)
                   (fn [result event line]
                     (if (or (> (:event/seq event) through) (keep? event))
                       (add result event line)
                       (update result :dropped inc)))
                   {:segments [] :segment nil :lines [] :dropped 0}
                   1 (:to (peek segments)) chunk-bytes))))

(defn- link-segment!
  "The same file under a new generation: nothing in it changes."
  [directory generation {:keys [path from seal] :as segment}]
  (let [target (segment-path directory generation from)]
    (fs/hard-link! path target)
    (when seal (store/write-edn-atomically! (seal-path target) seal))
    (assoc segment :path target)))

(defn compact!
  "Drop the events up to and including revision `:through` that `:keep?` refuses,
   and record that under `:reason` in the journal's checkpoint. Events that stay are
   not changed, and everything after `:through` stays. Returns the new checkpoint,
   or nil if there was nothing to drop.

   The new generation is complete before the head names it, in one atomic step; a
   crash leaves either the old history or the new. Dropped events are gone: keep a
   copy of the journal first if they may be wanted."
  [journal {:keys [through keep? reason]}]
  (writable! journal)
  (exclusively
   journal
   (fn []
     (let [{:keys [head segments] :as state} (state journal)
           previous (:journal/checkpoint head)
           at-through (event-at journal through)
           through-id (cond
                        at-through (:event/id at-through)
                        (= through (:checkpoint/through previous)) (:checkpoint/event-id previous)
                        :else (fail! :clio.journal/invalid-checkpoint
                                     "A checkpoint needs a revision that the journal still has"
                                     {:checkpoint/through through}))]
       (when (< through (:checkpoint/through previous 0))
         (fail! :clio.journal/invalid-checkpoint
                "A checkpoint cannot be before the previous one"
                {:checkpoint/through through :journal/checkpoint previous}))
       (let [directory (:journal/directory journal)
             generation (inc (:journal/generation head))
             folder (generation-path directory generation)
             [old rest] (split-with #(and (:from %) (<= (:from %) through)) segments)
             checkpoint {:checkpoint/through through
                         :checkpoint/event-id through-id
                         :checkpoint/dropped (:checkpoint/dropped previous 0)
                         :checkpoint/at (host/now-iso)
                         :checkpoint/reason reason}
             _ (fs/remove-tree! folder)
             _ (fs/ensure-dir! folder)
             {retained :segments dropped :dropped}
             (write-retained! journal state (vec old) checkpoint keep? generation)]
         (if (zero? dropped)
           (do (fs/remove-tree! folder) nil)
           (let [checkpoint (update checkpoint :checkpoint/dropped + dropped)
                 linked (mapv #(link-segment! directory generation %) (filter :from rest))
                 kept (into retained linked)
                 ;; there always is a segment to go on in
                 kept (if (seq kept)
                        kept
                        (let [path (segment-path directory generation (inc through))]
                          (fs/create-exclusive! path)
                          [(new-segment path law/origin)]))
                 head (assoc head :journal/generation generation
                             :journal/checkpoint checkpoint)]
             (when-not (law/head? head)
               (fail! :clio.journal/invalid-checkpoint "Checkpoint is not valid"
                      {:journal/head head}))
             ;; links are entries of the folder like any other
             (fs/sync-directory! folder)
             (store/write-edn-atomically! (head-path directory) head)
             (swap! (:journal/state journal) assoc :head head :segments kept)
             (remove-other-generations! directory generation)
             checkpoint)))))))

;; --- as material for canonical replay -----------------------------------------

(defn read-snapshot
  "What a journal holds, for a reader that is not its writer, as {:journal/head
   :journal/ledgers}. Waits for a write in progress. All in memory: to follow a
   large journal, use `open-reader` and `reduce-events`."
  [directory]
  (loop [attempts 5]
    (let [{:journal/keys [generation] :as head} (read-head directory)
          ledgers (try
                    (ledger/read-ledgers (segment-paths directory generation))
                    (catch #?(:clj Exception :cljs :default) cause
                      ;; compacted meanwhile
                      (if (and (pos? attempts) (not= head (read-head directory)))
                        nil
                        (throw cause))))]
      (if (and ledgers (= head (read-head directory)))
        {:journal/head head :journal/ledgers ledgers}
        (if (pos? attempts)
          (recur (dec attempts))
          (fail! :clio.journal/unstable "Journal keeps being compacted while it is read"
                 {:journal/directory directory}))))))

(defn canonicalize-journals
  "The union of several journals as one validated causal history."
  [directories]
  (let [snapshots (mapv read-snapshot directories)
        revisions (mapcat #(store/load-revisions (schema-path %)) directories)]
    (canonicalize/canonicalize
     revisions
     (mapcat :journal/ledgers snapshots)
     (into {}
           (keep (fn [{{:journal/keys [stream checkpoint]} :journal/head}]
                   (when checkpoint [stream checkpoint])))
           snapshots))))
