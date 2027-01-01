(ns clio.domain.canonicalize
  (:require [clio.domain.schema :as schema]
            [clio.law.journal :as journal-law]))

(defn- fail!
  [type message data]
  (throw (ex-info message (assoc data :clio/error type))))

(defn- validate-and-dedupe
  [revisions events]
  (let [check! (schema/event-checker revisions)]
    (vals
     (reduce
      (fn [by-id event]
        (check! event)
        (let [id (:event/id event)]
          (if-let [old (get by-id id)]
            (if (= old event)
              by-id
              (fail! :clio.canonicalize/id-collision
                     "The same event id has different contents"
                     {:event/id id :first old :second event}))
            (assoc by-id id event))))
      {}
      events))))

(defn- event-by-id
  [events]
  (into {} (map (juxt :event/id identity)) events))

(defn- compacted-parent?
  "Whether the checkpoint of an event's own stream accounts for a missing parent:
   the event is from before it, or the parent is the event it was made at. Parents
   in other streams are in the checkpoint, and `verify-foreign-parents!` wants them."
  [checkpoints event parent]
  (when-let [checkpoint (get checkpoints (:event/stream event))]
    (or (<= (:event/seq event) (:checkpoint/through checkpoint))
        (= parent (:checkpoint/event-id checkpoint)))))

(defn- verify-foreign-parents!
  "What compacted history named of other streams has to be there, also where the
   event that named it is gone: the order of what is left depends on it."
  [by-id checkpoints]
  (doseq [[stream {:checkpoint/keys [foreign]}] checkpoints
          [seq parents] foreign
          parent parents]
    (when-not (contains? by-id parent)
      (fail! :clio.canonicalize/missing-parent
             "Compacted history references a causal parent absent from the ledger union"
             {:event/stream stream :event/seq seq :missing/event-id parent}))))

(defn- verify-parents!
  [by-id checkpoints]
  (verify-foreign-parents! by-id checkpoints)
  (doseq [[id event] by-id
          parent (:event/causes event)]
    (when-not (or (contains? by-id parent)
                  (compacted-parent? checkpoints event parent))
      (fail! :clio.canonicalize/missing-parent
             "Event references a causal parent absent from the ledger union"
             {:event/id id :missing/event-id parent})))
  by-id)

(defn- verify-stream-slots!
  [events]
  (doseq [[[stream seq] slot-events]
          (group-by (juxt :event/stream :event/seq) events)]
    (when (> (count slot-events) 1)
      (fail! :clio.canonicalize/concurrent-stream-write
             "Multiple distinct events claim the same stream revision"
             {:event/stream stream
              :event/seq seq
              :event/ids (mapv :event/id slot-events)})))
  events)

(defn- verify-compacted-history!
  "A stream with a checkpoint: gaps only before it, complete from there on."
  [stream checkpoint ordered]
  (reduce
   (fn [before event]
     (when-let [{:journal/keys [problem] :as broken}
                (journal-law/continuation stream checkpoint before event)]
       (fail! (if (= problem :clio.journal/predecessor-not-causal)
                :clio.canonicalize/stream-predecessor-not-causal
                :clio.canonicalize/stream-gap)
              "A compacted stream must be complete after its checkpoint"
              (assoc broken :event/stream stream :stream/checkpoint checkpoint)))
     (journal-law/after event))
   journal-law/origin
   ordered))

(defn- verify-complete-history!
  [events]
  (doseq [[stream stream-events] (group-by :event/stream events)]
    (let [ordered (sort-by :event/seq stream-events)]
      (doseq [[expected event] (map vector (iterate inc 1) ordered)]
        (when-not (= expected (:event/seq event))
          (fail! :clio.canonicalize/stream-gap
                 "Stream revisions must be contiguous from one"
                 {:event/stream stream
                  :expected/seq expected
                  :actual/seq (:event/seq event)
                  :event/id (:event/id event)})))
      (doseq [[previous event] (partition 2 1 ordered)]
        (when-not (some #{(:event/id previous)} (:event/causes event))
          (fail! :clio.canonicalize/stream-predecessor-not-causal
                 "Each stream revision must directly name its previous revision as a cause"
                 {:event/stream stream
                  :previous/event-id (:event/id previous)
                  :event/id (:event/id event)})))))
  events)

(defn- verify-stream-history!
  [events checkpoints]
  (let [compacted? #(contains? checkpoints (:event/stream %))]
    (verify-complete-history! (remove compacted? events))
    (doseq [[stream stream-events] (group-by :event/stream (filter compacted? events))]
      (verify-compacted-history! stream (get checkpoints stream)
                                 (sort-by :event/seq stream-events))))
  events)

(defn- stream-neighbours
  "{event-id id-before-it} in streams whose own causal chain has compacted gaps."
  [by-id checkpoints]
  (into {}
        (mapcat (fn [[_ events]]
                  (->> (sort-by :event/seq events)
                       (map :event/id)
                       (partition 2 1)
                       (map (fn [[previous id]] [id previous])))))
        (->> (vals by-id)
             (filter #(contains? checkpoints (:event/stream %)))
             (group-by :event/stream))))

(defn- inherited-parents
  "{event-id foreign-ids}: what dropped events came after, the next event that is
   left of their stream comes after too."
  [by-id checkpoints]
  (let [streams (group-by :event/stream (vals by-id))]
    (reduce
     (fn [inherited [stream {:checkpoint/keys [foreign]}]]
       (loop [inherited inherited
              left (sort-by :event/seq (get streams stream))
              foreign (sort-by first foreign)]
         (if-let [[seq parents] (first foreign)]
           (let [left (drop-while #(< (:event/seq %) seq) left)]
             (if-let [event (first left)]
               (recur (update inherited (:event/id event) (fnil into #{}) parents) left (rest foreign))
               inherited))
           inherited)))
     {}
     checkpoints)))

(defn- graph
  [by-id checkpoints]
  (let [neighbours (stream-neighbours by-id checkpoints)
        inherited (inherited-parents by-id checkpoints)
        parents (into {}
                      (map (fn [[id event]]
                             [id (into (if-let [previous (get neighbours id)] #{previous} #{})
                                       (filter #(contains? by-id %))
                                       (concat (get inherited id) (:event/causes event)))]))
                      by-id)
        children
        (reduce-kv
         (fn [acc id parent-ids]
           (reduce (fn [acc parent-id]
                     (update acc parent-id (fnil conj #{}) id))
                   acc
                   parent-ids))
         (zipmap (keys by-id) (repeat #{}))
         parents)]
    {:parents parents
     :children children}))

(defn- tie-key
  [by-id id]
  (let [event (get by-id id)]
    [(:event/stream event) (:event/seq event) id]))

(defn- topo-order
  "Kahn's algorithm with a `ready` set ordered by `tie-key` so the next event
   to emit is always the current minimum. Sorting the whole shrinking ready
   set on every pop (as a plain set + `sort-by` would) is O(n log n) per
   event; keeping `ready` as a sorted-set of tie-keys makes both the min
   lookup and each insert/remove O(log n), so a history with many
   graph-incomparable events (e.g. thousands of independent single-event
   streams) stays O(n log n) overall instead of O(n^2 log n)."
  [by-id {:keys [parents children]}]
  (let [indegree (into {} (map (fn [[id parent-ids]] [id (count parent-ids)])) parents)
        ready (into (sorted-set)
                    (keep (fn [[id degree]] (when (zero? degree) (tie-key by-id id))))
                    indegree)]
    (loop [indegree indegree
           ready ready
           order []]
      (if (empty? ready)
        (if (= (count order) (count by-id))
          order
          (fail! :clio.canonicalize/causal-cycle
                 "Causal graph contains a cycle"
                 {:remaining/event-ids
                  (->> indegree
                       (keep (fn [[id degree]] (when (pos? degree) id)))
                       vec)}))
        (let [key (first ready)
              id (peek key)
              child-ids (get children id #{})
              [next-indegree next-ready]
              (reduce
               (fn [[degrees candidates] child-id]
                 (let [degree (dec (get degrees child-id))
                       degrees (assoc degrees child-id degree)]
                   [degrees
                    (cond-> candidates
                      (zero? degree) (conj (tie-key by-id child-id)))]))
               [indegree (disj ready key)]
               child-ids)]
          (recur next-indegree next-ready (conj order id)))))))

(defn canonicalize
  "Union arbitrarily partitioned ledgers into one validated causal history.

   Physical ledger order is ignored. Exact UUID duplicates collapse. Conflicting
   UUIDs, absent causal parents, competing stream revisions, stream gaps, broken
   predecessor causality, and graph cycles are refused. Concurrent events in
   different streams remain unordered by the graph; a stable tie-break is used
   only to produce deterministic replay material.

   `checkpoints` is {stream checkpoint} for streams whose older history was
   compacted (see clio.law.journal). Without one, a stream must be complete."
  ([revisions ledgers] (canonicalize revisions ledgers {}))
  ([revisions ledgers checkpoints]
   (let [events (validate-and-dedupe revisions (mapcat identity ledgers))
         by-id (-> events
                   verify-stream-slots!
                   (verify-stream-history! checkpoints)
                   event-by-id
                   (verify-parents! checkpoints))
         dag (graph by-id checkpoints)
         order (topo-order by-id dag)]
     {:canonical/events (mapv by-id order)
      :canonical/event-ids order
      :canonical/by-id by-id
      :canonical/graph dag})))
