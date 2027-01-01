(ns clio.law.journal
  "Laws of a journal: one stream, kept by one writer in consecutive segments.

   A journal is complete from its first revision, or from its checkpoint. A
   checkpoint is the explicit record that older history was compacted: up to and
   including `:checkpoint/through` only some of the original events remain, each
   unchanged; every later event is present."
  (:require [clio.law.schema :as schema-law]
            [malli.core :as m]))

(def checkpoint-schema
  [:map {:closed true}
   [:checkpoint/through [:int {:min 1}]]
   ;; the id of the event at `through`, which its successor names as a cause
   [:checkpoint/event-id schema-law/uuid-string-schema]
   ;; [revision causes] of each event up to `through`, also if it was dropped, that
   ;; named causes of other streams: what stays must still come after those
   [:checkpoint/foreign [:vector [:tuple [:int {:min 1}]
                                  [:vector {:min 1} schema-law/uuid-string-schema]]]]
   ;; of all compactions together
   [:checkpoint/dropped [:int {:min 1}]]
   [:checkpoint/at [:string {:min 1}]]
   [:checkpoint/reason [:string {:min 1}]]])

(def head-schema
  [:map {:closed true}
   [:journal/format [:= 1]]
   [:journal/stream [:string {:min 1}]]
   [:journal/generation [:int {:min 1}]]
   [:journal/checkpoint [:maybe checkpoint-schema]]])

(def seal-schema
  "What was verified of a segment. Disposable: it can be derived again."
  [:map {:closed true}
   [:seal/bytes [:int {:min 0}]]
   [:seal/sha256 schema-law/hash-schema]
   [:seal/from [:maybe [:int {:min 1}]]]
   [:seal/to [:maybe [:int {:min 1}]]]
   [:seal/count [:int {:min 0}]]
   [:seal/before [:map {:closed true}
                  [:seq [:int {:min 0}]]
                  [:id [:maybe schema-law/uuid-string-schema]]]]
   [:seal/last-id [:maybe schema-law/uuid-string-schema]]
   [:seal/index [:vector [:tuple [:int {:min 1}] [:int {:min 0}]]]]])

(def ^:private valid-head? (m/validator head-schema))
(def ^:private valid-seal? (m/validator seal-schema))

(defn head? [value] (valid-head? value))
(defn seal? [value] (valid-seal? value))

(def origin
  "The position before the first event."
  {:seq 0 :id nil})

(defn continuation
  "Whether `event` may follow position `before` (`{:seq :id}`) in `stream`.
   Returns nil, or a map naming the law that is broken.

   Up to the checkpoint revisions only have to increase. From there on they are
   contiguous, and each names the one before it."
  [stream checkpoint before event]
  (let [{:event/keys [seq causes]} event
        through (:checkpoint/through checkpoint 0)
        before (if (and checkpoint (< (:seq before) through) (> seq through))
                 {:seq through :id (:checkpoint/event-id checkpoint)}
                 before)
        problem (cond
                  (not= stream (:event/stream event)) :clio.journal/foreign-stream
                  (<= seq (:seq before)) :clio.journal/revision-not-increasing
                  (<= seq through) nil
                  (not= seq (inc (:seq before))) :clio.journal/stream-gap
                  (and (:id before) (not-any? #{(:id before)} causes))
                  :clio.journal/predecessor-not-causal)]
    (when problem
      {:journal/problem problem
       :expected/after before
       :actual/seq seq
       :event/id (:event/id event)})))

(defn after
  "The position an event leaves a journal at."
  [event]
  {:seq (:event/seq event) :id (:event/id event)})

(defn end
  "Where a journal stands whose last remaining event is at `position`: its
   checkpoint may be later, if nothing after it was written yet."
  [checkpoint position]
  (if (< (:seq position) (:checkpoint/through checkpoint 0))
    {:seq (:checkpoint/through checkpoint) :id (:checkpoint/event-id checkpoint)}
    position))
