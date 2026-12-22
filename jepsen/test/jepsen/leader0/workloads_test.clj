(ns jepsen.leader0.workloads-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen.checker :as checker]
            [jepsen.leader0.workloads :as w]))

(defn- check [ops]
  (:valid? (checker/check (w/cursor-checker) {} (map-indexed #(assoc %2 :index %1) ops) {})))

(defn- op [t f c & kv] (merge {:type t :f f :process 0 :value {:group "g9"} :cursor c} (apply hash-map kv)))

;; Run 48212214258 (cursor, kill), group g9 on log p4: commit 18 acked; a node restarted from
;; before it answers a reopen at 15 (behind, by design: redelivered, nothing skipped); the group
;; commits 17, acked; its final reopen resumes at 17, its last acknowledged commit.
(deftest a-final-resume-at-the-last-acknowledged-commit-is-not-behind
  (is (= true (check [(op :ok :commit {"p4" 18})
                      (op :ok :reopen {"p4" 15})
                      (op :ok :commit {"p4" 17})
                      (op :ok :reopen {"p4" 17} :final? true)]))))

;; a final resume behind the last acknowledged commit is behind
(deftest a-final-resume-behind-the-last-acknowledged-commit-is-behind
  (is (= false (check [(op :ok :commit {"p4" 18})
                       (op :ok :reopen {"p4" 17} :final? true)]))))

;; a commit whose outcome is unknown after it may have been applied: resuming there is not behind
(deftest a-final-resume-at-a-commit-of-unknown-outcome-is-not-behind
  (is (= true (check [(op :ok :commit {"p4" 18})
                      (op :info :commit {"p4" 16})
                      (op :ok :reopen {"p4" 16} :final? true)]))))

;; set and order move to new streams every `rotate` values: the final reads cover every
;; generation written, each stream read 3 times and snapshotted on each node
(deftest the-final-reads-cover-every-generation-of-streams
  (let [ops     (w/set-finals "order/" (inc (* 2 w/rotate)) 5)
        streams (set (map (comp :stream :value) ops))]
    (is (= streams (set (mapcat #(w/set-streams "order/" %) [0 1 2]))))
    (is (= (* 12 3) (count (filter #(= :read (:f %)) ops))))
    (is (= (* 12 5) (count (filter #(= :snapshot (:f %)) ops))))
    (is (every? :final? ops))))

;; an acknowledged owned entry the final read lacks is reported with the nodes whose final
;; snapshot holds it (none: lost; some: the read was served by a node that lacks it)
(deftest an-entry-the-final-read-lacks-is-reported-with-the-nodes-that-hold-it
  (let [h   (map-indexed #(assoc %2 :index %1)
                         [{:type :ok :f :append :process 0 :value {:stream "own/0" :v 7} :epoch 1 :seq 0}
                          {:type :ok :f :append :process 0 :value {:stream "own/0" :v 8} :epoch 1 :seq 1}
                          {:type :ok :f :read :process 0 :final? true :value {:stream "own/0" :log [[1 1 8]]}}
                          {:type :ok :f :snapshot :process 0 :final? true :value {:stream "own/0" :node 0 :log [[1 1 8]]}}
                          {:type :ok :f :snapshot :process 0 :final? true :value {:stream "own/0" :node 2 :log [[1 0 7] [1 1 8]]}}])
        r   (checker/check (w/owned-checker) {} h {})]
    (is (= false (:valid? r)))
    (is (= [["own/0" {:seq 0 :nodes [2]}]] (:missing-held-by r)))))

;; a non-owner's read of an owned stream comes in arrival order: put in sequence order first
(deftest an-owned-read-is-checked-in-sequence-order
  (is (= [[5 0 10] [6 1 11] [9 2 12]]
         (w/owned-log {:events [["o" 9 2 0 "12"] ["o" 5 0 0 "10"] ["o" 6 1 0 "11"]]}))))

;; Run 48466880219 (dedup, partition) and its local repeat: id 14306 acknowledged, the
;; workload's conflict (other bytes at its identity) answered Conflict with an unknown outcome,
;; and a node cut off when the original was acknowledged served the conflict's bytes until it
;; learned of it (spec/README "What readers are served": strict ReadsAcked is not built). The
;; final reads, after healing, hold the original (ReadsAckedSettled): informational.
(def ^:private dd-ev ["b3" 1796879734680201314 9 1796879612328306])

(defn- dd-check [test conflict-type final-v]
  (let [send {:id 14306 :attempt "71f0" :feed "b" :thread 3}
        ev   {:t 1796879612328306 :id "d14306" :v "14306|71f0"}
        id   {:stream "dd/2.3" :writer "b3" :epoch 1796879734680201314 :seq 9 :event ev}
        h    (map-indexed #(assoc %2 :index %1 :process 0)
                          [{:type :ok :f :send :value send}
                           {:type :ok :f :read :value {:stream "dd/2.3" :dedup false
                                                       :events [(conj dd-ev "14306|71f0|conflict")]}}
                           {:type conflict-type :f :conflict :value id}
                           {:type :ok :f :read :final? true
                            :value {:stream "dd/2.3" :dedup true :events [(conj dd-ev final-v)]}}])]
    (checker/check (w/dd-checker) test h {})))

(deftest a-conflict-read-before-healing-and-settled-after-is-informational
  (let [r (dd-check {:durability :fsync} :info "14306|71f0")]
    (is (= true (:valid? r)))
    (is (= [["14306" "71f0" "conflict"]] (:conflict-read-before-heal r)))))

(deftest a-conflict-in-a-final-read-is-invalid
  (is (= false (:valid? (dd-check {:durability :fsync} :info "14306|71f0|conflict")))))

;; NoConflictingAcks holds while no node lost a copy: under fsync an acknowledged batch is on
;; disk on its copies, so a second variant acknowledged is a bug; under write caching a kill
;; loses copies' unsynced tails (the documented premise), so it is informational, and its
;; bytes may be the ones that settle
(deftest an-acknowledged-conflict-is-invalid-under-fsync
  (is (= false (:valid? (dd-check {:durability :fsync} :ok "14306|71f0")))))

(deftest an-acknowledged-conflict-under-write-caching-is-informational
  (let [r (dd-check {:durability :cache} :ok "14306|71f0|conflict")]
    (is (= true (:valid? r)))
    (is (= 1 (count (:conflict-acked-copy-lost r))))))

;; a move to a node that lacks the identity lets a reused identity's other bytes be acknowledged
;; too, and settle in place of the original (MC_move_conflict, NoConflictingAcks: a known limit,
;; spec/README "A stream's nodes"); under the membership nemesis it is informational
(deftest a-conflict-under-a-membership-change-is-informational
  (let [r (dd-check {:durability :fsync :faults #{:membership}} :ok "14306|71f0|conflict")]
    (is (= true (:valid? r)))
    (is (= [["14306" "71f0" "conflict"]] (:conflict-moved r)))
    (is (= 1 (count (:conflict-acked-copy-lost r))))))
