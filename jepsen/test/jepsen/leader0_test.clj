(ns jepsen.leader0-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen.checker :as checker]
            [jepsen.leader0 :as d]))

;; A run in which the sidecar never started answered every op :info, and its checkers, finding
;; nothing acknowledged to lose, all said valid: "Everything looks good" of a run that tested
;; nothing. A run must acknowledge some writes before its verdict means anything.
(defn- op [type f value] {:type type :process 0 :f f :value value})

(deftest a-run-that-acknowledged-too-few-writes-is-unknown
  (let [c       (d/acked-checker)
        check   (fn [history least] (:valid? (checker/check c {:min-acked least} history {})))
        reads   (repeat 20 (op :ok :read {:stream "s"}))
        infos   (repeat 20 (op :info :send {:id 1}))
        sends   (repeat 3 (op :ok :send {:id 1}))
        appends (repeat 3 (op :ok :txn [[:append 1 2]]))
        nemesis [{:type :info :process :nemesis :f :kill}]]
    (is (= :unknown (check (concat reads infos nemesis) 1)) "reads alone acknowledge nothing")
    (is (= :unknown (check sends 4)) "below the minimum")
    (is (true? (check sends 3)))
    (is (true? (check appends 3)) "a txn that appends is a write")
    (is (= :unknown (check (repeat 3 (op :ok :txn [[:r 1 nil]])) 1)) "one that only reads is not")))

;; LazyFS acknowledges an fsync it could not write back on a full disk, and a later "lose what
;; was not fsynced" then drops bytes the node was told were durable: a snapshot written whole
;; on a full disk read back as zeros, and the node refused to start (a false failure). With the
;; disk fault, a kill loses nothing; without it, the policy stands.
(deftest kills-lose-nothing-when-the-disk-fault-runs-on-lazyfs
  (is (= :none (d/lose-policy {:lazyfs true :faults #{:disk :kill}})))
  (is (= :none (d/lose-policy {:lazyfs true :faults #{:disk} :lose :one})))
  (is (= :all (d/lose-policy {:lazyfs true :faults #{:kill}})))
  (is (= :one (d/lose-policy {:lazyfs true :faults #{:kill} :lose :one})))
  (is (= :all (d/lose-policy {:lazyfs false :faults #{:disk :kill}}))
      "without LazyFS nothing is lost anyway: the policy is left as it is"))

;; A wipe loses one node's disk for good: beside kills (with lost tails), restarts or a full
;; disk it can take a majority of a stream's copies, which loses data by
;; construction. `--nemesis all` leaves it out, a run asks for it by name, and the suite runs
;; it alone.
(deftest the-wipe-is-asked-for-by-name-and-never-beside-faults-that-take-copies
  (let [errors (fn [s] (:errors (clojure.tools.cli/parse-opts ["--nemesis" s] d/cli-opts)))]
    (is (empty? (errors "wipe")))
    (is (empty? (errors "wipe,clock")))
    (is (re-find #"wipe cannot run" (str (first (errors "wipe,partition")))))
    (is (empty? (errors "all")))
    (is (not (contains? (d/parse-faults "all") :wipe)))
    (is (re-find #"wipe cannot run" (str (first (errors "wipe,kill")))))
    (is (some #{#{:wipe}} d/standard-faults) "the suite runs it alone")
    (is (not-any? #(and (:wipe %) (< 1 (count %))) d/standard-faults))))

;; Producers whose clocks disagree: a producer's epoch is its clock, and one whose clock is
;; behind another's of the same writer is refused, then goes past the newest epoch the nodes
;; name (rule R18, clients/ARCHITECTURE.md). The cursor workload, whose readers fold writers'
;; epochs, runs with its sidecars' clocks skewed unless the run says how far; the others not.
;; A cell's members do not change yet: `membership` is no fault a run can ask for, alone or
;; in a list (the old harness knew it and refused it only as a conflict).
(deftest membership-is-an-unknown-fault
  (let [errors (fn [s] (:errors (clojure.tools.cli/parse-opts ["--nemesis" s] d/cli-opts)))]
    (is (re-find #"unknown fault" (str (first (errors "membership")))))
    (is (re-find #"unknown fault" (str (first (errors "kill,membership")))))))

;; The node refuses write caching (flush_delay_ms > 0): a run has no durability to choose.
(deftest a-run-has-no-durability-option
  (is (not-any? #(#{"--durability MODE" "--flush-delay-ms MS"} (second %)) d/cli-opts)))

(deftest the-cursor-workload-runs-with-its-clients-clocks-skewed
  (is (= 60 (d/client-skew {:workload :cursor})))
  (is (= 0 (d/client-skew {:workload :cursor :client-skew-s 0})) "a run that says 0")
  (is (= 5 (d/client-skew {:workload :append :client-skew-s 5})))
  (is (= 0 (d/client-skew {:workload :append})))
  (is (nil? (:default (some #(when (= "--client-skew-s S" (second %)) (apply hash-map (drop 3 %)))
                            d/cli-opts)))
      "no default on the command line: the workload's"))
