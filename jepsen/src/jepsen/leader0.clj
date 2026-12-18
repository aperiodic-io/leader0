(ns jepsen.leader0
  "Jepsen tests for Leader0 (jepsen/README.md). `lein run test` runs one workload under a set
  of faults; `lein run suite` runs the standard matrix."
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen [checker :as checker]
                    [cli :as cli]
                    [generator :as gen]
                    [net :as net]
                    [os :as os]
                    [tests :as tests]]
            [jepsen.checker.timeline :as timeline]
            [jepsen.leader0 [client :as dc]
                              [db :as ddb]
                              [nemesis :as dn]
                              [workloads :as w]]))

(defn informational
  "A checker whose result is reported and never makes the test invalid."
  [c]
  (reify checker/Checker
    (check [_ test history opts]
      (assoc (checker/check c test history opts) :valid? true))))

;; The writes each workload acknowledges (append's :txn only when it appends; reads, snapshots,
;; consumes, reopens and takeovers write nothing a checker can lose).
(def write-fs #{:add :send :append})

(defn acked-write? [{:keys [type process f value]}]
  (and (= :ok type) (integer? process)
       (or (write-fs f)
           (and (= :txn f) (some #(= :append (first %)) value)))))

(defn acked-checker
  "Unknown unless the run acknowledged at least `:min-acked` writes: a run whose clients never
  reached the cluster (a sidecar that did not start: every op :info) has nothing to lose, and
  every other checker finds it valid."
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [n     (count (filter acked-write? history))
            least (:min-acked test 1)]
        {:valid? (if (>= n least) true :unknown) :acked n :least least}))))

(defn final-gen
  "A generator that materializes `gen` (a delay or a generator) at its first op: the final
  reads, known once the main phase is over."
  [g]
  (let [g (delay (let [x (force g)] (if (fn? x) x (vec x))))]
    (reify gen/Generator
      (op [_ test ctx] (gen/op @g test ctx))
      (update [this test ctx event] this))))

(defn lose-policy
  "Which killed nodes lose what they had not fsynced (`--lose`; all under fsync, one under write
  caching). None when the disk fault runs on LazyFS: on a full disk LazyFS acknowledges an fsync
  it cannot write back, and losing its unfsynced bytes then drops bytes the node was told were
  durable (a snapshot read back as zeros: the node refused to start, a false failure). Disk-full
  runs keep their kills, which lose nothing; kills that lose are the runs without the disk fault."
  [opts]
  (let [policy (or (:lose opts) (if (= :cache (:durability opts)) :one :all))]
    (if (and (:lazyfs opts) (contains? (set (:faults opts)) :disk))
      (do (when (not= :none policy)
            (warn "--lose" (name policy) "becomes none: LazyFS acknowledges fsync on a full disk"))
          :none)
      policy)))

(def workload-client-skew
  "The client skew a workload runs with when the run does not say: the cursor workload's
  producers' clocks disagree (a producer behind another of its writer is refused, then goes
  past the newest epoch the nodes name: rule R18)."
  {:cursor 60})

(defn client-skew
  "How far each sidecar's clock is off: the run's --client-skew-s, else its workload's."
  [opts]
  (or (:client-skew-s opts) (get workload-client-skew (:workload opts) 0)))

(defn leader0-test [opts]
  (let [workload ((w/workloads (:workload opts)) opts)
        db       (ddb/db)
        faults   (:faults opts)
        cache?   (= :cache (:durability opts))
        opts     (assoc opts
                        :flush-delay-ms (if cache? (:flush-delay-ms opts) 0)
                        :lose (lose-policy opts)
                        :faketime? (contains? faults :clock)
                        :client-skew-s (client-skew opts)
                        :binary (str "leader0-node-" (name (:build opts))))
        nem      (dn/package (assoc opts :db db :interval (:nemesis-interval opts)))]
    (merge tests/noop-test
           opts
           {:name      (str/join "-" [(name (:workload opts)) (name (:durability opts)) (name (:build opts))
                                      (if (seq faults) (str/join "," (map name (sort faults))) "none")])
            :start-ms  (System/currentTimeMillis)
            :token     "jepsen"
            :os        os/noop
            :db        db
            :net       net/iptables
            :client    (dc/client workload)
            :nemesis   (:nemesis nem)
            :home-streams (:home-streams workload)
            :checker   (checker/compose
                         {:workload   (:checker workload)
                          :acked      (acked-checker)
                          :stats      (informational (checker/stats))
                          :exceptions (checker/unhandled-exceptions)
                          :perf       (checker/perf {:nemeses (:perf nem)})
                          :timeline   (timeline/html)})
            :generator (gen/phases
                         (->> (:generator workload)
                              (gen/stagger (/ (:rate opts)))
                              (gen/nemesis (:generator nem))
                              (gen/time-limit (:time-limit opts)))
                         (gen/log "Healing")
                         (gen/nemesis (:final-generator nem))
                         (gen/log "Waiting for repair")
                         (gen/sleep (:quiesce-s opts))
                         (gen/log "Final reads")
                         (gen/clients (final-gen (:final-generator workload))))})))

(defn parse-faults [s]
  (case s
    ("" "none") #{}
    "all"       dn/all-faults
    (set (map keyword (str/split s #",")))))

(def cli-opts
  [["-w" "--workload NAME" "append, set, order, dedup, owned or cursor"
    :default :append :parse-fn keyword :validate [w/workloads "unknown workload"]]
   [nil "--nemesis FAULTS" "comma-separated: partition,kill,pause,clock,disk,membership,restart,wipe; all (every one but wipe, which is asked for by name and never beside kill, restart, membership, disk, pause or partition); none"
    :id :faults :default #{} :parse-fn parse-faults
    :validate [#(every? dn/known-faults %) "unknown fault"
               #(nil? (dn/fault-conflict %)) "wipe cannot run with kill, restart, membership, disk, pause or partition: together they can take a majority of a stream's copies"]]
   [nil "--durability MODE" "fsync (flush_delay_ms 0) or cache (write caching)"
    :default :fsync :parse-fn keyword :validate [#{:fsync :cache} "fsync or cache"]]
   [nil "--flush-delay-ms MS" "flush_delay_ms under --durability cache"
    :default 100 :parse-fn parse-long]
   [nil "--build NAME" "leader0 or full"
    :default :leader0 :parse-fn keyword :validate [#{:leader0 :full} "leader0 or full"]]
   [nil "--lose POLICY" "killed nodes that lose un-fsynced writes (LazyFS): all, one, none (default: all under fsync, one under cache)"
    :parse-fn keyword :validate [#{:all :one :none} "all, one or none"]]
   [nil "--[no-]lazyfs" "data directories on LazyFS" :default true]
   [nil "--rate HZ" "operations a second, over all workers" :default 50 :parse-fn read-string]
   [nil "--nemesis-interval S" "seconds between faults" :default 10 :parse-fn read-string]
   [nil "--schedule MODE" "all (every fault at once) or shifting (a changing subset)"
    :default :all :parse-fn keyword :validate [#{:all :shifting} "all or shifting"]]
   [nil "--clock-skew-s S" "a node's wall clock moves up to this far either way" :default 300 :parse-fn parse-long]
   [nil "--client-skew-s S" "each sidecar's clock (its epochs) off by up to this far (default: the workload's, client-skew)" :parse-fn parse-long]
   [nil "--op-timeout-ms MS" "an operation's deadline in the sidecar" :default 10000 :parse-fn parse-long]
   [nil "--rpc-timeout-ms MS" "the nodes' and the client's RPC timeout" :default 500 :parse-fn parse-long]
   [nil "--target-copies N" "target_copies" :default 3 :parse-fn parse-long]
   [nil "--min-acked N" "writes the run must acknowledge, or its verdict is unknown" :default 10 :parse-fn parse-long]
   [nil "--quiesce-s S" "seconds for repair between healing and the final reads" :default 20 :parse-fn read-string]
   [nil "--sidecar PATH" "the sidecar binary" :default "/jepsen/sidecar/target/release/leader0-jepsen-sidecar"]])

(def standard-faults
  "The suite's nemeses: each fault alone, and all of them composed (`wipe` only alone)."
  [#{:kill} #{:partition} #{:pause} #{:clock} #{:disk} #{:membership} #{:restart} #{:wipe}
   #{:partition :kill :pause :clock :membership}])

(defn suite-tests
  "The standard matrix for the given workloads (default all): every nemesis under fsync, kills
  and the composed nemesis under write caching too."
  [opts]
  (let [workloads (or (:suite-workloads opts) (keys w/workloads))]
    (for [wl workloads
          [durability faults] (concat (for [f standard-faults] [:fsync f])
                                      [[:cache #{:kill}] [:cache (last standard-faults)]])]
      (leader0-test (assoc opts :workload wl :durability durability :faults faults)))))

(defn -main [& args]
  (cli/run! (merge (cli/single-test-cmd {:test-fn leader0-test :opt-spec cli-opts})
                   {"suite" (get (cli/test-all-cmd
                                         {:tests-fn suite-tests
                                          :opt-spec (conj cli-opts
                                                          [nil "--suite-workloads LIST" "comma-separated workloads (default all)"
                                                           :parse-fn #(map keyword (str/split % #","))])})
                                 "test-all")}
                   (cli/serve-cmd))
            args))
