(ns jepsen.leader0.nemesis
  "The faults (jepsen/README.md, \"Nemeses\"), each a package of a nemesis, a generator and a
  final generator that heals it, composed with jepsen.nemesis.combined:

    partition   random halves, majority/minority, one node, a minority third, a bridge,
                overlapping majorities in a ring, the workload's home nodes isolated
    kill        SIGKILL of one, a minority, a majority or every node, then restart; with
                LazyFS, a killed node loses what it had not fsynced (the test's :lose policy)
    pause       SIGSTOP/SIGCONT, held for the interval (longer than every timeout)
    clock       each node's wall clock skewed and jumped (libfaketime), up to :clock-skew-s
    disk        the data volume filled to a few MiB free (the write gate) or to none
    membership  the list of nodes shrunk and grown (leader0-node place): streams move
    restart     the whole cluster killed and restarted at once
    wipe        one node killed, its data directory emptied (a disk lost for good), restarted:
                one at a time, the next only once it has caught up from its peers"
  (:require [cheshire.core :as json]
            [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen [control :as c]
                    [db]
                    [generator :as gen]
                    [nemesis :as n]
                    [util :as util :refer [meh]]]
            [jepsen.nemesis.combined :as nc]
            [jepsen.leader0 [db :as ddb]
                              [client :as dc]]))

(def known-faults #{:partition :kill :pause :clock :disk :membership :restart :wipe})

(def all-faults
  "What `--nemesis all` runs: every fault but `wipe`, which a run asks for by name, beside the
  faults that cannot take its copies (`fault-conflict`). `membership` is in neither: a cell's
  members do not change yet."
  (disj known-faults :wipe :membership))

(def wipe-conflicts
  "The faults `wipe` is never composed with. A wipe takes one node's copies for good; kills
  (with lost tails), whole-cluster restarts and the moves of membership can take more copies
  with it than a majority leaves, which loses data by construction; a full disk, a partition or
  a frozen peer hides how far the cell's log goes, which `caught-up?` asks of every node."
  #{:kill :restart :membership :disk :pause :partition})

(defn fault-conflict
  "A message naming the faults of `faults` that must not run together, or nil."
  [faults]
  (or (when (contains? faults :wipe)
        (when-let [with (seq (sort (filter wipe-conflicts faults)))]
          (str "wipe cannot run with " (str/join ", " (map name with))
               ": together they can take a majority of a stream's copies")))
      (when (contains? faults :membership)
        "membership cannot run: a cell's members do not change yet")))

;; ---------------------------------------------------------------------------- partitions

(defn home-nodes!
  "The home node (first in placement) of each of the workload's streams, by a sidecar's
  answer, into the DB's primaries."
  [test]
  (when-let [streams (seq (:home-streams test))]
    (let [sc (dc/connect! test (dc/spawn test))]
      (try
        (let [nodes (vec (:nodes test))
              homes (->> streams
                         (keep (fn [s] (let [a (dc/call! sc {:op "nodes" :stream s} 20000)]
                                         (some-> a :nodes first nodes))))
                         distinct)]
          (info "home nodes" homes)
          (reset! (:stream-nodes (:db test)) homes))
        (finally (dc/close! sc))))))

(defn partition-package [opts]
  (let [db    (:db opts)
        specs [:one :minority-third :majority :majorities-ring :bridge :primaries]
        start (fn [test _]
                (let [spec (rand-nth specs)]
                  {:type :info :f :start-partition
                   :value (if (= :bridge spec) (n/bridge (shuffle (:nodes test))) spec)}))
        inner (nc/partition-nemesis db)]
    {:generator       (->> (gen/flip-flop start (gen/repeat {:type :info :f :stop-partition}))
                           (gen/stagger (:interval opts)))
     :final-generator {:type :info :f :stop-partition}
     :nemesis         (reify n/Reflection
                        (fs [_] #{:start-partition :stop-partition})
                        n/Nemesis
                        (setup! [this test]
                          (meh (home-nodes! test))
                          (n/setup! inner test)
                          this)
                        (invoke! [_ test op] (n/invoke! inner test op))
                        (teardown! [_ test] (n/teardown! inner test)))
     :perf            #{{:name "partition" :start #{:start-partition} :stop #{:stop-partition}
                         :color "#E9DCA0"}}}))

;; ---------------------------------------------------------------------- kills and restarts

(defn lose-set
  "Which of the killed nodes lose their un-fsynced writes. :all suits fsync (ack means
  durable: losing them may cost nothing acknowledged); :one suits write caching, whose acks
  rest on the replicas until the deferred fsync (AGENTS.md): one node at a time loses what
  only the others hold; :none keeps them (a process crash)."
  [test nodes]
  (case (:lose test)
    :all  (set nodes)
    :one  #{(rand-nth (vec nodes))}
    :none #{}))

(defn kill-nemesis
  "Kills and starts (fs #{:kill :start}), or whole-cluster restarts (#{:restart}): two nemeses,
  as jepsen.nemesis/compose takes each :f from one."
  [db fs]
  (reify n/Reflection
    (fs [_] fs)
    n/Nemesis
    (setup! [this test] this)
    (invoke! [_ test op]
      (case (:f op)
        :start (assoc op :value (c/on-nodes test (fn [t node] (ddb/start! t node))))
        (:kill :restart)
        (let [nodes (if (= :restart (:f op)) (:nodes test) (nc/db-nodes test db (:value op)))
              lose  (lose-set test nodes)
              res   (c/on-nodes test nodes (fn [t node] (ddb/kill! t node (contains? lose node))))]
          (when (= :restart (:f op))
            (c/on-nodes test nodes (fn [t node] (ddb/start! t node))))
          (assoc op :value res))))
    (teardown! [_ test])))

(defn kill-package [opts]
  (let [targets [:one :minority :majority :all]
        kill    (fn [_ _] {:type :info :f :kill :value (rand-nth targets)})]
    {:generator       (->> (gen/flip-flop kill (gen/repeat {:type :info :f :start :value :all}))
                           (gen/stagger (:interval opts)))
     :final-generator {:type :info :f :start :value :all}
     :nemesis         (kill-nemesis (:db opts) #{:kill :start})
     :perf            #{{:name "kill" :start #{:kill} :stop #{:start} :color "#E9A4A0"}}}))

(defn restart-package [opts]
  {:generator       (->> (gen/repeat {:type :info :f :restart})
                         (gen/stagger (* 3 (:interval opts))))
   :final-generator nil
   :nemesis         (kill-nemesis (:db opts) #{:restart})
   :perf            #{{:name "restart" :fs #{:restart} :color "#C080E0"}}})

;; --------------------------------------------------------------------------------- wipes

(def catch-up-interval-ms
  "How long the final heal waits between a wiped node's samples."
  2000)

(def catch-up-deadline-ms
  "How long the final heal waits for the wiped node to catch up (2 minutes)."
  120000)

(defn now-ms [] (System/currentTimeMillis))

(defn sample-of
  "What a node's /metrics text says of how far it is: the last entry of the cell's log it
  applied, whether it votes, the nodes it waits for, and how many of its peers it holds a link
  to. nil for no text."
  [text]
  (when-not (str/blank? text)
    (let [vals (for [l (str/split-lines text)
                     :let [[_ k v] (re-matches #"(leader0_[a-z_]+(?:\{[^}]*\})?) (\S+)" l)]
                     :when k]
                 [k (parse-double v)])
          of   (fn [pfx] (for [[k v] vals :when (str/starts-with? k pfx)] v))
          one  (fn [k] (some (fn [[n v]] (when (= n k) (long v))) vals))]
      {:applied  (or (one "leader0_applied_entry") 0)
       :voter    (= 0 (one "leader0_control_rejoining"))
       :waits    (or (one "leader0_waits_for_peers") 0)
       :peers    (count (of "leader0_peer_up"))
       :peers-up (long (reduce + 0 (of "leader0_peer_up")))})))

(defn caught-up?
  "Whether a node has caught up from its peers, by two of its samples, `prev` then `now`: it
  holds a link to every one of its peers in both, it votes, waits for no peer's word, and has
  applied what any node of the cell had applied at `prev` (`:head`). A limit: a link that reads
  as up is local state, which is why `wipe` is never composed with the faults that cut or freeze
  a peer (`wipe-conflicts`)."
  [prev now]
  (boolean
    (and prev now
         (pos? (:peers now))
         (= (:peers now) (:peers-up prev) (:peers-up now))
         (:voter now)
         (zero? (:waits now))
         (pos? (:head prev))
         (>= (:applied now) (:head prev)))))

(defn sample!
  "The node's sample (`sample-of` its /metrics), with the most that any node of the cell has
  applied (`:head`)."
  [test node]
  (let [all (c/on-nodes test (:nodes test) (fn [t n] (sample-of (ddb/metrics! t n))))]
    (when-let [own (get all node)]
      (assoc own :head (reduce max 0 (keep :applied (vals all)))))))

(defn await-caught-up!
  "Samples `node` until it has caught up (`caught-up?`): true, or false once
  `catch-up-deadline-ms` has passed."
  [test node]
  (let [end (+ (now-ms) catch-up-deadline-ms)]
    (loop [prev (sample! test node)]
      (Thread/sleep (long catch-up-interval-ms))
      (let [now (sample! test node)]
        (cond (caught-up? prev now) true
              (< (now-ms) end)      (recur now)
              :else                 false)))))

(defn wipe-package
  "One node at a time loses its disk for good and starts again empty, to catch up from its
  peers (the cell's log, or a copy of a peer's files). A node is wiped only once the one before has caught up, which
  each wipe asks by a sample against the last (`caught-up?`): a wipe that finds it has not is
  skipped, and so is every one after it until it has. The nemesis never waits (it would hold up
  the partitions and pauses that run beside it): the final heal does, until the node caught up,
  before the final reads."
  [opts]
  (let [wiped (atom nil)] ; {:node n :prev sample}: the wiped node not yet known caught up
    {:generator       (->> (gen/repeat {:type :info :f :wipe})
                           (gen/stagger (* 3 (:interval opts))))
     :final-generator {:type :info :f :start-wiped}
     :nemesis         (reify n/Reflection
                        (fs [_] #{:wipe :start-wiped})
                        n/Nemesis
                        (setup! [this test] this)
                        (invoke! [_ test op]
                          (case (:f op)
                            :wipe
                            (let [{:keys [node prev]} @wiped
                                  now (when node (sample! test node))]
                              (if (and node (not (caught-up? prev now)))
                                (do (reset! wiped {:node node :prev now})
                                    (assoc op :value {:wipe :skipped :waiting-for node}))
                                (let [node (rand-nth (vec (:nodes test)))
                                      r    (c/on-nodes test [node]
                                                       (fn [t n] [(ddb/wipe! t n) (ddb/start! t n)]))]
                                  (reset! wiped {:node node :prev nil})
                                  (assoc op :value r))))
                            :start-wiped
                            (let [started (c/on-nodes test (fn [t n] (ddb/start! t n)))
                                  node    (:node @wiped)
                                  ok      (or (nil? node) (await-caught-up! test node))]
                              (when-not ok
                                (throw (ex-info (str "wiped node " node " never caught up from its peers: the final reads would come from an empty node")
                                                {:node node})))
                              (reset! wiped nil)
                              (assoc op :value {:started started :caught-up true}))))
                        (teardown! [_ test]))
     :perf            #{{:name "wipe" :fs #{:wipe} :color "#A0C0E9"}}}))

(defn pause-package
  "SIGSTOP and SIGCONT (a nemesis of its own: jepsen.nemesis.combined's db nemesis takes :kill
  and :start too, which compose refuses beside the kill package)."
  [opts]
  (let [db      (:db opts)
        targets [:one :minority :majority :all]
        pause   (fn [_ _] {:type :info :f :pause :value (rand-nth targets)})]
    {:generator       (->> (gen/flip-flop pause (gen/repeat {:type :info :f :resume :value :all}))
                           (gen/stagger (:interval opts)))
     :final-generator {:type :info :f :resume :value :all}
     :nemesis         (reify n/Reflection
                        (fs [_] #{:pause :resume})
                        n/Nemesis
                        (setup! [this test] this)
                        (invoke! [_ test op]
                          (let [f     (if (= :pause (:f op)) jepsen.db/pause! jepsen.db/resume!)
                                nodes (nc/db-nodes test db (:value op))]
                            (assoc op :value (c/on-nodes test nodes (partial f db)))))
                        (teardown! [_ test]))
     :perf            #{{:name "pause" :start #{:pause} :stop #{:resume} :color "#A0B1E9"}}}))

;; ------------------------------------------------------------------------------- clocks

(defn clock-nemesis []
  (reify n/Reflection
    (fs [_] #{:clock-skew :clock-reset})
    n/Nemesis
    (setup! [this test] this)
    (invoke! [_ test op]
      (case (:f op)
        :clock-skew  (do (c/on-nodes test (keys (:value op))
                                     (fn [_ node] (ddb/set-clock! (get (:value op) node))))
                         op)
        :clock-reset (assoc op :value (c/on-nodes test (fn [_ _] (ddb/set-clock! 0))))))
    (teardown! [_ test] (meh (c/on-nodes test (fn [_ _] (ddb/set-clock! 0)))))))

(defn clock-package [opts]
  (let [s    (:clock-skew-s opts)
        skew (fn [test _]
               ;; (some nodes ahead, some behind, some untouched: a jump where it changes)
               {:type :info :f :clock-skew
                :value (into {} (for [n (util/random-nonempty-subset (:nodes test))]
                                  [n (- (rand-int (inc (* 2 s))) s)]))})]
    {:generator       (->> (gen/mix [skew skew (gen/repeat {:type :info :f :clock-reset})])
                           (gen/stagger (:interval opts)))
     :final-generator {:type :info :f :clock-reset}
     :nemesis         (clock-nemesis)
     :perf            #{{:name "clock" :fs #{:clock-skew :clock-reset} :color "#A0E9DB"}}}))

;; --------------------------------------------------------------------------------- disks

(defn disk-nemesis [db]
  (reify n/Reflection
    (fs [_] #{:fill-disk :drain-disk})
    n/Nemesis
    (setup! [this test] this)
    (invoke! [_ test op]
      (case (:f op)
        :fill-disk  (let [[spec free] (:value op)
                          nodes (nc/db-nodes test db spec)]
                      (assoc op :value [nodes (c/on-nodes test nodes (fn [_ _] (ddb/fill-disk! free)))]))
        :drain-disk (let [r (c/on-nodes test (fn [_ _] (ddb/drain-disk!)))]
                      ;; (the final heal: a node whose write met a full disk refuses writes
                      ;; until it restarts, Error::Fatal, as AGENTS.md has it: restarted, nothing lost)
                      (when (= :restart (:value op))
                        (c/on-nodes test (fn [t node] (ddb/kill! t node false) (ddb/start! t node))))
                      (assoc op :result r))))
    (teardown! [_ test] (meh (c/on-nodes test (fn [_ _] (ddb/drain-disk!)))))))

(defn disk-package [opts]
  ;; (free space under the gate's reserve of two 16 MiB segments, and none at all)
  (let [fill (fn [_ _] {:type :info :f :fill-disk
                        :value [(rand-nth [:one :minority :all])
                                (rand-nth [0 (* 1 1024 1024) (* 8 1024 1024) (* 24 1024 1024)])]})]
    {:generator       (->> (gen/flip-flop fill (gen/repeat {:type :info :f :drain-disk}))
                           (gen/stagger (:interval opts)))
     :final-generator {:type :info :f :drain-disk :value :restart}
     :nemesis         (disk-nemesis (:db opts))
     :perf            #{{:name "disk" :start #{:fill-disk} :stop #{:drain-disk} :color "#B0B0B0"}}}))

;; ---------------------------------------------------------------------------- membership

(defn place-on!
  [test via members]
  (c/on via
    (c/su
      (let [nodes (set members)
            file  (json/generate-string
                    (for [n (:nodes test) :when (nodes n)]
                      {:id (ddb/node-id test n) :domain (str "d" (ddb/node-id test n))
                       :addr (dc/node-addr n)}))]
        (c/exec :bash :-c (str "cat > /tmp/place.json <<'EOF'\n" file "\nEOF"))
        (try (c/exec (str "/usr/local/bin/" (:binary test)) :place
                     :--cluster "/etc/leader0/cluster.json" :--nodes "/tmp/place.json")
             (catch Exception e [:failed (.getMessage e)]))))))

(defn place!
  "Gives every node the list `members` (leader0-node place), run on each member in turn until
  one succeeds (a node killed or cut off cannot): the results of every try. A list refused
  because nodes have not settled under the last one is an expected outcome, never
  forced: it ends the tries as `[:refused ...]`, and the next shrink or grow tries again."
  [test members]
  (loop [vias (shuffle members), tries []]
    (if-let [via (first vias)]
      (let [r (place-on! test via members)]
        (if (and (vector? r) (= :failed (first r))
                 (not (re-find #"have not settled" (str (second r)))))
          (recur (rest vias) (conj tries [via r]))
          (conj tries [via (if (vector? r) [:refused (second r)] r)])))
      (conj tries :every-node-failed))))

(def settle-interval-ms
  "How long the final heal waits before it gives its list again."
  2000)

(def settle-tries
  "How often the final heal gives its list (3 minutes)."
  90)

(defn settle!
  "`place!` until a list is taken: the final heal, after which the final reads come, gives its
  list again while the nodes have not settled under the last one, never forcing it. The
  results of every try. A cluster that never settles fails the test, loudly, after `settle-tries`."
  [test members]
  (loop [tries [], n 1]
    (let [r     (place! test members)
          tries (into tries r)]
      (cond
        (not-any? #(and (vector? %) (vector? (second %)) (= :refused (first (second %)))) r) tries
        (< n settle-tries) (do (Thread/sleep (long settle-interval-ms)) (recur tries (inc n)))
        :else (throw (ex-info "the cluster never settled under a list: the final reads would come during a move"
                              {:tries tries}))))))

(defn membership-nemesis []
  (reify n/Reflection
    (fs [_] #{:shrink :grow})
    n/Nemesis
    (setup! [this test] this)
    (invoke! [_ test op]
      (let [nodes   (vec (:nodes test))
            members (case (:f op)
                      :grow   nodes
                      :shrink (remove (set (:value op)) nodes))]
        (assoc op :result (if (= :settle (:value op))
                            (settle! test members)
                            (place! test members)))))
    (teardown! [_ test])))

(defn membership-package [opts]
  (let [shrink (fn [test _]
                 ;; (never below target_copies: a list of fewer nodes holds no stream whole)
                 (let [nodes (vec (:nodes test))
                       spare (- (count nodes) (:target-copies test))]
                   (when (pos? spare)
                     {:type :info :f :shrink :value (vec (take (inc (rand-int spare)) (shuffle nodes)))})))]
    {:generator       (->> (gen/flip-flop shrink (gen/repeat {:type :info :f :grow}))
                           (gen/stagger (* 2 (:interval opts))))
     :final-generator {:type :info :f :grow :value :settle}
     :nemesis         (membership-nemesis)
     :perf            #{{:name "membership" :start #{:shrink} :stop #{:grow} :color "#E0C080"}}}))

;; --------------------------------------------------------------------------------- compose

(defn package
  "The composed package of the test's faults. :schedule :shifting runs a changing subset of
  them at a time (jepsen.nemesis.combined/package-gen), :all every one at once."
  [opts]
  (let [faults (:faults opts)
        pkgs   (cond-> []
                 (faults :partition)  (conj (partition-package opts))
                 (faults :kill)       (conj (kill-package opts))
                 (faults :restart)    (conj (restart-package opts))
                 (faults :pause)      (conj (pause-package opts))
                 (faults :clock)      (conj (clock-package opts))
                 (faults :disk)       (conj (disk-package opts))
                 (faults :membership) (conj (membership-package opts))
                 ;; (last: the final heals run in this order, and the wiped node's catch-up
                 ;; waits for the partitions and the pauses to be healed first)
                 (faults :wipe)       (conj (wipe-package opts)))
        pkg    (nc/compose-packages pkgs)]
    (if (and (= :shifting (:schedule opts)) (< 1 (count pkgs)))
      (assoc pkg :generator (nc/package-gen (* 6 (:interval opts)) pkgs))
      pkg)))
