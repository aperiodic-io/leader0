(ns jepsen.leader0.nemesis-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen.control :as c]
            [jepsen.leader0.db :as ddb]
            [jepsen.leader0.nemesis :as dn]
            [jepsen.nemesis :as n]))

;; The final heal's list can be refused while the nodes have not settled under the last one
;; (an earlier change's gate); the final reads after it must come after the heal, so it tries again until
;; a list is taken (the Jepsen suite's dedup read during a move it took for healed: :lost)
(deftest the-final-grow-tries-until-the-list-is-taken
  (let [calls (atom 0)
        answers [[["n1" [:refused "nodes [2, 4] have not settled"]]]
                 [["n2" [:refused "nodes [4] have not settled"]]]
                 [["n3" ""]]]]
    (with-redefs [dn/place!           (fn [_ _] (nth answers (dec (swap! calls inc))))
                  dn/settle-interval-ms 0]
      (let [op (n/invoke! (dn/membership-nemesis) {:nodes ["n1" "n2" "n3"]}
                          {:type :info :f :grow :value :settle})]
        (is (= 3 @calls))
        (is (= (first (last answers)) (last (:result op))))))))

(deftest a-cluster-that-never-settles-fails-the-final-grow
  (with-redefs [dn/place!             (fn [_ _] [["n1" [:refused "nodes [2] have not settled"]]])
                dn/settle-interval-ms 0
                dn/settle-tries       3]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"never settled"
                          (n/invoke! (dn/membership-nemesis) {:nodes ["n1"]}
                                     {:type :info :f :grow :value :settle})))))

;; ------------------------------------------------------------------------------------ wipe
;; A wipe loses one node's disk for good. It loses data by construction when a second node goes
;; before the first has caught up from its peers, or when kills and lost tails take more copies
;; with it than the cluster tolerates, so: one node at a time, the next only once the wiped
;; node has caught up, never beside the faults that take copies, and the final reads only
;; after the catch-up.

(def caught {:applied 100 :head 100 :voter true :waits 0 :peers 2 :peers-up 2})
(def catching (assoc caught :applied 40))

(deftest a-node-has-caught-up-when-it-votes-and-applied-what-the-cell-had
  (is (dn/caught-up? caught (assoc caught :applied 120 :head 130))
      "what the cell had at the earlier sample: it goes on taking writes")
  (is (not (dn/caught-up? caught catching)) "it is behind")
  (is (not (dn/caught-up? caught (assoc caught :voter false))) "its new disk has no vote yet")
  (is (not (dn/caught-up? caught (assoc caught :waits 1))) "it waits for its peers' word")
  (is (not (dn/caught-up? (assoc caught :peers-up 1) (assoc caught :peers-up 1)))
      "a peer is down: the cell's head may be there")
  (is (not (dn/caught-up? nil caught)) "no earlier sample")
  (is (not (dn/caught-up? caught nil)) "the node does not answer")
  (is (not (dn/caught-up? (assoc caught :head 0) (assoc caught :applied 0)))
      "no node said what the cell has"))

(deftest metrics-are-read-into-a-sample
  (let [text (str "# TYPE leader0_looked gauge\nleader0_looked 1\n"
                  "leader0_applied_entry 7\nleader0_control_rejoining 0\n"
                  "leader0_waits_for_peers 0\n"
                  "leader0_peer_up{peer=\"1\"} 1\nleader0_peer_up{peer=\"2\"} 1\n")]
    (is (= {:applied 7 :voter true :waits 0 :peers 2 :peers-up 2} (dn/sample-of text)))
    (is (= [3 2] ((juxt :peers :peers-up) (dn/sample-of (str text "leader0_peer_up{peer=\"3\"} 0\n")))))
    (is (nil? (dn/sample-of "")) "nothing of a node that said nothing")))

(defn wipe-run
  "Runs `ops` of the wipe nemesis over three nodes whose catch-up `samples` says (a node's
  next sample each call), and what the nodes were told, in order."
  [ops samples]
  (let [done  (atom [])
        each  (fn [test nodes f] (into {} (map (fn [node] [node (f test node)]) nodes)))
        nodes ["n1" "n2" "n3"]
        nem   (:nemesis (dn/wipe-package {:interval 1}))
        samples (atom samples)]
    (with-redefs [c/on-nodes (fn ([test f] (each test (:nodes test) f))
                               ([test ns f] (each test ns f)))
                  ddb/wipe!  (fn [_ node] (swap! done conj [:wipe node]) :wiped)
                  ddb/start! (fn [_ node] (swap! done conj [:start node]) :started)
                  dn/sample! (fn [_ node]
                               (swap! done conj [:sample node])
                               (let [[s & more] @samples] (reset! samples (or more [s])) s))
                  dn/catch-up-interval-ms 0]
      {:ops (mapv #(n/invoke! nem {:nodes nodes} {:type :info :f %}) ops)
       :done @done})))

(deftest a-wipe-empties-one-node-and-starts-it-again
  (let [{[op] :ops done :done} (wipe-run [:wipe] [nil])
        nodes (->> done (filter (comp #{:wipe :start} first)) (map second))]
    (is (= [:wipe :start] (map first (filter (comp #{:wipe :start} first) done))))
    (is (apply = nodes) "the one node, wiped then started")
    (is (= 1 (count (:value op))))))

(deftest no-second-wipe-before-the-first-node-has-caught-up
  (let [{[_ b c d] :ops done :done}
        (wipe-run [:wipe :wipe :wipe :wipe]
                  ;; (still behind; behind; has what the cell had)
                  [catching catching caught])
        wipes (filter (comp #{:wipe} first) done)]
    (is (= :skipped (:wipe (:value b))) "the second asks and the node is still fetching")
    (is (= :skipped (:wipe (:value c))) "the third: still behind")
    (is (not= :skipped (:wipe (:value d))) "the fourth: it has what the cell had")
    (is (= 2 (count wipes)))))

(deftest a-wiped-node-that-never-answers-is-never-wiped-over
  (let [{ops :ops done :done} (wipe-run [:wipe :wipe :wipe :wipe] [nil])]
    (is (= 1 (count (filter (comp #{:wipe} first) done))))
    (is (= [:skipped :skipped :skipped] (map (comp :wipe :value) (rest ops))))))

(deftest the-final-heal-starts-every-node-and-waits-for-the-catch-up-of-the-wiped-one
  (let [done (atom [])
        each (fn [test nodes f] (into {} (map (fn [node] [node (f test node)]) nodes)))
        nem  (:nemesis (dn/wipe-package {:interval 1}))
        s    (atom [nil catching caught])]
    (with-redefs [c/on-nodes (fn ([test f] (each test (:nodes test) f))
                               ([test ns f] (each test ns f)))
                  ddb/wipe!  (fn [_ node] :wiped)
                  ddb/start! (fn [_ node] (swap! done conj [:start node]) :started)
                  dn/sample! (fn [_ node]
                               (swap! done conj [:sample node])
                               (let [[x & more] @s] (reset! s (or more [x])) x))
                  dn/catch-up-interval-ms 0]
      (let [test {:nodes ["n1" "n2" "n3"]}]
        (n/invoke! nem test {:type :info :f :wipe})
        (reset! done [])
        (let [op (n/invoke! nem test {:type :info :f :start-wiped})]
          (is (= (map (fn [x] [:start x]) ["n1" "n2" "n3"]) (filter (comp #{:start} first) @done)))
          (is (< 2 (count (filter (comp #{:sample} first) @done))) "it sampled until it caught up")
          (is (true? (:caught-up (:value op)))))))))

(deftest a-final-heal-that-never-catches-up-fails-the-test
  (with-redefs [c/on-nodes (fn ([test f] (into {} (map (fn [n] [n (f test n)]) (:nodes test))))
                             ([test ns f] (into {} (map (fn [n] [n (f test n)]) ns))))
                ddb/wipe!  (fn [_ _] :wiped)
                ddb/start! (fn [_ _] :started)
                dn/sample! (fn [_ _] catching)
                dn/catch-up-interval-ms 0
                dn/catch-up-deadline-ms 0]
    (let [nem  (:nemesis (dn/wipe-package {:interval 1}))
          test {:nodes ["n1" "n2"]}]
      (n/invoke! nem test {:type :info :f :wipe})
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"never caught up"
                            (n/invoke! nem test {:type :info :f :start-wiped}))))))

(deftest wipe-is-in-no-composition-that-can-take-a-majority-of-copies
  (is (not (contains? dn/all-faults :wipe)) "`all` leaves it out")
  (is (contains? dn/known-faults :wipe))
  (doseq [other [:kill :restart :membership :disk :pause :partition]]
    (is (re-find #"wipe" (str (dn/fault-conflict #{:wipe other}))) (str "wipe with " other)))
  (doseq [fs [#{:wipe} #{:wipe :clock} #{:kill :partition}]]
    (is (nil? (dn/fault-conflict fs)) (str fs))))

;; The wait is bounded in time, not in samples: a node that answers slowly or not at all took
;; seven minutes of a two-minute wait.
(deftest the-wait-for-a-catch-up-ends-at-its-deadline
  (let [t (atom 0)]
    (with-redefs [dn/sample!               (fn [_ _] (swap! t + 50000) catching)
                  dn/now-ms                (fn [] @t)
                  dn/catch-up-interval-ms  0
                  dn/catch-up-deadline-ms  120000]
      (is (false? (dn/await-caught-up! {} "n1")))
      (is (<= @t 200000) "a few samples, not sixty"))))

;; A cell's members do not change yet: its list cannot be shrunk or grown.
(deftest no-run-asks-a-cell-to-change-its-members
  (is (not (contains? dn/all-faults :membership)) "`all` leaves it out")
  (is (re-find #"members" (str (dn/fault-conflict #{:membership})))))
