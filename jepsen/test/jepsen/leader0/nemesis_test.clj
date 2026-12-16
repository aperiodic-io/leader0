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

;; A wipe loses one node's disk and starts it again: the node empties first, then starts, and
;; no other node is touched (the final heal starts every node, any left down)
(deftest a-wipe-empties-one-node-and-starts-it-again
  (let [done  (atom [])
        each  (fn [test nodes f] (into {} (map (fn [node] [node (f test node)]) nodes)))
        nodes ["n1" "n2" "n3"]]
    (with-redefs [c/on-nodes (fn ([test f] (each test (:nodes test) f))
                               ([test ns f] (each test ns f)))
                  ddb/wipe!  (fn [_ node] (swap! done conj [:wipe node]) :wiped)
                  ddb/start! (fn [_ node] (swap! done conj [:start node]) :started)]
      (let [nem (:nemesis (dn/wipe-package {:interval 1}))
            op  (n/invoke! nem {:nodes nodes} {:type :info :f :wipe})]
        (is (= [:wipe :start] (map first @done)))
        (is (apply = (map second @done)))
        (is (= 1 (count (:value op))))
        (reset! done [])
        (n/invoke! nem {:nodes nodes} {:type :info :f :start-wiped})
        (is (= (map (fn [node] [:start node]) nodes) @done))))))
