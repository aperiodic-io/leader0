(ns jepsen.leader0.report-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen.leader0.report :as r]))

(def results
  {:valid? false
   :workload {:valid? false
              :acked-missing [101 102 103]
              :own {:valid? true}
              :anomalies {:G1c [:a :b]}
              :anomaly-types [:G1c]}
   :stats {:valid? true :by-f {:append {:valid? true}}}})

(deftest every-checker-and-its-anomaly-counts
  (is (= [[] [:workload] [:workload :own] [:stats] [:stats :by-f :append]]
         (map first (r/checkers results))))
  (is (= #{[:acked-missing 3] [:G1c 2]} (set (r/anomalies (:workload results)))))
  (is (= "| `workload` | false | acked-missing 3, G1c 2 |"
         (r/row [:workload] (:workload results)))))

(deftest the-history-around-an-anomaly-is-found-by-its-rarest-values
  ;; ("own/1" names every op; 288121 names one)
  (let [history (into (vec (repeat 50 "0 :ok :append {:stream \"own/1\", :v 5}"))
                      ["1 :ok :append {:stream \"own/1\", :v 288121}"
                       "2 :ok :append {:stream \"own/1\", :v 2881210}"])
        out (r/around history [["own/1" {:first-diff [288121]}]])]
    (is (re-find #"288121\}" out))
    (is (not (re-find #":v 5\}" out)))
    (is (not (re-find #"2881210" out)))))

(deftest a-long-line-keeps-the-value-that-named-it
  ;; (a read's events run to thousands of characters: the anomaly's value is past the cap)
  (let [line (str "7 :ok :read {:stream \"dd/0.13\", :events ["
                  (apply str (repeat 200 "[\"a0\" 17 0 1 \"5|x\"] "))
                  "[\"a2\" 17 1 2 \"52772|f1cc|conflict\"]]}")
        out (r/around [line] [["52772" "f1cc" "conflict"]])]
    (is (re-find #"52772\|f1cc\|conflict" out))
    (is (re-find #"^values .*\n7 :ok :read \{:stream \"dd/0.13\"" out))
    (is (< (count out) (+ 100 (* 2 r/line-cap))))))

(deftest the-lines-after-the-last-fault-are-marked-final
  (let [history ["1 :ok :read {:v 101}"
                 ":nemesis :info :stop-partition :network-healed"
                 "2 :ok :read {:v 101}"]
        out (r/around history [101])]
    (is (re-find #"1 :ok :read \{:v 101\}\n-- the last fault's op: what follows completed after the final heal \(the final reads after the quiesce\) --\n2 :ok" out))))
