;; The Jepsen suite (jepsen/README.md): Leader0's nodes under faults, its histories checked by
;; Elle and the suite's own checkers. Outside the Cargo workspace.
(defproject jepsen.leader0 "0.1.0-SNAPSHOT"
  :description "Jepsen tests for Leader0"
  :license {:name "Apache-2.0"}
  :main jepsen.leader0
  :dependencies [[org.clojure/clojure "1.12.0"]
                 [jepsen "0.3.16"]
                 [cheshire "5.13.0"]]
  :jvm-opts [~(str "-Xmx" (or (System/getenv "JEPSEN_HEAP") "6g")) "-Djava.awt.headless=true" "-server"]
  :repl-options {:init-ns jepsen.leader0})
