(ns jepsen.leader0.client
  "The suite's one Jepsen client: a sidecar process per worker (jepsen/sidecar, the Rust SDK
  behind a JSON-lines pipe), and each workload's mapping of an operation to a request and of the
  answer to a completion. The answer's :type is the SDK's classification (sidecar/src/main.rs):
  it goes into the history as is. A sidecar that does not answer within the operation's deadline
  is killed: the operation is :info if it may have written, :fail if it only read."
  (:require [cheshire.core :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen [client :as client]
                    [util :as util]])
  (:import (java.io BufferedReader BufferedWriter)
           (java.util.concurrent TimeUnit)))

(def port 7000)

(defn node-addr [node] (str "tcp://" node ":" port))

(defn spawn
  "Starts a sidecar and connects it to every node. With :client-skew-s, the process runs under
  libfaketime with a random offset of up to that many seconds either way: its producers' and
  owners' epochs come from that clock."
  [test]
  (let [skew (:client-skew-s test 0)
        pb   (ProcessBuilder. ^java.util.List [(:sidecar test)])
        env  (.environment pb)]
    (when (pos? skew)
      (let [s (- (rand-int (inc (* 2 skew))) skew)]
        (.put env "LD_PRELOAD" "/usr/local/lib/libfaketime.so.1")
        (.put env "FAKETIME" (format "%+ds" s))
        (.put env "FAKETIME_DONT_FAKE_MONOTONIC" "1")))
    (.redirectError pb (io/file (str (:sidecar-log-dir test "/tmp") "/sidecar.log")))
    (let [p  (.start pb)
          sc {:process p
              :in  (BufferedWriter. (io/writer (.getOutputStream p)))
              :out (BufferedReader. (io/reader (.getInputStream p)))}]
      sc)))

(defn close! [{:keys [^Process process]}]
  (when process
    (.destroyForcibly process)
    (.waitFor process 5 TimeUnit/SECONDS)))

(defn call!
  "Sends one request, returns the answer (keywordized), or throws {:type ::timeout} after
  timeout-ms (the caller kills the sidecar: its state is unknown)."
  [{:keys [^BufferedWriter in ^BufferedReader out]} req timeout-ms]
  (.write in (json/generate-string req))
  (.newLine in)
  (.flush in)
  (let [line (deref (future (.readLine out)) timeout-ms ::timeout)]
    (cond (= ::timeout line) (throw (ex-info "sidecar timeout" {:type ::timeout}))
          (nil? line)        (throw (ex-info "sidecar exited" {:type ::exited}))
          true               (json/parse-string line true))))

(defn connect!
  [test sc]
  (let [a (call! sc {:op "connect"
                     :nodes (map node-addr (:nodes test))
                     :token (:token test)
                     :rpc_timeout_ms (:rpc-timeout-ms test)
                     :deadline_ms (:op-timeout-ms test)}
                 10000)]
    (when-not (= "ok" (:type a))
      (throw (ex-info "connect failed" a)))
    sc))

(defn complete
  "An operation completed with the sidecar's answer: its :type, and the answer's error kept as
  :error (the SDK's own name for it: refused, outcome-unknown, still-in-flight, ...)."
  [op answer]
  (cond-> (assoc op :type (keyword (:type answer)))
    (:error answer) (assoc :error [(keyword (:error answer)) (:msg answer (:refused answer))])))

(defrecord Client [workload sc]
  client/Client
  (open! [this test node]
    ;; (one sidecar per worker, connected to every node: the SDK chooses where to send)
    (assoc this :sc (atom nil)))

  (setup! [this test])

  (invoke! [this test op]
    (let [s (or @sc (reset! sc (connect! test (spawn test))))]
      (try
        ((:invoke workload) test (fn call [req]
                                   (call! s req (+ 5000 (:op-timeout-ms test))))
         op)
        (catch clojure.lang.ExceptionInfo e
          (if (#{::timeout ::exited} (:type (ex-data e)))
            (do (close! s)
                (reset! sc nil)
                (assoc op
                       :type  (if ((:reads workload #{}) (:f op)) :fail :info)
                       :error [(:type (ex-data e))]))
            (throw e))))))

  (teardown! [this test])

  (close! [this test]
    (when-let [s @sc] (close! s))))

(defn client [workload] (Client. workload nil))
