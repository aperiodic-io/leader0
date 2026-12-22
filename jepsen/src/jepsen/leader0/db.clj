(ns jepsen.leader0.db
  "A Leader0 node on a Jepsen node: its config, its process (killed, paused, restarted), its
  data directory on LazyFS (un-fsynced writes lost on a kill), its clock under libfaketime, and
  the disk it fills. The images carry everything (jepsen/docker/node.Dockerfile): nothing is
  installed at setup."
  (:require [cheshire.core :as json]
            [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen [control :as c]
                    [db :as db]
                    [lazyfs :as lazyfs]
                    [util :as util :refer [meh]]]
            [jepsen.control.util :as cu]
            [jepsen.leader0.client :as dc]
            [clj-commons.slingshot :refer [try+]]))

(def root "/var/lib/leader0") ; a tmpfs of its own (run.sh): what the disk-full fault fills
(def data-dir (str root "/data"))
(def balloon (str root "/balloon"))
(def config-file "/etc/leader0/node.json")
(def log-file "/var/log/leader0-node.log")
(def pid-file "/var/run/leader0-node.pid")
(def faketime-file "/etc/leader0/faketime")

(def proc
  "The node's process, as pgrep -f matches it: a pattern that does not match itself, so neither
  the shell that runs pgrep nor a pipeline's fork that has not exec'd yet is taken for it."
  "[p]recog-node-.* serve")

(defn node-id [test node] (.indexOf ^java.util.List (vec (:nodes test)) node))

(defn config
  "The node's config: every other node of the test is a peer, each in its own failure domain."
  [test node]
  (cond-> {:id                 (node-id test node)
           :domain             (str "d" (node-id test node))
           :data_dir           data-dir
           :token              (:token test)
           :listen_tcp         (str "0.0.0.0:" dc/port)
           :listen_metrics     "0.0.0.0:9100"
           :peers              (for [n (:nodes test) :when (not= n node)]
                                 {:id (node-id test n) :domain (str "d" (node-id test n))
                                  :addr (dc/node-addr n)})
           :target_copies      (:target-copies test)
           :rpc_timeout_ms     (:rpc-timeout-ms test)
           :repair_interval_ms 1000
           :segment_size       (* 16 1024 1024)
           ;; (longer than any run: a resend's dedup is tested against the window, never past it)
           :dedup_window_ms    (* 6 3600 1000)
           :flush_delay_ms     (:flush-delay-ms test)}
    (:control-plane test) (assoc :control true)
    (:replace-after-ms test) (assoc :replace_after_ms (:replace-after-ms test))))

(defn lazyfs-map [] (lazyfs/lazyfs {:dir data-dir :lazyfs-dir (str root "/lazyfs")}))

(defn running? []
  (try+ (c/exec :pgrep :-f proc) true
        (catch [:exit 1] _ false)))

(defn start! [test node]
  (c/su
    (if (running?)
      :already-running
      (do (cu/start-daemon!
            {:logfile log-file :pidfile pid-file :chdir root
             :env     (merge {:RUST_LOG "info"}
                             (when (:faketime? test)
                               {:LD_PRELOAD                   "/usr/local/lib/libfaketime.so.1"
                                :FAKETIME_TIMESTAMP_FILE      faketime-file
                                :FAKETIME_CACHE_DURATION      "1"
                                :FAKETIME_DONT_FAKE_MONOTONIC "1"}))}
            (str "/usr/local/bin/" (:binary test))
            :serve :--config config-file :--threads 2)
          :started))))

(defn kill!
  "SIGKILL, then (with LazyFS, where the test's policy picks this node) forget what was not
  fsynced: a power cut, not a process crash."
  [test node lose?]
  (c/su
    (cu/grepkill! :kill proc)
    (meh (c/exec :rm :-f pid-file))
    (when (and (:lazyfs test) lose?)
      (lazyfs/lose-unfsynced-writes! (lazyfs-map)))
    (if lose? :killed-lost-unfsynced :killed)))

(defn wipe!
  "SIGKILL, then the node's data directory emptied: its disk lost for good. It is not started
  here: the nemesis starts it, and waits for it to catch up from its peers."
  [test node]
  (c/su
    (cu/grepkill! :kill proc)
    (meh (c/exec :rm :-f pid-file))
    (c/exec :find data-dir :-mindepth 1 :-delete)
    :wiped))

(defn metrics!
  "The node's /metrics, as text; nil when it does not answer."
  [test node]
  (try+ (c/exec :curl :-sf :--max-time 5 "http://127.0.0.1:9100/metrics")
        (catch Object _ nil)))

(defn set-clock!
  "The node's wall clock, as an offset from the host's (libfaketime re-reads the file within a
  second): a skew, or a jump when it changes."
  [offset-s]
  (c/su (cu/write-file! (format "%+ds" (long offset-s)) faketime-file)))

(defn fill-disk!
  "Leaves `free-bytes` free on the node's data volume (a balloon file)."
  [free-bytes]
  (c/su
    (meh (c/exec :rm :-f balloon))
    (let [avail (-> (c/exec :df :--output=avail :-B1 root) str/split-lines last str/trim parse-long)
          size  (max 0 (- avail free-bytes))]
      (c/exec :fallocate :-l size balloon)
      {:balloon size :free free-bytes})))

(defn drain-disk! [] (c/su (meh (c/exec :rm :-f balloon)) :drained))

(defrecord DB [stream-nodes]
  db/DB
  (setup! [this test node]
    (c/su
      (c/exec :mkdir :-p "/etc/leader0" root)
      (cu/write-file! (json/generate-string (config test node) {:pretty true}) config-file)
      (cu/write-file! (json/generate-string {:token (:token test)
                                             :nodes (map dc/node-addr (:nodes test))})
                      "/etc/leader0/cluster.json")
      (cu/write-file! "+0s" faketime-file)
      (if (:lazyfs test)
        (lazyfs/mount! (lazyfs-map))
        (c/exec :mkdir :-p data-dir)))
    (start! test node)
    ;; (each node answers on its port before the test starts)
    (util/await-fn (fn [] (c/exec :bash :-c (str "exec 3<>/dev/tcp/127.0.0.1/" dc/port)))
                   {:log-message "waiting for leader0-node" :timeout 60000}))

  (teardown! [this test node]
    (c/su
      (meh (cu/grepkill! :cont proc))
      (meh (cu/grepkill! :kill proc))
      (drain-disk!)
      (when (lazyfs/mounted? (lazyfs-map))
        (lazyfs/umount! (lazyfs-map)))
      (c/exec :rm :-rf data-dir (str root "/lazyfs") log-file)))

  db/Process
  (start! [this test node] (start! test node))
  (kill! [this test node] (kill! test node true))

  db/Pause
  (pause! [this test node] (c/su (cu/grepkill! :stop proc)) :paused)
  (resume! [this test node] (c/su (cu/grepkill! :cont proc)) :resumed)

  db/Primary
  ;; (the home nodes of the workload's streams: where producers send, what "isolate the home
  ;; node" partitions; the nemesis asks the sidecar once and keeps the answer)
  (primaries [this test] (or (seq @stream-nodes) (:nodes test)))
  (setup-primary! [this test node])

  db/LogFiles
  (log-files [this test node]
    (cond-> {log-file "leader0-node.log"
             config-file "node.json"}
      (:lazyfs test) (assoc (str root "/lazyfs/log") "lazyfs.log"))))

(defn db [] (DB. (atom nil)))
