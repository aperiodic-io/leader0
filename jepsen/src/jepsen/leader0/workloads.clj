(ns jepsen.leader0.workloads
  "The workloads (jepsen/README.md, \"Workloads\"): each a generator, a final generator (reads
  after the faults are healed and repair has run), the client's mapping of its operations to the
  sidecar's requests, and its checker. What each checks is what Leader0 claims
  (docs/ARCHITECTURE.md \"Guarantees\", the SDK READMEs, AGENTS.md's invariants), no more:
  order is per writer log, a read on one node covers what that node holds."
  (:require [clojure.set :as set]
            [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [elle.list-append :as la]
            [jepsen [checker :as checker]
                    [generator :as gen]
                    [history :as h]
                    [store :as store]]
            [jepsen.leader0.client :refer [complete]]))

(defn base-us
  "Event times: a run's start in µs, plus a value that grows per writer, so a writer's events
  are in event-time order whatever epoch they went in (reads merge logs by event time)."
  [test]
  (* 1000 (:start-ms test)))

(defn thread-of
  "The worker thread an op goes to: only under gen/each-thread, whose context holds that
  thread's process alone."
  [ctx]
  (gen/process->thread ctx (gen/some-free-process ctx)))

(defn parse-events
  "A read's events: [writer epoch seq time payload] each."
  [answer]
  (:events answer))

(defn final-reads
  "Each request in `reqs` (a delay: known once the main phase is over) `times` times, marked
  final: a delay of the ops (jepsen.leader0/final-gen runs it)."
  [reqs times]
  (delay (for [r @reqs, _ (range times)] (assoc r :final? true))))

(defn result
  "A checker's result: invalid with any error; unknown when `unchecked` (written keys or streams
  no final read covered: a cluster that never answered after healing proves nothing)."
  ([errors info] (result errors info 0))
  ([errors info unchecked]
   (merge {:valid? (cond (not-every? empty? (vals errors)) false
                         (pos? unchecked)                  :unknown
                         :else                             true)}
          (into {} (remove (comp empty? val) errors))
          (cond-> info (pos? unchecked) (assoc :unchecked unchecked)))))

;; =========================================================================== list-append
;; Elle's list-append, one key a writer log: key k is writer "k<k>" of stream
;; "la/<k div writers-per-stream>", appended by one worker thread at a time, which takes a new
;; key after any append not acknowledged (its writer may go on in a new epoch) (Leader0 orders a
;; writer's events; a stream's writers it merges by event time, no order between them). A read
;; is the stream from its start, filtered to the key's writer.

(def writers-per-stream 4)
(defn la-stream [k] (str "la/" (quot k writers-per-stream)))
(defn la-writer [k] (str "k" k))

(defrecord LaGen [opts written st]
  ;; One thread's appends and reads, its state in the generator's value (st: the thread's j-th
  ;; key and its last value), so an op Jepsen asks for and does not use changes nothing. Thread
  ;; t's keys are t + concurrency * j: no two threads share one. Reads pick among the keys
  ;; recently written (by any thread: `written`, which the client keeps).
  gen/Generator
  (op [this test ctx]
    (if-let [p (gen/some-free-process ctx)]
      (let [t           (gen/process->thread ctx p)
            {:keys [j v]} (or st {:j 0 :v 0})
            [j v]       (if (<= (:max-writes-per-key opts 64) v) [(inc j) 0] [j v])
            k           (+ t (* (:concurrency test) j))
            recent      @written]
        (if (and (seq recent) (< (rand) 0.5))
          [(gen/fill-in-op {:f :txn :value [[:r (rand-nth recent) nil]]} ctx) this]
          [(gen/fill-in-op {:f :txn :value [[:append k (inc v)]]} ctx)
           (LaGen. opts written {:j j :v (inc v)})]))
      [:pending this]))
  (update [this test ctx event]
    ;; (an append not acknowledged may leave the writer's epoch for a new one: the next key is
    ;; a writer log of its own, as Leader0 orders each writer log, not a writer's epochs)
    (let [[[f]] (:value event)]
      ;; (gen/each-thread hands each thread's generator its own thread's events alone)
      (if (and st (= :append f) (#{:fail :info} (:type event)))
        (LaGen. opts written {:j (inc (:j st)) :v (:max-writes-per-key opts 64)})
        this))))

(defn la-invoke [written keys-written]
  (fn [test call op]
  (let [[[f k v]] (:value op)]
    (case f
      :append (let [_ (swap! keys-written conj k)
                    _ (swap! written #(if (some #{k} %) % (vec (take-last 32 (conj % k)))))
                    a (call {:op "append" :stream (la-stream k) :writer (la-writer k)
                             :events [{:t (+ (base-us test) v) :id (str "a" k "-" v) :v (str v)}]})]
                (assoc (complete op a) :log [(:epoch a) (:seq a)]))
      :r      (let [a (call {:op "read" :stream (la-stream k)})]
                (if (= "ok" (:type a))
                  (let [evs (filter #(= (la-writer k) (first %)) (parse-events a))]
                    (assoc op :type :ok
                           :value [[:r k (mapv #(parse-long (nth % 4)) evs)]]
                           :log (mapv (fn [[_ e s _ _]] [e s]) evs)))
                  (complete op a)))))))

(defn read-order-errors
  "Per read of a whole stream: pairs of events out of (event time, writer, epoch, seq) order.
  Reported, not checked: a consumer's read is a cursor read, which returns a node's batches in
  that node's order (`Store::read_cursor`: arrival order, each writer log in sequence), and the
  event-time order docs/ARCHITECTURE.md's \"Data model\" names is the event-time snapshot read's."
  [reads]
  (for [r reads
        :let [evs (:events (:value r))
              k   (fn [[w e sq t _]] [t w e sq])
              bad (first (filter (fn [[a b]] (pos? (compare (k a) (k b)))) (partition 2 1 evs)))]
        :when bad]
    {:index (:index r) :stream (:stream (:value r)) :pair bad}))

(defn writer-log-errors
  "Per read: a writer log is dense from 0 within an epoch (a cursor stops at a gap), and a
  writer's values grow in read order (its events' times do)."
  [reads]
  (for [{:keys [k vals log index]} reads
        :let [by-epoch (group-by first log)
              gaps (for [[e ls] by-epoch :let [seqs (map second ls)]
                         :when (not= seqs (range (count seqs)))]
                     {:epoch e :seqs seqs})
              order (when (not= vals (sort vals)) vals)]
        :when (or (seq gaps) order)]
    {:index index :key k :gaps gaps :out-of-order order}))

(defn la-final-checker
  "Every acknowledged append is in its key's last final read (Elle's serializable check does
  not see an acknowledged append no read ever saw); and per read, writer-log-errors."
  []
  (reify checker/Checker
    (check [_ test history opts]
      (let [oks    (h/oks history)
            acked  (->> oks (filter #(= :append (ffirst (:value %))))
                        (map #(let [[[_ k v]] (:value %)] [k v])))
            reads  (->> oks (filter #(= :r (ffirst (:value %))))
                        (map #(let [[[_ k vs]] (:value %)]
                                {:k k :vals vs :log (:log %) :index (:index %) :final? (:final? %)})))
            final  (reduce (fn [m r] (if (:final? r) (assoc m (:k r) (set (:vals r))) m)) {} reads)
            lost   (for [[k v] acked :when (and (final k) (not ((final k) v)))] [k v])
            unread (count (remove (comp final first) acked))]
        (result {:lost (vec lost) :writer-log (vec (writer-log-errors reads))}
                {:acked (count acked) :keys-final-read (count final)}
                unread)))))

(defn elle-checker
  "Elle's list-append at `models`; `informational?`: its anomalies are reported, never invalid
  (a model Leader0 does not claim, measured)."
  [models subdir informational?]
  (reify checker/Checker
    (check [_ test history opts]
      (let [dir (.getCanonicalPath (store/path! test (:subdirectory opts) subdir))
            r   (la/check {:consistency-models models :directory dir} history)]
        (if informational?
          {:valid? true :informational true :anomaly-types (:anomaly-types r)
           :not (:not r) :anomalies (some-> (:anomalies r) (update-vals #(take 3 %)))}
          r)))))

(defn list-append [opts]
  (let [written      (atom [])
        keys-written (atom (sorted-set))]
    {:generator       (gen/each-thread (LaGen. opts written nil))
     :final-generator (final-reads (delay (for [k @keys-written] {:f :txn :value [[:r k nil]]})) 3)
     :invoke          (la-invoke written keys-written)
     :reads           #{}
     :home-streams    (map la-stream (range 0 32 writers-per-stream))
     :checker         (checker/compose
                        {:elle            (elle-checker [:serializable] "elle" false)
                         :elle-strict     (elle-checker [:strict-serializable] "elle-strict" true)
                         :acked-and-order (la-final-checker)})}))

;; ========================================================================== set and order
;; Many writers per stream: each worker thread is writer "t<thread>" of every stream, its values
;; a run-wide counter. `set` sends one event a batch, `order` up to 8. The streams move on every
;; `rotate` values (a generation each): a read returns its whole stream, and a history of reads
;; of streams that only grow outgrew a CI runner's memory (run 48219560500, OOM-killed).

(def rotate 4000)

(defn set-streams
  "The 4 streams of generation g."
  [prefix g]
  (vec (for [i (range 4)] (str prefix i "." g))))

(defn set-gen [opts prefix n batch]
  (let [streams #(set-streams prefix (quot @n rotate))]
    (gen/each-thread
     (gen/mix
      [(fn [test ctx]
         (let [k  (inc (rand-int batch))
               vs (vec (for [_ (range k)] (swap! n inc)))]
           {:f :add :value {:stream (rand-nth (streams)) :writer (str "t" (thread-of ctx)) :vals vs}}))
       (fn [test ctx] {:f :read :value {:stream (rand-nth (streams))}})]))))

(defn set-finals
  "The final reads of every generation written: each stream read 3 times, then snapshotted on
  each node."
  [prefix n nodes]
  (let [streams (mapcat #(set-streams prefix %) (range (inc (quot n rotate))))]
    (concat @(final-reads (delay (for [s streams] {:f :read :value {:stream s}})) 3)
            (for [s streams, i (range nodes)]
              {:f :snapshot :value {:stream s :node i} :final? true}))))

(defn set-invoke [test call op]
  (case (:f op)
    :add  (let [{:keys [stream writer vals]} (:value op)
                a (call {:op "append" :stream stream :writer writer
                         :events (for [v vals] {:t (+ (base-us test) v) :id (str "s" v) :v (str v)})})]
            (assoc (complete op a) :log [(:epoch a) (:seq a)]))
    :read (let [a (call {:op "read" :stream (:stream (:value op)) :dedup false})]
            (if (= "ok" (:type a))
              (assoc op :type :ok :value (assoc (:value op) :events (parse-events a)))
              (complete op a)))
    :snapshot (let [{:keys [stream node]} (:value op)
                    a (call {:op "snapshot" :stream stream :node node})]
                (if (= "ok" (:type a))
                  (assoc op :type :ok :value (assoc (:value op) :events (parse-events a)))
                  (complete op a)))))

(defn set-checker
  "No acknowledged event lost (each is in its stream's last final read), nothing read that was
  not sent, nothing read whose append was refused (`fail`: nothing stored, or stored past a gap
  no reader passes), no event stored twice (one dedup id each, sent once), and per writer log
  writer-log-errors."
  []
  (reify checker/Checker
    (check [_ test history opts]
      (let [adds    (filter #(= :add (:f %)) history)
            sent    (set (mapcat (comp :vals :value) (filter #(= :invoke (:type %)) adds)))
            acked   (mapcat #(map vector (repeat (:stream (:value %))) (:vals (:value %)))
                            (filter #(= :ok (:type %)) adds))
            failed  (set (mapcat (comp :vals :value) (filter #(= :fail (:type %)) adds)))
            reads   (filter #(and (= :read (:f %)) (= :ok (:type %))) history)
            snapshots (filter #(and (= :snapshot (:f %)) (= :ok (:type %)) (:final? %)) history)
            vals-of (fn [r] (map #(parse-long (nth % 4)) (:events (:value r))))
            final   (reduce (fn [m r] (if (:final? r) (assoc m (:stream (:value r)) (set (vals-of r))) m))
                            {} reads)
            lost    (for [[s v] acked :when (and (final s) (not ((final s) v)))] [s v])
            read-vs (mapcat vals-of reads)
            dups    (for [r reads, [v c] (frequencies (vals-of r)) :when (< 1 c)] [(:index r) v c])
            per-log (for [r reads
                          [w evs] (group-by (juxt first second) (:events (:value r)))]
                      {:k [(:stream (:value r)) w] :index (:index r)
                       :vals (map #(parse-long (nth % 4)) evs)
                       :log (map (fn [[_ e s _ _]] [e s]) evs)})]
        (result {:lost (vec (take 100 lost))
                 ;; the event-time snapshot read (`Control::Read`, `leader0-node read`): each node's
                 ;; in (event time, writer, epoch, seq) order, and after repair every node's the
                 ;; same, as far as both go (a read stops at about READ_BYTES)
                 :snapshot-order (vec (take 20 (read-order-errors snapshots)))
                 :snapshots-disagree
                 (vec (take 20 (for [[stream rs] (group-by (comp :stream :value) snapshots)
                                     :let [ls (map (comp :events :value) rs)
                                           n  (apply min (map count ls))
                                           ps (distinct (map #(take n %) ls))]
                                     :when (< 1 (count ps))]
                                 {:stream stream :nodes (map (comp :node :value) rs) :prefix n
                                  :first-diff (first (remove nil? (apply map (fn [& es] (when (apply not= es) es)) ps)))})))
                 :unexpected (vec (take 100 (remove sent read-vs)))
                 :refused-but-read (vec (take 100 (distinct (filter failed read-vs))))
                 :duplicated (vec (take 100 dups))
                 :writer-log (vec (take 100 (writer-log-errors per-log)))}
                {:not-in-event-time-order (count (read-order-errors reads))
                 :sent (count sent) :acked (count acked) :refused (count failed)
                 :lost-count (count lost) :streams-final-read (count final)}
                (count (remove final (distinct (map first acked)))))))))

(defn set-workload [opts batch]
  (let [prefix (if (= 1 batch) "set/" "order/")
        n      (atom 0)]
    {:generator       (set-gen opts prefix n batch)
     :final-generator (delay (set-finals prefix @n (count (:nodes opts))))
     :invoke          set-invoke
     :reads           #{:read :snapshot}
     :home-streams    (set-streams prefix 0)
     :checker         (set-checker)}))

;; =============================================================================== dedup
;; Idempotence: events with dedup ids, sent again under the same id (by the same feed or a
;; second one: a producer replica), batches re-sent byte for byte at their identity
;; (stream, writer, epoch, first_seq), and other bytes at an identity taken (a conflict).
;; Every attempt's payload names it ("<id>|<attempt>"), so a read says which attempt landed.

;; The streams move on every `rotate` ids, as set's do: a read returns its whole stream, and
;; dedup's reads of 4 streams that only grew took the control JVM out of memory (run
;; 48222364570, a 773 MB history at concurrency 20). An id's resends stay in its stream.

(defn dd-streams
  "The 4 streams of generation g."
  [g]
  (vec (for [i (range 4)] (str "dd/" i "." g))))

(defn dd-stream [id] (nth (dd-streams (quot id rotate)) (mod id 4)))

(defn dd-gen [opts]
  (let [n (atom 0), recent (atom []), done (atom [])
        streams #(dd-streams (quot @n rotate))]
    {:done done
     :n    n
     :gen  (gen/each-thread
            (gen/mix
             [(fn [test ctx]
                (let [new? (or (empty? @recent) (< (rand) 0.5))
                      id   (if new? (swap! n inc) (rand-nth @recent))]
                  (when new? (swap! recent #(vec (take-last 64 (conj % id)))))
                  {:f :send :value {:id id :attempt (str (random-uuid))
                                    :feed (rand-nth ["a" "b"]) :thread (thread-of ctx)}}))
              (fn [test ctx]
                (if-let [d (some-> (seq @done) rand-nth)]
                  {:f (rand-nth [:replay :replay :conflict]) :value d}
                  {:f :read :value {:stream (rand-nth (streams)) :dedup true}}))
              (fn [test ctx] {:f :read :value {:stream (rand-nth (streams)) :dedup (< (rand) 0.5)}})]))}))

(defn dd-invoke [done]
  (fn [test call op]
    (case (:f op)
      :send (let [{:keys [id attempt feed thread]} (:value op)
                  stream (dd-stream id)
                  writer (str feed thread)
                  ev     {:t (+ (base-us test) id) :id (str "d" id) :v (str id "|" attempt)}
                  a      (call {:op "append" :stream stream :writer writer :events [ev]})
                  op'    (complete op a)]
              (when (= :ok (:type op'))
                (swap! done #(vec (take-last 64 (conj % {:stream stream :writer writer :epoch (:epoch a)
                                                         :seq (:seq a) :event ev})))))
              op')
      (:replay :conflict)
      (let [{:keys [stream writer epoch seq event]} (:value op)
            ev (if (= :conflict (:f op)) (assoc event :v (str (:v event) "|conflict")) event)]
        (complete op (call {:op "replay" :stream stream :writer writer :epoch epoch :seq seq
                            :events [ev]})))
      :read (let [{:keys [stream dedup]} (:value op)
                  a (call {:op "read" :stream stream :dedup dedup})]
              (if (= "ok" (:type a))
                (assoc op :type :ok :value (assoc (:value op) :events (parse-events a)))
                (complete op a))))))

(defn dd-checker
  "Through a consumer (its dedup window on): each id read at most once, every id with an
  acknowledged attempt read (lost ids that had a refused attempt too are reported apart, as
  an earlier change's known ceiling), no refused attempt's payload read, no conflict acknowledged (under write
  caching or a membership change it may be: reported) and none in a final read (before healing,
  or under a membership change: reported),
  and an acknowledged replay never a second copy. What the nodes store (dedup off) may hold a
  second feed's copy that a failover let in: counted, not invalid."
  []
  (reify checker/Checker
    (check [_ test history opts]
      (let [sends    (filter #(= :send (:f %)) history)
            by-type  (fn [t] (filter #(= t (:type %)) sends))
            acked    (set (map (comp :id :value) (by-type :ok)))
            refused  (set (map (comp :attempt :value) (by-type :fail)))
            refused-ids (set (map (comp :id :value) (by-type :fail)))
            reads    (filter #(and (= :read (:f %)) (= :ok (:type %))) history)
            parts    (fn [ev] (str/split (nth ev 4) #"\|"))
            final    (reduce (fn [m r] (if (and (:final? r) (:dedup (:value r)))
                                         (assoc m (:stream (:value r)) r) m)) {} reads)
            final-ids (set (for [[_ r] final, ev (:events (:value r))] (parse-long (first (parts ev)))))
            checked  (fn [id] (contains? final (dd-stream id)))
            ;; (a stream's ids are checked once a final read with the consumer's dedup covers it)
            lost     (filter #(and (checked %) (not (final-ids %))) acked)
            dup-in   (fn [r] (for [[id c] (frequencies (map (comp first parts) (:events (:value r))))
                                   :when (< 1 c)] [(:index r) id c]))
            same-attempt (for [r reads :when (not (:dedup (:value r)))
                               [p c] (frequencies (map #(nth % 4) (:events (:value r))))
                               :when (< 1 c)] [(:index r) p c])
            conflicts-ok (filter #(and (= :conflict (:f %)) (= :ok (:type %))) history)
            read-parts (for [r reads, ev (:events (:value r))] (parts ev))
            ;; (a conflict's bytes: a node that lacked the identity when the original was
            ;; acknowledged serves them until it learns of it, strict ReadsAcked not being built;
            ;; after healing none does, ReadsAckedSettled: spec/README "What readers are served")
            conflict-in (fn [rs] (distinct (for [r rs, ev (:events (:value r))
                                                 :let [p (parts ev)] :when (= "conflict" (get p 2))] p)))
            ;; (NoConflictingAcks holds while no node lost a copy: under write caching a kill
            ;; loses copies' unsynced tails, so a second variant may be acknowledged and settle)
            cache?   (= :cache (:durability test))
            ;; (a move to a node that lacks the identity does too: the reused identity's other
            ;; bytes may be acknowledged and settle, MC_move_conflict, spec/README "A stream's nodes")
            moved?   (contains? (set (:faults test)) :membership)
            copy-lost? (or cache? moved?)
            acked-conflict (set (for [c conflicts-ok] (str/split (:v (:event (:value c))) #"\|")))
            final-conflict (remove #(or moved? (and cache? (acked-conflict (subvec % 0 2))))
                                   (conflict-in (filter :final? reads)))]
        (result {:duplicated (vec (take 100 (mapcat dup-in (filter (comp :dedup :value) reads))))
                 :lost (vec (take 100 (remove refused-ids lost)))
                 :refused-attempt-read (vec (take 100 (distinct (filter #(refused (second %)) read-parts))))
                 ;; (one attempt's bytes twice: a replay or the SDK's own resend stored again)
                 :attempt-stored-twice (vec (take 100 same-attempt))
                 :conflict-acked (if copy-lost? [] (vec (take 20 (map :value conflicts-ok))))
                 :conflict-read (vec (take 20 final-conflict))}
                {:acked-ids (count acked)
                 :conflict-read-before-heal (vec (take 20 (remove (set (conflict-in (filter :final? reads)))
                                                                  (conflict-in (remove :final? reads)))))
                 :conflict-acked-copy-lost (if copy-lost? (vec (take 20 (map :value conflicts-ok))) [])
                 :conflict-moved (if moved? (vec (take 20 (conflict-in (filter :final? reads)))) [])
                 :not-in-event-time-order (count (read-order-errors reads))
                 :lost-726-ceiling (vec (take 100 (filter refused-ids lost)))
                 :stored-twice (count (mapcat dup-in (remove (comp :dedup :value) reads)))
                 :replays (frequencies (map :type (filter #(and (= :replay (:f %)) (not= :invoke (:type %))) history)))
                 :conflicts (frequencies (map :type (filter #(and (= :conflict (:f %)) (not= :invoke (:type %))) history)))}
                (count (remove checked acked)))))))

(defn dedup-workload [opts]
  (let [{:keys [done gen n]} (dd-gen opts)
        written #(mapcat dd-streams (range (inc (quot @n rotate))))]
    {:generator       gen
     :final-generator (final-reads (delay (for [s (written)] {:f :read :value {:stream s :dedup true}})) 3)
     :invoke          (dd-invoke done)
     :reads           #{:read}
     :home-streams    (dd-streams 0)
     :checker         (dd-checker)}))

;; ======================================================================= owned streams
;; Workers contend for owned streams (Client::own, a takeover fencing the owner before it) and
;; append through their Owner. The log is dense; an acknowledged append is read at its sequence
;; number; a refused one never; no position is acknowledged twice; a superseded owner's events
;; never follow a newer owner's; every read is a prefix of the last.

(def owned-streams ["own/0" "own/1"])

(defn owned-gen [opts]
  ;; (each worker contends for one of the streams, so its appends go to the stream it took)
  (let [n      (atom 0)
        stream (fn [ctx] (nth owned-streams (mod (thread-of ctx) (count owned-streams))))]
    (gen/each-thread
     (gen/mix
      [(fn [_ ctx] {:f :own :value {:stream (stream ctx)}})
       (fn [_ ctx] {:f :append :value {:stream (stream ctx) :v (swap! n inc)}})
       (fn [_ ctx] {:f :append :value {:stream (stream ctx) :v (swap! n inc)}})
       (fn [_ ctx] {:f :append :value {:stream (stream ctx) :v (swap! n inc)}})
       (fn [_ ctx] {:f :read :value {:stream (stream ctx)}})]))))

;; A read of an owned stream by a reader that is not its owner reads it as any stream: in the
;; node's arrival order, each epoch a writer log of its own (Store::read_cursor), not in the
;; log's sequence order, which only the owner's read keeps (`Owner::read`). Run 48231159124's
;; reads came back so after a membership change; the checks below are of the log, so a read
;; is put in sequence order (then epoch) first: a gap, an epoch going back along the numbers
;; or an entry missing is still one.
(defn owned-log [answer]
  (vec (sort-by (fn [[e s _]] [s e]) (mapv (fn [[_ e s _ p]] [e s (parse-long p)]) (parse-events answer)))))

(defn owned-invoke [test call op]
  (let [{:keys [stream v]} (:value op)]
    (case (:f op)
      :own    (let [a (call {:op "own" :stream stream})]
                (assoc (complete op a) :epoch (:epoch a) :len (:len a)))
      :append (let [a (call {:op "owned-append" :stream stream
                             :events [{:t (+ (base-us test) v) :v (str v)}]})]
                (if (and (= "bad-request" (:error a)) (re-find #"no owner" (str (:msg a))))
                  (assoc op :type :fail :error [:no-owner])
                  (assoc (complete op a) :epoch (:epoch a) :seq (:seq a))))
      :read   (let [a (call {:op "read" :stream stream})]
                (if (= "ok" (:type a))
                  (assoc op :type :ok :value (assoc (:value op) :log (owned-log a)))
                  (complete op a)))
      ;; (a final snapshot of one node: which nodes hold what the stream's reads lack)
      :snapshot (let [a (call {:op "snapshot" :stream stream :node (:node (:value op))})]
                  (if (= "ok" (:type a))
                    (assoc op :type :ok :value (assoc (:value op) :log (owned-log a)))
                    (complete op a))))))

(defn owned-checker []
  (reify checker/Checker
    (check [_ test history opts]
      (let [appends (filter #(= :append (:f %)) history)
            reads   (filter #(and (= :read (:f %)) (= :ok (:type %))) history)
            per-stream
            (for [s owned-streams
                  :let [oks    (filter #(and (= :ok (:type %)) (= s (:stream (:value %)))) appends)
                        failed (set (map (comp :v :value)
                                         (filter #(and (= :fail (:type %)) (= s (:stream (:value %))))
                                                 appends)))
                        rs     (filter #(= s (:stream (:value %))) reads)
                        final  (:log (:value (last (filter :final? rs))))
                        at     (into {} (map (fn [[e sq v]] [sq [e v]]) final))]]
              {:stream s
               :not-dense (when (and final (not= (map second final) (range (count final))))
                            (map second final))
               :acked-missing (when final
                                (for [o oks :let [[_ v] (at (:seq o))]
                                      :when (not= v (:v (:value o)))]
                                  {:seq (:seq o) :epoch (:epoch o) :v (:v (:value o)) :read (at (:seq o))}))
               :double-acked (for [[sq os] (group-by :seq oks) :when (< 1 (count os))]
                               {:seq sq :acks (map #(select-keys % [:epoch :value :index]) os)})
               :refused-read (for [r rs, [_ _ v] (:log (:value r)) :when (failed v)] [(:index r) v])
               :epoch-regress (when final
                                (for [[[e1 s1] [e2 s2]] (partition 2 1 final) :when (< e2 e1)]
                                  {:seq s2 :epoch e2 :after-epoch e1}))
               :not-a-prefix (when final
                               (for [r rs :let [l (:log (:value r))]
                                     :when (not= l (take (count l) final))]
                                 {:index (:index r) :read-len (count l)
                                  :first-diff (first (remove nil? (map #(when (not= %1 %2) [%1 %2]) l final)))}))
               ;; for each acknowledged entry the final read lacks, the nodes whose final
               ;; snapshot holds it: none is a loss, some is a read served by a node that lacks it
               :missing-held-by (when final
                                  (let [snaps (filter #(and (= :snapshot (:f %)) (= :ok (:type %))
                                                            (= s (:stream (:value %))))
                                                      history)
                                        holds (into {} (map (fn [o] [(:node (:value o))
                                                                     (set (map #(nth % 2) (:log (:value o))))])
                                                            snaps))]
                                    (for [o oks :let [v (:v (:value o))]
                                          :when (not= v (second (at (:seq o))))]
                                      {:seq (:seq o) :nodes (vec (sort (keep (fn [[n vs]] (when (vs v) n)) holds)))})))
               :final-len (count final) :acked (count oks) :final? (some? final)})
            errs (fn [k] (vec (take 50 (mapcat #(map (partial vector (:stream %)) (k %)) per-stream))))]
        (result {:not-dense (vec (keep #(when (:not-dense %) [(:stream %) (take 20 (:not-dense %))]) per-stream))
                 :acked-missing (errs :acked-missing)
                 :double-acked (errs :double-acked)
                 :refused-read (errs :refused-read)
                 :epoch-regress (errs :epoch-regress)
                 :not-a-prefix (errs :not-a-prefix)}
                {:streams (map #(select-keys % [:stream :final-len :acked]) per-stream)
                 :missing-held-by (errs :missing-held-by)}
                (count (filter #(and (pos? (:acked %)) (zero? (:final-len %)) (not (:final? %))) per-stream)))))))

(defn owned-workload [opts]
  {:generator       (owned-gen opts)
   :final-generator (delay (concat @(final-reads (delay (for [s owned-streams] {:f :read :value {:stream s}})) 3)
                                   (for [s owned-streams, i (range (count (:nodes opts)))]
                                     {:f :snapshot :value {:stream s :node i} :final? true})))
   :invoke          owned-invoke
   :reads           #{:read :snapshot}
   :home-streams    owned-streams
   :checker         (owned-checker)})

;; ============================================================================== cursors
;; Committed positions: half the workers produce to one stream; each other worker is a
;; consumer group of its own that polls, commits, and reopens from its committed position. A
;; group never resumes past what it was delivered (a skip loses events); a resume behind its
;; last acknowledged commit is counted (a node a moment behind may answer, by design); after
;; the faults heal, every group resumes at or past its last acknowledged commit.

(def cursor-stream "cur/0")
(def folded 18446744073709551615) ; (store::FOLDED: u64::MAX, an older epoch folded)

(defn cursor-gen [opts]
  (let [n (atom 0)]
    (gen/each-thread
     (fn [test ctx]
      (let [t (thread-of ctx)]
        (if (even? t)
          (let [v (swap! n inc)]
            {:f :add :value {:writer (str "p" t) :v v}})
          (let [r (rand)]
            {:f (cond (< r 0.6) :consume (< r 0.9) :commit :else :reopen)
             :value {:group (str "g" t)}})))))))

(defn cursor-of
  "An answer's cursor, keyed \"<writer>/<epoch>\" (JSON's keys came back as keywords)."
  [a]
  (update-keys (:cursor a {}) #(subs (str %) 1)))

(defn cursor-invoke [test call op]
  (let [{:keys [writer v group]} (:value op)]
    (case (:f op)
      :add     (complete op (call {:op "append" :stream cursor-stream :writer writer
                                   :events [{:t (+ (base-us test) v) :id (str "c" v) :v (str v)}]}))
      :consume (let [a (call {:op "consume" :stream cursor-stream :group group})]
                 (if (= "ok" (:type a))
                   (cond-> (assoc op :type :ok :value (assoc (:value op)
                                                             :events (mapv (fn [[w e s _ _]] [(str w "/" e) s]) (:events a))))
                     ;; (the sidecar opened the group's consumer again from its committed position)
                     (:reopened a) (assoc :reopened (update-keys (:reopened a) #(subs (str %) 1))))
                   (complete op a)))
      (:commit :reopen)
      (let [a (call {:op (name (:f op)) :stream cursor-stream :group group})]
        (assoc (complete op a) :cursor (cursor-of a))))))

(defn cursor-checker []
  (reify checker/Checker
    (check [_ test history opts]
      (let [by-group (group-by (comp :group :value) (filter #(and (:group (:value %)) (not= :invoke (:type %))) history))
            results
            (for [[g ops] by-group]
              ;; delivered: per log, the seq after the last event the group was given; tried: the
              ;; highest commit attempted (ok or not: one that timed out may have been applied);
              ;; committed: the highest acknowledged; last: the last acknowledged, lowered by a
              ;; later commit of unknown outcome (it may have been applied). A group that resumed
              ;; behind (a node a moment behind) and commits again lowers its own position: the
              ;; final resume is held to `last`, the stale ones counted against `committed`
              (loop [ops ops, delivered {}, tried {}, committed {}, last {}, out {:skips [] :stale [] :final-behind []}]
                (if-let [o (first ops)]
                  (case [(:f o) (:type o)]
                    [:consume :ok]
                    (if-let [c (:reopened o)]
                      ;; (the sidecar reopened the group: checked as a reopen, then its events taken)
                      (recur (cons (assoc o :f :reopen :cursor c :reopened nil :then-consume true) (rest ops))
                             delivered tried committed last out)
                      (recur (rest ops)
                             (reduce (fn [d [l s]] (update d l (fnil max 0) (inc s))) delivered (:events (:value o)))
                             tried committed last out))
                    [:commit :ok]
                    (recur (rest ops) delivered (merge-with max tried (:cursor o))
                           (merge-with max committed (:cursor o)) (merge last (:cursor o)) out)
                    [:commit :info]
                    (recur (rest ops) delivered (merge-with max tried (:cursor o)) committed
                           (reduce-kv (fn [m l p] (cond-> m (contains? m l) (update l min p))) last (:cursor o))
                           out)
                    [:reopen :ok]
                    (let [c     (:cursor o)
                          ;; (a resume past what the group was given from a log and past any
                          ;; commit it tried: events it never saw are skipped)
                          skips (for [[l p] c :when (and (< p folded) (< (get delivered l 0) p)
                                                         (< (get tried l 0) p))]
                                  {:log l :resumed p :delivered (get delivered l 0) :index (:index o)})
                          stale (for [[l p] committed :when (< (get c l 0) p)]
                                  {:log l :resumed (get c l 0) :committed p :index (:index o)})
                          behind (for [[l p] last :when (< (get c l 0) p)]
                                   {:log l :resumed (get c l 0) :last-committed p :index (:index o)})]
                      (recur (if (:then-consume o)
                               (cons (assoc o :f :consume :then-consume nil) (rest ops))
                               (rest ops))
                             delivered tried committed last
                             (cond-> (-> out (update :skips into skips) (update :stale into stale))
                               (:final? o) (update :final-behind into behind))))
                    (recur (rest ops) delivered tried committed last out))
                  (assoc out :group g))))]
        (result {:skips (vec (take 50 (mapcat :skips results)))
                 :final-behind-commit (vec (take 50 (mapcat :final-behind results)))}
                {:stale-resumes (count (mapcat :stale results))
                 :groups (count results)})))))

(defn cursor-workload [opts]
  {:generator       (cursor-gen opts)
   :final-generator (final-reads (delay (for [t (range (:concurrency opts)) :when (odd? t)]
                                          {:f :reopen :value {:group (str "g" t)}})) 1)
   :invoke          cursor-invoke
   :reads           #{:consume :reopen}
   :home-streams    [cursor-stream]
   :checker         (cursor-checker)})

(def workloads
  {:append  list-append
   :set     #(set-workload % 1)
   :order   #(set-workload % 8)
   :dedup   dedup-workload
   :owned   owned-workload
   :cursor  cursor-workload})
