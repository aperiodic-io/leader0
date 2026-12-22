(ns jepsen.leader0.report
  "What CI keeps of a run, with no artifact (the repository's artifact quota is spent): per test,
  a table of its checkers (each `:valid?` and the count of each anomaly it names) for the step
  summary, and for a test that is not valid, its results, Elle's explanations, the history's
  lines around each anomaly and the logs' tails, capped, for the job log.

    lein run -m jepsen.leader0.report SUMMARY.md STORE-DIR"
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.pprint :as pp]
            [clojure.string :as str]))

(def results-cap 65536)
(def file-cap 16384)
(def lines-per-anomaly 200)
(def values-per-anomaly 5)
(def line-cap 400)

(defn clip [line]
  (if (<= (count line) line-cap) line (str (subs line 0 line-cap) " …")))

(defn read-results
  "results.edn, any tagged literal (an op, an object) read as its form."
  [f]
  (edn/read-string {:default (fn [_ v] v)} (slurp f)))

(defn checkers
  "Every map in `r` that says `:valid?`, by its path of keys."
  [r]
  (letfn [(walk [path m]
            (when (map? m)
              (concat (when (contains? m :valid?) [[path m]])
                      (mapcat (fn [[k v]] (walk (conj path k) v)) m))))]
    (walk [] r)))

(defn anomalies
  "A checker's anomalies: each key whose value is a non-empty collection, other than a nested
  checker, with its count (Elle's `:anomaly-types` names its kinds; `:anomalies` holds them)."
  [m]
  (->> (dissoc m :valid?)
       (keep (fn [[k v]]
               (cond
                 (and (map? v) (contains? v :valid?)) nil
                 (= k :anomalies) (when (map? v) (map (fn [[t xs]] [t (count xs)]) v))
                 (= k :anomaly-types) nil
                 (and (coll? v) (seq v)) [[k (count v)]])))
       (apply concat)))

(defn row [path m]
  (let [as (anomalies m)]
    (format "| `%s` | %s | %s |"
            (if (seq path) (str/join " " (map name path)) "(test)")
            (pr-str (:valid? m))
            (if (seq as) (str/join ", " (map (fn [[k n]] (str (name k) " " n)) as)) ""))))

(defn cap [s n]
  (if (<= (count s) n) s (str (subs s 0 n) "\n… (" (- (count s) n) " more characters)")))

(defn candidates
  "Values in an anomaly's data that may name its ops: numbers of 3 digits or more and strings
  of 3 characters or more."
  [x]
  (->> (tree-seq coll? seq x)
       (filter #(or (and (integer? %) (>= (abs %) 100)) (and (string? %) (>= (count %) 3))))
       distinct
       (take 50)))

(defn word-at
  "Where `v` is in `line` as a word, or nil."
  [line v]
  (let [m (re-matcher (re-pattern (str "(?<![\\w-])" (java.util.regex.Pattern/quote (str v)) "(?![\\w-])")) line)]
    (when (.find m) (.start m))))

(defn clip-at
  "A line clipped to its start and the stretch around `at` (a read's events run past the cap)."
  [line at]
  (let [head (quot line-cap 4)]
    (if (or (<= (count line) line-cap) (< at (- line-cap head)))
      (clip line)
      (let [from (max head (- at (quot line-cap 2)))
            to (min (count line) (+ from (- line-cap head)))]
        (str (subs line 0 head) " … " (subs line from to) (when (< to (count line)) " …"))))))

(def final-mark "-- the last fault's op: what follows completed after the final heal (the final reads after the quiesce) --")

(defn around
  "The history's lines that name an anomaly's rarest values (a stream's name names every op of
  it), at most `lines-per-anomaly`, each clipped."
  [history data]
  (let [hits-of (fn [v] (filterv #(word-at % v) history))
        ranked (->> (candidates data)
                    (map (fn [v] [v (count (hits-of v))]))
                    (filter (fn [[_ n]] (pos? n)))
                    (sort-by second))
        ;; (a value on more than 40 lines names too much: only if every value does, the rarest)
        few (filter (fn [[_ n]] (<= n 40)) ranked)
        vs (map first (if (seq few) (take values-per-anomaly few) (take 1 ranked)))
        ;; (the final generator heals every fault, then reads: past the last nemesis line, a
        ;; read is a final one)
        healed (last (keep-indexed (fn [i l] (when (str/starts-with? l ":nemesis") i)) history))
        hits (keep-indexed (fn [i l] (when-let [at (some #(word-at l %) vs)] [i (clip-at l at)])) history)
        shown (take lines-per-anomaly hits)
        before (fn [[i _]] (or (nil? healed) (< i healed)))
        [pre post] (split-with before shown)]
    (str "values " (pr-str vs) "\n"
         (str/join "\n" (concat (map second pre) (when (and healed (seq post)) [final-mark]) (map second post)))
         (let [more (- (count hits) lines-per-anomaly)] (when (pos? more) (str "\n… (" more " more lines)"))))))

(defn tail [f n]
  (let [ls (with-open [r (io/reader f)] (vec (line-seq r)))]
    (str/join "\n" (map clip (subvec ls (max 0 (- (count ls) n)))))))

(defn group [title body]
  (println (str "::group::" title))
  (println body)
  (println "::endgroup::"))

(defn test-dirs
  "A run's directories under the store (test/time), not the latest/current links."
  [store]
  (for [t (sort (.listFiles (io/file store)))
        :when (and (.isDirectory t) (not (java.nio.file.Files/isSymbolicLink (.toPath t))))
        r (sort (.listFiles t))
        :when (and (.isDirectory r) (not (java.nio.file.Files/isSymbolicLink (.toPath r)))
                   (not (#{"latest" "current"} (.getName r))))]
    r))

(defn report-one
  "The test's summary lines, and its log groups printed when it is not valid."
  [dir]
  (let [name (str (.getName (.getParentFile dir)) "/" (.getName dir))
        rf (io/file dir "results.edn")
        r (when (.exists rf) (read-results rf))
        valid (:valid? r)
        cs (when r (checkers r))]
    (when-not (true? valid)
      (when r
        (group (str name ": results.edn") (cap (with-out-str (pp/pprint r)) results-cap))
        (doseq [f (sort (file-seq dir))
                :when (and (.isFile f) (str/ends-with? (.getName f) ".txt")
                           (str/starts-with? (.getName (.getParentFile f)) "elle"))]
          (group (str name ": " (.getName (.getParentFile f)) "/" (.getName f)) (cap (slurp f) file-cap)))
        (let [hf (io/file dir "history.txt")
              history (when (.exists hf) (with-open [rd (io/reader hf)] (vec (line-seq rd))))]
          (when history
            (doseq [[path m] cs
                    :when (false? (:valid? m))
                    [k v] (dissoc m :valid?)
                    :when (and (coll? v) (seq v) (not (and (map? v) (contains? v :valid?))))]
              (group (str name ": history around " (str/join " " (map clojure.core/name (conj path k))))
                     (around history v))))))
      (let [jl (io/file dir "jepsen.log")]
        (when (.exists jl) (group (str name ": jepsen.log (last 300 lines)") (tail jl 300))))
      (doseq [n (sort (.listFiles dir))
              :let [l (io/file n "leader0-node.log")]
              :when (.exists l)]
        (group (str name ": " (.getName n) " node log (last 200 lines)") (tail l 200))))
    (concat [(str "#### `" name "`: " (if r (str "valid? " (pr-str valid)) "no results.edn (the test did not finish)"))]
            (when (seq cs)
              (concat ["" "| checker | valid? | anomalies |" "|---|---|---|"]
                      ;; (the workload's checkers, and any other that is not valid: stats, perf
                      ;; and the timeline say nothing when they are)
                      (for [[p m] cs
                            :when (or (empty? p) (= :workload (first p)) (not (true? (:valid? m))))]
                        (row p m))))
            [""])))

(defn -main [summary store]
  (let [lines (mapcat report-one (test-dirs store))]
    (spit summary (str/join "\n" (if (seq lines) lines ["no test ran"])) :append true)
    (shutdown-agents)))
