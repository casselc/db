(ns db.batch-test
  (:require [db.jdbc]
            [jdbc.core :as jdbc]
            [jdbc.proto :as proto]))

(defn add! [s prepared? n]
  (if prepared?
    (do (.setObject s 1 n) (.addBatch s))
    (.addBatch s (str "insert into batch_history values (" n ")"))))

(defn statement [c prepared?]
  (let [raw (proto/connection c)]
    (if prepared?
      (.prepareStatement raw "insert into batch_history values (?)")
      (.createStatement raw))))

(defn init! [c]
  (jdbc/execute! c "create temporary table batch_history(n integer check (n >= 0))"))

(defn rows [c]
  (mapv :n (jdbc/fetch c "select n from batch_history order by n")))

(defn submit! [s]
  (try (vec (.executeBatch s))
       (catch java.sql.BatchUpdateException _ :failed)))

(defn run [check spec]
  (doseq [prepared? [true false]]
    (with-open [c (jdbc/connection spec)]
      (init! c)
      (with-open [s (statement c prepared?)]
        (let [add #(add! s prepared? %)
              verify #(check (str (if prepared? "prepared" "plain") " batch " %1) %2 %3)]
          (add 1)
          (verify "first submission" [1] (submit! s))
          (add 2)
          (verify "second submission" [1] (submit! s))
          (verify "empty resubmission" [] (submit! s))
          (verify "exactly once" [1 2] (rows c))
          (doseq [n [3 -1 4]] (add n))
          (verify "middle error" :failed (submit! s))
          (verify "failed queue consumed" [] (submit! s))
          (add 5)
          (verify "reuse after error" [1] (submit! s))
          (verify "only successful prefix survives" [1 2 3 5] (rows c))
          (add 6)
          (.clearBatch s)
          (verify "explicit discard" [] (submit! s))
          (when prepared?
            (.setObject s 1 7)
            (.clearBatch s)
            (.addBatch s)
            (verify "clear preserves current bindings" [1] (submit! s)))
          (verify "final rows" (if prepared? [1 2 3 5 7] [1 2 3 5]) (rows c)))))))
