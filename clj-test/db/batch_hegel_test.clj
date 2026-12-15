(ns db.batch-hegel-test
  (:require [db.batch-test :as batch]
            [hegel.core :as h]
            [hegel.generator :as g]
            [hegel.stateful :as hs]
            [jdbc.core :as jdbc]))

(defn- execute! [{:keys [statement pending] :as state}]
  (let [prefix (take-while #(not= -1 %) pending)
        expected (if (= (count prefix) (count pending))
                   (vec (repeat (count pending) 1))
                   :failed)
        actual (batch/submit! statement)]
    (when-not (= expected actual)
      (throw (ex-info "Wrong batch result" {:hegel/origin "batch/submit"
                                            :pending pending :expected expected :actual actual})))
    (-> state (update :accepted into prefix) (assoc :pending []))))

(defn- history! [prepared?]
  (with-open [c (jdbc/connection "sqlite::memory:")]
    (batch/init! c)
    (with-open [s (batch/statement c prepared?)]
      (let [enqueue (fn [state n]
                      (batch/add! s prepared? n)
                      (update state :pending conj n))
            agrees? (fn [state] (= (sort (:accepted state)) (batch/rows c)))]
        (hs/run!
         {:initial-state {:statement s :pending [] :accepted []}
          :rules [(hs/rule :add #(enqueue % (h/draw! (g/integer 0 5))))
                  (hs/rule :add-invalid #(enqueue % -1))
                  (hs/rule :clear (fn [state] (.clearBatch s) (assoc state :pending [])))
                  (hs/rule :submit execute!)
                  (hs/rule :resubmit #(execute! (execute! %)))
                  ;; Force a failing prefix plus a successful subsequent submission
                  ;; even in swarms that omit :add-invalid or :submit.
                  (hs/rule :recover
                           (fn [state]
                             (-> state (enqueue 1) (enqueue -1) (enqueue 2)
                                 execute! (enqueue 3) execute!)))]
          :invariants [(hs/invariant :exact-written-multiset agrees?)]})))))

(defn run [check]
  (doseq [prepared? [true false]]
    (let [label (if prepared? "prepared" "plain")
          seed (System/getenv "HEGEL_SEED")
          r (h/run-test! (cond-> {:name (str "db-batch-" label "-v1")
                                  :test-cases 100 :stateful-step-count 35
                                  :database "" :derandomize? true :verbosity :quiet}
                           (seq seed) (assoc :seed (bigint seed)))
                         (fn [_] (history! prepared?)))]
      (println label "batch swarm seed" (:seed r) "valid" (:valid-test-cases r))
      (when-not (and (:passed? r) (not (:flaky? r)) (= 100 (:valid-test-cases r)))
        (throw (ex-info "Batch swarm failed" r)))
      (check (str label " batch histories") 100 (:valid-test-cases r)))))
