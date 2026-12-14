(ns memento.filecache-test
  (:require [clojure.java.io :as io]
            [clojure.test :refer :all]
            [datalevin.core :as d]
            [memento.base :as b]
            [memento.config :as mc]
            [memento.core :as m]
            [memento.filecache :as mf]
            [memento.filecache.cache :as filecache-cache])
  (:import (clojure.lang ExceptionInfo)
           (java.lang AutoCloseable)
           (java.nio.file Files)
           (java.nio.file.attribute FileAttribute)))

(def ^:dynamic *db* nil)

(defn fixture-db [f]
  (let [dir (str (Files/createTempDirectory "memento-filecache-test" (make-array FileAttribute 0)))
        db (d/open-kv dir {:max-dbs 8})]
    (binding [*db* db]
      (try
        (f)
        (finally
          (d/close-kv db)
          (doseq [f (reverse (file-seq (io/file dir)))]
            (.delete f)))))))

(use-fixtures :each fixture-db)

(defn delete-dir! [dir]
  (doseq [f (reverse (file-seq (io/file dir)))]
    (.delete f)))

(defn conf [& {:as extra}]
  (merge {mc/type mf/cache
          mf/db *db*}
         extra))

(deftest rejects-unsupported-eviction
  (are [k v]
    (thrown-with-msg? ExceptionInfo #"not supported" (m/create (assoc (conf) k v)))
    mc/ttl [1 :m]
    mc/fade [1 :m]
    mc/size< 100))

(deftest validates-datalevin-source-config
  (is (thrown-with-msg? ExceptionInfo #"Missing configuration key" (m/create {mc/type mf/cache})))
  (is (thrown-with-msg? ExceptionInfo #"Specify only one" (m/create (assoc (conf) mf/dir "unused")))))

(deftest custom-dbi-is-isolated
  (let [f (m/memo inc (conf mf/dbi "f-dbi"))
        g (m/memo inc (conf mf/dbi "g-dbi"))]
    (is (= {:f 2 :g 2}
           {:f (f 1) :g (g 1)}))
    (m/memo-clear-cache! (m/active-cache f))
    (is (= {:f b/absent :g 2}
           {:f (b/if-cached (m/active-cache f) (.segment f) (seq [1]))
            :g (b/if-cached (m/active-cache g) (.segment g) (seq [1]))}))))

(deftest dir-source-opens-lazy-datalevin-db
  (let [dir (str (Files/createTempDirectory "memento-filecache-dir" (make-array FileAttribute 0)))
        cache (m/create {mc/type mf/cache
                         mf/dir dir
                         mf/opts {:max-dbs 8}})
        f (m/bind inc {} cache)]
    (try
      (is (= 2 (f 1)))
      (is (= 2 (b/if-cached cache (.segment f) (seq [1]))))
      (finally
        (.close ^AutoCloseable cache)
        (delete-dir! dir)))))

(deftest dir-source-shares-datalevin-db-per-dir
  (let [dir (str (Files/createTempDirectory "memento-filecache-shared-dir" (make-array FileAttribute 0)))
        opened (atom [])]
    (try
      (with-redefs [d/open-kv (fn [dir opts]
                                (let [db {:dir dir :opts opts :id (random-uuid)}]
                                  (swap! opened conj db)
                                  db))
                    d/open-dbi (fn [& _])
                    d/close-kv (fn [& _])]
        (let [cache1 (m/create {mc/type mf/cache
                                mf/dir dir
                                mf/opts {:max-dbs 2}})
              cache2 (m/create {mc/type mf/cache
                                mf/dir dir
                                mf/opts {:max-dbs 2}})]
          (try
            (is (= {:open-count 1
                    :same-db? true}
                   {:open-count (count @opened)
                    :same-db? (identical? ((:db-fn cache1)) ((:db-fn cache2)))}))
            (finally
              (.close ^AutoCloseable cache1)
              (.close ^AutoCloseable cache2)))))
      (finally
        (delete-dir! dir)))))

(deftest dir-source-closes-shared-db-after-last-cache-closes
  (let [dir (str (Files/createTempDirectory "memento-filecache-close-dir" (make-array FileAttribute 0)))
        opened (atom [])
        closed (atom [])]
    (try
      (with-redefs [d/open-kv (fn [dir opts]
                                (let [db {:dir dir :opts opts :id (random-uuid)}]
                                  (swap! opened conj db)
                                  db))
                    d/open-dbi (fn [& _])
                    d/close-kv (fn [db] (swap! closed conj db))]
        (let [cache1 (m/create {mc/type mf/cache
                                mf/dir dir
                                mf/opts {:max-dbs 2}})
              cache2 (m/create {mc/type mf/cache
                                mf/dir dir
                                mf/opts {:max-dbs 2}})]
          (.close ^AutoCloseable cache1)
          (.close ^AutoCloseable cache1)
          (is (= {:open-count 1
                  :closed []}
                 {:open-count (count @opened)
                  :closed @closed}))
          (.close ^AutoCloseable cache2)
          (.close ^AutoCloseable cache2)
          (is (= {:open-count 1
                  :closed @opened}
                 {:open-count (count @opened)
                  :closed @closed}))))
      (finally
        (delete-dir! dir)))))

(deftest dir-source-rejects-conflicting-opts-for-same-dir
  (let [dir (str (Files/createTempDirectory "memento-filecache-conflict-dir" (make-array FileAttribute 0)))
        closed (atom [])]
    (try
      (with-redefs [d/open-kv (fn [dir opts] {:dir dir :opts opts})
                    d/open-dbi (fn [& _])
                    d/close-kv (fn [db] (swap! closed conj db))]
        (let [cache (m/create {mc/type mf/cache
                               mf/dir dir
                               mf/opts {:max-dbs 2}})]
          (try
            (is (thrown-with-msg? ExceptionInfo
                                  #"Conflicting Datalevin KV options"
                                  (m/create {mc/type mf/cache
                                             mf/dir dir
                                             mf/opts {:max-dbs 3}})))
            (finally
              (.close ^AutoCloseable cache))))
        (is (= [{:dir dir :opts {:max-dbs 2}}] @closed)))
      (finally
        (delete-dir! dir)))))

(deftest close-rejects-further-cache-operations
  (let [f (m/memo inc (conf))
        cache (m/active-cache f)]
    (is (= 2 (f 1)))
    (.close ^AutoCloseable cache)
    (is (thrown-with-msg? ExceptionInfo #"Filecache is closed" (f 1)))
    (is (thrown-with-msg? ExceptionInfo #"Filecache is closed" (b/if-cached cache (.segment f) (seq [1]))))))

(deftest caches-values-and-invalidates-by-key
  (let [cnt (atom 0)
        f (m/memo (fn [x] (swap! cnt inc) (inc x)) (conf))]
    (is (= {:first 2
            :cached 2
            :calls 1
            :stored 2}
           {:first (f 1)
            :cached (f 1)
            :calls @cnt
            :stored (b/if-cached (m/active-cache f) (.segment f) (seq [1]))}))
    (m/memo-clear! f 1)
    (is (= b/absent (b/if-cached (m/active-cache f) (.segment f) (seq [1]))))
    (is (= 2 (f 1)))
    (is (= 2 @cnt))))

(deftest if-cached-does-not-flush-pending-writes
  (let [started (promise)
        release (promise)
        f (m/memo inc (conf))]
    (with-redefs [d/transact-kv-async (fn [_db _ops]
                                        (future
                                          (deliver started true)
                                          @release
                                          :transacted))]
      (try
        (is (= 2 (f 1)))
        @started
        (is (= b/absent
               (deref (future (b/if-cached (m/active-cache f) (.segment f) (seq [2])))
                      1000
                      ::timeout)))
        (is (= 2 (b/if-cached (m/active-cache f) (.segment f) (seq [1]))))
        (finally
          (deliver release true))))))

(deftest memo-add-is-flushed-before-read
  (let [f (m/memo inc (conf))]
    (m/memo-add! f {[1] 100})
    (is (= 100 (f 1)))))

(deftest nil-return-is-cached
  (let [cnt (atom 0)
        f (m/memo (fn [] (swap! cnt inc) nil) (conf))]
    (is (= {:first nil
            :cached nil
            :calls 1}
           {:first (f)
            :cached (f)
            :calls @cnt}))))

(deftest do-not-cache-values-are-not-stored
  (let [cnt (atom 0)
        f (m/memo (fn []
                    (m/do-not-cache (swap! cnt inc)))
                  (conf))]
    (is (= {:first 1
            :second 2
            :stored b/absent}
           {:first (f)
            :second (f)
            :stored (b/if-cached (m/active-cache f) (.segment f) nil)}))))

(deftest key-fn-and-cache-key-fn-shape-digest-key
  (let [cnt (atom 0)
        f (m/memo (fn [_] (swap! cnt inc))
                  {mc/key-fn first}
                  (conf mc/key-fn name))]
    (is (= {:first 1
            :second 1
            :calls 1}
           {:first (f :a)
            :second (f :a)
            :calls @cnt}))))

(deftest ret-fn-transforms-stored-values
  (let [cnt (atom 0)
        f (m/memo (fn [x] (swap! cnt inc) x)
                  (conf mc/ret-fn (fn [_args ret] (* 10 ret))))]
    (is (= {:first 20
            :cached 20
            :calls 1}
           {:first (f 2)
            :cached (f 2)
            :calls @cnt}))))

(deftest ret-ex-fn-transforms-exceptions-and-load-can-retry
  (let [cnt (atom 0)
        f (m/memo (fn []
                    (if (= 1 (swap! cnt inc))
                      (throw (ex-info "boom" {}))
                      :ok))
                  (conf mc/ret-ex-fn (fn [_args t] (ex-info "wrapped" {:cause-message (ex-message t)}))))]
    (is (thrown-with-msg? ExceptionInfo #"wrapped" (f)))
    (is (= :ok (f)))
    (is (= :ok (f)))
    (is (= 2 @cnt))))

(deftest local-single-flight
  (let [cnt (atom 0)
        f (m/memo (fn [x]
                    (swap! cnt inc)
                    (Thread/sleep 100)
                    x)
                  (conf))]
    (is (= {:values [1 1]
            :calls 1}
           {:values [(deref (future (f 1))) (deref (future (f 1)))]
            :calls @cnt}))))

(deftest recursive-same-key-load-throws
  (let [f-ref (atom nil)
        f (m/memo (fn [x] (@f-ref x)) (conf))]
    (reset! f-ref f)
    (is (thrown-with-msg? StackOverflowError #"Recursive load" (f 1)))))

(deftest multiple-functions-sharing-cache-keep-separate-entries
  (let [cache (m/create (conf))
        f (m/bind inc {mc/id :f} cache)
        g (m/bind dec {mc/id :g} cache)]
    (is (= {:f 2 :g 0}
           {:f (f 1) :g (g 1)}))
    (m/memo-clear! f 1)
    (is (= {:f b/absent :g 0}
           {:f (b/if-cached cache (.segment f) (seq [1]))
            :g (b/if-cached cache (.segment g) (seq [1]))}))))

(defn wait-until-released [started release?]
  (deliver started true)
  (while (not @release?)
    (Thread/onSpinWait)))

(deftest key-invalidation-during-load-only-deletes-stored-entry
  (let [cnt (atom 0)
        started (promise)
        release? (atom false)
        f (m/memo (fn [_]
                    (wait-until-released started release?)
                    (swap! cnt inc))
                  (conf))
        load (future (f 1))]
    @started
    (m/memo-clear! f 1)
    (reset! release? true)
    (is (= {:load 1
            :stored 1
            :cached 1
            :calls 1}
           {:load @load
            :stored (b/if-cached (m/active-cache f) (.segment f) (seq [1]))
            :cached (f 1)
            :calls @cnt}))))

(deftest invalidate-all-during-load-only-clears-stored-entries
  (let [cnt (atom 0)
        started (promise)
        release? (atom false)
        f (m/memo (fn [_]
                    (wait-until-released started release?)
                    (swap! cnt inc))
                  (conf))
        load (future (f 1))]
    @started
    (m/memo-clear-cache! (m/active-cache f))
    (reset! release? true)
    (is (= {:load 1
            :stored 1
            :cached 1
            :calls 1}
           {:load @load
            :stored (b/if-cached (m/active-cache f) (.segment f) (seq [1]))
            :cached (f 1)
            :calls @cnt}))))

(deftest as-map-returns-digest-keys
  (let [f (m/memo inc (conf))]
    (is (= 2 (f 1)))
    (is (= 1 (count (b/as-map (m/active-cache f)))))
    (is (string? (ffirst (b/as-map (m/active-cache f)))))))

(deftest values-persist-across-cache-instances
  (let [f (m/memo inc (conf))]
    (is (= 2 (f 1)))
    (is (= 2 (b/if-cached (m/active-cache f) (.segment f) (seq [1]))))
    (let [cache2 (m/create (conf))
          f2 (m/bind inc {mc/id (.getId (.segment f))} cache2)]
      (is (= 2 (b/if-cached cache2 (.segment f2) (seq [1])))))))

(deftest tracking-sweep-keeps-cached-reads-and-deletes-unread-entries
  (let [f (m/memo inc (conf))]
    (is (= {:one 2 :two 3 :three 4}
           {:one (f 1) :two (f 2) :three (f 3)}))
    (is (= 3 (count (b/as-map (m/active-cache f)))))
    (mf/start-tracking! (m/active-cache f))
    (is (= 2 (f 1)))
    (is (= 4 (f 3)))
    (mf/sweep-untracked! (m/active-cache f))
    (is (= {:one 2
            :two b/absent
            :three 4}
           {:one (b/if-cached (m/active-cache f) (.segment f) (seq [1]))
             :two (b/if-cached (m/active-cache f) (.segment f) (seq [2]))
             :three (b/if-cached (m/active-cache f) (.segment f) (seq [3]))}))))

(deftest tracking-expected-entries-uses-current-cache-size
  (are [entry-count expected]
    (with-redefs [d/entries (fn [& _] entry-count)]
      (= expected (#'filecache-cache/tracking-expected-entries nil "dbi")))
    0 100000
    99000 100000
    99001 100001))

(deftest tracking-sweep-keeps-new-computed-reads
  (let [f (m/memo inc (conf))]
    (is (= 2 (f 1)))
    (mf/start-tracking! (m/active-cache f))
    (is (= 3 (f 2)))
    (mf/sweep-untracked! (m/active-cache f))
    (is (= {:one b/absent
            :two 3}
           {:one (b/if-cached (m/active-cache f) (.segment f) (seq [1]))
            :two (b/if-cached (m/active-cache f) (.segment f) (seq [2]))}))))

(deftest tracking-if-cached-hit-keeps-entry-but-miss-does-not-track
  (let [f (m/memo inc (conf))]
    (is (= 2 (f 1)))
    (mf/start-tracking! (m/active-cache f))
    (is (= 2 (b/if-cached (m/active-cache f) (.segment f) (seq [1]))))
    (is (= b/absent (b/if-cached (m/active-cache f) (.segment f) (seq [2]))))
    (m/memo-add! f {[2] 20})
    (mf/sweep-untracked! (m/active-cache f))
    (is (= {:one 2
            :two b/absent}
           {:one (b/if-cached (m/active-cache f) (.segment f) (seq [1]))
            :two (b/if-cached (m/active-cache f) (.segment f) (seq [2]))}))))

(deftest tracking-start-resets-previous-tracked-keys
  (let [f (m/memo inc (conf))]
    (is (= {:one 2 :two 3}
           {:one (f 1) :two (f 2)}))
    (mf/start-tracking! (m/active-cache f))
    (is (= 2 (f 1)))
    (mf/start-tracking! (m/active-cache f))
    (is (= 3 (f 2)))
    (mf/sweep-untracked! (m/active-cache f))
    (is (= {:one b/absent
            :two 3}
           {:one (b/if-cached (m/active-cache f) (.segment f) (seq [1]))
            :two (b/if-cached (m/active-cache f) (.segment f) (seq [2]))}))))

(deftest tracking-empty-sweep-deletes-all-entries-and-disables-tracking
  (let [f (m/memo inc (conf))]
    (is (= {:one 2 :two 3}
           {:one (f 1) :two (f 2)}))
    (mf/start-tracking! (m/active-cache f))
    (mf/sweep-untracked! (m/active-cache f))
    (is (= {:one b/absent
            :two b/absent}
           {:one (b/if-cached (m/active-cache f) (.segment f) (seq [1]))
            :two (b/if-cached (m/active-cache f) (.segment f) (seq [2]))}))
    (is (thrown-with-msg? ExceptionInfo #"not active" (mf/sweep-untracked! (m/active-cache f))))))

(deftest tracking-api-rejects-non-filecache
  (is (thrown-with-msg? ExceptionInfo #"Expected memento.filecache cache" (mf/start-tracking! b/no-cache)))
  (is (thrown-with-msg? ExceptionInfo #"Expected memento.filecache cache" (mf/sweep-untracked! b/no-cache))))

(deftest rejects-segment-operations
  (let [f (m/memo inc (conf))]
    (is (= 2 (f 1)))
    (is (thrown-with-msg? ExceptionInfo #"Segment invalidation" (m/memo-clear! f)))
    (is (thrown-with-msg? ExceptionInfo #"Segment as-map" (m/as-map f)))))

(deftest invalidate-all-is-supported
  (let [f (m/memo inc (conf))]
    (is (= 2 (f 1)))
    (m/memo-clear-cache! (m/active-cache f))
    (is (= b/absent (b/if-cached (m/active-cache f) (.segment f) (seq [1]))))))

(deftest ignores-sec-ids-on-values
  (let [cnt (atom 0)
        f (m/memo (fn [x]
                    (swap! cnt inc)
                    (m/with-sec-id x [:tag x]))
                  (conf))]
    (is (= {:first 1
            :cached 1
            :calls 1}
           {:first (f 1)
            :cached (f 1)
            :calls @cnt}))
    (m/memo-clear-sec-id! [:tag 1])
    (is (= {:after-clear 1
            :calls 1}
           {:after-clear (f 1)
            :calls @cnt}))))

(deftest canonical-keys-match-equivalent-arguments
  (let [cnt (atom 0)
        f (m/memo (fn [x] (swap! cnt inc) x) (conf))
        map-first (f (array-map :a 1 :b 2))
        map-reordered (f (array-map :b 2 :a 1))
        vec-first (f [1 2])
        list-hit (f '(1 2))
        meta-hit (f (with-meta [1 2] {:k :v}))
        num-first (f 1)
        num-double (f 1.0)
        num-decimal (f 1M)]
    (is (= {:map-first {:a 1 :b 2}
            :map-reordered {:a 1 :b 2}
            :vec-first [1 2]
            :list-hit [1 2]
            :meta-hit [1 2]
            :num-first 1
            :num-double 1
            :num-decimal 1
            :calls 3}
           {:map-first map-first
            :map-reordered map-reordered
            :vec-first vec-first
            :list-hit list-hit
            :meta-hit meta-hit
            :num-first num-first
            :num-double num-double
            :num-decimal num-decimal
            :calls @cnt}))
    (m/memo-clear! f 1.00M)
    (is (= b/absent (b/if-cached (m/active-cache f) (.segment f) (seq [1]))))))

(deftest numbers-policies-are-isolated-in-separate-dbis
  (let [cnt-val (atom 0)
        cnt-clj (atom 0)
        cnt-strict (atom 0)
        f-val (m/memo (fn [x] (swap! cnt-val inc) [:val x])
                      {mc/id :shared}
                      (conf mf/dbi "nums" mf/numbers :value))
        f-clj (m/memo (fn [x] (swap! cnt-clj inc) [:clj x])
                      {mc/id :shared}
                      (conf mf/dbi "nums" mf/numbers :clojure))
        f-strict (m/memo (fn [x] (swap! cnt-strict inc) [:strict x])
                         {mc/id :shared}
                         (conf mf/dbi "nums" mf/numbers :strict))]
    (is (= {:val [[:val 1] [:val 1]]
            :val-calls 1
            :clj [[:clj 1] [:clj 1.0]]
            :clj-calls 2
            :strict [[:strict 1] [:strict 1]]
            :strict-calls 2}
           {:val [(f-val 1) (f-val 1.0)]
            :val-calls @cnt-val
            :clj [(f-clj 1) (f-clj 1.0)]
            :clj-calls @cnt-clj
            :strict [(f-strict (int 1)) (f-strict (long 1))]
            :strict-calls @cnt-strict}))
    (m/memo-clear-cache! (m/active-cache f-val))
    (is (= {:val b/absent
            :clj [:clj 1]
            :strict [:strict 1]}
           {:val (b/if-cached (m/active-cache f-val) (.segment f-val) (seq [1]))
            :clj (b/if-cached (m/active-cache f-clj) (.segment f-clj) (seq [1]))
            :strict (b/if-cached (m/active-cache f-strict) (.segment f-strict) (seq [(long 1)]))}))))

(deftest rejects-invalid-numbers-policy
  (is (thrown-with-msg? ExceptionInfo #"unknown numbers policy"
                        (m/create (conf mf/numbers :bogus)))))

(deftest variadic-rest-fn-supports-more-than-twenty-args
  (let [cnt (atom 0)
        f (m/memo (fn [a & more]
                    (swap! cnt inc)
                    (apply + a more))
                  (conf))
        args (range 1 25)]
    (is (= {:first 300
            :cached 300
            :calls 1}
           {:first (apply f args)
            :cached (apply f args)
            :calls @cnt}))))

(deftest ret-fn-receives-unwrapped-value-and-preserves-do-not-cache
  (let [cnt (atom 0)
        f (m/memo (fn [x]
                    (m/do-not-cache {:n (swap! cnt inc) :x x}))
                  {}
                  (conf mc/ret-fn (fn [_ v] (:n v))))]
    (is (= {:first 1
            :second 2
            :stored b/absent}
           {:first (f :a)
            :second (f :a)
            :stored (b/if-cached (m/active-cache f) (.segment f) (seq [:a]))}))))

(deftest ret-ex-fn-nil-preserves-original-and-throwing-attaches-suppressed
  (let [orig (ex-info "original" {})
        f-nil (m/memo (fn [] (throw orig))
                      {}
                      (conf mc/ret-ex-fn (fn [_ _] nil)))
        ret-ex-err (ex-info "hook failed" {})
        f-throw (m/memo (fn [] (throw orig))
                        {}
                        (conf mc/ret-ex-fn (fn [_ _] (throw ret-ex-err))))
        nil-caught (try (f-nil) nil (catch Throwable t t))
        throw-caught (try (f-throw) nil (catch Throwable t t))]
    (is (= {:preserved-original true
            :hook-error true
            :suppressed [orig]}
           {:preserved-original (identical? nil-caught orig)
            :hook-error (identical? throw-caught ret-ex-err)
            :suppressed (vec (.getSuppressed ^Throwable throw-caught))}))))

(deftest tiered-propagates-do-not-cache
  (let [local {mc/type mc/caffeine}
        disk (conf mc/ret-fn (fn [_ v] (:result v)))]
    (are [cache-conf]
      (let [calls (atom 0)
            f (m/memo #(m/do-not-cache {:result (swap! calls inc)}) cache-conf)]
        (= [1 2 b/absent]
           [(f) (f) (b/if-cached (m/active-cache f) (.segment f) nil)]))
      (m/tiered local disk)
      (m/tiered disk local))))

(deftest large-values-round-trip-through-datalevin
  (let [large (apply str (repeat 12000 \z))
        cnt (atom 0)
        f (m/memo (fn [_] (swap! cnt inc) large) (conf))]
    (is (= {:first large
            :cached large
            :stored large
            :calls 1}
           {:first (f :big)
            :cached (f :big)
            :stored (b/if-cached (m/active-cache f) (.segment f) (seq [:big]))
            :calls @cnt}))))

(deftest failed-write-submission-does-not-strand-loads
  (let [calls (atom 0)
        f (m/memo (fn [_] (swap! calls inc)) (conf))
        cache (m/active-cache f)]
    (with-redefs [d/transact-kv-async (fn [& _] (throw (ex-info "submit failed" {})))]
      (is (thrown-with-msg? ExceptionInfo #"submit failed" (f :k)))
      (is (thrown-with-msg? ExceptionInfo #"submit failed" (m/memo-add! f {[:m] 99}))))
    (is (= {:loads-empty true
            :k-absent b/absent
            :m-absent b/absent
            :retry-val 2
            :calls 2}
           {:loads-empty (empty? (:loads cache))
            :k-absent (b/if-cached cache (.segment f) (seq [:k]))
            :m-absent (b/if-cached cache (.segment f) (seq [:m]))
            :retry-val (f :k)
            :calls @calls}))))

(deftest unfreezable-value-does-not-strand-loads
  (let [calls (atom 0)
        f (m/memo (fn [_]
                    (if (= 1 (swap! calls inc))
                      (Object.)
                      :ok))
                  (conf))
        cache (m/active-cache f)]
    (is (thrown? Exception (f :x)))
    (is (= {:loads-empty true
            :retry :ok
            :calls 2}
           {:loads-empty (empty? (:loads cache))
            :retry (f :x)
            :calls @calls}))))

(deftest deref-drains-all-concurrent-pending-writes
  (let [slow-started (promise)
        slow-release (promise)
        slow-done? (atom false)
        real-transact d/transact-kv-async
        f (m/memo inc (conf))
        cache (m/active-cache f)]
    (with-redefs [d/transact-kv-async
                  (let [n (atom 0)]
                    (fn
                      ([db ops]
                       (if (= 1 (swap! n inc))
                         (future
                           (deliver slow-started true)
                           @slow-release
                           (let [res @(real-transact db ops)]
                             (reset! slow-done? true)
                             res))
                         (real-transact db ops)))
                      ([db dbi ops & more]
                       (apply real-transact db dbi ops more))))]
      (is (= 2 (f 1)))
      @slow-started
      (is (= 3 (f 2)))
      (let [flush-fut (future @cache)]
        (is (= ::still-waiting (deref flush-fut 50 ::still-waiting)))
        (deliver slow-release true)
        (is (identical? cache (deref flush-fut 3000 ::timeout)))
        (is (= {:slow-done true
                :entry-count 2}
               {:slow-done @slow-done?
                :entry-count (count (b/as-map cache))}))))))

(deftest close-releases-shared-dir-db-even-when-async-write-fails
  (let [dir (str (Files/createTempDirectory "memento-filecache-close-fail" (make-array FileAttribute 0)))
        started (promise)
        release (promise)
        closed (atom 0)]
    (try
      (with-redefs [d/open-kv (fn [d opts] {:dir d :opts opts})
                    d/open-dbi (fn [& _])
                    d/close-kv (fn [_] (swap! closed inc))
                    d/get-value (fn [& _] nil)
                    d/transact-kv-async (fn [& _]
                                          (future
                                            (deliver started true)
                                            @release
                                            (throw (ex-info "async write boom" {}))))]
        (let [cache (m/create {mc/type mf/cache
                               mf/dir dir
                               mf/opts {:max-dbs 2}})
              f (m/bind inc {} cache)]
          (is (= 2 (f 1)))
          @started
          (let [close-fut (future (.close ^AutoCloseable cache))]
            (is (= ::waiting (deref close-fut 50 ::waiting)))
            (deliver release true)
            (is (thrown? Exception (deref close-fut 3000 ::timeout))))
          (is (= 1 @closed))))
      (finally
        (delete-dir! dir)))))
