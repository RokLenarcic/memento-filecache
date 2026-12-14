(ns memento.filecache.cache
  "Implementation for a minimal Datalevin-backed Memento cache."
  (:require [datalevin.core :as d]
            [memento.base :as b]
            [memento.config :as mc]
            [memento.filecache :as-alias mf]
            [memento.filecache.bloom :as bloom]
            [memento.filecache.encoding :as enc])
  (:import (clojure.lang AFn IDeref IFn RestFn)
           (java.io File)
           (java.lang AutoCloseable)
           (java.util Set)
           (java.util.concurrent ConcurrentHashMap CountDownLatch)
           (java.util.concurrent.atomic AtomicBoolean AtomicLong)
           (java.util.function Function)
           (memento.base EntryMeta ICache Segment)))

(defn- db-source
  [{::mf/keys [db dir]}]
  (cond
    (and db dir) (throw (ex-info "Specify only one of filecache db or dir" {:keys [::mf/db ::mf/dir]}))
    db :db
    dir :dir
    :else (throw (ex-info "Missing configuration key: filecache db or dir" {:keys [::mf/db ::mf/dir]}))))

(deftype SharedDirDb [key dir opts db ^AtomicLong holderCount ^AtomicBoolean closing?])

(def ^:private dir-db-registry
  (ConcurrentHashMap.))

(defn- dir-key
  [dir]
  (if (boolean (re-find #"^[A-Za-z][A-Za-z0-9+.-]*://" dir))
    dir
    (.getCanonicalPath (File. ^String dir))))

(defn- new-shared-dir-db
  [key dir opts]
  (->SharedDirDb key dir opts (d/open-kv dir opts) (AtomicLong. 0) (AtomicBoolean. false)))

(defn- close-shared-dir-db!
  [^SharedDirDb shared]
  (.set ^AtomicBoolean (.-closing? shared) true)
  (try
    (d/close-kv (.-db shared))
    (finally
      (.remove ^ConcurrentHashMap dir-db-registry (.-key shared) shared))))

(defn- release-shared-dir-db!
  [^SharedDirDb shared]
  (locking shared
    (let [holder-count (.decrementAndGet ^AtomicLong (.-holderCount shared))]
      (when (neg? holder-count)
        (throw (ex-info "Filecache Datalevin KV holder count went negative" {:dir (.-dir shared)})))
      (when (zero? holder-count)
        (close-shared-dir-db! shared)))))

(defn- acquire-shared-dir-db!
  [dir opts]
  (let [acq #(.computeIfAbsent ^ConcurrentHashMap dir-db-registry
                               (dir-key dir)
                               (reify Function
                                 (apply [_ k]
                                   (new-shared-dir-db k dir opts))))]
    (some (fn [^SharedDirDb shared]
            (locking shared
              (when (not= opts (.-opts shared))
                (throw (ex-info "Conflicting Datalevin KV options for filecache dir"
                                {:dir dir
                                 :existing-dir (.-dir shared)
                                 :existing-opts (.-opts shared)
                                 :opts opts})))
              (when (not (.get ^AtomicBoolean (.-closing? shared)))
                (.incrementAndGet ^AtomicLong (.-holderCount shared))
                {:db (.-db shared)
                 :close-fn #(release-shared-dir-db! shared)})))
          (repeatedly acq))))

(defn- conf-db
  [{::mf/keys [db dir opts] :as conf}]
  (case (db-source conf)
    :db {:db-fn (cond
                  (instance? IDeref db) #(deref db)
                  (ifn? db) db
                  :else (constantly db))}
    :dir (let [{:keys [db close-fn]} (acquire-shared-dir-db! dir opts)]
           {:db-fn (constantly db)
            :close-fn close-fn})))

(defn- assert-supported-conf
  [conf]
  (doseq [[k msg] [[mc/ttl "TTL is not supported by memento-filecache"]
                   [mc/fade "Fade is not supported by memento-filecache"]
                   [mc/size< "Size based eviction is not supported by memento-filecache"]]
          :when (contains? conf k)]
    (throw (ex-info msg {:key k :val (get conf k)}))))

(defn- no-cache-result?
  [result]
  (and (instance? EntryMeta result) (.isNoCache ^EntryMeta result)))

(def ^:private not-delivered (Object.))
(def ^:private tracking-fpp 0.03)
(def ^:private sweep-batch-size 5000)

(defn- assert-open!
  [^AtomicBoolean closed?]
  (when (.get closed?)
    (throw (ex-info "Filecache is closed" {}))))

(defn- invoke-fn
  [^IFn f args]
  (if (instance? RestFn f)
    (.applyTo ^RestFn f args)
    (AFn/applyToHelper f args)))

(defn- transform-result
  [^IFn ret-fn args result]
  (if (instance? EntryMeta result)
    (let [^EntryMeta original result]
      (EntryMeta/merge original (.invoke ret-fn args (.getV original))))
    (.invoke ret-fn args result)))

(defn- transform-exception
  [^IFn ret-ex-fn args ^Throwable t]
  (if-not ret-ex-fn
    t
    (try
      (or (.invoke ret-ex-fn args t) t)
      (catch Throwable transform-failure
        (when-not (identical? transform-failure t)
          (.addSuppressed transform-failure t))
        transform-failure))))

(defn- track-key!
  [tracking ^bytes digest]
  (when-let [tracker @tracking]
    (bloom/put! tracker digest)))

(defn- run-finally!
  [finally-fn]
  (when finally-fn
    (finally-fn)))

(defn- await-write-outcome
  [write-future]
  (try
    {:ok @write-future}
    (catch Throwable t
      {:error t})))

(defn- complete-async-write!
  [^Set pending done write-future finally-fn]
  (let [outcome (await-write-outcome write-future)]
    (let [final-outcome (try
                          (run-finally! finally-fn)
                          outcome
                          (catch Throwable t
                            (if-let [^Throwable error (:error outcome)]
                              (do
                                (when-not (identical? error t)
                                  (.addSuppressed error t))
                                outcome)
                              {:error t})))]
      (deliver done final-outcome)
      (when-not (:error final-outcome)
        (.remove pending done)))))

(defn- submit-kv-async!
  [db ops finally-fn]
  (try
    (d/transact-kv-async db ops)
    (catch Throwable t
      (run-finally! finally-fn)
      (throw t))))

(defn- put-async!
  [^Set pending db ops finally-fn]
  (let [done (promise)
        _ (.add pending done)
        write-future (try
                       (submit-kv-async! db ops finally-fn)
                       (catch Throwable t
                         (deliver done {:error t})
                         (throw t)))]
    (try
      (future (complete-async-write! pending done write-future finally-fn))
      (catch Throwable t
        (deliver done {:error t})
        (.remove pending done)
        (run-finally! finally-fn)
        (throw t)))
    done))

(defn- record-error!
  [first-error ^Throwable error]
  (if-let [^Throwable existing @first-error]
    (when-not (identical? existing error)
      (.addSuppressed existing error))
    (vreset! first-error error)))

(defn- await-pending!
  [^Set pending]
  (let [first-error (volatile! nil)]
    (loop []
      (when-let [writes (seq (vec pending))]
        (doseq [done writes]
          (when-let [error (:error @done)]
            (record-error! first-error error))
          (.remove pending done))
        (recur)))
    (when-let [^Throwable t @first-error]
      (throw t))))

(defn- remove-load!
  [loads load-key load]
  (.remove ^ConcurrentHashMap loads load-key load))

(deftype AltResult [value])

(defn- unwrap-awaited
  [result]
  (if-not (instance? AltResult result)
    result
    (let [value (.-value ^AltResult result)]
      (if (instance? Throwable value)
        (throw value)
        value))))

(defn- unwrap-delivered
  [result]
  (cond
    (nil? result) not-delivered
    (not (instance? AltResult result)) result
    :else (let [value (.-value ^AltResult result)]
            (if (instance? Throwable value) not-delivered value))))

(defprotocol LoadPromiseOps
  (owner-thread! [p])
  (await-load! [p load-key])
  (value-if-delivered [p])
  (deliver-load! [p v])
  (deliver-exception! [p t])
  (delivered? [p])
  (release-load! [p]))

(deftype LoadPromise [^CountDownLatch latch
                      ^:volatile-mutable result
                      ^:volatile-mutable owner]
  LoadPromiseOps
  (owner-thread! [this]
    (locking this
      (set! owner (Thread/currentThread))))
  (await-load! [_ load-key]
    (when (identical? owner (Thread/currentThread))
      (throw (StackOverflowError. (str "Recursive load on key: " load-key))))
    (.await latch)
    (unwrap-awaited result))
  (value-if-delivered [_]
    (unwrap-delivered result))
  (deliver-load! [_ v]
    (set! result (if (nil? v) (AltResult. nil) v)))
  (deliver-exception! [_ t]
    (set! result (AltResult. t)))
  (delivered? [_]
    (some? result))
  (release-load! [_]
    (set! owner nil)
    (.countDown latch))
  Object
  (toString [_]
    (str "#LoadPromise[" result "]")))

(defn- load-promise
  []
  (LoadPromise. (CountDownLatch. 1) nil nil))

(defn- compute-entry!
  [segment args ret-fn ret-ex-fn]
  (try
    (let [raw (invoke-fn (.getF ^Segment segment) args)]
      (if ret-fn (transform-result ret-fn args raw) raw))
    (catch Throwable t
      (throw (transform-exception ret-ex-fn args t)))))

(defn- store-computed-entry!
  [{:keys [db-fn dbi-name loads pending]} {:keys [k load-key p]} result]
  (if (no-cache-result? result)
    (do
      (remove-load! loads load-key p)
      (deliver-load! p result)
      result)
    (let [unwrapped (EntryMeta/unwrap result)
          encoded (enc/encode-value unwrapped)
          db (db-fn)]
      (put-async! pending
                  db
                  [[:put dbi-name k encoded :bytes :bytes]]
                  #(remove-load! loads load-key p))
      (deliver-load! p unwrapped)
      unwrapped)))

(defn- load-entry!
  [{:keys [db-fn dbi-name ret-fn ret-ex-fn loads tracking] :as cache} segment args {:keys [k load-key p] :as ctx}]
  (try
    (owner-thread! p)
    (track-key! tracking k)
    (if-let [stored (d/get-value (db-fn) dbi-name k :bytes :bytes)]
      (let [ret (enc/decode-value stored)]
        (deliver-load! p ret)
        (remove-load! loads load-key p)
        ret)
      (store-computed-entry! cache ctx (compute-entry! segment args ret-fn ret-ex-fn)))
    (catch Throwable t
      (when-not (delivered? p)
        (deliver-exception! p t))
      (remove-load! loads load-key p)
      (throw t))
    (finally
      (release-load! p))))

(defrecord FileCache [conf ^IFn db-fn dbi-name ^IFn cache-key-fn eb-opts ^IFn ret-fn ^IFn ret-ex-fn loads pending tracking close-fn ^AtomicBoolean closed?]
  IDeref
  (deref [this]
    (await-pending! pending)
    this)

  AutoCloseable
  (close [this]
    (when (.compareAndSet closed? false true)
      (try
        @this
        (finally
          (when close-fn
            (close-fn))))))

  ICache
  (conf [_] conf)

  (cached [this segment args]
    (assert-open! closed?)
    (let [k (enc/entry-key segment args cache-key-fn eb-opts)
          load-key (enc/b64url k)
          p (load-promise)]
      (if-let [prev (.putIfAbsent ^ConcurrentHashMap loads load-key p)]
        (await-load! prev load-key)
        (load-entry! this segment args {:k k :load-key load-key :p p}))))

  (ifCached [_ segment args]
    (assert-open! closed?)
    (let [k (enc/entry-key segment args cache-key-fn eb-opts)
          load-key (enc/b64url k)
          loaded (if-let [p (.get ^ConcurrentHashMap loads load-key)]
                   (value-if-delivered p)
                   not-delivered)]
      (if-not (identical? not-delivered loaded)
        (do
          (track-key! tracking k)
          loaded)
        (if-let [stored (d/get-value (db-fn) dbi-name k :bytes :bytes)]
          (do
            (track-key! tracking k)
            (enc/decode-value stored))
          b/absent))))

  (invalidate [_ _segment]
    (assert-open! closed?)
    (throw (ex-info "Segment invalidation is not supported by memento-filecache" {})))

  (invalidate [this segment args]
    (assert-open! closed?)
    (let [k (enc/entry-key segment args cache-key-fn eb-opts)]
      @this
      (d/transact-kv (db-fn) [[:del dbi-name k :bytes]])
      this))

  (invalidateAll [this]
    (assert-open! closed?)
    @this
    (d/clear-dbi (db-fn) dbi-name)
    this)

  (addEntries [this segment args-to-vals]
    (assert-open! closed?)
    (let [entries (into []
                        (keep (fn [[args val]]
                                (when-not (no-cache-result? val)
                                  (let [k (enc/entry-key segment args cache-key-fn eb-opts)
                                        unwrapped (EntryMeta/unwrap val)]
                                    {:k k
                                     :load-key (enc/b64url k)
                                     :unwrapped unwrapped
                                     :encoded (enc/encode-value unwrapped)}))))
                        args-to-vals)]
      (when (seq entries)
        (let [db (db-fn)
              promises (mapv (fn [{:keys [load-key unwrapped]}]
                               (let [p (load-promise)]
                                 (deliver-load! p unwrapped)
                                 (release-load! p)
                                 (.put ^ConcurrentHashMap loads load-key p)
                                 [load-key p]))
                             entries)
              ops (mapv (fn [{:keys [k encoded]}]
                          [:put dbi-name k encoded :bytes :bytes])
                        entries)
              cleanup #(doseq [[load-key p] promises]
                         (remove-load! loads load-key p))]
          (put-async! pending db ops cleanup)))
      this))

  (asMap [this]
    (assert-open! closed?)
    @this
    (into {}
          (map (fn [[k v]] [(enc/b64url k) (enc/decode-value v)]))
          (d/get-range (db-fn) dbi-name [:all] :bytes :bytes false)))

  (asMap [_ _segment]
    (assert-open! closed?)
    (throw (ex-info "Segment as-map is not supported by memento-filecache" {}))))

(defmethod b/new-cache ::mf/cache [conf]
  (assert-supported-conf conf)
  (let [numbers (enc/conf-numbers conf)
        eb-opts (enc/eb-options numbers)
        dbi-name (enc/resolve-dbi-name conf numbers)
        {:keys [db-fn close-fn]} (conf-db conf)]
    (try
      (d/open-dbi (db-fn) dbi-name {:key-size 33})
      (catch Throwable t
        (when close-fn
          (close-fn))
        (throw t)))
    (->FileCache conf db-fn dbi-name (mc/key-fn conf) eb-opts (mc/ret-fn conf) (mc/ret-ex-fn conf)
                 (ConcurrentHashMap.) (ConcurrentHashMap/newKeySet) (atom nil) close-fn (AtomicBoolean. false))))

(defn- assert-filecache
  [cache]
  (when-not (instance? FileCache cache)
    (throw (ex-info "Expected memento.filecache cache" {:cache cache})))
  cache)

(defn- tracking-expected-entries
  [db dbi-name]
  (max 100000
       (+ 1000 (d/entries db dbi-name))))

(defn start-tracking!
  [cache]
  (let [{:keys [db-fn dbi-name tracking] :as cache} (assert-filecache cache)
        db (db-fn)]
    (assert-open! (:closed? cache))
    @cache
    (let [expected (tracking-expected-entries db dbi-name)]
      (reset! tracking (bloom/create expected tracking-fpp)))
    cache))

(defn- delete-batch!
  [db dbi-name batch]
  (when (seq batch)
    (d/transact-kv db (mapv (fn [k] [:del dbi-name k :bytes]) batch))))

(defn- sweep-keys!
  [db dbi-name tracker batch-size]
  (let [batch (volatile! [])]
    (d/visit-key-range db dbi-name
                       (fn [k]
                         (when-not (bloom/might-contain? tracker k)
                           (vswap! batch conj k)
                           (when (<= batch-size (count @batch))
                             (delete-batch! db dbi-name @batch)
                             (vreset! batch []))))
                       [:all]
                       :bytes
                       false)
    (delete-batch! db dbi-name @batch)))

(defn sweep-untracked!
  [cache]
  (let [{:keys [db-fn dbi-name tracking] :as cache} (assert-filecache cache)
        tracker @tracking]
    (assert-open! (:closed? cache))
    (when-not tracker
      (throw (ex-info "Filecache tracking is not active" {})))
    @cache
    (sweep-keys! (db-fn) dbi-name tracker sweep-batch-size)
    (reset! tracking nil)
    cache))
