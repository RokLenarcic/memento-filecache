(ns memento.filecache.encoding
  "Canonical Equibytes key digesting and safe Nippy/DEFLATE value framing."
  (:require [equibytes.core :as eb]
            [memento.filecache :as-alias mf]
            [taoensso.nippy :as nippy])
  (:import (clojure.lang IFn MultiFn)
           (java.io ByteArrayInputStream ByteArrayOutputStream DataInputStream DataOutputStream InputStream)
           (java.security MessageDigest)
           (java.util Arrays Base64 Base64$Encoder)
           (java.util.function Supplier)
           (java.util.zip Deflater Inflater InflaterInputStream)
           (memento.base Segment)))

(def numbers-policies
  "Supported Equibytes `:numbers` equivalence policies for key generation."
  #{:value :clojure :strict})

(def ^:private number-policy-options
  {:value   (eb/options {:numbers :value})
   :clojure (eb/options {:numbers :clojure})
   :strict  (eb/options {:numbers :strict})})

(defn conf-numbers
  "Validates and returns the configured `:memento.filecache/numbers` policy."
  [conf]
  (let [numbers (::mf/numbers conf :value)]
    (when-not (contains? numbers-policies numbers)
      (throw (ex-info "Wrong configuration key: unknown numbers policy"
                      {:key ::mf/numbers
                       :val numbers
                       :supported numbers-policies})))
    numbers))

(defn eb-options
  "Returns pre-compiled Equibytes options for a validated `:numbers` policy."
  [numbers]
  (get number-policy-options numbers))

(defn resolve-dbi-name
  "Returns the physical Datalevin DBI name scoped to format v2 and the numeric policy."
  [conf numbers]
  (str (::mf/dbi conf "memento-filecache") "-v2-" (name numbers)))

(def ^:private sha-256
  (ThreadLocal/withInitial
   (reify Supplier
     (get [_]
       (MessageDigest/getInstance "SHA-256")))))

(def ^:private b64url-encoder
  (.withoutPadding (Base64/getUrlEncoder)))

(defn b64url
  "Encodes a byte array as unpadded URL-safe Base64."
  ^String [^bytes data]
  (.encodeToString ^Base64$Encoder b64url-encoder data))

(defn- normalize-segment-id
  [segment-id]
  (if (or (fn? segment-id) (instance? MultiFn segment-id))
    (str segment-id)
    segment-id))

(defn entry-key
  "Returns a 32-byte SHA-256 digest of the Equibytes canonical encoding of
  the segment ID and projected arguments."
  ^bytes [^Segment segment args ^IFn cache-key-fn eb-opts]
  (let [args-key (.invoke ^IFn (.getKeyFn segment) (seq args))
        args-key (if cache-key-fn (.invoke cache-key-fn args-key) args-key)
        segment-id (normalize-segment-id (.getId segment))
        ^MessageDigest md (.get ^ThreadLocal sha-256)]
    (try
      ;; Equibytes encoding is strictly prefix-free, so streaming segment-id
      ;; and args-key back-to-back is unambiguous without allocating a wrapper vector.
      (eb/write-to md segment-id eb-opts)
      (eb/write-to md args-key eb-opts)
      (.digest md)
      (catch Throwable t
        (.reset md)
        (throw t)))))

(def ^:const type-raw (byte 1))
(def ^:const type-deflate (byte 2))
(def ^:const compress-threshold 2048)

(defn- deflate-into!
  ^long [^Deflater deflater ^bytes out ^long max-comp]
  (let [max-comp (int max-comp)]
    (loop [pos (int 0)]
      (if (or (.finished deflater) (>= pos max-comp))
        pos
        (let [n (.deflate deflater out (unchecked-inc-int pos) (- max-comp pos))]
          (if (zero? n)
            pos
            (recur (unchecked-add-int pos n))))))))

(defn- finish-deflated
  ^bytes [^Deflater deflater ^bytes out ^long comp-len]
  (when (.finished deflater)
    (let [total (unchecked-inc-int (int comp-len))]
      (if (== total (alength out))
        out
        (Arrays/copyOf out total)))))

(defn- try-deflate
  "Compresses raw[off .. off+len) with raw DEFLATE (BEST_SPEED, nowrap=true).
  Returns [type-deflate][compressed...] only when strictly smaller than len,
  stopping early and returning nil otherwise."
  ^bytes [^bytes raw ^long off ^long len]
  (when (> len compress-threshold)
    (let [max-comp (dec len)
          out (byte-array (int (inc max-comp)))
          deflater (Deflater. Deflater/BEST_SPEED true)]
      (aset out 0 type-deflate)
      (try
        (.setInput deflater raw (int off) (int len))
        (.finish deflater)
        (finish-deflated deflater out (deflate-into! deflater out max-comp))
        (finally
          (.end deflater))))))

(defn encode-value
  "Encodes a cached value as [0x01][nippy] or [0x02][raw-deflate(nippy)] when
  the serialized payload exceeds `compress-threshold` bytes and shrinks."
  ^bytes [v]
  (let [baos (ByteArrayOutputStream. 64)
        dos (DataOutputStream. baos)]
    (.writeByte dos (int type-raw))
    (nippy/freeze-to-out! dos v)
    (.flush dos)
    (let [raw (.toByteArray baos)
          payload-len (dec (alength raw))]
      (or (try-deflate raw 1 payload-len)
          raw))))

(defn- padded-slice-stream
  "InputStream over data[off .. off+length) followed by a single dummy zero byte
  required by java.util.zip.Inflater(true) when reaching EOF."
  ^InputStream [^bytes data ^long off ^long length]
  (let [pos (volatile! (int off))
        end (int (+ off length))
        dummy-sent (volatile! false)]
    (proxy [InputStream] []
      (read
        ([]
         (let [p (int @pos)]
           (cond
             (< p end) (do
                         (vreset! pos (unchecked-inc-int p))
                         (bit-and 0xff (aget data p)))
             (not @dummy-sent) (do
                                 (vreset! dummy-sent true)
                                 0)
             :else -1)))
        ([^bytes dst ^long dst-off ^long dst-len]
         (let [dst-off (int dst-off)
               dst-len (int dst-len)]
           (if (zero? dst-len)
             0
             (let [p (int @pos)
                   avail (unchecked-subtract-int end p)]
               (cond
                 (pos? avail)
                 (let [n (Math/min avail dst-len)]
                   (System/arraycopy data p dst dst-off n)
                   (vreset! pos (unchecked-add-int p n))
                   n)

                 (not @dummy-sent)
                 (do
                   (vreset! dummy-sent true)
                   (aset dst dst-off (byte 0))
                   1)

                 :else -1)))))))))

(defn- decode-raw
  [^bytes data]
  (nippy/thaw-from-in! (DataInputStream. (ByteArrayInputStream. data 1 (dec (alength data))))))

(defn- decode-deflated
  [^bytes data]
  (let [inflater (Inflater. true)]
    (try
      (with-open [iis (InflaterInputStream. (padded-slice-stream data 1 (dec (alength data))) inflater)
                  dis (DataInputStream. iis)]
        (nippy/thaw-from-in! dis))
      (finally
        (.end inflater)))))

(defn decode-value
  "Decodes a value envelope produced by `encode-value`."
  [^bytes data]
  (when (or (nil? data) (zero? (alength data)))
    (throw (ex-info "Invalid filecache value envelope: empty payload" {})))
  (let [tag (aget data 0)]
    (case tag
      1 (decode-raw data)
      2 (decode-deflated data)
      (throw (ex-info "Invalid filecache value envelope: unknown tag" {:tag (bit-and 0xff tag)})))))
