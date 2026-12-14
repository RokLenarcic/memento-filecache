(ns memento.filecache.encoding-test
  (:require [clojure.test :refer :all]
            [memento.filecache :as mf]
            [memento.filecache.encoding :as enc])
  (:import (clojure.lang ArraySeq ExceptionInfo)
           (java.util Arrays Random)
           (memento.base Segment)))

(defn- segment [id]
  (Segment. identity identity id {}))

(defn- key-str [seg args policy]
  (enc/b64url (enc/entry-key seg args nil (enc/eb-options policy))))

(deftest conf-numbers-validates-policy
  (are [conf expected]
    (= expected (enc/conf-numbers conf))
    {} :value
    {mf/numbers :value} :value
    {mf/numbers :clojure} :clojure
    {mf/numbers :strict} :strict)
  (are [bad]
    (thrown-with-msg? ExceptionInfo #"unknown numbers policy"
                      (enc/conf-numbers {mf/numbers bad}))
    nil
    :invalid
    "value"))

(deftest resolve-dbi-name-scopes-by-version-and-policy
  (are [conf policy expected]
    (= expected (enc/resolve-dbi-name conf policy))
    {} :value "memento-filecache-v2-value"
    {} :clojure "memento-filecache-v2-clojure"
    {} :strict "memento-filecache-v2-strict"
    {mf/dbi "orders"} :value "orders-v2-value"
    {mf/dbi "orders"} :strict "orders-v2-strict"))

(deftest entry-key-canonical-equivalence
  (let [seg (segment :seg)]
    (are [a b]
      (= (key-str seg a :value) (key-str seg b :value))
      [(array-map :a 1 :b 2)] [(array-map :b 2 :a 1)]
      [(hash-set :a :b :c)] [(sorted-set :c :a :b)]
      [[1 2 3]] [(list 1 2 3)]
      [[1 2]] [(with-meta [1 2] {:meta true})]
      nil []
      nil '()
      (ArraySeq/create (object-array [1 2])) (list 1 2))
    (is (= {:kw-vs-str-distinct true
            :map-seg-id-equal true
            :anon-fn-valid true}
           {:kw-vs-str-distinct (not= (key-str (segment :f) [1] :value)
                                      (key-str (segment ":f") [1] :value))
            :map-seg-id-equal (= (key-str (segment (array-map :a 1 :b 2)) [1] :value)
                                 (key-str (segment (array-map :b 2 :a 1)) [1] :value))
            :anon-fn-valid (= 32 (alength (enc/entry-key (segment (fn [x] x)) [1] nil (enc/eb-options :value))))}))))

(deftest entry-key-numbers-policies
  (let [seg (segment :nums)]
    (is (= {:value-ones 1
            :value-tenths 1
            :value-zeros 1
            :value-third-distinct true
            :clojure-ints 1
            :clojure-floats 1
            :clojure-decimals 1
            :clojure-categories 4
            :strict-int-vs-long true
            :strict-decimal-scale true
            :strict-signed-zero true}
           {:value-ones (count (set (map #(key-str seg [%] :value) [1 (int 1) 1N 1.0 1M 1.00M])))
            :value-tenths (count (set (map #(key-str seg [%] :value) [0.1 0.1M 1/10])))
            :value-zeros (count (set (map #(key-str seg [%] :value) [-0.0 0.0 0])))
            :value-third-distinct (not= (key-str seg [1/3] :value)
                                        (key-str seg [0.3333333333333333] :value))
            :clojure-ints (count (set (map #(key-str seg [%] :clojure) [1 (int 1) 1N])))
            :clojure-floats (count (set (map #(key-str seg [%] :clojure) [1.0 (float 1.0)])))
            :clojure-decimals (count (set (map #(key-str seg [%] :clojure) [1M 1.0M 1.00M])))
            :clojure-categories (count (set (map #(key-str seg [%] :clojure) [1 1.0 1M 1/2])))
            :strict-int-vs-long (not= (key-str seg [(int 1)] :strict) (key-str seg [1] :strict))
            :strict-decimal-scale (not= (key-str seg [1.0M] :strict) (key-str seg [1.00M] :strict))
            :strict-signed-zero (not= (key-str seg [-0.0] :strict) (key-str seg [0.0] :strict))}))))

(deftest entry-key-resets-thread-local-digest-after-error
  (let [seg (segment :reset)
        opts (enc/eb-options :value)
        expected (key-str seg [:ok] :value)]
    (is (thrown? IllegalArgumentException
                 (enc/entry-key seg [(Object.)] nil opts)))
    (is (= expected (key-str seg [:ok] :value)))))

(deftest encode-decode-value-roundtrips-raw-and-deflated
  (let [small {:a 1 :b [2 3]}
        meta-val (with-meta {:x 1} {:tag :kept})
        large-compressible (apply str (repeat 12000 \a))
        incompressible (let [ba (byte-array 4096)]
                         (.nextBytes (Random. 42) ba)
                         ba)
        enc-nil (enc/encode-value nil)
        enc-small (enc/encode-value small)
        enc-meta (enc/encode-value meta-val)
        enc-comp (enc/encode-value large-compressible)
        enc-incomp (enc/encode-value incompressible)]
    (is (= {:nil-val nil
            :nil-tag enc/type-raw
            :small-val small
            :small-tag enc/type-raw
            :meta-val meta-val
            :meta-kept {:tag :kept}
            :comp-val large-compressible
            :comp-tag enc/type-deflate
            :comp-shrank true
            :incomp-equal true
            :incomp-tag enc/type-raw}
           {:nil-val (enc/decode-value enc-nil)
            :nil-tag (aget enc-nil 0)
            :small-val (enc/decode-value enc-small)
            :small-tag (aget enc-small 0)
            :meta-val (enc/decode-value enc-meta)
            :meta-kept (meta (enc/decode-value enc-meta))
            :comp-val (enc/decode-value enc-comp)
            :comp-tag (aget enc-comp 0)
            :comp-shrank (< (alength enc-comp) 200)
            :incomp-equal (Arrays/equals incompressible ^bytes (enc/decode-value enc-incomp))
            :incomp-tag (aget enc-incomp 0)}))))

(deftest decode-value-rejects-invalid-envelopes
  (are [payload pattern]
    (thrown-with-msg? ExceptionInfo pattern (enc/decode-value payload))
    nil #"empty payload"
    (byte-array 0) #"empty payload"
    (byte-array [99 1 2]) #"unknown tag"))
