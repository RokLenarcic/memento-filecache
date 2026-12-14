(ns memento.filecache
  "Settings for a minimal Datalevin-backed Memento cache."
  (:require [memento.filecache.cache :as cache]))

(def cache
  "Value for :memento.core/type setting for filecache."
  ::cache)

(def db
  "Caller-managed Datalevin KV connection. It can be a KV object, an IDeref, or a 0-arg fn.

  The caller is responsible for Datalevin/LMDB lifecycle rules: keep exactly one
  open KV connection per filesystem path per JVM, share it across all caches that
  use that path, and close it once at application shutdown."
  ::db)

(def dir
  "Datalevin KV directory or URI. When provided, this cache opens the KV lazily."
  ::dir)

(def opts
  "Options passed to datalevin.core/open-kv when dir is used."
  ::opts)

(def dbi
  "Base Datalevin DBI name used for cached entries. Defaults to \"memento-filecache\".
  The physical DBI name includes the key/value format version and `numbers` policy
  (e.g. \"memento-filecache-v2-value\")."
  ::dbi)

(def numbers
  "Controls Equibytes' `:numbers` equivalence policy used for key hashing.
  Supported values:
  - `:value` (default) — transitive numeric `==` across all finite numeric types
    via reduced rationals (`1`, `(int 1)`, `1N`, `1.0`, `1M`, `1.00M` all match;
    `0.1`, `0.1M`, `1/10` all match; `-0.0`, `0.0`, `0` all match)
  - `:clojure` — Clojure `=` numeric categories (`1`, `(int 1)`, `1N` match;
    `1.0` and `(float 1.0)` match with `-0.0` = `0.0`; `1.0M` = `1.00M` = `1M`;
    integers, floats, decimals, and ratios stay distinct from one another)
  - `:strict` — concrete JVM numeric types & `BigDecimal` scale (`(int 1)` ≠ `1`,
    `1.0M` ≠ `1.00M`, `-0.0` ≠ `0.0`)

  Each policy uses a distinct Datalevin DBI, so caches with different `numbers`
  policies do not collide and clear/sweep independently."
  ::numbers)

(defn start-tracking!
  "Start tracking cache keys read by this filecache instance. Returns cache."
  [cache]
  (cache/start-tracking! cache))

(defn sweep-untracked!
  "Delete cache entries not seen since start-tracking!. Returns cache."
  [cache]
  (cache/sweep-untracked! cache))
