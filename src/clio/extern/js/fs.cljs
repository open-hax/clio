(ns clio.extern.js.fs
  (:refer-clojure :exclude [exists?])
  (:require ["node:crypto" :as crypto]
            ["node:fs" :as fs]
            ["node:module" :as node-module]
            ["node:path" :as node-path]))

(defn exists?
  [path]
  (boolean (fs/existsSync path)))

(defn absolute-path
  "Resolve the existing target through the filesystem, preserving link/.. semantics."
  [path]
  ;; Node's JavaScript realpath implementation normalizes '..' before walking
  ;; links. The native resolver follows the same filesystem semantics as open.
  (.native ^js (.-realpathSync fs) path))

(defn missing-path-error? [cause]
  (= "ENOENT" (.-code cause)))

(defn require-directory-sync-support!
  "Refuse a host without Linux directory durability before any write becomes visible."
  [path]
  (when-not (= "linux" (.-platform js/process))
    (throw (ex-info "Node directory durability is unsupported on this platform"
                    {:path path :clio/error :clio.fs/directory-sync-unavailable})))
  path)

(defn sync-directory!
  "Force directory entries on the supported Linux filesystem; never acknowledge a weaker write."
  [path]
  (require-directory-sync-support! path)
  (try
    (let [flags (bit-or (.-O_RDONLY (.-constants fs)) (.-O_DIRECTORY (.-constants fs)))
          fd (.openSync fs path flags)]
      (try (.fsyncSync fs fd) (finally (.closeSync fs fd))))
    (catch :default cause
      (throw (ex-info "Node directory synchronization failed"
                      {:path path :clio/error :clio.fs/directory-sync-unavailable} cause))))
  path)

(defn- parent-path [path]
  (.dirname node-path (.resolve node-path path)))

(defn- ancestry [path]
  (loop [directory (.resolve node-path path) result []]
    (let [parent (parent-path directory) result (conj result directory)]
      (if (= parent directory) result (recur parent result)))))

(defn ensure-dir!
  "Persist new ancestry, including existing ancestors left by a previously refused sync."
  [path]
  (let [parents (ancestry path)]
    (sync-directory! (first (filter exists? parents)))
    (.mkdirSync fs path #js {:recursive true})
    (doseq [directory parents] (sync-directory! directory)))
  path)

(defn- sync-file! [fd path]
  (try (.fsyncSync fs fd)
       (catch :default cause
         (throw (ex-info "Node file synchronization failed"
                         {:path path :clio/error :clio.fs/file-sync-unavailable} cause)))))

(defn create-exclusive!
  [path]
  (sync-directory! (parent-path path))
  (let [fd (.openSync fs path "wx")]
    (try (sync-file! fd path) (finally (.closeSync fs fd))))
  (sync-directory! (parent-path path))
  path)

(def ^:private locked-paths
  "Ledger paths this process currently holds a kernel lock on.

   A POSIX record lock is released when the process closes *any* descriptor
   for that file, not only the one that took the lock. So opening a locked
   ledger a second time by path and closing it drops the lock silently — no
   error, no signal, just an unserialized critical section. read-text refuses
   such a path rather than letting that happen. Recorded device/inode identities
   also refuse aliases before opening another descriptor."
  (atom {}))

(defn- stat-identity [^js stat]
  [(str (.-dev stat)) (str (.-ino stat))])

(defn- refuse-locked-path! [path]
  (when (and (seq @locked-paths)
             (or (contains? @locked-paths path)
                 (let [identity (stat-identity (fs/statSync path #js {:bigint true}))]
                   (some #(= identity %) (vals @locked-paths)))))
    (throw (ex-info
            "Path is locked by this process; read through read-locked-text"
            {:path path :clio/error :clio.fs/locked-path-read}))))

(defn read-text
  [path]
  (refuse-locked-path! path)
  (fs/readFileSync path "utf8"))

(defn append-text!
  [path text]
  (fs/appendFileSync path text "utf8")
  path)

(defn write-text!
  [path text]
  (sync-directory! (parent-path path))
  (let [fd (.openSync fs path "w")]
    (try
      (.writeFileSync fs fd text "utf8")
      (sync-file! fd path)
      (finally (.closeSync fs fd))))
  (sync-directory! (parent-path path))
  path)

(defn rename!
  [from to]
  (let [parents (distinct [(parent-path from) (parent-path to)])]
    (doseq [directory parents] (sync-directory! directory))
    (.renameSync fs from to)
    (doseq [directory parents] (sync-directory! directory)))
  to)

(defn hard-link!
  [from to]
  (fs/linkSync from to)
  to)

(defn delete-if-exists!
  [path]
  (when (exists? path)
    (fs/unlinkSync path))
  path)

(defn remove-tree!
  [path]
  (when (exists? path)
    (fs/rmSync path #js {:recursive true :force true}))
  path)

(defn list-files
  [path]
  (if (exists? path)
    (vec (fs/readdirSync path))
    []))

(defn ^:async wait-for-exists!
  [path timeout-ms]
  (let [deadline (+ (js/Date.now) timeout-ms)]
    (js/Promise.
     (fn [resolve reject]
       (letfn [(poll []
                 (cond
                   (exists? path) (resolve true)
                   (< (js/Date.now) deadline) (js/setTimeout poll 20)
                   :else
                   (reject
                    (ex-info "Timed out waiting for path"
                             {:path path :timeout-ms timeout-ms}))))]
         (poll))))))

(def ^:private native-lock-module-name "fs-ext-extra-prebuilt")

(defonce ^:private native-lock-module
  ;; The native binding is loaded on the first lock, never at namespace load:
  ;; importing clio.extern.js.fs (and everything that requires it) must not
  ;; dlopen a prebuilt .node file on hosts that never take a ledger lock.
  (atom nil))

(defonce ^:private native-lock-anchor
  ;; Optional host-chosen resolution base, set by load-native-locks!.
  (atom nil))

(defn- existing-file-anchor
  "Real path of an existing file argument (relative ones against cwd), so npm bin symlinks resolve from
   the installed package rather than the consumer's .bin directory."
  [candidate]
  (when (string? candidate)
    (try
      (let [real (.native ^js (.-realpathSync fs) (.resolve node-path candidate))]
        (when (.isFile (fs/statSync real)) real))
      (catch :default _ nil))))

(defn- resolution-anchors
  "Where the binding may be installed, most specific first: an explicit
   anchor; existing files named on the command line, in order (the entry
   script, and for NBB the script after nbb's own options — bin/clio.mjs
   passes bin/clio.nbb inside the installed package); then the working
   directory. Resolution is
   relative to the anchor, never the caller's cwd alone, so a CLI or script
   run from elsewhere still finds the dependency installed beside it."
  []
  (let [argv (vec (.-argv js/process))]
    (->> (concat [@native-lock-anchor]
                 (map existing-file-anchor (rest argv))
                 [(str (.cwd js/process) "/")])
         (remove nil?)
         distinct)))

(defn- require-from
  ;; node:module createRequire on every host: shadow :esm output defines a
  ;; js/require shim that only knows bundled modules, so it is never probed.
  [anchor]
  ((node-module/createRequire anchor) native-lock-module-name))

(defn- ^js load-native-lock-module!
  []
  (or @native-lock-module
      (let [anchors (resolution-anchors)]
        (loop [[anchor & more] anchors causes []]
          (if (nil? anchor)
            (throw (ex-info "Native ledger lock binding is unavailable"
                            {:module native-lock-module-name
                             :anchors (vec anchors)
                             :clio/error :clio.fs/native-lock-unavailable}
                            (or (first (remove #(= "MODULE_NOT_FOUND" (.-code %)) causes))
                                (first causes))))
            (let [result (try {:module (require-from anchor)}
                              (catch :default cause {:cause cause}))]
              (if (contains? result :module)
                (reset! native-lock-module (:module result))
                (recur more (conj causes (:cause result))))))))))

(defn native-locks-loaded?
  "True once the native lock binding has been loaded by a lock or preload."
  []
  (some? @native-lock-module))

(defn load-native-locks!
  "Optional async preload of the native lock binding. Resolves to true, or
   rejects with :clio.fs/native-lock-unavailable. Locks load it on demand
   anyway; this lets a host surface a missing binding at a chosen time.
   `:resolve-from` (an absolute file or directory path ending in /) names
   where the host installed the dependency and is tried first."
  ([] (load-native-locks! {}))
  ([{:keys [resolve-from]}]
   (js/Promise.
    (fn [resolve reject]
      (try
        (when resolve-from (reset! native-lock-anchor resolve-from))
        (load-native-lock-module!)
        (resolve true)
        (catch :default cause (reject cause)))))))

(defn- native-constant
  [name]
  (aget (.-constants ^js (load-native-lock-module!)) name))

(defn- windows?
  []
  (= "win32" (.-platform js/process)))

(defn- unsupported-flock?
  [cause]
  (contains? #{"ENOSYS" "ENOTSUP" "EOPNOTSUPP"} (.-code cause)))

(defn- acquire-unix-lock!
  [fd read-only?]
  ;; flock gives open-file-description exclusion on local filesystems, which
  ;; also protects separate descriptors in one process. Some NFS mounts do not
  ;; implement flock, so unsupported-flock errors deliberately fall through.
  ;; The whole-file F_SETLKW below is the authoritative Unix lock and the path
  ;; used by NFS implementations that support POSIX record locking. It is an
  ;; advisory lock — "mandatory locking" is an unrelated, effectively dead
  ;; POSIX feature, not what F_SETLKW does.
  (try
    (.flockSync (load-native-lock-module!) fd (if read-only? "sh" "ex"))
    (catch :default cause
      (when-not (unsupported-flock? cause)
        (throw cause))))
  (.fcntlSync (load-native-lock-module!) fd "setlkw" (native-constant (if read-only? "F_RDLCK" "F_WRLCK")) 0 0))

(defn- acquire-native-lock!
  [fd read-only?]
  (if (windows?)
    (.lockFileExSync (load-native-lock-module!)
     fd
     (if read-only? 0 (native-constant "LOCKFILE_EXCLUSIVE_LOCK"))
     0 0 0xffffffff 0xffffffff)
    (acquire-unix-lock! fd read-only?)))

(defn- acquire-lock-mode!
  [path read-only?]
  ;; Bind the resolved target before opening it: a later symlink retarget must
  ;; not move the parent fence away from the inode owned by this descriptor.
  (let [target-path (absolute-path path)
        _ (refuse-locked-path! target-path)
        flags (if read-only?
                (.-O_RDONLY (.-constants fs))
                (bit-or (.-O_APPEND (.-constants fs)) (.-O_RDWR (.-constants fs))))
        fd (.openSync fs target-path flags)]
    (try
      (acquire-native-lock! fd read-only?)
      (swap! locked-paths assoc target-path (stat-identity (fs/fstatSync fd #js {:bigint true})))
      {:lock/path path :lock/target-path target-path :lock/fd fd}
      (catch :default cause
        (fs/closeSync fd)
        (throw cause)))))

(defn acquire-lock!
  "Open an existing ledger and hold an OS-backed exclusive lock on its inode.

   The descriptor stays open for the entire read/validate/append critical
   section. The kernel releases the lock automatically if the process exits,
   is killed, or crashes; there is no stale lockfile, lease, PID record,
   reclamation path, or fencing token to race. Hard-link and symlink aliases
   reach the same inode and therefore the same lock.

   Unix uses a whole-file blocking fcntl write lock as the authoritative
   advisory lock, with flock as an additional local-filesystem guard when
   supported. Windows uses an exclusive LockFileEx range covering the full
   file address space.

   Two consequences of the POSIX record lock shape are load-bearing. It is
   released when this process closes *any* descriptor for the file, so every
   read inside the critical section must go through read-locked-text; see
   locked-paths, which refuses the path-based read outright. And the open uses
   the numeric O_APPEND|O_RDWR flags rather than \"a+\": both \"a\" and \"a+\"
   imply O_CREAT, which would let a misspelled or deleted ledger be created
   here and appended to as an empty history. create-ledger! is the only
   creation path; an absent ledger fails with ENOENT."
  [path]
  (acquire-lock-mode! path false))

(defn acquire-read-lock!
  "Open an existing ledger read-only and hold a shared lock against exclusive writers.

   Unix uses shared flock plus an authoritative whole-file POSIX read lock;
   Windows uses shared LockFileEx. The same inode guard, owning-descriptor read
   and release operation apply. This never creates storage or upgrades access."
  [path]
  (acquire-lock-mode! path true))

(defn read-locked-text
  "Read the locked ledger through the same descriptor that owns the lock."
  [{:lock/keys [fd]}]
  (fs/readFileSync fd "utf8"))

(defn append-locked-text!
  "Append and force the owning inode, then its directory entry, before acknowledgment."
  [{:lock/keys [fd path target-path]} text]
  (require-directory-sync-support! (parent-path target-path))
  (fs/appendFileSync fd text "utf8")
  (.fsyncSync fs fd)
  (sync-directory! (parent-path target-path))
  path)

(defn sync-locked!
  "Reflush the locked inode and parent, including an uncertain earlier creation."
  [{:lock/keys [fd path target-path]}]
  (.fsyncSync fs fd)
  (sync-directory! (parent-path target-path))
  path)

(defn release-lock!
  "Close the owning descriptor. Kernel file locks are released by close."
  [{:lock/keys [fd target-path]}]
  (swap! locked-paths dissoc target-path)
  (fs/closeSync fd)
  nil)

;; --- segments of a journal ----------------------------------------------------

(defn file-size
  [path]
  (.-size ^js (fs/statSync path)))

(defn utf8-size
  "How many bytes a text takes in a file."
  [text]
  (js/Buffer.byteLength text "utf8"))

(defn- with-read-descriptor
  [path f]
  (refuse-locked-path! path)
  (let [fd (.openSync fs path "r")]
    (try (f fd) (finally (.closeSync fs fd)))))

(defn- read-bytes
  "Up to `length` bytes from `offset`; fewer only at the end of the file."
  [fd offset length]
  (let [buffer (js/Buffer.allocUnsafe length)]
    (loop [filled 0]
      (let [n (if (< filled length)
                (.readSync fs fd buffer filled (- length filled) (+ offset filled))
                0)]
        (if (pos? n)
          (recur (+ filled n))
          (.subarray buffer 0 filled))))))

(defn- decode!
  "Refuses bytes that are not UTF-8, which would otherwise be replaced silently."
  [path offset bytes]
  (try
    (.decode (js/TextDecoder. "utf-8" #js {:fatal true :ignoreBOM true}) bytes)
    (catch :default cause
      (throw (ex-info "File does not contain valid UTF-8"
                      {:path path :offset offset :clio/error :clio.fs/invalid-utf8} cause)))))

(defn read-lines
  "The complete lines that start at byte `offset`, about `size` bytes of them but
   at least one, as {:lines/text :lines/end}; nil if no complete line is left."
  [path offset size]
  (with-read-descriptor
    path
    (fn [fd]
      (loop [size size]
        (let [^js bytes (read-bytes fd offset size)
              end (inc (.lastIndexOf bytes 10))]
          (cond
            (pos? end) {:lines/text (decode! path offset (.subarray bytes 0 end))
                        :lines/end (+ offset end)}
            (< (.-length bytes) size) nil
            :else (recur (* 2 size))))))))

(defn sha256-prefix
  "The hash of the first `length` bytes of a file, or nil if it has fewer."
  [path length]
  (with-read-descriptor
    path
    (fn [fd]
      (let [hash (crypto/createHash "sha256")]
        (loop [offset 0]
          (if (= offset length)
            (.digest hash "hex")
            (let [^js bytes (read-bytes fd offset (min 4194304 (- length offset)))]
              (when (pos? (.-length bytes))
                (.update hash bytes)
                (recur (+ offset (.-length bytes)))))))))))

(defn set-aside-tail!
  "Move what a file has after byte `offset` to a new file `target`, unchanged."
  [path offset target]
  (refuse-locked-path! path)
  (let [fd (.openSync fs path "r+")]
    (try
      (let [^js bytes (read-bytes fd offset (- (file-size path) offset))
            kept (.openSync fs target "wx")]
        (try
          (.writeFileSync fs kept bytes)
          (sync-file! kept target)
          (finally (.closeSync fs kept)))
        (sync-directory! (parent-path target))
        (.ftruncateSync fs fd offset)
        (sync-file! fd path))
      (finally (.closeSync fs fd))))
  target)

(defn- busy-lock?
  [cause]
  (contains? #{"EAGAIN" "EACCES" "EWOULDBLOCK" "EBUSY" "ERROR_LOCK_VIOLATION"} (.-code cause)))

(defn try-writer-lock!
  "Claim `path`, a file that exists only to be locked, for as long as the caller
   likes. Returns nil if another writer has it, in this process or elsewhere.
   Released with release-lock!, or by the kernel when the process ends."
  [path]
  (let [target-path (absolute-path path)
        locked? (try (refuse-locked-path! target-path) false (catch :default _ true))]
    (when-not locked?
      ;; first, so that without the binding no descriptor is left open
      (let [native (load-native-lock-module!)
            fd (.openSync fs target-path "r+")]
        (try
          (if (windows?)
            (.lockFileExSync native fd
                             (bit-or (native-constant "LOCKFILE_EXCLUSIVE_LOCK")
                                     (native-constant "LOCKFILE_FAIL_IMMEDIATELY"))
                             0 0 0xffffffff 0xffffffff)
            (do
              (try
                (.flockSync native fd "exnb")
                (catch :default cause
                  (when-not (unsupported-flock? cause) (throw cause))))
              (.fcntlSync native fd "setlk" (native-constant "F_WRLCK") 0 0)))
          (swap! locked-paths assoc target-path (stat-identity (fs/fstatSync fd #js {:bigint true})))
          {:lock/path path :lock/target-path target-path :lock/fd fd}
          (catch :default cause
            (.closeSync fs fd)
            (when-not (busy-lock? cause) (throw cause))))))))
