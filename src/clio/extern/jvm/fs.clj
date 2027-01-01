(ns clio.extern.jvm.fs
  (:refer-clojure :exclude [exists?])
  (:import [java.nio ByteBuffer]
           [java.nio.channels FileChannel FileLock OverlappingFileLockException]
           [java.nio.charset CharacterCodingException StandardCharsets]
           [java.nio.file CopyOption Files LinkOption NoSuchFileException OpenOption Path Paths
            StandardCopyOption StandardOpenOption]
           [java.nio.file.attribute BasicFileAttributes FileAttribute]
           [java.security MessageDigest]
           [java.util HexFormat UUID]
           [java.util.concurrent.locks ReentrantLock]))

(def ^:private ^"[Ljava.nio.file.LinkOption;" no-links (make-array LinkOption 0))
(def ^:private no-attributes (make-array FileAttribute 0))
(def ^:private ^ReentrantLock process-guard (ReentrantLock. true))
(def ^:private active-locks (atom {}))

(defn- nio-path ^Path [path]
  (Paths/get ^String path (make-array String 0)))

(defn absolute-path
  "Resolve the existing target through the filesystem, preserving link/.. semantics."
  [path]
  (str (.toRealPath (nio-path path) no-links)))

(defn missing-path-error? [cause]
  (instance? NoSuchFileException cause))

(defn- file-key
  [path]
  (let [p (nio-path path)
        ^BasicFileAttributes attrs (Files/readAttributes p BasicFileAttributes no-links)]
    (when-not (.isRegularFile attrs)
      (throw (ex-info "Ledger path is not a regular file"
                      {:path path :clio/error :clio.fs/not-regular-file})))
    ;; A path fallback cannot distinguish hard links. Closing a second alias
    ;; descriptor after an overlapping-lock error would drop the first POSIX
    ;; lock, so an opaque/missing identity must fail closed here.
    (or (.fileKey attrs)
        (throw (ex-info "Filesystem does not expose a stable file identity"
                        {:path path :clio/error :clio.fs/unsupported-file-identity})))))

(defn- with-process-guard
  [f]
  (.lock process-guard)
  (try (f) (finally (.unlock process-guard))))

(defn- refuse-locked-path!
  [path]
  (let [key (file-key path)]
    (when (some #(= key (:file/key %)) (vals @active-locks))
      (throw (ex-info "Path is locked by this process; use the owning descriptor"
                      {:path path :clio/error :clio.fs/locked-path-read})))))

(defn exists? [path]
  (Files/exists (nio-path path) no-links))

(defn require-directory-sync-support!
  "Refuse, without forcing anything, when `path` is not on the supported Linux
   default POSIX filesystem. Directory FileChannels are not portable Java.
   Returns the absolute directory path."
  [path]
  (let [directory (.toAbsolutePath (nio-path path))
        filesystem (.getFileSystem directory)]
    (when-not (and (= "Linux" (System/getProperty "os.name"))
                   (= "file" (.getScheme (.provider filesystem)))
                   (.contains (.supportedFileAttributeViews filesystem) "posix"))
      (throw (ex-info "JVM directory durability is unsupported on this filesystem"
                      {:path path :clio/error :clio.fs/directory-sync-unavailable})))
    directory))

(defn sync-directory!
  "Force directory entries on the supported Linux default POSIX filesystem.

   Directory FileChannels are not portable Java. Refuse other implementations
   and surface open/force failures instead of acknowledging weaker durability."
  [path]
  (let [directory (require-directory-sync-support! path)]
    (try
      (with-open [channel (FileChannel/open directory
                                            (into-array OpenOption [StandardOpenOption/READ]))]
        (.force channel true))
      (catch Exception cause
        (throw (ex-info "JVM directory synchronization failed"
                        {:path path :clio/error :clio.fs/directory-sync-unavailable} cause)))))
  path)

(defn- parent-path [path]
  (str (.getParent (.toAbsolutePath (nio-path path)))))

(defn ensure-dir! [path]
  (let [ancestry (loop [directory (.normalize (.toAbsolutePath (nio-path path))) result []]
                  (if (nil? directory)
                    result
                    (recur (.getParent directory) (conj result (str directory)))))]
    (Files/createDirectories (nio-path path) no-attributes)
    ;; An earlier mkdir may have succeeded before its parent force failed.
    ;; Existing paths therefore need the same durability check on retry.
    (doseq [directory ancestry]
      (sync-directory! directory)))
  path)

(defn force-file!
  "Force an owning file descriptor before acknowledging durable file content."
  [^FileChannel channel]
  (.force channel true))

(defn create-exclusive! [path]
  (with-open [channel (FileChannel/open (nio-path path)
                                      (into-array OpenOption [StandardOpenOption/CREATE_NEW
                                                              StandardOpenOption/WRITE]))]
    (force-file! channel))
  (sync-directory! (parent-path path))
  path)

(defn read-text
  "Path reads cannot close an alias descriptor and silently drop a POSIX lock."
  [path]
  (with-process-guard
    #(do (refuse-locked-path! path)
         (Files/readString (nio-path path) StandardCharsets/UTF_8))))

(defn- write-buffer!
  [^FileChannel channel text]
  (let [buffer (ByteBuffer/wrap (.getBytes ^String text StandardCharsets/UTF_8))]
    (while (.hasRemaining buffer) (.write channel buffer))
    (force-file! channel)))

(defn write-text! [path text]
  (with-process-guard
    #(do
       (when (exists? path) (refuse-locked-path! path))
       (with-open [channel (FileChannel/open
                            (nio-path path)
                            (into-array OpenOption
                                        [StandardOpenOption/CREATE
                                         StandardOpenOption/WRITE
                                         StandardOpenOption/TRUNCATE_EXISTING]))]
         (write-buffer! channel text))
       (sync-directory! (parent-path path))))
  path)

(defn rename! [from to]
  (let [parents (distinct [(parent-path from) (parent-path to)])]
    ;; Check support before changing the namespace, then force both affected
    ;; parents after the atomic move. Post-move failure remains a failed write.
    (doseq [directory parents] (sync-directory! directory))
    (Files/move (nio-path from) (nio-path to)
                (into-array CopyOption [StandardCopyOption/ATOMIC_MOVE
                                        StandardCopyOption/REPLACE_EXISTING]))
    (doseq [directory parents] (sync-directory! directory)))
  to)

(defn hard-link! [from to]
  (Files/createLink (nio-path to) (nio-path from))
  to)

(defn delete-if-exists! [path]
  (Files/deleteIfExists (nio-path path))
  path)

(defn remove-tree! [path]
  (when (exists? path)
    (with-open [paths (Files/walk (nio-path path)
                                 (make-array java.nio.file.FileVisitOption 0))]
      (doseq [p (reverse (sort-by #(.getNameCount ^Path %)
                                 (iterator-seq (.iterator paths))))]
        (Files/deleteIfExists p))))
  path)

(defn list-files [path]
  (if (exists? path)
    (with-open [paths (Files/list (nio-path path))]
      (mapv #(str (.getFileName ^Path %)) (iterator-seq (.iterator paths))))
    []))

(defn- acquire-lock-mode!
  [path read-only?]
  (.lock process-guard)
  (try
    ;; Resolve before opening so a later symlink retarget cannot redirect the
    ;; parent fence away from the inode held by this channel.
    (let [target-path (absolute-path path)
          _ (refuse-locked-path! target-path)
          key (file-key target-path)
          channel (FileChannel/open (nio-path target-path)
                                    (into-array OpenOption
                                                (if read-only? [StandardOpenOption/READ]
                                                    [StandardOpenOption/READ StandardOpenOption/WRITE])))]
      (try
        (let [lock (.lock channel 0 Long/MAX_VALUE (boolean read-only?))
              token (str (UUID/randomUUID))]
          (swap! active-locks assoc token
                 {:channel channel :file-lock lock :file/key key
                  :path path :target-path target-path})
          {:lock/id token :lock/path path})
        (catch Throwable cause
          (.close channel)
          (throw cause))))
    (catch Throwable cause
      (.unlock process-guard)
      (throw cause))))

(defn acquire-lock!
  "Lock an existing ledger inode using FileChannel's exclusive whole-file lock.

   JVM FileChannel uses POSIX record locking on Unix and interoperates with
   Clio's Node fcntl lock. A process guard serializes acquisition before opening
   any second descriptor: closing even a failed overlapping channel could drop
   the process's existing POSIX lock. This deliberately serializes local JVM
   ledger operations; separate processes still coordinate per inode in the OS.
   The returned Clojure token carries no host channel or lock object."
  [path]
  (acquire-lock-mode! path false))

(defn acquire-read-lock!
  "Hold a shared whole-file lock using a genuinely read-only FileChannel.

   Shared readers conflict with Clio's exclusive POSIX writers. They retain the
   same local inode guard and release path, and cannot create or append files."
  [path]
  (acquire-lock-mode! path true))

(defn- lock-entry [token]
  (or (get @active-locks (:lock/id token))
      (throw (ex-info "Ledger lock token is not active"
                      {:clio/error :clio.fs/inactive-lock}))))

(defn read-locked-text
  "Read only through the descriptor that owns the inode lock."
  [token]
  (let [{:keys [^FileChannel channel]} (lock-entry token)
        size (.size channel)]
    (when (> size Integer/MAX_VALUE)
      (throw (ex-info "Ledger exceeds the in-memory reader limit"
                      {:clio/error :clio.fs/ledger-too-large :bytes size})))
    (.position channel 0)
    (let [buffer (ByteBuffer/allocate (int size))]
      (loop []
        (when (and (.hasRemaining buffer) (not= -1 (.read channel buffer)))
          (recur)))
      (.flip buffer)
      (str (.decode (.newDecoder StandardCharsets/UTF_8) buffer)))))

(defn append-locked-text!
  "Append and force the owning inode, then its directory entry, before acknowledgment."
  [token text]
  (let [{:keys [^FileChannel channel path target-path]} (lock-entry token)]
    ;; Refuse an unsupported host before the event becomes visible, as rename!
    ;; checks before moving, so the append fails without writing an event that
    ;; every retry would then report as failed. Transient force failures after
    ;; the write keep the uncertain-write retry semantics.
    (require-directory-sync-support! (parent-path target-path))
    (.position channel (.size channel))
    (write-buffer! channel text)
    (sync-directory! (parent-path target-path))
    path))

(defn sync-locked!
  "Reflush the locked inode and parent, including an uncertain earlier creation."
  [token]
  (let [{:keys [channel path target-path]} (lock-entry token)]
    (force-file! channel)
    (sync-directory! (parent-path target-path))
    path))

(defn release-lock!
  [token]
  (let [{:keys [^FileChannel channel ^FileLock file-lock writer?]} (lock-entry token)]
    (try
      (.release file-lock)
      (finally
        (try (.close channel)
             (finally
               (swap! active-locks dissoc (:lock/id token))
               ;; a writer lock outlives the call that took it, so it holds no guard
               (when-not writer? (.unlock process-guard)))))))
  nil)

;; --- segments of a journal ----------------------------------------------------

(defn file-size
  [path]
  (Files/size (nio-path path)))

(defn utf8-size
  "How many bytes a text takes in a file."
  [text]
  (alength (.getBytes ^String text StandardCharsets/UTF_8)))

(defn- with-read-channel
  [path f]
  (with-process-guard
    #(do (refuse-locked-path! path)
         (with-open [channel (FileChannel/open
                              (nio-path path)
                              (into-array OpenOption [StandardOpenOption/READ]))]
           (f channel)))))

(defn- read-bytes
  "Up to `length` bytes from `offset`; fewer only at the end of the file."
  ^bytes [^FileChannel channel offset length]
  (let [buffer (ByteBuffer/allocate (int length))]
    (loop [position (long offset)]
      (when (.hasRemaining buffer)
        (let [n (.read channel buffer position)]
          (when (pos? n) (recur (+ position n))))))
    (java.util.Arrays/copyOf (.array buffer) (.position buffer))))

(defn- decode!
  "Refuses bytes that are not UTF-8, which would otherwise be replaced silently."
  [path offset ^bytes bytes length]
  (try
    (str (.decode (.newDecoder StandardCharsets/UTF_8)
                  (ByteBuffer/wrap bytes 0 (int length))))
    (catch CharacterCodingException cause
      (throw (ex-info "File does not contain valid UTF-8"
                      {:path path :offset offset :clio/error :clio.fs/invalid-utf8} cause)))))

(defn read-lines
  "The complete lines that start at byte `offset`, about `size` bytes of them but
   at least one, as {:lines/text :lines/end}; nil if no complete line is left."
  [path offset size]
  (with-read-channel
    path
    (fn [channel]
      (loop [size size]
        (let [bytes (read-bytes channel offset size)
              end (loop [i (dec (alength bytes))]
                    (cond (neg? i) 0
                          (= 10 (aget bytes i)) (inc i)
                          :else (recur (dec i))))]
          (cond
            (pos? end) {:lines/text (decode! path offset bytes end)
                        :lines/end (+ offset end)}
            (< (alength bytes) size) nil
            :else (recur (* 2 size))))))))

(defn sha256-prefix
  "The hash of the first `length` bytes of a file, or nil if it has fewer."
  [path length]
  (with-read-channel
    path
    (fn [channel]
      (let [digest (MessageDigest/getInstance "SHA-256")]
        (loop [offset 0]
          (if (= offset length)
            (.formatHex (HexFormat/of) (.digest digest))
            (let [bytes (read-bytes channel offset (min 4194304 (- length offset)))]
              (when (pos? (alength bytes))
                (.update digest bytes)
                (recur (+ offset (alength bytes)))))))))))

(defn set-aside-tail!
  "Move what a file has after byte `offset` to a new file `target`, unchanged."
  [path offset target]
  (with-process-guard
    #(do
       (refuse-locked-path! path)
       (with-open [channel (FileChannel/open
                            (nio-path path)
                            (into-array OpenOption [StandardOpenOption/READ
                                                    StandardOpenOption/WRITE]))]
         (let [buffer (ByteBuffer/wrap
                       (read-bytes channel offset (- (.size channel) offset)))]
           (with-open [kept (FileChannel/open
                             (nio-path target)
                             (into-array OpenOption [StandardOpenOption/CREATE_NEW
                                                     StandardOpenOption/WRITE]))]
             (while (.hasRemaining buffer) (.write kept buffer))
             (force-file! kept)))
         (sync-directory! (parent-path target))
         (.truncate channel offset)
         (force-file! channel))))
  target)

(defn try-writer-lock!
  "Claim `path`, a file that exists only to be locked, for as long as the caller
   likes. Returns nil if another writer has it, in this process or elsewhere.
   Released with release-lock!, or by the kernel when the process ends."
  [path]
  (with-process-guard
    #(let [target-path (absolute-path path)
           key (file-key target-path)]
       ;; never open a second descriptor: closing it would drop the first's lock
       (when-not (some (fn [entry] (= key (:file/key entry))) (vals @active-locks))
         (let [channel (FileChannel/open
                        (nio-path target-path)
                        (into-array OpenOption [StandardOpenOption/READ
                                                StandardOpenOption/WRITE]))
               lock (try (.tryLock channel 0 Long/MAX_VALUE false)
                         (catch OverlappingFileLockException _ nil)
                         (catch Throwable cause (.close channel) (throw cause)))]
           (if lock
             (let [token (str (UUID/randomUUID))]
               (swap! active-locks assoc token
                      {:channel channel :file-lock lock :file/key key :writer? true
                       :path path :target-path target-path})
               {:lock/id token :lock/path path})
             (do (.close channel) nil)))))))
