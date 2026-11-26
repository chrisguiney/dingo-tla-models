---------------------------- MODULE WalReset ----------------------------
(***************************************************************************)
(* The write-ahead log (WAL) of the IndexerDB's SQLite metadata database:  *)
(* a catch-up writer appends frames, a checkpoint ticker copies them into  *)
(* the database file (PASSIVE) and then tries to reset the log (TRUNCATE), *)
(* and a planner-statistics pass (ANALYZE) holds the write connection for  *)
(* a long time.                                                            *)
(*                                                                         *)
(* The rule the model checks: the WAL stays bounded, that is, it is reset  *)
(* often enough that the frames a writer appends between two ticks are the *)
(* most it ever holds.                                                     *)
(*                                                                         *)
(* Dingo sources (blinklabs-io/dingo, commit 728d1b486):                   *)
(*   [D1] database/plugin/metadata/sqlite/shared_sqlstore.go               *)
(*        checkpointWALWith: PASSIVE first, then TRUNCATE only when PASSIVE *)
(*        reported every frame copied; checkpointBusyTimeout is 0, so a    *)
(*        busy TRUNCATE returns at once and is retried at the next         *)
(*        TRUNCATE tick, two minutes later.                                *)
(*   [D2] the write pool is one connection (SetMaxOpenConns(1), the same   *)
(*        file); every write transaction begins IMMEDIATE and so holds     *)
(*        SQLite's write lock until it ends. The catch-up writer           *)
(*        (internal/indexer/writer.go step) runs one write transaction     *)
(*        after another.                                                   *)
(*   [D3] database/plugin/metadata/sqlstore/planner_stats.go               *)
(*        OptimizePlannerStatsContext: ANALYZE runs on one write           *)
(*        connection for the whole pass; the pass takes minutes.           *)
(*                                                                         *)
(* Reference: SQLite wal.c (sqlite.org/src/file/src/wal.c).                *)
(*   [S1] sqlite3WalCheckpoint: a checkpoint that is not PASSIVE takes     *)
(*        the WAL write lock (walBusyLock WAL_WRITE_LOCK) and, after       *)
(*        copying, waits for every reader that still uses the WAL          *)
(*        (read marks above 0); a busy result leaves the log as it was.    *)
(*   [S2] sqlite3WalBeginWriteTransaction / walRestartLog: the log is      *)
(*        reset by a writer, when a write transaction began on the         *)
(*        database file alone (read mark 0, every frame already copied)    *)
(*        and no reader uses the WAL; otherwise new frames are appended.   *)
(*   [S3] walCheckpoint: frames above the oldest reader's mark are not     *)
(*        copied.                                                          *)
(*                                                                         *)
(* Time is abstracted: a tick fires at least once per TickEvery commits.   *)
(* One write connection is a Go-level lock; the model names its holder.    *)
(*                                                                         *)
(* Symbols are read as in specs/hello/Hello.tla.                           *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS
    Mode,         \* "Dingo" or "Fixed"
    Saturated,    \* TRUE: the writer begins its next transaction in the same
                  \* step it commits the last, as the catch-up writer does
    TickEvery,    \* commits between two ticks, at most
    AnalyzeRuns,  \* planner-statistics passes in the behaviour
    Reader        \* TRUE: one reader holds a snapshot that never ends

\* In English: Dingo's tick tries TRUNCATE against whatever the writer and
\* analyze are doing; Fixed's tick first queues for the write connection, so
\* the writer cannot begin another transaction ahead of it.
ASSUME /\ Mode \in {"Dingo", "Fixed"}
       /\ Saturated \in BOOLEAN /\ Reader \in BOOLEAN
       /\ TickEvery \in Nat /\ AnalyzeRuns \in Nat

VARIABLES
    wal,        \* frames in the WAL
    backfill,   \* frames already copied into the database file
    conn,       \* holder of the write connection: "free", "writer",
                \* "analyze" or "ckpt"
    wm0,        \* the writer's transaction began on the database file alone
    waiting,    \* the tick has queued for the write connection
    phase,      \* "idle", or "trunc": PASSIVE ran, TRUNCATE has not
    since,      \* commits since the last tick finished
    runs,       \* ANALYZE passes started
    rmark       \* the reader's snapshot, a frame count; 0 when none holds one

vars == <<wal, backfill, conn, wm0, waiting, phase, since, runs, rmark>>

\* Literally: "The WAL never holds more than TickEvery commits, the one
\*   commit a queued tick waits out, and one frame per analyze pass."
MaxWal == TickEvery + 1 + AnalyzeRuns

TypeOK ==
    /\ wal \in Nat /\ backfill \in Nat /\ backfill <= wal
    /\ conn \in {"free", "writer", "analyze", "ckpt"}
    /\ wm0 \in BOOLEAN /\ waiting \in BOOLEAN
    /\ phase \in {"idle", "trunc"}
    /\ since \in Nat /\ runs \in Nat /\ rmark \in Nat

\* In English: the rule. Violated when the log keeps frames no tick has been
\* able to reset.
WalBounded == wal <= MaxWal

\* In English: a write transaction is open, so SQLite's write lock is held.
WriteLocked == conn \in {"writer", "analyze"}

\* In English: a reader uses the WAL when its snapshot is above 0.
ReaderOnWal == rmark > 0

Init ==
    /\ wal = 0 /\ backfill = 0 /\ conn = "free" /\ wm0 = TRUE
    /\ waiting = FALSE /\ phase = "idle" /\ since = 0 /\ runs = 0
    /\ rmark = 0

\* In English: the reader takes a snapshot of the WAL as it stands and
\* never lets go (only when the config asks for one).
ReaderBegin ==
    /\ Reader /\ rmark = 0 /\ wal > 0
    /\ rmark' = wal
    /\ UNCHANGED <<wal, backfill, conn, wm0, waiting, phase, since, runs>>

\* In English: the writer takes the write connection (not while the tick is
\* queued for it, in Fixed: the pool serves waiters in order). It began on
\* the database file alone if every frame was already copied [S2].
WriterBegin ==
    /\ conn = "free" /\ since < TickEvery /\ ~(Mode = "Fixed" /\ waiting)
    /\ conn' = "writer"
    /\ wm0' = (backfill = wal /\ rmark = 0)
    /\ UNCHANGED <<wal, backfill, waiting, phase, since, runs, rmark>>

\* In English: the writer commits one frame. If it began on the database
\* file alone and everything is still copied, the log restarts first [S2].
\* A saturated writer holds the connection into its next transaction unless
\* the tick is queued for it (Fixed). Within TickEvery commits a tick has
\* fired: past that the writer waits for the tick, except to hand the
\* connection to a tick already queued for it.
WriterCommit ==
    /\ conn = "writer"
    /\ (since < TickEvery \/ (Mode = "Fixed" /\ waiting))
    /\ IF wm0 /\ backfill = wal /\ rmark = 0
          THEN /\ wal' = 1 /\ backfill' = 0
          ELSE /\ wal' = wal + 1 /\ backfill' = backfill
    /\ since' = since + 1
    /\ IF Saturated /\ ~(Mode = "Fixed" /\ waiting)
          THEN /\ conn' = "writer"
               /\ wm0' = FALSE
          ELSE /\ conn' = "free" /\ wm0' = wm0
    /\ UNCHANGED <<waiting, phase, runs, rmark>>

\* In English: a planner-statistics pass takes the write connection and its
\* write lock for a long stretch [D3].
AnalyzeBegin ==
    /\ conn = "free" /\ runs < AnalyzeRuns /\ ~(Mode = "Fixed" /\ waiting)
    /\ conn' = "analyze" /\ runs' = runs + 1
    /\ UNCHANGED <<wal, backfill, wm0, waiting, phase, since, rmark>>

\* In English: the pass ends, having written its statistics (one frame).
AnalyzeEnd ==
    /\ conn = "analyze"
    /\ conn' = "free" /\ wal' = wal + 1
    /\ UNCHANGED <<backfill, wm0, waiting, phase, since, runs, rmark>>

\* In English: PASSIVE copies every committed frame the oldest reader does
\* not still need [S3]; it takes no lock.
TickPassive ==
    /\ phase = "idle"
    /\ backfill' = IF ReaderOnWal
                      THEN (IF rmark < wal THEN rmark ELSE wal)
                      ELSE wal
    /\ phase' = "trunc"
    /\ UNCHANGED <<wal, conn, wm0, waiting, since, runs, rmark>>

\* In English (Dingo): TRUNCATE with a busy timeout of 0 succeeds only at an
\* instant when no write transaction is open and no reader uses the WAL
\* [S1]; otherwise it returns busy and the log stays as it was. Either way
\* the tick is over.
TickTruncateDingo ==
    /\ Mode = "Dingo" /\ phase = "trunc"
    /\ IF ~WriteLocked /\ ~ReaderOnWal
          THEN wal' = 0 /\ backfill' = 0
          ELSE wal' = wal /\ backfill' = backfill
    /\ phase' = "idle" /\ since' = 0
    /\ UNCHANGED <<conn, wm0, waiting, runs, rmark>>

\* In English (Fixed): the tick queues for the write connection.
TickQueue ==
    /\ Mode = "Fixed" /\ phase = "trunc" /\ ~waiting
    /\ waiting' = TRUE
    /\ UNCHANGED <<wal, backfill, conn, wm0, phase, since, runs, rmark>>

\* In English (Fixed): the connection is free, so the tick takes it; no
\* transaction can be open on it.
TickGrant ==
    /\ waiting /\ conn = "free"
    /\ conn' = "ckpt"
    /\ UNCHANGED <<wal, backfill, wm0, waiting, phase, since, runs, rmark>>

\* In English (Fixed): TRUNCATE on its own connection, while the tick holds
\* the write connection: it fails only if a reader uses the WAL. The tick
\* then lets the connection go.
TickTruncateFixed ==
    /\ conn = "ckpt"
    /\ IF ~ReaderOnWal
          THEN wal' = 0 /\ backfill' = 0
          ELSE wal' = wal /\ backfill' = backfill
    /\ conn' = "free" /\ waiting' = FALSE
    /\ phase' = "idle" /\ since' = 0
    /\ UNCHANGED <<wm0, runs, rmark>>

\* In English: keeps TLC's search finite once the rule is broken.
WalCap == wal <= MaxWal + 1

Next ==
    \/ ReaderBegin \/ WriterBegin \/ WriterCommit
    \/ AnalyzeBegin \/ AnalyzeEnd
    \/ TickPassive \/ TickTruncateDingo \/ TickQueue \/ TickGrant
    \/ TickTruncateFixed

Spec == Init /\ [][Next]_vars

=========================================================================
