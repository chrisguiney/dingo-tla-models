#!/usr/bin/env python3
"""Export TLC behaviours of a spec as JSON traces for model-driven tests.

Two modes, both run TLC through bin/tlc:

  simulate CFG --num N [--depth D] [--seed S] --out DIR
      random behaviours of a passing config (TLC -simulate), one JSON file
      per behaviour, stutter steps removed.

  counterexample CFG --out DIR
      the error trace of a config that must fail (a *Bug.cfg), as one JSON
      file, with the failing step marked (divergeAt) and the violated
      property named.

  project SRC --out DST
      a slim copy of every trace under SRC (for example corpus/tip), written
      under DST/<directory name>/<same file name>, for a consumer that
      replays the traces against Go code and compares a few variables. The
      format is described in corpus/tip-replay/README.md; the code is
      project_leaf and project_write below.

Each JSON file is:

  {"spec": module name, "config": config file name, "specHash": sha256 of
   the module and every module it EXTENDS from the same directory,
   "kind": "simulation" | "counterexample", "violated": property or null,
   "divergeAt": index of the failing step or null,
   "steps": [{"i": 0, "action": {...}, "state": {...}}, ...]}

"action" is the spec's act variable: {"input": ...} for a coordinator
input, {"perform": ...} for an effect the shell performed, {"shell": ...}
or {"env": ...} for the rest. "state" holds every variable. TLA+ values
map to JSON as: records and string-keyed functions to objects, sequences
and tuples to arrays, sets to sorted arrays, model values to strings,
functions over model values ("c1 :> v @@ ...") to objects.

Vocabulary of the ledgerstate-leaf and ledgerstate-write specs. Inputs are
named after the Go coordinator's methods (ledger/internal/tip/internal/state,
machine.go); a tuple lists the fields of the "input" object after "op":

  specs/ledgerstate-leaf (LedgerLeaf, Fold = "refuse" or "park"):
    Begin(writer)           Publish(writer, gen)    PublishDone(writer)
    Finish(writer)          Pin(by, gen)            Unpin(by, gen)
    Publish asks for gen = the published generation + 1. Pin is also the
    input of a parked request that wakes and asks again; a refused Pin
    changes no coordinator state. "by" names the session or pinner.
  specs/ledgerstate-write (LedgerWrite, Mode = "target", Plan = "machine"):
    Request(by, level, kind)   Leave(by, levels)   Abandon(by, level)
    Committing(by)  StepsStarted(by)  StepsDone(by)  Seal(by)  Close(by)
    level is "Boundary" or "Write", levels a list of them (write first),
    kind a turns.Kind name (Chunk, Rollover, PeerRewind, IteratorRollback,
    Reconcile, AppliedRollback, RecoveryRewind, ForkSwitch, Close). Every
    Request carries its kind; under the ParentRule feature a rollback's write
    Request also carries "within": the requester's own name, the holder of the
    boundary ticket it names (turns RequestWithin; the model requires the
    requester to hold that boundary). A Request the coordinator refuses
    carries "refused": "Sealed" (a ForkSwitch at Boundary after Seal: turns
    ErrSealed) or "refused": "Closed" (any top-level Request after Close:
    turns ErrClosed, Q24); it creates no ticket, changes no turn, and the
    process ends. Close is the closer's one input under the Close feature:
    it takes no turn and refuses every queued top-level ticket (their
    processes end in the same step, with no input of their own).
    "by" is the model's goroutine
    (apply, peer, recov, closer); a ticket is the pair (by, level). A turn
    is granted as an effect of Request or Leave, so the grant step is
    {"shell": "Granted", "by", "level"}, not an input, except under
    FuseTurn, where the free turn's Request is the grant. Seal is the step
    where the closer holds the boundary and stores the flag. StepsDone is
    the last post-commit step of the holder's transaction; an earlier step
    is {"perform": "PostCommitStep", "by", "n"}. The write spec has no pins,
    transition count or publication counter (the fence is a lock), so
    Pin, Unpin, Begin, Finish, Publish and PublishDone are not inputs of
    its traces and its "gen" does not follow the coordinator's (it moves at
    the first publish step, the coordinator's at PublishDone): compare only
    the turn state (stage and the queue) of a write trace.
    Every other step is {"shell": action name, "by": goroutine}, or
    {"env": "BlockArrives" | "ChainEnds"}; step 0 is {"init": true}.
  specs/ledgerstate-write/TruncateCallbacks has no coordinator: its steps
    are {"perform": "Open" | "Commit" | "Callback" (with "cb") | "Finish"},
    {"shell": "LaneTake" | "Scan" | "Store", "by"} and {"env": "ReadStart" |
    "ReadEnd"}.

Usage: scripts/model-traces.py simulate specs/ledgerstate-net/X.cfg \
           --num 20 --depth 60 --seed 1 --out corpus/blockfetch
"""
import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TLC = os.path.join(ROOT, "bin", "tlc")


class Parser:
    """Recursive-descent parser for the TLA+ values TLC prints."""

    TOKEN = re.compile(r'\s*(<<|>>|\|->|:>|@@|"(?:[^"\\]|\\.)*"|-?\d+|[A-Za-z_][A-Za-z0-9_]*|[\[\]{}(),])')

    def __init__(self, text):
        self.toks = self.TOKEN.findall(text)
        self.i = 0

    def peek(self):
        return self.toks[self.i] if self.i < len(self.toks) else None

    def take(self, want=None):
        t = self.toks[self.i]
        if want is not None and t != want:
            raise ValueError(f"expected {want!r}, got {t!r} at token {self.i}")
        self.i += 1
        return t

    def value(self):
        t = self.peek()
        if t == "[":
            return self.record()
        if t == "<<":
            return self.seq("<<", ">>")
        if t == "{":
            return sorted(self.seq("{", "}"), key=lambda v: json.dumps(v, sort_keys=True))
        if t == "(":
            return self.func()
        self.take()
        if t.startswith('"'):
            return json.loads(t)
        if re.fullmatch(r"-?\d+", t):
            return int(t)
        if t in ("TRUE", "FALSE"):
            return t == "TRUE"
        return t  # a model value

    def seq(self, open_, close):
        self.take(open_)
        out = []
        while self.peek() != close:
            out.append(self.value())
            if self.peek() == ",":
                self.take(",")
        self.take(close)
        return out

    def record(self):
        self.take("[")
        out = {}
        while self.peek() != "]":
            k = self.take()
            self.take("|->")
            out[k] = self.value()
            if self.peek() == ",":
                self.take(",")
        self.take("]")
        return out

    def func(self):
        self.take("(")
        out = {}
        while self.peek() != ")":
            k = self.value()
            self.take(":>")
            out[str(k)] = self.value()
            if self.peek() == "@@":
                self.take("@@")
        self.take(")")
        return out


def parse_state(lines):
    """Parse '/\\ var = value' lines into a dict."""
    text = "\n".join(lines)
    parts = re.split(r"^/\\ (\w+) = ", text, flags=re.M)
    state = {}
    for name, body in zip(parts[1::2], parts[2::2]):
        state[name] = Parser(body).value()
    return state


def spec_of(cfg):
    with open(cfg) as f:
        m = re.search(r"^\\\* *SPEC: *(\S+)", f.read(), re.M)
    if not m:
        sys.exit(f"{cfg}: no '\\* SPEC:' line")
    return os.path.join(os.path.dirname(cfg), m.group(1))


def spec_hash(tla):
    h = hashlib.sha256()
    seen, todo = set(), [tla]
    while todo:
        p = todo.pop()
        if p in seen or not os.path.exists(p):
            continue
        seen.add(p)
        text = open(p, "rb").read()
        h.update(os.path.basename(p).encode() + b"\0" + text)
        m = re.search(rb"^EXTENDS (.*)$", text, re.M)
        if m:
            for mod in m.group(1).decode().split(","):
                todo.append(os.path.join(os.path.dirname(p), mod.strip() + ".tla"))
    return h.hexdigest()


def doc(cfg, tla, kind, states, actions, violated=None, diverge=None):
    steps = []
    for i, st in enumerate(states):
        act = st.get("act")
        steps.append({"i": i, "action": act, "state": st})
    return {"spec": os.path.basename(tla)[:-4], "config": os.path.basename(cfg),
            "specHash": spec_hash(tla), "kind": kind, "violated": violated,
            "divergeAt": diverge, "steps": steps}


def trim(states):
    """Drop stutter steps: a state equal to the one before it."""
    out = states[:1]
    for st in states[1:]:
        if st != out[-1]:
            out.append(st)
    return out


def run_tlc(args, cwd):
    p = subprocess.run([TLC] + args, cwd=cwd, capture_output=True, text=True)
    return p.returncode, p.stdout + p.stderr


def simulate(a):
    tla = spec_of(a.cfg)
    os.makedirs(a.out, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=a.tmp) as tmp:
        prefix = os.path.join(tmp, "tr")
        rc, out = run_tlc(["-simulate", f"file={prefix},num={a.num}", "-depth", str(a.depth),
                           "-seed", str(a.seed), "-workers", str(a.workers), "-metadir",
                           os.path.join(tmp, "states"), "-config", os.path.basename(a.cfg),
                           os.path.basename(tla)], os.path.dirname(os.path.abspath(a.cfg)))
        if rc != 0:
            sys.exit(f"TLC failed ({rc}):\n{out[-2000:]}")
        files = sorted((f for f in os.listdir(tmp) if f.startswith("tr_")),
                       key=lambda f: [int(x) for x in f.split("_")[1:]])
        stem = os.path.basename(a.cfg)[:-4]
        for n, f in enumerate(files[:a.num]):
            text = open(os.path.join(tmp, f)).read()
            blocks = re.split(r"^STATE_\d+ ==\s*$", text, flags=re.M)[1:]
            states = [parse_state([l for l in b.splitlines()
                                   if l.strip() and not l.startswith("=")]) for b in blocks]
            states = trim(states)
            d = doc(a.cfg, tla, "simulation", states, None)
            d["seed"] = a.seed
            with open(os.path.join(a.out, f"{stem}.sim{n:03d}.json"), "w") as w:
                json.dump(d, w, indent=1, sort_keys=True)
        print(f"{stem}: {min(len(files), a.num)} traces")


def counterexample(a):
    tla = spec_of(a.cfg)
    os.makedirs(a.out, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=a.tmp) as tmp:
        rc, out = run_tlc(["-workers", str(a.workers), "-metadir", os.path.join(tmp, "states"),
                           "-config", os.path.basename(a.cfg), os.path.basename(tla)],
                          os.path.dirname(os.path.abspath(a.cfg)))
    m = re.search(r"Invariant (\w+) is violated|Temporal properties were violated|"
                  r"Action property (\w+)|Deadlock reached", out)
    if not m:
        sys.exit(f"{a.cfg}: no violation reported (rc {rc}):\n{out[-2000:]}")
    violated = m.group(1) or m.group(2) or m.group(0)
    body = out[m.end():]
    chunks = re.split(r"^State \d+: .*$", body, flags=re.M)[1:]
    states = []
    for c in chunks:
        lines = []
        for l in c.splitlines():
            if not l.strip() or re.match(r"^(\d+ states generated|The number|Finished|Error|"
                                         r"Progress|The depth|Back to state|Stuttering)", l):
                if lines and not l.strip():
                    continue
                if not l.strip():
                    continue
                break
            lines.append(l)
        st = parse_state(lines)
        if st:  # "State N: Stuttering" ends a liveness trace and has no variables
            states.append(st)
    stem = os.path.basename(a.cfg)[:-4]
    d = doc(a.cfg, tla, "counterexample", states, None, violated, len(states) - 1)
    with open(os.path.join(a.out, f"{stem}.cex.json"), "w") as w:
        json.dump(d, w, indent=1, sort_keys=True)
    print(f"{stem}: {violated} at step {len(states) - 1}")


def compact(path, d):
    with open(path, "w") as w:
        json.dump(d, w, separators=(",", ":"), sort_keys=True)


def has_input(d):
    return any("input" in (s["action"] or {}) for s in d["steps"])


LEAF_VARS = ("trans", "gen", "pins", "pub", "queue")
SEALED_PCS = ("c_held", "c_sealed", "c_wait", "done")


def project_leaf(d):
    """Keep the variables the coordinator's View answers for."""
    return [{k: s["state"][k] for k in LEAF_VARS} for s in d["steps"]]


def project_write(d):
    """The turns view of each step: who holds each level and as which kind,
    how many wait, the write turn's stage (View.Stage: none, entered, committing, stepping, stepped),
    whether Close has sealed, and whether the grants a Request
    or Leave causes have been made (settled)."""
    kinds = {}  # (process, level) -> kind of its latest Request
    # Only a config with Seal or Close in its mutations refuses at the
    # closer's c_held step (the Close configs are the LedgerWriteMachineClose*
    # ones; SubmitIgnoresCloseBug is not one); in the others the closer's pc
    # still reaches c_wait and done, which are not a refusal. Under Close the closer
    # reaches c_held by the Close input (it takes no turn); "sealed" keeps
    # its name and means the coordinator's refusal is in force
    # (View.Turns.Sealed today, Closed after the Q24 change).
    seal_cfg = ("Seal" in d["config"]
                or d["config"].startswith("LedgerWriteMachineClose"))
    out = []
    for s in d["steps"]:
        inp = (s["action"] or {}).get("input")
        if inp and inp.get("op") == "Request" and "refused" not in inp:
            kinds[(inp["by"], inp["level"])] = inp["kind"]
        st = s["state"]
        owner, waitq = st["owner"], st["waitq"]
        t = {}
        for key, lock, lv in (("b", "rbm", "b"), ("w", "tem", "w")):
            who = owner[lock]
            name = "Boundary" if lv == "b" else "Write"
            t[key] = None if who == "none" else [who, kinds.get((who, name))]
        t["waiting"] = [sum(1 for k in waitq if k["lv"] == lv) for lv in ("b", "w")]
        t["stage"] = st["stage"]
        t["sealed"] = seal_cfg and st["pc"]["closer"] in SEALED_PCS
        t["settled"] = not any(t[k] is None and t["waiting"][i] > 0
                               for i, k in enumerate(("b", "w")))
        out.append(t)
    return out


def project(a):
    projectors = {"LedgerLeaf": project_leaf, "LedgerWrite": project_write}
    dropped, dupes, written = [], 0, 0
    for sub in sorted(os.listdir(a.src)):
        sdir = os.path.join(a.src, sub)
        if not os.path.isdir(sdir):
            continue
        odir = os.path.join(a.out, sub)
        os.makedirs(odir, exist_ok=True)
        seen = set()
        for name in sorted(os.listdir(sdir)):
            if not name.endswith(".json"):
                continue
            d = json.load(open(os.path.join(sdir, name)))
            fn = projectors.get(d["spec"])
            if fn is None or not has_input(d):
                dropped.append(os.path.join(sub, name))
                continue
            acts = json.dumps([s["action"] for s in d["steps"]], sort_keys=True)
            if d["kind"] == "simulation":
                if (d["config"], acts) in seen:
                    dupes += 1
                    continue
                seen.add((d["config"], acts))
            proj = fn(d)
            slim = {k: d[k] for k in d if k != "steps"}
            slim["steps"] = [{"i": s["i"], "action": s["action"], "state": p}
                             for s, p in zip(d["steps"], proj)]
            compact(os.path.join(odir, name), slim)
            written += 1
    print(f"projected {written} traces, dropped {len(dropped)} with no coordinator "
          f"input, skipped {dupes} duplicate simulations")
    for n in dropped:
        print("  dropped", n)


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    sub = ap.add_subparsers(dest="mode", required=True)
    s = sub.add_parser("simulate")
    s.add_argument("cfg")
    s.add_argument("--num", type=int, default=20)
    s.add_argument("--depth", type=int, default=60)
    s.add_argument("--seed", type=int, default=1)
    s.add_argument("--out", required=True)
    c = sub.add_parser("counterexample")
    c.add_argument("cfg")
    c.add_argument("--out", required=True)
    for p in (s, c):
        p.add_argument("--workers", type=int, default=8,
                       help="TLC workers (default 8)")
        p.add_argument("--tmp", default=os.environ.get("TMPDIR"),
                       help="scratch directory for TLC output (default $TMPDIR)")
    pr = sub.add_parser("project")
    pr.add_argument("src")
    pr.add_argument("--out", required=True)
    a = ap.parse_args()
    a.out = os.path.abspath(a.out)
    if a.mode == "project":
        project(a)
        return
    (simulate if a.mode == "simulate" else counterexample)(a)


if __name__ == "__main__":
    main()
