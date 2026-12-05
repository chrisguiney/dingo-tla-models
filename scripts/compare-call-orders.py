#!/usr/bin/env python3
"""Compare the RequestRange call orders of two block-fetch configs.

Usage: scripts/compare-call-orders.py TURN_CFG MACHINE_CFG

Both configs name LedgerStateBlockFetchCalls (specs/ledgerstate-net), whose
state holds, per connection, the tickets whose RequestRange was called in call
order (ord) and whether a waiting send was cancelled (cn). The script runs
each config through bin/tlc with the invariant ShowOrd added (TLC prints
ord and cn for every distinct state), collects the distinct (cn, ord) values
and reports:

  - the orders of runs with no cancellation (cn false) in each config, and
    whether the two sets are equal;
  - the number of orders reached through a cancellation (cn true): behaviour
    only the machine has (a cancellation ends a send and so changes the later
    begins), counted, not compared.

The projection is the per-connection sequence of tickets called, which forgets
what the turn is made of (the counters, the signal, the steps that move them).
Exit status 0 if the cancellation-free sets are equal. Run it through heavy-run:
    ~/.cache/heavy-run scripts/compare-call-orders.py CFG_A CFG_B
"""
import os
import re
import subprocess
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DIR = os.path.join(ROOT, "specs", "ledgerstate-net")


def orders(cfg):
    text = open(os.path.join(DIR, cfg + ".cfg")).read()
    with tempfile.TemporaryDirectory() as tmp:
        # TLC reads the module and config from one directory; copy the
        # config with ShowOrd added next to the modules, under a temp name.
        name = "Tmp" + cfg + "Show"
        path = os.path.join(DIR, name + ".cfg")
        open(path, "w").write(text.rstrip("\n") + "\nINVARIANT ShowOrd\n")
        try:
            out = subprocess.run(
                [os.path.join(ROOT, "bin", "tlc"), "-workers", "12", "-metadir",
                 os.path.join(tmp, "m"), "-config", name + ".cfg",
                 "LedgerStateBlockFetchCalls.tla"],
                cwd=DIR, capture_output=True, text=True, check=False).stdout
        finally:
            os.remove(path)
    if "No error has been found" not in out:
        sys.exit("%s: TLC did not finish clean:\n%s" % (cfg, out[-2000:]))
    plain, canc = set(), set()
    for line in out.splitlines():
        m = re.match(r"<<(TRUE|FALSE), \((.*)\)>>$", line.strip())
        if not m:
            continue
        # ord is a function over the connections: c1 :> <<..>> @@ c2 :> <<..>>
        per = tuple(sorted(re.findall(r"(\w+) :> (<<[^>]*>>)", m.group(2))))
        (canc if m.group(1) == "TRUE" else plain).add(per)
    return plain, canc


def main():
    a, b = sys.argv[1], sys.argv[2]
    pa, ca = orders(a)
    pb, cb = orders(b)
    print("%s: %d call orders with no cancellation, %d with" % (a, len(pa), len(ca)))
    print("%s: %d call orders with no cancellation, %d with" % (b, len(pb), len(cb)))
    equal = pa == pb
    print("cancellation-free sets equal: %s (only in %s: %d, only in %s: %d)"
          % (equal, a, len(pa - pb), b, len(pb - pa)))
    sys.exit(0 if equal else 1)


main()
