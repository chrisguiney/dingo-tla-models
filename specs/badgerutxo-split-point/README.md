# badgerutxo-split-point

Dingo's live UTxO store (`database/ledgerdb/badgerutxo`) journals each block
of a ledger batch and never split one block over two Badger transactions. A
Leios ranking block that carries an endorser block's transactions can change
more outputs than one transaction takes (musashi, slot 2150399: about 52,000
outputs in one block, an estimated 263,614 entries against Badger's 104,857),
so the batch failed with `Txn is too big` on every start. This model writes
one such block in two transactions, lets the chain roll it back one journal
record per transaction, crashes between any two, and runs the startup
recovery. The property is the one an atomic store gives: whenever no mark
makes readers wait, the store holds exactly the outputs of its tip.

| Config | Expected |
| --- | --- |
| `SplitPointMainBug` | fails `NeverTooBig`: Dingo main keeps a block's changes in one transaction |
| `SplitPointNoPendingBug` | fails `Consistent`: the block is split, but a chain rollback undoing its second record leaves the tip on the block with half of it undone and no mark |
| `SplitPointFixed` | passes `NeverTooBig` and `Consistent`: the block is split under the failure mark, and a rollback over it records itself pending first |

The apply side relies on the failure mark and rewind that
`badgerutxo-chunked-apply` checks; here the rewind is a rollback of the
records, one per transaction, under that mark.
