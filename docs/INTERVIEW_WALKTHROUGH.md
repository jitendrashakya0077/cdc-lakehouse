# Interview walkthrough

Numbers: 846 events over three batches, 120 customers, 40 products, 600 orders,
7 customer tombstones, 8 order tombstones, 23 tests, 13 verify checks.

---

### 1. "What is the difference between CDC and a nightly extract?"

**Answer.** A nightly extract gives you current state once a day and silently
loses anything that changed and changed back. CDC gives you every change, in
order, including deletes, and lets you rebuild any table as of any point. The
price is that you now own ordering, duplicates and replays, which is most of this
project.

**Trap.** Do not sell CDC as "faster". It is more complete, and it is more work.

---

### 2. "Why keep bronze if silver already has the answer?"

**Answer.** Because silver is a derivation and bronze is evidence. When the merge
logic turns out to be wrong, bronze lets me fix it and replay without asking the
source system for history it may not have kept. It also makes the delete and
replay questions answerable: every state in silver traces to a specific event id
and lsn.

**Trap.** Do not say "for audit". Say what you would actually do with it: rebuild
after a logic fix.

---

### 3. "Two events for the same order arrive out of order. What happens?"

**Answer.** Nothing surprising: the merge sorts by `lsn`, so the higher sequence
number wins regardless of which file line came first. Batch 3 in the demo is
written shuffled, and there is a test that ingests the shuffled batch and the
sorted batch into two separate lakes and asserts identical checksums.

**Trap.** Do not say "last write wins" without saying what defines last. Arrival
time is the wrong answer.

---

### 4. "How do you handle deletes?"

**Answer.** As tombstones: `_is_deleted` set true, row kept, filtered in gold. It
makes delete-then-reinsert work with no special case, and it means a fact row can
still join to a customer that no longer exists, flagged rather than dropped. The
verify step fails if a deleted order ever reaches the fact table.

**Trap.** Do not say hard delete. Then explain what happens to the fact rows that
referenced the deleted key.

---

### 5. "Replay the whole pipeline. What do you get?"

**Answer.** The same state, and that is a test rather than a hope. The demo
rebuilds silver and gold from bronze only and compares row counts and content
hashes for all six relations: identical. It works because bronze is append-only
and the merge is a pure function of the event log.

**Trap.** This is where a pipeline that mutates state in place falls apart. If
your silver table is the only copy of history, you cannot rebuild it.

---

### 6. "The job dies after writing silver but before the checkpoint. What now?"

**Answer.** The next run replays the batch it already applied. That is safe
because the merge is idempotent: applying the same events twice produces the same
rows, which is tested. It is safe by design rather than by transaction, and the
README says so. The proper fix is to commit the offset and the data together in a
table format that has transactions.

**Trap.** Do not claim exactly-once. Claim idempotent, and name the gap.

---

### 7. "Why is gold rebuilt rather than merged?"

**Answer.** Because gold is small and a rebuild has no state to drift. The
expensive merge happens once, in silver. When gold stops being small, that is the
first thing to change, and it would get its own merge plus its own correctness
tests.

**Trap.** Do not say "it is simpler" and stop. Say what the size threshold is and
what replaces it.

---

### 8. "What is wrong with this design?"

**Answer.** Five things. The silver write is rename-atomic per table, not
transactional across tables, so a crash can leave silver half-updated. Bronze is
one file per batch and never compacted. The checkpoint is a JSON file, not a
transactional offset. A late event with a lower lsn than the checkpoint is
skipped silently, because there is no lookback window. And rejected events are
printed, not stored.

**Trap.** Have the list ready. The follow-up is always "which one would you fix
first", and the answer is the atomic write, because it is the only one that can
silently corrupt state.
