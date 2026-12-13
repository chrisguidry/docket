# The docket protocol

Every docket implementation runs these Lua scripts, so every state change of
a task and every admission check behaves the same in each language.

Each script starts with a header that binds `KEYS` and `ARGV` to local names,
then a blank line, then the body:

```lua
local runs_key = KEYS[1]
local worker = ARGV[1]
local generation = tonumber(ARGV[2])
local wake = ARGV[3] == '1'
local fields_start = 4
```

The header is the calling contract.  A caller passes the keys and arguments in
the order of the header.  Numbers go over the wire as decimal strings and
booleans as `"1"` or `"0"`, and a variadic argument spreads into the slots
from `<name>_start` to the end of `ARGV`.  Each language checks its own
declaration of a script against this header.

A client can send a script again after its connection drops before the
reply, even when Redis already ran it, so a script can run twice with the same
keys and arguments.  `cooldown.lua`, `ratelimit.lua`, and `acquire_or_park.lua`
recognize a run of their own call by a token that the caller makes once for
each admission and sends as `token`, or as part of `member` in
`ratelimit.lua`.  A caller that reuses a token gets the reply of the earlier
call.  `acquire_or_park.lua` also takes no action for a delivery whose task's
record holds a newer generation than its message, which covers a repeat of a
run that parked.

A task that waits behind a concurrency limit has an entry on the limit's
waiter stream, and its record names that entry in `waiter_stream` and
`waiter_entry_id`.  `acquire_or_park.lua` writes `known` back to the record
when it parks the task, and `schedule.lua` refuses an add of a key whose run is
parked or woken, as it refuses an add of any key that holds a run.  A replace
puts a new run in place, and `schedule.lua` then removes the old run's entry,
with its safeguard and its progress hash.
`acquire_or_park.lua` replies 1 when it takes a slot, 2 when it parks the
task, and 0 when a newer delivery superseded this one.  When it parks the task,
it also schedules the task's safeguard, `__safeguard__:<key>`, which wakes the
limit's waiters one redelivery timeout later if no release has.  The caller
passes the message that an add of the safeguard would send, and the script
writes the parked hash, queue entry, record, and state event that
`schedule.lua` writes for a replace of a future run.  A park therefore
replaces any safeguard the key already has, so the safeguard names the stream
that the key's newest run waits on.
`cancel_cleanup.lua` removes the entry of a cancelled run only while the
record is in state `cancelled` and names the entry its caller read, and
replies 0 when it does not, so a cancel that reaches a worker after a replace
has parked a new run leaves the new run's entry and safeguard alone.
`release_and_wake.lua` and `scavenge_and_wake.lua`
forward an entry only when the key's record is in state `scheduled`, names
that entry, and holds the generation the entry carries, and drop any other
entry, so an entry that a run left behind never runs in place of a newer
one.

A waiter follows a task key through a replacement. `terminal.lua` acknowledges
a superseded delivery without publishing its ending to the replacement’s
waiters. A Perpetual that scheduled its own successor still publishes its
iteration’s ending. `schedule.lua` records the generation that scheduled that
successor in `perpetual_from`.

A Python worker interrupted during shutdown calls `requeue.lua` to put its
delivery back on the stream with the original attempt and a `redelivered`
field. Each worker sends a fresh ID to `claim.lua`, which stores it in the
progress hash. For a running task, `requeue.lua` checks that ID before
handing the delivery back. Two workers can share a name and start time.
The script advances the generation so another worker holding the old
message cannot start it after the handoff. A repeated call finds the original
entry gone.

These files are the source.  Each package keeps a checked-in copy, because
every registry packages only its own directory, and a prek hook fails when a
copy differs from the source.  Edit the scripts here.

## Strike stream

Every process follows `<prefix>:strikes` with `XREAD`. An entry with
`direction=snapshot` replaces all stored rules at once. Its `count` is the
number of active rules. Each rule has the same fields as a strike, without
`direction`, prefixed with its zero-based index and a colon. For example,
`0:function`, `0:operator` and `0:value` describe a whole-task strike.
Values use the docket's usual encoding, pickle for Python and JSON for Rust.
Zero rules clears the list. A reader skips a malformed snapshot as a whole
and continues reading at the next ID.

Upgrade all readers to 0.35 before deploying 0.36 writers. The latter
pipeline `XADD` and `XLEN` on each strike or restore. Once the stream has
at least 100 entries, a writer replays it through the ID it just appended.
It counts only instructions since the latest snapshot and leaves the
history alone if it cannot decode an entry.

After 100 instructions the writer appends a complete snapshot at the
immediate successor of that ID. For example, after `1700000000000-7` it
requests `1700000000000-8`. Redis rejects that ID if another writer has
appended anything in the meantime. Only a successful append permits
`XTRIM MINID <snapshot-id>`, which keeps both the snapshot and any newer
entries. A crash between the two commands leaves redundant history that
readers can replay safely. Never delete the last snapshot, even at count
zero. A reader resuming from a trimmed ID needs it to clear its old rules.
