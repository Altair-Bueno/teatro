# Chat room

A chat in one terminal: act as one user or another, join rooms, say things and
watch who receives them. Each room is a stream of a topic, and each user is a
grain that subscribes to the rooms it joins.

It shows one idea: **with a topic, whoever publishes does not know who
listens.** `/say` names a room and nothing else, and it is the same code whether
nobody listens or a thousand users do.

It is modelled on the Orleans
[ChatRoom](https://github.com/dotnet/orleans/tree/main/samples/ChatRoom)
sample. There is no grain for a room here: a room only has to pass lines on,
which the topic does by itself.

## Run it

```sh
cargo run -p chat-room
```

Nothing else has to be installed or running. Type the commands it lists, one per
line, at the prompt, and `/quit` or Ctrl-D to stop. What users receive is
printed above the line being typed, here `/re`:

```text
> /say rust hello, everyone
[bob] #rust alice: hello, everyone
[alice] #rust alice: hello, everyone
> /re
```

The commands can also be piped in, and are then echoed after `>`:

```sh
cargo run -q -p chat-room <<'END'
/as alice
/join rust
/as bob
/join rust
/as carol
/join cooking
/as alice
/say rust hello, everyone
/wait
/as dave
/join rust
/as alice
/say rust dave is here too
/wait
/as bob
/leave rust
/as alice
/say rust bob has left
/wait
/as bob
/read
/as carol
/read
END
```

After the list of commands it prints:

```text
> /as alice
> /join rust
> /as bob
> /join rust
> /as carol
> /join cooking
> /as alice
> /say rust hello, everyone
> /wait
[bob] #rust alice: hello, everyone
[alice] #rust alice: hello, everyone
> /as dave
> /join rust
> /as alice
> /say rust dave is here too
> /wait
[alice] #rust alice: dave is here too
[dave] #rust alice: dave is here too
[bob] #rust alice: dave is here too
> /as bob
> /leave rust
> /as alice
> /say rust bob has left
> /wait
[dave] #rust alice: bob has left
[alice] #rust alice: bob has left
> /as bob
> /read
bob received 2 lines.
[bob] #rust alice: hello, everyone
[bob] #rust alice: dave is here too
> /as carol
> /read
carol received 0 lines.
 INFO silo drained
```

`[bob]` says who received the line. The users who receive one line do so at the
same time, so their order changes from run to run, and a quick line may show
before the echo of the command that follows.

- Everyone in `rust` gets each line, the sender too, as it joined the room.
  Carol, who is elsewhere, gets none.
- Dave joins, and alice's next `/say` reaches him without doing anything
  different.
- Bob leaves, and gets nothing said afterwards. What he had received stays his.

`/wait` is there because `/say` returns before anyone has received the line. It
pauses for 200 milliseconds (`WAIT` in `src/main.rs`), which is plenty here but
is no guarantee. Typed by hand you do not need it: lines are printed as they
arrive.

## Read it

1. [`src/lib.rs`](src/lib.rs): the topic `Chat` and the grain `User`. Joining
   subscribes the grain to the room's stream, and each line then reaches it as
   a message of its own, `Heard`.
2. [`src/main.rs`](src/main.rs): the silo and the prompt. `/say` is the
   publisher. The `chat` field of `silo!` is where the silo is told which types
   of grain may subscribe. The `Terminal` grain is pinned to the silo and sends
   what users receive to the prompt.
3. [`../prompt/src/lib.rs`](../prompt/src/lib.rs): the prompt, a crate shared
   with [cloud-to-things](../cloud-to-things/README.md).
4. [`tests/user.rs`](tests/user.rs): the grain's logic tested without a silo.

## What a topic promises

- **Order: none.** Lines may reach a user in another order than they were said
  in, even from one speaker.
- **Not exactly once.** A line may arrive twice, when a user took it but did not
  reply in time. It may also not arrive: the topic tries ten times by default
  and then gives it up, telling only an `undelivered` field of the silo, which
  this example does not have. The attempts are kept in memory. `/quit` drains
  the silo, which waits for the lines it is still offering, and the program
  ends with an error, not `silo drained`, when the drain gave some up or was
  cut short. A command that no grain answered, or a prompt that cannot read or
  print, drains it too, and the program then ends with that error, which says
  nothing of the drain. Lines are lost without a report when the program dies.
- **`/say` returning means little.** The line is on its way, not received.
- **Joining and leaving are not instants in the conversation.** A user who has
  joined or left when `/say` runs does or does not get that line. A line said
  just before may still reach a newcomer, or miss or reach someone who is
  leaving.
- **No history.** A newcomer gets nothing that was delivered before.

Here everything is in memory: rooms, members and inboxes are gone when the
program ends. An inbox is never trimmed, so it grows while the program runs.
Anyone may `/say` in a room, joined or not.

## Try

- Remove the `/wait` lines and run the script a few times: lines appear later,
  among the commands that follow, and not in the same places each time.
- `/as eve`, then `/say rust hi` without joining: whoever is in the room gets it
  (after the script, alice and dave), and eve's inbox stays empty.
- `/as frank`, `/join rust`, `/read` after others have spoken: 0 lines.
- `/join rust` twice as bob: he still gets each line once, as a subscriber that
  is already there is not added again.
