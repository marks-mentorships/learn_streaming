# learn_streaming: authoring guide

An interactive, rustlings-style CLI course (`streaming-learn`): streaming with the Kafka API, Redpanda, Python and DuckDB. It runs on **Mac** (zsh) and on **Windows through WSL** (Ubuntu, bash). Learners know the terminal, git, basic SQL, basic Python and `docker compose up`. Do not teach those again. Link to [learn_terminal](https://github.com/marks-mentorships/learn_terminal), [learn_sql](https://github.com/marks-mentorships/learn_sql), [learn_python](https://github.com/marks-mentorships/learn_python) or [learn_docker](https://github.com/marks-mentorships/learn_docker) when needed.

The course runs on the shared engine (`learn_engine`). This repo holds content, `lab/`, `verifier/` and a short `cli/main.py`. The clone lives at `~/learn_streaming`. **`SPEC.md` is the design of every item. Read its first half and your stage before you write.**

## Files for one item

| What | Path |
|---|---|
| Lesson page | `lessons/stageN/<id>.md` and its built `.html`, only for items of type lesson |
| Exercise file | `exercises/stageN/<id>.py`, `.sh` or `.sql`: the task in comments, then the scaffold |
| Original | `originals/stageN/<id>.<ext>`: byte for byte the same as the exercise file. `x` restores it |
| Solution | `solutions/stageN/<id>.<ext>` |
| Check | `checks/stageN/test_<id>.py`, named by `test:` on the item |
| Starting data | a function in `lab/fixtures.py`, listed in `SETUP` |
| Hints | `hints/stageN/<id>.md`: exactly 3 `## Hint N` sections, from SPEC.md |
| Quiz | `quiz/stageN.yaml`, attached to the stage's last item |
| Drawings | `drawings/src/stageN/<lesson id>/<name>.js`, rendered to `images/stageN/<lesson id>/<name>.png` |

An exercise has no lesson page of its own. Its `lesson:` points at the page in its stage that teaches it, so that page must cover everything the exercise needs. An `id` never changes: `progress.txt` stores it, and the lab names topics, groups and DuckDB files after it.

How to build pages and pictures: see [Building lessons and drawings](#building-lessons-and-drawings). Terms are defined in [GLOSSARY.md](GLOSSARY.md).

## Writing style

- Short, plain sentences. Active voice. One idea per sentence. Bold a term the first time you define it.
- Show the command or code, then say what each part does in a short list.
- Show real output. Run it on the course's broker and paste what you see. Never type a result by hand.
- Where Mac and WSL differ, write both, as `**Mac:** ...` and `**WSL:** ...` lines.
- No filler words, no hype, no em dashes.
- The people in examples are the ones from the comics: **An** (analyst, the learner's role), **Linh** (founder), **Tuan** (engineer). The data is the course's own: bookings 1001 to 1200, VND amounts, 2 March 2026.

Words, used the same way everywhere: **broker** (not server), **topic**, **partition**, **offset**, **message** (what Kafka carries), **event** (what the JSON inside describes), **consumer group**, **committed offset** (or "bookmark" when you explain it), **lag**, **sink**, **event time**, **processing time**, **watermark**. Say **Kafka** for the protocol and its ideas, and **Redpanda** for the broker you run. "High watermark" (the end of a partition) and "watermark" (event time) are different things. Say so in `late_data`.

**Lesson page:** `# Title`, short `##` sections, drawings next to the text they explain, `## Common mistakes`, and a last line: `Press \`n\` and do the exercise.` when an exercise follows, or `Press \`n\` to move on.`

**Exercise file:** `Exercise: <title>`, `Goal:`, what the learner needs to know, and `Try it:` with the lab command. Numbered `TODO` comments mark the gaps. A scaffold runs without a syntax error.

**Hints:** Hint 1 says where to look. Hint 2 names the tool. Hint 3 gives the decisive lines.

**Do not give the answer away.** A lesson's worked example uses other offsets, times and topics than the exercise. SPEC.md says which.

## The broker

While other agents work, do not stop it. `docker compose up -d --wait` on a running broker changes nothing.

```bash
docker compose up -d --wait     # start; returns when it is healthy
./rpk topic list                # rpk runs inside the container
docker compose down -v          # delete the broker and its data
```

- From the computer the address is `127.0.0.1:19092` (`lab.BOOTSTRAP`). Never write `localhost`: it can resolve to IPv6, and the port is only open on IPv4.
- Topics are not created automatically. A producer with a wrong topic name waits 30 seconds in `flush()` and then drops the messages.
- `./rpk topic consume` waits for more messages unless you give `-n`, or an end such as `-o :end`. In text for learners always use one of them, or say Ctrl + C.
- Demo topics for lessons start with `demo-`, and the lesson deletes them at the end.
- The versions are pinned in `docker-compose.yml` and `pyproject.toml`. After you move a version, run all tests and check the output shown in the lessons.

## The lab

`python -m lab run <id>` resets an exercise and runs the learner's file, the same way the verifier does. `again` runs it without a reset. `--crash NAME:N` kills it at `lab.crash_point("NAME")` on pass N.

Rules for exercises that use the broker:

- An exercise owns the topics and groups named `<id-with-dashes>` or `<id-with-dashes>.<suffix>`, and `data/<id>.duckdb`. Use no other names. The reset deletes exactly these.
- Never use what another exercise made. Learners can skip.
- A consumer that uses `subscribe()` sets `"session.timeout.ms": 6000`. Otherwise a crashed run blocks the next one for 45 seconds.
- A program must end by itself. Use `lab.batches()` with `"enable.partition.eof": True`, or a loop with a known end.
- When the result depends on the order across partitions, use one partition, or a plain list without Kafka.
- Never use the clock of the computer for a result. `received_at` is the recorded processing time.
- Seed with an explicit partition when the learner must find an offset, and with a key otherwise.
- Give an `AdminClient` a name before you call it. `AdminClient(...).create_topics(...)` in one line cancels itself.

## Checks

- Start with `check.run(id)` inside a `@check.once` function. Every test calls that function, and then reads the broker, the DuckDB file or `ran.report`.
- Every exercise fails on its untouched scaffold and passes with its solution.
- Check the end state, not the source text, so that any correct answer passes.
- Compute the expected value from `booking_events()` or from the broker when you can.
- Think of a typical wrong answer and make sure it fails.
- Every assert has a message that says what is wrong in one sentence, without giving the answer. Messages are cut at 200 characters.
- `verifier: kafka` for everything that needs the reset or the broker. `verifier: local` for files that are only imported.

## Quizzes

One file per stage, 8 to 10 questions: `multiple_choice` with options `a` to `d` or True/False, an `explanation`, and a `related_item` that names an item id from this stage. SPEC.md lists the topics.

- The correct option must not be the longest one.
- Spread the correct answers across a, b, c and d.
- The engine shuffles options. In an explanation write "option b"; never "the first option" or "all of the above".
- Ask what happens in a situation, not for a definition.

## Building lessons and drawings

Run everything from the course folder. Always name your own files: without arguments, both tools rebuild every stage, also the ones other agents are working on.

**One lesson page.** The Markdown source is `lessons/stageN/<id>.md`. This writes `lessons/stageN/<id>.html` next to it:

```bash
env -u VIRTUAL_ENV uv run python build_lessons.py lessons/stageN/<id>.md
```

Never edit `.html` by hand. Build again after every change to the Markdown, and commit both files.

**One drawing.** The source is `drawings/src/stageN/<lesson id>/<name>.js`, with `<name>` in snake_case. This writes the PNG to the path in the `// out:` line:

```bash
~/.nvm/versions/node/v22.23.2/bin/node drawings/render.mjs drawings/src/stageN/<lesson id>/<name>.js
```

It needs Node 22 and `drawings/node_modules`, which git ignores. In a new clone, make it once: `cd drawings && npm install && npx playwright install chromium-headless-shell`, or link the folder of a sibling course: `ln -s ../../learn_snowflake/drawings/node_modules drawings/node_modules`.

A source starts with these lines. The `// out:` path starts at the course folder:

```js
// size: 2000x1000
// out: images/stage0/welcome/one_log_two_readers.png
// Reader gets: <one sentence: what the reader should understand at a glance>
```

`drawings/src/stage0/welcome/one_log_two_readers.js` is a complete example. These helpers are ready to use (see `drawings/render.mjs`): `rect`, `ell`, `line`, `curve`, `arrow(points, options)`, `highlight(x, y, w, h)`, `text(s, x, y, size, anchor, color)`, `lines(array, x, y, size)`, `cyl(x, y, w, h)` for a database, `frame(x, y, w, h, 'browser'|'terminal'|'editor', title)`, `person(...)`, `signature()`, the canvas size `W` and `H`, and the colours `INK`, `GREY`, `BLUE`, `VIOLET`.

In the lesson, link it with a path relative to the page: `![what the picture shows](../../images/stageN/<lesson id>/<name>.png)`.

**Style**

- 2000 wide, 900 to 1200 high. Ink on white, hand-drawn rough.js shapes, handwriting for every word.
- A page shows the picture at about 812 px, so text is 34 or bigger, and code 36 to 44. Lowercase sentence case. Code and names keep their real case.
- At most one violet `highlight()`, on the point of the picture. Call it before you draw the ink on top. At most one `BLUE` accent.
- Draw real data, not icons: event ids, offsets, partition numbers from the course. Logs run from left to right, oldest first, with offset 0 at the left.
- No title in the picture and no logos. `signature()` on every drawing, with nothing over it in the bottom right corner.
- SPEC.md describes one drawing per lesson. Add another only when the text needs it.
- The alt text says what the picture shows.
- Open every PNG after every render. Check for cut-off text, overlaps, arrows that miss their target, and wrong data.

## Tests

```bash
env -u VIRTUAL_ENV uv run pytest -q tests          # about 5 minutes; starts the broker; every scaffold fails, every solution passes
env -u VIRTUAL_ENV uv run streaming-learn lint     # curriculum and files agree
```

There is one broker per computer. Do not run the tests in two copies of this repo at the same time, and do not run them while somebody uses the course on the same machine.

To check one exercise, copy its solution over the exercise file, run `python -m pytest checks/stageN/test_<id>.py`, and copy the original back.

## Rules for agents working in parallel

- Touch only your own stage's files: `lessons/stageN/`, `hints/stageN/`, `quiz/stageN.yaml`, `drawings/src/stageN/` and `images/stageN/`.
- `exercises/`, `originals/`, `solutions/`, `checks/`, `lab/`, `verifier/`, `cli/`, `curriculum.yaml` and `docker-compose.yml` are finished and tested. If something there is wrong, say so in your report.
- All agents share one broker. `python -m lab reset` or `run` on another stage's exercise can break somebody else's check. Work only on your own stage's exercises. Different exercises can run at the same time, but the same exercise cannot. Your shell does not keep an activated venv, so write `env -u VIRTUAL_ENV uv run python -m lab ...`. Never run `pytest tests`, `streaming-learn reset`, `docker compose stop` or `docker compose down` while others work. `python -m lab run <id>` runs the file in `exercises/`, so put a scaffold back after you try a solution: `cp originals/stageN/<file> exercises/stageN/<file>`.
- Do not commit or push unless your task says so.
- Link only to public repos of the organisation, never to a private course.
