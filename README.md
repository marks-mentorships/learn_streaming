# Learn streaming

An interactive course that teaches event streaming in your terminal. You run a real broker, [Redpanda](https://www.redpanda.com/) (it speaks the Kafka protocol), on your own computer with Docker. You write producers and consumers in Python, load events into [DuckDB](https://duckdb.org/), and the course checks what ends up in the topics and tables.

You are the analyst at a small homestay booking app. Until now you got a copy of the bookings table every night. Now the app sends you every booking as it happens: some events twice, some late, a few broken.

## Who it is for

Students and early-career people who want to work as a data analyst, analytics engineer or data engineer. You need:

- basic SQL: `SELECT`, `GROUP BY`, joins, and some window functions
- basic Python: functions, dicts, loops, `try` and `except`
- enough Docker to run `docker compose up`

You do not need to know Kafka.

## What you'll be able to do

- Create topics, and choose partitions, keys and retention
- Write a producer that knows whether its messages arrived
- Write a consumer that survives bad messages, and stop, rewind and replay it
- Share work in a consumer group, commit offsets and measure lag
- Load a topic into a table without losing or doubling rows, even after a crash
- Count and sum in time windows by event time, and handle late data
- Say when a nightly batch is the better answer

## What you need

- **Mac**, or **Windows with WSL** (Ubuntu)
- **git**
- **Docker**, running. On Windows, turn on the WSL integration for Ubuntu in Docker Desktop. The first start downloads about 134 MB.
- **Port 19092** free on your computer
- **uv**, the tool that installs Python packages. Check with `uv --version`. If it is missing:

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```

Then close the terminal and open it again. uv can also install Python for you. The course needs 3.11 or newer.

Everything runs on your computer. No account, no cloud.

## Start

```bash
cd ~
git clone https://github.com/marks-mentorships/learn_streaming.git
cd learn_streaming
uv sync
source .venv/bin/activate
streaming-learn
```

You start the broker in Stage 0. Next time, only this:

```bash
cd ~/learn_streaming
source .venv/bin/activate
docker compose up -d --wait
streaming-learn
```

The course remembers where you stopped.

## How it works

The course runs in one terminal tab. Open a second tab for your work (Mac: **Cmd + T**, Windows Terminal: **Ctrl + Shift + D**). In the second tab:

```bash
cd ~/learn_streaming
source .venv/bin/activate
```

1. Press `l`, then **Enter**, in the course tab to read the lesson in your browser. Every course key needs **Enter** after it.
2. Open the exercise file in your editor. The task is at the top of the file.
3. Write your code, save, and try it in the second tab. This gives the exercise fresh topics and runs your file:

```bash
python -m lab run first_producer
```

4. Look around with rpk, Redpanda's command-line tool:

```bash
./rpk topic list
./rpk topic consume first-producer -o start -n 2
```

5. Press `v` in the course tab to check it. Press `n` when it passes.

| Key | Action |
| --- | --- |
| `l` | Open the lesson in your browser |
| `v` | Check your work |
| `h` | Show the hints |
| `n` / `p` | Next / previous item |
| `s` | Skip an exercise you already know |
| `c` | Open the full curriculum |
| `x` | Reset this exercise file |
| `r` | Start over from the first item |
| `q` | Quit |

A quiz follows each stage. Type the letter of your answer, then **Enter**. To skip a question, type `s`, then **Enter**. Skipped questions are not in the score. After an empty or mistyped answer, the question is asked again.

| Command | What it does |
| --- | --- |
| `python -m lab events` | Print the booking events, one per line |
| `python -m lab reset <exercise>` | Put the exercise's topics and data back to the start |
| `python -m lab run <exercise>` | Reset, then run your file |
| `python -m lab again <exercise>` | Run your file once more, without a reset |
| `docker compose stop` | Stop the broker and keep its data |
| `docker compose down -v` | Delete the broker and its data |

## Study with an AI tutor

If you use an AI coding agent (Claude Code, Codex, Copilot, Cursor or Gemini CLI), the course has a tutor for it. Open the agent in the course folder and type:

```
tutor me
```

- The tutor asks a few questions to see what you already know. Then it teaches with one question at a time.
- Say `I'm stuck` when an exercise does not pass. The tutor checks your file with the course's own check and helps you find the mistake. It does not hand you the solution.
- Say `resume` next time. The tutor keeps your skill map in `tutor-state.md`, a private file that git ignores.
- Say `just tell me` if you want the answer to one question anyway.

You do not need an agent for the course. Everything works without one.

## Stages

| Stage | Lessons | Exercises |
| --- | --- | --- |
| 0 Setup | 2 | 2 |
| 1 Topics are logs | 2 | 3 |
| 2 Producers | 2 | 3 |
| 3 Partitions and keys | 2 | 4 |
| 4 Consumers | 2 | 5 |
| 5 Consumer groups and offsets | 2 | 4 |
| 6 Sink to DuckDB | 1 | 3 |
| 7 Delivery guarantees | 3 | 5 |
| 8 Event time and windows | 2 | 4 |
| 9 Batch or stream | 2 | 3 |
| **Total (56 items)** | **20** | **36** |

Each stage ends with a quiz of 8 questions, 80 in total.

## Where this course fits

1. [learn_terminal](https://github.com/marks-mentorships/learn_terminal): the terminal
2. [learn_git_github](https://github.com/marks-mentorships/learn_git_github): Git and GitHub
3. learn_sql: SQL
4. learn_python: Python for data
5. learn_docker: Docker
6. The tool courses, such as [learn_snowflake](https://github.com/marks-mentorships/learn_snowflake), [learn_ai_agents](https://github.com/marks-mentorships/learn_ai_agents) and **Learn streaming**, this course
7. learn_capstone: the capstone project

## If something goes wrong

| What you see | Fix |
| --- | --- |
| `Redpanda is not answering on 127.0.0.1:19092` | `docker compose up -d --wait` |
| `Cannot connect to the Docker daemon` | Start Docker Desktop (or OrbStack), then try again |
| `No module named lab` or `streaming-learn: command not found` | `source .venv/bin/activate` in the course folder |
| The broker does not start, or behaves oddly | `docker compose down -v`, then `docker compose up -d --wait`. Your progress and files are not touched |

## For contributors

`CLAUDE.md` is the authoring guide. `SPEC.md` is the design of every lesson and exercise, the data and the verifiers.
