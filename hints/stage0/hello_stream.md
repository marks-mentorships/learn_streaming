## Hint 1

You need two commands. The first makes the topic, the second sends a message to it. `./rpk topic --help` lists what rpk can do with topics.

## Hint 2

`./rpk topic create NAME` makes a topic. `./rpk topic produce NAME` sends every line of its standard input as one message. Use a pipe to give it a line.

## Hint 3

First `./rpk topic create hello-stream`, then `echo "hello" | ./rpk topic produce hello-stream`.
