# Reliable Broadcast with Jepsen Maelstrom

## Commands first

Always go to the project folder first:

cd ~/dist-sys-rb

Make sure the runner script is executable:

chmod +x run-node.sh

Check that the Python file exists and has content:

wc -l node.py

Run the simple 1-node smoke test:

./maelstrom/maelstrom test -w broadcast --bin ./run-node.sh --node-count 1 --time-limit 5 --rate 5

Run the normal 5-node test:

./maelstrom/maelstrom test -w broadcast --bin ./run-node.sh --node-count 5 --time-limit 10 --rate 5

Run the stronger 5-node test:

./maelstrom/maelstrom test -w broadcast --bin ./run-node.sh --node-count 5 --time-limit 20 --rate 20

Run the 5-node test with network latency:

./maelstrom/maelstrom test -w broadcast --bin ./run-node.sh --node-count 5 --time-limit 20 --rate 20 --latency 10

Run the best demo command, with internal APP/RB/BEB/PL logs:

./maelstrom/maelstrom test -w broadcast --bin ./run-node.sh --node-count 5 --time-limit 20 --rate 20 --latency 10 --log-stderr

Open Maelstrom results in the browser:

./maelstrom/maelstrom serve

Usually the results page opens at:

http://localhost:8080

Do not use this command, because this Maelstrom broadcast workload does not accept crash as a nemesis option:

./maelstrom/maelstrom test -w broadcast --bin ./run-node.sh --node-count 5 --time-limit 30 --rate 10 --nemesis crash --nemesis-interval 5

The error for that command is:

Failed to validate "--nemesis crash": Must be one of partition

So this is not a bug in the Python code.

---

# Project description

This project implements Reliable Broadcast using Jepsen Maelstrom.

The implemented algorithm is Algorithm 3.2: Lazy Reliable Broadcast from:

Christian Cachin, Rachid Guerraoui, Luís Rodrigues, Introduction to Reliable and Secure Distributed Programming, 2nd edition.

The project follows the crash-stop / fail-stop model and uses the abstraction stack required for the course:

APP
 |
RB
/ \
PFD BEB
 |   |
PL  PL

The message broadcasted by the application is a number.

---

# Project files

dist-sys-rb/
|
|-- node.py          Main Python implementation
|-- run-node.sh      Script used by Maelstrom to start each node
|-- README.txt       This file
|-- README.md        Optional markdown version
|-- maelstrom/       Maelstrom binary folder

---

# Important idea

Maelstrom starts several copies of node.py.

Each node communicates with Maelstrom using JSON messages through:

STDIN  -> receive messages
STDOUT -> send messages
STDERR -> debug logs

The program must print only valid JSON protocol messages to STDOUT.

Debug messages are printed to STDERR.

---

# Implemented architecture

The implementation follows the required process architecture:

STDIN reader thread
        |
        v
global event queue
        |
        v
single event processor thread
        |
        v
APP / RB / BEB / PFD / PL handlers

There is also a timer thread for the failure detector:

timer thread -> PFD_TIMEOUT event -> global event queue

Only the event processor handles events, so no two algorithm events are processed concurrently.

This matches the course requirement that no events are processed concurrently.

---

# Abstraction mapping

## APP

The APP layer handles Maelstrom workload messages:

init
topology
broadcast
read

When Maelstrom sends a broadcast request, for example:

broadcast 7

the APP layer calls:

rbBcast(7)

Then the RB layer starts the reliable broadcast logic.

---

## RB - Reliable Broadcast

The RB layer implements Algorithm 3.2 Lazy Reliable Broadcast.

When the application broadcasts a value:

rbBroadcast(m)

the RB layer sends:

bebBroadcast(rbData(self, m))

The internal RB data message contains:

type = rb_data
origin = the original broadcaster
message = the number being broadcast

When a node receives a new RB data message:

rbData(origin, message)

it delivers it once and stores it in the delivered set.

The implementation avoids duplicate delivery by using this key:

(origin, message)

This means the same number from the same original sender is delivered only once.

---

## BEB - Best Effort Broadcast

BEB means Best Effort Broadcast.

In this implementation, BEB sends the message to every node.

For this project we intentionally send to all nodes, not only to topology neighbors, because the course abstraction says BEB broadcasts to all processes.

For remote nodes, BEB calls PL send.

For the current node itself, BEB delivers locally immediately.

---

## PL - Perfect Link

In the book, PL is the Perfect Link abstraction.

In Maelstrom, PL is represented by JSON messages written to STDOUT and read from STDIN.

There are no sockets, no UDP, and no manual ports in this project.

PL send means writing a JSON message to STDOUT.

PL deliver means receiving a JSON message from STDIN and putting it into the global event queue.

---

## PFD - Perfect Failure Detector

The PFD layer is implemented with heartbeat messages and timeout events.

The node keeps:

correct
last_heartbeat_ok
from_source

The correct set contains the nodes that are currently considered alive.

If a node is suspected crashed, it is removed from correct.

Then all messages originally broadcast by that crashed node are rebroadcast, as required by Lazy Reliable Broadcast.

This matches the crash-stop idea from Algorithm 3.2:

if a process crashes, messages originally broadcast by that process must still be propagated by other processes that already received them.

---

# Requirements

This setup was tested in WSL Ubuntu.

Install requirements:

sudo apt update
sudo apt install -y python3 python3-pip openjdk-17-jdk graphviz gnuplot wget tar

Check versions:

python3 --version
java -version
dot -V
gnuplot --version

---

# Download Maelstrom

From the project folder:

cd ~/dist-sys-rb
wget https://github.com/jepsen-io/maelstrom/releases/download/v0.2.4/maelstrom.tar.bz2
tar -xjf maelstrom.tar.bz2

Check Maelstrom:

./maelstrom/maelstrom

If it prints help text, it works.

---

# Runner script

The file run-node.sh should contain:

#!/bin/bash
exec python3 /home/vlad/dist-sys-rb/node.py

Make it executable:

cd ~/dist-sys-rb
chmod +x run-node.sh

If your WSL username is not vlad, change the path accordingly:

/home/YOUR_USERNAME/dist-sys-rb/node.py

Example:

#!/bin/bash
exec python3 /home/YOUR_USERNAME/dist-sys-rb/node.py

---

# How to run the project

Always start from the project folder:

cd ~/dist-sys-rb

Then run one of the test commands from the top of this file.

---

# Expected successful result

For successful tests, Maelstrom should print something like:

:valid? true
:lost-count 0
:duplicated-count 0
Everything looks good!

The exact counts can be different depending on the test duration and rate.

The important parts are:

valid true
lost-count 0
duplicated-count 0
Everything looks good!

---

# Best command for presentation

Use this command during the presentation because it shows the internal algorithm logs:

./maelstrom/maelstrom test -w broadcast --bin ./run-node.sh --node-count 5 --time-limit 20 --rate 20 --latency 10 --log-stderr

Useful logs to look for:

[APP] rbBcast(7)
[RB] rbBroadcast(7) -> bebBroadcast(rbData(n0, 7))
[BEB] bebDeliver(...)
[RB] rbDeliver(...)

These logs show the abstraction stack working:

APP -> RB -> BEB -> PL
PL -> BEB -> RB -> APP

---

# Opening Maelstrom results

After a test finishes, run:

./maelstrom/maelstrom serve

Then open the URL printed by Maelstrom, usually:

http://localhost:8080

This shows the latest test results, logs, graphs, and history.

---

# Important note about crash nemesis

The project requirement mentions the crash-stop model.

The code supports this structurally through the PFD abstraction:

PFD timeout
heartbeat checks
suspect crashed node
remove node from correct
rebroadcast messages from crashed origin

However, this Maelstrom broadcast workload does not accept this command:

./maelstrom/maelstrom test -w broadcast --bin ./run-node.sh --node-count 5 --time-limit 30 --rate 10 --nemesis crash --nemesis-interval 5

It reports:

Failed to validate "--nemesis crash": Must be one of partition

So the rejected crash nemesis command is a Maelstrom workload limitation, not an implementation bug.

---

# PyCharm

The project can be edited in PyCharm by opening the WSL folder:

\\wsl$\Ubuntu\home\vlad\dist-sys-rb

If the WSL username is different, replace vlad.

Use the WSL Python interpreter:

/usr/bin/python3

---

# Status

The implementation passed:

1-node smoke test
5-node normal test
5-node high-rate test
5-node latency test
5-node latency test with internal logs

The successful runs showed:

lost-count 0
duplicated-count 0
valid true
Everything looks good!

---

# Quick final checklist before presenting

1. Open WSL.
2. Run:

cd ~/dist-sys-rb

3. Run:

chmod +x run-node.sh

4. Run the demo command:

./maelstrom/maelstrom test -w broadcast --bin ./run-node.sh --node-count 5 --time-limit 20 --rate 20 --latency 10 --log-stderr

5. Look for:

Everything looks good!

6. If needed, open the visual results:

./maelstrom/maelstrom serve
