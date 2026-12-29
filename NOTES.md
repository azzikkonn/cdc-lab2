# Notes

Team: TODO Aziz Kayurmin

**How to run my image:**

```bash
# replace <sha> with the full SHA of the last commit on main
IMAGE=ghcr.io/azzikkonn/cdc-lab2:<sha> docker compose up
curl -X POST localhost:8001/say -d '{"text": "hi"}'
curl localhost:8002/log
```

**One design decision and why:**
Each node has one FIFO queue per peer, and chat messages, writes, money and snapshot markers all go through it.
Items carry a sequence number, the sender retries until the peer confirms, and the receiver ignores numbers it has
already processed. This gives exactly-once delivery and the FIFO channels that Chandy-Lamport needs. The price is
that one unconfirmed batch delays everything behind it on that link.

**One bug I had, how I found it, and a link to the commit that fixed it:**
/transfer accepted a negative amount, which moved money backwards. Found by reviewing the code with an AI assistant; the tests do not cover it. Fix: https://github.com/azzikkonn/cdc-lab2/commit/18818178a4a445c088bedfc7bd2c39093236073e
