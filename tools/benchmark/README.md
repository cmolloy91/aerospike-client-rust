# Benchmark Tool

The benchmark tool is intended to generate artificial yet customizable load on your
database cluster to help you tweak your connection properties.

## Usage

To see available switches:

    cargo run -- --help

The benchmark should be run in release mode with optimizations enabled:

    cargo run --release -- <benchmark options>

## How it works

By default, load is generated on keys with values in key range (`-k` switch).
Bin data consists of random 64 bit integer values.

## Examples

To write 10,000,000 keys to the database:

    $ cargo run --release -- -k 10000000 -w I

To generate a load consisting 50% reads and 50% updates:

    $ cargo run --release -- -k 10000000 -w RU,50

## Connection-pool recovery harness

Use the existing benchmark binary to compare a client before and after a
connection-pool change. The commands below deliberately keep the pool small,
which makes a leaked connection slot visible quickly.

First initialise a working set while Aerospike is healthy:

    cargo run -p aerospike-client-rust-benchmark --release -- \
      -h 127.0.0.1:3000 -n test -s pool-harness -k 100000 -t 64 -c 8 -w I

Then start a read-only, thread-per-core-style workload. Save this output for
each revision under test:

    cargo run -p aerospike-client-rust-benchmark --release -- \
      -h 127.0.0.1:3000 -n test -s pool-harness -k 100000 \
      -t 256 -c 8 -w RU,100 -d 120 \
      -Y 8 --max-conns-per-node 64 --connect-timeout 250

While the second command is running, interrupt the server for 5--10 seconds,
then bring it back. For a Docker-based local server, for example:

    docker stop aerospike
    sleep 10
    docker start aerospike

On an unpatched v2.1.0 client, enough failed opens can consume all 64 slots and
the benchmark continues reporting errors after the server is healthy. With the
fix, errors are limited to the outage and throughput resumes. Repeat the run
with `-Y 1`, `-Y 8`, and the same total `--max-conns-per-node` to compare shard
counts without changing the connection budget.
