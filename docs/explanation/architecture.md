# Architecture

Explanation. How the client works inside, and why.

## One connection, one thread

A client holds one TCP connection. One thread serves it without blocking. Many clients can share this thread. Your calls put a job into a queue and return a
stage at once.

This has three effects. A slow CPU never blocks your threads. The order of the jobs is the order of the calls. And the
state of a connection needs no locks, so it is simple to check.

## From a call to messages

`readAll` turns addresses into items, and packs the items into jobs. It counts the octets of the job and of the answer,
because both must fit in the negotiated length. An address that is too large is split, and its parts are joined again.

Each job has a reference number. An answer must have the number, the function and the number of items of its job. A late
answer after a timeout matches no job, so the client drops it and counts it.

## When the connection ends

The jobs without an answer fail. The client connects again only when there is a new request. It sends no traffic that you
did not ask for.

A CPU that does not answer gets fewer attempts: the time between them doubles, up to a bound. Requests fail at once in this
time, so your program does not wait for a device that is off.

A read can run twice without harm, so `retryReads` can repeat it. A write is different: the CPU can have done it before
the connection ended. Only your program knows whether it may write again.

## Limits everywhere

The client bounds the queue, each message and each joined answer. A faulty device can make requests fail. It cannot make
the client grow. [Configuration](../reference/configuration.md) lists the limits.
