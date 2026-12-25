# The S7 protocol

Explanation. What happens on the network when the client reads a value.

## Four layers

A read of `DB1.DBW8` crosses four layers:

1. **TCP**, port 102.
2. **TPKT** marks where each packet starts and ends.
3. **COTP** opens the connection. The client names the end that it wants with a TSAP, which holds the connection type, the
   rack and the slot. This is why a wrong slot fails before any S7 message.
4. **S7** carries the jobs and the answers.

## The negotiation

The first S7 message asks for a message length and a number of parallel jobs. The CPU answers with what it grants. The
length matters most: a CPU that grants 240 octets gives at most 222 octets of data in one answer.

This is why one call with many addresses is much faster than many calls. The client fills each message, and sends the next
job before the answer to the first one arrives.

## Addresses, not names

A job names an area, a data block, an offset and a size. The CPU does not know what the octets mean, and does not say it.
The type in `DB1.DBD4:REAL` is knowledge of the client. If the block changes in the program, the client reads wrong values
and nobody reports an error.

Data blocks with optimized access have no fixed offsets. The CPU refuses to read them with this protocol.
[S7comm-plus](s7comm-plus.md) can read them.

## One value at one time

The CPU answers one job from one state of its memory. Two jobs can see two states. When two values must belong together,
put them side by side in the data block and read them in one array or as octets.

## What came later

Newer CPUs also have another protocol on the same port, often called S7comm-plus. It has names and a real protection:
see [The S7comm-plus protocol](s7comm-plus.md).
