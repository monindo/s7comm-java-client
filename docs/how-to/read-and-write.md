# Read and write

How-to guide. The examples use a `client` that you made as in the
[tutorial](../tutorials/first-values.md). Every method returns a `CompletionStage`; the examples wait for it with `join()`.

## Read several values

Give all the addresses to one call. The client packs them into as few messages as possible.

```java
List<ReadResult> results = client.readAll(List.of(
        S7Address.parse("DB1.DBD4:REAL"),
        S7Address.parse("DB1.DBX12.0"),
        S7Address.parse("MW20"))).toCompletableFuture().join();
for (ReadResult r : results) {
    System.out.println(r.address() + ": " + (r.isSuccess() ? r.value() : r.failure().get().getMessage()));
}
```

Each address has its own result. A wrong address does not disturb the others.

## Read the same values again and again

Make a `ReadPlan` once, and use it for each cycle.

```java
ReadPlan plan = ReadPlan.of(List.of(
        S7Address.parse("DB1.DBD4:REAL"),
        S7Address.parse("DB1.DBW8:INT"),
        S7Address.parse("DB1.DBX12.0")));
for (ReadResult r : client.read(plan).toCompletableFuture().join()) {
    System.out.println(r.time() + " " + r.address() + ": " + (r.isSuccess() ? r.value() : "no value"));
}
```

The client merges neighbours into blocks, so it needs fewer messages. With a message length of 480 octets, 200 `REAL` that
follow each other need 2 messages, and 10 with `readAll`.

- `maxGap` is the largest gap between two values of a block. The default is 16 octets, the cost of one more address.
- `maxBlock` is the largest block. By default, it is what one message holds.
- If the CPU refuses a block, the client reads its values one by one. It remembers this until the connection ends. After a
  change of the program of the CPU, call `forgetRefusals()`.
- Values with the same `message()` come from the same message of the CPU.

`rangeReads(true)` works with a plan too: the client then asks for the blocks with the short address form.

## Write several values

```java
List<WriteResult> written = client.writeAll(List.of(
        WriteRequest.of("DB1.DBW8:INT", S7Value.int16(1_500)),
        WriteRequest.of("DB1.DBX12.0", S7Value.bool(true)))).toCompletableFuture().join();
for (WriteResult w : written) {
    System.out.println(w.address() + ": " + (w.isSuccess() ? "written" : w.failure().get().getMessage()));
}
```

Check every result. The CPU can accept one write and refuse another one.

After a timeout, you do not know whether the CPU wrote the value. The client does not write again by itself. Read the
value, then decide.

## Write and check

```java
S7Value held = client.writeVerified("DB1.DBW8:INT", S7Value.int16(1_500)).toCompletableFuture().join();
System.out.println("the CPU holds " + held.asLong());
```

The client writes once, then reads the variable. No other request of this client goes between them.

`WriteNotVerifiedException` means that the CPU confirmed the write, but the read did not give the same value. The
exception has both values. Its `getCause()` tells why the read failed.

Do not use this for a command bit that the program resets. The program can change it before the read.

## Use exact numbers

```java
S7Address speed = S7Address.parse("DB1.DBD4:REAL");
BigDecimal number = client.read(speed).toCompletableFuture().join().asDecimal();
client.write(speed, S7Value.of(speed, number.add(BigDecimal.ONE))).toCompletableFuture().join();
```

`asDecimal()` gives an exact number for integers, reals, bits, durations and counters. A duration is in milliseconds. A
`REAL` gives the shortest number that means the same value: 0.1, and not 0.100000001490116.

`S7Value.of(address, number)` refuses a number that the data type cannot hold. `S7ValueException` names the reason. Only a
`REAL` or `LREAL` takes the nearest value.

A `ULINT` or `LWORD` can be too large for `asLong()`, which then fails. Use `asDecimal()`.

A read can give NaN or an infinity: `isFinite()` tells it. The client writes them only after
`allowNonFiniteWrites(true)`.

## Read and write arrays

```java
S7Value table = client.read("DB1.DBW14:INT[3]").toCompletableFuture().join();
System.out.println(table.elements());
client.write("DB1.DBW14:INT[3]", S7Value.of(S7Type.INT, 1, 2, 3)).toCompletableFuture().join();
```

A value that is too long for one message is read in several messages. The CPU can change it between two of them.

A long write fails before anything is sent, because the CPU would see it in parts. `allowSplitWrites(true)` permits it.
If only a part arrives, the write fails with `PartialWriteException`.

Timers and counters can be read, but not written: a CPU refuses it. The client refuses it before anything is sent.

## Write a text

Give the length that the program of the CPU declares: `DB1.DBB20:STRING[10]` for a `STRING[10]`. An address without a
length means `STRING[254]`, as in STEP 7.

The CPU keeps this length in front of the text. The client reads it before each write. If it is another one, the write
fails with `TextLengthException`, and nothing changes in the CPU. The exception gives both lengths.

The client writes the present length and the characters. It never writes the declared length.

A CPU does not tell the character set of a `STRING`. The default is ISO 8859-1. Set another one with `textCharset`, for
example `Charset.forName("windows-1252")`.

## Read octets

Each `ReadResult` also has the octets of its value in `octets()`. A single `BOOL` has one octet, 0 or 1.

Use octets for a structure of your program, and decode them yourself:

```java
S7Data octets = client.readOctets(S7Area.DATA_BLOCK, 1, 0, 30).toCompletableFuture().join();
System.out.println(octets.hex());
```
