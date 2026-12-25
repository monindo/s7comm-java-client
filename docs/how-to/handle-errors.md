# Handle errors

How-to guide. A failed request completes its stage with an exception. `join()` puts this exception into a
`CompletionException`.

## Tell the failures apart

```java
client.read("DB1.DBW8:INT").whenComplete((value, failure) -> {
    Throwable cause = failure instanceof CompletionException ? failure.getCause() : failure;
    switch (cause) {
        case null -> System.out.println(value.asLong());
        case S7ItemException e -> System.out.println("the CPU refused the address: " + e.returnCode());
        case S7ErrorException e -> System.out.println("the CPU refused the job: " + e.getMessage());
        case ConnectionRefusedException e -> System.out.println("wrong rack, slot or TSAP: " + e.getMessage());
        case S7TimeoutException e -> System.out.println("no answer in time");
        case S7Exception e -> System.out.println("connection or protocol: " + e.getMessage());
        default -> System.out.println("a mistake in this program: " + cause);
    }
```

## Decide what to do

| Exception | What to do |
|---|---|
| `S7ItemException` | Correct the address, or the settings of the data block |
| `S7ErrorException` | Read the message, then [Error codes](../reference/error-codes.md) |
| `ConnectionRefusedException` | Correct the rack, the slot or the TSAPs |
| `S7TimeoutException` | Read again. Before you write again, read the value |
| `ConnectionClosedException` | Send the request again; the client connects again |
| `OverloadException` | Send fewer requests at the same time, or raise the limit that the message names |
| `MalformedMessageException` | The device does not follow the protocol. Make a capture and report it |
| `TextLengthException` | Correct the length of the text in the address |
| `WriteNotVerifiedException` | The CPU confirmed the write. Compare the two values that the exception holds |
| `PartialWriteException` | Read the value. The CPU has only a part of the new one |
| `S7SymbolException` | Look at `reason()`: the name is wrong, or the program of the CPU changed |
| `S7CertificateException` | Show the certificate that it holds to a person, who compares it with the project |
| `S7PasswordException` | Look at `reason()`. After `WRONG`, make a new client with the right password |

An `IllegalArgumentException` comes from the call itself, before anything is sent. It is a mistake in the program.

Its subclasses `S7AddressException` and `S7ValueException` name the part of the address or the reason.

## Decide without the message

Each `S7Exception` has three typed answers. An application can translate them for its user.

```java
S7Exception reason = client.writeAll(List.of(WriteRequest.of("DB1.DBW8:INT", S7Value.int16(1_500))))
        .toCompletableFuture().join().get(0).failure().orElse(null);
if (reason != null) {
    System.out.println(reason.delivery() + ", " + reason.failureClass() + ", " + reason.hints());
}
```

`delivery()` tells if the CPU can have received the request:

| Value | Meaning |
|---|---|
| `NOT_SENT` | No octet of the request left. You can send it again |
| `UNKNOWN` | The CPU can have run it. Read the value before you write again |
| `ANSWERED` | The CPU answered, for example with a refusal |

`failureClass()` tells what to look at:

| Value | Look at |
|---|---|
| `LINK` | The network, and whether the CPU runs |
| `CONNECTION` | The rack, the slot, the TSAPs or the security settings |
| `ACCESS` | The protection of the CPU, and PUT/GET communication |
| `ADDRESS` | The address, and the settings of the data block |
| `DATA` | The data type of the address |
| `BOUND` | The limit that the message names |
| `SERVICE` | Whether this CPU has the service |

`hints()` gives the likely causes, the most likely first. They come from the code of the CPU and are no proof.

## Reasons of a name

`S7SymbolException.reason()` gives them:

| Value | Meaning |
|---|---|
| `BAD_NAME` | The text is not a name. Quotes or an index are wrong |
| `NOT_FOUND` | The program has no such name |
| `NOT_A_VARIABLE` | The name is that of a data block or a structure |
| `TYPE_NOT_SUPPORTED` | The library does not read this data type |
| `TYPE_CHANGED` | The variable has another type than the application expects |
| `PROGRAM_CHANGED` | The CPU refused an address of an earlier program. Nothing was written |
| `PROGRAM_NOT_CHECKED` | The CPU cannot check the address, so the client did not write. See `allowUncheckedWrites` |

## Several addresses

`readAll` and `writeAll` give one result for each address, also when the connection does not open. A refused message
fails only its own addresses.

After a timeout or a lost connection, the client sends no other message of the call. `ReadResult.attempted()` is then
`false` for the addresses that it did not ask.

## Repeat reads

`retryReads(true)` makes the client repeat a read once when its connection ended. `readAll` repeats only the addresses
that have no value. The client never repeats a write.
