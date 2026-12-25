# Read by name

How-to guide. Read and write variables of an S7-1200 or S7-1500 by the names of the project. Optimized data blocks work too.

## Check the CPU

- The firmware is V4.3 or later on an S7-1200, V2.9 or later on an S7-1500. For an older one, see the last section.
- The project permits secure communication with panels and PCs, and the CPU has a certificate.
- The variables are visible to panels: the project has the option "Accessible from HMI" for each one.

PUT/GET communication is not necessary.

## Trust the certificate

1. Read the certificate. This trusts nothing, and sends no password.
2. Show the SHA-256 to a person.
3. Let the person compare it with the certificate in the project.
4. Give it to `trustCertificate`.

```java
try (S7PlusClient client = S7PlusClient.builder("192.0.2.10").build()) {
    CpuCertificate seen = client.readCertificate().toCompletableFuture().join();
    System.out.println(seen.sha256() + ", valid until " + seen.notAfter());
}
```

```java
try (S7PlusClient client = S7PlusClient.builder("192.0.2.10").trustCertificate(sha256).build()) {
    S7Value level = client.read("Tank.level").toCompletableFuture().join();
    System.out.println("level = " + level.asDouble());
}
```

Do not skip step 3. Without it, you can trust the certificate of an attacker.

## Find the names

```java
for (DataBlock block : client.dataBlocks().toCompletableFuture().join()) {
    System.out.println("DB" + block.number() + " " + block.name());
}
for (Symbol symbol : client.symbols("Tank").toCompletableFuture().join()) {
    System.out.println(symbol.name() + " : " + symbol.typeText());
}
```

Put quotes around a name with a dot or a space: `"Tank 1".level`. The list shows the quotes. `SymbolName` adds them for you.

For a large program, list one level at a time:

```java
for (SymbolNode node : client.browse("Tank", 0).toCompletableFuture().join().nodes()) {
    System.out.println(node.name() + " " + node.kind() + " " + node.typeText());
}
```

`browse()` gives the data blocks and the tags. A long list comes in steps: `BrowsePage.next()` tells where the next one starts.

## Read several variables

```java
List<SymbolResult> results = client.readAll(List.of("Tank.level", "Tank.count")).toCompletableFuture().join();
for (SymbolResult result : results) {
    System.out.println(result.name() + " " + (result.isSuccess() ? result.value() : result.failure()));
}
```

A wrong name or a lost request fails only its own results.

For variables that you read again and again, make a plan. The client finds them once for each program of the CPU.

```java
SymbolPlan plan = SymbolPlan.of(client.symbols("Tank").toCompletableFuture().join());
List<SymbolResult> cycle = client.read(plan).toCompletableFuture().join();
```

You can store a `Symbol`. It has the name and the type, and no number of the CPU.

## Write

```java
S7Value read = client.writeVerified("Tank.count", S7Value.int16(1_500)).toCompletableFuture().join();
```

`writeVerified` writes the value once, then reads it before any other request. `write` does not read. The type must be the type of the
variable. The client never sends a write again after a failure.

## Write a member of a structure, an array or a tag

Somebody can load another program while the client is connected. The CPU can then refuse the address of an earlier program. This
works only for a member that stands directly in a data block, such as `Tank.count`.

For the others, the client refuses the write before it sends anything. `S7SymbolException.reason()` is then `PROGRAM_NOT_CHECKED`.

1. Make sure that nobody loads a program while your application writes.
2. Permit the write:

```java
S7PlusClient client = S7PlusClient.builder("192.0.2.10")
        .trustCertificate(sha256)
        .allowUncheckedWrites(true)
        .build();
```

**Danger:** with this setting, a write after a change of the program can go to another variable, without a failure.

A read of such a variable gives its value, and `SymbolResult.programChecked()` is `false`. After a change of the program, call
`forgetSymbols`.

## Know that the program changed

```java
S7PlusClient client = S7PlusClient.builder("192.0.2.10")
        .trustCertificate(sha256)
        .onProgramChange(change -> System.out.println("another program since " + change.time()))
        .build();
```

The client sees a change when the CPU refuses an address, or after a new connection. It does not look for one by itself.

## Get the changes

```java
CompletionStage<SymbolSubscription> subscription = client.subscribe(
        List.of("Tank.level", "Tank.count"), Duration.ofMillis(500), listener);
```

The CPU sends every value first, then the changes. See [Watch values](watch-values.md#subscribe-by-name) for a lost connection and a slow
listener.

## Give a password

```java
S7PlusClient client = S7PlusClient.builder("192.0.2.10")
        .trustCertificate(sha256)
        .password(password)
        .build();
```

Use `credentials` for a CPU with user names. An S7-1500 from firmware V3.1 and an S7-1200 from V4.7 need Java 25 for a
password. The client looks at the Java that runs it: there is no setting, and the same library works with Java 21 for the rest.

## Connect to older firmware

A CPU with older firmware has no TLS. By default the client refuses it.

**Danger:** without TLS, everybody on the network can read the values. An attacker can take the place of the CPU. Do this only on a
separate network.

```java
S7PlusClient client = S7PlusClient.builder("192.0.2.12")
        .weakestSecurity(SessionSecurity.SESSION_KEY)
        .build();
```

The client still tries TLS first. After TLS worked once, it accepts nothing weaker.

If the client does not know the public key of the CPU, the failure gives its name. Then set the key with `cpuPublicKey`. Very old
firmware has no session key: only `SessionSecurity.NONE` reaches it. Such a session never gets the password.

This client was not yet tried on a physical CPU. Test with your CPU before you rely on it.
