# Read your first values

Tutorial. You connect to a CPU, read a value, write a value and see a refusal. It takes about ten minutes.

## What you need

- JDK 21 or later and Maven.
- A CPU or a simulator that you may change, with a data block `DB1` of at least 20 octets. Never use a CPU that controls
  a real process.
- On an S7-1200 or S7-1500: PUT/GET communication permitted, and optimized access off for `DB1`.
  [Find the connection settings](../how-to/find-the-connection-settings.md) shows both settings.

## Step 1: add the library

Add the Maven repository of Monindo and the library to your `pom.xml`:

```xml
<repository>
    <id>monindo</id>
    <url>https://maven.monindo.com</url>
</repository>
```

The `repository` element goes into `repositories`, and the `dependency` element into `dependencies`:

```xml
<dependency>
    <groupId>com.monindo.protocol</groupId>
    <artifactId>s7comm-client</artifactId>
    <version>0.2.0</version>
</dependency>
```

## Step 2: connect

Create the client. Replace the address with the one of your CPU, and the slot if necessary.

```java
try (S7Client client = S7Client.builder("192.0.2.10").rackSlot(0, 1).build()) {
```

The client connects at the first request. The end of the `try` block closes the connection.

## Step 3: read a value

Inside the block, read the integer at octet 8 of the data block 1:

```java
S7Value word = client.read("DB1.DBW8:INT").toCompletableFuture().join();
System.out.println("DB1.DBW8 = " + word.asLong());
```

Run the program. It prints the value. `DBW` means a word, and `:INT` says how to understand its two octets.

## Step 4: write a value

```java
client.write("DB1.DBW8:INT", S7Value.int16(1_500)).toCompletableFuture().join();
```

Run the program two times. The second time, step 3 prints `1500`.

## Step 5: see a refusal

Read a data block that does not exist:

```java
try {
    client.read("DB99.DBW0:INT").toCompletableFuture().join();
} catch (CompletionException e) {
    System.out.println(e.getCause().getMessage());
}
```

The message names the address and the reason that the CPU gave. The connection stays open.

## What you learned

You read and wrote a value by its address, and you saw how a refusal looks. Next, read
[Read and write](../how-to/read-and-write.md) or [Handle errors](../how-to/handle-errors.md).
