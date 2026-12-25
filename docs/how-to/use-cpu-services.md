# Use the CPU services

How-to guide. An S7-300 or S7-400 offers these services. An S7-1200 or S7-1500 refuses most of them.

## Read the identity, the state and the clock

```java
CpuIdentity identity = client.identity().toCompletableFuture().join();
System.out.println(identity.orderNumber() + " " + identity.firmware());
CpuState state = client.cpuState().toCompletableFuture().join();
LocalDateTime clock = client.readClock().toCompletableFuture().join();
System.out.println(state + " " + clock);
```

The clock has no time zone. The CPU gives the time as somebody set it.

## List the data blocks

```java
for (BlockEntry block : client.listBlocks(BlockType.DB).toCompletableFuture().join()) {
    System.out.println("DB" + block.number());
}
```

`blockInfo` gives the size and the dates of one block. `uploadBlock` gives its octets.

## Give the password of the CPU

A CPU with a protection level asks for a password before some services:

```java
client.authenticate(password).toCompletableFuture().join();
Arrays.fill(password, ' ');
client.endAuthentication().toCompletableFuture().join();
```

The protocol hides the password but does not encrypt it. Anyone who sees the traffic can get it.

The right ends with the connection. After a reconnection, call `authenticate` again.

## Set the clock, stop and start

**Warning.** A stop ends the control of the process at once, and the outputs change. A start runs the program again. Make
sure that nobody is in danger, and that you may do it.

```java
client.setClock(LocalDateTime.now()).toCompletableFuture().join();
client.stop().toCompletableFuture().join();
client.warmRestart().toCompletableFuture().join();
```

The client never sends these requests again by itself. After a timeout, read `cpuState()` to see what happened.
