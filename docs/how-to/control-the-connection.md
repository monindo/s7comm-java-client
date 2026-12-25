# Control the connection

How-to guide. Choose the address of a CPU, pace the new attempts, and follow the state of the CPU.

```java
AddressResolver devicesOnly = host -> {
    InetAddress address = InetAddress.getByName(host);
    if (!address.isSiteLocalAddress()) {
        throw new IOException(host + " is outside the network of the devices");
    }
    return address;
};
S7Client press = S7Client.builder("press-1.example")
        .profile(DeviceProfile.S7_1500)
        .addressResolver(devicesOnly)
        .reconnectDelay(Duration.ofSeconds(1), Duration.ofMinutes(1))
        .onModeTransition(e -> System.out.println("the CPU is in " + e.state()))
        .build();
```

## Choose the address

By default, the client asks the name service of the computer before each connection. So it follows a name that gets a new
address.

To apply your own rules, give an `AddressResolver`. The client connects to the address that it returns and to no other. To
refuse, throw an `IOException`.

## Pace the new attempts

A request opens the connection if there is none. After a failed attempt, the client waits before the next one: 1 s, then
two times longer after each failure, up to 60 s. A random part keeps many clients from coming back at the same moment.

A request in this time fails at once. Its `delivery()` is `NOT_SENT`, so you can send it again later. The exception has the
hints of the last failure.

- `reconnectDelay(first, longest)` and `reconnectJitter(part)` change the times.
- `connect()` tries at once.
- After an answer of the CPU, a lost connection causes no delay.

## Close only the connection

`isConnected()` tells if the connection is open. `disconnect()` ends it and keeps the client. The next request opens a new
one, and the reads of a watch are such requests.

## Follow the state of the CPU

A CPU in STOP still answers reads, but its values do not change any more. Some CPUs tell when they go to STOP or RUN.
`onModeTransition` receives this message.

Not every CPU is known to send it. To be sure, also call `cpuState()` from time to time.

## Use many clients

Each client has two threads. For hundreds of CPUs, let the clients share one network thread:

```java
try (ClientThreads threads = ClientThreads.create()) {
    List<S7Client> clients = new ArrayList<>();
    for (String host : List.of("192.0.2.10", "192.0.2.11")) {
        clients.add(S7Client.builder(host).threads(threads).build());
    }
    System.out.println(clients.size() + " clients");
}
```

A callback that blocks stops only the callbacks of its own client. Close the clients before the threads.
