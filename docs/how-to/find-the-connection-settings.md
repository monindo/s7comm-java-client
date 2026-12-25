# Find the connection settings

How-to guide. Find the rack, the slot or the TSAPs of your device, and permit the access in the CPU.

## Choose the rack and the slot

| Device | Setting |
|---|---|
| S7-1200, S7-1500 | `profile(S7_1200)` or `profile(S7_1500)`: rack 0, slot 1, the default |
| S7-300 | `profile(S7_300)`: rack 0, slot 2 |
| S7-400 | `rackSlot`, with the rack and the slot of the CPU in the hardware configuration |
| LOGO!, S7-200 with a communication module | The TSAPs of the connection that you configured in the device |

A `rackSlot` or `tsaps` of your own always wins over the profile. For an S7-300:

```java
S7Client s7300 = S7Client.builder("192.0.2.10").profile(DeviceProfile.S7_300).build();
```

For a device with configured TSAPs, give the local TSAP, then the one of the device:

```java
S7Client logo = S7Client.builder("192.0.2.11")
        .tsaps(Tsap.parse("03.00"), Tsap.parse("02.00"))
        .build();
```

The two TSAPs are those of your project in the device, seen from the client. The values above are an example.

## Permit the access on an S7-1200 or S7-1500

1. In TIA Portal, open the properties of the CPU.
2. Under the protection settings, permit access with PUT/GET communication from remote partners.
3. Open the properties of each data block that you want to read.
4. Clear the attribute for optimized block access.
5. Compile, and load the program into the CPU.

PUT/GET gives every host on the network this access. Read [Security](../explanation/security.md) first.

## Check the result

```java
ConnectionInfo info = s7300.connect().toCompletableFuture().join();
System.out.println(info.pduLength() + " octets, " + info.parallelJobs() + " jobs");
```

A wrong slot or TSAP gives a `ConnectionRefusedException`, or the device closes the connection.
