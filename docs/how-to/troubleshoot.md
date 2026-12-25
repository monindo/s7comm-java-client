# Troubleshoot

How-to guide. Find the symptom, then do what the table says.

| Symptom | Likely cause | What to do |
|---|---|---|
| `connect` fails at once with a network error | Wrong address, or a firewall on TCP port 102 | Test the port from the same host |
| `ConnectionRefusedException` | Wrong rack, slot or TSAP | [Find the connection settings](find-the-connection-settings.md) |
| The device closes each new connection | All its connections are in use, or the TSAP is wrong | Close other clients. Check the TSAP |
| Error 0x8104 on every read | PUT/GET is off | Permit PUT/GET in the CPU |
| Return code 0x05 | The address is past the end of the block | Check the offset and the size |
| Return code 0x0A | The block does not exist, or has optimized access | Clear optimized access, compile and load |
| Return code 0x03 | The block is write-protected | Clear the protection in the program |
| Error 0xD241 or 0xD602 | The protection level refuses the service | Call `authenticate` |
| Wrong numbers | Wrong offset or wrong type | Compare the offsets with the block in STEP 7 |
| `S7TimeoutException` now and then | A CPU with a long cycle | Raise `requestTimeout`. Watch less often |
| `S7CertificateException` with `ANOTHER_THAN_TRUSTED` | The CPU has a new certificate, or it is another device | Compare the certificate with the project before you trust it |
| `S7PasswordException` with `WRONG` | The CPU refused the password. The client does not send it again | Make a new client with the right password |
| `S7SymbolException` with `PROGRAM_NOT_CHECKED` | The variable is in a structure or an array, or it is a tag | [Permit the write](read-by-name.md#write-a-member-of-a-structure-an-array-or-a-tag) |
| Every read by name fails after a message about a checksum | The CPU has another rule for its checksums | Set `sendChecksums(false)`, and report it |
| `the client does not connect for … ms` | The last connection failed | Wait, call `connect`, or change `reconnectDelay` |
| `OverloadException` | Too many requests at the same time | Use `readAll`, or raise `queuedJobs` |

## See what the client does

Give a listener for diagnostic events, and read the counters:

```java
S7Client checked = S7Client.builder("192.0.2.10")
        .diagnostics(event -> System.out.println(event.type() + " " + event.detail()))
        .build();
```

A network capture shows the rest: Wireshark decodes the protocol with the filter `s7comm`.
