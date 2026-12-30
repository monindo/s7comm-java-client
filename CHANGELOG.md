# Changelog

The most important changes of each version, the most recent first.

## 0.2.2 - 2026-12-30

- The code of `s7comm-client` itself did not change. The change below comes from s7comm-java-common 0.2.2.
- An I/O thread that ends on an error now gives a `HANDLER_ERROR` event, "the I/O thread ended". Before, its channels closed without an event.

## 0.2.1 - 2026-12-26

- Fix: when a part of an uploaded block does not decode, the anomaly report holds this part. Before, it held the answer to the end of the
  upload.
- Fix: a message that the CPU sends by itself and that does not decode is dropped, with a `SECURITY_MALFORMED` event. Before, it closed
  the connection.
- Fix: the request for the next part of a long answer has the right form when the CPU gives its answer the sequence number 0. Before,
  the client sent the first request again.
- Fix: when the first values of a subscription do not decode, the client asks the CPU to end the subscription. Before, the CPU kept
  sending its messages.
- Fix: `countBlocks` leaves out a block type that the library does not know. Before, the call failed.
- Fix: S7comm-plus answers with a sparse array of numbers or structures decode. Before, the client refused the whole answer.

## 0.2.0 - 2026-12-25

First version.

- Read and write data blocks, markers, inputs, outputs, periphery, timers and counters, with 30 data types.
- A write of a text first checks the length that the CPU holds. It never changes this length or the next variables.
- One failure never fails the other addresses of `readAll` and `writeAll`. Each failure tells if the CPU can have received
  the request, what it is about, and the likely causes.
- Writes of timers and counters are refused before anything is sent.
- `writeVerified` writes a value, reads it and compares, with no other request of the client between.
- The octets of each value that was read. A character set for `STRING`. NaN is written only after a setting.
- `ReadPlan` merges neighbours into blocks, for values that are read again and again. Watches use it.
- Choose the address of each connection. Wait longer after each failed one, with a random part.
- Device profiles, `isConnected`, `disconnect`, and an event when the CPU announces its state.
- `ClientThreads`: many clients on one network thread. `S7Client.await`: wait, and get the `S7Exception` itself.
- Pack, split and join messages; parallel jobs; watches.
- Subscriptions: the CPU sends the changes. Reads with the short address form, off by default.
- Reports of protocol anomalies, off by default.
- Read status lists, the identity, the state, the protection and the clock. Set the clock.
- `S7PlusClient`: S7comm-plus over TLS, with names of variables, optimized data blocks, subscriptions and passwords.
- `S7PlusClient` finds the names again after a change of the program. The CPU refuses the address of an earlier program for a direct
  member of a data block. Other variables are written only after `allowUncheckedWrites`.
- `S7PlusClient` has `writeVerified`, `browse` in steps, `SymbolPlan`, `readCertificate`, and the connection settings of `S7Client`.
- Typed failures: `S7SymbolException` for names, `S7CertificateException` for certificates, and `S7PasswordException` for
  passwords.
- Subscriptions by name of more than 25 values. They tell a loss and a new start, and look at a silent CPU.
- `PointResult`: one type for the results of both clients. `ClientThreads` takes both.
- `S7PlusClient` also reaches older firmware without TLS, after `weakestSecurity` permits it.
- Count, list, describe and upload blocks. Stop and start a CPU. Give a password.
