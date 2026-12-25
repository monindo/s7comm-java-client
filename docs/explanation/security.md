# Security

Explanation. What the protocol lacks, what the client does, and what you must do.

## What the protocol lacks

Classic S7 has no encryption and no protection of messages. Any host that reaches port 102 of a CPU can read it. If the CPU permits
it, the same host can write, stop the program or start it. The password of a CPU protects some services only, and the
protocol only hides it: a reader of the traffic can recover it.

No client library can change this for classic S7.

S7comm-plus over TLS is better. It encrypts the traffic, and a certificate proves which CPU answers. This is true only if you
compare the certificate before you trust it.

## What the client does

- It checks every length before it uses it, and it bounds memory, time and queues.
- It accepts an answer only if it matches a job.
- It writes only when you call a method that writes, and never twice.
- `S7Client` keeps the password only as long as it sends it. `S7PlusClient` keeps it until you drop the client, because a new
  connection needs it.
- It never puts a password into a message or an event.
- `S7PlusClient` refuses every certificate that you did not name. It refuses a CPU without TLS, unless you permit it.
- It never goes from TLS to a weaker protection after TLS worked once.
- Its exceptions and events never contain unescaped text from the network.

## What you must do

1. Put the CPUs into their own network zone, with a firewall.
2. Permit port 102 only from the hosts that need it. Never open it to the Internet.
3. Permit PUT/GET only on the CPUs that need it.
4. Write-protect the data blocks that no client must change.
5. Use S7comm-plus with TLS, or another protocol with a real protection such as OPC UA, when the CPU has it.

[SECURITY.md](../../SECURITY.md) says how to report a vulnerability.
