# API overview

Reference. The Javadoc has the details of each class.

| Class of `com.monindo.protocol.s7comm.client` | Role |
|---|---|
| `S7Client` | The client of one CPU: configuration, requests, watches |
| `S7Client.Builder` | The settings; see [Configuration](configuration.md) |
| `ClientLimits` | The bounds of time, memory and parallel jobs |
| `ConnectionInfo` | What the CPU granted |
| `ReadResult` | The value of one address, or why there is none |
| `PointResult` | What `ReadResult` and `SymbolResult` have in common |
| `WriteRequest` | One address and its new value |
| `Watch`, `WatchListener` | Values that the client reads again and again |
| `Subscription` | Values that the CPU sends when they change |

| Class of `com.monindo.protocol.s7comm.client.plus` | Role |
|---|---|
| `S7PlusClient` | The client of one CPU over S7comm-plus and TLS, with names |
| `PlusLimits` | Its bounds |
| `SessionInfo` | What the CPU said when the session opened |
| `CpuCertificate` | The certificate that a CPU shows |
| `ProgramChange` | The CPU has other variables than before |
| `DataBlock`, `Symbol` | A data block, and a variable with its type |
| `BrowsePage`, `SymbolNode` | One step of a list of names, and one entry |
| `SymbolPlan` | Variables that are read again and again |
| `SymbolName` | Puts a name together, with quotes where they are necessary |
| `SymbolResult` | The value of one name, or why there is none |
| `SymbolSubscription`, `SymbolListener` | Values that the CPU sends when they change |

| Class of `com.monindo.protocol.s7comm` | Role |
|---|---|
| `S7Address`, `S7Area`, `S7Type` | An address, its memory area and its data type |
| `S7Value` | One value or several values of one type |
| `S7Data` | Octets that cannot change |
| `WriteResult` | The result of one address of `writeAll` |
| `ReturnCode` | The answer of the CPU for one address |
| `S7Exception` and its subclasses | The failures; see [Handle errors](../how-to/handle-errors.md) |
| `ReadPlan` | Addresses that are read again and again, merged into blocks |
| `AddressResolver` | Gives the address of each connection |
| `DeviceProfile` | Family of the device, with its usual slot |
| `ModeTransition` | State that a CPU announces |
| `ClientThreads` | One network thread for many clients |
| `Delivery`, `FailureClass`, `InstallerHint` | If the request can have reached the CPU, what the failure is about, and the likely causes |
| `S7SymbolException`, `S7CertificateException`, `S7PasswordException` | Why a name, a certificate or a password does not work |
| `S7AddressException`, `S7ValueException` | The part of an address or the reason that the library refuses |
| `CpuIdentity`, `CpuState`, `Protection`, `SystemStatusList` | What a CPU says about itself |
| `BlockType`, `BlockEntry`, `BlockInfo` | The blocks of a CPU |
| `Tsap`, `ConnectionType` | How the client addresses the CPU |

The package `com.monindo.protocol.s7comm.diagnostics` holds the events and the counters.

## Threads

`S7Client` and `S7PlusClient` are safe for use by many threads. One thread serves the socket. Listeners, and the code that you attach to a
stage, run on the callback executor. Do not wait for a request there, unless you give an executor with several threads.
