# Configuration

Reference. The settings of the two clients and their defaults.

## `S7Client.builder(host)`

| Method | Default | Meaning |
|---|---|---|
| `port` | 102 | TCP port |
| `profile` | None | Family of the device. It gives the rack and the slot |
| `rackSlot` | From the profile, or 0, 1 | Position of the CPU |
| `connectionType` | `PG` | What the client says it is: programming device, operator panel or other |
| `tsaps` | From the rack, the slot and the type | The two TSAPs, for a device that needs its own values |
| `limits` | `ClientLimits.defaults()` | The bounds below |
| `addressResolver` | The name service of the computer | Gives the address of each connection, or refuses. See [Control the connection](../how-to/control-the-connection.md) |
| `reconnectDelay` | 1 s, 60 s | First and longest time without a new attempt after a failed connection |
| `reconnectJitter` | 0.2 | Largest random part to add to this time |
| `onModeTransition` | None | Receives the state that a CPU announces, at most 10 times in a second |
| `threads` | Two threads of the client | Shares one network thread between clients |
| `retryReads` | `false` | Repeat a read once when its connection ended |
| `allowSplitWrites` | `false` | Permit a write that needs several messages |
| `allowNonFiniteWrites` | `false` | Permit a write of NaN or an infinity |
| `textCharset` | ISO 8859-1 | Character set of `CHAR` and `STRING`, with one octet for each character |
| `rangeReads` | `false` | Read variables of data blocks with the short address form: more values in a message. Only some CPUs have it |
| `anomalyReports` | `false` | Log a report of each [protocol anomaly](../how-to/report-a-protocol-anomaly.md) |
| `callbackExecutor` | One thread of the client | Where listeners run |
| `diagnostics` | None | Receives the diagnostic events |

## Limits

| Component of `ClientLimits` | Default | At the limit |
|---|---|---|
| `parallelJobs` | 8 | More jobs wait. The CPU can grant fewer |
| `queuedJobs` | 256 | `OverloadException` |
| `requestTimeout` | 3 s | `S7TimeoutException` |
| `connectTimeout` | 5 s | The connection attempt fails |
| `pduLength` | 960 octets | The CPU can grant less; most grant 240, 480 or 960 |
| `answerOctets` | 1 MiB | The request fails |

A larger `pduLength` puts more values into one message. The CPU decides the final length.

## `S7PlusClient.builder(host)`

| Method | Default | Meaning |
|---|---|---|
| `port` | 102 | TCP port |
| `trustCertificate` | None | SHA-256 of a certificate that the client accepts. Call it once for each certificate |
| `trustStore` | None | Certificate authorities that the client accepts |
| `verifyHost` | `true` | With `trustStore`: the certificate must name the host |
| `password`, `credentials` | None | What the client sends when the CPU asks for it |
| `weakestSecurity` | `TLS` | Weakest protection that the client accepts: `TLS`, `SESSION_KEY` or `NONE` |
| `cpuPublicKey` | The published keys | One more public key of a CPU without TLS |
| `limits` | `PlusLimits.defaults()` | The bounds below |
| `addressResolver`, `reconnectDelay`, `reconnectJitter`, `threads`, `textCharset`, `allowNonFiniteWrites` | As above | As for `S7Client` |
| `allowSplitWrites` | `false` | Permit a write of an array that needs several requests |
| `allowUncheckedWrites` | `false` | Permit a write by name that the CPU cannot check. See [Read by name](../how-to/read-by-name.md#write-a-member-of-a-structure-an-array-or-a-tag) |
| `sendChecksums` | `true` | Send the checksum of a variable, so that the CPU refuses an address of an earlier program |
| `onProgramChange` | None | Receives an event when the CPU has other variables than before |
| `callbackExecutor` | One thread of the client | Where listeners run |
| `diagnostics` | None | Receives the diagnostic events |

Without `trustCertificate` and `trustStore`, the client refuses every CPU with TLS.

| Component of `PlusLimits` | Default | At the limit |
|---|---|---|
| `requestTimeout` | 5 s | `S7TimeoutException` |
| `browseTimeout` | 30 s | `S7TimeoutException`, for a request that lists variables |
| `connectTimeout` | 10 s | The connection attempt fails |
| `answerOctets` | 32 MiB | The connection closes |
| `queuedRequests` | 1024 | `OverloadException` |
| `listedSymbols` | 200000 | `OverloadException`, for a list that is too long |
| `browseStep` | 1000 | The other entries come with the next step |
| `subscriptions` | 8 | `OverloadException`, for a subscription that needs more |
| `quietCheck` | 10 s | The client reads the values of a silent subscription |
