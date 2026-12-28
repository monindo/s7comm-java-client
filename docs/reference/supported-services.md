# Supported services

Reference. What this version does, and what it does not do.

## Classic S7: `S7Client`

| Service | Support | Method |
|---|---|---|
| Read variables | Yes | `read`, `readAll`, `readOctets`, `watch` |
| Read neighbours in one block | Yes | `read` and `watch` with a `ReadPlan` |
| Write variables | Yes | `write`, `writeAll` |
| Write a variable and check it | Yes | `writeVerified` |
| System status lists | Yes | `readStatusList`, `identity`, `cpuState`, `protection` |
| Read and set the clock | Yes | `readClock`, `setClock` |
| Count, list and describe blocks | Yes | `countBlocks`, `listBlocks`, `blockInfo` |
| Upload a block from the CPU | Yes | `uploadBlock` |
| Stop, warm restart, cold restart | Yes | `stop`, `warmRestart`, `coldRestart` |
| Password | Yes | `authenticate`, `endAuthentication` |
| Download or delete a block | No | |
| Message that the CPU goes to another state | Yes, if the CPU sends it | `onModeTransition` |
| Alarms and other messages of the CPU | No | |
| Data blocks that the CPU sends when they change | Yes, if the CPU has it, for example an S7-400 | `subscribe` |
| Names of variables, optimized data blocks | No: use `S7PlusClient` | |

| Area | Read | Write |
|---|---|---|
| Data blocks without optimized access | Yes | Yes |
| Markers, inputs, outputs | Yes | Yes. The program can overwrite outputs in each cycle |
| Periphery | Yes | Yes |
| Timers, counters | Yes | No: the client refuses the write before it sends anything |

## S7comm-plus: `S7PlusClient`

| Service | Support | Method |
|---|---|---|
| List the data blocks and the variables | Yes | `dataBlocks`, `symbols`, `symbol` |
| Read and write by name, arrays included | Yes | `read`, `readAll`, `write` |
| Read and write octets of a data block without optimized access | Yes | `read` and `write` with an address |
| Changes that the CPU sends | Yes | `subscribe` |
| Identity, operating state | Yes | `identity`, `cpuState` |
| Read and set the clock | Yes | `readClock`, `setClock` |
| Stop and start | Yes | `stop`, `start` |
| Password, and user with password | Yes | `password`, `credentials` |
| CPUs without TLS | With a setting. The default refuses them | `weakestSecurity`, `cpuPublicKey` |
| Blocks, alarms, comments of variables | No | |

| Subject | Limit |
|---|---|
| Firmware with TLS | S7-1200 from V4.3, S7-1500 from V2.9 |
| Firmware with a session key | S7-1200 before V4.3, S7-1500 before V2.9. Not encrypted |
| Password of an S7-1500 from V3.1 or an S7-1200 from V4.7 | Needs Java 25 or later. The client detects it |
| Timers and counters | No |
| Reports of protocol anomalies | No |
