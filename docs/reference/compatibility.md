# Compatibility

Reference. What the client was tested against. No test on a physical CPU took place yet.

Last complete run: version 0.2.1, on 2026-12-28.

## Classic S7

The client ran 21 checks against each of five independent S7 servers, on 2026-12-28. The checks cover the connection, reads,
writes, watches, status lists, the clock and block lists.

| Server | Passed | The others |
|---|---|---|
| python-snap7, its own server | 21 of 21 | |
| python-snap7 3.8.0, test server of the snap7-interop project | 20 of 21 | It refuses an unknown block in the name of another service |
| Snap7, test server of the snap7-interop project | 17 of 21 | It refuses status lists, and gives impossible block dates |
| go-s7comm, test server of the snap7-interop project | 15 of 21 | It does not offer status lists, the clock or blocks |
| goprotos7 | 0 of 21 | Its answers have a header with wrong lengths, which the client refuses |

The client also passes the 21 checks against s7comm-java-server.

## S7comm-plus

The client passes every check against each server of this table, on 2026-12-28. The checks cover the certificate, the password, the
list of the variables, reads, writes, subscriptions, the clock and the state.

| Server | Passwords |
|---|---|
| The CPU emulator of s7commplus-python | None, old form, new form with a user name |
| The same emulator without TLS, as an S7-1500, an S7-1200, an early S7-1200 and a simulator | In a box with the session key |
| The same emulator without any protection | None |
| s7comm-java-server, with and without TLS | None, old form, new form with a user name |

The session key also opens a published recording of an S7-1200. No CPU without TLS was tried.

The new form ran on Java 25, the others on Java 21.

## Expected support by CPU family

This table comes from public documents, not from tests of this library.

| Family | Classic S7 | CPU services of classic S7 | S7comm-plus |
|---|---|---|---|
| S7-300, S7-400 | Yes | Yes | No |
| S7-1200 | With PUT/GET permitted, without optimized access | Mostly refused | From firmware V4.3 with TLS. Older with a setting |
| S7-1500 | With PUT/GET permitted, without optimized access | Mostly refused | From firmware V2.9 with TLS. Older with a setting |
| S7-200, LOGO! | With configured TSAPs | No | No |
