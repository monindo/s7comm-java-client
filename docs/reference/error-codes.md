# Error codes

Reference. `ReturnCode` is the answer for one address. `S7ErrorException.error()` is the answer for a whole job.

## Return codes

| Code | Meaning | Frequent cause |
|---|---|---|
| 0xFF | Success | |
| 0x01 | Hardware fault | A module is missing or broken |
| 0x03 | Access denied | The block is write-protected |
| 0x05 | Invalid address | Past the end of the area |
| 0x06 | Data type not supported | |
| 0x07 | Data type inconsistent | The length of the value does not fit the address |
| 0x0A | Object does not exist | No such data block, or optimized access |

## Errors of a job

| Code | Meaning | Frequent cause |
|---|---|---|
| 0x8104 | Service not available | PUT/GET is off, or the CPU does not have the service |
| 0x8500 | Wrong message length | An answer longer than the negotiated length |
| 0xD209 | Block not found | |
| 0xD241 | Protection level too low | A password is necessary |
| 0xD401 | Status list unknown | The CPU does not have this list |
| 0xD402 | Status list index unknown | The CPU does not have this index |
| 0xD602 | Wrong password | |

A CPU can send other codes. The message of the exception explains the known ones.

## Errors of S7comm-plus

`S7PlusErrorException.code()` gives them. Most are negative.

| Code | Meaning | Frequent cause |
|---|---|---|
| -2 | Wrong type of value | The value does not have the type of the variable |
| -4 | Not enough memory, or too many items | |
| -12 | Object not found | The variable or the service does not exist |
| -17 | Invalid checksum | The program of the CPU changed |
| 19 | Some items failed | For one variable: the program of the CPU can have changed |
| 22 | Wrong password | |
| -100 | Access denied | A password is necessary, or the CPU does not permit the change |
