# The S7comm-plus protocol

Explanation. How the client reads a variable by its name, and why it needs a certificate.

## Names, then numbers

The CPU knows the names of the project, but it does not accept a name in a read. Each variable has a number, and each data block
has a type that lists its variables. The client first asks for the list of the blocks and for the types. It then turns
`Tank.level` into numbers, and reads with them.

It asks once for each connection. A project can have many thousand variables, so the first request takes longer.

## When the program changes

A number belongs to one version of the program. After a download, the same number can name another variable. The connection can stay open,
and no message tells the client. This is dangerous for a write.

The CPU gives a checksum with each variable, made from its name and its type. The client sends one with the number, and the CPU compares.
If they do not go together, the CPU refuses the variable. The client then asks for the names again. It repeats a read, and never a write.

The way to the checksum is known only for a member that stands directly in a data block. A member of a structure, an array, an element
of one and a tag go without a checksum. The client tells this with each value, and does not write them without a setting.

The checksum does not see everything. Two variables with the same name and the same type in two blocks have the same one. A change
of the content of a structure or of the length of a text does not change it.

The rule comes from values that CPUs sent, and one recorded request. No test on a physical CPU by this project confirms it.

## Optimized data blocks

The CPU decides where it puts the variables of an optimized block. No address exists, so classic S7 cannot read the block. A number
works in every block, optimized or not. The CPU also gives the type with the value: the client cannot confuse an `INT` with a `WORD`.

## Encryption

TCP and the first messages are clear. The client then asks for TLS, and the CPU shows its certificate. All that follows is
encrypted.

Encryption alone does not help if the other end is an attacker. Most CPUs have a certificate that no public authority signed. So
the client accepts only a certificate that you name, by its SHA-256 or by the authority of your project.

## Older firmware

Before TLS, the CPU and the client agreed on a session key, and put a tag on each message. The values stay readable for everybody.
The public keys of the CPUs, and the way to the session key, are public too. So the tag stops a mistake, but no attacker.

The client refuses such a CPU by default. You can permit it with `weakestSecurity`, if the network itself protects the CPU.
`SessionInfo.security` tells which protection a session has.

## Passwords

A CPU can ask for a password before it gives values. The client sends it only inside TLS, or in an
encrypted box with a session key. It never sends it without any protection. The CPU sends a random number first, and
the answer depends on it: a recorded answer is of no use later.

If the CPU refuses the password, the client does not send it again. Several wrong passwords can lock the access.

## One request at a time

The CPU answers the requests of one connection in their order. The client puts up to 50 variables into one request. A read of many
variables is therefore faster than many reads.
