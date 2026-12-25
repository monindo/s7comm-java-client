# s7comm-java-client

[![Maven](https://img.shields.io/maven-metadata/v?metadataUrl=https%3A%2F%2Fmaven.monindo.com%2Fcom%2Fmonindo%2Fprotocol%2Fs7comm-client%2Fmaven-metadata.xml&label=maven.monindo.com)](https://maven.monindo.com/com/monindo/protocol/s7comm-client/maven-metadata.xml)
[![Javadoc](https://img.shields.io/maven-metadata/v?metadataUrl=https%3A%2F%2Fmaven.monindo.com%2Fcom%2Fmonindo%2Fprotocol%2Fs7comm-client%2Fmaven-metadata.xml&label=Javadoc&color=blue)](https://maven.monindo.com/com/monindo/protocol/s7comm-client/0.2.0/javadoc/index.html)
[![SBOM](https://img.shields.io/badge/SBOM-CycloneDX-blue)](https://maven.monindo.com/com/monindo/protocol/s7comm-client/0.2.0/s7comm-client-0.2.0-cyclonedx.json)
[![Licence](https://img.shields.io/github/license/monindo/s7comm-java-client)](LICENSE)
[![Java 21](https://img.shields.io/badge/Java-21%2B-orange)](https://openjdk.org/projects/jdk/21/)

A Java client for SIMATIC S7 CPUs on TCP port 102. It speaks two protocols: classic S7, with addresses, and S7comm-plus over
TLS, with the names of the variables. It is part of the
[Monindo protocol libraries](#monindo-protocol-libraries).

`com.monindo.protocol:s7comm-client` · Java 21 or later · AGPL-3.0-only · no runtime dependency outside the JDK and
s7comm-java-common

**Tested against 5 independent S7 servers:** 73 of 105 checks pass, and the other 32 meet a known limit or fault of the
server. See the [compatibility matrix](docs/reference/compatibility.md).

## Good at

- Addresses as STEP 7 writes them: `DB1.DBD4:REAL`, `M10.2`, `DB1.DBB10:STRING[20]`.
- [Names of variables](docs/how-to/read-by-name.md) on newer S7-1200 and S7-1500 CPUs, in optimized data blocks too.
- 30 data types, arrays included, from `BOOL` to `DTL`.
- Large and numerous reads: the client packs, splits and joins the messages, and runs jobs in parallel.
- [Watching values](docs/how-to/watch-values.md) and getting only the changes.
- [CPU services](docs/how-to/use-cpu-services.md): identity, state, clock, block lists and block upload.
- Defensive decoding: each length is checked before use, and each answer must match its job.
- Explicit writes: reads never change a CPU, and the client never repeats a write after a timeout.

## Good to know

- Version 0.x: the API can change before 1.0.
- Not yet tried on a physical CPU. Test with your CPU before you rely on it.
- Addresses on an S7-1200 or S7-1500: the CPU must permit PUT/GET communication, and the data block must not have optimized
  access. Names have neither limit.
- Names need firmware V4.3 (S7-1200) or V2.9 (S7-1500), with secure communication. Older firmware needs an explicit setting, because
  it has no TLS.
- Not available: block download, and alarms from the CPU.
- Classic S7 has no encryption and no real authentication. Read [Security](docs/explanation/security.md).
- Every service and its limits: [Supported services](docs/reference/supported-services.md).

## Add the dependency

The library is in the Maven repository of Monindo. Add the repository to the `pom.xml` of your project:

```xml
<repositories>
    <repository>
        <id>monindo</id>
        <url>https://maven.monindo.com</url>
    </repository>
</repositories>
```

Then add the dependency:

```xml
<dependency>
    <groupId>com.monindo.protocol</groupId>
    <artifactId>s7comm-client</artifactId>
    <version>0.2.0</version>
</dependency>
```

With Gradle:

```kotlin
repositories {
    mavenCentral()
    maven("https://maven.monindo.com")
}

dependencies {
    implementation("com.monindo.protocol:s7comm-client:0.2.0")
}
```

The client brings s7comm-common with it.

## Quick start

```java
try (S7Client client = S7Client.builder("192.0.2.10").rackSlot(0, 1).build()) {
    S7Value speed = client.read("DB1.DBD4:REAL").toCompletableFuture().join();
    System.out.println("speed = " + speed.asDouble());
}
```

Rack 0 and slot 1 are right for most S7-1200 and S7-1500 CPUs. An S7-300 is in slot 2. For other devices, read
[Find the connection settings](docs/how-to/find-the-connection-settings.md).

## Documentation

| You want to | Read |
|---|---|
| Start from zero | [Read your first values](docs/tutorials/first-values.md) |
| Connect to a CPU: rack, slot and its settings | [Find the connection settings](docs/how-to/find-the-connection-settings.md) |
| Read and write by address | [Read and write](docs/how-to/read-and-write.md) |
| Read and write by name | [Read by name](docs/how-to/read-by-name.md) |
| Watch values for changes | [Watch values](docs/how-to/watch-values.md) |
| Solve a problem | [Troubleshoot](docs/how-to/troubleshoot.md) |
| Check a device or library | [Compatibility](docs/reference/compatibility.md) |
| See every public class and method | [Javadoc](https://maven.monindo.com/com/monindo/protocol/s7comm-client/0.2.0/javadoc/index.html) |
| See every page | [Documentation](docs/README.md) |
| See what changed in each version | [Changelog](CHANGELOG.md) |

## Tested with

The client was tested in containers on an isolated network, against third-party projects. No physical CPU was tested.

- Classic S7: the server of python-snap7, goprotos7, and the python-snap7, Snap7 and go-s7comm test servers of the
  snap7-interop project.
- S7comm-plus: the CPU emulator of s7commplus-python, with and without TLS.

The results are in the [compatibility matrix](docs/reference/compatibility.md).

## Build

To build the library from the sources, you need JDK 21 or later and Maven 3.9 or later. Clone `s7comm-java-common`,
`s7comm-java-client` and `s7comm-java-server` into the same parent directory. Build them in that order. In each
repository, run:

```bash
mvn -B install
```

## Security

Classic S7 has no encryption and no real authentication: read [Security](docs/explanation/security.md). S7comm-plus
uses TLS, unless you allow older firmware without it. The client changes a CPU only on an explicit call, and it
treats every answer as untrusted. Put your devices in a protected network zone, and do not expose port 102 to an
office network or to the Internet. The project does not claim IEC 62443 compliance or certification.

To report a vulnerability, read [SECURITY.md](SECURITY.md). To report a bug or ask for a feature, read
[CONTRIBUTING.md](CONTRIBUTING.md).

## SBOM and signatures

Each release in the Maven repository has an SBOM, in the CycloneDX format. It lists the library and its dependencies,
with their versions and licences. Read the
[SBOM of the latest release](https://maven.monindo.com/com/monindo/protocol/s7comm-client/0.2.0/s7comm-client-0.2.0-cyclonedx.json).

Monindo signs each file of a release with its release key. The signature of a file is the file with `.asc` added to
its name, in the same folder. The release key:

- User ID: `Monindo <dev@monindo.com>`
- Fingerprint: `9B89 50E0 AE27 1249 B236  D753 7F60 8781 D422 5E28`

To verify the jar of the latest release, download the jar and its signature, get the key from a key server, then
verify the signature:

```bash
URL=https://maven.monindo.com/com/monindo/protocol/s7comm-client/0.2.0
curl -fsSLO "$URL/s7comm-client-0.2.0.jar"
curl -fsSLO "$URL/s7comm-client-0.2.0.jar.asc"
gpg --keyserver hkps://keys.openpgp.org --recv-keys 9B8950E0AE271249B236D7537F608781D4225E28
gpg --verify s7comm-client-0.2.0.jar.asc s7comm-client-0.2.0.jar
```

gpg must print `Good signature from "Monindo <dev@monindo.com>"`. If it warns that the key is not certified, make
sure that the fingerprint that it prints is the fingerprint above.

## Monindo protocol libraries

Monindo publishes open-source Java libraries and command-line tools for building and industrial automation protocols.
They share one design: Java 21 or later, no third-party runtime dependency in the core libraries, network writes
refused by a server until the application allows them, and tests against independent third-party implementations.

| Protocol | Shared layer | Client | Server | Command line | Other |
|---|---|---|---|---|---|
| BACnet | [bacnet-java-common](https://github.com/monindo/bacnet-java-common) | [bacnet-java-client](https://github.com/monindo/bacnet-java-client) | [bacnet-java-server](https://github.com/monindo/bacnet-java-server) | [bacnet-cli](https://github.com/monindo/bacnet-cli) (`bacnet`) | |
| EtherNet/IP and CIP | [ethip-java-common](https://github.com/monindo/ethip-java-common) | [ethip-java-client](https://github.com/monindo/ethip-java-client) | [ethip-java-server](https://github.com/monindo/ethip-java-server) | [ethip-cli](https://github.com/monindo/ethip-cli) (`ethip`) | |
| Modbus | [modbus-java-common](https://github.com/monindo/modbus-java-common) | [modbus-java-client](https://github.com/monindo/modbus-java-client) | [modbus-java-server](https://github.com/monindo/modbus-java-server) | [modbus-cli](https://github.com/monindo/modbus-cli) (`modbus`) | [modbus-java-serial](https://github.com/monindo/modbus-java-serial) (serial ports) |
| S7comm | [s7comm-java-common](https://github.com/monindo/s7comm-java-common) | [s7comm-java-client](https://github.com/monindo/s7comm-java-client) | [s7comm-java-server](https://github.com/monindo/s7comm-java-server) | [s7comm-cli](https://github.com/monindo/s7comm-cli) (`s7`) | |

## Licence

AGPL-3.0-only. See [LICENSE](LICENSE) and [NOTICE](NOTICE).

SIMATIC, S7, STEP 7, LOGO! and TIA Portal are trademarks of Siemens AG. This project is not affiliated with or endorsed
by Siemens AG and claims no conformance.
