# Apache Flink YSON Format

This project provides Apache Flink format support for [YSON (Yet anOther Serialization Notation)](https://ytsaurus.tech/docs/en/user-guide/storage/yson), the native serialization format used by YTsaurus.

## Supported Flink Versions

Version `2.0.0` targets Apache Flink `2.3.0` and requires Java 11 or later. Existing deployments
can continue using the published `1.1.0:all` artifact with Flink `2.3.0`.

## Installation

Maven

```xml
<dependency>
    <groupId>tech.ytsaurus.flyt.formats.yson</groupId>
    <artifactId>flink-yson</artifactId>
    <version>2.0.0</version>
    <classifier>all</classifier>
    <exclusions>
        <exclusion>
            <groupId>*</groupId>
            <artifactId>*</artifactId>
        </exclusion>
    </exclusions>
</dependency>
```

Gradle

```kotlin
implementation("tech.ytsaurus.flyt.formats.yson:flink-yson:2.0.0:all") {
    isTransitive = false
}
```

The `all` classifier includes the YSON adapter and tree library. Disable
transitive dependencies to use these bundled libraries.

## Building from Source

### Prerequisites

- Git
- Gradle 8.x (we recommend 8.14.3)
- JDK 11 or later

### Build Steps

```bash
git clone https://github.com/ytsaurus/ytsaurus-flyt.git
cd ytsaurus-flyt
gradle shadowJar -p flink-yson

# To see the assembled artifact
ls flink-yson/build/libs
```

## Contributing

Contributions are welcome! Please see the [CONTRIBUTING.md](../CONTRIBUTING.md) file for guidelines.

## License

This project is licensed under the Apache License 2.0. See the [LICENSE](../LICENSE) file for details.