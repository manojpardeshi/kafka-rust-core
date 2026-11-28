FROM rust:1.97.0-bookworm AS broker
WORKDIR /src
COPY Cargo.toml Cargo.lock rust-toolchain.toml LICENSE ./
COPY src ./src
RUN cargo build --release --locked --bins

FROM maven:3.9.11-eclipse-temurin-21 AS client
WORKDIR /src
COPY tests/interop/pom.xml ./
COPY tests/interop/src ./src
RUN mvn -q -B compile org.apache.maven.plugins:maven-dependency-plugin:3.8.1:copy-dependencies -DincludeScope=runtime

FROM eclipse-temurin:21-jre-noble
COPY --from=broker /src/target/release/kafka-broker /src/target/release/kbr /usr/local/bin/
COPY --from=client /src/target/classes /opt/interop/classes
COPY --from=client /src/target/dependency /opt/interop/dependency
COPY --chmod=755 demo/branch-demo.sh /usr/local/bin/branch-demo
ENV CLASSPATH=/opt/interop/classes:/opt/interop/dependency/*
USER 10001:10001
ENTRYPOINT ["/usr/local/bin/branch-demo"]
