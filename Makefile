# Build with plain javac against the distro-packaged jars (the environment this was built in could
# not reach Maven Central; scripts/setup-dev-env.sh reproduces it). pom.xml is provided for
# normal environments.
J := /usr/share/java

GRPC := $(J)/grpc-api.jar $(J)/grpc-core.jar $(J)/grpc-context.jar $(J)/grpc-netty.jar \
        $(J)/grpc-protobuf.jar $(J)/grpc-protobuf-lite.jar $(J)/grpc-stub.jar
NETTY := $(J)/netty-buffer.jar $(J)/netty-codec.jar $(J)/netty-codec-http.jar $(J)/netty-codec-http2.jar \
         $(J)/netty-common.jar $(J)/netty-handler.jar $(J)/netty-handler-proxy.jar $(J)/netty-codec-socks.jar \
         $(J)/netty-resolver.jar $(J)/netty-transport.jar $(J)/netty-transport-native-unix-common.jar \
         $(J)/netty-tcnative.jar
MISC := $(J)/protobuf.jar $(J)/guava.jar $(J)/jsr305.jar $(J)/perfmark-api.jar \
        $(J)/geronimo-annotation-1.3-spec.jar $(J)/error-prone-annotations.jar $(J)/animal-sniffer-annotations.jar
JSON := $(J)/jackson-core.jar $(J)/jackson-databind.jar $(J)/jackson-annotations.jar
PG   := $(J)/postgresql.jar
JUNIT := $(J)/junit-platform-console-standalone.jar

CP := build/classes:$(subst $(eval) ,:,$(GRPC) $(NETTY) $(MISC) $(JSON) $(PG))
TCP := build/test-classes:$(CP):$(JUNIT)

.PHONY: all proto compile compile-tests test test-one clean sim verify simrun demo server bench
all: compile

proto:
	protoc -I proto --java_out=gen --grpc-java_out=gen proto/lazarus.proto

compile:
	@mkdir -p build/classes
	javac -d build/classes -cp "$(CP)" --release 21 -Xlint:all,-serial,-processing $$(find gen src/main -name '*.java')

compile-tests: compile
	@mkdir -p build/test-classes
	javac -d build/test-classes -cp "$(TCP)" --release 21 $$(find src/test -name '*.java')

test: compile-tests
	java -jar $(JUNIT) -cp "$(TCP)" --scan-classpath build/test-classes --details=tree --disable-banner

# Run selected tests: make test-one SELECT="--select-class=dev.lazarus.storage.PostgresStoreTest"
test-one: compile-tests
	@java -jar $(JUNIT) -cp "$(TCP)" $(SELECT) --disable-banner --details=summary

# Sweep many seeds with every fault enabled; exits non-zero on any violation and prints the replay command.
sim: compile
	@java -cp "$(CP)" dev.lazarus.cli.SimRun --seeds=2000

# The harness checking itself: every seed twice, results must be identical.
verify: compile
	@java -cp "$(CP)" dev.lazarus.cli.SimRun --verify-determinism --seeds=200

# Pass flags through: make simrun ARGS="--seed=7"
simrun: compile
	@java -cp "$(CP)" dev.lazarus.cli.SimRun $(ARGS)

# A whole cluster in one process, including a mid-flight server takeover.
demo: compile
	@java -cp "$(CP)" dev.lazarus.cli.Demo

# Run the server (quote the URL, it contains '&'): make server ARGS="--port=7233 --pg-url='jdbc:postgresql://...'"
server: compile
	@java -cp "$(CP)" dev.lazarus.cli.ServerMain $(ARGS)

# Throughput and latency, end to end over gRPC. In-memory by default; for PostgreSQL (a database of its own):
# make bench ARGS="--mode=postgres --migrate --pg-url='jdbc:postgresql://...'"
bench: compile
	@java -cp "$(CP)" dev.lazarus.cli.Benchmark $(ARGS)

clean:
	rm -rf build
