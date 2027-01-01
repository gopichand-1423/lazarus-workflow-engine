package dev.lazarus.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.lazarus.activity.ActivityRegistry;
import dev.lazarus.api.DescribeWorkflowRequest;
import dev.lazarus.api.FrontendGrpc;
import dev.lazarus.api.StartWorkflowRequest;
import dev.lazarus.api.WorkerServiceGrpc;
import dev.lazarus.api.WorkflowStatus;
import dev.lazarus.sdk.ActivityRunner;
import dev.lazarus.sdk.LazarusClient;
import dev.lazarus.sdk.WorkflowWorker;
import dev.lazarus.storage.MemoryStore;
import dev.lazarus.workflow.WorkflowFn;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.MetadataUtils;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SecurityTest {
  private static final String TOKEN = "correct-horse-battery-staple";

  private record Identity(Path cert, Path key) {}

  @TempDir static Path dir;
  private static Identity ours;
  private static Identity stranger;

  private final MemoryStore store = new MemoryStore();
  private final List<AutoCloseable> closer = new ArrayList<>();
  private int port;

  /** A throwaway self-signed certificate for 127.0.0.1, as PEM files. */
  private static Identity identity(String name) throws Exception {
    Path p12 = dir.resolve(name + ".p12");
    Process p = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "keytool").toString(),
        "-genkeypair", "-alias", "k", "-keyalg", "EC", "-groupname", "secp256r1", "-validity", "2", "-dname", "CN=" + name,
        "-ext", "SAN=ip:127.0.0.1", "-storetype", "PKCS12", "-keystore", p12.toString(), "-storepass", "changeit")
        .redirectErrorStream(true).start();
    String output = new String(p.getInputStream().readAllBytes());
    assertEquals(0, p.waitFor(), output);
    KeyStore ks = KeyStore.getInstance(p12.toFile(), "changeit".toCharArray());
    return new Identity(pem(name + ".crt", "CERTIFICATE", ks.getCertificate("k").getEncoded()),
        pem(name + ".key", "PRIVATE KEY", ks.getKey("k", "changeit".toCharArray()).getEncoded()));
  }

  private static Path pem(String file, String label, byte[] der) throws IOException {
    String body = Base64.getMimeEncoder(64, new byte[] {'\n'}).encodeToString(der);
    return Files.writeString(dir.resolve(file), "-----BEGIN " + label + "-----\n" + body + "\n-----END " + label + "-----\n");
  }

  @BeforeAll static void certificates() throws Exception {
    ours = identity("ours");
    stranger = identity("stranger");
  }

  @BeforeEach void serve() throws Exception {
    LazarusServer.Options o = new LazarusServer.Options();
    o.store = store;
    o.authToken = TOKEN;
    LazarusServer core = new LazarusServer(o);
    NettyServerBuilder b = NettyServerBuilder.forPort(0);
    b.useTransportSecurity(ours.cert().toFile(), ours.key().toFile());
    core.register(b);
    Server grpc = b.build().start();
    port = grpc.getPort();
    closer.add(core);
    closer.add(grpc::shutdownNow);
  }

  @AfterEach void cleanup() throws Exception {
    for (int i = closer.size() - 1; i >= 0; i--) closer.get(i).close();
  }

  private LazarusClient client(Path trust, String token) throws Exception {
    LazarusClient c = LazarusClient.connectTls("127.0.0.1", port, trust, token);
    closer.add(c);
    return c;
  }

  private static Status.Code start(LazarusClient c) {
    try {
      c.frontend.startWorkflow(StartWorkflowRequest.newBuilder().setWorkflowId("w").setWorkflowType("t").build());
      return Status.Code.OK;
    } catch (StatusRuntimeException e) {
      return e.getStatus().getCode();
    }
  }

  @Test void workflowsRunOverTlsWithTheToken() throws Exception {
    LazarusClient c = client(ours.cert(), TOKEN);
    WorkflowFn fn = (ctx, in) -> ctx.executeActivity("Work", in).get(ctx);
    WorkflowWorker w = new WorkflowWorker(c, "wf", Map.of("t", fn)).start();
    ActivityRunner r = new ActivityRunner(c, "act", new ActivityRegistry().register("Work", (a, in) -> in)).start();
    closer.add(w::stop);
    closer.add(r::stop);
    assertEquals(Status.Code.OK, start(c));
    DescribeWorkflowRequest d = DescribeWorkflowRequest.newBuilder().setWorkflowId("w").build();
    for (long end = System.nanoTime() + 10_000_000_000L; c.frontend.describeWorkflow(d).getStatus() != WorkflowStatus.WORKFLOW_STATUS_COMPLETED; Thread.sleep(20)) {
      assertTrue(System.nanoTime() < end, "did not complete");
    }
  }

  /** Walks the service descriptors, so an rpc added later is covered without anyone remembering to. */
  @Test void everyRpcRefusesACallWithoutTheToken() throws Exception {
    ManagedChannel channel = NettyChannelBuilder.forAddress("127.0.0.1", port)
        .sslContext(GrpcSslContexts.forClient().trustManager(ours.cert().toFile()).build()).build();
    closer.add(channel::shutdownNow);
    Metadata.Key<String> key = Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);
    List<MethodDescriptor<?, ?>> methods = new ArrayList<>(FrontendGrpc.getServiceDescriptor().getMethods());
    methods.addAll(WorkerServiceGrpc.getServiceDescriptor().getMethods());
    assertEquals(9, methods.size());
    for (String header : new String[] {null, "", TOKEN, "Bearer ", "Bearer wrong-token-of-some-length", "Bearer " + TOKEN + "x",
        "Bearer " + TOKEN.substring(0, TOKEN.length() - 1)}) {
      Metadata headers = new Metadata();
      if (header != null) headers.put(key, header);
      for (MethodDescriptor<?, ?> m : methods) {
        assertEquals(Status.Code.UNAUTHENTICATED, call(m, io.grpc.ClientInterceptors.intercept(channel, MetadataUtils.newAttachHeadersInterceptor(headers))),
            m.getFullMethodName() + " with " + header);
      }
    }
    assertEquals(List.of(), store.listOpenWorkflowIds(0));
  }

  private static <Q, R> Status.Code call(MethodDescriptor<Q, R> m, io.grpc.Channel channel) {
    try {
      Q empty = m.parseRequest(java.io.InputStream.nullInputStream());
      ClientCalls.blockingUnaryCall(channel, m, CallOptions.DEFAULT.withDeadlineAfter(10, TimeUnit.SECONDS), empty);
      return Status.Code.OK;
    } catch (StatusRuntimeException e) {
      return e.getStatus().getCode();
    }
  }

  @Test void aClientThatDoesNotTrustTheCertificateRefusesToTalk() throws Exception {
    assertEquals(Status.Code.UNAVAILABLE, start(client(stranger.cert(), TOKEN)));
    assertEquals(List.of(), store.listOpenWorkflowIds(0));
  }

  /** The certificate is trusted, but was issued for 127.0.0.1, not for this name. */
  @Test void aTrustedCertificateForAnotherHostNameIsRefused() throws Exception {
    LazarusClient c = LazarusClient.connectTls("localhost", port, ours.cert(), TOKEN);
    closer.add(c);
    assertEquals(Status.Code.UNAVAILABLE, start(c));
    assertEquals(List.of(), store.listOpenWorkflowIds(0));
  }

  @Test void plaintextClientsAreNotServed() {
    LazarusClient c = LazarusClient.connect("127.0.0.1", port);
    closer.add(c);
    assertEquals(Status.Code.UNAVAILABLE, start(c));
    assertEquals(List.of(), store.listOpenWorkflowIds(0));
  }

  @Test void aWorkerWithTheWrongTokenSaysSo() throws Exception {
    List<String> logged = new CopyOnWriteArrayList<>();
    LazarusClient c = client(ours.cert(), "not-the-token-at-all");
    WorkflowWorker w = new WorkflowWorker(c, "wf", Map.of(), 1, logged::add).start();
    ActivityRunner r = new ActivityRunner(c, "act", new ActivityRegistry(), 1, logged::add).start();
    closer.add(w::stop);
    closer.add(r::stop);
    for (long end = System.nanoTime() + 10_000_000_000L; logged.size() < 2; Thread.sleep(20)) {
      assertTrue(System.nanoTime() < end, "nothing logged: " + logged);
    }
    Thread.sleep(300);
    assertEquals(2, logged.size(), "once per worker, not once per poll: " + logged);
  }

  /** A server with a bad token must not take the shard from the one that is running. */
  @Test void anUnusableTokenFailsBeforeTheShardIsTaken() {
    long fence = store.currentFence(0);
    for (String bad : new String[] {"", "short", "has a space in the middle of it"}) {
      LazarusServer.Options o = new LazarusServer.Options();
      o.store = store;
      o.authToken = bad;
      assertThrows(IllegalArgumentException.class, () -> new LazarusServer(o), bad);
    }
    assertEquals(fence, store.currentFence(0));
  }
}
