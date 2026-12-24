package dev.lazarus.api;

import static io.grpc.MethodDescriptor.generateFullMethodName;

/**
 * <pre>
 * Frontend is the client-facing API.
 * </pre>
 */
@javax.annotation.Generated(
    value = "by gRPC proto compiler",
    comments = "Source: lazarus.proto")
@io.grpc.stub.annotations.GrpcGenerated
public final class FrontendGrpc {

  private FrontendGrpc() {}

  public static final String SERVICE_NAME = "lazarus.v1.Frontend";

  // Static method descriptors that strictly reflect the proto.
  private static volatile io.grpc.MethodDescriptor<dev.lazarus.api.StartWorkflowRequest,
      dev.lazarus.api.StartWorkflowResponse> getStartWorkflowMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "StartWorkflow",
      requestType = dev.lazarus.api.StartWorkflowRequest.class,
      responseType = dev.lazarus.api.StartWorkflowResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<dev.lazarus.api.StartWorkflowRequest,
      dev.lazarus.api.StartWorkflowResponse> getStartWorkflowMethod() {
    io.grpc.MethodDescriptor<dev.lazarus.api.StartWorkflowRequest, dev.lazarus.api.StartWorkflowResponse> getStartWorkflowMethod;
    if ((getStartWorkflowMethod = FrontendGrpc.getStartWorkflowMethod) == null) {
      synchronized (FrontendGrpc.class) {
        if ((getStartWorkflowMethod = FrontendGrpc.getStartWorkflowMethod) == null) {
          FrontendGrpc.getStartWorkflowMethod = getStartWorkflowMethod =
              io.grpc.MethodDescriptor.<dev.lazarus.api.StartWorkflowRequest, dev.lazarus.api.StartWorkflowResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "StartWorkflow"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  dev.lazarus.api.StartWorkflowRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  dev.lazarus.api.StartWorkflowResponse.getDefaultInstance()))
              .setSchemaDescriptor(new FrontendMethodDescriptorSupplier("StartWorkflow"))
              .build();
        }
      }
    }
    return getStartWorkflowMethod;
  }

  private static volatile io.grpc.MethodDescriptor<dev.lazarus.api.DescribeWorkflowRequest,
      dev.lazarus.api.DescribeWorkflowResponse> getDescribeWorkflowMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "DescribeWorkflow",
      requestType = dev.lazarus.api.DescribeWorkflowRequest.class,
      responseType = dev.lazarus.api.DescribeWorkflowResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<dev.lazarus.api.DescribeWorkflowRequest,
      dev.lazarus.api.DescribeWorkflowResponse> getDescribeWorkflowMethod() {
    io.grpc.MethodDescriptor<dev.lazarus.api.DescribeWorkflowRequest, dev.lazarus.api.DescribeWorkflowResponse> getDescribeWorkflowMethod;
    if ((getDescribeWorkflowMethod = FrontendGrpc.getDescribeWorkflowMethod) == null) {
      synchronized (FrontendGrpc.class) {
        if ((getDescribeWorkflowMethod = FrontendGrpc.getDescribeWorkflowMethod) == null) {
          FrontendGrpc.getDescribeWorkflowMethod = getDescribeWorkflowMethod =
              io.grpc.MethodDescriptor.<dev.lazarus.api.DescribeWorkflowRequest, dev.lazarus.api.DescribeWorkflowResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "DescribeWorkflow"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  dev.lazarus.api.DescribeWorkflowRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  dev.lazarus.api.DescribeWorkflowResponse.getDefaultInstance()))
              .setSchemaDescriptor(new FrontendMethodDescriptorSupplier("DescribeWorkflow"))
              .build();
        }
      }
    }
    return getDescribeWorkflowMethod;
  }

  private static volatile io.grpc.MethodDescriptor<dev.lazarus.api.GetHistoryRequest,
      dev.lazarus.api.GetHistoryResponse> getGetHistoryMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "GetHistory",
      requestType = dev.lazarus.api.GetHistoryRequest.class,
      responseType = dev.lazarus.api.GetHistoryResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<dev.lazarus.api.GetHistoryRequest,
      dev.lazarus.api.GetHistoryResponse> getGetHistoryMethod() {
    io.grpc.MethodDescriptor<dev.lazarus.api.GetHistoryRequest, dev.lazarus.api.GetHistoryResponse> getGetHistoryMethod;
    if ((getGetHistoryMethod = FrontendGrpc.getGetHistoryMethod) == null) {
      synchronized (FrontendGrpc.class) {
        if ((getGetHistoryMethod = FrontendGrpc.getGetHistoryMethod) == null) {
          FrontendGrpc.getGetHistoryMethod = getGetHistoryMethod =
              io.grpc.MethodDescriptor.<dev.lazarus.api.GetHistoryRequest, dev.lazarus.api.GetHistoryResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "GetHistory"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  dev.lazarus.api.GetHistoryRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  dev.lazarus.api.GetHistoryResponse.getDefaultInstance()))
              .setSchemaDescriptor(new FrontendMethodDescriptorSupplier("GetHistory"))
              .build();
        }
      }
    }
    return getGetHistoryMethod;
  }

  /**
   * Creates a new async stub that supports all call types for the service
   */
  public static FrontendStub newStub(io.grpc.Channel channel) {
    io.grpc.stub.AbstractStub.StubFactory<FrontendStub> factory =
      new io.grpc.stub.AbstractStub.StubFactory<FrontendStub>() {
        @java.lang.Override
        public FrontendStub newStub(io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
          return new FrontendStub(channel, callOptions);
        }
      };
    return FrontendStub.newStub(factory, channel);
  }

  /**
   * Creates a new blocking-style stub that supports unary and streaming output calls on the service
   */
  public static FrontendBlockingStub newBlockingStub(
      io.grpc.Channel channel) {
    io.grpc.stub.AbstractStub.StubFactory<FrontendBlockingStub> factory =
      new io.grpc.stub.AbstractStub.StubFactory<FrontendBlockingStub>() {
        @java.lang.Override
        public FrontendBlockingStub newStub(io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
          return new FrontendBlockingStub(channel, callOptions);
        }
      };
    return FrontendBlockingStub.newStub(factory, channel);
  }

  /**
   * Creates a new ListenableFuture-style stub that supports unary calls on the service
   */
  public static FrontendFutureStub newFutureStub(
      io.grpc.Channel channel) {
    io.grpc.stub.AbstractStub.StubFactory<FrontendFutureStub> factory =
      new io.grpc.stub.AbstractStub.StubFactory<FrontendFutureStub>() {
        @java.lang.Override
        public FrontendFutureStub newStub(io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
          return new FrontendFutureStub(channel, callOptions);
        }
      };
    return FrontendFutureStub.newStub(factory, channel);
  }

  /**
   * <pre>
   * Frontend is the client-facing API.
   * </pre>
   */
  public static abstract class FrontendImplBase implements io.grpc.BindableService {

    /**
     * <pre>
     * StartWorkflow creates a workflow. Fails with ALREADY_EXISTS if the id is taken.
     * </pre>
     */
    public void startWorkflow(dev.lazarus.api.StartWorkflowRequest request,
        io.grpc.stub.StreamObserver<dev.lazarus.api.StartWorkflowResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getStartWorkflowMethod(), responseObserver);
    }

    /**
     */
    public void describeWorkflow(dev.lazarus.api.DescribeWorkflowRequest request,
        io.grpc.stub.StreamObserver<dev.lazarus.api.DescribeWorkflowResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getDescribeWorkflowMethod(), responseObserver);
    }

    /**
     */
    public void getHistory(dev.lazarus.api.GetHistoryRequest request,
        io.grpc.stub.StreamObserver<dev.lazarus.api.GetHistoryResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getGetHistoryMethod(), responseObserver);
    }

    @java.lang.Override public final io.grpc.ServerServiceDefinition bindService() {
      return io.grpc.ServerServiceDefinition.builder(getServiceDescriptor())
          .addMethod(
            getStartWorkflowMethod(),
            io.grpc.stub.ServerCalls.asyncUnaryCall(
              new MethodHandlers<
                dev.lazarus.api.StartWorkflowRequest,
                dev.lazarus.api.StartWorkflowResponse>(
                  this, METHODID_START_WORKFLOW)))
          .addMethod(
            getDescribeWorkflowMethod(),
            io.grpc.stub.ServerCalls.asyncUnaryCall(
              new MethodHandlers<
                dev.lazarus.api.DescribeWorkflowRequest,
                dev.lazarus.api.DescribeWorkflowResponse>(
                  this, METHODID_DESCRIBE_WORKFLOW)))
          .addMethod(
            getGetHistoryMethod(),
            io.grpc.stub.ServerCalls.asyncUnaryCall(
              new MethodHandlers<
                dev.lazarus.api.GetHistoryRequest,
                dev.lazarus.api.GetHistoryResponse>(
                  this, METHODID_GET_HISTORY)))
          .build();
    }
  }

  /**
   * <pre>
   * Frontend is the client-facing API.
   * </pre>
   */
  public static final class FrontendStub extends io.grpc.stub.AbstractAsyncStub<FrontendStub> {
    private FrontendStub(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      super(channel, callOptions);
    }

    @java.lang.Override
    protected FrontendStub build(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      return new FrontendStub(channel, callOptions);
    }

    /**
     * <pre>
     * StartWorkflow creates a workflow. Fails with ALREADY_EXISTS if the id is taken.
     * </pre>
     */
    public void startWorkflow(dev.lazarus.api.StartWorkflowRequest request,
        io.grpc.stub.StreamObserver<dev.lazarus.api.StartWorkflowResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getStartWorkflowMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void describeWorkflow(dev.lazarus.api.DescribeWorkflowRequest request,
        io.grpc.stub.StreamObserver<dev.lazarus.api.DescribeWorkflowResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getDescribeWorkflowMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void getHistory(dev.lazarus.api.GetHistoryRequest request,
        io.grpc.stub.StreamObserver<dev.lazarus.api.GetHistoryResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getGetHistoryMethod(), getCallOptions()), request, responseObserver);
    }
  }

  /**
   * <pre>
   * Frontend is the client-facing API.
   * </pre>
   */
  public static final class FrontendBlockingStub extends io.grpc.stub.AbstractBlockingStub<FrontendBlockingStub> {
    private FrontendBlockingStub(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      super(channel, callOptions);
    }

    @java.lang.Override
    protected FrontendBlockingStub build(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      return new FrontendBlockingStub(channel, callOptions);
    }

    /**
     * <pre>
     * StartWorkflow creates a workflow. Fails with ALREADY_EXISTS if the id is taken.
     * </pre>
     */
    public dev.lazarus.api.StartWorkflowResponse startWorkflow(dev.lazarus.api.StartWorkflowRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getStartWorkflowMethod(), getCallOptions(), request);
    }

    /**
     */
    public dev.lazarus.api.DescribeWorkflowResponse describeWorkflow(dev.lazarus.api.DescribeWorkflowRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getDescribeWorkflowMethod(), getCallOptions(), request);
    }

    /**
     */
    public dev.lazarus.api.GetHistoryResponse getHistory(dev.lazarus.api.GetHistoryRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getGetHistoryMethod(), getCallOptions(), request);
    }
  }

  /**
   * <pre>
   * Frontend is the client-facing API.
   * </pre>
   */
  public static final class FrontendFutureStub extends io.grpc.stub.AbstractFutureStub<FrontendFutureStub> {
    private FrontendFutureStub(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      super(channel, callOptions);
    }

    @java.lang.Override
    protected FrontendFutureStub build(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      return new FrontendFutureStub(channel, callOptions);
    }

    /**
     * <pre>
     * StartWorkflow creates a workflow. Fails with ALREADY_EXISTS if the id is taken.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<dev.lazarus.api.StartWorkflowResponse> startWorkflow(
        dev.lazarus.api.StartWorkflowRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getStartWorkflowMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<dev.lazarus.api.DescribeWorkflowResponse> describeWorkflow(
        dev.lazarus.api.DescribeWorkflowRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getDescribeWorkflowMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<dev.lazarus.api.GetHistoryResponse> getHistory(
        dev.lazarus.api.GetHistoryRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getGetHistoryMethod(), getCallOptions()), request);
    }
  }

  private static final int METHODID_START_WORKFLOW = 0;
  private static final int METHODID_DESCRIBE_WORKFLOW = 1;
  private static final int METHODID_GET_HISTORY = 2;

  private static final class MethodHandlers<Req, Resp> implements
      io.grpc.stub.ServerCalls.UnaryMethod<Req, Resp>,
      io.grpc.stub.ServerCalls.ServerStreamingMethod<Req, Resp>,
      io.grpc.stub.ServerCalls.ClientStreamingMethod<Req, Resp>,
      io.grpc.stub.ServerCalls.BidiStreamingMethod<Req, Resp> {
    private final FrontendImplBase serviceImpl;
    private final int methodId;

    MethodHandlers(FrontendImplBase serviceImpl, int methodId) {
      this.serviceImpl = serviceImpl;
      this.methodId = methodId;
    }

    @java.lang.Override
    @java.lang.SuppressWarnings("unchecked")
    public void invoke(Req request, io.grpc.stub.StreamObserver<Resp> responseObserver) {
      switch (methodId) {
        case METHODID_START_WORKFLOW:
          serviceImpl.startWorkflow((dev.lazarus.api.StartWorkflowRequest) request,
              (io.grpc.stub.StreamObserver<dev.lazarus.api.StartWorkflowResponse>) responseObserver);
          break;
        case METHODID_DESCRIBE_WORKFLOW:
          serviceImpl.describeWorkflow((dev.lazarus.api.DescribeWorkflowRequest) request,
              (io.grpc.stub.StreamObserver<dev.lazarus.api.DescribeWorkflowResponse>) responseObserver);
          break;
        case METHODID_GET_HISTORY:
          serviceImpl.getHistory((dev.lazarus.api.GetHistoryRequest) request,
              (io.grpc.stub.StreamObserver<dev.lazarus.api.GetHistoryResponse>) responseObserver);
          break;
        default:
          throw new AssertionError();
      }
    }

    @java.lang.Override
    @java.lang.SuppressWarnings("unchecked")
    public io.grpc.stub.StreamObserver<Req> invoke(
        io.grpc.stub.StreamObserver<Resp> responseObserver) {
      switch (methodId) {
        default:
          throw new AssertionError();
      }
    }
  }

  private static abstract class FrontendBaseDescriptorSupplier
      implements io.grpc.protobuf.ProtoFileDescriptorSupplier, io.grpc.protobuf.ProtoServiceDescriptorSupplier {
    FrontendBaseDescriptorSupplier() {}

    @java.lang.Override
    public com.google.protobuf.Descriptors.FileDescriptor getFileDescriptor() {
      return dev.lazarus.api.LazarusProto.getDescriptor();
    }

    @java.lang.Override
    public com.google.protobuf.Descriptors.ServiceDescriptor getServiceDescriptor() {
      return getFileDescriptor().findServiceByName("Frontend");
    }
  }

  private static final class FrontendFileDescriptorSupplier
      extends FrontendBaseDescriptorSupplier {
    FrontendFileDescriptorSupplier() {}
  }

  private static final class FrontendMethodDescriptorSupplier
      extends FrontendBaseDescriptorSupplier
      implements io.grpc.protobuf.ProtoMethodDescriptorSupplier {
    private final String methodName;

    FrontendMethodDescriptorSupplier(String methodName) {
      this.methodName = methodName;
    }

    @java.lang.Override
    public com.google.protobuf.Descriptors.MethodDescriptor getMethodDescriptor() {
      return getServiceDescriptor().findMethodByName(methodName);
    }
  }

  private static volatile io.grpc.ServiceDescriptor serviceDescriptor;

  public static io.grpc.ServiceDescriptor getServiceDescriptor() {
    io.grpc.ServiceDescriptor result = serviceDescriptor;
    if (result == null) {
      synchronized (FrontendGrpc.class) {
        result = serviceDescriptor;
        if (result == null) {
          serviceDescriptor = result = io.grpc.ServiceDescriptor.newBuilder(SERVICE_NAME)
              .setSchemaDescriptor(new FrontendFileDescriptorSupplier())
              .addMethod(getStartWorkflowMethod())
              .addMethod(getDescribeWorkflowMethod())
              .addMethod(getGetHistoryMethod())
              .build();
        }
      }
    }
    return result;
  }
}
