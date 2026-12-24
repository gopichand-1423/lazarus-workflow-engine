package dev.lazarus.api;

import static io.grpc.MethodDescriptor.generateFullMethodName;

/**
 * <pre>
 * WorkerService is what worker processes talk to. Polls are long polls:
 * they return has_task=false after a short server-side wait.
 * </pre>
 */
@javax.annotation.Generated(
    value = "by gRPC proto compiler",
    comments = "Source: lazarus.proto")
@io.grpc.stub.annotations.GrpcGenerated
public final class WorkerServiceGrpc {

  private WorkerServiceGrpc() {}

  public static final String SERVICE_NAME = "lazarus.v1.WorkerService";

  // Static method descriptors that strictly reflect the proto.
  private static volatile io.grpc.MethodDescriptor<dev.lazarus.api.PollRequest,
      dev.lazarus.api.WorkflowTask> getPollWorkflowTaskMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "PollWorkflowTask",
      requestType = dev.lazarus.api.PollRequest.class,
      responseType = dev.lazarus.api.WorkflowTask.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<dev.lazarus.api.PollRequest,
      dev.lazarus.api.WorkflowTask> getPollWorkflowTaskMethod() {
    io.grpc.MethodDescriptor<dev.lazarus.api.PollRequest, dev.lazarus.api.WorkflowTask> getPollWorkflowTaskMethod;
    if ((getPollWorkflowTaskMethod = WorkerServiceGrpc.getPollWorkflowTaskMethod) == null) {
      synchronized (WorkerServiceGrpc.class) {
        if ((getPollWorkflowTaskMethod = WorkerServiceGrpc.getPollWorkflowTaskMethod) == null) {
          WorkerServiceGrpc.getPollWorkflowTaskMethod = getPollWorkflowTaskMethod =
              io.grpc.MethodDescriptor.<dev.lazarus.api.PollRequest, dev.lazarus.api.WorkflowTask>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "PollWorkflowTask"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  dev.lazarus.api.PollRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  dev.lazarus.api.WorkflowTask.getDefaultInstance()))
              .setSchemaDescriptor(new WorkerServiceMethodDescriptorSupplier("PollWorkflowTask"))
              .build();
        }
      }
    }
    return getPollWorkflowTaskMethod;
  }

  private static volatile io.grpc.MethodDescriptor<dev.lazarus.api.RespondWorkflowTaskRequest,
      dev.lazarus.api.Empty> getRespondWorkflowTaskMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "RespondWorkflowTask",
      requestType = dev.lazarus.api.RespondWorkflowTaskRequest.class,
      responseType = dev.lazarus.api.Empty.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<dev.lazarus.api.RespondWorkflowTaskRequest,
      dev.lazarus.api.Empty> getRespondWorkflowTaskMethod() {
    io.grpc.MethodDescriptor<dev.lazarus.api.RespondWorkflowTaskRequest, dev.lazarus.api.Empty> getRespondWorkflowTaskMethod;
    if ((getRespondWorkflowTaskMethod = WorkerServiceGrpc.getRespondWorkflowTaskMethod) == null) {
      synchronized (WorkerServiceGrpc.class) {
        if ((getRespondWorkflowTaskMethod = WorkerServiceGrpc.getRespondWorkflowTaskMethod) == null) {
          WorkerServiceGrpc.getRespondWorkflowTaskMethod = getRespondWorkflowTaskMethod =
              io.grpc.MethodDescriptor.<dev.lazarus.api.RespondWorkflowTaskRequest, dev.lazarus.api.Empty>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "RespondWorkflowTask"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  dev.lazarus.api.RespondWorkflowTaskRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  dev.lazarus.api.Empty.getDefaultInstance()))
              .setSchemaDescriptor(new WorkerServiceMethodDescriptorSupplier("RespondWorkflowTask"))
              .build();
        }
      }
    }
    return getRespondWorkflowTaskMethod;
  }

  private static volatile io.grpc.MethodDescriptor<dev.lazarus.api.PollRequest,
      dev.lazarus.api.ActivityTask> getPollActivityTaskMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "PollActivityTask",
      requestType = dev.lazarus.api.PollRequest.class,
      responseType = dev.lazarus.api.ActivityTask.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<dev.lazarus.api.PollRequest,
      dev.lazarus.api.ActivityTask> getPollActivityTaskMethod() {
    io.grpc.MethodDescriptor<dev.lazarus.api.PollRequest, dev.lazarus.api.ActivityTask> getPollActivityTaskMethod;
    if ((getPollActivityTaskMethod = WorkerServiceGrpc.getPollActivityTaskMethod) == null) {
      synchronized (WorkerServiceGrpc.class) {
        if ((getPollActivityTaskMethod = WorkerServiceGrpc.getPollActivityTaskMethod) == null) {
          WorkerServiceGrpc.getPollActivityTaskMethod = getPollActivityTaskMethod =
              io.grpc.MethodDescriptor.<dev.lazarus.api.PollRequest, dev.lazarus.api.ActivityTask>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "PollActivityTask"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  dev.lazarus.api.PollRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  dev.lazarus.api.ActivityTask.getDefaultInstance()))
              .setSchemaDescriptor(new WorkerServiceMethodDescriptorSupplier("PollActivityTask"))
              .build();
        }
      }
    }
    return getPollActivityTaskMethod;
  }

  private static volatile io.grpc.MethodDescriptor<dev.lazarus.api.RespondActivityCompletedRequest,
      dev.lazarus.api.Empty> getRespondActivityCompletedMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "RespondActivityCompleted",
      requestType = dev.lazarus.api.RespondActivityCompletedRequest.class,
      responseType = dev.lazarus.api.Empty.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<dev.lazarus.api.RespondActivityCompletedRequest,
      dev.lazarus.api.Empty> getRespondActivityCompletedMethod() {
    io.grpc.MethodDescriptor<dev.lazarus.api.RespondActivityCompletedRequest, dev.lazarus.api.Empty> getRespondActivityCompletedMethod;
    if ((getRespondActivityCompletedMethod = WorkerServiceGrpc.getRespondActivityCompletedMethod) == null) {
      synchronized (WorkerServiceGrpc.class) {
        if ((getRespondActivityCompletedMethod = WorkerServiceGrpc.getRespondActivityCompletedMethod) == null) {
          WorkerServiceGrpc.getRespondActivityCompletedMethod = getRespondActivityCompletedMethod =
              io.grpc.MethodDescriptor.<dev.lazarus.api.RespondActivityCompletedRequest, dev.lazarus.api.Empty>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "RespondActivityCompleted"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  dev.lazarus.api.RespondActivityCompletedRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  dev.lazarus.api.Empty.getDefaultInstance()))
              .setSchemaDescriptor(new WorkerServiceMethodDescriptorSupplier("RespondActivityCompleted"))
              .build();
        }
      }
    }
    return getRespondActivityCompletedMethod;
  }

  private static volatile io.grpc.MethodDescriptor<dev.lazarus.api.RespondActivityFailedRequest,
      dev.lazarus.api.Empty> getRespondActivityFailedMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "RespondActivityFailed",
      requestType = dev.lazarus.api.RespondActivityFailedRequest.class,
      responseType = dev.lazarus.api.Empty.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<dev.lazarus.api.RespondActivityFailedRequest,
      dev.lazarus.api.Empty> getRespondActivityFailedMethod() {
    io.grpc.MethodDescriptor<dev.lazarus.api.RespondActivityFailedRequest, dev.lazarus.api.Empty> getRespondActivityFailedMethod;
    if ((getRespondActivityFailedMethod = WorkerServiceGrpc.getRespondActivityFailedMethod) == null) {
      synchronized (WorkerServiceGrpc.class) {
        if ((getRespondActivityFailedMethod = WorkerServiceGrpc.getRespondActivityFailedMethod) == null) {
          WorkerServiceGrpc.getRespondActivityFailedMethod = getRespondActivityFailedMethod =
              io.grpc.MethodDescriptor.<dev.lazarus.api.RespondActivityFailedRequest, dev.lazarus.api.Empty>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "RespondActivityFailed"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  dev.lazarus.api.RespondActivityFailedRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  dev.lazarus.api.Empty.getDefaultInstance()))
              .setSchemaDescriptor(new WorkerServiceMethodDescriptorSupplier("RespondActivityFailed"))
              .build();
        }
      }
    }
    return getRespondActivityFailedMethod;
  }

  private static volatile io.grpc.MethodDescriptor<dev.lazarus.api.HeartbeatRequest,
      dev.lazarus.api.Empty> getRecordActivityHeartbeatMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "RecordActivityHeartbeat",
      requestType = dev.lazarus.api.HeartbeatRequest.class,
      responseType = dev.lazarus.api.Empty.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<dev.lazarus.api.HeartbeatRequest,
      dev.lazarus.api.Empty> getRecordActivityHeartbeatMethod() {
    io.grpc.MethodDescriptor<dev.lazarus.api.HeartbeatRequest, dev.lazarus.api.Empty> getRecordActivityHeartbeatMethod;
    if ((getRecordActivityHeartbeatMethod = WorkerServiceGrpc.getRecordActivityHeartbeatMethod) == null) {
      synchronized (WorkerServiceGrpc.class) {
        if ((getRecordActivityHeartbeatMethod = WorkerServiceGrpc.getRecordActivityHeartbeatMethod) == null) {
          WorkerServiceGrpc.getRecordActivityHeartbeatMethod = getRecordActivityHeartbeatMethod =
              io.grpc.MethodDescriptor.<dev.lazarus.api.HeartbeatRequest, dev.lazarus.api.Empty>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "RecordActivityHeartbeat"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  dev.lazarus.api.HeartbeatRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  dev.lazarus.api.Empty.getDefaultInstance()))
              .setSchemaDescriptor(new WorkerServiceMethodDescriptorSupplier("RecordActivityHeartbeat"))
              .build();
        }
      }
    }
    return getRecordActivityHeartbeatMethod;
  }

  /**
   * Creates a new async stub that supports all call types for the service
   */
  public static WorkerServiceStub newStub(io.grpc.Channel channel) {
    io.grpc.stub.AbstractStub.StubFactory<WorkerServiceStub> factory =
      new io.grpc.stub.AbstractStub.StubFactory<WorkerServiceStub>() {
        @java.lang.Override
        public WorkerServiceStub newStub(io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
          return new WorkerServiceStub(channel, callOptions);
        }
      };
    return WorkerServiceStub.newStub(factory, channel);
  }

  /**
   * Creates a new blocking-style stub that supports unary and streaming output calls on the service
   */
  public static WorkerServiceBlockingStub newBlockingStub(
      io.grpc.Channel channel) {
    io.grpc.stub.AbstractStub.StubFactory<WorkerServiceBlockingStub> factory =
      new io.grpc.stub.AbstractStub.StubFactory<WorkerServiceBlockingStub>() {
        @java.lang.Override
        public WorkerServiceBlockingStub newStub(io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
          return new WorkerServiceBlockingStub(channel, callOptions);
        }
      };
    return WorkerServiceBlockingStub.newStub(factory, channel);
  }

  /**
   * Creates a new ListenableFuture-style stub that supports unary calls on the service
   */
  public static WorkerServiceFutureStub newFutureStub(
      io.grpc.Channel channel) {
    io.grpc.stub.AbstractStub.StubFactory<WorkerServiceFutureStub> factory =
      new io.grpc.stub.AbstractStub.StubFactory<WorkerServiceFutureStub>() {
        @java.lang.Override
        public WorkerServiceFutureStub newStub(io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
          return new WorkerServiceFutureStub(channel, callOptions);
        }
      };
    return WorkerServiceFutureStub.newStub(factory, channel);
  }

  /**
   * <pre>
   * WorkerService is what worker processes talk to. Polls are long polls:
   * they return has_task=false after a short server-side wait.
   * </pre>
   */
  public static abstract class WorkerServiceImplBase implements io.grpc.BindableService {

    /**
     * <pre>
     * A workflow task hands the worker a workflow's full history; the worker
     * replays it locally and answers with the new events it decided on.
     * </pre>
     */
    public void pollWorkflowTask(dev.lazarus.api.PollRequest request,
        io.grpc.stub.StreamObserver<dev.lazarus.api.WorkflowTask> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getPollWorkflowTaskMethod(), responseObserver);
    }

    /**
     */
    public void respondWorkflowTask(dev.lazarus.api.RespondWorkflowTaskRequest request,
        io.grpc.stub.StreamObserver<dev.lazarus.api.Empty> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getRespondWorkflowTaskMethod(), responseObserver);
    }

    /**
     */
    public void pollActivityTask(dev.lazarus.api.PollRequest request,
        io.grpc.stub.StreamObserver<dev.lazarus.api.ActivityTask> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getPollActivityTaskMethod(), responseObserver);
    }

    /**
     */
    public void respondActivityCompleted(dev.lazarus.api.RespondActivityCompletedRequest request,
        io.grpc.stub.StreamObserver<dev.lazarus.api.Empty> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getRespondActivityCompletedMethod(), responseObserver);
    }

    /**
     */
    public void respondActivityFailed(dev.lazarus.api.RespondActivityFailedRequest request,
        io.grpc.stub.StreamObserver<dev.lazarus.api.Empty> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getRespondActivityFailedMethod(), responseObserver);
    }

    /**
     */
    public void recordActivityHeartbeat(dev.lazarus.api.HeartbeatRequest request,
        io.grpc.stub.StreamObserver<dev.lazarus.api.Empty> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getRecordActivityHeartbeatMethod(), responseObserver);
    }

    @java.lang.Override public final io.grpc.ServerServiceDefinition bindService() {
      return io.grpc.ServerServiceDefinition.builder(getServiceDescriptor())
          .addMethod(
            getPollWorkflowTaskMethod(),
            io.grpc.stub.ServerCalls.asyncUnaryCall(
              new MethodHandlers<
                dev.lazarus.api.PollRequest,
                dev.lazarus.api.WorkflowTask>(
                  this, METHODID_POLL_WORKFLOW_TASK)))
          .addMethod(
            getRespondWorkflowTaskMethod(),
            io.grpc.stub.ServerCalls.asyncUnaryCall(
              new MethodHandlers<
                dev.lazarus.api.RespondWorkflowTaskRequest,
                dev.lazarus.api.Empty>(
                  this, METHODID_RESPOND_WORKFLOW_TASK)))
          .addMethod(
            getPollActivityTaskMethod(),
            io.grpc.stub.ServerCalls.asyncUnaryCall(
              new MethodHandlers<
                dev.lazarus.api.PollRequest,
                dev.lazarus.api.ActivityTask>(
                  this, METHODID_POLL_ACTIVITY_TASK)))
          .addMethod(
            getRespondActivityCompletedMethod(),
            io.grpc.stub.ServerCalls.asyncUnaryCall(
              new MethodHandlers<
                dev.lazarus.api.RespondActivityCompletedRequest,
                dev.lazarus.api.Empty>(
                  this, METHODID_RESPOND_ACTIVITY_COMPLETED)))
          .addMethod(
            getRespondActivityFailedMethod(),
            io.grpc.stub.ServerCalls.asyncUnaryCall(
              new MethodHandlers<
                dev.lazarus.api.RespondActivityFailedRequest,
                dev.lazarus.api.Empty>(
                  this, METHODID_RESPOND_ACTIVITY_FAILED)))
          .addMethod(
            getRecordActivityHeartbeatMethod(),
            io.grpc.stub.ServerCalls.asyncUnaryCall(
              new MethodHandlers<
                dev.lazarus.api.HeartbeatRequest,
                dev.lazarus.api.Empty>(
                  this, METHODID_RECORD_ACTIVITY_HEARTBEAT)))
          .build();
    }
  }

  /**
   * <pre>
   * WorkerService is what worker processes talk to. Polls are long polls:
   * they return has_task=false after a short server-side wait.
   * </pre>
   */
  public static final class WorkerServiceStub extends io.grpc.stub.AbstractAsyncStub<WorkerServiceStub> {
    private WorkerServiceStub(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      super(channel, callOptions);
    }

    @java.lang.Override
    protected WorkerServiceStub build(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      return new WorkerServiceStub(channel, callOptions);
    }

    /**
     * <pre>
     * A workflow task hands the worker a workflow's full history; the worker
     * replays it locally and answers with the new events it decided on.
     * </pre>
     */
    public void pollWorkflowTask(dev.lazarus.api.PollRequest request,
        io.grpc.stub.StreamObserver<dev.lazarus.api.WorkflowTask> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getPollWorkflowTaskMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void respondWorkflowTask(dev.lazarus.api.RespondWorkflowTaskRequest request,
        io.grpc.stub.StreamObserver<dev.lazarus.api.Empty> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getRespondWorkflowTaskMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void pollActivityTask(dev.lazarus.api.PollRequest request,
        io.grpc.stub.StreamObserver<dev.lazarus.api.ActivityTask> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getPollActivityTaskMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void respondActivityCompleted(dev.lazarus.api.RespondActivityCompletedRequest request,
        io.grpc.stub.StreamObserver<dev.lazarus.api.Empty> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getRespondActivityCompletedMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void respondActivityFailed(dev.lazarus.api.RespondActivityFailedRequest request,
        io.grpc.stub.StreamObserver<dev.lazarus.api.Empty> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getRespondActivityFailedMethod(), getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void recordActivityHeartbeat(dev.lazarus.api.HeartbeatRequest request,
        io.grpc.stub.StreamObserver<dev.lazarus.api.Empty> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getRecordActivityHeartbeatMethod(), getCallOptions()), request, responseObserver);
    }
  }

  /**
   * <pre>
   * WorkerService is what worker processes talk to. Polls are long polls:
   * they return has_task=false after a short server-side wait.
   * </pre>
   */
  public static final class WorkerServiceBlockingStub extends io.grpc.stub.AbstractBlockingStub<WorkerServiceBlockingStub> {
    private WorkerServiceBlockingStub(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      super(channel, callOptions);
    }

    @java.lang.Override
    protected WorkerServiceBlockingStub build(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      return new WorkerServiceBlockingStub(channel, callOptions);
    }

    /**
     * <pre>
     * A workflow task hands the worker a workflow's full history; the worker
     * replays it locally and answers with the new events it decided on.
     * </pre>
     */
    public dev.lazarus.api.WorkflowTask pollWorkflowTask(dev.lazarus.api.PollRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getPollWorkflowTaskMethod(), getCallOptions(), request);
    }

    /**
     */
    public dev.lazarus.api.Empty respondWorkflowTask(dev.lazarus.api.RespondWorkflowTaskRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getRespondWorkflowTaskMethod(), getCallOptions(), request);
    }

    /**
     */
    public dev.lazarus.api.ActivityTask pollActivityTask(dev.lazarus.api.PollRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getPollActivityTaskMethod(), getCallOptions(), request);
    }

    /**
     */
    public dev.lazarus.api.Empty respondActivityCompleted(dev.lazarus.api.RespondActivityCompletedRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getRespondActivityCompletedMethod(), getCallOptions(), request);
    }

    /**
     */
    public dev.lazarus.api.Empty respondActivityFailed(dev.lazarus.api.RespondActivityFailedRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getRespondActivityFailedMethod(), getCallOptions(), request);
    }

    /**
     */
    public dev.lazarus.api.Empty recordActivityHeartbeat(dev.lazarus.api.HeartbeatRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getRecordActivityHeartbeatMethod(), getCallOptions(), request);
    }
  }

  /**
   * <pre>
   * WorkerService is what worker processes talk to. Polls are long polls:
   * they return has_task=false after a short server-side wait.
   * </pre>
   */
  public static final class WorkerServiceFutureStub extends io.grpc.stub.AbstractFutureStub<WorkerServiceFutureStub> {
    private WorkerServiceFutureStub(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      super(channel, callOptions);
    }

    @java.lang.Override
    protected WorkerServiceFutureStub build(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      return new WorkerServiceFutureStub(channel, callOptions);
    }

    /**
     * <pre>
     * A workflow task hands the worker a workflow's full history; the worker
     * replays it locally and answers with the new events it decided on.
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<dev.lazarus.api.WorkflowTask> pollWorkflowTask(
        dev.lazarus.api.PollRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getPollWorkflowTaskMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<dev.lazarus.api.Empty> respondWorkflowTask(
        dev.lazarus.api.RespondWorkflowTaskRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getRespondWorkflowTaskMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<dev.lazarus.api.ActivityTask> pollActivityTask(
        dev.lazarus.api.PollRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getPollActivityTaskMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<dev.lazarus.api.Empty> respondActivityCompleted(
        dev.lazarus.api.RespondActivityCompletedRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getRespondActivityCompletedMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<dev.lazarus.api.Empty> respondActivityFailed(
        dev.lazarus.api.RespondActivityFailedRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getRespondActivityFailedMethod(), getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<dev.lazarus.api.Empty> recordActivityHeartbeat(
        dev.lazarus.api.HeartbeatRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getRecordActivityHeartbeatMethod(), getCallOptions()), request);
    }
  }

  private static final int METHODID_POLL_WORKFLOW_TASK = 0;
  private static final int METHODID_RESPOND_WORKFLOW_TASK = 1;
  private static final int METHODID_POLL_ACTIVITY_TASK = 2;
  private static final int METHODID_RESPOND_ACTIVITY_COMPLETED = 3;
  private static final int METHODID_RESPOND_ACTIVITY_FAILED = 4;
  private static final int METHODID_RECORD_ACTIVITY_HEARTBEAT = 5;

  private static final class MethodHandlers<Req, Resp> implements
      io.grpc.stub.ServerCalls.UnaryMethod<Req, Resp>,
      io.grpc.stub.ServerCalls.ServerStreamingMethod<Req, Resp>,
      io.grpc.stub.ServerCalls.ClientStreamingMethod<Req, Resp>,
      io.grpc.stub.ServerCalls.BidiStreamingMethod<Req, Resp> {
    private final WorkerServiceImplBase serviceImpl;
    private final int methodId;

    MethodHandlers(WorkerServiceImplBase serviceImpl, int methodId) {
      this.serviceImpl = serviceImpl;
      this.methodId = methodId;
    }

    @java.lang.Override
    @java.lang.SuppressWarnings("unchecked")
    public void invoke(Req request, io.grpc.stub.StreamObserver<Resp> responseObserver) {
      switch (methodId) {
        case METHODID_POLL_WORKFLOW_TASK:
          serviceImpl.pollWorkflowTask((dev.lazarus.api.PollRequest) request,
              (io.grpc.stub.StreamObserver<dev.lazarus.api.WorkflowTask>) responseObserver);
          break;
        case METHODID_RESPOND_WORKFLOW_TASK:
          serviceImpl.respondWorkflowTask((dev.lazarus.api.RespondWorkflowTaskRequest) request,
              (io.grpc.stub.StreamObserver<dev.lazarus.api.Empty>) responseObserver);
          break;
        case METHODID_POLL_ACTIVITY_TASK:
          serviceImpl.pollActivityTask((dev.lazarus.api.PollRequest) request,
              (io.grpc.stub.StreamObserver<dev.lazarus.api.ActivityTask>) responseObserver);
          break;
        case METHODID_RESPOND_ACTIVITY_COMPLETED:
          serviceImpl.respondActivityCompleted((dev.lazarus.api.RespondActivityCompletedRequest) request,
              (io.grpc.stub.StreamObserver<dev.lazarus.api.Empty>) responseObserver);
          break;
        case METHODID_RESPOND_ACTIVITY_FAILED:
          serviceImpl.respondActivityFailed((dev.lazarus.api.RespondActivityFailedRequest) request,
              (io.grpc.stub.StreamObserver<dev.lazarus.api.Empty>) responseObserver);
          break;
        case METHODID_RECORD_ACTIVITY_HEARTBEAT:
          serviceImpl.recordActivityHeartbeat((dev.lazarus.api.HeartbeatRequest) request,
              (io.grpc.stub.StreamObserver<dev.lazarus.api.Empty>) responseObserver);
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

  private static abstract class WorkerServiceBaseDescriptorSupplier
      implements io.grpc.protobuf.ProtoFileDescriptorSupplier, io.grpc.protobuf.ProtoServiceDescriptorSupplier {
    WorkerServiceBaseDescriptorSupplier() {}

    @java.lang.Override
    public com.google.protobuf.Descriptors.FileDescriptor getFileDescriptor() {
      return dev.lazarus.api.LazarusProto.getDescriptor();
    }

    @java.lang.Override
    public com.google.protobuf.Descriptors.ServiceDescriptor getServiceDescriptor() {
      return getFileDescriptor().findServiceByName("WorkerService");
    }
  }

  private static final class WorkerServiceFileDescriptorSupplier
      extends WorkerServiceBaseDescriptorSupplier {
    WorkerServiceFileDescriptorSupplier() {}
  }

  private static final class WorkerServiceMethodDescriptorSupplier
      extends WorkerServiceBaseDescriptorSupplier
      implements io.grpc.protobuf.ProtoMethodDescriptorSupplier {
    private final String methodName;

    WorkerServiceMethodDescriptorSupplier(String methodName) {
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
      synchronized (WorkerServiceGrpc.class) {
        result = serviceDescriptor;
        if (result == null) {
          serviceDescriptor = result = io.grpc.ServiceDescriptor.newBuilder(SERVICE_NAME)
              .setSchemaDescriptor(new WorkerServiceFileDescriptorSupplier())
              .addMethod(getPollWorkflowTaskMethod())
              .addMethod(getRespondWorkflowTaskMethod())
              .addMethod(getPollActivityTaskMethod())
              .addMethod(getRespondActivityCompletedMethod())
              .addMethod(getRespondActivityFailedMethod())
              .addMethod(getRecordActivityHeartbeatMethod())
              .build();
        }
      }
    }
    return result;
  }
}
