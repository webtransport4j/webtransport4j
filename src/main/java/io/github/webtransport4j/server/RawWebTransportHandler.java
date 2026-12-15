package io.github.webtransport4j.server;

import io.github.webtransport4j.api.WebTransportMetricsListener;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.netty.channel.socket.ChannelInputShutdownEvent;
import io.netty.channel.socket.ChannelInputShutdownReadComplete;
import io.netty.handler.codec.quic.QuicChannel;
import io.netty.handler.codec.quic.QuicStreamChannel;
import io.netty.handler.codec.quic.QuicStreamType;
import io.netty.util.Attribute;
import java.io.IOException;
import org.jspecify.annotations.NonNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class RawWebTransportHandler extends ChannelDuplexHandler {

  private static final Logger logger = LoggerFactory.getLogger(RawWebTransportHandler.class);

  private static final int MAX_STREAM_HEADER_BYTES = 16;

  // Track state per handler instance (per stream)
  private boolean protocolHeaderConsumed = false;

  private boolean outboundHeaderSent = false;

  private final WebTransportUtils.PendingHeaderGuard headerGuard =
      new WebTransportUtils.PendingHeaderGuard();

  private ByteBuf cumulation = null;

  public RawWebTransportHandler() {}

  void beginClientHeaderWait(@NonNull ChannelHandlerContext ctx) {
    if (protocolHeaderConsumed || headerGuard.isRejected() || isBypassedClientHeader(ctx)) {
      return;
    }
    headerGuard.begin(ctx, "bidirectional WebTransport stream", this::releaseCumulation);
  }

  @Override
  public void handlerRemoved(@NonNull ChannelHandlerContext ctx) throws Exception {
    headerGuard.release();
    releaseCumulation();
    super.handlerRemoved(ctx);
  }

  @Override
  public void channelInactive(@NonNull ChannelHandlerContext ctx) throws Exception {
    headerGuard.release();
    releaseCumulation();
    super.channelInactive(ctx);
  }

  @Override
  public void userEventTriggered(@NonNull ChannelHandlerContext ctx, @NonNull Object evt)
      throws Exception {
    if ((evt instanceof ChannelInputShutdownEvent
            || evt instanceof ChannelInputShutdownReadComplete)
        && !protocolHeaderConsumed
        && !headerGuard.isRejected()
        && !isBypassedClientHeader(ctx)
        && (cumulation != null || headerGuard.isActive())) {
      headerGuard.reject(
          ctx,
          "bidirectional WebTransport stream closed before Session ID",
          this::releaseCumulation,
          true);
      return;
    }
    super.userEventTriggered(ctx, evt);
  }

  private static boolean isBypassedClientHeader(@NonNull ChannelHandlerContext ctx) {
    if (ctx.channel() == null) {
      return true;
    }
    Attribute<Boolean> connectStreamAttr =
        ctx.channel().attr(WebTransportAttributeKeys.CONNECT_STREAM);
    if (connectStreamAttr != null && Boolean.TRUE.equals(connectStreamAttr.get())) {
      return true;
    }
    Attribute<Boolean> serverInitiatedAttr =
        ctx.channel().attr(WebTransportAttributeKeys.SERVER_INITIATED_KEY);
    return serverInitiatedAttr != null && Boolean.TRUE.equals(serverInitiatedAttr.get());
  }

  @Override
  public void channelRead(@NonNull ChannelHandlerContext ctx, @NonNull Object msg)
      throws Exception {
    if (!(msg instanceof ByteBuf)) {
      ctx.fireChannelRead(msg);
      return;
    }
    ByteBuf data = (ByteBuf) msg;
    if (ctx.channel() instanceof QuicStreamChannel) {
      Attribute<Boolean> connectStreamAttr =
          ctx.channel().attr(WebTransportAttributeKeys.CONNECT_STREAM);
      if (connectStreamAttr != null && Boolean.TRUE.equals(connectStreamAttr.get())) {
        ctx.fireChannelRead(msg);
        return;
      }
      if (!protocolHeaderConsumed) {
        Attribute<Boolean> serverInitiatedAttr =
            ctx.channel().attr(WebTransportAttributeKeys.SERVER_INITIATED_KEY);
        Boolean serverInitiated = serverInitiatedAttr != null ? serverInitiatedAttr.get() : null;
        if (Boolean.TRUE.equals(serverInitiated)) {
          protocolHeaderConsumed = true;
        }
      }
      if (!protocolHeaderConsumed) {
        if (headerGuard.isRejected()) {
          data.release();
          return;
        }
        StreamHeader header = null;
        if (cumulation == null) {
          header = readStreamHeader(data);
        }
        if (header == null) {
          if (!headerGuard.begin(ctx, "bidirectional WebTransport stream", this::releaseCumulation)) {
            data.release();
            return;
          }
          if (!accumulateHeaderBytes(ctx, data)) {
            data.release();
            return;
          }
          header = readStreamHeader(cumulation);
          if (header == null) {
            data.release();
            return;
          }
          releaseCumulation();
        }
        if (!WebTransportUtils.initializeClientStream(ctx, header.streamType, header.sessionId)) {
          headerGuard.markRejectedAndRelease();
          releaseCumulation();
          data.release();
          return;
        }
        protocolHeaderConsumed = true;
        headerGuard.complete();
        if (!data.isReadable()) {
          data.release();
          return;
        }
      }
      if (protocolHeaderConsumed) {
        int payloadBytes = data.readableBytes();
        if (payloadBytes > 0) {
          if (!WebTransportUtils.recordStreamDataReceived(ctx, payloadBytes)) {
            data.release();
            return;
          }
        }
      }
    }
    if (!data.isReadable()) {
      data.release();
      return;
    }
    if (logger.isDebugEnabled()) {
      logger.debug("   -> Firing Body ({} bytes) to App Layer...", data.readableBytes());
    }
    // message dispatcher
    ctx.fireChannelRead(data);
  }

  private static StreamHeader readStreamHeader(@NonNull ByteBuf in) {
    in.markReaderIndex();
    long streamType = WebTransportUtils.readVariableLengthInt(in);
    if (streamType == -1) {
      in.resetReaderIndex();
      return null;
    }
    long sessionId = WebTransportUtils.readVariableLengthInt(in);
    if (sessionId == -1) {
      in.resetReaderIndex();
      return null;
    }
    return new StreamHeader(streamType, sessionId);
  }

  private static StreamHeader peekStreamHeader(@NonNull ByteBuf in) {
    in.markReaderIndex();
    StreamHeader header = readStreamHeader(in);
    in.resetReaderIndex();
    return header;
  }

  private boolean accumulateHeaderBytes(@NonNull ChannelHandlerContext ctx, @NonNull ByteBuf data) {
    if (cumulation == null) {
      cumulation =
          (ctx.alloc() != null)
              ? ctx.alloc().buffer(MAX_STREAM_HEADER_BYTES, MAX_STREAM_HEADER_BYTES)
              : Unpooled.buffer(MAX_STREAM_HEADER_BYTES, MAX_STREAM_HEADER_BYTES);
    }
    while (data.isReadable()) {
      if (cumulation.readableBytes() >= MAX_STREAM_HEADER_BYTES) {
        rejectMalformedStreamHeader(ctx);
        return false;
      }
      cumulation.writeByte(data.readByte());
      if (peekStreamHeader(cumulation) != null) {
        return true;
      }
    }
    if (cumulation.readableBytes() >= MAX_STREAM_HEADER_BYTES) {
      rejectMalformedStreamHeader(ctx);
      return false;
    }
    return true;
  }

  private void rejectMalformedStreamHeader(@NonNull ChannelHandlerContext ctx) {
    headerGuard.reject(ctx, "malformed WebTransport stream header", this::releaseCumulation, false);
  }

  private void releaseCumulation() {
    if (cumulation != null) {
      cumulation.release();
      cumulation = null;
    }
  }



  private static final class StreamHeader {
    private final long streamType;
    private final long sessionId;

    private StreamHeader(long streamType, long sessionId) {
      this.streamType = streamType;
      this.sessionId = sessionId;
    }
  }

  /**
   * Intercepts outbound write operations on the WebTransport stream. This is invoked whenever the
   * application (e.g. MessageDispatcher or custom controllers) writes data to a WebTransport stream
   * channel. It tracks and enforces WebTransport session-level flow control rules (Section 5.6 of
   * the WebTransport draft-15 spec).
   *
   * @param ctx the handler context
   * @param msg the outgoing message (normally a ByteBuf containing stream payload)
   * @param promise the channel promise for completion tracking
   */
  @Override
  public void write(
      @NonNull ChannelHandlerContext ctx, @NonNull Object msg, @NonNull ChannelPromise promise)
      throws Exception {
    // Only intercept ByteBuf payloads being written outbound on a QUIC stream channel.
    if (!(msg instanceof ByteBuf) || !(ctx.channel() instanceof QuicStreamChannel)) {
      super.write(ctx, msg, promise);
      return;
    }
    Attribute<Boolean> serverInitiatedAttr =
        ctx.channel().attr(WebTransportAttributeKeys.SERVER_INITIATED_KEY);
    Boolean serverInitiated = serverInitiatedAttr != null ? serverInitiatedAttr.get() : null;
    // For server-initiated streams, the very first write is the stream header
    // (Stream Type and Session ID). Under WebTransport specs, flow control limits
    // only apply to stream payload data and EXCLUDE the stream header bytes.
    // Therefore, we bypass flow control checks for this first write.
    if (Boolean.TRUE.equals(serverInitiated) && !outboundHeaderSent) {
      outboundHeaderSent = true;
      super.write(ctx, msg, promise);
      return;
    }
    // Retrieve the WebTransport Session ID mapped to this stream channel.
    Attribute<Long> sessionIdAttr = ctx.channel().attr(WebTransportAttributeKeys.SESSION_ID_KEY);
    Long sessionId = sessionIdAttr != null ? sessionIdAttr.get() : null;
    if (sessionId == null) {
      super.write(ctx, msg, promise);
      return;
    }
    // Retrieve the WebTransportSessionManager attached to the parent QUIC Connection Channel.
    QuicChannel quic = (QuicChannel) ctx.channel().parent();
    WebTransportSessionManager mgr = quic.attr(WebTransportAttributeKeys.WT_SESSION_MGR).get();
    if (mgr == null) {
      super.write(ctx, msg, promise);
      return;
    }
    // Retrieve the active WebTransportSession.
    NettyWebTransportSession session = mgr.get(sessionId);
    ByteBuf data = (ByteBuf) msg;
    int bytesToWrite = data.readableBytes();
    // If the session does not exist, or session-level flow control is not enabled/negotiated,
    // let the write request bypass checks and pass to the network.
    if (session == null || !session.isFlowControlEnabled()) {
      super.write(ctx, msg, promise);
      return;
    }
    long peerLimit = session.getPeerSettingsMaxData();
    // If pending writes are already queued, this write must be queued to preserve FIFO ordering,
    // or attempt to reserve bytes if queue is empty.
    if (session.hasPendingOutboundWrites() || !session.tryReserveOutboundBytes(bytesToWrite, peerLimit)) {
      session.notifyOutboundFlowControlPaused();
      // Peer is blocking us. Send WT_DATA_BLOCKED capsule (at most once per unique blocked limit).
      if (session.tryRecordDataBlockedLimit(peerLimit)) {
        logger.warn(
            "❌ Flow control: Write blocked. Write ({}) would exceed peer limit"
                + " ({}). Sending WT_DATA_BLOCKED.",
            bytesToWrite,
            peerLimit);
        WebTransportUtils.sendDataBlockedCapsule(session.getConnectStream(), peerLimit);
      }
      if (!session.enqueuePendingOutboundWrite(ctx, data, promise)) {
        // Queue full or queueing disabled; fail immediately and release buffer to avoid leaks
        try {
          data.release();
        } catch (Exception expected) {
        }
        promise.setFailure(
            new IOException(
                "Flow control limit exceeded for session "
                    + session.getSessionStreamId()
                    + ": write ("
                    + bytesToWrite
                    + ") exceeds peer limit ("
                    + peerLimit
                    + ")"));
        return;
      }
      session.drainPendingOutboundWrites();
      return;
    }
    if (!session.isOutboundFlowControlWritable()) {
      session.notifyOutboundFlowControlPaused();
    }
    // Reservation succeeded; forward the write downstream toward the QUIC network.
    super.write(ctx, msg, promise);
  }
}
