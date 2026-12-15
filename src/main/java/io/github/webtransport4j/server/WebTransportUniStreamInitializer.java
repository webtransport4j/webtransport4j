package io.github.webtransport4j.server;

/*
 * @author https://github.com/sanjomo
 * @date 24/06/26 2:05 pm
 */
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.handler.codec.quic.QuicStreamChannel;
import io.netty.util.ReferenceCountUtil;
import java.util.function.Supplier;
import org.jspecify.annotations.NonNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Initializer for unidirectional WebTransport streams. */
public final class WebTransportUniStreamInitializer extends ChannelInitializer<QuicStreamChannel> {

  private static final Logger logger =
      LoggerFactory.getLogger(WebTransportUniStreamInitializer.class);

  private final long streamType;

  public WebTransportUniStreamInitializer(long streamType) {
    this.streamType = streamType;
  }

  @Override
  protected void initChannel(@NonNull QuicStreamChannel ch) {
    if (!WebTransportUtils.hasAnySession(ch.parent())) {
      logger.warn(
          "❌ Rejecting unidirectional WebTransport stream {} without an active session",
          ch.streamId());
      ch.pipeline().addLast(DiscardInboundHandler.INSTANCE);
      WebTransportUtils.rejectStreamChannel(ch, WebTransportUtils.WT_BUFFERED_STREAM_REJECTED);
      return;
    }
    WebTransportUtils.addTrafficShapers(ch);
    ch.pipeline().addLast(new WebTransportUniStreamHeaderDecoder(this.streamType));
    Supplier<MessageDispatcher> supplier =
        ch.parent().attr(WebTransportAttributeKeys.MESSAGE_DISPATCHER_SUPPLIER).get();
    if (supplier != null) {
      ch.pipeline().addLast(supplier.get());
    } else {
      ch.pipeline().addLast(DefaultMessageDispatcher.INSTANCE);
    }
  }

  @ChannelHandler.Sharable
  private static final class DiscardInboundHandler extends ChannelInboundHandlerAdapter {

    private static final DiscardInboundHandler INSTANCE = new DiscardInboundHandler();

    @Override
    public void channelRead(@NonNull ChannelHandlerContext ctx, @NonNull Object msg) {
      ReferenceCountUtil.release(msg);
    }
  }
}
