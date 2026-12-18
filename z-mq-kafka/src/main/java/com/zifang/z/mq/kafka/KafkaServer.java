package com.zifang.z.mq.kafka;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.net.InetSocketAddress;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Kafka 线协议 TCP 网关（Netty）.
 * <p>
 * 帧格式：{@code int32 length + payload}。为避免 SyncGroup / JoinGroup 等待分配时阻塞
 * Netty IO 线程，请求在独立线程池里处理，响应再切回 channel event loop 写回。
 */
public class KafkaServer {

    private static final Logger log = LogManager.getLogger(KafkaServer.class);
    private static final int MAX_FRAME_LENGTH = 64 * 1024 * 1024;

    private final KafkaConfig config;
    private final KafkaRequestHandler handler;
    private final AtomicBoolean running = new AtomicBoolean(false);

    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    private ExecutorService requestExecutor;
    private Channel serverChannel;
    private int boundPort;

    public KafkaServer(KafkaConfig config, KafkaBackend backend) {
        this.config = config;
        this.handler = new KafkaRequestHandler(config, backend, new GroupCoordinator());
    }

    public KafkaServer(KafkaConfig config, KafkaBackend backend, GroupCoordinator coordinator) {
        this.config = config;
        this.handler = new KafkaRequestHandler(config, backend, coordinator);
    }

    public void start() throws Exception {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        try {
            doStart();
        } catch (Exception | Error e) {
            // 绑定失败（如端口被占用）时回滚 running 与已创建的线程组，避免留下半启动状态
            shutdown();
            throw e;
        }
    }

    private void doStart() throws Exception {
        bossGroup = new NioEventLoopGroup(1, namedFactory("KafkaGatewayBoss"));
        workerGroup = new NioEventLoopGroup(2, namedFactory("KafkaGatewayIO"));
        requestExecutor = Executors.newCachedThreadPool(namedFactory("KafkaGatewayWorker"));

        ServerBootstrap bootstrap = new ServerBootstrap();
        bootstrap.group(bossGroup, workerGroup)
                .channel(NioServerSocketChannel.class)
                .option(ChannelOption.SO_BACKLOG, 1024)
                .option(ChannelOption.SO_REUSEADDR, true)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childOption(ChannelOption.SO_KEEPALIVE, true)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ch.pipeline().addLast("frame", new LengthFieldBasedFrameDecoder(
                                MAX_FRAME_LENGTH, 0, 4, 0, 4));
                        ch.pipeline().addLast("kafka", new KafkaInboundHandler());
                    }
                });

        ChannelFuture future = bootstrap.bind(config.getHost(), config.getPort()).sync();
        serverChannel = future.channel();
        boundPort = ((InetSocketAddress) serverChannel.localAddress()).getPort();
        if (config.getPort() == 0) {
            config.setPort(boundPort);
        }
        log.info("Kafka protocol gateway started on {}:{} (advertised {}:{})",
                config.getHost(), boundPort, config.getAdvertisedHost(), config.getAdvertisedPort());
    }

    public void shutdown() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        if (serverChannel != null) {
            serverChannel.close().syncUninterruptibly();
        }
        if (requestExecutor != null) {
            requestExecutor.shutdownNow();
        }
        if (bossGroup != null) {
            bossGroup.shutdownGracefully();
        }
        if (workerGroup != null) {
            workerGroup.shutdownGracefully();
        }
        log.info("Kafka protocol gateway stopped");
    }

    public int getBoundPort() {
        return boundPort;
    }

    public boolean isRunning() {
        return running.get();
    }

    public KafkaRequestHandler getRequestHandler() {
        return handler;
    }

    private static ThreadFactory namedFactory(final String prefix) {
        final AtomicInteger seq = new AtomicInteger();
        return r -> {
            Thread t = new Thread(r, prefix + "-" + seq.incrementAndGet());
            t.setDaemon(true);
            return t;
        };
    }

    private final class KafkaInboundHandler extends SimpleChannelInboundHandler<ByteBuf> {

        @Override
        protected void channelRead0(ChannelHandlerContext ctx, ByteBuf msg) {
            final byte[] frame = new byte[msg.readableBytes()];
            msg.readBytes(frame);
            final String remoteHost = ctx.channel().remoteAddress() instanceof InetSocketAddress
                    ? ((InetSocketAddress) ctx.channel().remoteAddress()).getAddress().getHostAddress()
                    : String.valueOf(ctx.channel().remoteAddress());
            requestExecutor.execute(() -> {
                byte[] response = null;
                try {
                    response = handler.handle(frame, remoteHost);
                } catch (Throwable t) {
                    log.warn("Kafka request handling failed: {}", t.getMessage());
                }
                if (response == null) {
                    return;
                }
                final byte[] payload = response;
                ctx.channel().eventLoop().execute(() -> {
                    if (!ctx.channel().isActive()) {
                        return;
                    }
                    ByteBuf out = ctx.alloc().buffer(4 + payload.length);
                    out.writeInt(payload.length);
                    out.writeBytes(payload);
                    ctx.writeAndFlush(out);
                });
            });
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            String msg = cause == null ? "" : String.valueOf(cause.getMessage());
            if (!msg.contains("Connection reset")) {
                log.debug("Kafka connection error: {}", msg);
            }
            ctx.close();
        }
    }

    static ByteBuf frame(byte[] payload) {
        ByteBuf buf = Unpooled.buffer(4 + payload.length);
        buf.writeInt(payload.length);
        buf.writeBytes(payload);
        return buf;
    }
}
