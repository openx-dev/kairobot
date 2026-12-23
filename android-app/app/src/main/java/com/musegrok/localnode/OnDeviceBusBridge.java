package com.musegrok.localnode;

import android.content.Context;
import android.content.SharedPreferences;
import android.net.nsd.NsdManager;
import android.net.nsd.NsdServiceInfo;
import android.security.keystore.KeyGenParameterSpec;
import android.security.keystore.KeyProperties;
import android.util.Base64;
import android.util.Log;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.Principal;
import java.security.PrivateKey;
import java.security.Signature;
import java.security.cert.X509Certificate;
import java.security.interfaces.RSAPublicKey;
import java.util.Calendar;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import javax.net.ssl.KeyManager;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509ExtendedKeyManager;
import javax.net.ssl.X509TrustManager;
import javax.security.auth.x500.X500Principal;

/**
 * Standalone On-Device Loopback Transport for StepX Neo Built-in Cloud LLM (`localabstract:agentbus`).
 * Enables 100% standalone phone operation on Wi-Fi or 5G without requiring any PC/Mac connection or user API key.
 */
public final class OnDeviceBusBridge {
    private static final String TAG = "KairoBusBridge";
    private static final String KEYSTORE_PROVIDER = "AndroidKeyStore";
    private static final String KEY_ALIAS = "kairobot_ondevice_bus_v1";
    private static final String KEY_ALIAS_TLS = "kairobot_ondevice_tls_v1";
    private static final String PREFS_NAME = "kairobot_bus_bridge_prefs";
    private static final String PREF_LAST_PORT = "last_loopback_port";
    private static final Object HANDSHAKE_LOCK = new Object();

    private static final int CMD_CNXN = 0x4e584e43;
    private static final int CMD_AUTH = 0x48545541;
    private static final int CMD_STLS = 0x534c5453;
    private static final int CMD_OPEN = 0x4e45504f;
    private static final int CMD_OKAY = 0x59414b4f;
    private static final int CMD_CLSE = 0x45534c43;
    private static final int CMD_WRTE = 0x45545257;

    private static final int PROTO_VERSION = 0x01000001;
    private static final int STLS_VERSION = 0x01000000;
    private static final int MAX_DATA = 1024 * 1024;

    private static final byte[] SHA1_DIGEST_INFO_PREFIX = new byte[]{
            0x30, 0x21, 0x30, 0x09, 0x06, 0x05, 0x2b, 0x0e,
            0x03, 0x02, 0x1a, 0x05, 0x00, 0x04, 0x14
    };

    private static volatile int sCachedPort = 0;

    public interface FramedChannel extends AutoCloseable {
        void writeFrame(String json) throws Exception;
        String readFrame(int pollTimeoutMs) throws Exception;
        @Override
        void close();
    }

    private OnDeviceBusBridge() {}

    public static boolean isTcpOpen(String host, int port, int timeoutMs) {
        try (Socket s = new Socket()) {
            s.connect(new InetSocketAddress(host, port), timeoutMs);
            return true;
        } catch (Throwable ignored) {
            return false;
        }
    }

    public static FramedChannel wrapTcpSocket(final Socket sock) throws IOException {
        final DataInputStream in = new DataInputStream(sock.getInputStream());
        final DataOutputStream out = new DataOutputStream(sock.getOutputStream());
        return new FramedChannel() {
            @Override
            public synchronized void writeFrame(String json) throws Exception {
                byte[] data = json.getBytes(StandardCharsets.UTF_8);
                out.writeInt(data.length);
                out.write(data);
                out.flush();
            }

            @Override
            public String readFrame(int pollTimeoutMs) throws Exception {
                sock.setSoTimeout(Math.max(250, pollTimeoutMs));
                int len = in.readInt();
                if (len <= 0 || len > 16 * 1024 * 1024) return null;
                sock.setSoTimeout(18_000);
                byte[] buf = new byte[len];
                in.readFully(buf);
                return new String(buf, StandardCharsets.UTF_8);
            }

            @Override
            public void close() {
                try {
                    sock.close();
                } catch (Throwable ignored) {
                }
            }
        };
    }

    public static boolean isAnyLocalBridgeReachable(Context ctx) {
        if (isTcpOpen("127.0.0.1", 5555, 180)) return true;
        if (isTcpOpen("127.0.0.1", 5556, 180)) return true;
        int cached = getCachedPort(ctx);
        if (cached > 0 && isTcpOpen("127.0.0.1", cached, 180)) return true;
        if (ctx != null) {
            int discovered = discoverLocalTlsPort(ctx, 450);
            if (discovered > 0 && isTcpOpen("127.0.0.1", discovered, 180)) {
                saveCachedPort(ctx, discovered);
                return true;
            }
        }
        return false;
    }

    public static FramedChannel openLocalStreamChannel(Context ctx) throws Exception {
        return openDestinationMux(ctx, "localabstract:agentbus\0");
    }

    private static MuxStreamChannel openDestinationMux(Context ctx, String destination) throws Exception {
        ensureKeyStorePairExists();
        Set<Integer> candidates = new LinkedHashSet<>();
        candidates.add(5555);
        candidates.add(5556);
        int cached = getCachedPort(ctx);
        if (cached > 0) candidates.add(cached);
        if (ctx != null) {
            int nsdPort = discoverLocalTlsPort(ctx, 550);
            if (nsdPort > 0) {
                candidates.add(nsdPort);
                saveCachedPort(ctx, nsdPort);
            }
        }

        Exception lastErr = null;
        for (int port : candidates) {
            if (!isTcpOpen("127.0.0.1", port, 280)) continue;
            try {
                MuxStreamChannel ch = connectLoopbackPort(port, destination);
                if (port > 5556) saveCachedPort(ctx, port);
                return ch;
            } catch (Exception e) {
                lastErr = e;
            }
        }
        if (lastErr != null) throw lastErr;
        throw new IllegalStateException("Local hardware AgentBus mux unreachable");
    }

    private static MuxStreamChannel connectLoopbackPort(int port, String destination) throws Exception {
        Socket activeSock;
        InputStream in;
        OutputStream out;
        int peerMaxData;

        synchronized (HANDSHAKE_LOCK) {
            Socket rawSock = new Socket();
            rawSock.connect(new InetSocketAddress("127.0.0.1", port), 2500);
            rawSock.setTcpNoDelay(true);
            rawSock.setSoTimeout(8000);
            activeSock = rawSock;
            try {
                in = activeSock.getInputStream();
                out = activeSock.getOutputStream();

                byte[] banner = "host::features=shell_v2,cmd,stat_v2\0".getBytes(StandardCharsets.UTF_8);
                sendPacket(out, CMD_CNXN, PROTO_VERSION, MAX_DATA, banner);

                Packet pkt = readPacket(in);
                if (pkt.cmd == CMD_STLS) {
                    sendPacket(out, CMD_STLS, STLS_VERSION, 0, null);
                    SSLContext sslCtx = createKeyStoreSslContext();
                    SSLSocket sslSock = (SSLSocket) sslCtx.getSocketFactory()
                            .createSocket(rawSock, "127.0.0.1", port, true);
                    sslSock.setEnabledProtocols(new String[]{"TLSv1.3"});
                    sslSock.setSoTimeout(10_000);
                    sslSock.startHandshake();
                    activeSock = sslSock;
                    in = activeSock.getInputStream();
                    out = activeSock.getOutputStream();
                    pkt = readPacket(in);
                } else if (pkt.cmd == CMD_AUTH && pkt.arg0 == 1) {
                    byte[] sig = signAuthChallenge(pkt.payload);
                    sendPacket(out, CMD_AUTH, 2, 0, sig);
                    pkt = readPacket(in);
                    if (pkt.cmd == CMD_AUTH && pkt.arg0 == 1) {
                        byte[] pubPayload = encodeAndroidRsaPublicKeyPayload();
                        sendPacket(out, CMD_AUTH, 3, 0, pubPayload);
                        activeSock.setSoTimeout(45_000);
                        pkt = readPacket(in);
                    }
                }

                if (pkt.cmd != CMD_CNXN) {
                    throw new IllegalStateException("Loopback mux handshake rejected (0x" + Integer.toHexString(pkt.cmd) + ")");
                }
                peerMaxData = pkt.arg1 > 4096 ? Math.min(pkt.arg1, 65536) : 16384;
                activeSock.setSoTimeout(0);
            } catch (Exception e) {
                try {
                    activeSock.close();
                } catch (Throwable ignored) {
                }
                throw e;
            }
        }

        try {
            MuxStreamChannel mux = new MuxStreamChannel(activeSock, in, out, peerMaxData);
            mux.openStream(destination);
            return mux;
        } catch (Exception e) {
            try {
                activeSock.close();
            } catch (Throwable ignored) {
            }
            throw e;
        }
    }

    private static final class MuxStreamChannel implements FramedChannel {
        private final Socket sock;
        private final InputStream wireIn;
        private final OutputStream wireOut;
        private final int maxChunk;
        private final int localId = 1;

        private final Object txWireLock = new Object();
        private final Object stateLock = new Object();
        private final Object rxLock = new Object();

        private int remoteId = 0;
        private boolean openOk = false;
        private boolean remoteReady = false;
        private volatile boolean closed = false;

        private byte[] rxBuf = new byte[65536];
        private int rxHead = 0;
        private int rxTail = 0;

        MuxStreamChannel(Socket sock, InputStream wireIn, OutputStream wireOut, int maxChunk) {
            this.sock = sock;
            this.wireIn = wireIn;
            this.wireOut = wireOut;
            this.maxChunk = maxChunk;

            Thread reader = new Thread(this::readerLoop, "KairoBusMuxReader");
            reader.setDaemon(true);
            reader.start();
        }

        void openStream(String destination) throws Exception {
            byte[] dst = destination.getBytes(StandardCharsets.UTF_8);
            synchronized (txWireLock) {
                sendPacket(wireOut, CMD_OPEN, localId, 0, dst);
            }
            long deadline = System.currentTimeMillis() + 6000L;
            synchronized (stateLock) {
                while (!openOk && !closed) {
                    long rem = deadline - System.currentTimeMillis();
                    if (rem <= 0) break;
                    stateLock.wait(rem);
                }
                if (!openOk) throw new IllegalStateException("Failed to open localabstract:agentbus stream");
            }
        }

        private void readerLoop() {
            try {
                while (!closed) {
                    Packet p = readPacket(wireIn);
                    if (p.cmd == CMD_OKAY) {
                        if (p.arg1 == localId) {
                            synchronized (stateLock) {
                                remoteId = p.arg0;
                                openOk = true;
                                remoteReady = true;
                                stateLock.notifyAll();
                            }
                        }
                    } else if (p.cmd == CMD_WRTE) {
                        if (p.arg1 == localId) {
                            int rId = p.arg0;
                            if (p.payload != null && p.payload.length > 0) appendRx(p.payload);
                            synchronized (txWireLock) {
                                sendPacket(wireOut, CMD_OKAY, localId, rId, null);
                            }
                        }
                    } else if (p.cmd == CMD_CLSE) {
                        if (p.arg1 == localId || p.arg1 == 0) break;
                    }
                }
            } catch (Throwable ignored) {
            } finally {
                markClosed();
            }
        }

        private void appendRx(byte[] data) {
            synchronized (rxLock) {
                int available = rxTail - rxHead;
                if (rxBuf.length - rxTail < data.length) {
                    if (available + data.length <= rxBuf.length) {
                        System.arraycopy(rxBuf, rxHead, rxBuf, 0, available);
                        rxHead = 0;
                        rxTail = available;
                    } else {
                        int newCap = Math.max(rxBuf.length * 2, available + data.length + 16384);
                        byte[] next = new byte[newCap];
                        System.arraycopy(rxBuf, rxHead, next, 0, available);
                        rxBuf = next;
                        rxHead = 0;
                        rxTail = available;
                    }
                }
                System.arraycopy(data, 0, rxBuf, rxTail, data.length);
                rxTail += data.length;
                rxLock.notifyAll();
            }
        }

        private void waitForRxBytes(int needed, int timeoutMs, boolean timeoutAsSocketTimeout) throws Exception {
            long deadline = System.currentTimeMillis() + Math.max(50, timeoutMs);
            synchronized (rxLock) {
                while ((rxTail - rxHead) < needed) {
                    if (closed) throw new EOFException("AgentBus stream closed");
                    long rem = deadline - System.currentTimeMillis();
                    if (rem <= 0) {
                        if (timeoutAsSocketTimeout) throw new SocketTimeoutException("poll timeout");
                        throw new IOException("Frame payload read timeout");
                    }
                    rxLock.wait(rem);
                }
            }
        }

        @Override
        public String readFrame(int pollTimeoutMs) throws Exception {
            waitForRxBytes(4, pollTimeoutMs, true);
            int len;
            synchronized (rxLock) {
                len = ((rxBuf[rxHead] & 0xFF) << 24)
                        | ((rxBuf[rxHead + 1] & 0xFF) << 16)
                        | ((rxBuf[rxHead + 2] & 0xFF) << 8)
                        | (rxBuf[rxHead + 3] & 0xFF);
                rxHead += 4;
            }
            if (len <= 0 || len > 16 * 1024 * 1024) return null;
            waitForRxBytes(len, 18_000, false);
            byte[] payload = new byte[len];
            synchronized (rxLock) {
                System.arraycopy(rxBuf, rxHead, payload, 0, len);
                rxHead += len;
                if (rxHead == rxTail) {
                    rxHead = 0;
                    rxTail = 0;
                }
            }
            return new String(payload, StandardCharsets.UTF_8);
        }

        @Override
        public void writeFrame(String json) throws Exception {
            byte[] body = json.getBytes(StandardCharsets.UTF_8);
            byte[] framed = new byte[4 + body.length];
            framed[0] = (byte) ((body.length >>> 24) & 0xFF);
            framed[1] = (byte) ((body.length >>> 16) & 0xFF);
            framed[2] = (byte) ((body.length >>> 8) & 0xFF);
            framed[3] = (byte) (body.length & 0xFF);
            System.arraycopy(body, 0, framed, 4, body.length);

            int offset = 0;
            while (offset < framed.length) {
                int take = Math.min(maxChunk, framed.length - offset);
                byte[] chunk = new byte[take];
                System.arraycopy(framed, offset, chunk, 0, take);
                offset += take;

                int rId;
                long deadline = System.currentTimeMillis() + 10_000L;
                synchronized (stateLock) {
                    while (!remoteReady && !closed) {
                        long rem = deadline - System.currentTimeMillis();
                        if (rem <= 0) throw new IOException("AgentBus write timeout");
                        stateLock.wait(rem);
                    }
                    if (closed) throw new EOFException("AgentBus connection closed");
                    remoteReady = false;
                    rId = remoteId;
                }
                synchronized (txWireLock) {
                    sendPacket(wireOut, CMD_WRTE, localId, rId, chunk);
                }
            }
        }

        private void markClosed() {
            closed = true;
            synchronized (stateLock) {
                stateLock.notifyAll();
            }
            synchronized (rxLock) {
                rxLock.notifyAll();
            }
        }

        @Override
        public void close() {
            if (!closed) {
                try {
                    synchronized (txWireLock) {
                        if (remoteId != 0) sendPacket(wireOut, CMD_CLSE, localId, remoteId, null);
                    }
                } catch (Throwable ignored) {
                }
            }
            markClosed();
            try {
                sock.close();
            } catch (Throwable ignored) {
            }
        }
    }

    private static final class Packet {
        int cmd, arg0, arg1;
        byte[] payload;
    }

    private static void sendPacket(OutputStream out, int cmd, int arg0, int arg1, byte[] payload) throws IOException {
        int len = payload != null ? payload.length : 0;
        int sum = 0;
        if (payload != null) {
            for (byte b : payload) sum += (b & 0xFF);
        }
        ByteBuffer hdr = ByteBuffer.allocate(24).order(ByteOrder.LITTLE_ENDIAN);
        hdr.putInt(cmd).putInt(arg0).putInt(arg1).putInt(len).putInt(sum).putInt(~cmd);
        out.write(hdr.array());
        if (len > 0) out.write(payload);
        out.flush();
    }

    private static Packet readPacket(InputStream in) throws IOException {
        byte[] hdrBytes = readExact(in, 24);
        ByteBuffer hdr = ByteBuffer.wrap(hdrBytes).order(ByteOrder.LITTLE_ENDIAN);
        Packet p = new Packet();
        p.cmd = hdr.getInt();
        p.arg0 = hdr.getInt();
        p.arg1 = hdr.getInt();
        int len = hdr.getInt();
        hdr.getInt();
        hdr.getInt();
        if (len < 0 || len > 8 * 1024 * 1024) throw new IOException("Invalid packet len: " + len);
        p.payload = len > 0 ? readExact(in, len) : new byte[0];
        return p;
    }

    private static byte[] readExact(InputStream in, int len) throws IOException {
        byte[] buf = new byte[len];
        int off = 0;
        while (off < len) {
            int n = in.read(buf, off, len - off);
            if (n < 0) throw new EOFException("EOF");
            off += n;
        }
        return buf;
    }

    private static synchronized void ensureKeyStorePairExists() throws Exception {
        KeyStore ks = KeyStore.getInstance(KEYSTORE_PROVIDER);
        ks.load(null);
        Calendar start = Calendar.getInstance();
        start.add(Calendar.DAY_OF_YEAR, -1);
        Calendar end = Calendar.getInstance();
        end.add(Calendar.YEAR, 25);

        if (!ks.containsAlias(KEY_ALIAS) || ks.getCertificate(KEY_ALIAS) == null) {
            KeyPairGenerator kpg = KeyPairGenerator.getInstance(KeyProperties.KEY_ALGORITHM_RSA, KEYSTORE_PROVIDER);
            KeyGenParameterSpec spec = new KeyGenParameterSpec.Builder(
                    KEY_ALIAS, KeyProperties.PURPOSE_SIGN | KeyProperties.PURPOSE_VERIFY)
                    .setKeySize(2048)
                    .setDigests(KeyProperties.DIGEST_NONE, KeyProperties.DIGEST_SHA1, KeyProperties.DIGEST_SHA256)
                    .setSignaturePaddings(KeyProperties.SIGNATURE_PADDING_RSA_PKCS1)
                    .setCertificateSubject(new X500Principal("CN=KairoBotOnDevice"))
                    .setCertificateSerialNumber(BigInteger.valueOf(System.currentTimeMillis()))
                    .setCertificateNotBefore(start.getTime())
                    .setCertificateNotAfter(end.getTime())
                    .build();
            kpg.initialize(spec);
            kpg.generateKeyPair();
        }

        if (!ks.containsAlias(KEY_ALIAS_TLS) || ks.getCertificate(KEY_ALIAS_TLS) == null) {
            KeyPairGenerator kpgTls = KeyPairGenerator.getInstance(KeyProperties.KEY_ALGORITHM_RSA, KEYSTORE_PROVIDER);
            KeyGenParameterSpec tlsSpec = new KeyGenParameterSpec.Builder(
                    KEY_ALIAS_TLS, KeyProperties.PURPOSE_SIGN | KeyProperties.PURPOSE_VERIFY)
                    .setKeySize(2048)
                    .setDigests(KeyProperties.DIGEST_SHA256, KeyProperties.DIGEST_SHA384, KeyProperties.DIGEST_SHA512)
                    .setSignaturePaddings(KeyProperties.SIGNATURE_PADDING_RSA_PKCS1, KeyProperties.SIGNATURE_PADDING_RSA_PSS)
                    .setCertificateSubject(new X500Principal("CN=KairoBotOnDeviceTls"))
                    .setCertificateSerialNumber(BigInteger.valueOf(System.currentTimeMillis() + 1L))
                    .setCertificateNotBefore(start.getTime())
                    .setCertificateNotAfter(end.getTime())
                    .build();
            kpgTls.initialize(tlsSpec);
            kpgTls.generateKeyPair();
        }
    }

    private static byte[] signAuthChallenge(byte[] token20) throws Exception {
        KeyStore ks = KeyStore.getInstance(KEYSTORE_PROVIDER);
        ks.load(null);
        PrivateKey privKey = (PrivateKey) ks.getKey(KEY_ALIAS, null);
        byte[] digestInfo = new byte[SHA1_DIGEST_INFO_PREFIX.length + token20.length];
        System.arraycopy(SHA1_DIGEST_INFO_PREFIX, 0, digestInfo, 0, SHA1_DIGEST_INFO_PREFIX.length);
        System.arraycopy(token20, 0, digestInfo, SHA1_DIGEST_INFO_PREFIX.length, token20.length);
        Signature sig = Signature.getInstance("NONEwithRSA");
        sig.initSign(privKey);
        sig.update(digestInfo);
        return sig.sign();
    }

    private static byte[] encodeAndroidRsaPublicKeyPayload() throws Exception {
        KeyStore ks = KeyStore.getInstance(KEYSTORE_PROVIDER);
        ks.load(null);
        RSAPublicKey pub = (RSAPublicKey) ks.getCertificate(KEY_ALIAS).getPublicKey();
        BigInteger n = pub.getModulus();
        BigInteger e = pub.getPublicExponent();
        BigInteger r32 = BigInteger.ONE.shiftLeft(32);
        BigInteger n0inv = r32.subtract(n.mod(r32).modInverse(r32)).mod(r32);
        BigInteger r2048 = BigInteger.ONE.shiftLeft(2048);
        BigInteger rr = r2048.multiply(r2048).mod(n);

        ByteBuffer struct = ByteBuffer.allocate(524).order(ByteOrder.LITTLE_ENDIAN);
        struct.putInt(64).putInt((int) n0inv.longValue()).put(toLittleEndian256(n)).put(toLittleEndian256(rr)).putInt(e.intValue());
        String b64 = Base64.encodeToString(struct.array(), Base64.NO_WRAP);
        return (b64 + " kairobot@device\0").getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] toLittleEndian256(BigInteger val) {
        byte[] be = val.toByteArray();
        byte[] le = new byte[256];
        int srcIdx = be.length - 1, dstIdx = 0;
        while (srcIdx >= 0 && dstIdx < 256) le[dstIdx++] = be[srcIdx--];
        return le;
    }

    private static SSLContext createKeyStoreSslContext() throws Exception {
        KeyStore ks = KeyStore.getInstance(KEYSTORE_PROVIDER);
        ks.load(null);
        final PrivateKey privKey = (PrivateKey) ks.getKey(KEY_ALIAS_TLS, null);
        final X509Certificate cert = (X509Certificate) ks.getCertificate(KEY_ALIAS_TLS);

        KeyManager km = new X509ExtendedKeyManager() {
            @Override public String chooseClientAlias(String[] keyType, Principal[] issuers, Socket socket) { return KEY_ALIAS_TLS; }
            @Override public String chooseEngineClientAlias(String[] keyType, Principal[] issuers, SSLEngine engine) { return KEY_ALIAS_TLS; }
            @Override public String chooseServerAlias(String keyType, Principal[] issuers, Socket socket) { return null; }
            @Override public X509Certificate[] getCertificateChain(String alias) { return new X509Certificate[]{cert}; }
            @Override public String[] getClientAliases(String keyType, Principal[] issuers) { return new String[]{KEY_ALIAS_TLS}; }
            @Override public PrivateKey getPrivateKey(String alias) { return privKey; }
            @Override public String[] getServerAliases(String keyType, Principal[] issuers) { return null; }
        };
        TrustManager tm = new X509TrustManager() {
            @Override public void checkClientTrusted(X509Certificate[] chain, String authType) {}
            @Override public void checkServerTrusted(X509Certificate[] chain, String authType) {}
            @Override public X509Certificate[] getAcceptedIssuers() { return new X509Certificate[0]; }
        };
        SSLContext ctx = SSLContext.getInstance("TLSv1.3");
        ctx.init(new KeyManager[]{km}, new TrustManager[]{tm}, null);
        return ctx;
    }

    private static int getCachedPort(Context ctx) {
        if (sCachedPort > 0) return sCachedPort;
        if (ctx == null) return 0;
        try {
            SharedPreferences sp = ctx.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE);
            int p = sp.getInt(PREF_LAST_PORT, 0);
            if (p > 0) sCachedPort = p;
            return p;
        } catch (Throwable ignored) {
            return 0;
        }
    }

    private static void saveCachedPort(Context ctx, int port) {
        sCachedPort = port;
        if (ctx == null) return;
        try {
            ctx.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE).edit().putInt(PREF_LAST_PORT, port).apply();
        } catch (Throwable ignored) {
        }
    }

    private static int discoverLocalTlsPort(Context ctx, int timeoutMs) {
        try {
            final NsdManager nsd = (NsdManager) ctx.getSystemService(Context.NSD_SERVICE);
            if (nsd == null) return 0;
            final AtomicInteger foundPort = new AtomicInteger(0);
            final CountDownLatch latch = new CountDownLatch(1);
            NsdManager.DiscoveryListener listener = new NsdManager.DiscoveryListener() {
                @Override public void onStartDiscoveryFailed(String st, int ec) { latch.countDown(); }
                @Override public void onStopDiscoveryFailed(String st, int ec) {}
                @Override public void onDiscoveryStarted(String st) {}
                @Override public void onDiscoveryStopped(String st) {}
                @Override public void onServiceLost(NsdServiceInfo si) {}
                @Override
                public void onServiceFound(NsdServiceInfo serviceInfo) {
                    nsd.resolveService(serviceInfo, new NsdManager.ResolveListener() {
                        @Override public void onResolveFailed(NsdServiceInfo si, int err) {}
                        @Override
                        public void onServiceResolved(NsdServiceInfo si) {
                            int p = si.getPort();
                            if (p > 0 && isTcpOpen("127.0.0.1", p, 180)) {
                                if (foundPort.compareAndSet(0, p)) latch.countDown();
                            }
                        }
                    });
                }
            };
            nsd.discoverServices("_adb-tls-connect._tcp.", NsdManager.PROTOCOL_DNS_SD, listener);
            try {
                latch.await(timeoutMs, TimeUnit.MILLISECONDS);
            } finally {
                try {
                    nsd.stopServiceDiscovery(listener);
                } catch (Throwable ignored) {
                }
            }
            return foundPort.get();
        } catch (Throwable t) {
            Log.d(TAG, "NSD loopback discovery skipped: " + t.getMessage());
            return 0;
        }
    }
}
