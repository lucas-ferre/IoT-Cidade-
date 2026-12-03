import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.MulticastSocket;
import java.net.NetworkInterface;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.time.Instant;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import smartcity.Messages;

public class sensor {
    // ====================================================================
    // CONFIGURAÇÕES DE REDE E IDENTIFICAÇÃO
    // ====================================================================
    private static final String[][] SECTORS = {
        {"Pici", "pici"},
        {"Benfica", "benfica"},
        {"Porangabussu", "porangabussu"}
    };
    private static final int DEVICE_COUNT = Math.max(
        1,
        Math.min(100, Integer.parseInt(System.getenv().getOrDefault("JAVA_DEVICE_COUNT", "9")))
    );
    private static final Map<String, DeviceState> DEVICES = new ConcurrentHashMap<>();
    private static final List<String> DEVICE_ORDER = new CopyOnWriteArrayList<>();
    private static final Object COMMAND_LOCK = new Object();
    private static final Map<String, Long> RECENT_COMMANDS = new HashMap<>();

    private static final String GATEWAY_HOST = System.getenv().getOrDefault("GATEWAY_HOST", "gateway");
    private static final String DEVICE_HOSTNAME;
    static {
        String h = "sensor_semaforo";
        try {
            h = InetAddress.getLocalHost().getHostName();
        } catch (Exception ignored) {
        }
        DEVICE_HOSTNAME = h;
    }

    private static final int UDP_MAX_RETRIES = 3;
    private static final DatagramSocket DISC_SOCKET;
    static {
        try {
            DISC_SOCKET = new DatagramSocket();
        } catch (SocketException e) {
            throw new ExceptionInInitializerError(
                "Falha ao criar socket UDP de descoberta: " + e.getMessage()
            );
        }
    }

    private static final int GATEWAY_TELEMETRY_PORT = 5000;
    private static final int GATEWAY_DISCOVERY_PORT = 5002;
    private static final int CONTROL_TCP_PORT = 5003;
    private static final String MULTICAST_GROUP = "239.0.0.1";
    private static final int MULTICAST_PORT = 5005;

    private static final long RETRY_BASE_DELAY_MS = 200L;
    private static final long RETRY_MAX_DELAY_MS = 1_500L;
    private static final long TELEMETRY_JITTER_MS = 350L;
    private static final long DISCOVERY_PROBE_JITTER_MS = 2_000L;
    private static final long HEARTBEAT_INTERVAL_MS = envSecondsToMillis(
        "SENSOR_HEARTBEAT_INTERVAL_SECS", 10.0, 1_000L
    );
    private static final long HEARTBEAT_JITTER_MS = envSecondsToMillis(
        "SENSOR_HEARTBEAT_JITTER_SECS", 2.0, 0L
    );

    private static final int MAX_TCP_FRAME_BYTES = 1024 * 1024;
    private static final int TCP_SOCKET_TIMEOUT_MS = 3_000;
    private static final int MAX_CONTROL_CLIENTS = 32;
    private static final int MAX_RECENT_COMMANDS = 4096;
    private static final int MAX_COMMAND_ID_LENGTH = 128;
    private static final int MIN_CONTROL_FREQUENCY_SECS = 1;
    private static final int MAX_CONTROL_FREQUENCY_SECS = 60;
    private static final long CONTROL_COMMAND_MAX_AGE_MS = envSecondsToMillis(
        "CONTROL_COMMAND_MAX_AGE_SECS", 300.0, 1_000L
    );
    private static final long CONTROL_COMMAND_MAX_FUTURE_SKEW_MS = envSecondsToMillis(
        "CONTROL_COMMAND_MAX_FUTURE_SKEW_SECS", 30.0, 0L
    );
    private static final long COMMAND_REPLAY_WINDOW_NANOS = TimeUnit.MILLISECONDS.toNanos(
        CONTROL_COMMAND_MAX_AGE_MS + CONTROL_COMMAND_MAX_FUTURE_SKEW_MS + 1_000L
    );

    private static final long THRESHOLD_SCAN_INTERVAL_MS = 1_000L;
    private static final long THRESHOLD_EVENT_COOLDOWN_MS = 3_000L;
    private static final int TRAFFIC_QUEUE_THRESHOLD = Integer.parseInt(
        System.getenv().getOrDefault("TRAFFIC_QUEUE_THRESHOLD", "35")
    );

    private static volatile boolean keepRunning = true;
    private static volatile ServerSocket activeServerSocket;
    private static volatile MulticastSocket activeMulticastSocket;

    private static class DeviceState {
        final String deviceId;
        final String sector;
        volatile int currentStatus = Messages.DeviceStatus.STATUS_ON_VALUE;
        volatile int frequencySecs = 5;
        volatile long nextSendAtMillis = 0L;
        volatile long nextThresholdCheckAtMillis = 0L;
        volatile long lastThresholdSendAtMillis = 0L;

        DeviceState(String deviceId, String sector) {
            this.deviceId = deviceId;
            this.sector = sector;
        }
    }

    private static class UdpSendResult {
        final boolean success;
        final String errorMessage;

        private UdpSendResult(boolean success, String errorMessage) {
            this.success = success;
            this.errorMessage = errorMessage;
        }

        static UdpSendResult ok() {
            return new UdpSendResult(true, "");
        }

        static UdpSendResult failed(String errorMessage) {
            return new UdpSendResult(false, errorMessage);
        }
    }

    static {
        for (int i = 0; i < DEVICE_COUNT; i++) {
            int sectorIdx = i % SECTORS.length;
            int sectorOrdinal = (i / SECTORS.length) + 1;
            String deviceId = "semaforo_" + SECTORS[sectorIdx][1] + "_"
                + String.format("%02d", sectorOrdinal);
            DeviceState device = new DeviceState(deviceId, SECTORS[sectorIdx][0]);
            DEVICES.put(deviceId, device);
            DEVICE_ORDER.add(deviceId);
        }
    }

    public static void main(String[] args) {
        System.out.println("============================================================");
        System.out.println("[Java] Frota de semáforos iniciada (Arquitetura Multiplexada).");
        for (String deviceId : DEVICE_ORDER) {
            DeviceState device = DEVICES.get(deviceId);
            System.out.println("       Dispositivo=" + device.deviceId + " | Setor=" + device.sector);
        }
        System.out.println("============================================================");

        final Thread mainThread = Thread.currentThread();
        final Thread tcpThread = new Thread(sensor::startTcpServer, "java-tcp-control");
        final Thread multicastThread = new Thread(sensor::startMulticastListener, "java-multicast");
        final Thread heartbeatThread = new Thread(sensor::startHeartbeatLoop, "java-heartbeat");
        tcpThread.setDaemon(true);
        multicastThread.setDaemon(true);
        heartbeatThread.setDaemon(true);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            keepRunning = false;
            closeQuietly(activeServerSocket);
            closeQuietly(activeMulticastSocket);
            tcpThread.interrupt();
            multicastThread.interrupt();
            heartbeatThread.interrupt();
            mainThread.interrupt();
            try {
                mainThread.join(1_500L);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            for (DeviceState device : DEVICES.values()) {
                synchronized (device) {
                    device.currentStatus = Messages.DeviceStatus.STATUS_OFF_VALUE;
                }
            }
            sendDiscovery(true);
            DISC_SOCKET.close();
            System.out.println("[Java:Teardown] Encerramento gracioso concluído com STATUS_OFF.");
        }, "java-shutdown-hook"));

        tcpThread.start();
        multicastThread.start();
        heartbeatThread.start();

        sendDiscovery(false);
        runTelemetryLoop();
    }

    private static void closeQuietly(AutoCloseable resource) {
        if (resource != null) {
            try {
                resource.close();
            } catch (Exception ignored) {
            }
        }
    }

    // ====================================================================
    // ROTINAS DE PROTOCOLO E COMUNICAÇÃO
    // ====================================================================

    private static long retryDelayMillis(int attempt) {
        long delay = RETRY_BASE_DELAY_MS;
        for (int i = 0; i < attempt; i++) {
            delay *= 2;
            if (delay >= RETRY_MAX_DELAY_MS) {
                delay = RETRY_MAX_DELAY_MS;
                break;
            }
        }
        return delay + ThreadLocalRandom.current().nextInt((int) RETRY_BASE_DELAY_MS + 1);
    }

    private static long telemetryDelayMillis(int frequencySecs) {
        return (frequencySecs * 1000L) + ThreadLocalRandom.current().nextInt((int) TELEMETRY_JITTER_MS + 1);
    }

    private static long envSecondsToMillis(String name, double defaultValue, long minMillis) {
        String raw = System.getenv().getOrDefault(name, Double.toString(defaultValue));
        try {
            double parsed = Double.parseDouble(raw);
            if (!Double.isFinite(parsed)) {
                throw new NumberFormatException("non-finite");
            }
            return Math.max(minMillis, Math.round(parsed * 1000.0));
        } catch (NumberFormatException e) {
            System.err.println("[Java:Config] Valor inválido para " + name + "='" + raw
                + "'. Usando padrão " + defaultValue + "s.");
            return Math.max(minMillis, Math.round(defaultValue * 1000.0));
        }
    }

    private static long heartbeatDelayMillis() {
        long jitter = HEARTBEAT_JITTER_MS <= 0L
            ? 0L
            : (long) (ThreadLocalRandom.current().nextDouble() * ((double) HEARTBEAT_JITTER_MS + 1.0));
        return HEARTBEAT_INTERVAL_MS + jitter;
    }

    private static int sampleQueueLength() {
        return 5 + ThreadLocalRandom.current().nextInt(46);
    }

    private static String queueThresholdReason(int queueLength) {
        if (queueLength >= TRAFFIC_QUEUE_THRESHOLD) {
            return "queue_length=" + queueLength + " >= " + TRAFFIC_QUEUE_THRESHOLD;
        }
        return null;
    }

    private static String cleanNetworkError(Exception e) {
        String message = e.getMessage();
        if (message == null || message.isBlank()) {
            return e.getClass().getSimpleName();
        }
        String gatewayPrefix = GATEWAY_HOST + ": ";
        if (message.startsWith(gatewayPrefix)) {
            return message.substring(gatewayPrefix.length());
        }
        return message;
    }

    private static String formatDelaySeconds(long delayMillis) {
        return String.format(Locale.ROOT, "%.2fs", delayMillis / 1000.0);
    }

    private static boolean waitDiscoveryProbeJitter() {
        long delay = ThreadLocalRandom.current().nextInt((int) DISCOVERY_PROBE_JITTER_MS + 1);
        System.out.println("[Java:Multicast] Jitter de redescoberta: " + delay + " ms.");
        try {
            Thread.sleep(delay);
            return keepRunning;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private static UdpSendResult sendUdpWithRetry(
        DatagramSocket socket,
        byte[] buf,
        int port,
        boolean singleAttempt
    ) {
        String lastError = "falha desconhecida";
        int maxAttempts = singleAttempt ? 1 : UDP_MAX_RETRIES;

        for (int attempt = 0; attempt < maxAttempts; attempt++) {
            try {
                InetAddress gatewayAddr = InetAddress.getByName(GATEWAY_HOST);
                socket.send(new DatagramPacket(buf, buf.length, gatewayAddr, port));
                return UdpSendResult.ok();
            } catch (Exception e) {
                lastError = cleanNetworkError(e);
                if (attempt == maxAttempts - 1 || !keepRunning) {
                    if (!singleAttempt) {
                        System.err.println("[sensor_semaforo] | [Sensor Java:Retry] Falha UDP porta "
                            + port + " (tentativa " + (attempt + 1) + "/" + maxAttempts
                            + "): " + lastError + ". Todas as tentativas esgotadas.");
                    }
                    break;
                }

                long delay = retryDelayMillis(attempt);
                System.err.println("[sensor_semaforo] | [Sensor Java:Retry] Falha UDP porta "
                    + port + " (tentativa " + (attempt + 1) + "/" + maxAttempts
                    + "): " + lastError + ". Retry em " + formatDelaySeconds(delay) + ".");
                try {
                    Thread.sleep(delay);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return UdpSendResult.failed(lastError);
                }
            }
        }

        return UdpSendResult.failed(lastError);
    }

    private static synchronized void sendDiscovery(boolean singleAttempt) {
        for (String deviceId : DEVICE_ORDER) {
            sendDiscovery(deviceId, singleAttempt);
        }
    }

    private static synchronized void sendDiscovery(String deviceId, boolean singleAttempt) {
        DeviceState device = DEVICES.get(deviceId);
        if (device == null || DISC_SOCKET.isClosed()) {
            return;
        }

        try {
            int statusSnapshot;
            synchronized (device) {
                statusSnapshot = device.currentStatus;
            }
            Messages.DiscoveryResponse disc = Messages.DiscoveryResponse.newBuilder()
                .setMessageId("DISC-" + device.deviceId + "-" + System.currentTimeMillis() + "-"
                    + UUID.randomUUID().toString().substring(0, 6))
                .setTimestamp(Instant.now().getEpochSecond())
                .setDeviceId(device.deviceId)
                .setType(Messages.DeviceType.DEVICE_TYPE_TRAFFIC_LIGHT)
                .setIpAddress(DEVICE_HOSTNAME)
                .setControlPort(CONTROL_TCP_PORT)
                .setIsControllable(true)
                .setInitialStatus(Messages.DeviceStatus.forNumber(statusSnapshot))
                .build();

            byte[] buf = disc.toByteArray();
            UdpSendResult sendResult = sendUdpWithRetry(
                DISC_SOCKET, buf, GATEWAY_DISCOVERY_PORT, singleAttempt
            );
            if (sendResult.success) {
                System.out.println("[Java:Descoberta] Dispositivo=" + device.deviceId
                    + " | Setor=" + device.sector
                    + " | Status=" + Messages.DeviceStatus.forNumber(statusSnapshot)
                    + " | Handshake de topologia emitido com sucesso.");
            } else if (!singleAttempt) {
                System.err.println("[sensor_semaforo] | [Sensor Java:Erro] Falha ao enviar descoberta de "
                    + device.deviceId + ": " + sendResult.errorMessage);
            }
        } catch (Exception e) {
            if (!singleAttempt) {
                System.err.println("[sensor_semaforo] | [Sensor Java:Erro] Falha ao preparar descoberta de "
                    + device.deviceId + ": " + cleanNetworkError(e));
            }
        }
    }

    private static void startHeartbeatLoop() {
        while (keepRunning && !Thread.currentThread().isInterrupted()) {
            try {
                Thread.sleep(heartbeatDelayMillis());
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            }
            if (!keepRunning) {
                return;
            }
            System.out.println("[Java:Heartbeat] Renovando presença da frota via DiscoveryResponse.");
            sendDiscovery(false);
        }
    }

    private static String validateConfigCommand(Messages.ConfigCommand cmd) {
        String commandId = cmd.getCommandId();
        if (commandId.isBlank()) {
            return "command_id obrigatório.";
        }
        if (commandId.length() > MAX_COMMAND_ID_LENGTH) {
            return "command_id excede o limite de " + MAX_COMMAND_ID_LENGTH + " caracteres.";
        }

        long timestamp = cmd.getTimestamp();
        long now = Instant.now().getEpochSecond();
        long maxAgeSeconds = CONTROL_COMMAND_MAX_AGE_MS / 1_000L;
        long maxFutureSkewSeconds = CONTROL_COMMAND_MAX_FUTURE_SKEW_MS / 1_000L;
        if (timestamp <= 0L) {
            return "timestamp obrigatório e deve usar Unix epoch em segundos.";
        }
        if (timestamp < now - maxAgeSeconds) {
            return "timestamp expirado; idade máxima permitida: " + maxAgeSeconds + "s.";
        }
        if (timestamp > now + maxFutureSkewSeconds) {
            return "timestamp está no futuro além da tolerância de "
                + maxFutureSkewSeconds + "s.";
        }

        String targetDeviceId = cmd.getTargetDeviceId();
        if (targetDeviceId.isBlank()) {
            return "target_device_id obrigatório.";
        }
        if (!DEVICES.containsKey(targetDeviceId)) {
            return "dispositivo alvo desconhecido: " + targetDeviceId + ".";
        }

        if (!cmd.getUpdateStatus() && !cmd.getUpdateFrequency()) {
            return "comando deve solicitar update_status e/ou update_frequency.";
        }

        if (cmd.getUpdateStatus()
            && cmd.getTargetStatusValue() != Messages.DeviceStatus.STATUS_ON_VALUE
            && cmd.getTargetStatusValue() != Messages.DeviceStatus.STATUS_OFF_VALUE) {
            return "target_status inválido; apenas STATUS_ON e STATUS_OFF são permitidos.";
        }

        if (cmd.getUpdateFrequency()
            && (cmd.getNewFrequencySecs() < MIN_CONTROL_FREQUENCY_SECS
                || cmd.getNewFrequencySecs() > MAX_CONTROL_FREQUENCY_SECS)) {
            return "new_frequency_secs fora do intervalo permitido: "
                + MIN_CONTROL_FREQUENCY_SECS + " a " + MAX_CONTROL_FREQUENCY_SECS + "s.";
        }

        return null;
    }

    private static String applyConfigCommand(Messages.ConfigCommand cmd) {
        String validationError = validateConfigCommand(cmd);
        if (validationError != null) {
            return validationError;
        }

        DeviceState target = DEVICES.get(cmd.getTargetDeviceId());
        if (target == null) {
            return "dispositivo alvo desconhecido: " + cmd.getTargetDeviceId() + ".";
        }

        synchronized (COMMAND_LOCK) {
            long nowNanos = System.nanoTime();
            RECENT_COMMANDS.entrySet().removeIf(
                entry -> (nowNanos - entry.getValue()) >= COMMAND_REPLAY_WINDOW_NANOS
            );
            if (RECENT_COMMANDS.containsKey(cmd.getCommandId())) {
                return "command_id já processado.";
            }
            if (RECENT_COMMANDS.size() >= MAX_RECENT_COMMANDS) {
                return "limite de comandos recentes atingido; tente novamente mais tarde.";
            }

            synchronized (target) {
                if (cmd.getUpdateStatus()) {
                    target.currentStatus = cmd.getTargetStatusValue();
                }
                if (cmd.getUpdateFrequency()) {
                    target.frequencySecs = cmd.getNewFrequencySecs();
                }
                target.nextSendAtMillis = 0L;
            }
            RECENT_COMMANDS.put(cmd.getCommandId(), nowNanos);
        }
        return null;
    }

    private static void writeConfigResponse(
        DataOutputStream out,
        Messages.ConfigCommand cmd,
        boolean success,
        String message,
        DeviceState target
    ) throws IOException {
        Messages.ConfigResponse.Builder builder = Messages.ConfigResponse.newBuilder()
            .setMessageId((success ? "ACK-" : "ERR-") + UUID.randomUUID().toString().substring(0, 8))
            .setCommandId(cmd.getCommandId())
            .setTimestamp(Instant.now().getEpochSecond())
            .setSuccess(success)
            .setMessage(message);

        if (target != null) {
            synchronized (target) {
                builder.setUpdatedStatusValue(target.currentStatus)
                    .setUpdatedFrequencySecs(target.frequencySecs);
            }
        }

        byte[] responseBytes = builder.build().toByteArray();
        out.writeInt(responseBytes.length);
        out.write(responseBytes);
        out.flush();
    }

    private static void handleTcpClient(Socket socket) {
        try (Socket s = socket) {
            s.setSoTimeout(TCP_SOCKET_TIMEOUT_MS);
            DataInputStream in = new DataInputStream(s.getInputStream());
            DataOutputStream out = new DataOutputStream(s.getOutputStream());

            int len;
            try {
                len = in.readInt();
            } catch (EOFException eof) {
                // Conexão sem payload (ex.: healthcheck local) encerra silenciosamente.
                return;
            }

            if (len <= 0 || len > MAX_TCP_FRAME_BYTES) {
                throw new IOException("Frame TCP inválido: " + len + " bytes");
            }
            byte[] payload = new byte[len];
            in.readFully(payload);

            Messages.ConfigCommand cmd = Messages.ConfigCommand.parseFrom(payload);
            System.out.println("[Java:TCP] Comando interceptado. ID: " + cmd.getCommandId());

            DeviceState target = DEVICES.get(cmd.getTargetDeviceId());
            String error = applyConfigCommand(cmd);
            if (error != null) {
                System.err.println("[Java:Controle] Comando "
                    + (cmd.getCommandId().isBlank() ? "<sem-id>" : cmd.getCommandId())
                    + " rejeitado: " + error);
                writeConfigResponse(
                    out,
                    cmd,
                    false,
                    "Comando rejeitado pelo semáforo Java: " + error,
                    target
                );
                return;
            }

            if (cmd.getUpdateStatus()) {
                System.out.println("[Java:Atuação] Dispositivo=" + target.deviceId
                    + " | Setor=" + target.sector
                    + " | Transição de estado para: " + target.currentStatus);
            }
            if (cmd.getUpdateFrequency()) {
                System.out.println("[Java:Atuação] Dispositivo=" + target.deviceId
                    + " | Setor=" + target.sector
                    + " | Nova frequência de amostragem: " + target.frequencySecs + "s");
            }

            writeConfigResponse(
                out,
                cmd,
                true,
                "Semáforo Java " + target.deviceId + " reconfigurado com sucesso.",
                target
            );
            sendDiscovery(target.deviceId, false);
        } catch (Exception e) {
            if (!keepRunning || Thread.currentThread().isInterrupted()) {
                Thread.currentThread().interrupt();
                return;
            }
            System.err.println("[Java:Erro] Falha no pipeline TCP: " + cleanNetworkError(e));
        }
    }

    private static void startTcpServer() {
        Semaphore clientSlots = new Semaphore(MAX_CONTROL_CLIENTS);
        ExecutorService pool = Executors.newCachedThreadPool(runnable -> {
            Thread worker = new Thread(runnable, "java-tcp-worker");
            worker.setDaemon(true);
            return worker;
        });

        try (ServerSocket server = new ServerSocket(CONTROL_TCP_PORT)) {
            activeServerSocket = server;
            System.out.println("[Java:TCP] Interface de atuação aguardando conexões na porta " + CONTROL_TCP_PORT);

            while (keepRunning && !Thread.currentThread().isInterrupted()) {
                Socket accepted = server.accept();
                if (!clientSlots.tryAcquire()) {
                    System.err.println("[Java:TCP] Limite de " + MAX_CONTROL_CLIENTS
                        + " clientes simultâneos atingido; conexão rejeitada.");
                    closeQuietly(accepted);
                    continue;
                }
                pool.execute(() -> {
                    try {
                        handleTcpClient(accepted);
                    } finally {
                        clientSlots.release();
                    }
                });
            }
        } catch (Exception e) {
            if (!keepRunning || Thread.currentThread().isInterrupted()) {
                Thread.currentThread().interrupt();
                return;
            }
            e.printStackTrace();
        } finally {
            pool.shutdownNow();
        }
    }

    private static void startMulticastListener() {
        try (MulticastSocket mc = new MulticastSocket(MULTICAST_PORT)) {
            activeMulticastSocket = mc;
            InetAddress group = InetAddress.getByName(MULTICAST_GROUP);

            NetworkInterface ni = null;
            Enumeration<NetworkInterface> ifaces = NetworkInterface.getNetworkInterfaces();
            while (ifaces != null && ifaces.hasMoreElements()) {
                NetworkInterface iface = ifaces.nextElement();
                if (iface.isUp() && !iface.isLoopback() && iface.supportsMulticast()) {
                    ni = iface;
                    break;
                }
            }

            mc.joinGroup(new InetSocketAddress(group, MULTICAST_PORT), ni);
            System.out.println("[Java:Multicast] Inscrito no grupo de resiliência "
                + MULTICAST_GROUP + ":" + MULTICAST_PORT
                + (ni != null ? " via interface " + ni.getName() : " (interface padrão do sistema)"));

            byte[] buf = new byte[256];
            while (keepRunning && !Thread.currentThread().isInterrupted()) {
                DatagramPacket p = new DatagramPacket(buf, buf.length);
                mc.receive(p);

                String probeData = new String(p.getData(), 0, p.getLength());
                if (probeData.equals("SMARTCITY_DISCOVERY_PROBE")) {
                    System.out.println("[Java:Multicast] Probe de recuperação detectado. Re-sincronizando topologia com jitter!");
                    if (!waitDiscoveryProbeJitter()) {
                        continue;
                    }
                    sendDiscovery(false);
                }
            }
        } catch (Exception e) {
            if (!keepRunning || Thread.currentThread().isInterrupted()) {
                Thread.currentThread().interrupt();
                return;
            }
            e.printStackTrace();
        }
    }

    private static void sendTelemetryPayload(
        DatagramSocket socket,
        DeviceState device,
        String triggerReason,
        Integer queueLengthOverride
    ) {
        long now = Instant.now().getEpochSecond();
        int statusSnapshot;
        synchronized (device) {
            statusSnapshot = device.currentStatus;
        }

        String msgId = device.deviceId + "-" + now + "-" + UUID.randomUUID().toString().substring(0, 5);

        Messages.DataPayload.Builder builder = Messages.DataPayload.newBuilder()
            .setMessageId(msgId)
            .setTimestamp(now)
            .setDeviceId(device.deviceId)
            .setCurrentStatus(Messages.DeviceStatus.forNumber(statusSnapshot));

        Integer queueLength = queueLengthOverride;
        if (statusSnapshot == Messages.DeviceStatus.STATUS_ON_VALUE) {
            if (queueLength == null) {
                queueLength = sampleQueueLength();
            }
            TrafficSample sample = TrafficSample.sample(
                queueLength, now, device.deviceId.hashCode(), ThreadLocalRandom.current()
            );
            builder.addMetrics(Messages.Metric.newBuilder().setName("state").setValue(sample.state).setUnit("code"));
            builder.addMetrics(Messages.Metric.newBuilder().setName("queue_length").setValue(queueLength).setUnit("vehicles"));
            builder.addMetrics(Messages.Metric.newBuilder().setName("average_wait").setValue(sample.averageWait).setUnit("seconds"));
            builder.addMetrics(Messages.Metric.newBuilder().setName("average_speed").setValue(sample.averageSpeed).setUnit("km/h"));
            builder.addMetrics(Messages.Metric.newBuilder().setName("road_occupancy").setValue(sample.roadOccupancy).setUnit("%"));
            builder.addMetrics(Messages.Metric.newBuilder().setName("cycle_duration").setValue(sample.cycleDuration).setUnit("seconds"));
            builder.addMetrics(Messages.Metric.newBuilder().setName("pedestrians_count").setValue(sample.pedestriansCount).setUnit("pedestrians/min"));
            builder.addMetrics(Messages.Metric.newBuilder().setName("green_remaining").setValue(sample.greenRemaining).setUnit("seconds"));
        }

        Messages.DataPayload p = builder.build();
        byte[] b = p.toByteArray();

        UdpSendResult sendResult = sendUdpWithRetry(socket, b, GATEWAY_TELEMETRY_PORT, false);
        if (sendResult.success) {
            String eventLabel = triggerReason == null ? "Telemetria injetada" : "Evento por limiar";
            System.out.println("[Java:UDP] " + eventLabel
                + " | Dispositivo=" + device.deviceId
                + " | Setor=" + device.sector
                + " | ID=" + msgId
                + " | Status=" + Messages.DeviceStatus.forNumber(statusSnapshot)
                + (queueLength == null ? "" : " | Fila=" + queueLength + " veiculos")
                + (triggerReason == null ? "" : " | Limiar=" + triggerReason));
        } else {
            System.err.println("[sensor_semaforo] | [Sensor Java:Erro] Falha ao enviar telemetria de "
                + device.deviceId + ": " + sendResult.errorMessage);
        }
    }

    private static void pollThresholdEvent(DatagramSocket socket, DeviceState device, long nowMillis) {
        if (nowMillis < device.nextThresholdCheckAtMillis) {
            return;
        }
        device.nextThresholdCheckAtMillis = nowMillis + THRESHOLD_SCAN_INTERVAL_MS;

        if (
            device.currentStatus != Messages.DeviceStatus.STATUS_ON_VALUE
            || nowMillis - device.lastThresholdSendAtMillis < THRESHOLD_EVENT_COOLDOWN_MS
        ) {
            return;
        }

        int queueLength = sampleQueueLength();
        String triggerReason = queueThresholdReason(queueLength);
        if (triggerReason != null) {
            device.lastThresholdSendAtMillis = nowMillis;
            sendTelemetryPayload(socket, device, triggerReason, queueLength);
        }
    }

    private static void runTelemetryLoop() {
        try (DatagramSocket socket = new DatagramSocket()) {
            while (keepRunning && !Thread.currentThread().isInterrupted()) {
                long nowMillis = System.currentTimeMillis();
                for (String deviceId : DEVICE_ORDER) {
                    if (!keepRunning) {
                        break;
                    }
                    DeviceState device = DEVICES.get(deviceId);
                    if (device == null) {
                        continue;
                    }

                    pollThresholdEvent(socket, device, nowMillis);

                    if (nowMillis < device.nextSendAtMillis) {
                        continue;
                    }

                    int statusSnapshot;
                    int frequencySnapshot;
                    synchronized (device) {
                        statusSnapshot = device.currentStatus;
                        frequencySnapshot = device.frequencySecs;
                        device.nextSendAtMillis = nowMillis + telemetryDelayMillis(frequencySnapshot);
                    }

                    Integer queueLength = null;
                    if (statusSnapshot == Messages.DeviceStatus.STATUS_ON_VALUE) {
                        queueLength = sampleQueueLength();
                        if (queueThresholdReason(queueLength) != null) {
                            device.lastThresholdSendAtMillis = nowMillis;
                        }
                    }

                    sendTelemetryPayload(socket, device, null, queueLength);
                }

                Thread.sleep(200L);
            }
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            System.out.println("[Java:UDP] Thread de telemetria interrompida — encerrando loop.");
        } catch (Exception e) {
            if (!keepRunning || Thread.currentThread().isInterrupted()) {
                Thread.currentThread().interrupt();
                return;
            }
            e.printStackTrace();
        }
    }
}
