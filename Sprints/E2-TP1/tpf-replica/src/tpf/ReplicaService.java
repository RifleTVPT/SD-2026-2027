package tpf;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.attribute.*;
import java.security.*;
import java.security.spec.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

/**
 * Processo cliente que liga uma réplica voluntária ao PubSubHub.
 *
 * PAPEL NO SISTEMA:
 * - Gere o par de chaves Ed25519 em `dados-<id>/` e autentica-se por desafio-resposta no PubSubHub.
 * - Envia heartbeats periódicos com quota, bytes usados e versão do manifesto guardado.
 * - Processa pedidos do líder: STORE (gravação atómica + ACK), FETCH (envia DATA sem verificar/alterar),
 *   DELETE (apaga chunk e atualiza usados), MANIFESTO (persiste apenas versão superior), MANIFESTO?,
 *   INVENTARIO? e POSSE? (calcula SHA-256(nonce || bytes[inicio..inicio+comprimento])).
 *
 * MODELO DE THREADS E CONCORRÊNCIA:
 * - Callbacks WebSocket do HttpClient processam mensagens recebidas; scheduler envia heartbeats
 *   e agenda religações com backoff exponencial (1 s a 30 s). Métodos de disco são `synchronized`.
 */
public final class ReplicaService implements WebSocket.Listener {

    private final String id;
    private final URI uri;
    private final long quotaBytes;
    private String tokenRegisto;

    private final Path pastaDados;
    private final Path ficheiroEventos;
    private KeyPair keyPair;
    private long bytesUsados = 0;
    private int versaoManifesto = 0;

    private volatile WebSocket wsAtual;
    private final StringBuilder bufferRececao = new StringBuilder();
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> { //abre o agendador dos heratbeats
        Thread t = new Thread(r, "replica-hb");
        t.setDaemon(true);
        return t;
    });
    private ScheduledFuture<?> hbTask;
    private long backoffMs = Wire.BACKOFF_MIN_MS;
    private final AtomicBoolean religacaoAgendada = new AtomicBoolean();

    // Flag opcional para a Experiência 8 (simular hash errado no ACK)
    private static final boolean CORROMPER_ACK = Boolean.getBoolean("tpf.corromperAck");
    // Flag opcional para a Experiência 9 (simular ACK com ID falso)
    private static final String FORJAR_ID = System.getProperty("tpf.forjarId", "");

    public ReplicaService(String id, String url, long quotaBytes, String token) throws Exception {
        //arrancar com java -cp out tpf.ReplicaService A ws://localhost:8765 8388608 <TOKEN_A>
        //se for com varios pcs, em vez de localhost é ip do meu pc
        
        this.id = id;
        this.uri = URI.create(url);
        this.quotaBytes = quotaBytes;
        this.tokenRegisto = token;

        Path baseDir = resolveBaseDir();
        this.pastaDados = baseDir.resolve("dados-" + id);
        this.ficheiroEventos = baseDir.resolve("eventos-" + id + ".txt");
        Files.createDirectories(pastaDados);

        inicializarChavesEd25519();//nmal arranca cria logo as chaves publicas ou privadas (ou le aas que ja tinha)
        calcularBytesUsados(); //calcula os bytes que estao a ser usados na pasta de dados
        carregarVersaoManifesto();
    }

    private static Path resolveBaseDir() {
        Path p1 = Paths.get("Sprints/E2-TP1/tpf-replica");
        if (Files.isDirectory(p1)) return p1;
        return Paths.get(".");
    }

    /** Carrega do disco a versão do último manifesto guardado em `dados-<id>/manifesto.version`. */
    private synchronized void carregarVersaoManifesto() {
        try {
            Path p = pastaDados.resolve("manifesto.version");
            if (Files.exists(p)) versaoManifesto = Integer.parseInt(Files.readString(p, StandardCharsets.UTF_8).trim());
        } catch (Exception ignored) {}
    }

    private void inicializarChavesEd25519() throws Exception {//função para carregar ou gerar o par de chaves publica e privada, mesmo antes de haver qualer ligação websocket
        Path privPath = pastaDados.resolve("chave.priv");
        Path pubPath = pastaDados.resolve("chave.pub");

        // Reutiliza o par persistido ou cria os dois ficheiros no primeiro arranque.
        if (Files.exists(privPath) && Files.exists(pubPath)) {
            byte[] privBytes = Files.readAllBytes(privPath);
            byte[] pubBytes = Files.readAllBytes(pubPath);
            KeyFactory kf = KeyFactory.getInstance("Ed25519");
            PrivateKey priv = kf.generatePrivate(new PKCS8EncodedKeySpec(privBytes));
            PublicKey pub = kf.generatePublic(new X509EncodedKeySpec(pubBytes));
            this.keyPair = new KeyPair(pub, priv);
            System.out.println("[" + id + "] Par de chaves Ed25519 carregado de " + pastaDados);
        } else {
            KeyPairGenerator kpg = KeyPairGenerator.getInstance("Ed25519");
            this.keyPair = kpg.generateKeyPair();
            Files.write(privPath, keyPair.getPrivate().getEncoded(), StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
            Files.write(pubPath, keyPair.getPublic().getEncoded(), StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
            restringirApenasDono(privPath);//função que restringe apenas para o dono a chave privada
            System.out.println("[" + id + "] Novo par de chaves Ed25519 gerado em " + pastaDados);
        }
    }

    private void restringirApenasDono(Path path) { 
        try {
            if (FileSystems.getDefault().supportedFileAttributeViews().contains("posix")) {
                Files.setPosixFilePermissions(path, PosixFilePermissions.fromString("rw-------"));//permissao de leitura e escrita apenas para o dono
            } else { //permissao para o windows caso nao seja possivel com posix
                AclFileAttributeView aclView = Files.getFileAttributeView(path, AclFileAttributeView.class);
                if (aclView != null) {
                    UserPrincipal owner = aclView.getOwner();
                    AclEntry entry = AclEntry.newBuilder()
                            .setType(AclEntryType.ALLOW)
                            .setPrincipal(owner)
                            .setPermissions(EnumSet.allOf(AclEntryPermission.class))
                            .build();
                    aclView.setAcl(Collections.singletonList(entry));
                }
            }
        } catch (Exception ignored) {}
    }

    private synchronized void calcularBytesUsados() throws IOException { //calcular bytes usados,para saber o valor do usados que é utilizado para ver o espaço livre de cada replica 
        long soma = 0;
        try (Stream<Path> files = Files.list(pastaDados)) {
            for (Path p : files.toList()) {
                String nome = p.getFileName().toString();
                if (nome.endsWith(".bin") && !nome.equals("manifesto.bin")) {
                    soma += Files.size(p);
                }
            }
        }
        this.bytesUsados = soma;
    }

    private synchronized void logEvento(String evento, String detalhe) { //ficheiro de eventos de cada replica 
        String linha = System.currentTimeMillis() + ";" + evento + ";" + detalhe + "\n";
        try {
            Files.write(ficheiroEventos, linha.getBytes(StandardCharsets.UTF_8),
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            System.err.println("Erro ao gravar evento da réplica: " + e.getMessage());
        }
    }

    public void iniciar() { // fazer a ligação ao hub, neste caso ao server pub sub
        conectar();
    }

    private void conectar() {
        religacaoAgendada.set(false);
        System.out.println("[" + id + "] A ligar a " + uri + "...");
        HttpClient.newHttpClient()
                .newWebSocketBuilder()
                .buildAsync(uri, this)
                .whenComplete((ws, err) -> {
                    if (err != null) {
                        System.err.println("[" + id + "] Falha na ligação: " + err.getMessage());
                        agendarReligacao();
                    }
                });
    }

    private void agendarReligacao() { //função que vai rodar a cada 1 segundo para tentar religar ao server pub sub web socket (lider), com no maximo 30 segundos
        //so liga quando eu arrancar denovo no terminal
        if (!religacaoAgendada.compareAndSet(false, true)) return;
        if (hbTask != null) {
            hbTask.cancel(false);
            hbTask = null;
        }
        long espera = backoffMs;
        backoffMs = Math.min(Wire.BACKOFF_MAX_MS, backoffMs * 2);
        logEvento("RELIGAR", String.valueOf(espera));
        System.out.println("[" + id + "] Nova tentativa de ligação em " + espera + " ms...");
        scheduler.schedule(this::conectar, espera, TimeUnit.MILLISECONDS);
    }

    @Override
    public void onOpen(WebSocket webSocket) { //abrir ligação ao web socket
        religacaoAgendada.set(false);
        this.wsAtual = webSocket;
        webSocket.request(1);

        if (tokenRegisto != null && !tokenRegisto.isBlank()) {
            String pubB64 = Base64.getEncoder().encodeToString(keyPair.getPublic().getEncoded());
            webSocket.sendText("OLA;" + id + ";" + pubB64 + ";" + tokenRegisto, true);
        } else {
            webSocket.sendText("OLA;" + id, true);
        }
    }

    @Override
    public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
        // WebSocket pode entregar uma mensagem em fragmentos; só processa ao chegar o último.
        bufferRececao.append(data);
        if (last) { //quando a mensagem estiver completa, processa a mesma
            String msg = bufferRececao.toString();
            bufferRececao.setLength(0);
            processarMensagem(webSocket, msg);//função que verifica que tipo de mensagem é e haje conforme
        }
        webSocket.request(1);
        return null;
    }

    private void processarMensagem(WebSocket ws, String msg) {
        try {
            if (msg.startsWith("DESAFIO;")) {
                String nonceB64 = msg.substring(8).trim();
                String assinaturaB64 = assinarDesafio(nonceB64);//criar a assinatura para depois enviar a prova
                ws.sendText("PROVA;" + id + ";" + assinaturaB64, true);

                // O hub só aceita estes SUB depois de validar a PROVA.
                ws.sendText("SUB;" + Wire.topicReplica(id), true);
                ws.sendText("SUB;" + Wire.TOPICO_CTL, true);

                // A partir deste ponto usa-se apenas OLA;<id>.
                backoffMs = Wire.BACKOFF_MIN_MS;
                tokenRegisto = null;
                logEvento("LIGADO", "Prova enviada ao hub " + uri);
                System.out.println("[" + id + "] Prova enviada e subscricoes solicitadas!");

                enviarInventario(ws);
                iniciarHeartbeats(ws);

            } else if (msg.startsWith("STORE;")) {
                processarStore(ws, msg);
            } else if (msg.startsWith("FETCH;")) {
                processarFetch(ws, msg);
            } else if (msg.startsWith("DELETE;")) {
                processarDelete(msg);
            } else if (msg.startsWith("MANIFESTO;")) {
                processarManifesto(msg);
            } else if (msg.startsWith("MANIFESTO?;")) {
                processarManifestoPedido(ws, msg);
            } else if (msg.startsWith("INVENTARIO?;")) {
                enviarInventario(ws, Wire.InventarioReqMsg.decode(msg).pedido);
            } else if (msg.startsWith("POSSE?;")) {
                processarPosse(ws, msg);
            }
        } catch (Exception e) {
            logEvento("ERRO", e.getMessage());
            System.err.println("[" + id + "] Erro ao processar mensagem: " + e.getMessage());
        }
    }

    private String assinarDesafio(String nonceB64) throws Exception { //obter a assinatura em base 64 para enviar na prova para o lider
        byte[] payload = ("tpf-registo|" + id + "|" + nonceB64).getBytes(StandardCharsets.UTF_8);
        Signature sig = Signature.getInstance("Ed25519");
        sig.initSign(keyPair.getPrivate());
        sig.update(payload);
        return Base64.getEncoder().encodeToString(sig.sign());
    }

    private void iniciarHeartbeats(WebSocket ws) {//agendador dos hearbeats a cada 2 segundos
        if (hbTask != null) hbTask.cancel(false);
        hbTask = scheduler.scheduleAtFixedRate(() -> {
            if (wsAtual != null && !wsAtual.isOutputClosed()) {
                String hb = "PUB;" + Wire.TOPICO_LIDER + ";HB;" + id + ";0;" + quotaBytes + ";" +
                        bytesUsados + ";0;" + versaoManifesto;
                wsAtual.sendText(hb, true);
            }
        }, 0, Wire.PERIODO_HB_MS, TimeUnit.MILLISECONDS);
    }

    private synchronized void enviarInventario(WebSocket ws) throws IOException {
        enviarInventario(ws, "");
    }

    private synchronized void enviarInventario(WebSocket ws, String pedido) throws IOException {
        List<String> ids = new ArrayList<>();
        try (Stream<Path> files = Files.list(pastaDados)) {
            for (Path p : files.toList()) {
                String nome = p.getFileName().toString();
                if (nome.endsWith(".bin") && !nome.equals("manifesto.bin")) {
                    ids.add(nome.substring(0, nome.length() - 4));
                }
            }
        }
        Wire.InventarioMsg msg = new Wire.InventarioMsg(id, pedido, ids);
        ws.sendText("PUB;" + Wire.TOPICO_LIDER + ";" + msg.encode(), true);
    }

    private synchronized void processarStore(WebSocket ws, String msg) throws Exception {
        // STORE;<chunkId>;<hdrB64>;<binB64>
        String[] parts = msg.split(";", 4);
        if (parts.length != 4) return;

        String chunkId = parts[1];
        byte[] hdrBytes = Base64.getDecoder().decode(parts[2]);
        byte[] binBytes = Base64.getDecoder().decode(parts[3]);

        Path binFile = pastaDados.resolve(chunkId + ".bin");
        Path hdrFile = pastaDados.resolve(chunkId + ".hdr");

        // Se já existe, valida a cópia local e responde sem gravar novamente.
        if (Files.exists(binFile) && Files.exists(hdrFile)) {
            String hashExistente = sha256Hex(Files.readAllBytes(binFile)); //confirma o hash do que ele tem com o do ficheiro bin recebido
            enviarAck(ws, chunkId, hashExistente);
            return;
        }

        // 1. Verifica quota
        if (bytesUsados + binBytes.length > quotaBytes) {
            logEvento("QUOTA", "Recusado chunk " + chunkId + " (" + binBytes.length + " B)");
            System.out.println("[" + id + "] QUOTA excedida ao tentar guardar " + chunkId.substring(0, 12));
            return;
        }

        // 2. Verifica integridade SHA-256 do .bin
        String hashCalculado = sha256Hex(binBytes);
        if (!hashCalculado.equalsIgnoreCase(chunkId)) { //se o hash nao for igual ao chunk id, significa que algum atacante mudou o ficheiro
            logEvento("ERRO", "Hash invalido no STORE para " + chunkId);
            return;
        }

        if (Wire.FALHA3_ACK_ANTES_GRAVAR) {
            String idAEnviar = FORJAR_ID.isBlank() ? id : FORJAR_ID;
            Wire.AckMsg ack = new Wire.AckMsg(idAEnviar, chunkId, hashCalculado);
            ws.sendText("PUB;" + Wire.TOPICO_LIDER + ";" + ack.encode(), true).join();
            logEvento("FALHA3", "ACK enviado antes de gravar " + chunkId + " -o processo termina");
            Runtime.getRuntime().halt(1);
        }

        // Persiste os dois ficheiros antes de atualizar a ocupação e enviar ACK.
        Path tmpBin = pastaDados.resolve(chunkId + ".bin.tmp");
        Files.write(tmpBin, binBytes, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        Files.move(tmpBin, binFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);

        Path tmpHdr = pastaDados.resolve(chunkId + ".hdr.tmp");
        Files.write(tmpHdr, hdrBytes, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        Files.move(tmpHdr, hdrFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);

        bytesUsados += binBytes.length;
        logEvento("STORE", chunkId + " (" + binBytes.length + " B)");
        System.out.println("[" + id + "] Chunk guardado: " + chunkId.substring(0, 12) + "... (" + bytesUsados + "/" + quotaBytes + " B)");

        enviarAck(ws, chunkId, hashCalculado);
    }

    private void enviarAck(WebSocket ws, String chunkId, String sha256) {
        //mensagem ACK é "PUB;<TOPICO>;<TIPO>;<ID_ORIGEM>;<CHUNK_ID>;<HASH>"
        String idAEnviar = FORJAR_ID.isBlank() ? id : FORJAR_ID;
        String hashAEnviar = CORROMPER_ACK ? "0000000000000000000000000000000000000000000000000000000000000000" : sha256;//ou manda mesmo o hash sha256 a conter a mensagem bin ou manda um hash qualquer
        ws.sendText("PUB;" + Wire.TOPICO_LIDER + ";ACK;" + idAEnviar + ";" + chunkId + ";" + hashAEnviar, true);
    }

    /**
     * Processa `FETCH;<pedido>;<chunkId>`: lê `.bin` e `.hdr` locais e envia `DATA` ao líder
     * (sem validar nem corrigir o conteúdo — a verificação cabe ao líder).
     */
    private synchronized void processarFetch(WebSocket ws, String msg) throws Exception {
        Wire.FetchMsg pedido = Wire.FetchMsg.decode(msg);
        Path bin = pastaDados.resolve(pedido.chunkId + ".bin");
        Path hdr = pastaDados.resolve(pedido.chunkId + ".hdr");
        if (!Files.exists(bin) || !Files.exists(hdr)) return;

        String[] hdrParts = Files.readString(hdr, StandardCharsets.UTF_8).trim().split(";", 3);
        if (hdrParts.length != 3) return;
        Wire.DataMsg data = new Wire.DataMsg(
                id, pedido.pedido, pedido.chunkId, Integer.parseInt(hdrParts[0]),
                Base64.getEncoder().encodeToString(Base64.getDecoder().decode(hdrParts[1])),
                Base64.getEncoder().encodeToString(Base64.getDecoder().decode(hdrParts[2])),
                Base64.getEncoder().encodeToString(Files.readAllBytes(bin)));
        ws.sendText("PUB;" + Wire.TOPICO_LIDER + ";" + data.encode(), true);
    }

    /**
     * Processa `DELETE;<chunkId>`: apaga `.bin` e `.hdr`, atualiza `bytesUsados` e regista `REMOVIDO`.
     */
    private synchronized void processarDelete(String msg) throws IOException {
        Wire.DeleteMsg delete = Wire.DeleteMsg.decode(msg);
        Path bin = pastaDados.resolve(delete.chunkId + ".bin");
        Path hdr = pastaDados.resolve(delete.chunkId + ".hdr");
        long tamanho = Files.exists(bin) ? Files.size(bin) : 0L;
        Files.deleteIfExists(bin);
        Files.deleteIfExists(hdr);
        bytesUsados = Math.max(0L, bytesUsados - tamanho);
        logEvento("REMOVIDO", delete.chunkId);
    }

    /**
     * Processa `MANIFESTO`: guarda `manifesto.bin`, `manifesto.hdr` e `manifesto.version` atomicamente
     * apenas se a versão recebida for estritamente superior à guardada.
     */
    private synchronized void processarManifesto(String msg) throws IOException {
        Wire.ManifestoMsg manifesto = Wire.ManifestoMsg.decode(msg);
        Path versaoPath = pastaDados.resolve("manifesto.version");
        int versaoAtual = 0;
        if (Files.exists(versaoPath)) {
            try {
                versaoAtual = Integer.parseInt(Files.readString(versaoPath, StandardCharsets.UTF_8).trim());
            } catch (NumberFormatException ignored) {}
        }
        if (manifesto.versao <= versaoAtual) return;

        Path tmpBin = pastaDados.resolve("manifesto.bin.tmp");
        Files.write(tmpBin, Base64.getDecoder().decode(manifesto.dadosB64),
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        Path bin = pastaDados.resolve("manifesto.bin");
        Files.move(tmpBin, bin, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);

        String hdr = manifesto.versao + ";" + manifesto.chunkId + ";" + manifesto.versaoChave + ";" +
                manifesto.saltB64 + ";" + manifesto.nonceB64;
        Path tmpHdr = pastaDados.resolve("manifesto.hdr.tmp");
        Files.writeString(tmpHdr, hdr, StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        Files.move(tmpHdr, pastaDados.resolve("manifesto.hdr"),
                StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        Files.writeString(versaoPath, Integer.toString(manifesto.versao), StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        versaoManifesto = manifesto.versao;
        logEvento("MANIFESTO", Integer.toString(manifesto.versao));
    }

    /** Responde a `MANIFESTO?` com o manifesto guardado localmente, caso exista. */
    private synchronized void processarManifestoPedido(WebSocket ws, String msg) throws IOException {
        Wire.ManifestoReqMsg req = Wire.ManifestoReqMsg.decode(msg);
        Path bin = pastaDados.resolve("manifesto.bin");
        Path hdr = pastaDados.resolve("manifesto.hdr");
        if (!Files.exists(bin) || !Files.exists(hdr)) return;
        String[] p = Files.readString(hdr, StandardCharsets.UTF_8).trim().split(";", 5);
        if (p.length != 5) return;
        Wire.ManifestoMsg resposta = new Wire.ManifestoMsg(
                Integer.parseInt(p[0]), p[1], Integer.parseInt(p[2]), p[3], p[4],
                Base64.getEncoder().encodeToString(Files.readAllBytes(bin)));
        ws.sendText("PUB;" + Wire.TOPICO_LIDER + ";" + resposta.encode(), true);
    }

    /**
     * Processa `POSSE?`: lê `comprimento` bytes a partir de `inicio` no `.bin` e devolve
     * `POSSE` com `SHA-256(nonce || bytes)`.
     */
    private synchronized void processarPosse(WebSocket ws, String msg) throws Exception {
        Wire.PosseReqMsg desafio = Wire.PosseReqMsg.decode(msg);
        Path bin = pastaDados.resolve(desafio.chunkId + ".bin");
        if (!Files.exists(bin)) return;
        byte[] dados = Files.readAllBytes(bin);
        long fim = Math.min(dados.length, desafio.inicio + desafio.comprimento);
        if (desafio.inicio < 0 || desafio.inicio >= dados.length || fim < desafio.inicio) return;

        byte[] nonce = Base64.getDecoder().decode(desafio.nonceB64);
        byte[] parte = Arrays.copyOfRange(dados, (int) desafio.inicio, (int) fim);
        byte[] entrada = new byte[nonce.length + parte.length];
        System.arraycopy(nonce, 0, entrada, 0, nonce.length);
        System.arraycopy(parte, 0, entrada, nonce.length, parte.length);
        String hash = sha256Hex(entrada);
        Wire.PosseMsg resposta = new Wire.PosseMsg(id, desafio.pedido, hash);
        ws.sendText("PUB;" + Wire.TOPICO_LIDER + ";" + resposta.encode(), true);
    }

    private static String sha256Hex(byte[] data) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
    }

    @Override
    public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
        logEvento("DESLIGADO", "code=" + statusCode + " reason=" + reason);
        System.out.println("[" + id + "] Desligado do hub (" + statusCode + ": " + reason + ")");
        agendarReligacao();
        return null;
    }

    @Override
    public void onError(WebSocket webSocket, Throwable error) {
        logEvento("ERRO", error.getMessage());
        agendarReligacao();
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 3) {
            System.err.println("Uso: java -cp out tpf.ReplicaService <id> <url> <quotaBytes> [token]");
            System.exit(1);
        }
        String id = args[0];
        String url = args[1];
        long quota = Long.parseLong(args[2]);
        String token = args.length >= 4 ? args[3] : null;

        ReplicaService service = new ReplicaService(id, url, quota, token);
        //o url é o endereço do lider para qual vai fazer a ligação wbsocket
        service.iniciar();

        // Mantém o processo vivo
        Thread.currentThread().join();
    }
}